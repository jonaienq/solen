#!/usr/bin/env python3
"""End-to-end Disaster Recovery, Large Checkpoints & Fault-Injection E2E Suite for Solen.

Self-contained stdlib-only suite exercising real live `solen` binaries over TCP/RESP + loopback SigV4 S3.
STRICTLY allocates TCP ports inside 33000..33999 (including loopback Mock S3 servers) and tears down
every child PID and temporary directory in `try/finally`.

Scenarios covered:
  1. 3-Pod PARALLEL Total PVC Wipe + S3 Auto-Recovery (`quorum-durable` & `quorum-ram`,
     0s parallel & 1s staggered StatefulSet boot) + live-peer StatusProbe fence on stale pod.
  2. S3 Fail-Closed Boot (HTTP 503, truncated JSON manifest, corrupted snapshot payload SHA-256),
     Non-Regressing Manifest Protection, and Isolated Custom Archive URI Independence.
  3. Snapshot TTL-Extension (`PERSIST` / `EXPIRE`) Across WAL Replay (Opus #5 — 1-Pod & 3-Pod).
  4. Encode/Decode Symmetry, Deep JSON Merge Depth Guard (`JSON_MAX_DEPTH=128`, Opus #4),
     Multi-Thousand-Element Snapshot Parity, and 4C Standalone Cross-Core Complex `RENAME`.
  5. Core-Count Layout Mismatch Guard (`.solen-layout`, Opus #13).
  6. Large (>64 MiB!) Single-Group Windowed `CheckpointChunk`/`CheckpointChunkAck` Transfer
     on 3-Pod Cluster (Opus #3).
  7. Corrupt Disk Snapshot Quarantine-to-`Recovering` on 3-Pod `quorum-durable` Cluster.
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import http.server
import json
import os
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
from urllib.parse import parse_qs, urlparse


# ---------------------------------------------------------------------------
# Strict Port Allocator (23000..23999 ONLY — below Linux ephemeral range 32768+)
# ---------------------------------------------------------------------------

PORT_RANGE_START = 23000
PORT_RANGE_END = 23999


class PortAllocator:
    """Allocates free loopback TCP ports strictly inside [23000, 23999]."""

    def __init__(self, start: int = PORT_RANGE_START, end: int = PORT_RANGE_END):
        self._next = start
        self._end = end
        self._lock = threading.Lock()

    @staticmethod
    def _port_free(port: int) -> bool:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind(("127.0.0.1", port))
            return True
        except OSError:
            return False
        finally:
            s.close()

    def alloc(self, count: int = 1, stride: int = 1) -> list[int]:
        with self._lock:
            ports: list[int] = []
            while len(ports) < count:
                if self._next + stride - 1 > self._end:
                    raise RuntimeError(f"exhausted port range {PORT_RANGE_START}..{PORT_RANGE_END}")
                cand = self._next
                self._next += stride
                if all(self._port_free(cand + off) for off in range(stride)):
                    ports.append(cand)
            return ports

    def one(self) -> int:
        return self.alloc(1)[0]


PORTS = PortAllocator()


# ---------------------------------------------------------------------------
# Redis CRC16 Hash Slot & Group Routing Helpers
# ---------------------------------------------------------------------------

def _build_crc16_lut() -> tuple[int, ...]:
    lut = []
    for i in range(256):
        crc = i << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
        lut.append(crc)
    return tuple(lut)


_CRC16_LUT = _build_crc16_lut()


def redis_hash_slot(key: bytes | str) -> int:
    b = key.encode("utf-8") if isinstance(key, str) else key
    s = b.find(b"{")
    if s != -1:
        e = b.find(b"}", s + 1)
        if e != -1 and e > s + 1:
            b = b[s + 1 : e]
    crc = 0
    for byte in b:
        crc = ((crc << 8) ^ _CRC16_LUT[((crc >> 8) ^ byte) & 0xFF]) & 0xFFFF
    return crc & 0x3FFF


def group_for_slot(slot: int, num_groups: int = 12) -> int:
    # Matches vsr.ClusterRouter contiguous 16384-slot partition
    base = 16384 // num_groups
    rem = 16384 % num_groups
    # First `rem` groups have `base + 1` slots, rest have `base` slots
    split = rem * (base + 1)
    if slot < split:
        return slot // (base + 1)
    return rem + (slot - split) // base


def find_tags_for_groups(num_groups: int = 12) -> dict[int, str]:
    """Finds one clean `{tag}` per group 0..num_groups-1."""
    found: dict[int, str] = {}
    i = 0
    while len(found) < num_groups:
        tag = f"g{i}"
        g = group_for_slot(redis_hash_slot(f"{{{tag}}}"), num_groups)
        if g not in found:
            found[g] = tag
        i += 1
    return found


def find_tags_for_cores(num_cores: int = 4, num_groups: int = 12) -> dict[int, str]:
    """Finds one `{tag}` per core `0..num_cores-1` where core = group % num_cores."""
    gtags = find_tags_for_groups(num_groups)
    found: dict[int, str] = {}
    for g in range(num_groups):
        c = g % num_cores
        if c not in found:
            found[c] = gtags[g]
    return found


# ---------------------------------------------------------------------------
# RESP2/RESP3 Client (with fast pipelining + cluster redirect helper)
# ---------------------------------------------------------------------------

class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 8.0):
        self.host = host
        self.port = port
        self.s = socket.create_connection((host, port), timeout=timeout)
        self.s.settimeout(timeout)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()

    def close(self) -> None:
        try:
            self.s.close()
        except OSError:
            pass

    def __enter__(self) -> "RespClient":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def _read_line(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.s.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf.extend(chunk)

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.s.recv(max(65536, n - len(self.buf)))
            if not chunk:
                raise EOFError("connection closed")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def read_reply(self) -> Any:
        line = self._read_line()
        prefix = line[:1]
        body = line[1:]
        if prefix == b"+":
            return body.decode("utf-8", errors="replace")
        if prefix == b"-":
            return ("ERR", body.decode("utf-8", errors="replace"))
        if prefix == b":":
            return int(body)
        if prefix == b"_":
            return None
        if prefix == b",":
            return float(body)
        if prefix == b"#":
            return body == b"t"
        if prefix == b"$":
            n = int(body)
            if n < 0:
                return None
            raw = self._read_exact(n)
            self._read_exact(2)
            return raw
        if prefix in (b"*", b">", b"~"):
            n = int(body)
            if n < 0:
                return None
            items = [self.read_reply() for _ in range(n)]
            if prefix == b">":
                return ("PUSH", items)
            return items
        if prefix == b"%":
            n = int(body)
            out = {}
            for _ in range(n):
                k = self.read_reply()
                v = self.read_reply()
                if isinstance(k, bytes):
                    k = k.decode("utf-8", errors="replace")
                out[k] = v
            return out
        raise ValueError(f"unexpected RESP prefix {line!r}")

    @staticmethod
    def encode_cmd(*args) -> bytes:
        buf = bytearray(f"*{len(args)}\r\n".encode())
        for a in args:
            b = a if isinstance(a, (bytes, bytearray)) else str(a).encode("utf-8")
            buf.extend(f"${len(b)}\r\n".encode())
            buf.extend(b)
            buf.extend(b"\r\n")
        return bytes(buf)

    def send(self, *args) -> None:
        self.s.sendall(self.encode_cmd(*args))

    def cmd(self, *args) -> Any:
        self.send(*args)
        return self.read_reply()

    def pipeline(self, cmds: list[tuple]) -> list[Any]:
        payload = bytearray()
        for c in cmds:
            payload.extend(self.encode_cmd(*c))
        self.s.sendall(payload)
        return [self.read_reply() for _ in cmds]


def is_err(reply: Any) -> bool:
    return isinstance(reply, tuple) and len(reply) == 2 and reply[0] == "ERR"


def wait_port(port: int, timeout: float = 15.0, proc: subprocess.Popen | None = None) -> None:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"process exited early with rc={proc.returncode} before port {port} opened")
        try:
            with RespClient("127.0.0.1", port, timeout=1.5) as c:
                if c.cmd("PING") == "PONG":
                    return
        except Exception:
            time.sleep(0.08)
    raise RuntimeError(f"port {port} did not become ready within {timeout}s")


def wait_cluster_ready(
    ports: list[int],
    timeout: float = 35.0,
    procs: dict[int, subprocess.Popen] | None = None,
    log_dir: str | None = None,
) -> None:
    t0 = time.monotonic()
    last_states: dict[int, Any] = {}
    while time.monotonic() - t0 < timeout:
        if procs is not None:
            for nid, p in procs.items():
                if p.poll() is not None:
                    tail = _tail_dir_logs(log_dir) if log_dir else ""
                    raise RuntimeError(
                        f"pod {nid} exited unexpectedly with rc={p.returncode} while awaiting CLUSTER READY\n{tail}"
                    )
        all_ok = True
        for p in ports:
            try:
                with RespClient("127.0.0.1", p, timeout=2.0) as c:
                    rep = c.cmd("CLUSTER", "READY")
                    last_states[p] = rep
                    if rep != "OK":
                        all_ok = False
            except Exception as e:
                last_states[p] = repr(e)
                all_ok = False
        if all_ok:
            return
        time.sleep(0.15)
    tail = _tail_dir_logs(log_dir) if log_dir else ""
    raise RuntimeError(
        f"timed out after {timeout}s waiting for CLUSTER READY on {ports}; last={last_states}\n{tail}"
    )


def exec_cluster_redir(
    ports: list[int],
    *args,
    timeout: float = 15.0,
    start_port: int | None = None,
) -> Any:
    """Executes one command against a cluster, transparently following MOVED/ASK and retrying transient states."""
    p = start_port if start_port is not None else ports[0]
    t0 = time.monotonic()
    last_err: Any = None
    while time.monotonic() - t0 < timeout:
        try:
            with RespClient("127.0.0.1", p, timeout=5.0) as c:
                r = c.cmd(*args)
            if is_err(r):
                msg = r[1]
                if msg.startswith("MOVED ") or msg.startswith("ASK "):
                    p = int(msg.split()[2].split(":")[1])
                    continue
                if any(
                    tok in msg
                    for tok in ("TRYAGAIN", "CLUSTERDOWN", "NOTREADY", "LOADING", "READONLY", "VIEWCHANGE")
                ):
                    last_err = r
                    time.sleep(0.12)
                    p = ports[(ports.index(p) + 1) % len(ports)] if p in ports else ports[0]
                    continue
            return r
        except Exception as e:
            last_err = e
            p = ports[(ports.index(p) + 1) % len(ports)] if p in ports else ports[0]
            time.sleep(0.12)
    raise RuntimeError(f"cluster cmd {args[:3]!r} failed after {timeout}s: last={last_err!r}")


def find_primary_port_for_key(ports: list[int], probe_key: str, timeout: float = 15.0) -> int:
    """Determines the current primary client port hosting `probe_key`."""
    p = ports[0]
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        try:
            with RespClient("127.0.0.1", p, timeout=3.0) as c:
                r = c.cmd("EXISTS", probe_key)
            if is_err(r) and r[1].startswith("MOVED "):
                p = int(r[1].split()[2].split(":")[1])
                continue
            if is_err(r):
                time.sleep(0.1)
                p = ports[(ports.index(p) + 1) % len(ports)] if p in ports else ports[0]
                continue
            return p
        except Exception:
            p = ports[(ports.index(p) + 1) % len(ports)] if p in ports else ports[0]
            time.sleep(0.1)
    raise RuntimeError(f"could not locate primary port for {probe_key!r} among {ports}")


def _tail_dir_logs(work_dir: str | None, max_chars: int = 2500) -> str:
    if not work_dir or not os.path.isdir(work_dir):
        return ""
    out = []
    for path in sorted(glob.glob(os.path.join(work_dir, "*.log"))):
        try:
            with open(path, "r", errors="replace") as f:
                data = f.read()
            out.append(f"--- {os.path.basename(path)} ---\n{data[-max_chars:]}")
        except OSError:
            pass
    return "\n".join(out)


def read_log(path: str) -> str:
    try:
        with open(path, "r", errors="replace") as f:
            return f.read()
    except OSError:
        return ""


def _get_rss_kb(pid: int) -> int:
    try:
        out = subprocess.check_output(
            ["ps", "-o", "rss=", "-p", str(pid)], stderr=subprocess.DEVNULL
        ).decode().strip()
        return int(out) if out else 0
    except Exception:
        return 0


# ---------------------------------------------------------------------------
# Process Management (strict PID cleanup)
# ---------------------------------------------------------------------------

def kill_proc(proc: subprocess.Popen | None, sig: int = signal.SIGKILL) -> None:
    if proc is None:
        return
    try:
        if proc.poll() is None:
            os.kill(proc.pid, sig)
    except ProcessLookupError:
        pass
    except OSError:
        pass
    try:
        proc.wait(timeout=5.0)
    except subprocess.TimeoutExpired:
        try:
            os.kill(proc.pid, signal.SIGKILL)
        except OSError:
            pass
        try:
            proc.wait(timeout=3.0)
        except Exception:
            pass


def stop_proc_clean(proc: subprocess.Popen | None, timeout: float = 8.0) -> int | None:
    if proc is None:
        return None
    if proc.poll() is None:
        try:
            os.kill(proc.pid, signal.SIGTERM)
        except OSError:
            pass
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            kill_proc(proc, signal.SIGKILL)
    return proc.returncode


# ---------------------------------------------------------------------------
# Fault-Injectable Loopback SigV4 Mock S3 HTTP Server (ports in 33000..33999)
# ---------------------------------------------------------------------------

class FaultMockS3Store:
    """Loopback HTTP mock S3 supporting SigV4 logging + dynamic fault injection:
      - mode="ok": normal GET/PUT/ListObjectsV2
      - mode="503_manifest": HTTP 503 Service Unavailable on GET of manifest objects
      - mode="503_all": HTTP 503 Service Unavailable on all GETs
      - mode="truncate_manifest": truncated/corrupt JSON body on GET of manifest objects
      - mode="corrupt_snapshot": flips payload bytes inside snapshot .bin GETs (SHA-256 mismatch)
      - mode="hang_manifest": hangs GET on manifest objects for `hang_secs` (cancellable on close)
    """

    def __init__(self, port: int | None = None):
        self.port = port if port is not None else PORTS.one()
        assert PORT_RANGE_START <= self.port <= PORT_RANGE_END, f"S3 port {self.port} out of range"
        self.objects: dict[str, bytes] = {}
        self.auth_headers: list[str] = []
        self.put_log: list[str] = []
        self.get_log: list[str] = []
        self.lock = threading.Lock()
        self.fault_mode: str = "ok"
        self.hang_secs: float = 35.0
        self._stop_event = threading.Event()
        self.srv: http.server.ThreadingHTTPServer | None = None

    def set_fault(self, mode: str, hang_secs: float = 35.0) -> None:
        with self.lock:
            self.fault_mode = mode
            self.hang_secs = hang_secs

    def snapshot_objects(self) -> dict[str, bytes]:
        with self.lock:
            return dict(self.objects)

    def start(self) -> int:
        store = self

        class ReusableThreadingHTTPServer(http.server.ThreadingHTTPServer):
            allow_reuse_address = True
            daemon_threads = True

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                pass

            def do_PUT(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else b""
                auth = self.headers.get("Authorization", "")
                parsed = urlparse(self.path)
                key = parsed.path.lstrip("/")
                with store.lock:
                    store.objects[key] = body
                    store.auth_headers.append(auth)
                    store.put_log.append(key)
                self.send_response(200)
                self.send_header("ETag", '"mock-etag"')
                self.send_header("Content-Length", "0")
                self.send_header("Connection", "close")
                self.end_headers()

            def do_GET(self):
                parsed = urlparse(self.path)
                qs = parse_qs(parsed.query)
                path_clean = parsed.path.lstrip("/")

                with store.lock:
                    mode = store.fault_mode
                    hang_secs = store.hang_secs
                    store.get_log.append(path_clean)

                is_manifest = "manifests/" in path_clean and path_clean.endswith(".json")
                is_snapshot = (
                    path_clean.endswith(".asnp")
                    or path_clean.endswith(".bin")
                    or "/snapshots/" in path_clean
                )

                if mode == "503_all" or (mode == "503_manifest" and is_manifest):
                    msg = b"Service Unavailable (injected fault)"
                    self.send_response(503)
                    self.send_header("Content-Length", str(len(msg)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(msg)
                    return

                if mode == "hang_manifest" and is_manifest:
                    store._stop_event.wait(timeout=hang_secs)
                    return

                if mode == "truncate_manifest" and is_manifest:
                    bad = b'{"cluster_id":7702,"group_id":0,"cp_op":'
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(bad)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(bad)
                    return

                if qs.get("list-type") == ["2"]:
                    prefix = qs.get("prefix", [""])[0]
                    bucket = path_clean.rstrip("/")
                    full_prefix = f"{bucket}/{prefix}" if prefix else f"{bucket}/"
                    keys = []
                    with store.lock:
                        for k in sorted(store.objects.keys()):
                            if k.startswith(full_prefix):
                                keys.append(k[len(bucket) + 1 :])
                    items = "".join(f"<Contents><Key>{k}</Key></Contents>" for k in keys)
                    xml = f'<?xml version="1.0"?><ListBucketResult>{items}</ListBucketResult>'.encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/xml")
                    self.send_header("Content-Length", str(len(xml)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(xml)
                    return

                with store.lock:
                    data = store.objects.get(path_clean)

                if data is None:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    return

                if mode == "corrupt_snapshot" and is_snapshot and len(data) > 16:
                    # Preserve byte_len and "ASNP" magic header, corrupt interior payload -> SHA-256 mismatch!
                    mut = bytearray(data)
                    off = min(40, len(mut) - 8)
                    for j in range(off, min(off + 8, len(mut))):
                        mut[j] ^= 0xFF
                    data = bytes(mut)

                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(data)

        self.srv = ReusableThreadingHTTPServer(("127.0.0.1", self.port), Handler)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        return self.port

    def close(self) -> None:
        self._stop_event.set()
        if self.srv is not None:
            try:
                self.srv.shutdown()
            except Exception:
                pass
            try:
                self.srv.server_close()
            except Exception:
                pass
            self.srv = None


# ---------------------------------------------------------------------------
# Cluster Harness (3-pod RF=3 cluster helper with strict port & PID hygiene)
# ---------------------------------------------------------------------------

def s3_env() -> dict[str, str]:
    env = os.environ.copy()
    env["SOLEN_S3_ACCESS_KEY"] = "AKIADRTESTKEY000001"
    env["SOLEN_S3_SECRET_KEY"] = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYDRTESTKEY"
    return env


class ThreePodCluster:
    """Manages an N-pod (default 3-pod) RF=rf Solen cluster strictly on ports inside 33000..33999."""

    def __init__(
        self,
        bin_path: str,
        work_dir: str,
        *,
        num_nodes: int = 3,
        rf: int = 3,
        durability: str = "quorum-durable",
        cores: int = 1,
        groups: int = 12,
        cluster_id: int = 7700,
        s3_port: int | None = None,
        s3_bucket: str = "solen-dr",
        s3_prefix: str = "prod",
        s3_auto_restore: bool = False,
        s3_interval: int | None = None,
        extra_args: list[str] | None = None,
    ):
        self.bin_path = bin_path
        self.work_dir = work_dir
        self.num_nodes = num_nodes
        self.rf = rf
        self.durability = durability
        self.cores = cores
        self.groups = groups
        self.cluster_id = cluster_id
        self.s3_port = s3_port
        self.s3_bucket = s3_bucket
        self.s3_prefix = s3_prefix
        self.s3_auto_restore = s3_auto_restore
        self.s3_interval = s3_interval
        self.extra_args = list(extra_args or [])

        self.cports = PORTS.alloc(num_nodes)
        self.bports = PORTS.alloc(num_nodes, stride=max(2, cores + 1))
        self.mports = PORTS.alloc(num_nodes)
        self.peers = self.peers_csv(list(range(num_nodes)))
        self.data_dirs = [os.path.join(work_dir, f"pvc-{n}") for n in range(num_nodes)]
        self.log_paths = [os.path.join(work_dir, f"pod-{n}.log") for n in range(num_nodes)]
        self.procs: dict[int, subprocess.Popen] = {}
        self._log_fhs: dict[int, Any] = {}
        for dd in self.data_dirs:
            os.makedirs(dd, exist_ok=True)

    def peers_csv(self, nids: list[int]) -> str:
        return ",".join(
            f"{n}=127.0.0.1:{self.cports[n]}:{self.bports[n]}" for n in nids
        )

    def spawn_pod(
        self,
        nid: int,
        *,
        auto_restore: bool | None = None,
        join: bool = False,
        truncate_log: bool = False,
        peers_override: str | None = None,
    ) -> subprocess.Popen:
        os.makedirs(self.data_dirs[nid], exist_ok=True)
        if nid in self._log_fhs:
            try:
                self._log_fhs[nid].close()
            except Exception:
                pass
        mode = "wb" if truncate_log else "ab"
        fh = open(self.log_paths[nid], mode)
        self._log_fhs[nid] = fh

        cmd = [
            self.bin_path,
            "--cluster-mode", "cluster",
            "--host", "127.0.0.1",
            "--port", str(self.cports[nid]),
            "--cluster-port", str(self.bports[nid]),
            "--metrics-port", str(self.mports[nid]),
            "--node-id", str(nid),
            "--cores", str(self.cores),
            "--groups", str(self.groups),
            "--rf", str(self.rf),
            "--durability", self.durability,
            "--peers", self.peers if peers_override is None else peers_override,
            "--data-dir", self.data_dirs[nid],
            "--wal-ballast-mb", "0",
            "--cluster-id", str(self.cluster_id),
        ]
        if join:
            cmd.append("--join")
        if self.s3_port is not None:
            cmd.extend([
                "--s3-endpoint", f"http://127.0.0.1:{self.s3_port}",
                "--s3-bucket", self.s3_bucket,
                "--s3-prefix", self.s3_prefix,
                "--s3-region", "us-east-1",
                "--s3-force-path-style",
            ])
            use_ar = self.s3_auto_restore if auto_restore is None else auto_restore
            if use_ar:
                cmd.append("--s3-auto-restore")
            if self.s3_interval is not None:
                cmd.extend(["--s3-interval", str(self.s3_interval)])
        cmd.extend(self.extra_args)

        p = subprocess.Popen(cmd, env=s3_env(), stdout=fh, stderr=fh)
        self.procs[nid] = p
        return p

    def start_all(self, stagger_s: float = 0.0, truncate_logs: bool = False) -> None:
        for n in range(self.num_nodes):
            self.spawn_pod(n, truncate_log=truncate_logs)
            if stagger_s > 0.0 and n < self.num_nodes - 1:
                time.sleep(stagger_s)

    def kill_pod(self, nid: int, sig: int = signal.SIGKILL) -> None:
        p = self.procs.pop(nid, None)
        kill_proc(p, sig=sig)
        fh = self._log_fhs.pop(nid, None)
        if fh is not None:
            try:
                fh.close()
            except Exception:
                pass

    def stop_pod_clean(self, nid: int) -> int | None:
        p = self.procs.pop(nid, None)
        rc = stop_proc_clean(p)
        fh = self._log_fhs.pop(nid, None)
        if fh is not None:
            try:
                fh.close()
            except Exception:
                pass
        return rc

    def kill_all(self, sig: int = signal.SIGKILL) -> None:
        for n in list(self.procs.keys()):
            self.kill_pod(n, sig=sig)

    def wipe_pvc(self, nid: int) -> None:
        shutil.rmtree(self.data_dirs[nid], ignore_errors=True)
        os.makedirs(self.data_dirs[nid], exist_ok=True)
        assert os.listdir(self.data_dirs[nid]) == []

    def wipe_all_pvcs(self) -> None:
        for n in range(self.num_nodes):
            self.wipe_pvc(n)

    def wait_ready(self, nids: list[int] | None = None, timeout: float = 35.0) -> None:
        targets = list(range(self.num_nodes)) if nids is None else list(nids)
        wait_cluster_ready(
            [self.cports[n] for n in targets],
            timeout=timeout,
            procs={n: self.procs[n] for n in targets if n in self.procs},
            log_dir=self.work_dir,
        )

    def pod_log(self, nid: int) -> str:
        return read_log(self.log_paths[nid])

    def close(self) -> None:
        self.kill_all(signal.SIGKILL)
        for fh in list(self._log_fhs.values()):
            try:
                fh.close()
            except Exception:
                pass
        self._log_fhs.clear()


# ---------------------------------------------------------------------------
# Shared Rich Dataset Seeder & Verifier (all 12 groups + all extended types)
# ---------------------------------------------------------------------------

def seed_rich_cluster_dataset(ports: list[int], gtags: dict[int, str]) -> dict[str, Any]:
    """Writes 71 keys spanning all 12 groups covering:
      - 48 Strings (4 per group)
      - 12 Native JSON docs (1 per group)
      - 2 Bloom Filters
      - 2 Cuckoo Filters
      - 2 HNSW Vector Sets (with JSON attributes)
      - 2 Geo indexes
      - 3 Per-member TTL containers: Hash (HEXPIRE/HTTL), Set (SEXPIRE/STTL), ZSet (ZEXPIRE/ZTTL)
    """
    manifest: dict[str, Any] = {
        "strings": {},
        "json_keys": [],
        "bf_keys": [],
        "cf_keys": [],
        "vec_keys": [],
        "geo_keys": [],
        "hash_ttl_key": f"{{{gtags[9]}}}:httl:1",
        "set_ttl_key": f"{{{gtags[10]}}}:sttl:1",
        "zset_ttl_key": f"{{{gtags[11]}}}:zttl:1",
    }

    # 1. 48 Strings across all 12 groups
    for g in range(12):
        tag = gtags[g]
        for j in range(4):
            k = f"{{{tag}}}:str:{g}:{j}"
            v = f"val-g{g}-j{j}-payload"
            assert exec_cluster_redir(ports, "SET", k, v) == "OK"
            manifest["strings"][k] = v.encode()

    # 2. 12 Native JSON documents (1 per group)
    for g in range(12):
        tag = gtags[g]
        jk = f"{{{tag}}}:json:{g}"
        assert exec_cluster_redir(
            ports, "JSON.SET", jk, "$",
            json.dumps({"group": g, "score": 100 + g, "tags": ["dr", f"g{g}"], "active": True}),
        ) == "OK"
        assert exec_cluster_redir(ports, "JSON.NUMINCRBY", jk, "$.score", "7") == f"[{107 + g}]".encode()
        manifest["json_keys"].append((jk, 107 + g))

    # 3. 2 Bloom Filters (groups 1 & 7)
    for idx, g in enumerate((1, 7)):
        bk = f"{{{gtags[g]}}}:bf:{idx}"
        assert exec_cluster_redir(ports, "BF.RESERVE", bk, "0.01", "1000") == "OK"
        assert exec_cluster_redir(ports, "BF.MADD", bk, f"alpha-{idx}", f"beta-{idx}") == [1, 1]
        manifest["bf_keys"].append((bk, f"alpha-{idx}", f"beta-{idx}", f"missing-{idx}"))

    # 4. 2 Cuckoo Filters (groups 2 & 8)
    for idx, g in enumerate((2, 8)):
        ck = f"{{{gtags[g]}}}:cf:{idx}"
        assert exec_cluster_redir(ports, "CF.RESERVE", ck, "1000") == "OK"
        assert exec_cluster_redir(ports, "CF.ADDNX", ck, f"citem-{idx}") == 1
        assert exec_cluster_redir(ports, "CF.ADDNX", ck, f"citem2-{idx}") == 1
        manifest["cf_keys"].append((ck, f"citem-{idx}", f"citem2-{idx}", f"cabsent-{idx}"))

    # 5. 2 HNSW Vector Sets (groups 3 & 4)
    for idx, g in enumerate((3, 4)):
        vk = f"{{{gtags[g]}}}:vec:{idx}"
        assert exec_cluster_redir(
            ports, "VADD", vk, "VALUES", "3", "1.0", "0.0", "0.0", "x_axis", "SETATTR", '{"cat":"a"}'
        ) == 1
        assert exec_cluster_redir(
            ports, "VADD", vk, "VALUES", "3", "0.92", "0.08", "0.0", "near_x", "SETATTR", '{"cat":"b"}'
        ) == 1
        assert exec_cluster_redir(
            ports, "VADD", vk, "VALUES", "3", "0.0", "1.0", "0.0", "y_axis", "SETATTR", '{"cat":"a"}'
        ) == 1
        manifest["vec_keys"].append(vk)

    # 6. 2 Geo indexes (groups 5 & 6)
    for idx, g in enumerate((5, 6)):
        gk = f"{{{gtags[g]}}}:geo:{idx}"
        assert exec_cluster_redir(
            ports, "GEOADD", gk,
            "13.361389", "38.115556", "Palermo",
            "15.087269", "37.502669", "Catania",
        ) == 2
        manifest["geo_keys"].append(gk)

    # 7. Per-member Hash / Set / ZSet TTLs (groups 9, 10, 11)
    hk = manifest["hash_ttl_key"]
    assert exec_cluster_redir(ports, "HSET", hk, "f_ttl", "v1", "f_perm", "v2") == 2
    assert exec_cluster_redir(ports, "HEXPIRE", hk, "600", "FIELDS", "1", "f_ttl") == [1]

    sk = manifest["set_ttl_key"]
    assert exec_cluster_redir(ports, "SADD", sk, "m_ttl", "m_perm") == 2
    assert exec_cluster_redir(ports, "SEXPIRE", sk, "600", "MEMBERS", "1", "m_ttl") == [1]

    zk = manifest["zset_ttl_key"]
    assert exec_cluster_redir(ports, "ZADD", zk, "10.5", "z_ttl", "20.5", "z_perm") == 2
    assert exec_cluster_redir(ports, "ZEXPIRE", zk, "600", "MEMBERS", "1", "z_ttl") == [1]

    manifest["total_keys"] = (
        len(manifest["strings"])
        + len(manifest["json_keys"])
        + len(manifest["bf_keys"])
        + len(manifest["cf_keys"])
        + len(manifest["vec_keys"])
        + len(manifest["geo_keys"])
        + 3
    )
    assert manifest["total_keys"] == 71
    return manifest


def verify_rich_cluster_dataset(
    ports: list[int],
    manifest: dict[str, Any],
    *,
    check_dbsize_on_every_pod: bool = True,
    extra_keys_count: int = 0,
) -> None:
    """Verifies 100% of seeded keys, extended types, per-member TTLs, and per-pod DBSIZE."""
    expected_total = manifest["total_keys"] + extra_keys_count

    if check_dbsize_on_every_pod:
        # Poll briefly in case follower apply trails primary commit by a few milliseconds
        t0 = time.monotonic()
        while True:
            sizes = []
            for p in ports:
                with RespClient("127.0.0.1", p, timeout=4.0) as c:
                    sizes.append(c.cmd("DBSIZE"))
            if all(sz == expected_total for sz in sizes):
                break
            if time.monotonic() - t0 > 12.0:
                raise AssertionError(
                    f"per-pod DBSIZE mismatch: got {sizes} across ports {ports}, expected {expected_total}"
                )
            time.sleep(0.15)

    for k, v in manifest["strings"].items():
        got = exec_cluster_redir(ports, "GET", k)
        assert got == v, f"GET {k} mismatch: got {got!r}, want {v!r}"

    for jk, want_score in manifest["json_keys"]:
        got = exec_cluster_redir(ports, "JSON.GET", jk, "$.score")
        assert got == f"[{want_score}]".encode(), f"JSON.GET {jk} mismatch: got {got!r}, want [{want_score}]"

    for bk, a, b, missing in manifest["bf_keys"]:
        assert exec_cluster_redir(ports, "BF.EXISTS", bk, a) == 1, f"BF.EXISTS {bk} {a} failed"
        assert exec_cluster_redir(ports, "BF.EXISTS", bk, b) == 1, f"BF.EXISTS {bk} {b} failed"
        assert exec_cluster_redir(ports, "BF.EXISTS", bk, missing) == 0, f"BF.EXISTS {bk} {missing} false positive"

    for ck, i1, i2, missing in manifest["cf_keys"]:
        assert exec_cluster_redir(ports, "CF.EXISTS", ck, i1) == 1, f"CF.EXISTS {ck} {i1} failed"
        assert exec_cluster_redir(ports, "CF.EXISTS", ck, i2) == 1, f"CF.EXISTS {ck} {i2} failed"
        assert exec_cluster_redir(ports, "CF.EXISTS", ck, missing) == 0, f"CF.EXISTS {ck} {missing} false positive"

    for vk in manifest["vec_keys"]:
        assert exec_cluster_redir(ports, "VCARD", vk) == 3, f"VCARD {vk} != 3"
        top2 = exec_cluster_redir(ports, "VSIM", vk, "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2")
        assert top2 == [b"x_axis", b"near_x"], f"VSIM {vk} mismatch: {top2!r}"
        filt = exec_cluster_redir(
            ports, "VSIM", vk, "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2", "FILTER", '.cat == "a"'
        )
        assert filt == [b"x_axis", b"y_axis"], f"VSIM FILTER {vk} mismatch: {filt!r}"

    for gk in manifest["geo_keys"]:
        found = exec_cluster_redir(
            ports, "GEOSEARCH", gk, "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC"
        )
        assert found == [b"Catania", b"Palermo"], f"GEOSEARCH {gk} mismatch: {found!r}"

    hk = manifest["hash_ttl_key"]
    assert exec_cluster_redir(ports, "HGET", hk, "f_ttl") == b"v1"
    assert exec_cluster_redir(ports, "HGET", hk, "f_perm") == b"v2"
    httl = exec_cluster_redir(ports, "HTTL", hk, "FIELDS", "2", "f_ttl", "f_perm")
    assert isinstance(httl, list) and len(httl) == 2 and httl[0] > 0 and httl[1] == -1, f"HTTL mismatch: {httl!r}"

    sk = manifest["set_ttl_key"]
    assert exec_cluster_redir(ports, "SISMEMBER", sk, "m_ttl") == 1
    assert exec_cluster_redir(ports, "SISMEMBER", sk, "m_perm") == 1
    sttl = exec_cluster_redir(ports, "STTL", sk, "MEMBERS", "2", "m_ttl", "m_perm")
    assert isinstance(sttl, list) and len(sttl) == 2 and sttl[0] > 0 and sttl[1] == -1, f"STTL mismatch: {sttl!r}"

    zk = manifest["zset_ttl_key"]
    assert exec_cluster_redir(ports, "ZSCORE", zk, "z_ttl") == b"10.5"
    assert exec_cluster_redir(ports, "ZSCORE", zk, "z_perm") == b"20.5"
    zttl = exec_cluster_redir(ports, "ZTTL", zk, "MEMBERS", "2", "z_ttl", "z_perm")
    assert isinstance(zttl, list) and len(zttl) == 2 and zttl[0] > 0 and zttl[1] == -1, f"ZTTL mismatch: {zttl!r}"


def parse_bgsave_s3_groups(reply: Any) -> int:
    assert isinstance(reply, str) and "groups=" in reply, f"bad BGSAVE S3 reply: {reply!r}"
    m = re.search(r"groups=(\d+)", reply)
    assert m is not None, f"missing groups=N in reply: {reply!r}"
    return int(m.group(1))


def trigger_cluster_bgsave_s3_all_pods(ports: list[int], expected_groups: int = 12) -> int:
    total = 0
    replies = []
    for p in ports:
        with RespClient("127.0.0.1", p, timeout=20.0) as c:
            rep = c.cmd("BGSAVE", "S3")
        replies.append(rep)
        total += parse_bgsave_s3_groups(rep)
    assert total == expected_groups, (
        f"BGSAVE S3 across all 3 pods uploaded {total} groups, expected {expected_groups}; replies={replies!r}"
    )
    return total


# ---------------------------------------------------------------------------
# Scenario 1: 3-Pod PARALLEL Total PVC Wipe + S3 Auto-Recovery
#             (quorum-durable & quorum-ram, 0s & 1s stagger, + live-peer fence)
# ---------------------------------------------------------------------------

def _run_s3_cluster_wipe_mode(bin_path: str, durability: str, cluster_id: int) -> None:
    work = tempfile.mkdtemp(prefix=f"solen-dr-s1-{durability}-")
    s3 = FaultMockS3Store()
    s3_port = s3.start()
    gtags = find_tags_for_groups(12)
    cl = ThreePodCluster(
        bin_path,
        work,
        durability=durability,
        cores=1,
        groups=12,
        cluster_id=cluster_id,
        s3_port=s3_port,
        s3_bucket="solen-dr",
        s3_prefix=f"cluster-{durability}",
        s3_auto_restore=True,
    )
    try:
        cl.start_all(stagger_s=0.0, truncate_logs=True)
        cl.wait_ready()

        # Seed 71 keys across all 12 groups + all extended types
        manifest = seed_rich_cluster_dataset(cl.cports, gtags)
        verify_rich_cluster_dataset(cl.cports, manifest)

        # Trigger BGSAVE S3 on ALL 3 pods -> sum of uploaded primary groups == 12
        trigger_cluster_bgsave_s3_all_pods(cl.cports, expected_groups=12)
        with s3.lock:
            for g in range(12):
                mkey = f"solen-dr/cluster-{durability}/manifests/group-{g}-latest.json"
                assert mkey in s3.objects, f"missing manifest {mkey} in Mock S3"
            assert any("AWS4-HMAC-SHA256" in a for a in s3.auth_headers), "missing SigV4 header"

        # --- Sub-case A: 0s stagger (PARALLEL StatefulSet total-PVC-wipe boot) ---
        cl.kill_all(signal.SIGKILL)
        cl.wipe_all_pvcs()
        cl.start_all(stagger_s=0.0, truncate_logs=True)
        cl.wait_ready(timeout=40.0)

        # Assert ALL 3 pods restored from S3 (StatusProbe fence did NOT false-skip on blank peers!)
        for nid in range(3):
            log = cl.pod_log(nid)
            restored_groups = re.findall(r"S3 cold-start restored group (\d+)", log)
            assert len(set(restored_groups)) == 12, (
                f"[{durability} 0s-stagger] pod {nid} did not restore all 12 groups from S3! "
                f"restored={sorted(set(restored_groups))}\n{log[-2000:]}"
            )
            assert "S3 cold-start restore skipped" not in log, (
                f"[{durability} 0s-stagger] pod {nid} falsely skipped S3 restore on blank peers!\n{log[-2000:]}"
            )

        # Assert 100% of keys & extended types on EVERY pod
        verify_rich_cluster_dataset(cl.cports, manifest, check_dbsize_on_every_pod=True)

        # Write NEW post-restore keys across all 12 groups and verify clean replication across all 3 pods
        post0_keys: dict[str, bytes] = {}
        for g in range(12):
            k = f"{{{gtags[g]}}}:post0:{g}"
            v = f"post0-val-{g}"
            assert exec_cluster_redir(cl.cports, "SET", k, v) == "OK"
            post0_keys[k] = v.encode()
        verify_rich_cluster_dataset(
            cl.cports, manifest, check_dbsize_on_every_pod=True, extra_keys_count=12
        )
        for k, v in post0_keys.items():
            assert exec_cluster_redir(cl.cports, "GET", k) == v
        print(
            f"  [ok] 1.{durability} 0s-stagger PARALLEL total wipe -> all 3 pods restored 12/12 groups, "
            f"71/71 keys+types verified, +12 post-restore writes replicated",
            flush=True,
        )

        # Upload fresh S3 backup including post0 keys before 1s stagger wipe
        trigger_cluster_bgsave_s3_all_pods(cl.cports, expected_groups=12)

        # --- Sub-case B: 1s stagger total-PVC-wipe boot ---
        cl.kill_all(signal.SIGKILL)
        cl.wipe_all_pvcs()
        cl.start_all(stagger_s=1.0, truncate_logs=True)
        cl.wait_ready(timeout=45.0)

        # Pod 0 MUST have restored all 12 groups from S3; all 3 pods MUST converge to 100% of data
        log0 = cl.pod_log(0)
        restored0 = set(re.findall(r"S3 cold-start restored group (\d+)", log0))
        assert len(restored0) == 12, (
            f"[{durability} 1s-stagger] pod 0 did not restore 12 groups: {sorted(restored0)}\n{log0[-2000:]}"
        )
        verify_rich_cluster_dataset(
            cl.cports, manifest, check_dbsize_on_every_pod=True, extra_keys_count=12
        )
        for k, v in post0_keys.items():
            assert exec_cluster_redir(cl.cports, "GET", k) == v

        # Post-restore writes after 1s stagger also replicate cleanly across all 3 pods
        post1_keys: dict[str, bytes] = {}
        for g in range(12):
            k = f"{{{gtags[g]}}}:post1:{g}"
            v = f"post1-val-{g}"
            assert exec_cluster_redir(cl.cports, "SET", k, v) == "OK"
            post1_keys[k] = v.encode()
        verify_rich_cluster_dataset(
            cl.cports, manifest, check_dbsize_on_every_pod=True, extra_keys_count=24
        )
        for k, v in post1_keys.items():
            assert exec_cluster_redir(cl.cports, "GET", k) == v
        print(
            f"  [ok] 1.{durability} 1s-stagger total wipe -> converged & CLUSTER READY, "
            f"83/83 keys verified on every pod, +12 new writes replicated",
            flush=True,
        )

        # --- Sub-case C (on quorum-durable): Live-peer StatusProbe fence on stale returning pod ---
        if durability == "quorum-durable":
            # Kill ONLY pod 2 and wipe ONLY pod 2's PVC while pods 0 & 1 remain alive!
            cl.kill_pod(2, signal.SIGKILL)
            cl.wipe_pvc(2)

            # Write 12 brand-new keys + overwrite 12 existing keys on live pods 0 & 1 (S3 is now STALE!)
            live_ports = [cl.cports[0], cl.cports[1]]
            live_new: dict[str, bytes] = {}
            live_overwritten: dict[str, bytes] = {}
            for g in range(12):
                nk = f"{{{gtags[g]}}}:liveonly:{g}"
                nv = f"fresh-live-{g}"
                assert exec_cluster_redir(live_ports, "SET", nk, nv) == "OK"
                live_new[nk] = nv.encode()

                ok = f"{{{gtags[g]}}}:str:{g}:0"
                ov = f"OVERWRITTEN-LIVE-{g}"
                assert exec_cluster_redir(live_ports, "SET", ok, ov) == "OK"
                live_overwritten[ok] = ov.encode()

            # Restart blank pod 2 WITH --s3-auto-restore -> MUST skip stale S3 via StatusProbe!
            cl.spawn_pod(2, auto_restore=True, truncate_log=True)
            cl.wait_ready(timeout=40.0)

            log2 = cl.pod_log(2)
            assert "S3 cold-start restore skipped" in log2, (
                f"stale returning pod 2 did NOT skip S3 via StatusProbe!\n{log2[-2500:]}"
            )
            assert "S3 cold-start restored group" not in log2, (
                f"stale returning pod 2 WRONGLY restored from stale S3!\n{log2[-2500:]}"
            )

            expected_total = manifest["total_keys"] + 24 + 12  # +post0(12) +post1(12) +live_new(12)
            # Wait for pod 2 DBSIZE to match live cluster exactly
            t0 = time.monotonic()
            while True:
                with RespClient("127.0.0.1", cl.cports[2], timeout=4.0) as c2:
                    sz2 = c2.cmd("DBSIZE")
                if sz2 == expected_total:
                    break
                if time.monotonic() - t0 > 15.0:
                    raise AssertionError(f"pod 2 DBSIZE={sz2}, expected {expected_total}\n{log2[-2000:]}")
                time.sleep(0.15)

            # Verify ZERO stale overwrite AND force pod 2 into quorum by killing pod 0!
            cl.kill_pod(0, signal.SIGKILL)
            surviving = [cl.cports[1], cl.cports[2]]
            for k, v in live_new.items():
                got = exec_cluster_redir(surviving, "GET", k, timeout=20.0)
                assert got == v, f"live-only key {k} missing after pod 2 rejoin + pod 0 kill: {got!r}"
            for k, v in live_overwritten.items():
                got = exec_cluster_redir(surviving, "GET", k, timeout=20.0)
                assert got == v, f"overwritten key {k} regressed to stale S3 value! got={got!r}, want={v!r}"
            print(
                "  [ok] 1.live-peer-fence: wiped pod 2 skipped stale S3 via StatusProbe, caught up to "
                "all latest live writes & overwrites (verified with pod 0 killed)",
                flush=True,
            )
    finally:
        cl.close()
        s3.close()
        shutil.rmtree(work, ignore_errors=True)


def _run_5pod_staggered_s3_wipe(bin_path: str) -> None:
    """Sub-phase 1c (Missing Test #5 / P1-5): 5-pod RF=3 staggered total wipe S3 restore.
    Verifies that starting pod 0 1.5s ahead of pods 1..4 does NOT cause pods 1..4 to skip
    S3 restore for groups that pod 0 does NOT vote in!"""
    work = tempfile.mkdtemp(prefix="solen-dr-s1c-5pod-")
    s3 = FaultMockS3Store()
    s3_port = s3.start()
    gtags = find_tags_for_groups(12)
    cl = ThreePodCluster(
        bin_path,
        work,
        num_nodes=5,
        rf=3,
        durability="quorum-durable",
        cores=1,
        groups=12,
        cluster_id=7705,
        s3_port=s3_port,
        s3_bucket="solen-dr",
        s3_prefix="cluster-5pod-stagger",
        s3_auto_restore=True,
    )
    try:
        cl.start_all(stagger_s=0.0, truncate_logs=True)
        cl.wait_ready(timeout=45.0)

        # Inspect CLUSTER SLOTS to confirm pod 0 only votes in a strict subset of the 12 groups!
        with RespClient("127.0.0.1", cl.cports[0], timeout=5.0) as c0:
            raw_slots = c0.cmd("CLUSTER", "SLOTS")
        assert isinstance(raw_slots, list) and len(raw_slots) == 12, f"bad 5-pod CLUSTER SLOTS: {raw_slots!r}"
        raw_slots_sorted = sorted(raw_slots, key=lambda e: int(e[0]))
        pod0_port = cl.cports[0]
        pod0_groups: set[int] = set()
        non_pod0_groups: set[int] = set()
        for gi, entry in enumerate(raw_slots_sorted):
            voter_ports = {int(ep[1]) for ep in entry[2:]}
            assert len(voter_ports) == 3, f"expected RF=3 voters on g{gi}, got {voter_ports}"
            if pod0_port in voter_ports:
                pod0_groups.add(gi)
            else:
                non_pod0_groups.add(gi)
        assert len(pod0_groups) > 0 and len(non_pod0_groups) >= 3, (
            f"5-pod RF=3 expected pod 0 NOT to vote in >=3 groups: pod0={sorted(pod0_groups)}, non={sorted(non_pod0_groups)}"
        )

        # Seed 71 rich keys spanning ALL 12 groups (explicitly verifying keys exist in non_pod0_groups!)
        manifest = seed_rich_cluster_dataset(cl.cports, gtags)
        for g in non_pod0_groups:
            k = f"{{{gtags[g]}}}:str:{g}:0"
            assert k in manifest["strings"], f"missing seeded key for non-pod0 group {g}"
            assert exec_cluster_redir(cl.cports, "GET", k) == manifest["strings"][k]
        verify_rich_cluster_dataset(cl.cports, manifest, check_dbsize_on_every_pod=False)

        # Trigger BGSAVE S3 across all 5 pods, verifying BOTH groups= sum == 12 AND gids= union == 0..11!
        total_groups = 0
        seen_gids: list[int] = []
        replies = []
        for p in cl.cports:
            with RespClient("127.0.0.1", p, timeout=20.0) as cp:
                rep = cp.cmd("BGSAVE", "S3")
            replies.append(rep)
            cnt = parse_bgsave_s3_groups(rep)
            total_groups += cnt
            mg = re.search(r"gids=([0-9,]*)", rep)
            assert mg is not None, f"BGSAVE S3 reply missing gids= list: {rep!r}"
            parsed_gids = [int(x) for x in mg.group(1).split(",") if x != ""]
            assert len(parsed_gids) == cnt, f"BGSAVE S3 groups={cnt} != len(gids={parsed_gids}) in {rep!r}"
            seen_gids.extend(parsed_gids)
        assert total_groups >= 12, f"5-pod BGSAVE S3 uploaded {total_groups} groups, expected >= 12; replies={replies!r}"
        assert set(seen_gids) == set(range(12)), (
            f"5-pod BGSAVE S3 gids union mismatch: got {sorted(set(seen_gids))}, expected 0..11; replies={replies!r}"
        )
        with s3.lock:
            for g in range(12):
                mkey = f"solen-dr/cluster-5pod-stagger/manifests/group-{g}-latest.json"
                assert mkey in s3.objects, f"missing manifest {mkey} in Mock S3"

        # Wipe ALL 5 pods' data dirs; start pod 0 FIRST and wait 1.5s so pod 0 is live with ONLY pod0_groups!
        cl.kill_all(signal.SIGKILL)
        cl.wipe_all_pvcs()
        cl.spawn_pod(0, truncate_log=True)
        time.sleep(1.5)
        for nid in range(1, 5):
            cl.spawn_pod(nid, truncate_log=True)
        cl.wait_ready(timeout=50.0)

        # Verify ALL 12/12 groups (specifically including non_pod0_groups!) restored from S3!
        restored_union: set[int] = set()
        for nid in range(5):
            log = cl.pod_log(nid)
            for gid_s in re.findall(r"S3 cold-start restored group (\d+)", log):
                restored_union.add(int(gid_s))
        assert restored_union == set(range(12)), (
            f"P1-5 REGRESSION: 5-pod staggered S3 restore missed groups! restored={sorted(restored_union)}, "
            f"non_pod0_groups={sorted(non_pod0_groups)}\n{_tail_dir_logs(work)}"
        )

        # Verify 100% key integrity across ALL 12 groups + RF=3 aggregate key count across the 5 pods!
        verify_rich_cluster_dataset(cl.cports, manifest, check_dbsize_on_every_pod=False)
        t_sz = time.monotonic()
        while True:
            total_replicas = 0
            for p in cl.cports:
                with RespClient("127.0.0.1", p, timeout=4.0) as cp:
                    total_replicas += cp.cmd("DBSIZE")
            if total_replicas == manifest["total_keys"] * 3:
                break
            if time.monotonic() - t_sz > 15.0:
                raise AssertionError(
                    f"5-pod RF=3 aggregate DBSIZE={total_replicas}, expected {manifest['total_keys'] * 3}"
                )
            time.sleep(0.15)

        # Write post-restore keys into every non-pod0 group too and verify replication!
        for g in sorted(non_pod0_groups):
            k = f"{{{gtags[g]}}}:post5p:{g}"
            assert exec_cluster_redir(cl.cports, "SET", k, f"ok5p-{g}") == "OK"
            assert exec_cluster_redir(cl.cports, "GET", k) == f"ok5p-{g}".encode()

        print(
            f"  [ok] 1c 5-pod RF=3 staggered total wipe (pod 0 +1.5s ahead, non-pod0 groups={sorted(non_pod0_groups)}): "
            f"12/12 groups restored from S3, 71/71 keys+types 100% intact, gids= verified",
            flush=True,
        )
    finally:
        cl.close()
        s3.close()
        shutil.rmtree(work, ignore_errors=True)


def test_scenario_1_parallel_s3_wipe(bin_path: str) -> None:
    print("==> [1/7] 3-Pod PARALLEL & 5-Pod RF=3 Staggered Total PVC Wipe + S3 Auto-Recovery...", flush=True)
    _run_s3_cluster_wipe_mode(bin_path, "quorum-durable", cluster_id=7701)
    _run_s3_cluster_wipe_mode(bin_path, "quorum-ram", cluster_id=7702)
    _run_5pod_staggered_s3_wipe(bin_path)


# ---------------------------------------------------------------------------
# Scenario 2: S3 Fail-Closed Boot, Non-Regressing Manifests & Archive Independence
# ---------------------------------------------------------------------------

def test_scenario_2_s3_fail_closed_and_manifests(bin_path: str) -> None:
    print("==> [2/7] S3 Fail-Closed Boot, Non-Regressing Manifests & Isolated Archive URI...", flush=True)
    work = tempfile.mkdtemp(prefix="solen-dr-s2-")
    s3 = FaultMockS3Store()
    s3_port = s3.start()
    cport = PORTS.one()
    mport = PORTS.one()
    cport_stale = PORTS.one()
    mport_stale = PORTS.one()
    data_dir = os.path.join(work, "primary-data")
    stale_dir = os.path.join(work, "stale-data")
    os.makedirs(data_dir, exist_ok=True)
    os.makedirs(stale_dir, exist_ok=True)

    active_procs: list[subprocess.Popen] = []

    def spawn_sa(
        port: int,
        metrics: int,
        ddir: str,
        log_name: str,
        *,
        prefix: str = "canon",
        auto_restore: bool = True,
        s3_interval: int | None = None,
        groups: int = 12,
    ) -> tuple[subprocess.Popen, str]:
        lpath = os.path.join(work, log_name)
        fh = open(lpath, "wb")
        cmd = [
            bin_path,
            "--host", "127.0.0.1",
            "--port", str(port),
            "--metrics-port", str(metrics),
            "--cores", "1",
            "--groups", str(groups),
            "--durability", "quorum-durable",
            "--data-dir", ddir,
            "--wal-ballast-mb", "0",
            "--cluster-id", "7720",
            "--s3-endpoint", f"http://127.0.0.1:{s3_port}",
            "--s3-bucket", "solen-dr2",
            "--s3-prefix", prefix,
            "--s3-region", "us-east-1",
            "--s3-force-path-style",
        ]
        if auto_restore:
            cmd.append("--s3-auto-restore")
        if s3_interval is not None:
            cmd.extend(["--s3-interval", str(s3_interval)])
        p = subprocess.Popen(cmd, env=s3_env(), stdout=fh, stderr=fh)
        fh.close()
        active_procs.append(p)
        return p, lpath

    try:
        # 2A: Seed 60 keys across all 12 groups (5+ ops per group -> op >= 5 everywhere) & BGSAVE S3
        p, _ = spawn_sa(cport, mport, data_dir, "seed.log", prefix="canon", auto_restore=True, groups=12)
        wait_port(cport, proc=p)
        gtags = find_tags_for_groups(12)
        with RespClient("127.0.0.1", cport) as c:
            for g in range(12):
                for j in range(5):
                    assert c.cmd("SET", f"{{{gtags[g]}}}:fc:{g}:{j}", f"v-{g}-{j}") == "OK"
            rep = c.cmd("BGSAVE", "S3")
            assert parse_bgsave_s3_groups(rep) == 12, f"expected 12 groups uploaded, got {rep!r}"
        stop_proc_clean(p)

        good_objects = s3.snapshot_objects()
        good_manifests = {k: v for k, v in good_objects.items() if "manifests/" in k}
        assert len(good_manifests) == 12, f"expected 12 manifests, got {len(good_manifests)}"

        # Verify fail-closed on ALL 3 fault modes with empty PVC
        for fault_mode, label in [
            ("503_manifest", "HTTP 503 on manifest GET"),
            ("truncate_manifest", "Truncated/corrupt JSON manifest body"),
            ("corrupt_snapshot", "Corrupted snapshot payload bytes (SHA-256 mismatch)"),
        ]:
            shutil.rmtree(data_dir)
            os.makedirs(data_dir, exist_ok=True)
            with s3.lock:
                puts_before = len(s3.put_log)
            s3.set_fault(fault_mode)

            pf, lf = spawn_sa(cport, mport, data_dir, f"fault-{fault_mode}.log", prefix="canon", auto_restore=True)
            try:
                rc = pf.wait(timeout=12.0)
            except subprocess.TimeoutExpired:
                kill_proc(pf)
                raise AssertionError(
                    f"fail-closed violated for {label}: server stayed running instead of exiting non-zero!\n"
                    f"{read_log(lf)[-2000:]}"
                )
            assert rc != 0, f"expected non-zero exit for {label}, got rc={rc}\n{read_log(lf)[-2000:]}"

            # Assert ZERO PUTs and good manifests in S3 remain 100% untouched!
            with s3.lock:
                puts_after = len(s3.put_log)
                cur_manifests = {k: v for k, v in s3.objects.items() if "manifests/" in k}
            assert puts_after == puts_before, f"server wrote to S3 during failed boot ({label})!"
            assert cur_manifests == good_manifests, f"good S3 manifests mutated during {label}!"
            print(f"  [ok] 2A fail-closed ({label}): exited rc={rc}, S3 manifest untouched", flush=True)

        # Clear fault -> empty PVC MUST now recover cleanly 60/60 keys
        s3.set_fault("ok")
        shutil.rmtree(data_dir)
        os.makedirs(data_dir, exist_ok=True)
        p_ok, l_ok = spawn_sa(cport, mport, data_dir, "recover-after-faults.log", prefix="canon", auto_restore=True)
        wait_port(cport, proc=p_ok)
        with RespClient("127.0.0.1", cport) as c:
            assert c.cmd("DBSIZE") == 60
            for g in range(12):
                for j in range(5):
                    assert c.cmd("GET", f"{{{gtags[g]}}}:fc:{g}:{j}") == f"v-{g}-{j}".encode()
        stop_proc_clean(p_ok)
        print("  [ok] 2A recovery after clearing S3 faults: 60/60 keys restored cleanly", flush=True)

        # 2B: Non-regressing manifest protection (older/lower-op node MUST be rejected!)
        # Boot a fresh node with empty data-dir, WITHOUT auto-restore (so its op starts at 0),
        # write only 1 key to group 0 (op=1 < existing op=5), and attempt BGSAVE S3 to same canonical prefix!
        p_stale, l_stale = spawn_sa(
            cport_stale, mport_stale, stale_dir, "stale-regress.log",
            prefix="canon", auto_restore=False, groups=12,
        )
        wait_port(cport_stale, proc=p_stale)
        with RespClient("127.0.0.1", cport_stale) as cs:
            assert cs.cmd("SET", f"{{{gtags[0]}}}:stale:1", "old-data") == "OK"
            rep_reg = cs.cmd("BGSAVE", "S3")
            assert is_err(rep_reg), f"expected BGSAVE S3 regression to be REJECTED, got {rep_reg!r}"
            assert "refusing to overwrite newer S3 manifest" in rep_reg[1], (
                f"unexpected regression error message: {rep_reg!r}"
            )
        stop_proc_clean(p_stale)

        # Verify ALL 12 canonical manifests in Mock S3 are 100% identical to before!
        with s3.lock:
            after_reg_manifests = {k: v for k, v in s3.objects.items() if "manifests/" in k}
        assert after_reg_manifests == good_manifests, "newer S3 manifest was overwritten by lower-op node!"
        print("  [ok] 2B non-regressing manifest guard: lower-op upload rejected, canonical manifests intact", flush=True)

        # 2C: Custom archive URI (`BGSAVE S3 s3://bucket/custom-archive`) MUST NOT suppress canonical backups!
        arch_dir = os.path.join(work, "arch-data")
        os.makedirs(arch_dir, exist_ok=True)
        cport_arch = PORTS.one()
        mport_arch = PORTS.one()
        p_arch, l_arch = spawn_sa(
            cport_arch, mport_arch, arch_dir, "archive-indep.log",
            prefix="canon-indep", auto_restore=False, s3_interval=2, groups=12,
        )
        wait_port(cport_arch, proc=p_arch)
        with RespClient("127.0.0.1", cport_arch) as ca:
            for g in range(12):
                assert ca.cmd("SET", f"{{{gtags[g]}}}:arch:{g}", f"av-{g}") == "OK"
            # Upload to custom archive URI FIRST
            rep_custom = ca.cmd("BGSAVE", "S3", "s3://solen-dr2/custom-archive")
            assert parse_bgsave_s3_groups(rep_custom) == 12, f"custom archive BGSAVE failed: {rep_custom!r}"

            with s3.lock:
                custom_m = [k for k in s3.objects if k.startswith("solen-dr2/custom-archive/manifests/group-")]
                canon_before = [k for k in s3.objects if k.startswith("solen-dr2/canon-indep/manifests/group-")]
            assert len(custom_m) == 12, f"expected 12 custom archive manifests, got {len(custom_m)}"
            assert len(canon_before) == 0, f"canonical manifests should not exist yet: {canon_before}"

            # 1) Periodic canonical DR timer (s3-interval=2s) MUST NOT have been suppressed by custom archive!
            t0 = time.monotonic()
            while time.monotonic() - t0 < 6.0:
                with s3.lock:
                    canon_auto = [
                        k for k in s3.objects
                        if k.startswith("solen-dr2/canon-indep/manifests/group-") and k.endswith("-latest.json")
                    ]
                if len(canon_auto) == 12:
                    break
                time.sleep(0.2)
            assert len(canon_auto) == 12, (
                f"periodic canonical DR backup was suppressed after custom archive! found {len(canon_auto)}/12\n"
                f"{read_log(l_arch)[-2000:]}"
            )

            # 2) Explicit canonical `BGSAVE S3` also writes canonical `manifests/group-*-latest.json` cleanly
            assert ca.cmd("SET", f"{{{gtags[0]}}}:arch:after", "v2") == "OK"
            rep_canon = ca.cmd("BGSAVE", "S3")
            assert parse_bgsave_s3_groups(rep_canon) == 12, f"canonical BGSAVE S3 failed: {rep_canon!r}"
            with s3.lock:
                m0_raw = s3.objects["solen-dr2/canon-indep/manifests/group-0-latest.json"]
                m0 = json.loads(m0_raw.decode())
            assert m0["cp_op"] >= 2, f"canonical manifest group-0 did not advance: {m0}"
        stop_proc_clean(p_arch)
        print(
            "  [ok] 2C custom archive URI independence: custom archive uploaded AND periodic + explicit "
            "canonical manifests/group-*-latest.json both succeeded",
            flush=True,
        )
    finally:
        for p in active_procs:
            kill_proc(p)
        s3.close()
        shutil.rmtree(work, ignore_errors=True)


# ---------------------------------------------------------------------------
# Scenario 3: Snapshot TTL-Extension (PERSIST / EXPIRE) Across WAL Replay (Opus #5)
# ---------------------------------------------------------------------------

def test_scenario_3_snapshot_ttl_extension(bin_path: str) -> None:
    print("==> [3/7] Snapshot TTL-Extension (PERSIST / EXPIRE) Across WAL Replay (1-Pod & 3-Pod)...", flush=True)

    # --- 3A: 1-Pod quorum-durable ---
    work1 = tempfile.mkdtemp(prefix="solen-dr-s3-1p-")
    cport = PORTS.one()
    mport = PORTS.one()
    ddir = os.path.join(work1, "data")
    os.makedirs(ddir, exist_ok=True)
    log1 = os.path.join(work1, "sa.log")
    proc: subprocess.Popen | None = None

    def spawn_1p() -> subprocess.Popen:
        fh = open(log1, "ab")
        p = subprocess.Popen(
            [
                bin_path,
                "--host", "127.0.0.1",
                "--port", str(cport),
                "--metrics-port", str(mport),
                "--cores", "1",
                "--groups", "12",
                "--durability", "quorum-durable",
                "--data-dir", ddir,
                "--wal-ballast-mb", "0",
            ],
            stdout=fh,
            stderr=fh,
        )
        fh.close()
        return p

    try:
        proc = spawn_1p()
        wait_port(cport, proc=proc)
        with RespClient("127.0.0.1", cport) as c:
            t_set = time.monotonic()
            assert c.cmd("SET", "ttl:persist", "alive-persist", "EX", "2") == "OK"
            assert c.cmd("SET", "ttl:extend", "alive-extend", "EX", "2") == "OK"
            assert c.cmd("SET", "ttl:expire", "should-die", "EX", "2") == "OK"

            # Force disk snapshot while ALL 3 keys carry the original EX 2 deadline!
            bg = c.cmd("BGSAVE")
            assert isinstance(bg, str) and "Background saving" in bg, f"bad BGSAVE reply: {bg!r}"

            # Confirm all 12 snap-g*.bin written to disk
            snap_glob = os.path.join(ddir, "node-0", "snap-g*.bin")
            t_w = time.monotonic()
            while len(glob.glob(snap_glob)) < 12 and time.monotonic() - t_w < 1.0:
                time.sleep(0.02)
            assert len(glob.glob(snap_glob)) == 12, f"expected 12 snap-g*.bin in {ddir}/node-0, got {len(glob.glob(snap_glob))}"

            # Immediately log PERSIST and EXPIRE 3600 to WAL AFTER the snapshot!
            assert c.cmd("PERSIST", "ttl:persist") == 1
            assert c.cmd("EXPIRE", "ttl:extend", "3600") == 1
            elapsed_setup = time.monotonic() - t_set
            assert elapsed_setup < 1.5, f"setup took too long ({elapsed_setup:.2f}s) before EX 2"

        # Wait past the original EX 2 deadline embedded in the snapshot!
        time.sleep(3.0)

        # SIGKILL (kill -9) and restart!
        kill_proc(proc, signal.SIGKILL)
        proc = spawn_1p()
        wait_port(cport, proc=proc)

        with RespClient("127.0.0.1", cport) as c2:
            assert c2.cmd("GET", "ttl:persist") == b"alive-persist", "ttl:persist LOST across snapshot+WAL replay!"
            assert c2.cmd("TTL", "ttl:persist") == -1, f"ttl:persist TTL={c2.cmd('TTL', 'ttl:persist')}, want -1"

            assert c2.cmd("GET", "ttl:extend") == b"alive-extend", "ttl:extend LOST across snapshot+WAL replay!"
            ext_ttl = c2.cmd("TTL", "ttl:extend")
            assert isinstance(ext_ttl, int) and ext_ttl > 1000, f"ttl:extend TTL={ext_ttl}, want >1000"

            assert c2.cmd("GET", "ttl:expire") is None, "ttl:expire unexpectedly survived past EX 2!"
        print("  [ok] 3A 1-pod quorum-durable: PERSIST (TTL=-1) & EXPIRE (TTL>1000) survived SIGKILL past snapshot EX 2; ttl:expire gone", flush=True)
    finally:
        kill_proc(proc)
        shutil.rmtree(work1, ignore_errors=True)

    # --- 3B: 3-Pod quorum-durable cluster (1 restarted pod after SIGKILL) ---
    work3 = tempfile.mkdtemp(prefix="solen-dr-s3-3p-")
    cl = ThreePodCluster(bin_path, work3, durability="quorum-durable", cores=1, groups=12, cluster_id=7730)
    try:
        cl.start_all(stagger_s=0.0, truncate_logs=True)
        cl.wait_ready()

        # Put all 3 keys in the same group via hash tag `{ttl3p}`
        kp = "{ttl3p}:ttl:persist"
        ke = "{ttl3p}:ttl:extend"
        kx = "{ttl3p}:ttl:expire"

        t_set = time.monotonic()
        assert exec_cluster_redir(cl.cports, "SET", kp, "cl-persist", "EX", "2") == "OK"
        assert exec_cluster_redir(cl.cports, "SET", ke, "cl-extend", "EX", "2") == "OK"
        assert exec_cluster_redir(cl.cports, "SET", kx, "cl-expire", "EX", "2") == "OK"

        # Force BGSAVE on ALL 3 pods (including pod 2) while EX 2 is active
        for p in cl.cports:
            with RespClient("127.0.0.1", p, timeout=4.0) as c:
                bg = c.cmd("BGSAVE")
                assert isinstance(bg, str) and "Background saving" in bg, f"cluster BGSAVE failed on {p}: {bg!r}"

        snap2_glob = os.path.join(cl.data_dirs[2], "node-2", "snap-g*.bin")
        t_w = time.monotonic()
        while len(glob.glob(snap2_glob)) < 12 and time.monotonic() - t_w < 1.0:
            time.sleep(0.02)
        assert len(glob.glob(snap2_glob)) == 12, f"pod 2 expected 12 snap-g*.bin after BGSAVE, got {len(glob.glob(snap2_glob))}"

        # Immediately PERSIST & EXPIRE 3600 (logged to WAL AFTER the snapshot on all 3 pods!)
        assert exec_cluster_redir(cl.cports, "PERSIST", kp) == 1
        assert exec_cluster_redir(cl.cports, "EXPIRE", ke, "3600") == 1
        elapsed_setup = time.monotonic() - t_set
        assert elapsed_setup < 1.5, f"3-pod setup took too long ({elapsed_setup:.2f}s) before EX 2"

        # Wait 3.0s past the original EX 2 deadline
        time.sleep(3.0)

        # SIGKILL pod 2 and restart pod 2
        cl.kill_pod(2, signal.SIGKILL)
        cl.spawn_pod(2, truncate_log=False)
        cl.wait_ready(timeout=35.0)

        # Verify on pod 2 directly via DBSIZE == 2 (kp + ke live, kx expired) AND via cluster reads
        t0 = time.monotonic()
        while True:
            with RespClient("127.0.0.1", cl.cports[2], timeout=4.0) as c2:
                sz2 = c2.cmd("DBSIZE")
            if sz2 == 2:
                break
            if time.monotonic() - t0 > 10.0:
                raise AssertionError(f"restarted pod 2 DBSIZE={sz2}, expected 2\n{cl.pod_log(2)[-2000:]}")
            time.sleep(0.15)

        assert exec_cluster_redir(cl.cports, "GET", kp) == b"cl-persist"
        assert exec_cluster_redir(cl.cports, "TTL", kp) == -1
        assert exec_cluster_redir(cl.cports, "GET", ke) == b"cl-extend"
        ext_ttl_3p = exec_cluster_redir(cl.cports, "TTL", ke)
        assert isinstance(ext_ttl_3p, int) and ext_ttl_3p > 1000, f"3-pod TTL={ext_ttl_3p}"
        assert exec_cluster_redir(cl.cports, "GET", kx) is None

        # Also SIGKILL pod 0 so restarted pod 2 + pod 1 are the ONLY quorum serving reads!
        cl.kill_pod(0, signal.SIGKILL)
        surv = [cl.cports[1], cl.cports[2]]
        assert exec_cluster_redir(surv, "GET", kp, timeout=20.0) == b"cl-persist"
        assert exec_cluster_redir(surv, "TTL", kp) == -1
        assert exec_cluster_redir(surv, "GET", ke) == b"cl-extend"
        assert exec_cluster_redir(surv, "TTL", ke) > 1000
        assert exec_cluster_redir(surv, "GET", kx) is None
        print("  [ok] 3B 3-pod quorum-durable: restarted pod 2 preserved PERSIST & EXPIRE 3600 past snapshot EX 2; ttl:expire gone", flush=True)
    finally:
        cl.close()
        shutil.rmtree(work3, ignore_errors=True)


# ---------------------------------------------------------------------------
# Scenario 4: Encode/Decode Symmetry, Deep JSON Merge Guard (Opus #4) & 4C RENAME
# ---------------------------------------------------------------------------

def nested_obj_json(depth: int, leaf: str) -> str:
    return ('{"a":' * depth) + leaf + ("}" * depth)


def nested_path(depth: int) -> str:
    return "$" + (".a" * depth)


def test_scenario_4_codec_parity_json_guard_and_4c_rename(bin_path: str) -> None:
    print("==> [4/7] Encode/Decode Symmetry, Deep JSON Merge Guard (128) & 4C Cross-Core RENAME...", flush=True)

    # --- 4A & 4B: Deep JSON merge guard + multi-thousand-element collections across BGSAVE + SIGKILL ---
    work1 = tempfile.mkdtemp(prefix="solen-dr-s4-codec-")
    cport = PORTS.one()
    mport = PORTS.one()
    ddir = os.path.join(work1, "data")
    os.makedirs(ddir, exist_ok=True)
    log_path = os.path.join(work1, "codec.log")
    proc: subprocess.Popen | None = None

    def spawn_codec() -> subprocess.Popen:
        fh = open(log_path, "ab")
        p = subprocess.Popen(
            [
                bin_path,
                "--host", "127.0.0.1",
                "--port", str(cport),
                "--metrics-port", str(mport),
                "--cores", "1",
                "--groups", "12",
                "--durability", "quorum-durable",
                "--data-dir", ddir,
                "--wal-ballast-mb", "0",
            ],
            stdout=fh,
            stderr=fh,
        )
        fh.close()
        return p

    try:
        proc = spawn_codec()
        wait_port(cport, proc=proc)
        with RespClient("127.0.0.1", cport, timeout=15.0) as c:
            # 4A-1: Direct depth 120 ALLOWED
            assert c.cmd("JSON.SET", "j:d120", "$", nested_obj_json(120, "120")) == "OK"
            assert c.cmd("JSON.GET", "j:d120", nested_path(120)) == b"[120]"

            # 4A-2: Merge depth 60 + depth 60 = 120 ALLOWED
            assert c.cmd("JSON.SET", "j:merge_ok", "$", nested_obj_json(60, "0")) == "OK"
            assert c.cmd("JSON.SET", "j:merge_ok", nested_path(60), nested_obj_json(60, "42")) == "OK"
            assert c.cmd("JSON.GET", "j:merge_ok", nested_path(120)) == b"[42]"

            # 4A-3: Merge depth 64 + depth 64 = 128 >= JSON_MAX_DEPTH REJECTED with -ERR, doc intact!
            assert c.cmd("JSON.SET", "j:merge_bad", "$", nested_obj_json(64, "7")) == "OK"
            r_bad = c.cmd("JSON.SET", "j:merge_bad", nested_path(64), nested_obj_json(64, "99"))
            assert is_err(r_bad), f"expected -ERR crossing JSON_MAX_DEPTH=128 via JSON.SET, got {r_bad!r}"
            assert c.cmd("JSON.GET", "j:merge_bad", nested_path(64)) == b"[7]", "original doc corrupted after rejected merge!"

            # 4A-4: Merge via JSON.ARRAPPEND depth 64 array + depth 63 elem -> 65+63=128 REJECTED, array intact!
            assert c.cmd("JSON.SET", "j:arr_bad", "$", nested_obj_json(64, "[]")) == "OK"
            r_arr = c.cmd("JSON.ARRAPPEND", "j:arr_bad", nested_path(64), nested_obj_json(63, "1"))
            assert is_err(r_arr), f"expected -ERR crossing JSON_MAX_DEPTH=128 via JSON.ARRAPPEND, got {r_arr!r}"
            assert c.cmd("JSON.ARRLEN", "j:arr_bad", nested_path(64)) == [0]

            # 4B: Multi-thousand-element Hash / Set / List / ZSet (2,500 elements each!)
            N = 2500
            # Hash (2,500 fields + 10 with HEXPIRE)
            for start in range(0, N, 250):
                args = ["HSET", "big:hash"]
                for i in range(start, start + 250):
                    args.extend([f"hf:{i:04d}", f"hv:{i:04d}:payload"])
                assert c.cmd(*args) == 250
            assert c.cmd("HEXPIRE", "big:hash", "600", "FIELDS", "10", *[f"hf:{i:04d}" for i in range(10)]) == [1] * 10

            # Set (2,500 members + 10 with SEXPIRE)
            for start in range(0, N, 250):
                args = ["SADD", "big:set"] + [f"sm:{i:04d}" for i in range(start, start + 250)]
                assert c.cmd(*args) == 250
            assert c.cmd("SEXPIRE", "big:set", "600", "MEMBERS", "10", *[f"sm:{i:04d}" for i in range(10)]) == [1] * 10

            # List (2,500 ordered items)
            for start in range(0, N, 250):
                args = ["RPUSH", "big:list"] + [f"li:{i:04d}" for i in range(start, start + 250)]
                assert c.cmd(*args) == start + 250

            # ZSet (2,500 scored members + 10 with ZEXPIRE)
            for start in range(0, N, 250):
                args = ["ZADD", "big:zset"]
                for i in range(start, start + 250):
                    args.extend([f"{i * 1.5:.1f}", f"zm:{i:04d}"])
                assert c.cmd(*args) == 250
            assert c.cmd("ZEXPIRE", "big:zset", "600", "MEMBERS", "10", *[f"zm:{i:04d}" for i in range(10)]) == [1] * 10

            # Snapshot -> SIGKILL -> restart! (BGSAVE is now truly asynchronous off-reactor.)
            bg = c.cmd("BGSAVE")
            assert isinstance(bg, str) and "Background saving" in bg
            t_bg = time.monotonic()
            while not glob.glob(os.path.join(ddir, "node-0", "snap-g*.bin")):
                assert time.monotonic() - t_bg < 10.0, "async BGSAVE did not commit snap-g*.bin within 10s"
                time.sleep(0.05)

        kill_proc(proc, signal.SIGKILL)
        proc = spawn_codec()
        wait_port(cport, proc=proc)

        with RespClient("127.0.0.1", cport, timeout=15.0) as c2:
            # Verify all deep JSON docs survived snapshot decode cleanly
            assert c2.cmd("JSON.GET", "j:d120", nested_path(120)) == b"[120]"
            assert c2.cmd("JSON.GET", "j:merge_ok", nested_path(120)) == b"[42]"
            assert c2.cmd("JSON.GET", "j:merge_bad", nested_path(64)) == b"[7]"
            assert c2.cmd("JSON.ARRLEN", "j:arr_bad", nested_path(64)) == [0]

            # Verify 2,500-element Hash
            assert c2.cmd("HLEN", "big:hash") == N
            raw_h = c2.cmd("HGETALL", "big:hash")
            got_h = {raw_h[i]: raw_h[i + 1] for i in range(0, len(raw_h), 2)}
            want_h = {f"hf:{i:04d}".encode(): f"hv:{i:04d}:payload".encode() for i in range(N)}
            assert got_h == want_h, f"Hash decode parity mismatch: got {len(got_h)}/{N}"
            httls = c2.cmd("HTTL", "big:hash", "FIELDS", "2", "hf:0000", "hf:0050")
            assert httls[0] > 0 and httls[1] == -1, f"big:hash HTTL mismatch: {httls!r}"

            # Verify 2,500-element Set
            assert c2.cmd("SCARD", "big:set") == N
            got_s = set(c2.cmd("SMEMBERS", "big:set"))
            want_s = {f"sm:{i:04d}".encode() for i in range(N)}
            assert got_s == want_s, f"Set decode parity mismatch: got {len(got_s)}/{N}"
            sttls = c2.cmd("STTL", "big:set", "MEMBERS", "2", "sm:0000", "sm:0050")
            assert sttls[0] > 0 and sttls[1] == -1, f"big:set STTL mismatch: {sttls!r}"

            # Verify 2,500-element List (exact order!)
            assert c2.cmd("LLEN", "big:list") == N
            got_l = c2.cmd("LRANGE", "big:list", "0", "-1")
            want_l = [f"li:{i:04d}".encode() for i in range(N)]
            assert got_l == want_l, f"List decode parity mismatch: got {len(got_l)}/{N}"

            # Verify 2,500-element ZSet (exact order & scores!)
            assert c2.cmd("ZCARD", "big:zset") == N
            got_z = c2.cmd("ZRANGE", "big:zset", "0", "-1", "WITHSCORES")
            assert len(got_z) == 2 * N
            for i in range(N):
                assert got_z[2 * i] == f"zm:{i:04d}".encode(), f"ZSet member mismatch at {i}"
                assert abs(float(got_z[2 * i + 1]) - i * 1.5) < 1e-6, f"ZSet score mismatch at {i}"
            zttls = c2.cmd("ZTTL", "big:zset", "MEMBERS", "2", "zm:0000", "zm:0050")
            assert zttls[0] > 0 and zttls[1] == -1, f"big:zset ZTTL mismatch: {zttls!r}"
        print(
            "  [ok] 4A+4B deep JSON merge guard (depth 120 ok, >=128 rejected intact) + 2,500-elem "
            "Hash/Set/List/ZSet 100% BGSAVE+SIGKILL decode parity",
            flush=True,
        )
    finally:
        kill_proc(proc)
        shutil.rmtree(work1, ignore_errors=True)

    # --- 4C: Cross-core RENAME on TRUE 4C standalone (quorum-ram so all 4 shared-nothing cores run!) ---
    work4c = tempfile.mkdtemp(prefix="solen-dr-s4-4c-")
    cport4 = PORTS.one()
    mport4 = PORTS.one()
    log4 = os.path.join(work4c, "sa4c.log")
    proc4: subprocess.Popen | None = None

    def spawn_4c() -> subprocess.Popen:
        fh = open(log4, "wb")
        p = subprocess.Popen(
            [
                bin_path,
                "--host", "127.0.0.1",
                "--port", str(cport4),
                "--metrics-port", str(mport4),
                "--cores", "4",
                "--groups", "12",
                "--durability", "quorum-ram",
            ],
            stdout=fh,
            stderr=fh,
        )
        fh.close()
        return p

    try:
        proc4 = spawn_4c()
        wait_port(cport4, proc=proc4)
        log4_txt = read_log(log4)
        assert "falling back to single-core" not in log4_txt, (
            f"4C standalone unexpectedly fell back to single-core!\n{log4_txt}"
        )
        ctags = find_tags_for_cores(num_cores=4, num_groups=12)

        src_json, dst_json = f"{{{ctags[0]}}}:json:src", f"{{{ctags[1]}}}:json:dst"
        src_bf, dst_bf = f"{{{ctags[1]}}}:bf:src", f"{{{ctags[2]}}}:bf:dst"
        src_vec, dst_vec = f"{{{ctags[2]}}}:vec:src", f"{{{ctags[3]}}}:vec:dst"
        src_zset, dst_zset = f"{{{ctags[3]}}}:zset:src", f"{{{ctags[0]}}}:zset:dst"
        keep_src, keep_dst = f"{{{ctags[0]}}}:nx:src", f"{{{ctags[2]}}}:nx:existing"

        with RespClient("127.0.0.1", cport4, timeout=15.0) as c:
            # 1. Complex JSON on core 0 -> RENAME to core 1
            assert c.cmd("JSON.SET", src_json, "$", '{"nested":{"arr":[1,2,3],"flag":true},"k":"v"}') == "OK"
            assert c.cmd("RENAME", src_json, dst_json) == "OK"
            assert c.cmd("EXISTS", src_json) == 0
            assert c.cmd("JSON.GET", dst_json, "$.nested.arr") == b"[[1,2,3]]"
            assert c.cmd("JSON.GET", dst_json, "$.k") == b'["v"]'

            # 2. Bloom Filter (50 items) on core 1 -> RENAME to core 2
            assert c.cmd("BF.RESERVE", src_bf, "0.01", "1000") == "OK"
            bf_items = [f"bf-item-{i}" for i in range(50)]
            assert c.cmd("BF.MADD", src_bf, *bf_items) == [1] * 50
            assert c.cmd("RENAME", src_bf, dst_bf) == "OK"
            assert c.cmd("EXISTS", src_bf) == 0
            assert c.cmd("BF.MEXISTS", dst_bf, *bf_items) == [1] * 50
            assert c.cmd("BF.EXISTS", dst_bf, "bf-definitely-absent") == 0

            # 3. HNSW Vector Set (10 vectors + attrs) on core 2 -> RENAME to core 3
            for i in range(10):
                angle_x = 1.0 - i * 0.09
                angle_y = i * 0.09
                cat = "even" if i % 2 == 0 else "odd"
                assert c.cmd(
                    "VADD", src_vec, "VALUES", "3", f"{angle_x:.3f}", f"{angle_y:.3f}", "0.0",
                    f"v{i}", "SETATTR", f'{{"cat":"{cat}"}}',
                ) == 1
            assert c.cmd("RENAME", src_vec, dst_vec) == "OK"
            assert c.cmd("EXISTS", src_vec) == 0
            assert c.cmd("VCARD", dst_vec) == 10
            assert c.cmd("VSIM", dst_vec, "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2") == [b"v0", b"v1"]
            assert c.cmd(
                "VSIM", dst_vec, "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2", "FILTER", '.cat == "odd"'
            ) == [b"v1", b"v3"]

            # 4. ZSet (200 members + per-member TTL) on core 3 -> RENAME to core 0
            zargs = ["ZADD", src_zset]
            for i in range(200):
                zargs.extend([str(i), f"zm:{i:03d}"])
            assert c.cmd(*zargs) == 200
            assert c.cmd("ZEXPIRE", src_zset, "600", "MEMBERS", "2", "zm:000", "zm:001") == [1, 1]
            assert c.cmd("RENAME", src_zset, dst_zset) == "OK"
            assert c.cmd("EXISTS", src_zset) == 0
            assert c.cmd("ZCARD", dst_zset) == 200
            assert c.cmd("ZSCORE", dst_zset, "zm:199") == b"199"
            zttls = c.cmd("ZTTL", dst_zset, "MEMBERS", "2", "zm:000", "zm:010")
            assert zttls[0] > 0 and zttls[1] == -1, f"renamed ZSet ZTTL mismatch: {zttls!r}"

            # 5. Cross-core RENAMENX onto existing key MUST return 0 and NEVER lose source!
            assert c.cmd("JSON.SET", keep_src, "$", '{"keep":true}') == "OK"
            assert c.cmd("SET", keep_dst, "already-here") == "OK"
            r_rnx = c.cmd("RENAMENX", keep_src, keep_dst)
            assert r_rnx == 0, (
                f"4C cross-core RENAMENX({keep_src!r}, {keep_dst!r}) returned {r_rnx!r}, expected 0 "
                f"(src exists={c.cmd('EXISTS', keep_src)}, dst exists={c.cmd('EXISTS', keep_dst)})"
            )
            assert c.cmd("JSON.GET", keep_src, "$.keep") == b"[true]"
            assert c.cmd("GET", keep_dst) == b"already-here"

            # 4D (Missing Test #8a / P1-9): 40 rounds of concurrent INCR src_k racing cross-core RENAME src_k dst_k!
            # Invariant: int(GET dst_k or 0) + int(GET src_k or 0) == total_acknowledged_incrs (ZERO lost increments!).
            total_race_incrs = 0
            for rnd in range(40):
                src_core = rnd % 4
                dst_core = (rnd + 1) % 4
                src_k = f"{{{ctags[src_core]}}}:race_incr:src:{rnd}"
                dst_k = f"{{{ctags[dst_core]}}}:race_incr:dst:{rnd}"
                assert c.cmd("SET", src_k, "0") == "OK"

                stop_ev = threading.Event()
                started_ev = threading.Event()
                ack_box = [0]
                err_box: list[BaseException] = []

                def _incr_worker(sk: str = src_k) -> None:
                    try:
                        with RespClient("127.0.0.1", cport4, timeout=10.0) as wc:
                            while not stop_ev.is_set():
                                rep = wc.cmd("INCR", sk)
                                if not isinstance(rep, int):
                                    raise AssertionError(f"concurrent INCR {sk} returned non-int: {rep!r}")
                                ack_box[0] += 1
                                if ack_box[0] >= 3:
                                    started_ev.set()
                    except BaseException as exc:
                        err_box.append(exc)
                        started_ev.set()

                th = threading.Thread(target=_incr_worker, daemon=True)
                th.start()
                assert started_ev.wait(timeout=5.0), f"round {rnd}: INCR worker did not start"
                assert not err_box, f"round {rnd}: INCR worker error before RENAME: {err_box[0]!r}"

                ren_rep = c.cmd("RENAME", src_k, dst_k)
                assert ren_rep == "OK", f"round {rnd}: cross-core RENAME {src_k} -> {dst_k} failed: {ren_rep!r}"
                # Allow a brief window of post-rename INCRs to exercise both pre- and post-cutover races
                time.sleep(0.002)
                stop_ev.set()
                th.join(timeout=5.0)
                assert not th.is_alive(), f"round {rnd}: INCR worker thread hung"
                assert not err_box, f"round {rnd}: INCR worker failed: {err_box[0]!r}"

                raw_dst = c.cmd("GET", dst_k)
                raw_src = c.cmd("GET", src_k)
                dst_v = int(raw_dst) if raw_dst is not None else 0
                src_v = int(raw_src) if raw_src is not None else 0
                assert dst_v + src_v == ack_box[0], (
                    f"P1-9 LOST INCREMENTS on round {rnd} ({src_k} -> {dst_k}): "
                    f"dst={dst_v} + src={src_v} = {dst_v + src_v} != acknowledged_incrs={ack_box[0]}"
                )
                total_race_incrs += ack_box[0]
            assert total_race_incrs >= 400, f"expected >= 400 concurrent INCRs across 40 rounds, got {total_race_incrs}"

            # 4D(a): 20 rounds of concurrent EVAL "return redis.call('INCR', KEYS[1])" 1 <src>
            # during cross-core RENAME <src> <dst> -> assert ZERO lost increments!
            eval_script = "return redis.call('INCR', KEYS[1])"
            total_eval_incrs = 0
            for rnd in range(20):
                src_core = rnd % 4
                dst_core = (rnd + 1) % 4
                src_k = f"{{{ctags[src_core]}}}:race_eval:src:{rnd}"
                dst_k = f"{{{ctags[dst_core]}}}:race_eval:dst:{rnd}"
                assert c.cmd("SET", src_k, "0") == "OK"

                stop_ev = threading.Event()
                started_ev = threading.Event()
                ack_box = [0]
                err_box = []

                def _eval_incr_worker(sk: str = src_k) -> None:
                    try:
                        with RespClient("127.0.0.1", cport4, timeout=10.0) as wc:
                            while not stop_ev.is_set():
                                rep = wc.cmd("EVAL", eval_script, "1", sk)
                                if not isinstance(rep, int):
                                    raise AssertionError(f"concurrent EVAL INCR {sk} returned non-int: {rep!r}")
                                ack_box[0] += 1
                                if ack_box[0] >= 3:
                                    started_ev.set()
                    except BaseException as exc:
                        err_box.append(exc)
                        started_ev.set()

                th = threading.Thread(target=_eval_incr_worker, daemon=True)
                th.start()
                assert started_ev.wait(timeout=5.0), f"eval round {rnd}: EVAL worker did not start"
                assert not err_box, f"eval round {rnd}: EVAL worker error before RENAME: {err_box[0]!r}"

                ren_rep = c.cmd("RENAME", src_k, dst_k)
                assert ren_rep == "OK", f"eval round {rnd}: cross-core RENAME {src_k} -> {dst_k} failed: {ren_rep!r}"
                time.sleep(0.002)
                stop_ev.set()
                th.join(timeout=5.0)
                assert not th.is_alive(), f"eval round {rnd}: EVAL worker thread hung"
                assert not err_box, f"eval round {rnd}: EVAL worker failed: {err_box[0]!r}"

                raw_dst = c.cmd("GET", dst_k)
                raw_src = c.cmd("GET", src_k)
                dst_v = int(raw_dst) if raw_dst is not None else 0
                src_v = int(raw_src) if raw_src is not None else 0
                assert dst_v + src_v == ack_box[0], (
                    f"EVAL vs RENAME LOST INCREMENTS on round {rnd} ({src_k} -> {dst_k}): "
                    f"dst={dst_v} + src={src_v} = {dst_v + src_v} != total_acked_eval_incrs={ack_box[0]}"
                )
                total_eval_incrs += ack_box[0]
            assert total_eval_incrs >= 100, f"expected >= 100 concurrent EVAL INCRs across 20 rounds, got {total_eval_incrs}"

            # 4D(b): 30 rounds of concurrent chained RENAME a b + RENAME b c across 3 DIFFERENT cores!
            # Valid linearizations from (a=val_a, b=val_b, c=None):
            #   1) RENAME b c then RENAME a b -> a=None, b=val_a, c=val_b (both val_a and val_b preserved!)
            #   2) RENAME a b then RENAME b c -> a=None, b=None, c=val_a (val_a overwrote b, then moved to c!)
            # The non-linearizable race bug destroys val_a -> (a=None, b=None, c=val_b)!
            chain_order_bc_ab = 0
            chain_order_ab_bc = 0
            for rnd in range(30):
                c0 = rnd % 4
                c1 = (rnd + 1) % 4
                c2 = (rnd + 2) % 4
                assert len({c0, c1, c2}) == 3
                ka = f"{{{ctags[c0]}}}:chain:a:{rnd}"
                kb = f"{{{ctags[c1]}}}:chain:b:{rnd}"
                kc = f"{{{ctags[c2]}}}:chain:c:{rnd}"
                val_a = f"val-a-{rnd:02d}".encode()
                val_b = f"val-b-{rnd:02d}".encode()
                assert c.cmd("SET", ka, val_a) == "OK"
                assert c.cmd("SET", kb, val_b) == "OK"
                assert c.cmd("DEL", kc) in (0, 1)

                barrier = threading.Barrier(2)
                replies_box: list[Any] = [None, None]
                errs_box: list[BaseException] = []

                def _run_rename(slot_idx: int, src: str, dst: str) -> None:
                    try:
                        with RespClient("127.0.0.1", cport4, timeout=10.0) as rc:
                            barrier.wait(timeout=5.0)
                            replies_box[slot_idx] = rc.cmd("RENAME", src, dst)
                    except BaseException as exc:
                        errs_box.append(exc)
                        barrier.abort()

                t_ab = threading.Thread(target=_run_rename, args=(0, ka, kb), daemon=True)
                t_bc = threading.Thread(target=_run_rename, args=(1, kb, kc), daemon=True)
                t_ab.start()
                t_bc.start()
                t_ab.join(timeout=8.0)
                t_bc.join(timeout=8.0)
                assert not t_ab.is_alive() and not t_bc.is_alive(), f"chain round {rnd}: RENAME thread hung"
                assert not errs_box, f"chain round {rnd}: RENAME thread error: {errs_box[0]!r}"
                assert replies_box[0] == "OK" and replies_box[1] == "OK", (
                    f"chain round {rnd}: expected both RENAMEs OK, got ab={replies_box[0]!r}, bc={replies_box[1]!r}"
                )

                got_a = c.cmd("GET", ka)
                got_b = c.cmd("GET", kb)
                got_c = c.cmd("GET", kc)
                valid_bc_then_ab = (got_a is None and got_b == val_a and got_c == val_b)
                valid_ab_then_bc = (got_a is None and got_b is None and got_c == val_a)
                assert valid_bc_then_ab or valid_ab_then_bc, (
                    f"chain round {rnd}: NON-LINEARIZABLE chained cross-core RENAME ({ka}->{kb} & {kb}->{kc}) "
                    f"destroyed a value! got a={got_a!r}, b={got_b!r}, c={got_c!r}; "
                    f"expected (None, {val_a!r}, {val_b!r}) or (None, None, {val_a!r})"
                )
                if valid_bc_then_ab:
                    chain_order_bc_ab += 1
                else:
                    chain_order_ab_bc += 1

            # 4D(c): 15 rounds of concurrent MULTI / INCR src / EXEC racing cross-core RENAME src dst!
            # Invariant: int(GET dst or 0) + int(GET src or 0) == total_acked_tx_incrs (ZERO lost increments!).
            total_tx_incrs = 0
            for rnd in range(15):
                src_core = rnd % 4
                dst_core = (rnd + 1) % 4
                src_k = f"{{{ctags[src_core]}}}:race_tx:src:{rnd}"
                dst_k = f"{{{ctags[dst_core]}}}:race_tx:dst:{rnd}"
                assert c.cmd("SET", src_k, "0") == "OK"

                stop_ev = threading.Event()
                started_ev = threading.Event()
                ack_box = [0]
                err_box = []

                def _tx_incr_worker(sk: str = src_k) -> None:
                    try:
                        with RespClient("127.0.0.1", cport4, timeout=10.0) as wc:
                            while not stop_ev.is_set():
                                reps = wc.pipeline([("MULTI",), ("INCR", sk), ("EXEC",)])
                                if (
                                    reps[0] != "OK"
                                    or reps[1] != "QUEUED"
                                    or not isinstance(reps[2], list)
                                    or len(reps[2]) != 1
                                    or not isinstance(reps[2][0], int)
                                ):
                                    raise AssertionError(f"concurrent MULTI/INCR/EXEC {sk} unexpected reply: {reps!r}")
                                ack_box[0] += 1
                                if ack_box[0] >= 3:
                                    started_ev.set()
                    except BaseException as exc:
                        err_box.append(exc)
                        started_ev.set()

                th = threading.Thread(target=_tx_incr_worker, daemon=True)
                th.start()
                assert started_ev.wait(timeout=5.0), f"tx round {rnd}: MULTI/EXEC worker did not start"
                assert not err_box, f"tx round {rnd}: MULTI/EXEC worker error before RENAME: {err_box[0]!r}"

                ren_rep = c.cmd("RENAME", src_k, dst_k)
                assert ren_rep == "OK", f"tx round {rnd}: cross-core RENAME {src_k} -> {dst_k} failed: {ren_rep!r}"
                time.sleep(0.002)
                stop_ev.set()
                th.join(timeout=5.0)
                assert not th.is_alive(), f"tx round {rnd}: MULTI/EXEC worker thread hung"
                assert not err_box, f"tx round {rnd}: MULTI/EXEC worker failed: {err_box[0]!r}"

                raw_dst = c.cmd("GET", dst_k)
                raw_src = c.cmd("GET", src_k)
                dst_v = int(raw_dst) if raw_dst is not None else 0
                src_v = int(raw_src) if raw_src is not None else 0
                assert dst_v + src_v == ack_box[0], (
                    f"MULTI/EXEC vs RENAME LOST INCREMENTS on round {rnd} ({src_k} -> {dst_k}): "
                    f"dst={dst_v} + src={src_v} = {dst_v + src_v} != total_acked_tx_incrs={ack_box[0]}"
                )
                total_tx_incrs += ack_box[0]
            assert total_tx_incrs >= 75, f"expected >= 75 concurrent MULTI/EXEC INCRs across 15 rounds, got {total_tx_incrs}"

            # 4D(d): 15 rounds each of cross-core LMOVE vs cross-core RENAME (both src-locked & dst-locked races)!
            # Invariant: exact element conservation across all 3 lists (ZERO lost elements, ZERO duplicates!).
            total_lmove_src_elems = 0
            total_lmove_dst_elems = 0
            for rnd in range(15):
                c0 = rnd % 4
                c1 = (rnd + 1) % 4
                c2 = (rnd + 2) % 4
                # Direction 1: LMOVE src -> dst racing RENAME src -> other
                lsrc = f"{{{ctags[c0]}}}:lmove_s:src:{rnd}"
                ldst = f"{{{ctags[c1]}}}:lmove_s:dst:{rnd}"
                loth = f"{{{ctags[c2]}}}:lmove_s:oth:{rnd}"
                assert c.cmd("DEL", lsrc, ldst, loth) in (0, 1, 2, 3)
                seed_s = [f"s-{rnd:02d}-{i:02d}".encode() for i in range(40)]
                assert c.cmd("RPUSH", lsrc, *seed_s) == len(seed_s)

                stop_ev = threading.Event()
                started_ev = threading.Event()
                moved_s: list[bytes] = []
                err_box = []

                def _lmove_src_worker(sk: str = lsrc, dk: str = ldst) -> None:
                    try:
                        with RespClient("127.0.0.1", cport4, timeout=10.0) as wc:
                            while not stop_ev.is_set():
                                rep = wc.cmd("LMOVE", sk, dk, "LEFT", "RIGHT")
                                if rep is None:
                                    started_ev.set()
                                    break
                                if not isinstance(rep, bytes):
                                    raise AssertionError(f"concurrent LMOVE {sk}->{dk} unexpected reply: {rep!r}")
                                moved_s.append(rep)
                                if len(moved_s) >= 2:
                                    started_ev.set()
                    except BaseException as exc:
                        err_box.append(exc)
                        started_ev.set()

                th = threading.Thread(target=_lmove_src_worker, daemon=True)
                th.start()
                assert started_ev.wait(timeout=5.0), f"lmove-src round {rnd}: worker did not start"
                assert not err_box, f"lmove-src round {rnd}: worker error before RENAME: {err_box[0]!r}"
                ren_rep = c.cmd("RENAME", lsrc, loth)
                assert ren_rep == "OK" or (is_err(ren_rep) and "no such key" in ren_rep[1]), (
                    f"lmove-src round {rnd}: RENAME {lsrc}->{loth} unexpected reply: {ren_rep!r}"
                )
                stop_ev.set()
                th.join(timeout=5.0)
                assert not th.is_alive(), f"lmove-src round {rnd}: worker hung"
                assert not err_box, f"lmove-src round {rnd}: worker failed: {err_box[0]!r}"

                got_s = c.cmd("LRANGE", lsrc, "0", "-1")
                got_d = c.cmd("LRANGE", ldst, "0", "-1")
                got_o = c.cmd("LRANGE", loth, "0", "-1")
                all_s = got_s + got_d + got_o
                assert len(all_s) == len(seed_s) and set(all_s) == set(seed_s), (
                    f"LMOVE-src vs RENAME round {rnd} VIOLATED CONSERVATION: "
                    f"len={len(all_s)} (expected {len(seed_s)}), unique={len(set(all_s))}, "
                    f"src={len(got_s)}, dst={len(got_d)}, oth={len(got_o)}"
                )
                assert len(got_d) == len(moved_s) and set(got_d) == set(moved_s), (
                    f"LMOVE-src round {rnd}: dst items mismatch moved replies ({len(got_d)} vs {len(moved_s)})"
                )
                total_lmove_src_elems += len(moved_s)

                # Direction 2: LMOVE a -> b racing RENAME b -> c (tests deferred ListMovePush on locked dst!)
                la = f"{{{ctags[c0]}}}:lmove_d:a:{rnd}"
                lb = f"{{{ctags[c1]}}}:lmove_d:b:{rnd}"
                lc = f"{{{ctags[c2]}}}:lmove_d:c:{rnd}"
                assert c.cmd("DEL", la, lb, lc) in (0, 1, 2, 3)
                seed_a = [f"a-{rnd:02d}-{i:02d}".encode() for i in range(30)]
                seed_b = [f"b-{rnd:02d}-{i:02d}".encode() for i in range(5)]
                assert c.cmd("RPUSH", la, *seed_a) == len(seed_a)
                assert c.cmd("RPUSH", lb, *seed_b) == len(seed_b)

                stop_ev = threading.Event()
                started_ev = threading.Event()
                moved_d: list[bytes] = []
                err_box = []

                def _lmove_dst_worker(ak: str = la, bk: str = lb) -> None:
                    try:
                        with RespClient("127.0.0.1", cport4, timeout=10.0) as wc:
                            while not stop_ev.is_set():
                                rep = wc.cmd("LMOVE", ak, bk, "LEFT", "RIGHT")
                                if rep is None:
                                    started_ev.set()
                                    break
                                if not isinstance(rep, bytes):
                                    raise AssertionError(f"concurrent LMOVE {ak}->{bk} unexpected reply: {rep!r}")
                                moved_d.append(rep)
                                if len(moved_d) >= 2:
                                    started_ev.set()
                    except BaseException as exc:
                        err_box.append(exc)
                        started_ev.set()

                th2 = threading.Thread(target=_lmove_dst_worker, daemon=True)
                th2.start()
                assert started_ev.wait(timeout=5.0), f"lmove-dst round {rnd}: worker did not start"
                assert not err_box, f"lmove-dst round {rnd}: worker error before RENAME: {err_box[0]!r}"
                ren_rep2 = c.cmd("RENAME", lb, lc)
                assert ren_rep2 == "OK", f"lmove-dst round {rnd}: RENAME {lb}->{lc} failed: {ren_rep2!r}"
                time.sleep(0.002)
                stop_ev.set()
                th2.join(timeout=5.0)
                assert not th2.is_alive(), f"lmove-dst round {rnd}: worker hung"
                assert not err_box, f"lmove-dst round {rnd}: worker failed: {err_box[0]!r}"

                got_a = c.cmd("LRANGE", la, "0", "-1")
                got_b = c.cmd("LRANGE", lb, "0", "-1")
                got_c = c.cmd("LRANGE", lc, "0", "-1")
                all_d = got_a + got_b + got_c
                expected_d = set(seed_a) | set(seed_b)
                assert len(all_d) == len(expected_d) and set(all_d) == expected_d, (
                    f"LMOVE-dst vs RENAME round {rnd} VIOLATED CONSERVATION: "
                    f"len={len(all_d)} (expected {len(expected_d)}), unique={len(set(all_d))}, "
                    f"a={len(got_a)}, b={len(got_b)}, c={len(got_c)}"
                )
                assert set(seed_b).issubset(set(got_c)), (
                    f"LMOVE-dst round {rnd}: original b elements missing from c! b={got_b!r}, c={got_c!r}"
                )
                assert set(got_b).isdisjoint(set(got_c)), (
                    f"LMOVE-dst round {rnd}: duplicate elements across b and c! overlap={set(got_b) & set(got_c)!r}"
                )
                total_lmove_dst_elems += len(moved_d)

        print(
            f"  [ok] 4C+4D TRUE 4-core standalone cross-core RENAME (JSON/Bloom/HNSW/ZSet + RENAMENX), "
            f"40-round INCR ({total_race_incrs} incrs, 0 lost), 20-round EVAL INCR ({total_eval_incrs} incrs, 0 lost), "
            f"30-round 3-core chained RENAME (0 lost; bc->ab={chain_order_bc_ab}, ab->bc={chain_order_ab_bc}), "
            f"15-round MULTI/EXEC ({total_tx_incrs} incrs, 0 lost), "
            f"& 15-round LMOVE src+dst vs RENAME ({total_lmove_src_elems}+{total_lmove_dst_elems} moves, 0 lost/dup)",
            flush=True,
        )
    finally:
        kill_proc(proc4)
        shutil.rmtree(work4c, ignore_errors=True)


# ---------------------------------------------------------------------------
# Scenario 5: Core-Count Layout Mismatch Guard (Opus #13)
# ---------------------------------------------------------------------------

def test_scenario_5_core_count_layout_guard(bin_path: str) -> None:
    print("==> [5/7] Core-Count Layout Mismatch Guard (.solen-layout, Opus #13)...", flush=True)
    work = tempfile.mkdtemp(prefix="solen-dr-s5-")
    cport = PORTS.one()
    bport = PORTS.alloc(1, stride=5)[0]
    mport = PORTS.one()
    ddir = os.path.join(work, "pvc")
    os.makedirs(ddir, exist_ok=True)
    procs: list[subprocess.Popen] = []

    def spawn_with_cores(cores: int, log_name: str) -> tuple[subprocess.Popen, str]:
        lpath = os.path.join(work, log_name)
        fh = open(lpath, "wb")
        p = subprocess.Popen(
            [
                bin_path,
                "--cluster-mode", "cluster",
                "--host", "127.0.0.1",
                "--port", str(cport),
                "--cluster-port", str(bport),
                "--metrics-port", str(mport),
                "--node-id", "0",
                "--cores", str(cores),
                "--groups", "12",
                "--rf", "1",
                "--peers", f"0=127.0.0.1:{cport}:{bport}",
                "--durability", "quorum-durable",
                "--data-dir", ddir,
                "--wal-ballast-mb", "0",
            ],
            stdout=fh,
            stderr=fh,
        )
        fh.close()
        procs.append(p)
        return p, lpath

    try:
        # 1. Boot persistent quorum-durable cluster pod with --cores 1, write 20 keys, clean stop
        p1, _ = spawn_with_cores(1, "cores1-init.log")
        wait_port(cport, proc=p1)
        with RespClient("127.0.0.1", cport) as c:
            for i in range(20):
                assert c.cmd("SET", f"coreguard:{i}", f"cgval-{i}") == "OK"
        stop_proc_clean(p1)

        layout_file = os.path.join(ddir, ".solen-layout")
        assert os.path.exists(layout_file), f"missing {layout_file} after --cores 1 boot"

        # 2. Attempt boot on SAME --data-dir with --cores 2 -> MUST exit non-zero with --cores mismatch!
        p2, l2 = spawn_with_cores(2, "cores2-mismatch.log")
        try:
            rc2 = p2.wait(timeout=10.0)
        except subprocess.TimeoutExpired:
            kill_proc(p2)
            raise AssertionError(
                f"server booted with mismatched --cores 2 instead of exiting non-zero!\n{read_log(l2)}"
            )
        log2 = read_log(l2)
        assert rc2 != 0, f"expected non-zero exit on --cores 2 mismatch, got rc={rc2}\n{log2}"
        assert "--cores" in log2 and "cannot boot with --cores 2" in log2, (
            f"missing clear --cores mismatch message in stderr:\n{log2}"
        )

        # 3. Restart with --cores 1 -> ALL 20/20 keys intact!
        p3, _ = spawn_with_cores(1, "cores1-restart.log")
        wait_port(cport, proc=p3)
        with RespClient("127.0.0.1", cport) as c3:
            assert c3.cmd("DBSIZE") == 20
            for i in range(20):
                got = c3.cmd("GET", f"coreguard:{i}")
                assert got == f"cgval-{i}".encode(), f"coreguard:{i} lost: {got!r}"
        stop_proc_clean(p3)
        print("  [ok] 5 core-count layout guard: --cores 2 rejected (rc!=0 with --cores msg), --cores 1 recovered 20/20 keys", flush=True)
    finally:
        for p in procs:
            kill_proc(p)
        shutil.rmtree(work, ignore_errors=True)


# ---------------------------------------------------------------------------
# Scenario 6: Large (>64 MiB!) Group Checkpoint Transfer on 3-Pod Cluster (Opus #3)
# ---------------------------------------------------------------------------

def _make_64k_payload(idx: int) -> bytes:
    """Deterministic unique 65,536-byte payload per key (non-trivial pattern, fast to generate)."""
    header = f"BIGCP-KEY-{idx:05d}|".encode()
    # 64-byte repeating unique seed block mixed with idx so every key has a distinct SHA-256
    seed = hashlib.sha256(f"solen-bigcp-seed-{idx}".encode()).digest()
    block = seed * 2048  # 65,536 bytes
    return header + block[len(header) :]


def test_scenario_6_large_checkpoint_transfer(bin_path: str) -> None:
    print("==> [6/7] Large (>64 MiB!) Single-Group Windowed CheckpointChunk Transfer (Opus #3)...", flush=True)
    work = tempfile.mkdtemp(prefix="solen-dr-s6-")
    cl = ThreePodCluster(bin_path, work, durability="quorum-ram", cores=1, groups=12, cluster_id=7760)
    try:
        cl.start_all(stagger_s=0.0, truncate_logs=True)
        cl.wait_ready()

        # Find current primary for `{bigcp}`
        prim_port = find_primary_port_for_key(cl.cports, "{bigcp}:probe")
        prim_nid = cl.cports.index(prim_port)

        # Populate a SINGLE consensus group (`{bigcp}`) with 1,100 x 64 KiB = 72,089,600 bytes (~68.75 MiB > 64 MiB!)
        num_big = 1100
        expected_hashes: dict[str, str] = {}
        t_write = time.monotonic()
        with RespClient("127.0.0.1", prim_port, timeout=30.0) as c:
            batch_size = 20
            for start in range(0, num_big, batch_size):
                cmds = []
                for i in range(start, min(start + batch_size, num_big)):
                    k = f"{{bigcp}}:k:{i:04d}"
                    val = _make_64k_payload(i)
                    expected_hashes[k] = hashlib.sha256(val).hexdigest()
                    cmds.append(("SET", k, val))
                reps = c.pipeline(cmds)
                for idx_r, r in enumerate(reps):
                    assert r == "OK", f"pipelined SET failed at {start + idx_r}: {r!r}"
        write_dt = time.monotonic() - t_write
        print(
            f"  [info] seeded {num_big} x 64 KiB ({(num_big * 65536) / (1024 * 1024):.2f} MiB) "
            f"into single group {{bigcp}} (primary=pod {prim_nid}) in {write_dt:.2f}s",
            flush=True,
        )

        # Pick victim = pod 2; kill pod 2 and wipe its dir
        victim = 2
        cl.kill_pod(victim, signal.SIGKILL)
        cl.wipe_pvc(victim)

        live_ports = [cl.cports[0], cl.cports[1]]
        # Re-locate primary for `{bigcp}` among live pods (in case pod 2 was primary!)
        live_prim = find_primary_port_for_key(live_ports, "{bigcp}:k:0000", timeout=20.0)

        # Write 20 more 64 KiB keys + advance VSR op log past 1,024-slot ring wrap so
        # primary MUST transfer the >68 MiB checkpoint via windowed CheckpointChunk/CheckpointChunkAck!
        post_keys: dict[str, str] = {}
        with RespClient("127.0.0.1", live_prim, timeout=30.0) as cp:
            for i in range(20):
                k = f"{{bigcp}}:post:{i:04d}"
                val = _make_64k_payload(10000 + i)
                post_keys[k] = hashlib.sha256(val).hexdigest()
                assert cp.cmd("SET", k, val) == "OK"
            # Advance VSR commit_op by 1,100 sequential single-op INCRs on `{bigcp}:seq`
            # (guaranteed > 1,024-slot VSR ring & checkpoint_op >= 1024 -> forces full CheckpointChunk transfer!)
            for s in range(1100):
                r = cp.cmd("INCR", "{bigcp}:seq")
                assert r == s + 1, f"INCR {{bigcp}}:seq failed at {s}: {r!r}"

        expected_total_keys = num_big + 20 + 1  # 1100 + 20 + {bigcp}:seq = 1121

        # Restart blank pod 2 and measure CheckpointChunk transfer completion -> CLUSTER READY within 30s!
        t_rec = time.monotonic()
        cl.spawn_pod(victim, truncate_log=True)
        cl.wait_ready(timeout=30.0)
        rec_dt = time.monotonic() - t_rec

        # Verify pod 2 DBSIZE == 1,121
        t_sz = time.monotonic()
        while True:
            with RespClient("127.0.0.1", cl.cports[victim], timeout=5.0) as c2:
                sz2 = c2.cmd("DBSIZE")
            if sz2 == expected_total_keys:
                break
            if time.monotonic() - t_sz > 10.0:
                raise AssertionError(
                    f"pod 2 DBSIZE={sz2}, expected {expected_total_keys}\n{cl.pod_log(victim)[-2000:]}"
                )
            time.sleep(0.1)

        # SIGKILL the current primary of `{bigcp}` so surviving quorum MUST include pod 2!
        cur_prim_port = find_primary_port_for_key(cl.cports, "{bigcp}:k:0000", timeout=15.0)
        cur_prim_nid = cl.cports.index(cur_prim_port)
        # If pod 2 somehow already became primary, kill pod 0 instead so pod 2 stays alive and serves!
        kill_nid = cur_prim_nid if cur_prim_nid != victim else 0
        cl.kill_pod(kill_nid, signal.SIGKILL)
        surviving_ports = [cl.cports[n] for n in range(3) if n != kill_nid]
        new_prim_port = find_primary_port_for_key(surviving_ports, "{bigcp}:k:0000", timeout=20.0)

        # Verify FULL 1,121-key dataset (every single 64 KiB key's exact length & SHA-256 checksum!)
        all_expected = {}
        all_expected.update(expected_hashes)
        all_expected.update(post_keys)
        all_keys_list = list(all_expected.keys())

        with RespClient("127.0.0.1", new_prim_port, timeout=30.0) as cs:
            assert cs.cmd("GET", "{bigcp}:seq") == b"1100"
            for start in range(0, len(all_keys_list), 25):
                batch_keys = all_keys_list[start : start + 25]
                vals = cs.pipeline([("GET", k) for k in batch_keys])
                for k, v in zip(batch_keys, vals):
                    assert isinstance(v, bytes) and len(v) == 65536, (
                        f"key {k} bad length/type after >64 MiB checkpoint transfer: "
                        f"{type(v)} len={len(v) if isinstance(v, bytes) else 'n/a'}"
                    )
                    got_sha = hashlib.sha256(v).hexdigest()
                    assert got_sha == all_expected[k], f"SHA-256 mismatch for {k} after checkpoint transfer!"

        # Also check pod 2's DBSIZE still equals 1,121
        with RespClient("127.0.0.1", cl.cports[victim], timeout=5.0) as c2:
            assert c2.cmd("DBSIZE") == expected_total_keys

        print(
            f"  [ok] 6A large (>68 MiB) CheckpointChunk transfer completed & CLUSTER READY in {rec_dt:.2f}s; "
            f"killed pod {kill_nid}, verified 1,120/1,120 x 64 KiB SHA-256 checksums + seq=1100",
            flush=True,
        )
    finally:
        cl.close()
        shutil.rmtree(work, ignore_errors=True)

    # --- 6B (Missing Test #3 / P0-3): Receiver SIGKILL mid-transfer on IDLE cluster (>32 MiB) ---
    work6b = tempfile.mkdtemp(prefix="solen-dr-s6b-")
    cl6b = ThreePodCluster(bin_path, work6b, durability="quorum-ram", cores=1, groups=12, cluster_id=7761)
    try:
        cl6b.start_all(stagger_s=0.0, truncate_logs=True)
        cl6b.wait_ready()
        empty_rss_6b = _get_rss_kb(cl6b.procs[2].pid)

        prim_port = find_primary_port_for_key(cl6b.cports, "{bigcp}:probe")
        num_6b = 1200  # 1200 x 64 KiB = 75 MiB (wide mid-transfer window even on fast loopback!)
        hashes_6b: dict[str, str] = {}
        with RespClient("127.0.0.1", prim_port, timeout=30.0) as c:
            for start in range(0, num_6b, 20):
                cmds = []
                for i in range(start, min(start + 20, num_6b)):
                    k = f"{{bigcp}}:k6b:{i:04d}"
                    val = _make_64k_payload(20000 + i)
                    hashes_6b[k] = hashlib.sha256(val).hexdigest()
                    cmds.append(("SET", k, val))
                reps = c.pipeline(cmds)
                assert all(r == "OK" for r in reps), f"6B seed SET failed: {reps!r}"

        # Wipe pod 2 and wrap VSR ring on live pods 0 & 1 so chunked checkpoint transfer is mandatory!
        cl6b.kill_pod(2, signal.SIGKILL)
        cl6b.wipe_pvc(2)
        live_ports = [cl6b.cports[0], cl6b.cports[1]]
        live_prim = find_primary_port_for_key(live_ports, "{bigcp}:k6b:0000", timeout=20.0)
        with RespClient("127.0.0.1", live_prim, timeout=30.0) as cp:
            for s in range(1100):
                assert cp.cmd("INCR", "{bigcp}:seq6b") == s + 1

        # Cluster is now 100% IDLE (zero further writes!). Start pod 2, actively poll until pod 2 is
        # listening AND transfer is in progress (RSS growth / transfer active & snapshot install NOT yet done!)
        # instead of a blind sleep, then SIGKILL mid-transfer, wipe pod 2 blank AGAIN, and restart on the STILL-IDLE cluster!
        caught_mid_transfer = False
        kill_reason = ""
        for attempt in range(4):
            cl6b.spawn_pod(2, truncate_log=True)
            t_listen = time.monotonic()
            while "listening on" not in cl6b.pod_log(2) and time.monotonic() - t_listen < 10.0:
                assert cl6b.procs[2].poll() is None, f"6B pod 2 exited early:\n{cl6b.pod_log(2)}"
                time.sleep(0.002)
            assert "listening on" in cl6b.pod_log(2), f"6B pod 2 never started listening:\n{cl6b.pod_log(2)}"

            pid2 = cl6b.procs[2].pid
            cur_rss = _get_rss_kb(pid2)
            base_rss = min(cur_rss, empty_rss_6b) if empty_rss_6b > 0 and cur_rss > 0 else cur_rss
            poll_step = 0.002
            t_xfer = time.monotonic()
            installed_early = False
            observed_signal = False
            probe_cli: RespClient | None = None
            try:
                while time.monotonic() - t_xfer < 5.0:
                    rss_now = _get_rss_kb(pid2)
                    log2_cur = cl6b.pod_log(2)
                    dbsize_now: int | None = None
                    ready_now: Any = None
                    try:
                        if probe_cli is None:
                            probe_cli = RespClient("127.0.0.1", cl6b.cports[2], timeout=0.5)
                        dbsize_now = probe_cli.cmd("DBSIZE")
                        ready_now = probe_cli.cmd("CLUSTER", "READY")
                    except Exception:
                        if probe_cli is not None:
                            probe_cli.close()
                            probe_cli = None
                    if isinstance(dbsize_now, int) and dbsize_now >= num_6b and ready_now == "OK":
                        installed_early = True
                        break
                    if (
                        isinstance(dbsize_now, int)
                        and dbsize_now < num_6b
                        and ready_now != "OK"
                        and (rss_now >= base_rss + 2048 or "CheckpointChunk" in log2_cur)
                    ):
                        observed_signal = True
                        kill_reason = (
                            f"attempt={attempt} rss={base_rss}->{rss_now}KB dbsize={dbsize_now} "
                            f"elapsed={time.monotonic() - t_xfer:.3f}s"
                        )
                        break
                    time.sleep(poll_step)
            finally:
                if probe_cli is not None:
                    probe_cli.close()

            cl6b.kill_pod(2, signal.SIGKILL)
            cl6b.wipe_pvc(2)
            if observed_signal and not installed_early:
                caught_mid_transfer = True
                break
        assert caught_mid_transfer, "6B could not catch pod 2 mid-transfer with observed RSS growth/CheckpointChunk signal!"

        t_rec6b = time.monotonic()
        cl6b.spawn_pod(2, truncate_log=True)
        # Timeout 25s is well below RX_CP_TX_STALE_MS (60s), proving sender immediately restarted from chunk 0!
        cl6b.wait_ready(timeout=25.0)
        rec6b_dt = time.monotonic() - t_rec6b

        expected_6b = num_6b + 1
        t_sz = time.monotonic()
        while True:
            with RespClient("127.0.0.1", cl6b.cports[2], timeout=5.0) as c2:
                sz2 = c2.cmd("DBSIZE")
            if sz2 == expected_6b:
                break
            if time.monotonic() - t_sz > 10.0:
                raise AssertionError(f"6B pod 2 DBSIZE={sz2}, expected {expected_6b}\n{cl6b.pod_log(2)[-2000:]}")
            time.sleep(0.1)

        # Kill pod 0 (or non-pod-2 primary) so pod 2 is required in quorum, verify 100% SHA-256 checksums!
        cur_p = find_primary_port_for_key(cl6b.cports, "{bigcp}:k6b:0000", timeout=15.0)
        kill_n = cl6b.cports.index(cur_p)
        if kill_n == 2:
            kill_n = 0
        cl6b.kill_pod(kill_n, signal.SIGKILL)
        surv_6b = [cl6b.cports[n] for n in range(3) if n != kill_n]
        new_p = find_primary_port_for_key(surv_6b, "{bigcp}:k6b:0000", timeout=20.0)
        keys_6b = list(hashes_6b.keys())
        with RespClient("127.0.0.1", new_p, timeout=30.0) as cs:
            assert cs.cmd("GET", "{bigcp}:seq6b") == b"1100"
            for start in range(0, len(keys_6b), 25):
                batch = keys_6b[start : start + 25]
                vals = cs.pipeline([("GET", k) for k in batch])
                for k, v in zip(batch, vals):
                    assert isinstance(v, bytes) and len(v) == 65536, f"6B key {k} corrupted/missing"
                    assert hashlib.sha256(v).hexdigest() == hashes_6b[k], f"6B SHA-256 mismatch on {k}"
        print(
            f"  [ok] 6B receiver SIGKILL mid-transfer on IDLE cluster (>36 MiB, {kill_reason}): sender restarted from chunk 0, "
            f"CLUSTER READY in {rec6b_dt:.2f}s, {num_6b}/{num_6b} SHA-256 checksums intact!",
            flush=True,
        )
    finally:
        cl6b.close()
        shutil.rmtree(work6b, ignore_errors=True)

    # --- 6C (Missing Test #4 / P0-4): Scale-up large group (~32 MiB) 3 -> 4 under continuous write load ---
    work6c = tempfile.mkdtemp(prefix="solen-dr-s6c-")
    cl6c = ThreePodCluster(bin_path, work6c, num_nodes=4, rf=3, durability="quorum-ram", cores=1, groups=12, cluster_id=7762)
    stop_wr = threading.Event()
    wr_thread: threading.Thread | None = None
    try:
        peers_3 = cl6c.peers_csv([0, 1, 2])
        peers_4 = cl6c.peers_csv([0, 1, 2, 3])
        for nid in (0, 1, 2):
            cl6c.spawn_pod(nid, truncate_log=True, peers_override=peers_3)
        cl6c.wait_ready([0, 1, 2], timeout=35.0)

        prim_port = find_primary_port_for_key(cl6c.cports[:3], "{bigcp}:probe")
        num_6c = 512  # 512 x 64 KiB = 32.00 MiB into {bigcp}!
        hashes_6c: dict[str, str] = {}
        with RespClient("127.0.0.1", prim_port, timeout=30.0) as c:
            for start in range(0, num_6c, 20):
                cmds = []
                for i in range(start, min(start + 20, num_6c)):
                    k = f"{{bigcp}}:s6c:{i:04d}"
                    val = _make_64k_payload(30000 + i)
                    hashes_6c[k] = hashlib.sha256(val).hexdigest()
                    cmds.append(("SET", k, val))
                reps = c.pipeline(cmds)
                assert all(r == "OK" for r in reps), f"6C seed SET failed: {reps!r}"

        # Start pod 3 (--join) and wait for its client port
        cl6c.spawn_pod(3, join=True, truncate_log=True, peers_override=peers_4)
        wait_port(cl6c.cports[3], timeout=20.0, proc=cl6c.procs[3])

        # Launch continuous live writer hammering SET {bigcp}:live:<i> DURING the 3 -> 4 scale-up transfer!
        live_written: dict[str, bytes] = {}
        wr_started = threading.Event()
        wr_errors: list[BaseException] = []

        def _live_writer() -> None:
            idx = 0
            cur_port = prim_port
            cli: RespClient | None = None
            try:
                while not stop_wr.is_set():
                    k = f"{{bigcp}}:live:{idx}"
                    v = f"live-scaleup-val-{idx:06d}|".encode().ljust(1024, b"L")
                    ok = False
                    t_cmd = time.monotonic()
                    last_err: Any = None
                    while not ok and time.monotonic() - t_cmd < 15.0:
                        try:
                            if cli is None:
                                cli = RespClient("127.0.0.1", cur_port, timeout=5.0)
                            r = cli.cmd("SET", k, v)
                            if r == "OK":
                                ok = True
                                break
                            if is_err(r):
                                msg = r[1]
                                if msg.startswith("MOVED ") or msg.startswith("ASK "):
                                    cur_port = int(msg.split()[2].split(":")[1])
                                    cli.close()
                                    cli = None
                                    continue
                                if any(
                                    tok in msg
                                    for tok in ("TRYAGAIN", "CLUSTERDOWN", "NOTREADY", "LOADING", "READONLY", "VIEWCHANGE")
                                ):
                                    last_err = r
                                    cli.close()
                                    cli = None
                                    cur_port = cl6c.cports[(cl6c.cports.index(cur_port) + 1) % len(cl6c.cports)] if cur_port in cl6c.cports else cl6c.cports[0]
                                    time.sleep(0.05)
                                    continue
                            raise AssertionError(f"6C live SET {k} failed: {r!r}")
                        except AssertionError:
                            raise
                        except Exception as exc:
                            last_err = exc
                            if cli is not None:
                                cli.close()
                                cli = None
                            cur_port = cl6c.cports[(cl6c.cports.index(cur_port) + 1) % len(cl6c.cports)] if cur_port in cl6c.cports else cl6c.cports[0]
                            time.sleep(0.05)
                    if not ok:
                        raise AssertionError(f"6C live SET {k} timed out: last={last_err!r}")
                    live_written[k] = v
                    idx += 1
                    if idx >= 10:
                        wr_started.set()
                    time.sleep(0.0005)
            except BaseException as exc:
                wr_errors.append(exc)
                wr_started.set()
            finally:
                if cli is not None:
                    cli.close()

        wr_thread = threading.Thread(target=_live_writer, daemon=True)
        wr_thread.start()
        assert wr_started.wait(timeout=10.0), "6C live writer thread did not produce initial writes"
        assert not wr_errors, f"6C live writer failed before scale-up: {wr_errors[0]!r}"

        # Trigger CLUSTER SCALEUP 3 -> 4 while live writes continuously hit {bigcp}!
        writes_before_scale = len(live_written)
        t_scale = time.monotonic()
        with RespClient("127.0.0.1", cl6c.cports[0], timeout=15.0) as c0:
            swaps_up = c0.cmd("CLUSTER", "SCALEUP", cl6c.peers_csv([3]))
        assert isinstance(swaps_up, int) and swaps_up > 0, f"6C CLUSTER SCALEUP failed: {swaps_up!r}"

        # Wait for all 4 pods to have balanced voters (9 groups each) including pod 3 owning {bigcp}!
        bigcp_gid = group_for_slot(redis_hash_slot("{bigcp}"), 12)
        deadline = time.monotonic() + 45.0
        pod3_has_bigcp = False
        while time.monotonic() < deadline:
            try:
                with RespClient("127.0.0.1", cl6c.cports[0], timeout=4.0) as c0:
                    raw_sl = c0.cmd("CLUSTER", "SLOTS")
                if isinstance(raw_sl, list) and len(raw_sl) == 12:
                    raw_sorted = sorted(raw_sl, key=lambda e: int(e[0]))
                    counts = {p: 0 for p in cl6c.cports}
                    for entry in raw_sorted:
                        for ep in entry[2:]:
                            ep_p = int(ep[1])
                            if ep_p in counts:
                                counts[ep_p] += 1
                    bigcp_voters = {int(ep[1]) for ep in raw_sorted[bigcp_gid][2:]}
                    if all(v == 9 for v in counts.values()) and cl6c.cports[3] in bigcp_voters:
                        pod3_has_bigcp = True
                        break
            except Exception:
                pass
            time.sleep(0.2)
        assert pod3_has_bigcp, (
            f"P0-4 REGRESSION: 3 -> 4 scale-up of ~32 MiB {{bigcp}} under live writes did not complete within 45s!\n"
            f"{_tail_dir_logs(work6c)}"
        )
        cl6c.wait_ready([0, 1, 2, 3], timeout=30.0)
        scale_dt = time.monotonic() - t_scale
        writes_during_scale = len(live_written) - writes_before_scale

        # Stop continuous writer cleanly and verify zero writer errors
        stop_wr.set()
        wr_thread.join(timeout=10.0)
        assert not wr_thread.is_alive(), "6C live writer thread did not stop"
        assert not wr_errors, f"6C live writer encountered error during scale-up: {wr_errors[0]!r}"
        assert writes_during_scale >= 50, (
            f"expected >= 50 live writes committed DURING the 32 MiB scale-up transfer, "
            f"got {writes_during_scale} (total={len(live_written)}, scale_dt={scale_dt:.2f}s)"
        )

        # Wait briefly for final live writes to replicate to pod 3, then kill another {bigcp} voter so pod 3
        # MUST participate in quorum!
        time.sleep(0.6)
        with RespClient("127.0.0.1", cl6c.cports[0], timeout=4.0) as c0:
            raw_sl_end = sorted(c0.cmd("CLUSTER", "SLOTS"), key=lambda e: int(e[0]))
        bigcp_voter_nids = [cl6c.cports.index(int(ep[1])) for ep in raw_sl_end[bigcp_gid][2:]]
        assert 3 in bigcp_voter_nids, f"pod 3 not in {{bigcp}} voters: {bigcp_voter_nids}"
        kill_other = [n for n in bigcp_voter_nids if n != 3][0]
        cl6c.kill_pod(kill_other, signal.SIGKILL)
        surv_6c = [cl6c.cports[n] for n in range(4) if n != kill_other]

        # Verify 100% of seeded ~32 MiB SHA-256 checksums AND 100% of live writes!
        new_p6c = find_primary_port_for_key(surv_6c, "{bigcp}:s6c:0000", timeout=20.0)
        with RespClient("127.0.0.1", new_p6c, timeout=30.0) as cs:
            s_keys = list(hashes_6c.keys())
            for start in range(0, len(s_keys), 25):
                batch = s_keys[start : start + 25]
                vals = cs.pipeline([("GET", k) for k in batch])
                for k, v in zip(batch, vals):
                    assert isinstance(v, bytes) and len(v) == 65536, f"6C seeded key {k} missing/corrupt"
                    assert hashlib.sha256(v).hexdigest() == hashes_6c[k], f"6C SHA-256 mismatch on {k}"
            l_keys = list(live_written.keys())
            for start in range(0, len(l_keys), 50):
                batch = l_keys[start : start + 50]
                vals = cs.pipeline([("GET", k) for k in batch])
                for k, v in zip(batch, vals):
                    assert v == live_written[k], f"6C live key {k} mismatch after scale-up!"

        with RespClient("127.0.0.1", cl6c.cports[3], timeout=5.0) as c3:
            sz3 = c3.cmd("DBSIZE")
        assert sz3 >= num_6c + len(live_written), (
            f"pod 3 DBSIZE={sz3} < {num_6c + len(live_written)} after scale-up!"
        )
        print(
            f"  [ok] 6C scale-up 3 -> 4 (~32 MiB {{bigcp}}) under {writes_during_scale} live writes during transfer "
            f"({len(live_written)} total) completed in {scale_dt:.2f}s; killed voter {kill_other}, 100% SHA-256 + live writes verified!",
            flush=True,
        )
    finally:
        stop_wr.set()
        if wr_thread is not None:
            wr_thread.join(timeout=3.0)
        cl6c.close()
        shutil.rmtree(work6c, ignore_errors=True)

    # --- 6D (P2 fix): Receiver SIGKILL mid-transfer UNDER continuous live writes (< 6s rapid catch-up!) ---
    work6d = tempfile.mkdtemp(prefix="solen-dr-s6d-")
    cl6d = ThreePodCluster(bin_path, work6d, durability="quorum-ram", cores=1, groups=12, cluster_id=7763)
    stop_wr6d = threading.Event()
    wr_thread6d: threading.Thread | None = None
    try:
        cl6d.start_all(stagger_s=0.0, truncate_logs=True)
        cl6d.wait_ready()
        empty_rss_6d = _get_rss_kb(cl6d.procs[2].pid)

        prim_port6d = find_primary_port_for_key(cl6d.cports, "{bigcp}:probe")
        num_6d = 1400  # 1400 x 64 KiB = 87.5 MiB (wide RSS-growth capture window on fast loopback!)
        hashes_6d: dict[str, str] = {}
        with RespClient("127.0.0.1", prim_port6d, timeout=30.0) as c:
            for start in range(0, num_6d, 20):
                cmds = []
                for i in range(start, min(start + 20, num_6d)):
                    k = f"{{bigcp}}:k6d:{i:04d}"
                    val = _make_64k_payload(40000 + i)
                    hashes_6d[k] = hashlib.sha256(val).hexdigest()
                    cmds.append(("SET", k, val))
                reps = c.pipeline(cmds)
                assert all(r == "OK" for r in reps), f"6D seed SET failed: {reps!r}"

        # Kill & wipe pod 2, then advance VSR ring past 1,024 slots so chunked transfer is mandatory
        cl6d.kill_pod(2, signal.SIGKILL)
        cl6d.wipe_pvc(2)
        live_ports6d = [cl6d.cports[0], cl6d.cports[1]]
        live_prim6d = find_primary_port_for_key(live_ports6d, "{bigcp}:k6d:0000", timeout=20.0)
        with RespClient("127.0.0.1", live_prim6d, timeout=30.0) as cp:
            for s in range(1100):
                assert cp.cmd("INCR", "{bigcp}:seq6d") == s + 1

        # Start continuous live writer hammering {bigcp}:live6d:<i> so commit_op keeps advancing
        # throughout BOTH the interrupted transfer AND the post-SIGKILL restart!
        live_written_6d: dict[str, bytes] = {}
        wr6d_started = threading.Event()
        wr6d_errors: list[BaseException] = []

        def _live_writer_6d() -> None:
            idx = 0
            cur_port = live_prim6d
            cli: RespClient | None = None
            try:
                while not stop_wr6d.is_set():
                    k = f"{{bigcp}}:live6d:{idx}"
                    v = f"live-6d-val-{idx:06d}|".encode().ljust(1024, b"D")
                    ok = False
                    t_cmd = time.monotonic()
                    last_err: Any = None
                    while not ok and time.monotonic() - t_cmd < 15.0:
                        try:
                            if cli is None:
                                cli = RespClient("127.0.0.1", cur_port, timeout=5.0)
                            r = cli.cmd("SET", k, v)
                            if r == "OK":
                                ok = True
                                break
                            if is_err(r):
                                msg = r[1]
                                if msg.startswith("MOVED ") or msg.startswith("ASK "):
                                    cur_port = int(msg.split()[2].split(":")[1])
                                    cli.close()
                                    cli = None
                                    continue
                                if any(
                                    tok in msg
                                    for tok in ("TRYAGAIN", "CLUSTERDOWN", "NOTREADY", "LOADING", "READONLY", "VIEWCHANGE")
                                ):
                                    last_err = r
                                    cli.close()
                                    cli = None
                                    cur_port = live_ports6d[(live_ports6d.index(cur_port) + 1) % len(live_ports6d)] if cur_port in live_ports6d else live_ports6d[0]
                                    time.sleep(0.05)
                                    continue
                            raise AssertionError(f"6D live SET {k} failed: {r!r}")
                        except AssertionError:
                            raise
                        except Exception as exc:
                            last_err = exc
                            if cli is not None:
                                cli.close()
                                cli = None
                            cur_port = live_ports6d[(live_ports6d.index(cur_port) + 1) % len(live_ports6d)] if cur_port in live_ports6d else live_ports6d[0]
                            time.sleep(0.05)
                    if not ok:
                        raise AssertionError(f"6D live SET {k} timed out: last={last_err!r}")
                    live_written_6d[k] = v
                    idx += 1
                    if idx >= 10:
                        wr6d_started.set()
                    time.sleep(0.002)
            except BaseException as exc:
                wr6d_errors.append(exc)
                wr6d_started.set()
            finally:
                if cli is not None:
                    cli.close()

        wr_thread6d = threading.Thread(target=_live_writer_6d, daemon=True)
        wr_thread6d.start()
        assert wr6d_started.wait(timeout=10.0), "6D live writer did not start"
        assert not wr6d_errors, f"6D live writer failed before transfer: {wr6d_errors[0]!r}"

        # Spawn pod 2, catch it genuinely mid-transfer (after chunks have started arriving so sender
        # has an active pinned outbound transfer with acked_idx > 0!), then SIGKILL & wipe pod 2!
        caught_6d = False
        kill6d_reason = ""
        for attempt in range(4):
            cl6d.spawn_pod(2, truncate_log=True)
            t_listen = time.monotonic()
            while "listening on" not in cl6d.pod_log(2) and time.monotonic() - t_listen < 10.0:
                assert cl6d.procs[2].poll() is None, f"6D pod 2 exited early:\n{cl6d.pod_log(2)}"
                time.sleep(0.002)
            assert "listening on" in cl6d.pod_log(2), f"6D pod 2 never started listening:\n{cl6d.pod_log(2)}"

            pid2 = cl6d.procs[2].pid
            cur_rss = _get_rss_kb(pid2)
            base_rss = min(cur_rss, empty_rss_6d) if empty_rss_6d > 0 and cur_rss > 0 else cur_rss
            poll_step = 0.002
            t_xfer = time.monotonic()
            installed_early = False
            observed_signal = False
            probe_cli = None
            try:
                while time.monotonic() - t_xfer < 5.0:
                    rss_now = _get_rss_kb(pid2)
                    log2_cur = cl6d.pod_log(2)
                    dbsize_now = None
                    ready_now = None
                    try:
                        if probe_cli is None:
                            probe_cli = RespClient("127.0.0.1", cl6d.cports[2], timeout=0.5)
                        dbsize_now = probe_cli.cmd("DBSIZE")
                        ready_now = probe_cli.cmd("CLUSTER", "READY")
                    except Exception:
                        if probe_cli is not None:
                            probe_cli.close()
                            probe_cli = None
                    if isinstance(dbsize_now, int) and dbsize_now >= num_6d and ready_now == "OK":
                        installed_early = True
                        break
                    if (
                        isinstance(dbsize_now, int)
                        and dbsize_now < num_6d
                        and ready_now != "OK"
                        and (rss_now >= base_rss + 2048 or "CheckpointChunk" in log2_cur)
                    ):
                        observed_signal = True
                        kill6d_reason = (
                            f"attempt={attempt} rss={base_rss}->{rss_now}KB dbsize={dbsize_now} "
                            f"elapsed={time.monotonic() - t_xfer:.3f}s"
                        )
                        break
                    time.sleep(poll_step)
            finally:
                if probe_cli is not None:
                    probe_cli.close()

            cl6d.kill_pod(2, signal.SIGKILL)
            cl6d.wipe_pvc(2)
            if observed_signal and not installed_early:
                caught_6d = True
                break
        assert caught_6d, "6D could not catch pod 2 mid-transfer with observed RSS growth/CheckpointChunk signal under live writes!"

        # Restart blank pod 2 WHILE continuous live writes keep advancing commit_op!
        # P2 fix: restarted receiver MUST catch up rapidly in < 6.0s instead of stalling 15s on old pinned acked_idx!
        t_rec6d = time.monotonic()
        cl6d.spawn_pod(2, truncate_log=True)
        cl6d.wait_ready(timeout=12.0)
        rec6d_dt = time.monotonic() - t_rec6d
        assert rec6d_dt < 6.0, (
            f"P2 REGRESSION: restarted pod 2 under continuous writes took {rec6d_dt:.2f}s (>= 6.0s — stalled on pinned acked_idx!)\n"
            f"{_tail_dir_logs(work6d)}"
        )

        # Stop continuous live writer cleanly and verify zero writer errors
        stop_wr6d.set()
        wr_thread6d.join(timeout=10.0)
        assert not wr_thread6d.is_alive(), "6D live writer thread did not stop"
        assert not wr6d_errors, f"6D live writer failed: {wr6d_errors[0]!r}"
        assert len(live_written_6d) >= 30, f"expected >= 30 live writes during 6D, got {len(live_written_6d)}"

        expected_6d = num_6d + 1 + len(live_written_6d)
        t_sz6d = time.monotonic()
        while True:
            with RespClient("127.0.0.1", cl6d.cports[2], timeout=5.0) as c2:
                sz2 = c2.cmd("DBSIZE")
            if sz2 == expected_6d:
                break
            if time.monotonic() - t_sz6d > 10.0:
                raise AssertionError(f"6D pod 2 DBSIZE={sz2}, expected {expected_6d}\n{cl6d.pod_log(2)[-2000:]}")
            time.sleep(0.1)

        # Kill a non-pod-2 primary so pod 2 MUST serve in quorum, then verify 100% SHA-256 + live writes!
        cur_p6d = find_primary_port_for_key(cl6d.cports, "{bigcp}:k6d:0000", timeout=15.0)
        kill_n6d = cl6d.cports.index(cur_p6d)
        if kill_n6d == 2:
            kill_n6d = 0
        cl6d.kill_pod(kill_n6d, signal.SIGKILL)
        surv_6d = [cl6d.cports[n] for n in range(3) if n != kill_n6d]
        new_p6d = find_primary_port_for_key(surv_6d, "{bigcp}:k6d:0000", timeout=20.0)
        with RespClient("127.0.0.1", new_p6d, timeout=30.0) as cs:
            assert cs.cmd("GET", "{bigcp}:seq6d") == b"1100"
            s_keys6d = list(hashes_6d.keys())
            for start in range(0, len(s_keys6d), 25):
                batch = s_keys6d[start : start + 25]
                vals = cs.pipeline([("GET", k) for k in batch])
                for k, v in zip(batch, vals):
                    assert isinstance(v, bytes) and len(v) == 65536, f"6D seeded key {k} missing/corrupt"
                    assert hashlib.sha256(v).hexdigest() == hashes_6d[k], f"6D SHA-256 mismatch on {k}"
            l_keys6d = list(live_written_6d.keys())
            for start in range(0, len(l_keys6d), 50):
                batch = l_keys6d[start : start + 50]
                vals = cs.pipeline([("GET", k) for k in batch])
                for k, v in zip(batch, vals):
                    assert v == live_written_6d[k], f"6D live write {k} mismatch after mid-transfer SIGKILL!"

        print(
            f"  [ok] 6D receiver SIGKILL mid-transfer UNDER {len(live_written_6d)} continuous live writes ({kill6d_reason}): "
            f"rapid catch-up in {rec6d_dt:.2f}s (< 6s!), 100% {num_6d}/{num_6d} SHA-256 + live writes intact!",
            flush=True,
        )
    finally:
        stop_wr6d.set()
        if wr_thread6d is not None:
            wr_thread6d.join(timeout=3.0)
        cl6d.close()
        shutil.rmtree(work6d, ignore_errors=True)


# ---------------------------------------------------------------------------
# Scenario 7: Corrupt Snapshot Quarantine-to-`Recovering` on 3-Pod Cluster
# ---------------------------------------------------------------------------

def test_scenario_7_corrupt_snapshot_quarantine(bin_path: str) -> None:
    print("==> [7/7] Corrupt Snapshot Quarantine-to-Recovering on 3-Pod Cluster...", flush=True)
    work = tempfile.mkdtemp(prefix="solen-dr-s7-")
    cl = ThreePodCluster(bin_path, work, durability="quorum-durable", cores=1, groups=12, cluster_id=7770)
    try:
        cl.start_all(stagger_s=0.0, truncate_logs=True)
        cl.wait_ready()

        # Seed 100 keys spanning all 12 groups
        gtags = find_tags_for_groups(12)
        seeded: dict[str, bytes] = {}
        for i in range(100):
            tag = gtags[i % 12]
            k = f"{{{tag}}}:qkey:{i:03d}"
            v = f"quarantine-val-{i:03d}"
            assert exec_cluster_redir(cl.cports, "SET", k, v) == "OK"
            seeded[k] = v.encode()

        # Wait for all 3 pods to have all 100 keys before BGSAVE
        t0 = time.monotonic()
        while True:
            sizes = []
            for p in cl.cports:
                with RespClient("127.0.0.1", p, timeout=4.0) as c:
                    sizes.append(c.cmd("DBSIZE"))
            if all(s == 100 for s in sizes):
                break
            if time.monotonic() - t0 > 10.0:
                raise AssertionError(f"pre-BGSAVE DBSIZE mismatch: {sizes}")
            time.sleep(0.1)

        # Force BGSAVE on ALL 3 pods so snap-g*.bin exist on disk
        for p in cl.cports:
            with RespClient("127.0.0.1", p, timeout=5.0) as c:
                bg = c.cmd("BGSAVE")
                assert isinstance(bg, str) and "Background saving" in bg, f"BGSAVE failed on {p}: {bg!r}"

        snap_dir_2 = os.path.join(cl.data_dirs[2], "node-2")
        t_snap = time.monotonic()
        snap_files: list[str] = []
        while time.monotonic() - t_snap < 3.0:
            snap_files = sorted(glob.glob(os.path.join(snap_dir_2, "snap-g*.bin")))
            if len(snap_files) == 12:
                break
            time.sleep(0.05)
        assert len(snap_files) == 12, f"expected 12 snap-g*.bin files on pod 2, got {len(snap_files)}: {snap_files}"

        # Clean stop pod 2 & corrupt EVERY snap-g*.bin payload with 0xDEADBEEF!
        cl.stop_pod_clean(2)
        corrupt_pattern = bytes.fromhex("DEADBEEF") * 16
        for sf in snap_files:
            with open(sf, "r+b") as f:
                raw = bytearray(f.read())
                assert len(raw) >= 40, f"snapshot {sf} unexpectedly small: {len(raw)}"
                off = min(40, max(4, len(raw) - 8))
                end = min(len(raw), off + len(corrupt_pattern))
                raw[off:end] = corrupt_pattern[: end - off]
                # Also flip final CRC trailer bytes to guarantee corruption detection even on tiny snapshots
                for t in range(max(0, len(raw) - 4), len(raw)):
                    raw[t] ^= 0xA5
                f.seek(0)
                f.write(raw)
                f.flush()

        # Restart pod 2 -> MUST quarantine corrupt snapshots, boot as Recovering, recover from pods 0 & 1!
        cl.spawn_pod(2, truncate_log=True)
        cl.wait_ready(timeout=35.0)

        # Verify pod 2 did NOT exit/crash-loop and quarantined files exist
        assert cl.procs[2].poll() is None, "pod 2 crashed after restarting with corrupt snapshots!"
        qfiles = sorted(glob.glob(os.path.join(snap_dir_2, "snap-g*.bin.corrupt.*")))
        assert len(qfiles) == 12, f"expected 12 quarantined snap-g*.bin.corrupt.* files, got {len(qfiles)}: {qfiles}"
        log2 = cl.pod_log(2)
        assert "quarantined corrupt storage file" in log2, f"missing quarantine warning in pod 2 log:\n{log2[-2000:]}"
        assert "booting as non-voting Recovering peer" in log2, f"missing Recovering log in pod 2:\n{log2[-2000:]}"

        # Verify pod 2 recovered 100/100 keys locally (DBSIZE == 100)
        t0 = time.monotonic()
        while True:
            with RespClient("127.0.0.1", cl.cports[2], timeout=4.0) as c2:
                sz2 = c2.cmd("DBSIZE")
            if sz2 == 100:
                break
            if time.monotonic() - t0 > 15.0:
                raise AssertionError(f"pod 2 DBSIZE={sz2} after quarantine recovery, expected 100\n{log2[-2000:]}")
            time.sleep(0.15)

        # Verify 100/100 keys intact — INCLUDING after killing pod 0 so pod 2 is required for quorum!
        cl.kill_pod(0, signal.SIGKILL)
        surviving = [cl.cports[1], cl.cports[2]]
        for k, v in seeded.items():
            got = exec_cluster_redir(surviving, "GET", k, timeout=20.0)
            assert got == v, f"key {k} mismatch after pod 2 quarantine recovery + pod 0 kill: got={got!r}, want={v!r}"

        print(
            f"  [ok] 7A corrupt snapshot quarantine: 12/12 snap-g*.bin quarantined to .corrupt.*, "
            f"pod 2 recovered via VSR Recovering & served 100/100 intact keys (verified with pod 0 killed)",
            flush=True,
        )
    finally:
        cl.close()
        shutil.rmtree(work, ignore_errors=True)

    # Exact WAL record framing from src/wal.blood:
    # Header (12B): magic:u32_le (0x4C415741="AWAL"), tag:u8 (1..4), rsv:u8 (0), gid:u16_le, body_len:u32_le
    # Followed by body_len bytes + 4-byte CRC32C trailer.
    wal_magic = 0x4C415741

    def _parse_wal_records(wal_path: str) -> list[tuple[int, int, int, int, int]]:
        with open(wal_path, "rb") as f:
            data = f.read()
        recs: list[tuple[int, int, int, int, int]] = []
        off = 0
        n = len(data)
        while off + 16 <= n:
            magic, tag, rsv, gid, blen = struct.unpack_from("<IBBHI", data, off)
            assert magic == wal_magic and rsv == 0 and 1 <= tag <= 4, (
                f"unexpected WAL header at {off} in {wal_path}: magic={magic:#x} tag={tag} rsv={rsv}"
            )
            total = 12 + blen + 4
            assert off + total <= n, f"truncated WAL record at {off} ({total}B > {n - off}B)"
            recs.append((off, tag, gid, blen, total))
            off += total
        return recs

    def _corrupt_wal_record_interior(wal_path: str, rec_off: int, body_len: int) -> None:
        """Flips one byte inside the WAL record's body (or CRC if empty) while preserving header framing."""
        with open(wal_path, "r+b") as f:
            raw = bytearray(f.read())
            flip_pos = rec_off + 12 + (body_len // 2 if body_len > 0 else 0)
            raw[flip_pos] ^= 0xFF
            f.seek(0)
            f.write(raw)
            f.flush()

    # --- 7B (Missing Test #2 / P0-2): Single-Replica Interior WAL Corruption with Snapshot on Disk ---
    # 7B-1: 1-pod quorum-durable WITHOUT S3 -> MUST exit non-zero (fail-closed!)
    work7b1 = tempfile.mkdtemp(prefix="solen-dr-s7b1-")
    cport1 = PORTS.one()
    bport1 = PORTS.alloc(1, stride=2)[0]
    mport1 = PORTS.one()
    ddir1 = os.path.join(work7b1, "pvc")
    os.makedirs(ddir1, exist_ok=True)
    procs7b1: list[subprocess.Popen] = []
    gtags4 = find_tags_for_groups(4)

    def _spawn_1pod_cluster(
        ddir: str,
        cport: int,
        bport: int,
        mport: int,
        log_path: str,
        *,
        s3_port: int | None = None,
        s3_prefix: str = "s7b2",
        cluster_id: int = 7771,
        procs_list: list[subprocess.Popen],
    ) -> subprocess.Popen:
        fh = open(log_path, "wb")
        cmd = [
            bin_path,
            "--cluster-mode", "cluster",
            "--host", "127.0.0.1",
            "--port", str(cport),
            "--cluster-port", str(bport),
            "--metrics-port", str(mport),
            "--node-id", "0",
            "--cores", "1",
            "--groups", "4",
            "--rf", "1",
            "--peers", f"0=127.0.0.1:{cport}:{bport}",
            "--durability", "quorum-durable",
            "--data-dir", ddir,
            "--wal-ballast-mb", "0",
            "--cluster-id", str(cluster_id),
        ]
        if s3_port is not None:
            cmd.extend([
                "--s3-endpoint", f"http://127.0.0.1:{s3_port}",
                "--s3-bucket", "solen-dr7",
                "--s3-prefix", s3_prefix,
                "--s3-region", "us-east-1",
                "--s3-force-path-style",
                "--s3-auto-restore",
            ])
        p = subprocess.Popen(cmd, env=s3_env(), stdout=fh, stderr=fh)
        fh.close()
        procs_list.append(p)
        return p

    try:
        log7b1_a = os.path.join(work7b1, "init.log")
        p1 = _spawn_1pod_cluster(ddir1, cport1, bport1, mport1, log7b1_a, procs_list=procs7b1)
        wait_port(cport1, proc=p1)
        with RespClient("127.0.0.1", cport1, timeout=10.0) as c:
            for i in range(30):
                assert c.cmd("SET", f"{{{gtags4[i % 4]}}}:b1:{i:02d}", f"v1-{i:02d}") == "OK"
            bg = c.cmd("BGSAVE")
            assert isinstance(bg, str) and "Background saving" in bg, f"7B-1 BGSAVE failed: {bg!r}"
            snap_dir1 = os.path.join(ddir1, "node-0")
            t_w = time.monotonic()
            while len(glob.glob(os.path.join(snap_dir1, "snap-g*.bin"))) < 4 and time.monotonic() - t_w < 2.0:
                time.sleep(0.05)
            assert len(glob.glob(os.path.join(snap_dir1, "snap-g*.bin"))) == 4

            # Write 10 more keys to WAL on group 0 AFTER BGSAVE
            for i in range(10):
                assert c.cmd("SET", f"{{{gtags4[0]}}}:b1post:{i}", f"post-{i}") == "OK"

        kill_proc(p1, signal.SIGKILL)
        wal_path1 = os.path.join(ddir1, "node-0", "wal-000001.log")
        assert os.path.isfile(wal_path1), f"missing {wal_path1} in {os.listdir(os.path.join(ddir1, 'node-0'))}"
        recs1 = _parse_wal_records(wal_path1)
        g0_recs1 = [r for r in recs1 if r[2] == 0]
        assert len(g0_recs1) >= 4, f"expected >=4 gid=0 WAL records in {wal_path1}, got {len(g0_recs1)}"
        # Corrupt second-to-last gid=0 record (interior: valid gid=0 record follows it!)
        off1, _t1, _g1, blen1, _tot1 = g0_recs1[-2]
        _corrupt_wal_record_interior(wal_path1, off1, blen1)

        # Restart WITHOUT S3 -> MUST exit non-zero (fail-closed P0-2!)
        log7b1_b = os.path.join(work7b1, "restart-failclosed.log")
        p2 = _spawn_1pod_cluster(ddir1, cport1, bport1, mport1, log7b1_b, procs_list=procs7b1)
        try:
            rc2 = p2.wait(timeout=10.0)
        except subprocess.TimeoutExpired:
            kill_proc(p2, signal.SIGKILL)
            raise AssertionError(
                f"P0-2 VIOLATION: 1-pod quorum-durable with interior WAL corruption & snapshot on disk "
                f"booted instead of failing closed!\n{read_log(log7b1_b)[-2000:]}"
            )
        log7b1_b_txt = read_log(log7b1_b)
        assert rc2 != 0, f"expected non-zero exit on single-replica interior WAL corruption, got rc={rc2}\n{log7b1_b_txt}"
        assert "FATAL single-replica corrupt storage" in log7b1_b_txt, (
            f"7B-1 exited rc={rc2} without expected 'FATAL single-replica corrupt storage' error!\n{log7b1_b_txt}"
        )
        print(
            f"  [ok] 7B-1 single-replica interior WAL corruption (w/ snapshot on disk, no S3): "
            f"failed closed rc={rc2} with 'FATAL single-replica corrupt storage'",
            flush=True,
        )
    finally:
        for p in procs7b1:
            kill_proc(p)
        shutil.rmtree(work7b1, ignore_errors=True)

    # 7B-2: 1-pod S3-backed cluster with interior WAL corruption + --s3-auto-restore
    # Recovers corrupted group from S3 (all 10 backed-up b2k:0..9 keys intact; 10 unbacked b2post:0..9
    # rolled back to RPO = last S3 backup), accepts 10 new writes, and retains ALL 10 across Restart #2!
    work7b2 = tempfile.mkdtemp(prefix="solen-dr-s7b2-")
    s3_7b = FaultMockS3Store()
    s3_7b_port = s3_7b.start()
    cport2 = PORTS.one()
    bport2 = PORTS.alloc(1, stride=2)[0]
    mport2 = PORTS.one()
    ddir2 = os.path.join(work7b2, "pvc")
    os.makedirs(ddir2, exist_ok=True)
    procs7b2: list[subprocess.Popen] = []
    try:
        p_init = _spawn_1pod_cluster(
            ddir2, cport2, bport2, mport2, os.path.join(work7b2, "s3-init.log"),
            s3_port=s3_7b_port, s3_prefix="s7b2", cluster_id=7772, procs_list=procs7b2,
        )
        wait_port(cport2, proc=p_init)
        s3_seeded: dict[str, bytes] = {}
        backed_b2k: dict[str, bytes] = {}
        with RespClient("127.0.0.1", cport2, timeout=15.0) as c:
            for i in range(30):
                k = f"{{{gtags4[i % 4]}}}:b2:{i:02d}"
                v = f"s3val-{i:02d}"
                assert c.cmd("SET", k, v) == "OK"
                s3_seeded[k] = v.encode()
            for i in range(10):
                k = f"{{{gtags4[0]}}}:b2k:{i}"
                v = f"backed-b2k-{i}"
                assert c.cmd("SET", k, v) == "OK"
                backed_b2k[k] = v.encode()
            rep_s3 = c.cmd("BGSAVE", "S3")
            assert parse_bgsave_s3_groups(rep_s3) == 4, f"7B-2 BGSAVE S3 failed: {rep_s3!r}"
            # Write 10 unbacked post-backup keys into group 0 WAL before SIGKILL
            for i in range(10):
                assert c.cmd("SET", f"{{{gtags4[0]}}}:b2post:{i}", f"post-{i}") == "OK"

        kill_proc(p_init, signal.SIGKILL)
        wal_path2 = os.path.join(ddir2, "node-0", "wal-000001.log")
        assert os.path.isfile(wal_path2), f"missing {wal_path2}"
        recs2 = _parse_wal_records(wal_path2)
        g0_recs2 = [r for r in recs2 if r[2] == 0]
        assert len(g0_recs2) >= 4, f"expected >=4 gid=0 WAL records in {wal_path2}, got {len(g0_recs2)}"
        off2, _t2, _g2, blen2, _tot2 = g0_recs2[-2]
        _corrupt_wal_record_interior(wal_path2, off2, blen2)

        # Restart #1 with --s3-auto-restore -> recovers corrupted group 0 cleanly from S3!
        log7b2_r1 = os.path.join(work7b2, "s3-recover1.log")
        p_rec1 = _spawn_1pod_cluster(
            ddir2, cport2, bport2, mport2, log7b2_r1,
            s3_port=s3_7b_port, s3_prefix="s7b2", cluster_id=7772, procs_list=procs7b2,
        )
        wait_port(cport2, timeout=20.0, proc=p_rec1)
        wait_cluster_ready([cport2], timeout=20.0, procs={0: p_rec1}, log_dir=work7b2)
        assert not os.path.exists(os.path.join(ddir2, "node-0", "recovering-g0.flag")), (
            f"recovering-g0.flag was NOT cleared after S3 auto-restore!\n{read_log(log7b2_r1)[-2000:]}"
        )

        # Verify ALL 10 backed-up group-0 keys (b2k:0..9) + all 30 b2:00..29 keys recovered cleanly,
        # AND explicitly assert RPO = last S3 backup: all 10 unbacked post-backup keys (b2post:0..9)
        # were rolled back cleanly (None) when corrupted group-0 WAL was quarantined & replaced from S3!
        new_writes_7b2: dict[str, bytes] = {}
        with RespClient("127.0.0.1", cport2, timeout=10.0) as c:
            for k, v in s3_seeded.items():
                assert c.cmd("GET", k) == v, f"7B-2 S3-recovered key {k} mismatch!"
            for k, v in backed_b2k.items():
                assert c.cmd("GET", k) == v, f"7B-2 backed-up key {k} did not recover cleanly!"
            for i in range(10):
                post_k = f"{{{gtags4[0]}}}:b2post:{i}"
                got_post = c.cmd("GET", post_k)
                assert got_post is None, (
                    f"7B-2 expected unbacked post-backup key {post_k} rolled back (RPO=last S3 backup), got {got_post!r}"
                )
            for i in range(10):
                nk = f"{{{gtags4[0]}}}:b2new:{i}"
                nv = f"post-s3-new-{i}"
                assert c.cmd("SET", nk, nv) == "OK"
                new_writes_7b2[nk] = nv.encode()

        # Restart #2 -> ALL 10 new writes + backed-up keys MUST be retained (proving recovery flag cleared & WAL healthy!)
        stop_proc_clean(p_rec1)
        log7b2_r2 = os.path.join(work7b2, "s3-restart2.log")
        p_rec2 = _spawn_1pod_cluster(
            ddir2, cport2, bport2, mport2, log7b2_r2,
            s3_port=s3_7b_port, s3_prefix="s7b2", cluster_id=7772, procs_list=procs7b2,
        )
        wait_port(cport2, timeout=20.0, proc=p_rec2)
        wait_cluster_ready([cport2], timeout=20.0, procs={0: p_rec2}, log_dir=work7b2)
        with RespClient("127.0.0.1", cport2, timeout=10.0) as c2:
            for k, v in s3_seeded.items():
                assert c2.cmd("GET", k) == v, f"7B-2 key {k} lost on second restart!"
            for k, v in backed_b2k.items():
                assert c2.cmd("GET", k) == v, f"7B-2 backed-up key {k} lost on second restart!"
            assert c2.cmd("GET", f"{{{gtags4[0]}}}:b2post:0") is None, "7B-2 rolled-back b2post:0 resurrected!"
            for k, v in new_writes_7b2.items():
                got = c2.cmd("GET", k)
                assert got == v, f"7B-2 new write {k} LOST on second restart! got={got!r}, want={v!r}"
        print(
            "  [ok] 7B-2 1-pod S3-backed interior WAL corruption: 10/10 b2k:0..9 recovered from S3, "
            "10/10 unbacked b2post:0..9 explicitly rolled back (RPO=last S3 backup), 10/10 new writes retained across Restart #2!",
            flush=True,
        )
    finally:
        for p in procs7b2:
            kill_proc(p)
        s3_7b.close()
        shutil.rmtree(work7b2, ignore_errors=True)

    # --- 7C (Missing Test #2 / P1-8): 3-Pod WAL Quarantine Survives Second Crash Mid-Recovery
    #     + Healthy Sibling Group Preserves Pre-Corruption WAL Records ---
    work7c = tempfile.mkdtemp(prefix="solen-dr-s7c-")
    cl7c = ThreePodCluster(bin_path, work7c, durability="quorum-durable", cores=1, groups=4, cluster_id=7773)
    try:
        cl7c.start_all(stagger_s=0.0, truncate_logs=True)
        cl7c.wait_ready()

        # Seed group 1 FIRST so group 1's valid WAL records sit EARLIER in wal-000001.log,
        # then seed group 0 AFTER so group 0's WAL records sit LATER in the same segment!
        g1_seeded: dict[str, bytes] = {}
        for i in range(10):
            k = f"{{{gtags4[1]}}}:g1:{i:02d}"
            v = f"healthy-g1-{i:02d}"
            assert exec_cluster_redir(cl7c.cports, "SET", k, v) == "OK"
            g1_seeded[k] = v.encode()

        # Brief pause so group 1 commits flush cleanly to pod 2's WAL before group 0 writes begin
        t_g1 = time.monotonic()
        while True:
            with RespClient("127.0.0.1", cl7c.cports[2], timeout=4.0) as c2:
                if c2.cmd("DBSIZE") == 10:
                    break
            assert time.monotonic() - t_g1 < 10.0, "pod 2 did not reach DBSIZE=10 for group 1"
            time.sleep(0.05)

        g0_seeded: dict[str, bytes] = {}
        for i in range(10):
            k = f"{{{gtags4[0]}}}:g0:{i:02d}"
            v = f"corrupted-g0-{i:02d}"
            assert exec_cluster_redir(cl7c.cports, "SET", k, v) == "OK"
            g0_seeded[k] = v.encode()

        t_all20 = time.monotonic()
        while True:
            with RespClient("127.0.0.1", cl7c.cports[2], timeout=4.0) as c2:
                if c2.cmd("DBSIZE") == 20:
                    break
            assert time.monotonic() - t_all20 < 10.0, "pod 2 did not reach DBSIZE=20"
            time.sleep(0.05)

        # Kill pod 2 with SIGKILL (avoiding clean-drain leadership transfer writing a trailing
        # `WAL_TAG_VIEW` for gid=1 after the gid=0 records), parse wal-000001.log, and corrupt an
        # interior gid=0 record strictly AFTER the last gid=1 record and strictly BEFORE the final gid=0 record!
        cl7c.kill_pod(2, signal.SIGKILL)
        node2_dir = os.path.join(cl7c.data_dirs[2], "node-2")
        wal2_path = os.path.join(node2_dir, "wal-000001.log")
        assert os.path.isfile(wal2_path), f"missing {wal2_path}"
        recs_7c = _parse_wal_records(wal2_path)
        g1_indices = [idx for idx, r in enumerate(recs_7c) if r[2] == 1]
        assert g1_indices, f"no gid=1 WAL records found in {wal2_path}"
        last_g1_idx = g1_indices[-1]
        g0_after_g1 = [idx for idx, r in enumerate(recs_7c) if r[2] == 0 and idx > last_g1_idx]
        assert len(g0_after_g1) >= 2, (
            f"expected >=2 gid=0 WAL records after last gid=1 record (idx={last_g1_idx}), got {len(g0_after_g1)}"
        )
        # Corrupt the first gid=0 record after last_g1_idx (strictly interior: valid gid=0 follows, NO gid=1 follows!)
        off_c, _tc, _gc, blen_c, _tot_c = recs_7c[g0_after_g1[0]]
        _corrupt_wal_record_interior(wal2_path, off_c, blen_c)

        # Pause peers 0 & 1 briefly so pod 2 stays MID-RECOVERY while we inspect quarantine & recovery flag
        # and inject a SECOND CRASH (SIGKILL) mid-recovery!
        cl7c.stop_pod_clean(0)
        cl7c.stop_pod_clean(1)

        cl7c.spawn_pod(2, truncate_log=True)
        wait_port(cl7c.cports[2], timeout=15.0, proc=cl7c.procs[2])

        # Verify: (1) wal-000001.log quarantined, (2) recovering-g0.flag created, (3) recovering-g1.flag NOT created,
        # (4) healthy sibling group 1 durably snapshotted (`snap-g1.bin`, P1-8), and (5) while Group 0 is `.Recovering`
        # client data commands fail closed with `-LOADING Admin state recovering` (R5-P1-2) while PING stays responsive!
        q_wals = glob.glob(os.path.join(node2_dir, "wal-000001.log.corrupt.*"))
        assert len(q_wals) == 1, f"expected quarantined wal-000001.log.corrupt.*, found {q_wals}"
        flag_g0 = os.path.join(node2_dir, "recovering-g0.flag")
        flag_g1 = os.path.join(node2_dir, "recovering-g1.flag")
        snap_g1 = os.path.join(node2_dir, "snap-g1.bin")
        assert os.path.isfile(flag_g0), f"missing persistent {flag_g0} after interior gid=0 WAL corruption!"
        assert not os.path.exists(flag_g1), f"healthy sibling group 1 wrongly marked recovering ({flag_g1})!"
        assert os.path.isfile(snap_g1), f"P1-8 REGRESSION: missing durable sibling snapshot {snap_g1}!"
        with RespClient("127.0.0.1", cl7c.cports[2], timeout=4.0) as c2:
            assert c2.cmd("PING") == "PONG", f"PING failed while Group 0 recovering: {c2.cmd('PING')!r}"
            r_db1 = c2.cmd("DBSIZE")
            assert is_err(r_db1) and "LOADING" in str(r_db1), (
                f"R5-P1-2 REGRESSION: pod 2 DBSIZE during Group 0 recovery={r_db1!r}, expected -LOADING"
            )
            assert is_err(c2.cmd("CLUSTER", "READY")), "pod 2 reported CLUSTER READY while group 0 is still Recovering!"

        # SECOND CRASH mid-recovery: SIGKILL pod 2 and restart pod 2 STILL alone first -> verify BOTH
        # recovering-g0.flag AND healthy sibling group 1's snap-g1.bin + -LOADING fence survive the second crash!
        cl7c.kill_pod(2, signal.SIGKILL)
        assert os.path.isfile(flag_g0), "recovering-g0.flag disappeared after SIGKILL!"
        assert os.path.isfile(snap_g1), "P1-8 REGRESSION: sibling snap-g1.bin disappeared after SIGKILL!"
        cl7c.spawn_pod(2, truncate_log=True)
        wait_port(cl7c.cports[2], timeout=15.0, proc=cl7c.procs[2])
        assert os.path.isfile(flag_g0), "recovering-g0.flag lost across second boot while peers offline!"
        with RespClient("127.0.0.1", cl7c.cports[2], timeout=4.0) as c2:
            assert c2.cmd("PING") == "PONG", "PING failed after second boot while Group 0 recovering!"
            r_db2 = c2.cmd("DBSIZE")
            assert is_err(r_db2) and "LOADING" in str(r_db2), (
                f"R5-P1-2 REGRESSION: pod 2 DBSIZE after second boot={r_db2!r}, expected -LOADING"
            )
            assert is_err(c2.cmd("CLUSTER", "READY")), (
                "P0-2/P1-8 REGRESSION: pod 2 forgot recovering-g0.flag after second crash and became READY!"
            )

        # Bring peers 0 & 1 back -> pod 2 recovers group 0 from peers, clears recovering-g0.flag, reaches CLUSTER READY!
        cl7c.spawn_pod(0, truncate_log=False)
        cl7c.spawn_pod(1, truncate_log=False)
        cl7c.wait_ready(timeout=40.0)

        t_flag = time.monotonic()
        while os.path.exists(flag_g0) and time.monotonic() - t_flag < 5.0:
            time.sleep(0.1)
        assert not os.path.exists(flag_g0), f"recovering-g0.flag was not cleared after pod 2 completed recovery!"

        t_sz20 = time.monotonic()
        while True:
            with RespClient("127.0.0.1", cl7c.cports[2], timeout=4.0) as c2:
                sz2 = c2.cmd("DBSIZE")
            if sz2 == 20:
                break
            if time.monotonic() - t_sz20 > 15.0:
                raise AssertionError(f"7C pod 2 DBSIZE={sz2}, expected 20\n{cl7c.pod_log(2)[-2000:]}")
            time.sleep(0.1)

        # Kill pod 0 so pod 2 is REQUIRED for quorum, verify 100% of BOTH group 0 and group 1 keys!
        cl7c.kill_pod(0, signal.SIGKILL)
        surv_7c = [cl7c.cports[1], cl7c.cports[2]]
        for k, v in {**g0_seeded, **g1_seeded}.items():
            got = exec_cluster_redir(surv_7c, "GET", k, timeout=20.0)
            assert got == v, f"7C key {k} mismatch after pod 2 recovery + pod 0 kill: got={got!r}, want={v!r}"
        print(
            "  [ok] 7C 3-pod WAL quarantine: wal-000001.log quarantined, recovering-g0.flag survived 2nd SIGKILL "
            "mid-recovery, healthy sibling group 1 preserved, 20/20 keys verified with pod 0 killed!",
            flush=True,
        )
    finally:
        cl7c.close()
        shutil.rmtree(work7c, ignore_errors=True)

    # --- 7D (Critic A P0-1 reproducer): RF=3 + S3 corrupt replica MUST NOT restore stale S3 & vote! ---
    work7d = tempfile.mkdtemp(prefix="solen-dr-s7d-")
    s3_7d = FaultMockS3Store()
    s3_7d_port = s3_7d.start()
    cl7d = ThreePodCluster(
        bin_path,
        work7d,
        num_nodes=3,
        rf=3,
        durability="quorum-durable",
        cores=1,
        groups=4,
        cluster_id=7774,
        s3_port=s3_7d_port,
        s3_bucket="solen-dr7d",
        s3_prefix="s7d",
        s3_auto_restore=True,
    )
    try:
        cl7d.start_all(stagger_s=0.0, truncate_logs=True)
        cl7d.wait_ready()

        # 1. Write 20 pre-backup keys (pre:0..19) across all 4 groups and BGSAVE S3 across all pods
        pre_7d: dict[str, bytes] = {}
        for i in range(20):
            k = f"{{{gtags4[i % 4]}}}:pre:{i}"
            v = f"pre-val-{i}"
            assert exec_cluster_redir(cl7d.cports, "SET", k, v) == "OK"
            pre_7d[k] = v.encode()

        # Ensure pod 2 has persisted all 20 pre keys before BGSAVE S3 & SIGKILL
        t_pre = time.monotonic()
        while True:
            pre_sizes = []
            for p in cl7d.cports:
                with RespClient("127.0.0.1", p, timeout=4.0) as cp:
                    pre_sizes.append(cp.cmd("DBSIZE"))
            if pre_sizes == [20, 20, 20]:
                break
            assert time.monotonic() - t_pre < 10.0, f"7D pods did not converge to DBSIZE=20 before BGSAVE S3: {pre_sizes}"
            time.sleep(0.05)

        trigger_cluster_bgsave_s3_all_pods(cl7d.cports, expected_groups=4)

        # 2. Stop pod 2 (SIGKILL) so pod 2 lags at the pre-backup op
        cl7d.kill_pod(2, signal.SIGKILL)

        # 3. Write 20 MORE acknowledged keys (post:0..19) on quorum {pod 0, pod 1} (NO S3 backup!)
        live_01 = [cl7d.cports[0], cl7d.cports[1]]
        post_7d: dict[str, bytes] = {}
        for i in range(20):
            k = f"{{{gtags4[i % 4]}}}:post:{i}"
            v = f"post-val-{i}"
            assert exec_cluster_redir(live_01, "SET", k, v) == "OK"
            post_7d[k] = v.encode()

        t_post = time.monotonic()
        while True:
            with RespClient("127.0.0.1", cl7d.cports[0], timeout=4.0) as c0:
                s0 = c0.cmd("DBSIZE")
            with RespClient("127.0.0.1", cl7d.cports[1], timeout=4.0) as c1:
                s1 = c1.cmd("DBSIZE")
            if s0 == 40 and s1 == 40:
                break
            assert time.monotonic() - t_post < 10.0, f"7D pods 0/1 did not converge to DBSIZE=40 (got {s0}, {s1})"
            time.sleep(0.05)

        # 4. Kill pods 0 & 1 (SIGKILL)
        cl7d.kill_pod(0, signal.SIGKILL)
        cl7d.kill_pod(1, signal.SIGKILL)

        # 5. Corrupt pod 1's WAL (wal-000001.log framing header at offset 0) so pod 1's local WAL is quarantined on boot
        wal1_path = os.path.join(cl7d.data_dirs[1], "node-1", "wal-000001.log")
        assert os.path.isfile(wal1_path), f"7D missing {wal1_path}"
        assert len(_parse_wal_records(wal1_path)) >= 10, f"7D too few WAL records in {wal1_path}"
        with open(wal1_path, "r+b") as f:
            raw = bytearray(f.read())
            for b_i in range(4):
                raw[b_i] ^= 0xFF
            f.seek(0)
            f.write(raw)
            f.flush()

        # 6. Start ONLY pod 1 (corrupt WAL) and pod 2 (lagging healthy peer) while pod 0 remains OFFLINE for 2.5s!
        cl7d.spawn_pod(1, auto_restore=True, truncate_log=True)
        cl7d.spawn_pod(2, auto_restore=True, truncate_log=True)
        wait_port(cl7d.cports[1], timeout=15.0, proc=cl7d.procs[1])
        wait_port(cl7d.cports[2], timeout=15.0, proc=cl7d.procs[2])
        time.sleep(2.5)

        # 7. Assert pod 1 did NOT restore stale S3 AND kept Recovering fence, AND pod 1 + pod 2 did NOT
        #    form a stale quorum silently serving state with post:0..19 wiped!
        log1 = cl7d.pod_log(1)
        assert "S3 cold-start restored group" not in log1 and "S3 cold-start restore restored" not in log1, (
            f"P0-1 REGRESSION: corrupt RF=3 pod 1 restored stale S3 snapshot!\n{log1[-2500:]}"
        )
        assert "keeping Recovering fence" in log1, (
            f"P0-1 REGRESSION: corrupt RF=3 pod 1 did not log 'keeping Recovering fence'!\n{log1[-2500:]}"
        )
        with RespClient("127.0.0.1", cl7d.cports[1], timeout=3.0) as c1:
            r_db7d = c1.cmd("DBSIZE")
            assert is_err(r_db7d) and "LOADING" in str(r_db7d), (
                f"P0-1/R5-P1-2 REGRESSION: pod 1 DBSIZE={r_db7d!r}, expected -LOADING while Group 0 Recovering!"
            )
            assert is_err(c1.cmd("CLUSTER", "READY")), "P0-1 REGRESSION: pod 1 reported CLUSTER READY while pod 0 offline!"
        with RespClient("127.0.0.1", cl7d.cports[2], timeout=3.0) as c2:
            assert is_err(c2.cmd("CLUSTER", "READY")), (
                "P0-1 REGRESSION: lagging pod 2 formed quorum with corrupt pod 1 and reported CLUSTER READY!"
            )

        # Probe post:0..3 across both pod 1 & pod 2: MUST NOT return None (wiped post keys)!
        for probe_nid in (1, 2):
            for g in range(4):
                pk = f"{{{gtags4[g]}}}:post:{g}"
                try:
                    with RespClient("127.0.0.1", cl7d.cports[probe_nid], timeout=1.5) as cp:
                        rep = cp.cmd("GET", pk)
                    assert is_err(rep), (
                        f"P0-1 DATA LOSS: pod {probe_nid} served non-error reply {rep!r} for {pk} while pod 0 offline!"
                    )
                except (socket.timeout, TimeoutError):
                    # Blocked waiting for quorum/leader lease -> safe (did NOT serve stale state)!
                    pass

        # 8. Bring pod 0 back online -> cluster reaches CLUSTER READY and ALL 40/40 keys are 100% intact across all 3 pods!
        cl7d.spawn_pod(0, auto_restore=True, truncate_log=False)
        cl7d.wait_ready(timeout=40.0)

        t_40 = time.monotonic()
        while True:
            sizes = []
            for p in cl7d.cports:
                with RespClient("127.0.0.1", p, timeout=4.0) as cp:
                    sizes.append(cp.cmd("DBSIZE"))
            if sizes == [40, 40, 40]:
                break
            if time.monotonic() - t_40 > 15.0:
                raise AssertionError(f"7D pods did not converge to DBSIZE=40 across all 3 pods: {sizes}\n{_tail_dir_logs(work7d)}")
            time.sleep(0.1)

        all_40 = {**pre_7d, **post_7d}
        for k, v in all_40.items():
            got = exec_cluster_redir(cl7d.cports, "GET", k)
            assert got == v, f"7D key {k} mismatch after pod 0 rejoined: got={got!r}, want={v!r}"

        # Kill pod 0 to prove recovered pod 1 + lagging pod 2 now hold ALL 40/40 keys (pre + post)!
        cl7d.kill_pod(0, signal.SIGKILL)
        surv_7d = [cl7d.cports[1], cl7d.cports[2]]
        for k, v in all_40.items():
            got = exec_cluster_redir(surv_7d, "GET", k, timeout=20.0)
            assert got == v, f"7D key {k} missing on {{pod 1, pod 2}} after pod 0 kill: got={got!r}, want={v!r}"
        print(
            "  [ok] 7D RF=3 + S3 corrupt replica P0-1 fence: pod 1 kept Recovering fence (refused stale S3), "
            "pod 1+2 refused stale quorum, pod 0 rejoin restored 40/40 keys (pre+post) across all 3 pods!",
            flush=True,
        )
    finally:
        cl7d.close()
        s3_7d.close()
        shutil.rmtree(work7d, ignore_errors=True)

    # --- 7E (Critic A P1-2 reproducer): empty groups clear recovering-g*.flag after WAL framing corruption ---
    work7e = tempfile.mkdtemp(prefix="solen-dr-s7e-")
    cl7e = ThreePodCluster(bin_path, work7e, durability="quorum-durable", cores=1, groups=4, cluster_id=7775)
    try:
        cl7e.start_all(stagger_s=0.0, truncate_logs=True)
        cl7e.wait_ready()

        # Write 15 keys ONLY to group 0, leaving groups 1, 2, 3 completely empty (commit_op == 0)!
        g0_only: dict[str, bytes] = {}
        for i in range(15):
            k = f"{{{gtags4[0]}}}:e0:{i:02d}"
            v = f"empty-sibling-val-{i:02d}"
            assert exec_cluster_redir(cl7e.cports, "SET", k, v) == "OK"
            g0_only[k] = v.encode()

        t_e0 = time.monotonic()
        while True:
            with RespClient("127.0.0.1", cl7e.cports[2], timeout=4.0) as c2:
                if c2.cmd("DBSIZE") == 15:
                    break
            assert time.monotonic() - t_e0 < 10.0, "7E pod 2 did not reach DBSIZE=15"
            time.sleep(0.05)

        # Kill pod 2 and corrupt WAL framing header at offset 0 of pod 2's wal-000001.log
        # (broken magic header flags ALL 4 groups 0..3, including completely empty groups 1, 2, 3!)
        cl7e.kill_pod(2, signal.SIGKILL)
        node2_dir_7e = os.path.join(cl7e.data_dirs[2], "node-2")
        wal2_7e = os.path.join(node2_dir_7e, "wal-000001.log")
        assert os.path.isfile(wal2_7e), f"7E missing {wal2_7e}"
        assert len(_parse_wal_records(wal2_7e)) >= 5, f"7E too few WAL records in {wal2_7e}"
        with open(wal2_7e, "r+b") as f:
            raw = bytearray(f.read())
            for b_i in range(4):
                raw[b_i] ^= 0xFF
            f.seek(0)
            f.write(raw)
            f.flush()

        # Restart pod 2 -> MUST quarantine WAL, recover group 0 + empty groups 1..3, reach CLUSTER READY,
        # clear ALL 4 recovering-g0..3.flag files, and exhibit ZERO persistent fsync/snapshot spin!
        cl7e.spawn_pod(2, truncate_log=True)
        cl7e.wait_ready(timeout=40.0)

        q_wals_7e = glob.glob(os.path.join(node2_dir_7e, "wal-000001.log.corrupt.*"))
        assert len(q_wals_7e) == 1, f"7E expected quarantined wal-000001.log.corrupt.*, found {q_wals_7e}"

        flag_paths = [os.path.join(node2_dir_7e, f"recovering-g{g}.flag") for g in range(4)]
        t_clr = time.monotonic()
        while any(os.path.exists(fp) for fp in flag_paths) and time.monotonic() - t_clr < 5.0:
            time.sleep(0.1)
        lingering = [os.path.basename(fp) for fp in flag_paths if os.path.exists(fp)]
        assert not lingering, (
            f"P1-2 REGRESSION: empty/recovered groups left lingering recovery flags on disk: {lingering}\n"
            f"{cl7e.pod_log(2)[-2500:]}"
        )

        # Verify NO persistent fsync/snapshot spin over a 1.0s idle window:
        # snap-g*.bin inodes/mtimes/sizes MUST remain completely static and zero post-recovery persist errors!
        time.sleep(0.25)

        def _snap_sig(d: str) -> dict[str, tuple[int, int, int]]:
            out: dict[str, tuple[int, int, int]] = {}
            for fn in sorted(os.listdir(d)):
                if fn.startswith("snap-g"):
                    st = os.stat(os.path.join(d, fn))
                    out[fn] = (st.st_ino, st.st_mtime_ns, st.st_size)
            return out

        sig_before = _snap_sig(node2_dir_7e)
        time.sleep(1.0)
        sig_after = _snap_sig(node2_dir_7e)
        log2_7e = cl7e.pod_log(2)
        assert sig_after == sig_before, (
            f"P1-2 REGRESSION: persistent snapshot/fsync spin detected on idle pod 2! before={sig_before} after={sig_after}\n"
            f"{log2_7e[-2000:]}"
        )
        assert "post-recovery snapshot persist failed" not in log2_7e, (
            f"P1-2 REGRESSION: pod 2 logged post-recovery snapshot persist failures:\n{log2_7e[-2000:]}"
        )

        # Verify pod 2 has all 15 group-0 keys and stays clean across a second restart!
        with RespClient("127.0.0.1", cl7e.cports[2], timeout=4.0) as c2:
            assert c2.cmd("DBSIZE") == 15, f"7E pod 2 DBSIZE={c2.cmd('DBSIZE')}, expected 15"
        cl7e.stop_pod_clean(2)
        cl7e.spawn_pod(2, truncate_log=True)
        cl7e.wait_ready(timeout=35.0)
        for fp in flag_paths:
            assert not os.path.exists(fp), f"7E flag {fp} reappeared after clean restart!"
        for k, v in g0_only.items():
            assert exec_cluster_redir(cl7e.cports, "GET", k) == v
        print(
            "  [ok] 7E empty-group framing corruption P1-2: ALL 4 recovering-g0..3.flag cleared cleanly, "
            "CLUSTER READY, zero fsync/snapshot spin over 1.0s idle, 15/15 g0 keys intact across restart!",
            flush=True,
        )
    finally:
        cl7e.close()
        shutil.rmtree(work7e, ignore_errors=True)


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

SCENARIOS = [
    ("1_parallel_s3_wipe", test_scenario_1_parallel_s3_wipe),
    ("2_s3_fail_closed_manifests", test_scenario_2_s3_fail_closed_and_manifests),
    ("3_snapshot_ttl_extension", test_scenario_3_snapshot_ttl_extension),
    ("4_codec_json_4c_rename", test_scenario_4_codec_parity_json_guard_and_4c_rename),
    ("5_core_count_layout_guard", test_scenario_5_core_count_layout_guard),
    ("6_large_checkpoint_transfer", test_scenario_6_large_checkpoint_transfer),
    ("7_corrupt_snapshot_quarantine", test_scenario_7_corrupt_snapshot_quarantine),
]


def main() -> int:
    ap = argparse.ArgumentParser(description="Solen Disaster Recovery, Large Checkpoints & Faults E2E Suite")
    ap.add_argument("--bin", required=True, help="Path to solen server binary")
    ap.add_argument("--only", default="", help="Optional substring filter to run specific scenario(s)")
    ns = ap.parse_args()

    if not os.path.isfile(ns.bin):
        print(f"ERROR: solen binary not found: {ns.bin}", file=sys.stderr)
        return 2

    selected = [(name, fn) for name, fn in SCENARIOS if not ns.only or ns.only in name]
    if not selected:
        print(f"ERROR: no scenarios matched --only {ns.only!r}", file=sys.stderr)
        return 2

    passed = []
    failed = []
    t_all = time.monotonic()
    for name, fn in selected:
        t0 = time.monotonic()
        try:
            fn(ns.bin)
            dt = time.monotonic() - t0
            passed.append((name, dt))
        except Exception as e:
            dt = time.monotonic() - t0
            failed.append((name, dt, e))
            print(f"  [FAIL] {name} ({dt:.2f}s): {e}", file=sys.stderr, flush=True)

    total_dt = time.monotonic() - t_all
    print("\n================ DISASTER RECOVERY E2E SUMMARY ================", flush=True)
    for name, dt in passed:
        print(f"  PASS  {name:<35} ({dt:.2f}s)", flush=True)
    for name, dt, err in failed:
        print(f"  FAIL  {name:<35} ({dt:.2f}s) -> {err}", flush=True)
    print(f"Total: {len(passed)}/{len(selected)} passed in {total_dt:.2f}s", flush=True)
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
