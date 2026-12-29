#!/usr/bin/env python3
"""Comprehensive live memory exhaustion, cache eviction, pre-admission OOM bomb,
WATCH accounting, RDBLOAD accounting, and 3-pod RF=3 cluster replicated eviction
& active TTL reclamation torture test suite for Solen.

Stdlib-only. Uses TCP ports strictly in 32000..32999 and cleans up every spawned
child process (by exact PID) and temporary directory on exit.
"""

import argparse
import atexit
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import traceback


# ---------------------------------------------------------------------------
# Strict port range (32000..32999) & global safety-net cleanup
# ---------------------------------------------------------------------------

PORT_MIN = 32000
PORT_MAX = 32999

_ACTIVE_PROCS = set()
_ACTIVE_DIRS = set()


def _cleanup_all():
    for proc in list(_ACTIVE_PROCS):
        try:
            if proc.poll() is None:
                os.kill(proc.pid, signal.SIGKILL)
                proc.wait(timeout=3)
        except Exception:
            pass
        _ACTIVE_PROCS.discard(proc)
    for d in list(_ACTIVE_DIRS):
        try:
            shutil.rmtree(d, ignore_errors=True)
        except Exception:
            pass
        _ACTIVE_DIRS.discard(d)


atexit.register(_cleanup_all)


class PortAllocator:
    def __init__(self, start: int = PORT_MIN, end: int = PORT_MAX):
        self.next_port = start
        self.end = end

    def alloc(self, count: int = 1):
        ports = []
        for _ in range(count):
            while self.next_port <= self.end:
                p = self.next_port
                self.next_port += 1
                if self._is_free(p):
                    ports.append(p)
                    break
            else:
                raise RuntimeError(f"Exhausted port range {PORT_MIN}..{PORT_MAX}")
        for p in ports:
            assert PORT_MIN <= p <= PORT_MAX, f"port {p} out of allowed range"
        return ports[0] if count == 1 else ports

    def alloc_contiguous(self, count: int):
        """Allocate `count` consecutive free TCP ports strictly within PORT_MIN..PORT_MAX."""
        while self.next_port + count - 1 <= self.end:
            base = self.next_port
            if all(self._is_free(base + off) for off in range(count)):
                self.next_port = base + count
                for p in range(base, base + count):
                    assert PORT_MIN <= p <= PORT_MAX, f"port {p} out of allowed range"
                return base
            self.next_port += 1
        raise RuntimeError(f"Exhausted contiguous block of {count} ports in {PORT_MIN}..{PORT_MAX}")

    @staticmethod
    def _is_free(port: int) -> bool:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind(("127.0.0.1", port))
            return True
        except OSError:
            return False
        finally:
            s.close()


PORTS = PortAllocator()


# ---------------------------------------------------------------------------
# Stdlib RESP2/RESP3 TCP client with pipelining
# ---------------------------------------------------------------------------

class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 8.0):
        self.host = host
        self.port = port
        self.s = socket.create_connection((host, port), timeout=timeout)
        self.s.settimeout(timeout)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()

    def close(self):
        try:
            self.s.close()
        except OSError:
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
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
                raise EOFError(f"connection closed on {self.host}:{self.port}")
            self.buf.extend(chunk)

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.s.recv(65536)
            if not chunk:
                raise EOFError(f"connection closed on {self.host}:{self.port}")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def read_reply(self):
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
        raise ValueError(f"unexpected RESP prefix: {line!r}")

    @staticmethod
    def encode_cmd(*args) -> bytes:
        buf = bytearray(f"*{len(args)}\r\n".encode())
        for a in args:
            b = a if isinstance(a, (bytes, bytearray)) else str(a).encode("utf-8")
            buf.extend(f"${len(b)}\r\n".encode())
            buf.extend(b)
            buf.extend(b"\r\n")
        return bytes(buf)

    def send(self, *args):
        self.s.sendall(self.encode_cmd(*args))

    def cmd(self, *args):
        self.send(*args)
        return self.read_reply()

    def pipeline(self, cmds):
        if not cmds:
            return []
        payload = bytearray()
        for c in cmds:
            payload.extend(self.encode_cmd(*c))
        self.s.sendall(payload)
        return [self.read_reply() for _ in range(len(cmds))]

    def info_dict(self, section: str = None) -> dict:
        raw = self.cmd("INFO", section) if section else self.cmd("INFO")
        if is_err(raw):
            raise RuntimeError(f"INFO failed: {raw}")
        txt = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)
        out = {}
        for line in txt.splitlines():
            line = line.strip()
            if not line or line.startswith("#") or ":" not in line:
                continue
            k, v = line.split(":", 1)
            out[k] = v
        return out


def is_err(reply) -> bool:
    return isinstance(reply, tuple) and len(reply) == 2 and reply[0] == "ERR"


def is_oom(reply) -> bool:
    return is_err(reply) and "OOM" in reply[1].upper() and reply[1].upper().startswith("OOM")


def _crc16_xmodem(data: bytes) -> int:
    crc = 0
    for b in data:
        crc ^= b << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
    return crc


def redis_hash_slot(key: str) -> int:
    kb = key.encode("utf-8")
    s = kb.find(b"{")
    if s != -1:
        e = kb.find(b"}", s + 1)
        if e != -1 and e > s + 1:
            kb = kb[s + 1 : e]
    return _crc16_xmodem(kb) & 0x3FFF


def group_for_slot(slot: int, num_groups: int = 12) -> int:
    base = 16384 // num_groups
    rem = 16384 % num_groups
    split = rem * (base + 1)
    if slot < split:
        return slot // (base + 1)
    return rem + (slot - split) // base


def find_tags_for_groups(num_groups: int = 12, prefix: str = "gt") -> dict:
    found = {}
    i = 0
    while len(found) < num_groups:
        tag = f"{prefix}{i}"
        g = group_for_slot(redis_hash_slot(f"{{{tag}}}"), num_groups)
        if g not in found:
            found[g] = tag
        i += 1
    return found


def get_rss_kb(pid: int) -> int:
    out = subprocess.check_output(
        ["ps", "-o", "rss=", "-p", str(pid)], stderr=subprocess.DEVNULL
    ).decode().strip()
    return int(out) if out else 0


def wait_port(port: int, proc: subprocess.Popen = None, timeout: float = 12.0):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"Solen exited prematurely with code {proc.returncode}")
        try:
            with RespClient("127.0.0.1", port, timeout=1.0) as c:
                if c.cmd("PING") == "PONG":
                    return
        except Exception:
            time.sleep(0.08)
    raise RuntimeError(f"port {port} did not become ready within {timeout}s")


def exec_cluster_cmd(ports, *args, retries: int = 30, timeout: float = 4.0):
    """Execute a command against a cluster, following MOVED and retrying TRYAGAIN/failover."""
    idx = 0
    last_err = None
    for attempt in range(retries):
        p = ports[idx % len(ports)]
        try:
            with RespClient("127.0.0.1", p, timeout=timeout) as c:
                r = c.cmd(*args)
            if is_err(r):
                msg = r[1]
                if msg.startswith("MOVED "):
                    target_port = int(msg.split()[2].split(":")[1])
                    if target_port in ports:
                        idx = ports.index(target_port)
                    else:
                        with RespClient("127.0.0.1", target_port, timeout=timeout) as c2:
                            r = c2.cmd(*args)
                            if not is_err(r):
                                return r
                    continue
                if "TRYAGAIN" in msg or "CLUSTERDOWN" in msg or "LOADING" in msg:
                    last_err = r
                    idx += 1
                    time.sleep(0.15)
                    continue
            return r
        except Exception as e:
            last_err = e
            idx += 1
            time.sleep(0.15)
    raise RuntimeError(f"cluster cmd {args[:3]} failed after {retries} attempts: {last_err!r}")


# ---------------------------------------------------------------------------
# Process & Cluster lifecycle managers (exact-PID cleanup + log capture)
# ---------------------------------------------------------------------------

class SolenStandalone:
    def __init__(self, bin_path: str, cores: int = 1, maxmemory: str = None,
                 eviction: str = None, extra_args=None, tag: str = "sa"):
        self.bin_path = bin_path
        self.cores = cores
        self.maxmemory = maxmemory
        self.eviction = eviction
        self.extra_args = list(extra_args or [])
        self.tag = tag
        self.work = tempfile.mkdtemp(prefix=f"solen-mem-{tag}-")
        _ACTIVE_DIRS.add(self.work)
        self.port = PORTS.alloc()
        self.log_path = os.path.join(self.work, "solen.log")
        self.proc = None
        self._log_fh = None

    def start(self):
        cmd = [
            self.bin_path,
            "--host", "127.0.0.1",
            "--port", str(self.port),
            "--cores", str(self.cores),
            "--wal-ballast-mb", "0",
        ]
        if self.maxmemory is not None:
            cmd.extend(["--maxmemory", str(self.maxmemory)])
        if self.eviction is not None:
            cmd.extend(["--eviction", str(self.eviction)])
        cmd.extend(self.extra_args)
        self._log_fh = open(self.log_path, "ab")
        self.proc = subprocess.Popen(cmd, stdout=self._log_fh, stderr=self._log_fh)
        _ACTIVE_PROCS.add(self.proc)
        wait_port(self.port, proc=self.proc)
        return self

    def client(self, timeout: float = 8.0) -> RespClient:
        return RespClient("127.0.0.1", self.port, timeout=timeout)

    def rss_kb(self) -> int:
        assert self.proc is not None
        return get_rss_kb(self.proc.pid)

    def tail_log(self, max_lines: int = 40) -> str:
        try:
            with open(self.log_path, "r", errors="replace") as f:
                lines = f.readlines()
            return "".join(lines[-max_lines:])
        except Exception as e:
            return f"<failed reading log: {e}>"

    def stop(self):
        if self.proc is not None:
            try:
                if self.proc.poll() is None:
                    os.kill(self.proc.pid, signal.SIGKILL)
                    self.proc.wait(timeout=5)
            except Exception:
                pass
            _ACTIVE_PROCS.discard(self.proc)
            self.proc = None
        if self._log_fh is not None:
            try:
                self._log_fh.close()
            except Exception:
                pass
            self._log_fh = None
        shutil.rmtree(self.work, ignore_errors=True)
        _ACTIVE_DIRS.discard(self.work)

    def __enter__(self):
        try:
            return self.start()
        except Exception:
            print(f"--- Solen ({self.tag}, port {self.port}) startup failure log tail ---", flush=True)
            print(self.tail_log(40), flush=True)
            self.stop()
            raise

    def __exit__(self, exc_type, exc, tb):
        if exc_type is not None:
            print(f"--- Solen ({self.tag}, port {self.port}) log tail ---", flush=True)
            print(self.tail_log(30), flush=True)
        self.stop()


class SolenCluster:
    def __init__(self, bin_path: str, nodes: int = 3, cores: int = 1, groups: int = 12,
                 rf: int = 3, maxmemory: str = None, eviction: str = None,
                 proxy_redirects: bool = True, tag: str = "cl"):
        self.bin_path = bin_path
        self.nodes = nodes
        self.cores = cores
        self.groups = groups
        self.rf = rf
        self.maxmemory = maxmemory
        self.eviction = eviction
        self.proxy_redirects = proxy_redirects
        self.tag = tag
        self.work = tempfile.mkdtemp(prefix=f"solen-cl-{tag}-")
        _ACTIVE_DIRS.add(self.work)
        self.client_ports = PORTS.alloc(nodes)
        # Multi-core cluster mode binds cluster_port + core_id (0..cores-1) per node.
        stride = max(cores, 1)
        self.cluster_ports = [PORTS.alloc_contiguous(stride) for _ in range(nodes)]
        self.procs = {}
        self._log_fhs = {}
        self.log_paths = {}

    def start(self):
        peers = ",".join(
            f"{i}=127.0.0.1:{self.client_ports[i]}:{self.cluster_ports[i]}"
            for i in range(self.nodes)
        )
        for i in range(self.nodes):
            dd = os.path.join(self.work, f"d{i}")
            os.makedirs(dd, exist_ok=True)
            lp = os.path.join(self.work, f"node{i}.log")
            self.log_paths[i] = lp
            fh = open(lp, "ab")
            self._log_fhs[i] = fh
            cmd = [
                self.bin_path,
                "--cluster-mode", "cluster",
                "--host", "127.0.0.1",
                "--port", str(self.client_ports[i]),
                "--cluster-port", str(self.cluster_ports[i]),
                "--node-id", str(i),
                "--cores", str(self.cores),
                "--groups", str(self.groups),
                "--rf", str(self.rf),
                "--peers", peers,
                "--data-dir", dd,
                "--wal-ballast-mb", "0",
            ]
            if self.proxy_redirects:
                cmd.append("--proxy-redirects")
            if self.maxmemory is not None:
                cmd.extend(["--maxmemory", str(self.maxmemory)])
            if self.eviction is not None:
                cmd.extend(["--eviction", str(self.eviction)])
            proc = subprocess.Popen(cmd, stdout=fh, stderr=fh)
            self.procs[i] = proc
            _ACTIVE_PROCS.add(proc)

        for i in range(self.nodes):
            wait_port(self.client_ports[i], proc=self.procs[i], timeout=15.0)

        # Wait until cluster groups finish initial election and accept a probe write/read.
        t0 = time.monotonic()
        while time.monotonic() - t0 < 12.0:
            try:
                r = exec_cluster_cmd(self.client_ports, "SET", "__probe_boot__", "ok", retries=3, timeout=1.5)
                if r == "OK":
                    exec_cluster_cmd(self.client_ports, "DEL", "__probe_boot__", retries=3, timeout=1.5)
                    break
            except Exception:
                pass
            time.sleep(0.15)
        else:
            raise RuntimeError("Cluster did not elect primaries within 12s")
        time.sleep(0.4)
        return self

    def kill_node(self, node_id: int):
        proc = self.procs.get(node_id)
        if proc is not None and proc.poll() is None:
            os.kill(proc.pid, signal.SIGKILL)
            proc.wait(timeout=5)
            _ACTIVE_PROCS.discard(proc)

    def alive_nodes(self):
        return [i for i, p in self.procs.items() if p is not None and p.poll() is None]

    def dump_logs(self, max_lines: int = 25):
        for i in range(self.nodes):
            print(f"--- Cluster ({self.tag}) node {i} (port {self.client_ports[i]}) log tail ---", flush=True)
            try:
                with open(self.log_paths[i], "r", errors="replace") as f:
                    lines = f.readlines()
                print("".join(lines[-max_lines:]), flush=True)
            except Exception as e:
                print(f"<failed reading log: {e}>", flush=True)

    def stop(self):
        for i, proc in list(self.procs.items()):
            if proc is not None:
                try:
                    if proc.poll() is None:
                        os.kill(proc.pid, signal.SIGKILL)
                        proc.wait(timeout=5)
                except Exception:
                    pass
                _ACTIVE_PROCS.discard(proc)
        self.procs.clear()
        for fh in self._log_fhs.values():
            try:
                fh.close()
            except Exception:
                pass
        self._log_fhs.clear()
        shutil.rmtree(self.work, ignore_errors=True)
        _ACTIVE_DIRS.discard(self.work)

    def __enter__(self):
        try:
            return self.start()
        except Exception:
            self.dump_logs(40)
            self.stop()
            raise

    def __exit__(self, exc_type, exc, tb):
        if exc_type is not None:
            self.dump_logs(30)
        self.stop()


# ---------------------------------------------------------------------------
# Minimal stdlib RDB v9..v11 parser for string datasets (ground-truth replica diff)
# ---------------------------------------------------------------------------

def _rdb_lzf_decompress(comp: bytes, out_len: int) -> bytes:
    out = bytearray()
    i = 0
    n = len(comp)
    while i < n:
        ctrl = comp[i]
        i += 1
        if ctrl < 32:
            lit_len = ctrl + 1
            out.extend(comp[i : i + lit_len])
            i += lit_len
        else:
            length = (ctrl >> 5) + 2
            if length == 9:
                length += comp[i]
                i += 1
            back = ((ctrl & 0x1F) << 8) + comp[i] + 1
            i += 1
            start = len(out) - back
            for k in range(length):
                out.append(out[start + k])
    if len(out) != out_len:
        raise ValueError(f"LZF length mismatch {len(out)} != {out_len}")
    return bytes(out)


def _rdb_read_len(data: bytes, pos: int):
    b = data[pos]
    pos += 1
    enc = b >> 6
    if enc == 0:
        return False, b & 0x3F, pos
    if enc == 1:
        val = ((b & 0x3F) << 8) | data[pos]
        return False, val, pos + 1
    if enc == 2:
        if b == 0x80:
            (val,) = struct.unpack_from(">I", data, pos)
            return False, val, pos + 4
        if b == 0x81:
            (val,) = struct.unpack_from(">Q", data, pos)
            return False, val, pos + 8
        raise ValueError(f"invalid RDB 0x8x length marker {b:#x}")
    return True, b & 0x3F, pos


def _rdb_read_string(data: bytes, pos: int):
    is_enc, val, pos = _rdb_read_len(data, pos)
    if not is_enc:
        return data[pos : pos + val], pos + val
    if val == 0:  # INT8
        (iv,) = struct.unpack_from("<b", data, pos)
        return str(iv).encode(), pos + 1
    if val == 1:  # INT16
        (iv,) = struct.unpack_from("<h", data, pos)
        return str(iv).encode(), pos + 2
    if val == 2:  # INT32
        (iv,) = struct.unpack_from("<i", data, pos)
        return str(iv).encode(), pos + 4
    if val == 3:  # LZF
        _, clen, pos = _rdb_read_len(data, pos)
        _, ulen, pos = _rdb_read_len(data, pos)
        raw = _rdb_lzf_decompress(data[pos : pos + clen], ulen)
        return raw, pos + clen
    raise ValueError(f"unsupported RDB string encoding {val}")


def parse_rdb_string_kv(path: str) -> dict:
    """Parse an RDB v9..v11 file containing string entries into {key_bytes: val_bytes}."""
    with open(path, "rb") as f:
        data = f.read()
    if len(data) < 18 or not data.startswith(b"REDIS"):
        raise ValueError(f"invalid RDB header in {path}")
    pos = 9
    kv = {}
    while pos < len(data):
        op = data[pos]
        pos += 1
        if op == 0xFF:  # EOF
            break
        if op == 0xFA:  # AUX
            _, pos = _rdb_read_string(data, pos)
            _, pos = _rdb_read_string(data, pos)
        elif op == 0xFE:  # SELECTDB
            _, _, pos = _rdb_read_len(data, pos)
        elif op == 0xFB:  # RESIZEDB
            _, _, pos = _rdb_read_len(data, pos)
            _, _, pos = _rdb_read_len(data, pos)
        elif op == 0xFC:  # EXPIRETIME_MS
            pos += 8
        elif op == 0xFD:  # EXPIRETIME
            pos += 4
        elif op == 0xF9:  # IDLE
            _, _, pos = _rdb_read_len(data, pos)
        elif op == 0xF8:  # FREQ
            pos += 1
        elif op == 0x00:  # RDB_TYPE_STRING
            k, pos = _rdb_read_string(data, pos)
            v, pos = _rdb_read_string(data, pos)
            kv[k] = v
        else:
            raise ValueError(f"unexpected RDB type opcode {op:#x} at offset {pos - 1}")
    return kv


# ---------------------------------------------------------------------------
# Scenario 1: 1-Pod (1C & 4C) Cache Policies & Hot-Key Survival
# ---------------------------------------------------------------------------

ALL_POLICIES = [
    ("noeviction", "noeviction"),
    ("sieve", "sieve"),
    ("allkeys-lru", "sieve"),
    ("allkeys-lfu", "sieve"),
    ("allkeys-random", "sieve"),
    ("volatile-lru", "volatile-lru"),
    ("volatile-lfu", "volatile-lru"),
    ("volatile-random", "volatile-lru"),
    ("volatile-ttl", "volatile-ttl"),
    ("s3fifo", "s3fifo"),
]


def test_1a_all_policies_cli_and_config_set(bin_path: str):
    print("  [1a] All 10 eviction policies via CLI --eviction AND CONFIG SET (1C & 4C)...", flush=True)
    # Verify CLI --eviction accepts every standard policy cleanly.
    for pol, expected in ALL_POLICIES:
        with SolenStandalone(bin_path, cores=1, maxmemory="1mb", eviction=pol, tag=f"pol-{pol}") as srv:
            with srv.client() as c:
                got = c.cmd("CONFIG", "GET", "maxmemory-policy")
                assert got == [b"maxmemory-policy", expected.encode()], (
                    f"CLI --eviction {pol}: expected {expected!r}, got {got!r}"
                )

    # Verify runtime CONFIG SET maxmemory-policy for all 10 policies on both 1C and 4C.
    for cores in (1, 4):
        with SolenStandalone(bin_path, cores=cores, maxmemory="1mb", eviction="noeviction", tag=f"pol-cfg-{cores}c") as srv:
            with srv.client() as c:
                for pol, expected in ALL_POLICIES:
                    res = c.cmd("CONFIG", "SET", "maxmemory-policy", pol)
                    assert res == "OK", f"{cores}C CONFIG SET maxmemory-policy {pol} failed: {res!r}"
                    got = c.cmd("CONFIG", "GET", "maxmemory-policy")
                    assert got == [b"maxmemory-policy", expected.encode()], (
                        f"{cores}C CONFIG GET after {pol}: expected {expected!r}, got {got!r}"
                    )
    print("    [ok] All 10 policies accepted via CLI --eviction and runtime CONFIG SET (1C & 4C)", flush=True)


def test_1b_noeviction_oom_and_recovery(bin_path: str):
    print("  [1b] noeviction: fill to -OOM, verify health/reads, DEL & FLUSHALL recovery...", flush=True)
    with SolenStandalone(bin_path, cores=1, maxmemory="256kb", eviction="noeviction", tag="noevict") as srv:
        with srv.client() as c:
            val4k = b"N" * 4096
            written = []
            saw_oom = False
            for i in range(200):
                k = f"ne:{i}"
                r = c.cmd("SET", k, val4k)
                if is_oom(r):
                    saw_oom = True
                    break
                assert r == "OK", f"unexpected SET reply before OOM: {r!r}"
                written.append(k)
            assert saw_oom, "Expected -OOM under --maxmemory 256kb --eviction noeviction"
            assert len(written) >= 20, f"Too few keys accepted before OOM: {len(written)}"

            # Verify zero evictions, server healthy, reads succeed.
            stats = c.info_dict("stats")
            assert int(stats["evicted_keys"]) == 0, f"noeviction evicted keys: {stats['evicted_keys']}"
            assert c.cmd("PING") == "PONG"
            for k in written:
                assert c.cmd("GET", k) == val4k, f"key {k} corrupted/missing after OOM"

            # DEL half the keys -> writes must succeed again!
            del_batch = written[: len(written) // 2]
            deleted = c.cmd("DEL", *del_batch)
            assert deleted == len(del_batch), f"DEL returned {deleted}, expected {len(del_batch)}"
            for i in range(5):
                r = c.cmd("SET", f"ne_after_del:{i}", val4k)
                assert r == "OK", f"SET after DEL failed: {r!r}"

            # Refill to -OOM again, then FLUSHALL -> writes succeed cleanly!
            saw_oom2 = False
            for i in range(200):
                r = c.cmd("SET", f"ne_refill:{i}", val4k)
                if is_oom(r):
                    saw_oom2 = True
                    break
            assert saw_oom2, "Expected second -OOM on refill"
            assert c.cmd("FLUSHALL") == "OK"
            assert c.cmd("DBSIZE") == 0
            mem_after_flush = int(c.info_dict("memory")["used_memory"])
            assert mem_after_flush == 0, f"used_memory after FLUSHALL = {mem_after_flush}"
            for i in range(10):
                assert c.cmd("SET", f"ne_post_flush:{i}", val4k) == "OK"
    print("    [ok] noeviction hit -OOM cleanly, stayed healthy, recovered via DEL & FLUSHALL", flush=True)


def _run_hot_key_survival(bin_path: str, cores: int, policy: str):
    tag = f"hot-{policy}-{cores}c"
    maxmem_bytes = 512 * 1024  # 512 KiB
    val4k = b"H" * 4096
    cold4k = b"C" * 4096
    num_hot = 10
    # 5 MiB flood = 1,280 x 4 KiB keys = 10x --maxmemory!
    num_cold = 1280

    with SolenStandalone(bin_path, cores=cores, maxmemory="512kb", eviction=policy, tag=tag) as srv:
        with srv.client() as c:
            # Seed 10 hot keys (4 KiB each = ~40 KiB total).
            hot_keys = [f"hot:{i}" for i in range(num_hot)]
            for hk in hot_keys:
                r = c.cmd("SET", hk, val4k)
                assert r == "OK", f"seed {hk} failed: {r!r}"
            # Touch hot keys initially so SIEVE visited bits are set.
            for hk in hot_keys:
                assert c.cmd("GET", hk) == val4k

            rss_before = srv.rss_kb()
            rss_mid = rss_before

            # Continuously GET hot keys while flooding 5 MiB of cold keys.
            batch_size = 8
            for start in range(0, num_cold, batch_size):
                cmds = []
                for j in range(start, min(start + batch_size, num_cold)):
                    cmds.append(("SET", f"cold:{j}", cold4k))
                for hk in hot_keys:
                    cmds.append(("GET", hk))
                replies = c.pipeline(cmds)
                for r in replies[: min(batch_size, num_cold - start)]:
                    assert r == "OK", f"{tag}: cold SET failed: {r!r}"
                if start == num_cold // 2:
                    rss_mid = srv.rss_kb()

            rss_after = srv.rss_kb()
            stats = c.info_dict("stats")
            mem = c.info_dict("memory")
            evicted = int(stats["evicted_keys"])
            used_mem = int(mem["used_memory"])

            # Check survival of hot keys vs early cold keys.
            hot_survived = 0
            for hk in hot_keys:
                got = c.cmd("GET", hk)
                if got == val4k:
                    hot_survived += 1

            early_cold_evicted = 0
            for j in range(100):
                if c.cmd("GET", f"cold:{j}") is None:
                    early_cold_evicted += 1

            rss_growth_kb = rss_after - rss_before
            rss_tail_growth_kb = rss_after - rss_mid
            print(
                f"    [{tag}] evicted={evicted}, used_mem={used_mem}/{maxmem_bytes}B, "
                f"hot_survived={hot_survived}/{num_hot}, early_cold_evicted={early_cold_evicted}/100, "
                f"rss_kb={rss_before}->{rss_mid}->{rss_after} (delta={rss_growth_kb}KB, 2nd-half={rss_tail_growth_kb}KB)",
                flush=True,
            )

            assert evicted > 0, f"{tag}: expected evicted_keys > 0, got {evicted}"
            assert used_mem <= int(maxmem_bytes * 1.15), (
                f"{tag}: used_memory={used_mem} exceeded bound ({maxmem_bytes * 1.15:.0f}B) vs 5 MiB flood"
            )
            # RSS must stay bounded/flat (no linear growth with 5 MiB churn; allow allocator slack).
            assert rss_growth_kb < 24 * 1024, (
                f"{tag}: RSS spiked excessively: {rss_before}KB -> {rss_after}KB (+{rss_growth_kb}KB)"
            )
            assert rss_tail_growth_kb < 12 * 1024, (
                f"{tag}: RSS kept growing in second half of flood: {rss_mid}KB -> {rss_after}KB"
            )
            assert hot_survived >= 8, (
                f"{tag}: only {hot_survived}/{num_hot} hot keys survived (< 80% threshold!)"
            )
            assert early_cold_evicted >= 80, (
                f"{tag}: expected early cold keys evicted (>= 80/100), got {early_cold_evicted}/100"
            )


def test_1c_hot_key_survival_1c_and_4c(bin_path: str):
    print("  [1c] sieve / allkeys-lru hot-key survival under 10x (5 MiB) flood (1C & 4C)...", flush=True)
    _run_hot_key_survival(bin_path, cores=1, policy="allkeys-lru")
    _run_hot_key_survival(bin_path, cores=1, policy="sieve")
    _run_hot_key_survival(bin_path, cores=4, policy="allkeys-lru")
    print("    [ok] Hot-key survival & bounded memory/RSS verified on 1C (allkeys-lru & sieve) and 4C", flush=True)


def test_1d_truthful_volatile_lru(bin_path: str):
    print("  [1d] Truthful volatile-lru (NEVER evicts persistent keys, -OOM when none volatile)...", flush=True)
    maxmem_bytes = 256 * 1024
    val4k = b"P" * 4096
    vol4k = b"V" * 4096

    with SolenStandalone(bin_path, cores=1, maxmemory="256kb", eviction="volatile-lru", tag="vol-lru") as srv:
        with srv.client() as c:
            # Fill ~40% of 256 KiB (~102 KiB) with persistent keys (25 x 4 KiB).
            persist_keys = [f"persist:{i}" for i in range(25)]
            for pk in persist_keys:
                assert c.cmd("SET", pk, val4k) == "OK"
            mem_after_persist = int(c.info_dict("memory")["used_memory"])
            assert 80_000 <= mem_after_persist <= 140_000, (
                f"unexpected persistent footprint {mem_after_persist}B (expected ~40% of 256KB)"
            )

            # Flood volatile (EX 3600) keys at 5x budget (320 x 4 KiB = 1.28 MiB).
            for i in range(320):
                r = c.cmd("SET", f"vol:{i}", vol4k, "EX", "3600")
                assert r == "OK", f"volatile SET vol:{i} failed unexpectedly: {r!r}"

            stats = c.info_dict("stats")
            mem = c.info_dict("memory")
            evicted = int(stats["evicted_keys"])
            used_mem = int(mem["used_memory"])
            assert evicted > 0, f"expected volatile evictions > 0, got {evicted}"
            assert used_mem <= int(maxmem_bytes * 1.10), f"used_memory {used_mem} exceeded 256KB budget"

            # 100% of persistent keys MUST survive untouched!
            for pk in persist_keys:
                got = c.cmd("GET", pk)
                assert got == val4k, f"PERSISTENT key {pk} was EVICTED or corrupted under volatile-lru: {got!r}"

            # Now fill remaining budget with persistent keys until NO volatile keys remain.
            # Further writes MUST return -OOM and NEVER evict any persistent key!
            extra_persist = []
            saw_oom = False
            for i in range(120):
                k = f"persist_fill:{i}"
                r = c.cmd("SET", k, val4k)
                if is_oom(r):
                    saw_oom = True
                    break
                assert r == "OK", f"unexpected reply while filling persistent keys: {r!r}"
                extra_persist.append(k)

            assert saw_oom, "Expected -OOM once all volatile keys were evicted and budget filled with persistent keys!"
            evicted_at_oom = int(c.info_dict("stats")["evicted_keys"])

            # Another write attempt MUST still return -OOM with ZERO additional evictions.
            r_more = c.cmd("SET", "persist_overflow", val4k)
            assert is_oom(r_more), f"expected -OOM when only persistent keys remain, got {r_more!r}"
            evicted_after = int(c.info_dict("stats")["evicted_keys"])
            assert evicted_after == evicted_at_oom, (
                f"evicted_keys increased from {evicted_at_oom} to {evicted_after} with only persistent keys!"
            )

            # Verify 100% of ALL accepted persistent keys (original + extra) survived untouched!
            for pk in persist_keys + extra_persist:
                got = c.cmd("GET", pk)
                assert got == val4k, f"persistent key {pk} lost after hitting OOM!"
    print("    [ok] volatile-lru evicted only volatile keys, preserved 100% persistent keys, returned -OOM at wall", flush=True)


def test_1e_volatile_ttl_ordering(bin_path: str):
    print("  [1e] volatile-ttl: short-TTL evicted BEFORE long-TTL, persistent keys untouched...", flush=True)
    val4k = b"T" * 4096
    # Part A: Same-shard ({ttl}) strict ordering — short-TTL keys MUST be evicted before ANY long-TTL key!
    with SolenStandalone(bin_path, cores=1, maxmemory="256kb", eviction="volatile-ttl", tag="vol-ttl-strict") as srv:
        with srv.client() as c:
            persist_keys = [f"{{ttl}}:p:{i}" for i in range(10)]
            short_keys = [f"{{ttl}}:short:{i}" for i in range(20)]
            long_keys = [f"{{ttl}}:long:{i}" for i in range(20)]

            for k in persist_keys:
                assert c.cmd("SET", k, val4k) == "OK"
            for k in short_keys:
                assert c.cmd("SET", k, val4k, "EX", "30") == "OK"
            for k in long_keys:
                assert c.cmd("SET", k, val4k, "EX", "3600") == "OK"
            assert c.cmd("DBSIZE") == 50

            # 256 KiB holds ~62 x 4 KiB keys -> adding 32 flood keys (~82 total) forces ~20 evictions!
            for i in range(32):
                r = c.cmd("SET", f"{{ttl}}:flood:{i}", val4k, "EX", "7200")
                assert r == "OK", f"strict flood:{i} failed: {r!r}"

            evicted = int(c.info_dict("stats")["evicted_keys"])
            assert evicted >= 18, f"expected >= 18 evictions, got {evicted}"
            for k in persist_keys:
                assert c.cmd("GET", k) == val4k, f"persistent key {k} evicted under volatile-ttl!"
            short_evicted = sum(1 for k in short_keys if c.cmd("GET", k) is None)
            long_evicted = sum(1 for k in long_keys if c.cmd("GET", k) is None)
            print(
                f"    [vol-ttl same-shard] evicted={evicted}, short_evicted={short_evicted}/20, long_evicted={long_evicted}/20",
                flush=True,
            )
            assert short_evicted >= 18 and long_evicted <= 4, (
                f"same-shard volatile-ttl failed ordering: short_evicted={short_evicted}/20, long_evicted={long_evicted}/20"
            )

    # Part B: Multi-group spread — short-TTL still strongly preferred over long-TTL, 100% persistent survive!
    with SolenStandalone(bin_path, cores=1, maxmemory="256kb", eviction="volatile-ttl", tag="vol-ttl-spread") as srv:
        with srv.client() as c:
            persist_keys = [f"vttl_p:{i}" for i in range(10)]
            short_keys = [f"vttl_short:{i}" for i in range(20)]
            long_keys = [f"vttl_long:{i}" for i in range(20)]

            for k in persist_keys:
                assert c.cmd("SET", k, val4k) == "OK"
            for k in short_keys:
                assert c.cmd("SET", k, val4k, "EX", "30") == "OK"
            for k in long_keys:
                assert c.cmd("SET", k, val4k, "EX", "3600") == "OK"
            assert c.cmd("DBSIZE") == 50

            # Flood 34 keys (~84 total vs ~62 capacity -> forces ~22 evictions).
            for i in range(34):
                r = c.cmd("SET", f"vttl_flood:{i}", val4k, "EX", "7200")
                assert r == "OK", f"vttl_flood:{i} failed: {r!r}"

            evicted = int(c.info_dict("stats")["evicted_keys"])
            assert evicted >= 18, f"expected >= 18 evictions, got {evicted}"

            # 100% persistent keys MUST survive!
            for k in persist_keys:
                assert c.cmd("GET", k) == val4k, f"persistent key {k} evicted under volatile-ttl!"

            short_evicted = sum(1 for k in short_keys if c.cmd("GET", k) is None)
            long_evicted = sum(1 for k in long_keys if c.cmd("GET", k) is None)
            print(
                f"    [vol-ttl multi-group] evicted={evicted}, short_evicted={short_evicted}/20, long_evicted={long_evicted}/20",
                flush=True,
            )
            assert short_evicted > long_evicted, (
                f"volatile-ttl failed to prioritize short TTL: short_evicted={short_evicted}, long_evicted={long_evicted}"
            )
            assert short_evicted >= 14, (
                f"expected majority of short-TTL keys evicted (>= 14/20), got {short_evicted}/20"
            )

    # Part C: 4C standalone volatile-ttl — deterministic even spread across all 12 groups (4 cores x 3 groups)!
    # With --maxmemory 1mb on 4C, each core gets 256 KiB (~62 x 4 KiB keys/core).
    gtags = find_tags_for_groups(12, prefix="vt4")
    with SolenStandalone(bin_path, cores=4, maxmemory="1mb", eviction="volatile-ttl", tag="vol-ttl-4c") as srv:
        with srv.client(timeout=12.0) as c:
            persist_4c = []
            short_4c = []
            long_4c = []
            for g in range(12):
                tag = gtags[g]
                for i in range(3):
                    k = f"{{{tag}}}:p:{i}"
                    assert c.cmd("SET", k, val4k) == "OK"
                    persist_4c.append(k)
                for i in range(6):
                    k = f"{{{tag}}}:s:{i}"
                    assert c.cmd("SET", k, val4k, "EX", "30") == "OK"
                    short_4c.append(k)
                for i in range(6):
                    k = f"{{{tag}}}:l:{i}"
                    assert c.cmd("SET", k, val4k, "EX", "3600") == "OK"
                    long_4c.append(k)
            assert c.cmd("DBSIZE") == 180
            assert int(c.info_dict("stats")["evicted_keys"]) == 0, "unexpected eviction during 4C seeding"

            # Flood 11 keys (EX 7200) per group (33 per core -> ~132 KiB/core) forcing ~16 evictions/core!
            for g in range(12):
                tag = gtags[g]
                for i in range(11):
                    r = c.cmd("SET", f"{{{tag}}}:f:{i}", val4k, "EX", "7200")
                    assert r == "OK", f"4C volatile-ttl flood g{g}:{i} failed: {r!r}"

            evicted_4c = int(c.info_dict("stats")["evicted_keys"])
            assert evicted_4c >= 50, f"4C volatile-ttl expected >= 50 evictions, got {evicted_4c}"

            # 100% persistent keys MUST survive untouched across all 4 cores!
            for k in persist_4c:
                assert c.cmd("GET", k) == val4k, f"4C volatile-ttl evicted persistent key {k}!"

            short_ev_4c = sum(1 for k in short_4c if c.cmd("GET", k) is None)
            long_ev_4c = sum(1 for k in long_4c if c.cmd("GET", k) is None)
            print(
                f"    [vol-ttl 4C standalone] evicted={evicted_4c}, "
                f"short_evicted={short_ev_4c}/{len(short_4c)}, long_evicted={long_ev_4c}/{len(long_4c)}",
                flush=True,
            )
            assert short_ev_4c > long_ev_4c, (
                f"4C volatile-ttl failed ordering: short_evicted={short_ev_4c}, long_evicted={long_ev_4c}"
            )
            assert short_ev_4c >= 52 and long_ev_4c <= 16, (
                f"4C volatile-ttl did not strongly prioritize short TTL: "
                f"short_evicted={short_ev_4c}/{len(short_4c)}, long_evicted={long_ev_4c}/{len(long_4c)}"
            )

    # Part D: 3-pod RF=3 cluster volatile-ttl ordering (short-TTL evicted before long-TTL, 100% persistent preserved!)
    gtags_cl = find_tags_for_groups(12, prefix="vtc")
    with SolenCluster(
        bin_path,
        nodes=3,
        cores=1,
        groups=12,
        rf=3,
        maxmemory="512kb",
        eviction="volatile-ttl",
        proxy_redirects=True,
        tag="vol-ttl-rf3",
    ) as cl:
        persist_cl = []
        short_cl = []
        long_cl = []
        with RespClient("127.0.0.1", cl.client_ports[0], timeout=12.0) as c:
            # 12 groups x (2 persist + 3 short EX 30 + 3 long EX 3600) = 96 keys (~400 KiB < 512 KiB).
            for g in range(12):
                tag = gtags_cl[g]
                for i in range(2):
                    k = f"{{{tag}}}:p:{i}"
                    assert c.cmd("SET", k, val4k) == "OK"
                    persist_cl.append(k)
                for i in range(3):
                    k = f"{{{tag}}}:s:{i}"
                    assert c.cmd("SET", k, val4k, "EX", "30") == "OK"
                    short_cl.append(k)
                for i in range(3):
                    k = f"{{{tag}}}:l:{i}"
                    assert c.cmd("SET", k, val4k, "EX", "3600") == "OK"
                    long_cl.append(k)

            time.sleep(0.3)
            for nid in range(3):
                with RespClient("127.0.0.1", cl.client_ports[nid]) as cp:
                    assert cp.cmd("DBSIZE") == 96, f"cluster vol-ttl pod {nid} seed DBSIZE != 96"
                    assert int(cp.info_dict("stats")["evicted_keys"]) == 0, (
                        f"cluster vol-ttl pod {nid} evicted unexpectedly during seeding"
                    )

            # Flood 5 keys (EX 7200) per group = 60 keys (~250 KiB) -> forces ~36-42 replicated evictions!
            for i in range(5):
                for g in range(12):
                    tag = gtags_cl[g]
                    r = c.cmd("SET", f"{{{tag}}}:f:{i}", val4k, "EX", "7200")
                    assert r == "OK", f"cluster volatile-ttl flood g{g}:{i} failed: {r!r}"

            time.sleep(1.0)
            pod_dbs = []
            pod_evs = []
            for nid in range(3):
                with RespClient("127.0.0.1", cl.client_ports[nid]) as cp:
                    pod_dbs.append(cp.cmd("DBSIZE"))
                    pod_evs.append(int(cp.info_dict("stats")["evicted_keys"]))
            assert pod_dbs[0] == pod_dbs[1] == pod_dbs[2], f"cluster vol-ttl DBSIZE diverged: {pod_dbs}"
            assert pod_evs[0] == pod_evs[1] == pod_evs[2] and pod_evs[0] >= 25, (
                f"cluster vol-ttl evicted_keys mismatch/too low: {pod_evs}"
            )

            # 100% persistent keys MUST survive untouched!
            for k in persist_cl:
                assert c.cmd("GET", k) == val4k, f"cluster volatile-ttl evicted persistent key {k}!"

            short_ev_cl = sum(1 for k in short_cl if c.cmd("GET", k) is None)
            long_ev_cl = sum(1 for k in long_cl if c.cmd("GET", k) is None)
            print(
                f"    [vol-ttl 3-pod RF=3] evicted={pod_evs[0]}, DBSIZE={pod_dbs[0]}, "
                f"short_evicted={short_ev_cl}/{len(short_cl)}, long_evicted={long_ev_cl}/{len(long_cl)}",
                flush=True,
            )
            assert short_ev_cl > long_ev_cl, (
                f"3-pod RF=3 volatile-ttl failed ordering: short_evicted={short_ev_cl}, long_evicted={long_ev_cl}"
            )
            assert short_ev_cl >= 28 and long_ev_cl <= 12, (
                f"3-pod RF=3 volatile-ttl did not prioritize short TTL: "
                f"short_evicted={short_ev_cl}/{len(short_cl)}, long_evicted={long_ev_cl}/{len(long_cl)}"
            )
    print(
        "    [ok] volatile-ttl evicted short-TTL keys first and preserved 100% persistent keys (1C, 4C & 3-pod RF=3)",
        flush=True,
    )


# ---------------------------------------------------------------------------
# Scenario 2: Pre-Admission OOM Bomb Rejection (--maxmemory 2mb --eviction noeviction)
# ---------------------------------------------------------------------------

def test_2_preadmission_oom_bombs(bin_path: str):
    print("==> [Scenario 2] Pre-Admission OOM Bomb Rejection (1-Pod 2mb noeviction)...", flush=True)
    # Build real oversized RDB DUMP payloads using a short-lived unlimited helper instance.
    with SolenStandalone(bin_path, cores=1, maxmemory="0", eviction="noeviction", tag="dump-helper") as helper:
        with helper.client() as hc:
            assert hc.cmd("SET", "src_650k", b"R" * (650 * 1024)) == "OK"
            dump_650k = hc.cmd("DUMP", "src_650k")
            assert isinstance(dump_650k, bytes) and len(dump_650k) > 100_000
            assert hc.cmd("SET", "src_2500k", b"Q" * (2500 * 1024)) == "OK"
            dump_2500k = hc.cmd("DUMP", "src_2500k")
            assert isinstance(dump_2500k, bytes) and len(dump_2500k) > 2_000_000

    with SolenStandalone(bin_path, cores=1, maxmemory="2mb", eviction="noeviction", tag="oom-bombs") as srv:
        with srv.client(timeout=10.0) as c:
            assert c.cmd("SET", "canary", "alive") == "OK"

            def check_rss_bounded(label: str, before_kb: int, after_kb: int, max_delta_kb: int = 16 * 1024):
                delta = after_kb - before_kb
                print(f"    [{label}] RSS {before_kb}KB -> {after_kb}KB (delta={delta:+d}KB)", flush=True)
                assert delta < max_delta_kb, (
                    f"{label}: RSS jumped by {delta}KB (>= {max_delta_kb}KB), indicating bomb was allocated!"
                )

            # 1. BF.RESERVE bomb 0.0001 5000000 (~12.8 MiB: > 2 MiB maxmemory, < 64 MiB cap -> MUST fail with -OOM!)
            rss0 = srv.rss_kb()
            r_bf = c.cmd("BF.RESERVE", "bomb", "0.0001", "5000000")
            rss1 = srv.rss_kb()
            assert is_oom(r_bf), f"BF.RESERVE bomb did NOT fail with strict -OOM: {r_bf!r}"
            assert c.cmd("EXISTS", "bomb") == 0, "BF.RESERVE bomb created key despite rejection"
            check_rss_bounded("BF.RESERVE 5M (~12.8MB)", rss0, rss1)

            # 2. CF.RESERVE bomb 4000000 (~16 MiB: > 2 MiB maxmemory, < 64 MiB cap -> MUST fail with -OOM!)
            rss0 = srv.rss_kb()
            r_cf = c.cmd("CF.RESERVE", "bomb", "4000000")
            rss1 = srv.rss_kb()
            assert is_oom(r_cf), f"CF.RESERVE bomb did NOT fail with strict -OOM: {r_cf!r}"
            assert c.cmd("EXISTS", "bomb") == 0, "CF.RESERVE bomb created key despite rejection"
            check_rss_bounded("CF.RESERVE 4M (~16MB)", rss0, rss1)

            # 3. JSON.SET wildcard bomb ($.*) on 2,000-key JSON object (~8 MiB post-expansion -> MUST fail with -OOM!)
            doc = {f"k{i}": i for i in range(2000)}
            doc_str = json.dumps(doc, separators=(",", ":"))
            assert c.cmd("JSON.SET", "jbomb", "$", doc_str) == "OK"
            assert c.cmd("JSON.GET", "jbomb", "$.k0") == b"[0]"
            assert c.cmd("JSON.GET", "jbomb", "$.k1999") == b"[1999]"

            big_json_str = '"' + ("A" * 4096) + '"'
            rss0 = srv.rss_kb()
            r_json = c.cmd("JSON.SET", "jbomb", "$.*", big_json_str)
            rss1 = srv.rss_kb()
            assert is_oom(r_json), f"JSON.SET $.* bomb did NOT fail with strict -OOM: {r_json!r}"
            check_rss_bounded("JSON.SET $.* 2000x4KB", rss0, rss1)
            # Verify jbomb is completely uncorrupted!
            assert c.cmd("JSON.GET", "jbomb", "$.k0") == b"[0]", "jbomb.k0 corrupted after rejected bomb!"
            assert c.cmd("JSON.GET", "jbomb", "$.k1999") == b"[1999]", "jbomb.k1999 corrupted after rejected bomb!"
            objlen = c.cmd("JSON.OBJLEN", "jbomb", "$")
            assert objlen == [2000], f"jbomb OBJLEN altered after rejected bomb: {objlen!r}"

            # 4. RESTORE oversized payload bomb (both 650KB triggering 4x guard and 2.5MB raw > 2MB -> MUST fail with -OOM!)
            rss0 = srv.rss_kb()
            r_rest1 = c.cmd("RESTORE", "rbomb1", "0", dump_650k)
            rss1 = srv.rss_kb()
            assert is_oom(r_rest1), f"RESTORE 650KB bomb did NOT fail with strict -OOM: {r_rest1!r}"
            assert c.cmd("EXISTS", "rbomb1") == 0
            check_rss_bounded("RESTORE 650KB (4x guard)", rss0, rss1)

            rss0 = srv.rss_kb()
            r_rest2 = c.cmd("RESTORE", "rbomb2", "0", dump_2500k)
            rss1 = srv.rss_kb()
            assert is_oom(r_rest2), f"RESTORE 2.5MB bomb did NOT fail with strict -OOM: {r_rest2!r}"
            assert c.cmd("EXISTS", "rbomb2") == 0
            check_rss_bounded("RESTORE 2.5MB", rss0, rss1)

            # 5. MSETEX exceeding --maxmemory (300 x 10 KiB = 3 MiB > 2 MiB -> MUST fail with -OOM!)
            msetex_args = ["MSETEX", "300"]
            v10k = b"M" * 10240
            for i in range(300):
                msetex_args.extend([f"mbomb:{i}", v10k])
            msetex_args.extend(["EX", "60"])
            rss0 = srv.rss_kb()
            r_ms = c.cmd(*msetex_args)
            rss1 = srv.rss_kb()
            assert is_oom(r_ms), f"MSETEX 3MB bomb did NOT fail with strict -OOM: {r_ms!r}"
            used_after_ms = int(c.info_dict("memory")["used_memory"])
            assert used_after_ms <= 2 * 1024 * 1024, (
                f"used_memory exceeded 2MB after rejected MSETEX: {used_after_ms}"
            )
            assert c.cmd("EXISTS", "mbomb:0") == 0, "MSETEX bomb partially leaked keys!"
            check_rss_bounded("MSETEX 300x10KB", rss0, rss1)

            # 6. Verify GET / PING still respond in <5ms after all bombs!
            latencies_ms = []
            for _ in range(10):
                t0 = time.perf_counter()
                assert c.cmd("PING") == "PONG"
                assert c.cmd("GET", "canary") == b"alive"
                latencies_ms.append((time.perf_counter() - t0) * 1000.0 / 2.0)
            median_ms = sorted(latencies_ms)[len(latencies_ms) // 2]
            max_ms = max(latencies_ms)
            print(f"    [health] post-bomb PING/GET median={median_ms:.3f}ms, max={max_ms:.3f}ms", flush=True)
            assert median_ms < 5.0, f"Post-bomb PING/GET latency too high: median={median_ms:.3f}ms"
            assert max_ms < 15.0, f"Post-bomb PING/GET max latency spike: {max_ms:.3f}ms"
    print("  [ok] Scenario 2 PASSED!", flush=True)


# ---------------------------------------------------------------------------
# Scenario 3: Multi-Pair CONFIG SET on 4C + WATCH Leak + Repeated RDBLOAD
# ---------------------------------------------------------------------------

def test_3a_multipair_config_set_4c(bin_path: str):
    print("  [3a] Multi-pair CONFIG SET on 4C (maxmemory as 2nd pair w/ 1mb, plus 4gb)...", flush=True)
    with SolenStandalone(bin_path, cores=4, maxmemory="8mb", eviction="noeviction", tag="cfgset-4c") as srv:
        with srv.client() as c:
            # 1. Multi-pair CONFIG SET with maxmemory as the SECOND pair and human suffix `1mb`!
            r1 = c.cmd("CONFIG", "SET", "maxmemory-policy", "volatile-lru", "maxmemory", "1mb")
            assert r1 == "OK", f"Multi-pair CONFIG SET failed: {r1!r}"

            pol = c.cmd("CONFIG", "GET", "maxmemory-policy")
            assert pol == [b"maxmemory-policy", b"volatile-lru"], f"unexpected policy: {pol!r}"

            info_mem = c.info_dict("memory")
            info_maxmem = int(info_mem["maxmemory"])
            cfg_mm = c.cmd("CONFIG", "GET", "maxmemory")
            assert isinstance(cfg_mm, list) and len(cfg_mm) == 2 and cfg_mm[0] == b"maxmemory", (
                f"unexpected CONFIG GET maxmemory shape: {cfg_mm!r}"
            )
            cfg_mm_val = int(cfg_mm[1])
            print(
                f"    [4C 1mb] INFO maxmemory={info_maxmem}, CONFIG GET maxmemory={cfg_mm_val} (expected total=1048576)",
                flush=True,
            )
            # INFO memory sums across all 4 cores -> MUST equal 1 MiB (NOT 4 MiB = 4x total!).
            assert info_maxmem == 1048576, (
                f"INFO maxmemory on 4C after `CONFIG SET ... maxmemory 1mb` = {info_maxmem} (expected 1048576, NOT 4x!)"
            )

            # Writing >1 MiB of persistent keys under volatile-lru MUST trigger -OOM (proving 1 MiB total, NOT 4 MiB)!
            val4k = b"X" * 4096
            saw_oom = False
            accepted = 0
            for i in range(450):  # 450 x 4 KiB = 1.8 MiB (> 1 MiB, < 4 MiB!)
                r = c.cmd("SET", f"p4c:{i}", val4k)
                if is_oom(r):
                    saw_oom = True
                    break
                assert r == "OK", f"unexpected SET reply on 4C: {r!r}"
                accepted += 1
            used_at_oom = int(c.info_dict("memory")["used_memory"])
            print(f"    [4C 1mb enforcement] hit -OOM after {accepted} x 4KB keys, used_memory={used_at_oom}B", flush=True)
            assert saw_oom, (
                f"Writing 1.8 MiB on 4C with maxmemory=1mb did NOT hit -OOM! (accepted={accepted}, used={used_at_oom})"
            )
            assert used_at_oom <= 1048576 + 65536, f"used_memory at OOM {used_at_oom} far exceeded 1 MiB"

            # Also verify volatile keys trigger eviction under 1mb!
            assert c.cmd("FLUSHALL") == "OK"
            for i in range(450):
                r = c.cmd("SET", f"v4c:{i}", val4k, "EX", "3600")
                assert r == "OK", f"volatile SET v4c:{i} failed: {r!r}"
            ev = int(c.info_dict("stats")["evicted_keys"])
            used_v = int(c.info_dict("memory")["used_memory"])
            print(f"    [4C 1mb volatile] evicted={ev}, used_memory={used_v}B", flush=True)
            assert ev > 0, f"expected eviction > 0 after 1.8 MiB volatile flood under 1mb, got {ev}"
            assert used_v <= int(1048576 * 1.15), f"used_memory {used_v} exceeded 1 MiB on 4C volatile flood"

            # 2. CONFIG SET maxmemory 4gb -> OK, reflects 4 GiB (4294967296), NOT 16 GiB!
            r2 = c.cmd("CONFIG", "SET", "maxmemory", "4gb")
            assert r2 == "OK", f"CONFIG SET maxmemory 4gb failed: {r2!r}"
            info_4g = int(c.info_dict("memory")["maxmemory"])
            cfg_4g = int(c.cmd("CONFIG", "GET", "maxmemory")[1])
            print(
                f"    [4C 4gb] INFO maxmemory={info_4g}, CONFIG GET maxmemory={cfg_4g} (expected 4294967296)",
                flush=True,
            )
            assert info_4g == 4294967296, f"INFO maxmemory after 4gb = {info_4g}, expected 4294967296"

            # Honest assertion: CONFIG GET maxmemory MUST return total (NOT per-core 1/4)!
            assert cfg_mm_val == 1048576, (
                f"SERVER BUG: CONFIG GET maxmemory on 4C after `CONFIG SET ... maxmemory 1mb` returned {cfg_mm_val} "
                f"(per-core 1/4 slice!) instead of total 1048576 (INFO maxmemory={info_maxmem})"
            )
            assert cfg_4g == 4294967296, (
                f"SERVER BUG: CONFIG GET maxmemory on 4C after `CONFIG SET maxmemory 4gb` returned {cfg_4g} "
                f"(per-core 1/4 slice!) instead of total 4294967296 (INFO maxmemory={info_4g})"
            )
    print("    [ok] Multi-pair CONFIG SET on 4C verified", flush=True)


def test_3b_watch_key_versions_leak(bin_path: str):
    print("  [3b] WATCH key_versions leak regression (3 x 30,000 unrelated keys + DEL waves while watching 1 key)...", flush=True)
    with SolenStandalone(bin_path, cores=1, maxmemory="0", eviction="noeviction", tag="watch-leak") as srv:
        with srv.client(timeout=20.0) as ca, srv.client(timeout=20.0) as cb:
            assert cb.cmd("SET", "watch:target", "init") == "OK"
            assert ca.cmd("WATCH", "watch:target") == "OK"

            val20 = "v" * 20
            num_keys = 30000
            batch = 250

            rss_before = srv.rss_kb()
            # Wave 1: Client B writes 30,000 unique unrelated keys (~20B values) in pipelined batches.
            for start in range(0, num_keys, batch):
                cmds = [("SET", f"u1:{i}", val20) for i in range(start, start + batch)]
                reps = cb.pipeline(cmds)
                for r in reps:
                    assert r == "OK", f"wave-1 unrelated SET failed: {r!r}"
            rss_wave1 = srv.rss_kb()
            wave1_delta_kb = rss_wave1 - rss_before

            # Delete all 30,000 Wave-1 keys in batches while Client A is STILL watching watch:target!
            for start in range(0, num_keys, batch):
                del_keys = [f"u1:{i}" for i in range(start, start + batch)]
                deleted = cb.cmd("DEL", *del_keys)
                assert deleted == len(del_keys), f"wave-1 DEL returned {deleted}, expected {len(del_keys)}"
            assert cb.cmd("DBSIZE") == 1, f"expected DBSIZE == 1 after deleting 30k keys, got {cb.cmd('DBSIZE')}"
            rss_after_del1 = srv.rss_kb()

            # Wave 2: Write another 30,000 brand-new unique unrelated keys (~20B values)!
            for start in range(0, num_keys, batch):
                cmds = [("SET", f"u2:{i}", val20) for i in range(start, start + batch)]
                reps = cb.pipeline(cmds)
                for r in reps:
                    assert r == "OK", f"wave-2 unrelated SET failed: {r!r}"
            rss_wave2 = srv.rss_kb()
            wave2_delta_kb = rss_wave2 - rss_wave1

            # Delete all 30,000 Wave-2 keys and write Wave 3 (30,000 more brand-new unique keys = 90,000 distinct keys total)!
            for start in range(0, num_keys, batch):
                del_keys = [f"u2:{i}" for i in range(start, start + batch)]
                deleted = cb.cmd("DEL", *del_keys)
                assert deleted == len(del_keys), f"wave-2 DEL returned {deleted}, expected {len(del_keys)}"
            assert cb.cmd("DBSIZE") == 1, f"expected DBSIZE == 1 after deleting wave-2 keys, got {cb.cmd('DBSIZE')}"
            for start in range(0, num_keys, batch):
                cmds = [("SET", f"u3:{i}", val20) for i in range(start, start + batch)]
                reps = cb.pipeline(cmds)
                for r in reps:
                    assert r == "OK", f"wave-3 unrelated SET failed: {r!r}"
            rss_wave3 = srv.rss_kb()
            wave3_delta_kb = rss_wave3 - rss_wave1

            print(
                f"    [watch] 3x30k keys: RSS {rss_before}KB -> w1={rss_wave1}KB ({wave1_delta_kb:+d}KB) "
                f"-> del1={rss_after_del1}KB -> w2={rss_wave2}KB (w2-w1={wave2_delta_kb:+d}KB) "
                f"-> w3={rss_wave3}KB (w3-w1={wave3_delta_kb:+d}KB)",
                flush=True,
            )
            # (a) Wave-1 live 30k-key working set RSS stays bounded (<= 28 MiB across 12 DashTables).
            assert wave1_delta_kb <= 28 * 1024, (
                f"RSS spiked by {wave1_delta_kb}KB (> 28 MiB) during WATCH + 30k live unrelated writes"
            )
            # (b) Wave-2 & Wave-3 RSS deltas over Wave-1 stay flat (<= 2 MiB across 60k additional unique keys / 90k total) —
            # strictly catches any unbounded key_versions map leak while watching an unrelated key!
            assert wave2_delta_kb <= 2 * 1024, (
                f"2nd-wave RSS delta grew by {wave2_delta_kb}KB (> 2 MiB) — indicates unbounded key_versions leak!"
            )
            assert wave3_delta_kb <= 2 * 1024, (
                f"3rd-wave RSS delta grew by {wave3_delta_kb}KB (> 2 MiB) — indicates unbounded key_versions leak!"
            )

            # Client A's MULTI/EXEC MUST STILL SUCCEED (not falsely aborted!).
            assert ca.cmd("MULTI") == "OK"
            assert ca.cmd("SET", "watch:target", "from_a") == "QUEUED"
            ex1 = ca.cmd("EXEC")
            assert ex1 == ["OK"], f"WATCH MULTI/EXEC was falsely aborted or failed: {ex1!r}"
            assert cb.cmd("GET", "watch:target") == b"from_a"

            # Now mutate watch:target -> Client A's MULTI/EXEC MUST abort (None)!
            assert ca.cmd("WATCH", "watch:target") == "OK"
            assert cb.cmd("SET", "watch:target", "mutated_by_b") == "OK"
            assert ca.cmd("MULTI") == "OK"
            assert ca.cmd("SET", "watch:target", "stale_a") == "QUEUED"
            ex2 = ca.cmd("EXEC")
            assert ex2 is None, f"WATCH MULTI/EXEC did NOT abort after mutating watched key: {ex2!r}"
            assert cb.cmd("GET", "watch:target") == b"mutated_by_b"
    print("    [ok] WATCH bounded across 3x30k (90k unique) unrelated key waves (w2-w1 & w3-w1 <=2MB), succeeds clean, aborts on mutation", flush=True)


def test_3c_repeated_rdbload_accounting(bin_path: str):
    print("  [3c] Repeated RDBLOAD memory accounting (5x reload over exact same 200 keys)...", flush=True)
    with SolenStandalone(bin_path, cores=1, maxmemory="0", eviction="noeviction", tag="rdbload-mem") as srv:
        rdb_path = os.path.join(srv.work, "test200.rdb")
        with srv.client(timeout=10.0) as c:
            val2k = b"D" * 2048
            cmds = [("SET", f"rdbk:{i}", val2k) for i in range(200)]
            assert all(r == "OK" for r in c.pipeline(cmds))
            assert c.cmd("DBSIZE") == 200
            bs = c.cmd("BGSAVE", "RDB", rdb_path)
            assert bs == "Background RDB saving completed", f"BGSAVE RDB failed: {bs!r}"
            assert os.path.exists(rdb_path) and os.path.getsize(rdb_path) > 1000

            assert c.cmd("FLUSHALL") == "OK"
            assert c.cmd("DBSIZE") == 0

            mem_readings = []
            for run_idx in range(1, 6):
                loaded = c.cmd("RDBLOAD", rdb_path)
                assert loaded == 200, f"RDBLOAD #{run_idx} returned {loaded!r}, expected 200"
                assert c.cmd("DBSIZE") == 200, f"DBSIZE after RDBLOAD #{run_idx} != 200"
                used = int(c.info_dict("memory")["used_memory"])
                mem_readings.append(used)

            print(f"    [rdbload] used_memory across 5 reloads: {mem_readings}", flush=True)
            mem1 = mem_readings[0]
            mem5 = mem_readings[-1]
            assert mem1 > 300_000, f"suspiciously low mem1={mem1} for 200x2KB keys"
            lo = int(mem1 * 0.85)
            hi = int(mem1 * 1.15)
            assert lo <= mem5 <= hi, (
                f"RDBLOAD memory accounting drifted! load #1={mem1}, load #5={mem5} (outside ±15%: [{lo}, {hi}])"
            )
            assert c.cmd("GET", "rdbk:0") == val2k
            assert c.cmd("GET", "rdbk:199") == val2k
    print("    [ok] Repeated RDBLOAD memory accounting stays flat within ±15%", flush=True)


# ---------------------------------------------------------------------------
# Scenario 4: 3-Pod RF=3 Cluster Memory Exhaustion + Replicated Eviction + Failover
# ---------------------------------------------------------------------------

def _verify_cluster_convergence_and_failover(cl: SolenCluster, all_written: dict, maxmem_bytes: int, label: str, kill_node_id: int = 0):
    # Wait for VSR commit convergence across all 3 pods.
    time.sleep(1.5)

    # Verify all 3 pods stayed alive (0 crashes / 0 OOM kills).
    assert cl.alive_nodes() == [0, 1, 2], f"{label}: Not all 3 pods alive: {cl.alive_nodes()}"

    pod_dbsizes = []
    pod_mems = []
    pod_evicts = []
    pod_kvs = []

    for nid in range(3):
        with RespClient("127.0.0.1", cl.client_ports[nid], timeout=10.0) as cp:
            db = None
            dl_db = time.monotonic() + 5.0
            while True:
                db = cp.cmd("DBSIZE")
                if isinstance(db, tuple) and len(db) == 2 and db[0] == "ERR" and "TRYAGAIN" in str(db[1]) and time.monotonic() < dl_db:
                    time.sleep(0.05)
                    continue
                break
            info_m = cp.info_dict("memory")
            info_s = cp.info_dict("stats")
            um = int(info_m["used_memory"])
            ev = int(info_s["evicted_keys"])
            rdb_file = os.path.join(cl.work, f"{label}_pod{nid}_converged.rdb")
            bs = cp.cmd("BGSAVE", "RDB", rdb_file)
            assert bs == "Background RDB saving completed", f"{label}: pod {nid} BGSAVE RDB failed: {bs!r}"
            kv = parse_rdb_string_kv(rdb_file)
            pod_dbsizes.append(db)
            pod_mems.append(um)
            pod_evicts.append(ev)
            pod_kvs.append(kv)
            print(
                f"    [{label} pod {nid}] DBSIZE={db}, used_memory={um}/{maxmem_bytes}B, "
                f"evicted_keys={ev}, rdb_keys={len(kv)}",
                flush=True,
            )

    # Bounded memory & evictions on ALL 3 pods.
    for nid in range(3):
        assert pod_mems[nid] <= int(maxmem_bytes * 1.25), (
            f"{label}: pod {nid} used_memory={pod_mems[nid]} exceeded bound ({int(maxmem_bytes * 1.25)}B)"
        )
        assert pod_evicts[nid] > 0, f"{label}: pod {nid} evicted_keys == 0!"

    # Exact convergence across ALL 3 pods (zero primary/backup divergence!).
    assert pod_dbsizes[0] == pod_dbsizes[1] == pod_dbsizes[2], (
        f"{label}: DBSIZE divergence across pods: {pod_dbsizes}"
    )
    key_sets = [set(kv.keys()) for kv in pod_kvs]
    assert key_sets[0] == key_sets[1] == key_sets[2], (
        f"{label}: Key-set divergence across pods! sizes={[len(s) for s in key_sets]}, "
        f"p0^p1={len(key_sets[0] ^ key_sets[1])}, p0^p2={len(key_sets[0] ^ key_sets[2])}"
    )
    assert len(key_sets[0]) == pod_dbsizes[0], (
        f"{label}: RDB key count {len(key_sets[0])} != DBSIZE {pod_dbsizes[0]}"
    )
    assert pod_mems[0] == pod_mems[1] == pod_mems[2], (
        f"{label}: used_memory divergence across pods: {pod_mems}"
    )
    assert pod_evicts[0] == pod_evicts[1] == pod_evicts[2], (
        f"{label}: evicted_keys divergence across pods: {pod_evicts}"
    )

    live_keys = key_sets[0]
    evicted_keys = set(all_written.keys()) - live_keys
    print(
        f"    [{label} converged] ALL 3 pods identical! live={len(live_keys)}, evicted={len(evicted_keys)}",
        flush=True,
    )
    assert len(live_keys) > 0, f"{label}: Expected live keys remaining"
    assert len(evicted_keys) > 500, f"{label}: Expected >500 evicted keys, got {len(evicted_keys)}"

    # SIGKILL one primary pod -> wait for failover -> 0 resurrected evicted keys!
    print(f"    [{label}] SIGKILL pod {kill_node_id} -> waiting for failover & verifying 0 resurrected keys...", flush=True)
    cl.kill_node(kill_node_id)
    surviving_ids = [nid for nid in range(3) if nid != kill_node_id]
    surviving_ports = [cl.client_ports[nid] for nid in surviving_ids]

    probe_keys = list(live_keys)[:24]
    t0 = time.monotonic()
    while time.monotonic() - t0 < 15.0:
        ok = True
        for pk in probe_keys:
            try:
                r = exec_cluster_cmd(surviving_ports, "GET", pk, retries=2, timeout=1.5)
                if is_err(r):
                    ok = False
                    break
            except Exception:
                ok = False
                break
        if ok:
            break
        time.sleep(0.2)
    else:
        raise RuntimeError(f"{label}: Cluster did not finish failover within 15s after SIGKILL pod {kill_node_id}")

    # Verify 0 previously evicted keys are resurrected!
    resurrected = []
    evicted_list = sorted(evicted_keys)
    with RespClient("127.0.0.1", surviving_ports[0], timeout=12.0) as cs:
        for start in range(0, len(evicted_list), 100):
            chunk = evicted_list[start : start + 100]
            reps = cs.pipeline([("GET", k) for k in chunk])
            for k, r in zip(chunk, reps):
                if is_err(r):
                    r = exec_cluster_cmd(surviving_ports, "GET", k)
                if r is not None:
                    resurrected.append(k)
    assert not resurrected, (
        f"{label}: RESURRECTION BUG! {len(resurrected)} evicted keys resurrected after failover: {resurrected[:10]!r}"
    )

    # Verify 100% of live keys stay readable with exact values!
    missing_live = []
    corrupted_live = []
    live_list = sorted(live_keys)
    with RespClient("127.0.0.1", surviving_ports[0], timeout=12.0) as cs:
        for start in range(0, len(live_list), 100):
            chunk = live_list[start : start + 100]
            reps = cs.pipeline([("GET", k) for k in chunk])
            for k, r in zip(chunk, reps):
                if is_err(r):
                    r = exec_cluster_cmd(surviving_ports, "GET", k)
                if r is None:
                    missing_live.append(k)
                elif r != all_written[k]:
                    corrupted_live.append(k)
    assert not missing_live, f"{label}: {len(missing_live)} live keys lost after failover: {missing_live[:10]!r}"
    assert not corrupted_live, f"{label}: {len(corrupted_live)} live keys corrupted after failover: {corrupted_live[:10]!r}"

    for nid in surviving_ids:
        db = exec_cluster_cmd([cl.client_ports[nid]], "DBSIZE")
        assert db == len(live_keys), f"{label}: surviving pod {nid} DBSIZE={db} != expected {len(live_keys)}"

    print(
        f"    [ok] {label} failover clean: 0/{len(evicted_list)} evicted resurrected, "
        f"{len(live_list)}/{len(live_list)} live keys 100% readable!",
        flush=True,
    )


def test_4a_cluster_uniform_flood_eviction_and_failover(bin_path: str):
    print("==> [Scenario 4a] 3-Pod RF=3 Uniform Multi-Shard 6 MiB Flood + Convergence + Failover...", flush=True)
    maxmem_bytes = 1024 * 1024  # 1 MiB per pod
    val4k = b"K" * 4096
    warm4k = b"W" * 4096

    with SolenCluster(
        bin_path,
        nodes=3,
        cores=2,
        groups=12,
        rf=3,
        maxmemory="1mb",
        eviction="allkeys-lru",
        proxy_redirects=True,
        tag="evict-uni-rf3",
    ) as cl:
        all_written = {}
        with RespClient("127.0.0.1", cl.client_ports[0], timeout=12.0) as c:
            uni_warm = [f"warm:{i}" for i in range(12)]
            for k in uni_warm:
                r = c.cmd("SET", k, warm4k)
                assert r == "OK", f"uniform warm SET {k} failed: {r!r}"
                all_written[k.encode()] = warm4k

            # 6 MiB uniform multi-shard flood = 1,536 x 4 KiB keys across all 12 groups (6x per-pod maxmemory!).
            batch = 16
            for start in range(0, 1536, batch):
                cmds = []
                for i in range(start, min(start + batch, 1536)):
                    k = f"uni:cold:{i}"
                    cmds.append(("SET", k, val4k))
                    all_written[k.encode()] = val4k
                for wk in uni_warm:
                    cmds.append(("GET", wk))
                reps = c.pipeline(cmds)
                for r in reps[: min(batch, 1536 - start)]:
                    assert r == "OK", f"uniform flood SET failed: {r!r}"

        _verify_cluster_convergence_and_failover(cl, all_written, maxmem_bytes, label="uniform-6mb", kill_node_id=0)
    print("  [ok] Scenario 4a PASSED!", flush=True)


def test_4b_cluster_skewed_hashtag_flood_and_failover(bin_path: str):
    print("==> [Scenario 4b] 3-Pod RF=3 Skewed {hot} + Mixed-Shard 6 MiB Flood + Convergence + Failover...", flush=True)
    maxmem_bytes = 1024 * 1024  # 1 MiB per pod
    val4k = b"S" * 4096
    warm4k = b"W" * 4096

    with SolenCluster(
        bin_path,
        nodes=3,
        cores=2,
        groups=12,
        rf=3,
        maxmemory="1mb",
        eviction="allkeys-lru",
        proxy_redirects=True,
        tag="evict-skew-rf3",
    ) as cl:
        all_written = {}
        with RespClient("127.0.0.1", cl.client_ports[0], timeout=12.0) as c:
            # Phase 1: 3 MiB skewed single-hash-tag {hot} flood (fills {hot}'s primary AND backup replicas!)
            skew_warm = [f"{{hot}}:warm:{i}" for i in range(6)]
            for k in skew_warm:
                r = c.cmd("SET", k, warm4k)
                assert r == "OK", f"skew warm SET {k} failed: {r!r}"
                all_written[k.encode()] = warm4k

            batch = 16
            for start in range(0, 768, batch):
                cmds = []
                for i in range(start, min(start + batch, 768)):
                    k = f"{{hot}}:cold:{i}"
                    cmds.append(("SET", k, val4k))
                    all_written[k.encode()] = val4k
                for wk in skew_warm:
                    cmds.append(("GET", wk))
                reps = c.pipeline(cmds)
                for r in reps[: min(batch, 768 - start)]:
                    assert r == "OK", f"skew flood SET failed: {r!r}"

            # Follow with steady non-pipelined writes so {hot} settles at steady-state core maxmemory.
            for i in range(150):
                k = f"{{hot}}:steady:{i}"
                r = c.cmd("SET", k, val4k)
                assert r == "OK", f"skew steady SET {k} failed: {r!r}"
                all_written[k.encode()] = val4k

            time.sleep(0.5)
            for nid in range(3):
                with RespClient("127.0.0.1", cl.client_ports[nid]) as cp:
                    im = cp.info_dict("memory")
                    ist = cp.info_dict("stats")
                    print(
                        f"    [post-skew pod {nid}] DBSIZE={cp.cmd('DBSIZE')}, used_mem={im['used_memory']}, evicted={ist['evicted_keys']}",
                        flush=True,
                    )

            # Phase 2: 3 MiB uniform writes to OTHER shards MUST NOT OOM-brick under allkeys-lru!
            uni_warm = [f"other:warm:{i}" for i in range(12)]
            for k in uni_warm:
                r = c.cmd("SET", k, warm4k)
                assert r == "OK", (
                    f"SERVER BUG (cross-shard backup OOM starvation): SET {k} on sibling shard failed after "
                    f"skewed {{hot}} flood under allkeys-lru: {r!r}"
                )
                all_written[k.encode()] = warm4k

            for start in range(0, 768, batch):
                cmds = []
                for i in range(start, min(start + batch, 768)):
                    k = f"other:cold:{i}"
                    cmds.append(("SET", k, val4k))
                    all_written[k.encode()] = val4k
                for wk in uni_warm:
                    cmds.append(("GET", wk))
                reps = c.pipeline(cmds)
                for r in reps[: min(batch, 768 - start)]:
                    assert r == "OK", f"mixed-shard flood SET failed: {r!r}"

        _verify_cluster_convergence_and_failover(cl, all_written, maxmem_bytes, label="skew-mixed-6mb", kill_node_id=0)
    print("  [ok] Scenario 4b PASSED!", flush=True)


def _find_primary_port_for_key(cl: SolenCluster, key: str) -> int:
    """Finds the current primary client port hosting `key` via CLUSTER SLOTS."""
    slot = redis_hash_slot(key)
    with RespClient("127.0.0.1", cl.client_ports[0], timeout=5.0) as c:
        raw = c.cmd("CLUSTER", "SLOTS")
    if isinstance(raw, list):
        for entry in raw:
            if isinstance(entry, list) and len(entry) >= 3:
                if int(entry[0]) <= slot <= int(entry[1]):
                    return int(entry[2][1])
    return cl.client_ports[0]


def _run_cluster_sustained_overwrites(bin_path: str, policy: str):
    maxmem_bytes = 512 * 1024  # 512 KiB
    target_fill_bytes = int(maxmem_bytes * 0.85)  # ~85% of 512 KiB
    num_threads = 4
    batch_size = 16
    batches_per_thread = 10  # 4 threads x 10 batches x 16 = 640 concurrent overlapping overwrites

    with SolenCluster(
        bin_path,
        nodes=3,
        cores=1,
        groups=12,
        rf=3,
        maxmemory="512kb",
        eviction=policy,
        proxy_redirects=True,
        tag=f"ow-{policy}",
    ) as cl:
        ovw_primary_port = _find_primary_port_for_key(cl, "{ovw}:k:000")
        ovw_keys = []
        seeded_keys = []
        expected_vals = {}
        with RespClient("127.0.0.1", ovw_primary_port, timeout=15.0) as c:
            # Seed 64 keys (~268 KiB, ~51% < 75% per-group soft ceiling) in `{ovw}` so all 4
            # concurrent writer threads hammer the SAME consensus group `{ovw}`, then fill sibling
            # groups up to ~85% of 512 KiB (~450 KiB total, leaving ~72 KiB headroom << 268 KiB gross).
            for i in range(64):
                k = f"{{ovw}}:k:{i:03d}"
                v = f"INIT{i:05d}|".encode().ljust(4096, b"I")
                r = c.cmd("SET", k, v)
                assert r == "OK", f"[{policy}] seed SET {k} failed: {r!r}"
                ovw_keys.append(k)
                seeded_keys.append(k)
                expected_vals[k] = v

            for i in range(80):
                k = f"owpad:{i:03d}"
                v = f"PAD{i:05d}|".encode().ljust(4096, b"P")
                r = c.cmd("SET", k, v)
                assert r == "OK", f"[{policy}] pad SET {k} failed: {r!r}"
                seeded_keys.append(k)
                expected_vals[k] = v
                if len(seeded_keys) >= 96 and len(seeded_keys) % num_threads == 0:
                    um = int(c.info_dict("memory")["used_memory"])
                    if um >= target_fill_bytes:
                        break

            time.sleep(0.4)
            init_mems = []
            for nid in range(3):
                with RespClient("127.0.0.1", cl.client_ports[nid]) as cp:
                    assert cp.cmd("DBSIZE") == len(seeded_keys), (
                        f"[{policy}] pod {nid} pre-overwrite DBSIZE mismatch"
                    )
                    assert int(cp.info_dict("stats")["evicted_keys"]) == 0, (
                        f"[{policy}] pod {nid} evicted unexpectedly while filling to 85%"
                    )
                    init_mems.append(int(cp.info_dict("memory")["used_memory"]))
            assert init_mems[0] >= target_fill_bytes and init_mems[0] < maxmem_bytes, (
                f"[{policy}] seed fill {init_mems[0]}B not in [85%, 100%) of {maxmem_bytes}B"
            )

        # Launch 4 concurrent overlapping writer threads against the SAME group `{ovw}`:
        # each thread pipelines batches of 16 same-size (4 KiB) overwrites synchronized via Barrier(4)
        # so up to 64 ops (~256 KiB gross >> ~77 KiB free headroom) overlap in-flight in `pending_write_resv`!
        barrier = threading.Barrier(num_threads)
        err_lock = threading.Lock()
        errors = []
        vals_lock = threading.Lock()

        def _overwrite_worker(tid: int):
            my_keys = ovw_keys[tid::num_threads]
            local_expected = {}
            try:
                with RespClient("127.0.0.1", ovw_primary_port, timeout=15.0) as wc:
                    for batch_i in range(batches_per_thread):
                        cmds = []
                        base = batch_i * batch_size
                        for b in range(batch_size):
                            op_num = base + b
                            k = my_keys[op_num % len(my_keys)]
                            v = f"T{tid}OW{op_num:05d}|".encode().ljust(4096, b"W")
                            cmds.append(("SET", k, v))
                            local_expected[k] = v
                        barrier.wait(timeout=15.0)
                        reps = wc.pipeline(cmds)
                        for b, r in enumerate(reps):
                            if is_oom(r):
                                raise AssertionError(
                                    f"[{policy}] thread {tid} FALSE -OOM on overlapping same-size overwrite "
                                    f"(batch={batch_i}, idx={b}): {r!r}"
                                )
                            if r != "OK":
                                raise AssertionError(
                                    f"[{policy}] thread {tid} overwrite failed (batch={batch_i}, idx={b}): {r!r}"
                                )
                with vals_lock:
                    expected_vals.update(local_expected)
            except threading.BrokenBarrierError:
                pass
            except BaseException as exc:
                with err_lock:
                    errors.append(exc)
                barrier.abort()

        threads = [
            threading.Thread(target=_overwrite_worker, args=(tid,), daemon=True)
            for tid in range(num_threads)
        ]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=30.0)
            assert not th.is_alive(), f"[{policy}] overwrite worker thread hung!"
        assert not errors, f"[{policy}] concurrent overwrite worker failed: {errors[0]!r}"

        time.sleep(1.0)
        pod_dbs = []
        pod_mems = []
        pod_evs = []
        for nid in range(3):
            with RespClient("127.0.0.1", cl.client_ports[nid], timeout=10.0) as cp:
                pod_dbs.append(cp.cmd("DBSIZE"))
                pod_mems.append(int(cp.info_dict("memory")["used_memory"]))
                pod_evs.append(int(cp.info_dict("stats")["evicted_keys"]))

        print(
            f"    [overwrite {policy}] 4-threadx16 {{ovw}} keys={len(seeded_keys)}, init_mem={init_mems[0]}B, "
            f"post_mem={pod_mems}, DBSIZE={pod_dbs}, evicted={pod_evs}",
            flush=True,
        )
        assert all(ev == 0 for ev in pod_evs), (
            f"[{policy}] FALSE EVICTIONS during 640 concurrent overlapping same-size overwrites: evicted_keys={pod_evs}"
        )
        assert pod_dbs == [len(seeded_keys)] * 3, (
            f"[{policy}] DBSIZE diverged/dropped after overwrites: {pod_dbs} vs expected {len(seeded_keys)}"
        )
        assert pod_mems[0] == pod_mems[1] == pod_mems[2], (
            f"[{policy}] used_memory diverged across 3 pods: {pod_mems}"
        )
        assert pod_mems[0] <= maxmem_bytes, f"[{policy}] used_memory {pod_mems[0]} exceeded {maxmem_bytes}"

        # Verify all overwritten keys hold exact final values!
        with RespClient("127.0.0.1", ovw_primary_port, timeout=10.0) as c:
            for k in seeded_keys:
                got = c.cmd("GET", k)
                assert got == expected_vals[k], f"[{policy}] overwritten key {k} value mismatch!"


def test_4c_cluster_sustained_overwrites_no_false_oom(bin_path: str):
    print("==> [Scenario 4c] 3-Pod RF=3 4-Thread Concurrent Overlapping Overwrites in {ovw} at 85% Maxmemory (noeviction & allkeys-lru)...", flush=True)
    _run_cluster_sustained_overwrites(bin_path, "noeviction")
    _run_cluster_sustained_overwrites(bin_path, "allkeys-lru")
    print("  [ok] Scenario 4c PASSED!", flush=True)


# ---------------------------------------------------------------------------
# Scenario 5: 3-Pod RF=3 Cluster Active TTL Expiry & Per-Member TTL Reclamation
# ---------------------------------------------------------------------------

def test_5_cluster_active_ttl_and_persist_safety(bin_path: str):
    print("==> [Scenario 5] 3-Pod RF=3 Cluster Active TTL & Per-Member TTL Reclamation (Never Read!)...", flush=True)
    with SolenCluster(
        bin_path,
        nodes=3,
        cores=1,
        groups=12,
        rf=3,
        maxmemory="4mb",
        eviction="noeviction",
        proxy_redirects=True,
        tag="ttl-rf3",
    ) as cl:
        # Record clean baseline used_memory across all 3 pods.
        baseline_mems = []
        for nid in range(3):
            with RespClient("127.0.0.1", cl.client_ports[nid]) as cp:
                assert cp.cmd("DBSIZE") == 0
                baseline_mems.append(int(cp.info_dict("memory")["used_memory"]))

        # --- Phase 5A: Write 1,500 string keys (EX 2) + 200 HEXPIRE/SEXPIRE/ZEXPIRE (2s) and NEVER read! ---
        print("  [5a] Writing 1,500 SET EX 2 (1KB) + 200 HEXPIRE/SEXPIRE/ZEXPIRE (2s) without reading...", flush=True)
        val1k = b"E" * 1024
        t_write_start = time.monotonic()
        with RespClient("127.0.0.1", cl.client_ports[0], timeout=15.0) as c:
            # 1,500 unique string keys with EX 2.
            for start in range(0, 1500, 50):
                cmds = [("SET", f"exp:{i}", val1k, "EX", "2") for i in range(start, start + 50)]
                reps = c.pipeline(cmds)
                for r in reps:
                    assert r == "OK", f"SET exp failed: {r!r}"

            # 200 keys with HEXPIRE (67), SEXPIRE (67), ZEXPIRE (66) = 200 keys across all 12 groups.
            cmds = []
            for i in range(67):
                k = f"hexp:{i}"
                cmds.append(("HSET", k, "f1", "v1_" + ("a" * 64), "f2", "v2_" + ("b" * 64)))
                cmds.append(("HEXPIRE", k, "2", "FIELDS", "2", "f1", "f2"))
            for i in range(67):
                k = f"sexp:{i}"
                cmds.append(("SADD", k, "m1_" + ("c" * 64), "m2_" + ("d" * 64)))
                cmds.append(("SEXPIRE", k, "2", "MEMBERS", "2", "m1_" + ("c" * 64), "m2_" + ("d" * 64)))
            for i in range(66):
                k = f"zexp:{i}"
                cmds.append(("ZADD", k, "1.0", "z1_" + ("e" * 64), "2.0", "z2_" + ("f" * 64)))
                cmds.append(("ZEXPIRE", k, "2", "MEMBERS", "2", "z1_" + ("e" * 64), "z2_" + ("f" * 64)))
            # Send in batches of 50.
            for start in range(0, len(cmds), 50):
                chunk = cmds[start : start + 50]
                reps = c.pipeline(chunk)
                for idx_r, r in enumerate(reps):
                    if (start + idx_r) % 2 == 0:
                        assert r == 2, f"HSET/SADD/ZADD failed: {r!r}"
                    else:
                        assert r == [1, 1], f"HEXPIRE/SEXPIRE/ZEXPIRE failed: {r!r}"

        write_elapsed = time.monotonic() - t_write_start
        # Brief pause (0.15s) for final VSR Commit delivery to backups before recording peak.
        time.sleep(0.15)

        peak_dbsizes = []
        peak_mems = []
        for nid in range(3):
            with RespClient("127.0.0.1", cl.client_ports[nid]) as cp:
                db = cp.cmd("DBSIZE")
                um = int(cp.info_dict("memory")["used_memory"])
                peak_dbsizes.append(db)
                peak_mems.append(um)
        print(
            f"    [peak] write_time={write_elapsed:.2f}s, DBSIZE={peak_dbsizes}, used_memory={peak_mems}",
            flush=True,
        )
        for nid in range(3):
            assert peak_dbsizes[nid] == 1700, f"pod {nid} peak DBSIZE={peak_dbsizes[nid]}, expected 1700"
            assert peak_mems[nid] > 1_200_000, f"pod {nid} peak used_memory unexpectedly low: {peak_mems[nid]}"

        # NEVER read any of those 1,700 keys! Sleep 4.0s past TTL + on_tick active expiry sweeps.
        print("  [5b] Sleeping 4.0s (ZERO client reads!) to verify active expiry on all 3 pods...", flush=True)
        time.sleep(4.0)

        post_dbsizes = []
        post_mems = []
        post_expired = []
        for nid in range(3):
            with RespClient("127.0.0.1", cl.client_ports[nid]) as cp:
                db = cp.cmd("DBSIZE")
                um = int(cp.info_dict("memory")["used_memory"])
                ex_cnt = int(cp.info_dict("stats")["expired_keys"])
                post_dbsizes.append(db)
                post_mems.append(um)
                post_expired.append(ex_cnt)
        print(
            f"    [post-4s] DBSIZE={post_dbsizes}, used_memory={post_mems}, "
            f"baseline={baseline_mems}, expired_keys={post_expired}",
            flush=True,
        )
        for nid in range(3):
            assert post_dbsizes[nid] == 0, (
                f"pod {nid} DBSIZE did NOT drop to 0 after 4.0s active expiry! got {post_dbsizes[nid]}"
            )
            assert post_mems[nid] <= baseline_mems[nid] + 4096, (
                f"pod {nid} used_memory did NOT reclaim back to baseline! "
                f"post={post_mems[nid]}, baseline={baseline_mems[nid]}, peak={peak_mems[nid]}"
            )

        # --- Phase 5C: Partial per-member TTL active reclamation (1 live + 1 expiring member) ---
        print("  [5c] Partial per-member TTL reclamation (HEXPIRE/SEXPIRE/ZEXPIRE w/ live sibling)...", flush=True)
        big_exp_val = "X" * 1024
        with RespClient("127.0.0.1", cl.client_ports[0], timeout=10.0) as c:
            for i in range(15):
                assert c.cmd("HSET", f"ph:{i}", "live", "ok", "ephem", big_exp_val) == 2
                assert c.cmd("HEXPIRE", f"ph:{i}", "2", "FIELDS", "1", "ephem") == [1]
                assert c.cmd("SADD", f"ps:{i}", "live", "ephem_" + big_exp_val) == 2
                assert c.cmd("SEXPIRE", f"ps:{i}", "2", "MEMBERS", "1", "ephem_" + big_exp_val) == [1]
                assert c.cmd("ZADD", f"pz:{i}", "1", "live", "2", "ephem_" + big_exp_val) == 2
                assert c.cmd("ZEXPIRE", f"pz:{i}", "2", "MEMBERS", "1", "ephem_" + big_exp_val) == [1]
        time.sleep(0.15)
        partial_peak_mems = [
            int(RespClient("127.0.0.1", cl.client_ports[nid]).info_dict("memory")["used_memory"])
            for nid in range(3)
        ]
        # Wait 3.5s without reading -> expired members should be actively pruned while live members stay!
        time.sleep(3.5)
        partial_post_mems = []
        for nid in range(3):
            with RespClient("127.0.0.1", cl.client_ports[nid]) as cp:
                assert cp.cmd("DBSIZE") == 45, f"pod {nid} partial-TTL keys wrongly deleted: DBSIZE={cp.cmd('DBSIZE')}"
                partial_post_mems.append(int(cp.info_dict("memory")["used_memory"]))
        print(
            f"    [partial-ttl] used_memory peak={partial_peak_mems} -> post={partial_post_mems}",
            flush=True,
        )
        for nid in range(3):
            assert partial_post_mems[nid] < partial_peak_mems[nid] * 0.5, (
                f"pod {nid} did not actively reclaim expired members! peak={partial_peak_mems[nid]}, post={partial_post_mems[nid]}"
            )
        with RespClient("127.0.0.1", cl.client_ports[0], timeout=10.0) as c:
            for i in range(15):
                assert c.cmd("HLEN", f"ph:{i}") == 1 and c.cmd("HGET", f"ph:{i}", "live") == b"ok"
                assert c.cmd("SCARD", f"ps:{i}") == 1 and c.cmd("SISMEMBER", f"ps:{i}", "live") == 1
                assert c.cmd("ZCARD", f"pz:{i}") == 1 and c.cmd("ZSCORE", f"pz:{i}", "live") == b"1"
            # Clean up partial-ttl keys before PERSIST test
            del_keys = [f"p{t}:{i}" for t in ("h", "s", "z") for i in range(15)]
            assert c.cmd("DEL", *del_keys) == 45
        time.sleep(0.2)

        # --- Phase 5D: Concurrent PERSIST safety ---
        print("  [5d] Concurrent PERSIST safety (write 100 EX 2, immediately PERSIST 50, sleep 3s)...", flush=True)
        persisted_keys = []
        ephemeral_keys = []
        with RespClient("127.0.0.1", cl.client_ports[0], timeout=10.0) as c:
            cmds = []
            for i in range(100):
                k = f"psafe:{i}"
                cmds.append(("SET", k, f"val:{i}", "EX", "2"))
                if i % 2 == 0:
                    cmds.append(("PERSIST", k))
                    persisted_keys.append(k)
                else:
                    ephemeral_keys.append(k)
            reps = c.pipeline(cmds)
            # Check replies: SET -> OK, PERSIST -> 1
            ri = 0
            for i in range(100):
                assert reps[ri] == "OK", f"SET psafe:{i} failed: {reps[ri]!r}"
                ri += 1
                if i % 2 == 0:
                    assert reps[ri] == 1, f"PERSIST psafe:{i} failed: {reps[ri]!r}"
                    ri += 1

        time.sleep(3.0)

        # Verify ALL 3 pods converge to DBSIZE == 50 and exact persisted key set!
        for nid in range(3):
            with RespClient("127.0.0.1", cl.client_ports[nid]) as cp:
                db = cp.cmd("DBSIZE")
                assert db == 50, f"pod {nid} DBSIZE after PERSIST safety = {db}, expected 50"
                rdb_p = os.path.join(cl.work, f"persist_pod{nid}.rdb")
                assert cp.cmd("BGSAVE", "RDB", rdb_p) == "Background RDB saving completed"
                kv = parse_rdb_string_kv(rdb_p)
                expected_kv = {k.encode(): f"val:{k.split(':')[1]}".encode() for k in persisted_keys}
                assert kv == expected_kv, (
                    f"pod {nid} persisted key mismatch: got {len(kv)} keys, expected {len(expected_kv)}"
                )

        # Verify via live cluster reads too: 100% persisted survive (TTL == -1), 100% ephemeral expired!
        with RespClient("127.0.0.1", cl.client_ports[0], timeout=10.0) as c:
            for k in persisted_keys:
                idx = k.split(":")[1]
                assert c.cmd("GET", k) == f"val:{idx}".encode(), f"persisted key {k} lost!"
                assert c.cmd("TTL", k) == -1, f"persisted key {k} still has TTL!"
            for k in ephemeral_keys:
                assert c.cmd("GET", k) is None, f"un-persisted key {k} failed to expire!"

        print("    [ok] 50/50 persisted keys survived on all 3 pods, 50/50 ephemeral expired!", flush=True)
    print("  [ok] Scenario 5 PASSED!", flush=True)


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(description="Solen Memory Exhaustion & Cache Eviction Torture Suite")
    ap.add_argument("--bin", required=True, help="Path to solen binary")
    ap.add_argument("--only", default="", help="Optional substring filter to run matching test(s)")
    ns = ap.parse_args()

    if not os.path.isfile(ns.bin):
        print(f"ERROR: binary not found: {ns.bin}", file=sys.stderr)
        sys.exit(2)

    tests = [
        ("1a_all_policies_cli_and_config_set", test_1a_all_policies_cli_and_config_set),
        ("1b_noeviction_oom_and_recovery", test_1b_noeviction_oom_and_recovery),
        ("1c_hot_key_survival_1c_and_4c", test_1c_hot_key_survival_1c_and_4c),
        ("1d_truthful_volatile_lru", test_1d_truthful_volatile_lru),
        ("1e_volatile_ttl_ordering", test_1e_volatile_ttl_ordering),
        ("2_preadmission_oom_bombs", test_2_preadmission_oom_bombs),
        ("3a_multipair_config_set_4c", test_3a_multipair_config_set_4c),
        ("3b_watch_key_versions_leak", test_3b_watch_key_versions_leak),
        ("3c_repeated_rdbload_accounting", test_3c_repeated_rdbload_accounting),
        ("4a_cluster_uniform_flood_eviction_and_failover", test_4a_cluster_uniform_flood_eviction_and_failover),
        ("4b_cluster_skewed_hashtag_flood_and_failover", test_4b_cluster_skewed_hashtag_flood_and_failover),
        ("4c_cluster_sustained_overwrites_no_false_oom", test_4c_cluster_sustained_overwrites_no_false_oom),
        ("5_cluster_active_ttl_and_persist_safety", test_5_cluster_active_ttl_and_persist_safety),
    ]

    passed = []
    failed = []
    t_all = time.monotonic()

    print(f"=== Solen Memory Exhaustion & Cache Eviction Torture Suite (bin={ns.bin}) ===", flush=True)
    for name, fn in tests:
        if ns.only and ns.only not in name:
            continue
        t0 = time.monotonic()
        try:
            fn(ns.bin)
            dt = time.monotonic() - t0
            passed.append((name, dt))
        except Exception as exc:
            dt = time.monotonic() - t0
            print(f"!!! FAILED [{name}] after {dt:.2f}s: {exc}", flush=True)
            traceback.print_exc()
            failed.append((name, dt, str(exc)))

    total_dt = time.monotonic() - t_all
    print("\n================ SUMMARY ================", flush=True)
    for name, dt in passed:
        print(f"  PASS  {name} ({dt:.2f}s)", flush=True)
    for name, dt, err in failed:
        print(f"  FAIL  {name} ({dt:.2f}s): {err}", flush=True)
    print(f"Total: {len(passed)} passed, {len(failed)} failed in {total_dt:.2f}s", flush=True)

    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
