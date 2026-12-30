#!/usr/bin/env python3
"""Extensive live TCP/RESP verification suite for Solen's killer features,
multi-core parity, exact shard/slot/pod placement, full serialization matrix,
5-pod RF=3 durable admin state + post-compaction rolling restart, and primary
SIGKILL failover + elastic scale (3 -> 5 -> 3).

Strict port range: 31000..31999 only.
Stdlib-only, self-contained, zero weakened assertions.
"""
import argparse
import hashlib
import hmac
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import traceback
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

PORT_MIN = 31000
PORT_MAX = 31999


def check_port(port: int) -> int:
    if not (PORT_MIN <= port <= PORT_MAX):
        raise ValueError(f"port {port} outside allowed range {PORT_MIN}..{PORT_MAX}")
    return port


# ---------------------------------------------------------------------------
# Redis CRC16-CCITT (XMODEM) Hash Slot Helper
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# RESP2 / RESP3 Push-Capable Client
# ---------------------------------------------------------------------------

class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 5.0):
        self.host = host
        self.port = port
        self.default_timeout = timeout
        self.s = socket.create_connection((host, port), timeout=timeout)
        self.s.settimeout(timeout)
        self.buf = bytearray()

    def close(self) -> None:
        try:
            self.s.close()
        except OSError:
            pass

    def _read_line(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.s.recv(65536)
            if not chunk:
                raise EOFError(f"connection closed by {self.host}:{self.port}")
            self.buf.extend(chunk)

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.s.recv(65536)
            if not chunk:
                raise EOFError(f"connection closed by {self.host}:{self.port}")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def read_reply(self, timeout: Optional[float] = None) -> Any:
        prev = self.s.gettimeout()
        if timeout is not None:
            self.s.settimeout(timeout)
        try:
            return self._read_reply_inner()
        finally:
            if timeout is not None:
                self.s.settimeout(prev)

    def _read_reply_inner(self) -> Any:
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
            items = [self._read_reply_inner() for _ in range(n)]
            if prefix == b">":
                return ("PUSH", items)
            return items
        if prefix == b"%":
            n = int(body)
            out = {}
            for _ in range(n):
                k = self._read_reply_inner()
                v = self._read_reply_inner()
                if isinstance(k, bytes):
                    k = k.decode("utf-8", errors="replace")
                out[k] = v
            return out
        raise ValueError(f"unexpected RESP prefix {line!r}")

    def send(self, *args: Any) -> None:
        buf = bytearray(f"*{len(args)}\r\n".encode())
        for a in args:
            b = a if isinstance(a, (bytes, bytearray)) else str(a).encode("utf-8")
            buf.extend(f"${len(b)}\r\n".encode())
            buf.extend(b)
            buf.extend(b"\r\n")
        self.s.sendall(buf)

    def cmd(self, *args: Any, timeout: Optional[float] = None) -> Any:
        self.send(*args)
        return self.read_reply(timeout=timeout)

    def auth(self, auth_info: Optional[Tuple[Optional[str], str]]) -> None:
        if not auth_info:
            return
        user, pw = auth_info
        if user is None:
            r = self.cmd("AUTH", pw)
        else:
            r = self.cmd("AUTH", user, pw)
        if r != "OK":
            raise AssertionError(f"AUTH failed on {self.host}:{self.port}: {r!r}")


def is_err(reply: Any, prefix: Optional[str] = None) -> bool:
    if not (isinstance(reply, tuple) and len(reply) == 2 and reply[0] == "ERR"):
        return False
    if prefix is None:
        return True
    return reply[1].startswith(prefix)


# ---------------------------------------------------------------------------
# Process & Cluster Harness (strict PID tracking + log tailing + cleanup)
# ---------------------------------------------------------------------------

def kill_proc(proc: Optional[subprocess.Popen], sig: int = signal.SIGTERM) -> None:
    if proc is None:
        return
    if proc.poll() is None:
        try:
            os.kill(proc.pid, sig)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            try:
                os.kill(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                proc.wait(timeout=3.0)
            except Exception:
                pass


def tail_file(path: str, max_lines: int = 40) -> str:
    try:
        with open(path, "rb") as f:
            lines = f.read().decode("utf-8", errors="replace").splitlines()
        return "\n".join(lines[-max_lines:])
    except OSError:
        return "<no log>"


def wait_port(
    port: int,
    proc: Optional[subprocess.Popen] = None,
    timeout: float = 15.0,
    auth: Optional[Tuple[Optional[str], str]] = None,
    log_path: Optional[str] = None,
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            tail = tail_file(log_path) if log_path else ""
            raise RuntimeError(f"server on port {port} exited early (rc={proc.returncode}):\n{tail}")
        c = None
        try:
            c = RespClient("127.0.0.1", port, timeout=1.0)
            if auth:
                c.auth(auth)
            r = c.cmd("PING")
            if r == "PONG":
                return
        except Exception:
            pass
        finally:
            if c is not None:
                c.close()
        time.sleep(0.05)
    tail = tail_file(log_path) if log_path else ""
    raise TimeoutError(f"port {port} did not become ready within {timeout}s:\n{tail}")


class StandaloneServer:
    def __init__(
        self,
        bin_path: str,
        port: int,
        metrics_port: int,
        cores: int = 1,
        groups: int = 12,
        durability: str = "quorum-ram",
        work_dir: Optional[str] = None,
        label: str = "sa",
    ):
        self.bin_path = bin_path
        self.port = check_port(port)
        self.metrics_port = check_port(metrics_port)
        self.cores = cores
        self.groups = groups
        self.durability = durability
        self.owns_dir = work_dir is None
        self.work_dir = work_dir or tempfile.mkdtemp(prefix=f"solen-ext-{label}-")
        self.data_dir = os.path.join(self.work_dir, f"{label}-data")
        self.log_path = os.path.join(self.work_dir, f"{label}.log")
        os.makedirs(self.data_dir, exist_ok=True)
        self.proc: Optional[subprocess.Popen] = None

    def start(self) -> None:
        args = [
            self.bin_path,
            "--host", "127.0.0.1",
            "--port", str(self.port),
            "--metrics-port", str(self.metrics_port),
            "--cores", str(self.cores),
            "--groups", str(self.groups),
            "--durability", self.durability,
            "--wal-ballast-mb", "0",
        ]
        if self.durability != "quorum-ram":
            args.extend(["--data-dir", self.data_dir])
        log_f = open(self.log_path, "ab")
        try:
            log_f.write(f"\n=== START standalone port={self.port} cores={self.cores} ===\n".encode())
            log_f.flush()
            self.proc = subprocess.Popen(args, stdout=log_f, stderr=subprocess.STDOUT)
        finally:
            log_f.close()
        wait_port(self.port, proc=self.proc, timeout=15.0, log_path=self.log_path)

    def stop(self, sig: int = signal.SIGTERM) -> None:
        kill_proc(self.proc, sig=sig)
        self.proc = None

    def client(self, timeout: float = 5.0) -> RespClient:
        return RespClient("127.0.0.1", self.port, timeout=timeout)

    def tail_log(self, n: int = 40) -> str:
        return f"--- standalone port={self.port} cores={self.cores} ---\n" + tail_file(self.log_path, n)

    def cleanup(self) -> None:
        self.stop(sig=signal.SIGKILL)
        if self.owns_dir:
            shutil.rmtree(self.work_dir, ignore_errors=True)


class ClusterHarness:
    def __init__(
        self,
        bin_path: str,
        num_slots_pods: int,
        base_client_port: int,
        base_cluster_port: int,
        base_metrics_port: int,
        cores: int = 2,
        groups: int = 12,
        rf: int = 3,
        durability: str = "quorum-durable",
        proxy_mode: bool = False,
        cluster_secret: Optional[str] = None,
        cluster_secret_transition: bool = False,
        requirepass: Optional[str] = None,
        acl_file: Optional[str] = None,
        maxmemory: Optional[str] = None,
        label: str = "cl",
    ):
        self.bin_path = bin_path
        self.cores = cores
        self.groups = groups
        self.rf = rf
        self.durability = durability
        self.proxy_mode = proxy_mode
        self.cluster_secret = cluster_secret
        self.cluster_secret_transition = cluster_secret_transition
        self.requirepass = requirepass
        self.acl_file = acl_file
        self.maxmemory = maxmemory
        self.work_dir = tempfile.mkdtemp(prefix=f"solen-ext-{label}-")
        self.stride = max(10, cores + 4)
        self.pods: Dict[int, Dict[str, Any]] = {}
        for nid in range(num_slots_pods):
            cport = check_port(base_client_port + nid)
            clport = check_port(base_cluster_port + nid * self.stride)
            # Check all core cluster ports (clport .. clport + cores - 1)
            for c_idx in range(cores):
                check_port(clport + c_idx)
            mport = check_port(base_metrics_port + nid)
            dd = os.path.join(self.work_dir, f"pod-{nid}-data")
            os.makedirs(dd, exist_ok=True)
            self.pods[nid] = {
                "node_id": nid,
                "client_port": cport,
                "cluster_port": clport,
                "metrics_port": mport,
                "data_dir": dd,
                "log_path": os.path.join(self.work_dir, f"pod-{nid}.log"),
                "proc": None,
            }

    def peers_csv(self, node_ids: Sequence[int]) -> str:
        return ",".join(
            f"{nid}=127.0.0.1:{self.pods[nid]['client_port']}:{self.pods[nid]['cluster_port']}"
            for nid in node_ids
        )

    def port_of(self, nid: int) -> int:
        return self.pods[nid]["client_port"]

    def nid_by_port(self, port: int) -> int:
        for nid, info in self.pods.items():
            if info["client_port"] == port:
                return nid
        raise KeyError(f"unknown pod port {port}")

    def start_pod(
        self,
        nid: int,
        peer_ids: Sequence[int],
        join: bool = False,
        cluster_secret: Optional[str] = None,
        cluster_secret_transition: Optional[bool] = None,
        requirepass: Optional[str] = None,
        acl_file: Optional[str] = None,
        maxmemory: Optional[str] = None,
    ) -> None:
        pod = self.pods[nid]
        eff_cluster_secret = self.cluster_secret if cluster_secret is None else cluster_secret
        eff_cs_transition = self.cluster_secret_transition if cluster_secret_transition is None else cluster_secret_transition
        eff_requirepass = self.requirepass if requirepass is None else requirepass
        eff_acl_file = self.acl_file if acl_file is None else acl_file
        eff_maxmemory = self.maxmemory if maxmemory is None else maxmemory
        args = [
            self.bin_path,
            "--cluster-mode", "cluster",
            "--host", "127.0.0.1",
            "--port", str(pod["client_port"]),
            "--cluster-port", str(pod["cluster_port"]),
            "--metrics-port", str(pod["metrics_port"]),
            "--node-id", str(nid),
            "--cores", str(self.cores),
            "--groups", str(self.groups),
            "--rf", str(self.rf),
            "--durability", self.durability,
            "--wal-ballast-mb", "0",
            "--peers", self.peers_csv(peer_ids),
        ]
        if self.durability != "quorum-ram":
            args.extend(["--data-dir", pod["data_dir"]])
        if self.proxy_mode:
            args.append("--proxy-redirects")
        if join:
            args.append("--join")
        if eff_cluster_secret is not None:
            args.extend(["--cluster-secret", eff_cluster_secret])
        if eff_cs_transition:
            args.append("--cluster-secret-transition")
        if eff_requirepass is not None:
            args.extend(["--requirepass", eff_requirepass])
        if eff_acl_file is not None:
            args.extend(["--acl-file", eff_acl_file])
        if eff_maxmemory is not None:
            args.extend(["--maxmemory", str(eff_maxmemory)])
        log_f = open(pod["log_path"], "ab")
        try:
            log_f.write(
                f"\n=== START pod={nid} port={pod['client_port']} join={join} proxy={self.proxy_mode} "
                f"maxmemory={eff_maxmemory} transition={eff_cs_transition} ===\n".encode()
            )
            log_f.flush()
            pod["proc"] = subprocess.Popen(args, stdout=log_f, stderr=subprocess.STDOUT)
        finally:
            log_f.close()

    def assert_first_conn_noauth(self, nid: int, timeout: float = 20.0) -> None:
        """Waits ONLY until `nid`'s client port accepts TCP connections, then IMMEDIATELY asserts
        that the VERY FIRST unauthenticated PING returns -NOAUTH (ZERO polling grace for bypass!)."""
        pod = self.pods[nid]
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if pod["proc"] is not None and pod["proc"].poll() is not None:
                raise RuntimeError(
                    f"pod {nid} exited early (rc={pod['proc'].returncode}):\n{tail_file(pod['log_path'])}"
                )
            c = None
            try:
                c = RespClient("127.0.0.1", pod["client_port"], timeout=2.0)
            except OSError:
                time.sleep(0.02)
                continue
            try:
                r = c.cmd("PING")
            except (EOFError, OSError):
                time.sleep(0.02)
                continue
            finally:
                c.close()
            if not is_err(r, "NOAUTH"):
                raise AssertionError(
                    f"SECURITY BYPASS (P1-11): pod {nid} FIRST unauthenticated PING on boot returned {r!r} "
                    f"instead of -NOAUTH!\n{tail_file(pod['log_path'])}"
                )
            return
        raise TimeoutError(f"pod {nid} port {pod['client_port']} did not open within {timeout}s:\n{tail_file(pod['log_path'])}")

    def stop_pod(self, nid: int, sig: int = signal.SIGTERM) -> None:
        kill_proc(self.pods[nid]["proc"], sig=sig)
        self.pods[nid]["proc"] = None

    def kill9_pod(self, nid: int) -> None:
        self.stop_pod(nid, sig=signal.SIGKILL)

    def client(self, nid: int, timeout: float = 5.0, auth: Optional[Tuple[Optional[str], str]] = None) -> RespClient:
        c = RespClient("127.0.0.1", self.pods[nid]["client_port"], timeout=timeout)
        if auth:
            c.auth(auth)
        return c

    def cmd_on(
        self,
        nid: int,
        *args: Any,
        timeout: float = 5.0,
        auth: Optional[Tuple[Optional[str], str]] = None,
    ) -> Any:
        c = self.client(nid, timeout=timeout, auth=auth)
        try:
            return c.cmd(*args)
        finally:
            c.close()

    def wait_ping(
        self,
        nid: int,
        timeout: float = 20.0,
        auth: Optional[Tuple[Optional[str], str]] = None,
    ) -> None:
        pod = self.pods[nid]
        wait_port(pod["client_port"], proc=pod["proc"], timeout=timeout, auth=auth, log_path=pod["log_path"])

    def wait_ready(
        self,
        node_ids: Sequence[int],
        timeout: float = 35.0,
        auth: Optional[Tuple[Optional[str], str]] = None,
    ) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            all_ok = True
            for nid in node_ids:
                pod = self.pods[nid]
                if pod["proc"] is None or pod["proc"].poll() is not None:
                    raise RuntimeError(f"pod {nid} exited prematurely:\n{self.tail_logs(node_ids)}")
                c = None
                try:
                    c = RespClient("127.0.0.1", pod["client_port"], timeout=1.5)
                    if auth:
                        c.auth(auth)
                    r = c.cmd("CLUSTER", "READY")
                    if r != "OK":
                        all_ok = False
                except Exception:
                    all_ok = False
                finally:
                    if c is not None:
                        c.close()
                if not all_ok:
                    break
            if all_ok:
                return
            time.sleep(0.1)
        raise TimeoutError(f"timed out waiting for CLUSTER READY on {list(node_ids)}:\n{self.tail_logs(node_ids)}")

    def exec_redir(
        self,
        node_ids: Sequence[int],
        *args: Any,
        auth: Optional[Tuple[Optional[str], str]] = None,
        timeout: float = 5.0,
        max_attempts: int = 25,
    ) -> Any:
        ports = [self.pods[nid]["client_port"] for nid in node_ids]
        p = ports[0]
        last_err: Any = None
        for _ in range(max_attempts):
            c = None
            try:
                c = RespClient("127.0.0.1", p, timeout=timeout)
                if auth:
                    c.auth(auth)
                r = c.cmd(*args)
                if is_err(r, "MOVED "):
                    p = int(r[1].split()[2].split(":")[1])
                    last_err = r
                    continue
                if is_err(r) and any(tok in r[1] for tok in ("TRYAGAIN", "CLUSTERDOWN", "LOADING", "NOTREADY")):
                    last_err = r
                    time.sleep(0.15)
                    continue
                return r
            except Exception as exc:
                last_err = exc
                idx = ports.index(p) if p in ports else 0
                p = ports[(idx + 1) % len(ports)]
                time.sleep(0.15)
            finally:
                if c is not None:
                    c.close()
        raise RuntimeError(f"exec_redir failed for {args!r}: last={last_err!r}\n{self.tail_logs(node_ids)}")

    def cluster_slots(
        self,
        nid: int = 0,
        auth: Optional[Tuple[Optional[str], str]] = None,
    ) -> List[Dict[str, Any]]:
        raw = self.cmd_on(nid, "CLUSTER", "SLOTS", auth=auth)
        return parse_cluster_slots(raw)

    def wait_balanced_voters(
        self,
        expected_nodes: Set[int],
        query_nid: int = 0,
        timeout: float = 45.0,
        auth: Optional[Tuple[Optional[str], str]] = None,
    ) -> Dict[int, int]:
        deadline = time.monotonic() + timeout
        last_counts: Dict[int, int] = {}
        while time.monotonic() < deadline:
            try:
                slots = self.cluster_slots(query_nid, auth=auth)
                counts = {nid: 0 for nid in expected_nodes}
                for g in slots:
                    for p in [g["primary_port"]] + g["replica_ports"]:
                        nid = self.nid_by_port(p)
                        if nid in counts:
                            counts[nid] += 1
                last_counts = counts
                if all(counts[nid] > 0 for nid in expected_nodes) and sum(counts.values()) == len(slots) * self.rf:
                    return counts
            except Exception:
                pass
            time.sleep(0.15)
        diag_lines = [f"timed out waiting for balanced voters on {sorted(expected_nodes)}; last={last_counts}"]
        for nid in sorted(expected_nodes):
            try:
                sl = self.cluster_slots(nid, auth=auth)
                gsum = " ".join(
                    f"g{g['group_idx']}:p{self.nid_by_port(g['primary_port'])}"
                    f"({[self.nid_by_port(p) for p in [g['primary_port']] + g['replica_ports']]})"
                    for g in sl
                )
                diag_lines.append(f"  pod {nid} slots={gsum}")
            except Exception as exc:
                diag_lines.append(f"  pod {nid} err={exc!r}")
        raise TimeoutError(
            "\n".join(diag_lines) + "\n"
            f"{self.tail_logs(sorted(expected_nodes))}"
        )

    def wait_balanced_primaries(
        self,
        expected_nodes: Set[int],
        query_nid: int = 0,
        timeout: float = 45.0,
        auth: Optional[Tuple[Optional[str], str]] = None,
    ) -> Dict[int, int]:
        deadline = time.monotonic() + timeout
        last_counts: Dict[int, int] = {}
        while time.monotonic() < deadline:
            try:
                slots = self.cluster_slots(query_nid, auth=auth)
                counts = {nid: 0 for nid in expected_nodes}
                for g in slots:
                    nid = self.nid_by_port(g["primary_port"])
                    if nid in counts:
                        counts[nid] += 1
                last_counts = counts
                if all(counts[nid] > 0 for nid in expected_nodes) and sum(counts.values()) == len(slots):
                    return counts
            except Exception:
                pass
            time.sleep(0.2)
        raise TimeoutError(
            f"timed out waiting for balanced primaries on {sorted(expected_nodes)}; last={last_counts}\n"
            f"{self.tail_logs(sorted(expected_nodes))}"
        )

    def wait_safe_to_exit(
        self,
        departing_ids: Sequence[int],
        check_nodes: Sequence[int],
        timeout: float = 45.0,
        auth: Optional[Tuple[Optional[str], str]] = None,
    ) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            all_safe = True
            for dep in departing_ids:
                for chk in check_nodes:
                    try:
                        if self.cmd_on(chk, "CLUSTER", "SAFETOEXIT", str(dep), auth=auth) != 1:
                            all_safe = False
                            break
                    except Exception:
                        all_safe = False
                        break
                if not all_safe:
                    break
            if all_safe:
                return
            time.sleep(0.15)
        # Gather detailed diagnostic snapshot before raising
        diag_lines = [f"timed out waiting for CLUSTER SAFETOEXIT on {list(departing_ids)}:"]
        all_diag_nodes = sorted(set(list(check_nodes) + list(departing_ids)))
        for chk in all_diag_nodes:
            res_map = {}
            for dep in departing_ids:
                try:
                    res_map[dep] = self.cmd_on(chk, "CLUSTER", "SAFETOEXIT", str(dep), auth=auth)
                except Exception as exc:
                    res_map[dep] = f"ERR:{exc}"
            try:
                rdy = self.cmd_on(chk, "CLUSTER", "READY", auth=auth)
            except Exception as exc:
                rdy = f"ERR:{exc}"
            try:
                slots = self.cluster_slots(chk, auth=auth)
                g_summary = [
                    f"g{g['group_idx']}:p{self.nid_by_port(g['primary_port'])}"
                    f"({[self.nid_by_port(p) for p in [g['primary_port']] + g['replica_ports']]})"
                    for g in slots
                ]
            except Exception as exc:
                slots = []
                g_summary = [f"SLOTS_ERR:{exc}"]
            diag_lines.append(f"  pod {chk} READY={rdy!r} SAFETOEXIT={res_map} slots={' '.join(g_summary)}")
        # Probe GET & SET on any group that still holds a departing voter
        try:
            slots0 = self.cluster_slots(check_nodes[0], auth=auth)
            dep_set = set(departing_ids)
            for g in slots0:
                voters = [self.nid_by_port(p) for p in [g["primary_port"]] + g["replica_ports"]]
                if any(v in dep_set for v in voters):
                    p_nid = self.nid_by_port(g["primary_port"])
                    pk, _ = find_key_in_group("stuckprobe", g["group_idx"], slots0)
                    try:
                        gr = self.cmd_on(p_nid, "GET", pk, timeout=2.0, auth=auth)
                    except Exception as exc:
                        gr = f"ERR:{exc}"
                    try:
                        sr = self.cmd_on(p_nid, "SET", pk, "1", timeout=2.0, auth=auth)
                    except Exception as exc:
                        sr = f"ERR:{exc}"
                    diag_lines.append(f"  stuck-group g{g['group_idx']} (primary=pod {p_nid}, voters={voters}) probe GET={gr!r} SET={sr!r}")
        except Exception as exc:
            diag_lines.append(f"  stuck-group probe error: {exc}")
        diag_lines.append(self.tail_logs(all_diag_nodes))
        raise TimeoutError("\n".join(diag_lines))

    def tail_logs(self, node_ids: Optional[Sequence[int]] = None, n: int = 35) -> str:
        ids = list(node_ids) if node_ids is not None else sorted(self.pods.keys())
        parts = []
        for nid in ids:
            pod = self.pods[nid]
            if os.path.exists(pod["log_path"]):
                parts.append(f"--- pod {nid} (port={pod['client_port']}) ---\n" + tail_file(pod["log_path"], n))
        return "\n".join(parts)

    def cleanup(self) -> None:
        for nid in list(self.pods.keys()):
            self.kill9_pod(nid)
        shutil.rmtree(self.work_dir, ignore_errors=True)


# ---------------------------------------------------------------------------
# Slot Map & Key Generator Helpers
# ---------------------------------------------------------------------------

def parse_cluster_slots(raw: Any) -> List[Dict[str, Any]]:
    assert isinstance(raw, list) and len(raw) > 0, f"bad CLUSTER SLOTS reply: {raw!r}"
    entries = []
    for idx, entry in enumerate(raw):
        assert isinstance(entry, list) and len(entry) >= 3, f"bad slot entry: {entry!r}"
        s_start = int(entry[0])
        s_end = int(entry[1])
        primary_port = int(entry[2][1])
        replica_ports = [int(ep[1]) for ep in entry[3:]]
        entries.append(
            {
                "group_idx": idx,
                "slot_start": s_start,
                "slot_end": s_end,
                "primary_port": primary_port,
                "replica_ports": replica_ports,
            }
        )
    entries.sort(key=lambda e: e["slot_start"])
    # Verify complete partition [0, 16383]
    assert entries[0]["slot_start"] == 0, f"slot partition does not start at 0: {entries}"
    assert entries[-1]["slot_end"] == 16383, f"slot partition does not end at 16383: {entries}"
    for i in range(1, len(entries)):
        assert entries[i]["slot_start"] == entries[i - 1]["slot_end"] + 1, f"gap/overlap in slots: {entries}"
    return entries


def group_for_slot(slot_map: List[Dict[str, Any]], slot: int) -> Dict[str, Any]:
    for g in slot_map:
        if g["slot_start"] <= slot <= g["slot_end"]:
            return g
    raise KeyError(f"slot {slot} not found in slot_map")


def find_key_in_group(prefix: str, target_group: int, slot_map: List[Dict[str, Any]], start_seq: int = 0) -> Tuple[str, int]:
    seq = start_seq
    while True:
        k = f"{prefix}:{seq}"
        sl = redis_hash_slot(k)
        if group_for_slot(slot_map, sl)["group_idx"] == target_group:
            return k, seq + 1
        seq += 1


def find_keys_spanning_cores(
    prefix: str,
    num_cores: int,
    per_core: int,
    slot_map: List[Dict[str, Any]],
    start_seq: int = 0,
) -> Tuple[List[str], Dict[int, List[str]]]:
    by_core: Dict[int, List[str]] = {c: [] for c in range(num_cores)}
    seq = start_seq
    while any(len(v) < per_core for v in by_core.values()):
        k = f"{prefix}:{seq}"
        seq += 1
        gid = group_for_slot(slot_map, redis_hash_slot(k))["group_idx"]
        core = gid % num_cores
        if len(by_core[core]) < per_core:
            by_core[core].append(k)
    flat: List[str] = []
    for i in range(per_core):
        for c in range(num_cores):
            flat.append(by_core[c][i])
    return flat, by_core


def find_hashtag_for_group(target_group: int, slot_map: List[Dict[str, Any]], seed: str = "ht") -> str:
    seq = 0
    while True:
        tag = f"{seed}{seq}"
        sl = redis_hash_slot("{" + tag + "}")
        if group_for_slot(slot_map, sl)["group_idx"] == target_group:
            return tag
        seq += 1


def read_pushes(client: RespClient, count: int, timeout: float = 5.0) -> List[Any]:
    out = []
    deadline = time.monotonic() + timeout
    while len(out) < count:
        rem = deadline - time.monotonic()
        if rem <= 0:
            raise TimeoutError(f"timed out reading push {len(out) + 1}/{count}; received so far: {out!r}")
        out.append(client.read_reply(timeout=rem))
    return out


def assert_no_extra_push(client: RespClient, wait_s: float = 0.25) -> None:
    try:
        unexpected = client.read_reply(timeout=wait_s)
        raise AssertionError(f"expected no extra push, but received: {unexpected!r}")
    except socket.timeout:
        return


# ---------------------------------------------------------------------------
# Helper: Populate & Verify Full Extended Killer-Feature Dataset
# ---------------------------------------------------------------------------

def seed_extended_dataset(
    exec_fn,
    slot_map: List[Dict[str, Any]],
    prefix: str,
    per_group_extra: bool = False,
) -> Dict[str, Any]:
    """Populates ALL extended killer-feature types across all 12 groups (and all 3 pods in cluster).
    Returns a manifest dict describing every created key and expected state.
    """
    tags = [find_hashtag_for_group(g, slot_map, seed=f"{prefix}g{g}t") for g in range(len(slot_map))]
    manifest: Dict[str, Any] = {
        "prefix": prefix,
        "tags": tags,
        "all_keys": [],
        "cas_keys": [],
        "incr_keys": [],
        "msetex_keys": [],
        "hsetex_keys": [],
        "delex_kept": [],
        "delex_deleted": [],
        "hash_ttl_keys": [],
        "set_ttl_keys": [],
        "zset_ttl_keys": [],
        "geo_keys": [],
        "json_keys": [],
        "bf_keys": [],
        "cf_keys": [],
        "vec_noquant_keys": [],
        "vec_q8_keys": [],
        "stream_keys": [],
    }

    ng = len(slot_map)
    # Assign 3+ keys per type spread across groups so ALL 12 groups & ALL 3 pods own every feature type!
    # 1. Atomic compounds across groups 0, 1, 2 (3 pods)
    for gi in range(3):
        t = tags[gi]
        k_cas = f"{prefix}:{{{t}}}:cas"
        r0 = exec_fn("SET", k_cas, "v1")
        assert r0 == "OK", f"SET {k_cas} v1 got {r0!r}"
        r1 = exec_fn("SET", k_cas, "v2", "IFEQ", "wrong")
        assert r1 is None, f"SET {k_cas} IFEQ wrong got {r1!r}"
        r2 = exec_fn("SET", k_cas, "v2", "IFEQ", "v1")
        assert r2 == "OK", f"SET {k_cas} IFEQ v1 got {r2!r}"
        r3 = exec_fn("GET", k_cas)
        assert r3 == b"v2", f"GET {k_cas} after IFEQ v1 got {r3!r}"
        r4 = exec_fn("SET", k_cas, "v3", "IFNE", "v2")
        assert r4 is None, f"SET {k_cas} IFNE v2 got {r4!r}"
        r5 = exec_fn("SET", k_cas, "v3", "IFNE", "other")
        assert r5 == "OK", f"SET {k_cas} IFNE other got {r5!r}"
        r6 = exec_fn("GET", k_cas)
        assert r6 == b"v3", f"GET {k_cas} after IFNE other got {r6!r}"
        manifest["cas_keys"].append(k_cas)
        manifest["all_keys"].append(k_cas)

        k_inc = f"{prefix}:{{{t}}}:inc"
        assert exec_fn("INCR", k_inc, "EX", "300") == 1
        assert exec_fn("INCRBY", k_inc, "4", "EX", "300") == 5
        ttl = exec_fn("TTL", k_inc)
        assert 10 < ttl <= 300, f"bad INCR EX ttl={ttl}"
        manifest["incr_keys"].append(k_inc)
        manifest["all_keys"].append(k_inc)

        k_m1 = f"{prefix}:{{{t}}}:mset1"
        k_m2 = f"{prefix}:{{{t}}}:mset2"
        assert exec_fn("MSETEX", "2", k_m1, "mv1", k_m2, "mv2", "EX", "300") == 1
        assert exec_fn("GET", k_m1) == b"mv1"
        assert exec_fn("GET", k_m2) == b"mv2"
        assert exec_fn("TTL", k_m1) > 10
        manifest["msetex_keys"].extend([k_m1, k_m2])
        manifest["all_keys"].extend([k_m1, k_m2])

        k_hs = f"{prefix}:{{{t}}}:hsetex"
        assert exec_fn("HSETEX", k_hs, "FNX", "EX", "300", "FIELDS", "2", "f1", "hv1", "f2", "hv2") == 1
        assert exec_fn("HSETEX", k_hs, "FNX", "EX", "300", "FIELDS", "1", "f1", "nope") == 0
        assert exec_fn("HGET", k_hs, "f1") == b"hv1"
        assert exec_fn("HTTL", k_hs, "FIELDS", "1", "f1")[0] > 10
        manifest["hsetex_keys"].append(k_hs)
        manifest["all_keys"].append(k_hs)

        k_dk = f"{prefix}:{{{t}}}:delex_keep"
        k_dd = f"{prefix}:{{{t}}}:delex_del"
        assert exec_fn("SET", k_dk, "stay") == "OK"
        assert exec_fn("DELEX", k_dk, "IFEQ", "mismatch") == 0
        assert exec_fn("GET", k_dk) == b"stay"
        assert exec_fn("SET", k_dd, "gone") == "OK"
        assert exec_fn("DELEX", k_dd, "IFEQ", "gone") == 1
        assert exec_fn("GET", k_dd) is None
        manifest["delex_kept"].append(k_dk)
        manifest["delex_deleted"].append(k_dd)
        manifest["all_keys"].append(k_dk)

    # 2. Per-member TTL (Hash, Set, ZSet) across groups 3, 4, 5 (all 3 pods!)
    for idx, gi in enumerate((3, 4, 5)):
        t = tags[gi]
        kh = f"{prefix}:{{{t}}}:httl"
        assert exec_fn("HSET", kh, "live_f", f"lv{idx}", "persist_f", f"pv{idx}", "short_f", "ephem") == 3
        assert exec_fn("HEXPIRE", kh, "300", "FIELDS", "1", "live_f") == [1]
        assert exec_fn("HPEXPIRE", kh, "150", "FIELDS", "1", "short_f") == [1]
        assert exec_fn("HTTL", kh, "FIELDS", "1", "live_f")[0] > 10
        manifest["hash_ttl_keys"].append((kh, f"lv{idx}", f"pv{idx}"))
        manifest["all_keys"].append(kh)

        ks = f"{prefix}:{{{t}}}:sttl"
        r_sadd = exec_fn("SADD", ks, "s_live", "s_pers", "s_short")
        assert r_sadd in (3, 0), f"SADD {ks} unexpected reply {r_sadd!r}"
        assert exec_fn("SCARD", ks) == 3, f"SCARD {ks} expected 3 after SADD"
        assert exec_fn("SEXPIRE", ks, "300", "MEMBERS", "2", "s_live", "s_pers") == [1, 1]
        assert exec_fn("SPERSIST", ks, "MEMBERS", "1", "s_pers") == [1]
        assert exec_fn("STTL", ks, "MEMBERS", "1", "s_pers") == [-1]
        assert exec_fn("STTL", ks, "MEMBERS", "1", "s_live")[0] > 10
        assert exec_fn("SPEXPIRE", ks, "150", "MEMBERS", "1", "s_short") == [1]
        manifest["set_ttl_keys"].append(ks)
        manifest["all_keys"].append(ks)

        kz = f"{prefix}:{{{t}}}:zttl"
        r_zadd = exec_fn("ZADD", kz, "1.5", "z_live", "2.5", "z_pers", "3.5", "z_short")
        assert r_zadd in (3, 0), f"ZADD {kz} unexpected reply {r_zadd!r}"
        assert exec_fn("ZCARD", kz) == 3, f"ZCARD {kz} expected 3 after ZADD"
        assert exec_fn("ZEXPIRE", kz, "300", "MEMBERS", "2", "z_live", "z_pers") == [1, 1]
        assert exec_fn("ZPERSIST", kz, "MEMBERS", "1", "z_pers") == [1]
        assert exec_fn("ZTTL", kz, "MEMBERS", "1", "z_pers") == [-1]
        assert exec_fn("ZTTL", kz, "MEMBERS", "1", "z_live")[0] > 10
        assert exec_fn("ZPEXPIRE", kz, "150", "MEMBERS", "1", "z_short") == [1]
        manifest["zset_ttl_keys"].append(kz)
        manifest["all_keys"].append(kz)

    # 3. Native Geo across groups 6, 7, 8
    for gi in (6, 7, 8):
        t = tags[gi]
        kg = f"{prefix}:{{{t}}}:geo"
        r_geo = exec_fn(
            "GEOADD", kg,
            "13.361389", "38.115556", "Palermo",
            "15.087269", "37.502669", "Catania",
        )
        assert r_geo in (2, 0), f"GEOADD {kg} unexpected reply {r_geo!r}"
        assert exec_fn("ZCARD", kg) == 2, f"ZCARD {kg} expected 2 after GEOADD"
        manifest["geo_keys"].append(kg)
        manifest["all_keys"].append(kg)

    # 4. Native JSON across groups 9, 10, 11
    for idx, gi in enumerate((9, 10, 11)):
        t = tags[gi]
        kj = f"{prefix}:{{{t}}}:json"
        doc = json.dumps({"user": f"u{idx}", "score": 10 + idx, "tags": ["a", "b"], "dropme": 1})
        assert exec_fn("JSON.SET", kj, "$", doc) == "OK"
        assert exec_fn("JSON.NUMINCRBY", kj, "$.score", "5") == f"[{15 + idx}]".encode()
        assert exec_fn("JSON.ARRAPPEND", kj, "$.tags", '"c"') == [3]
        assert exec_fn("JSON.OBJKEYS", kj, "$") == [[b"user", b"score", b"tags", b"dropme"]]
        assert exec_fn("JSON.DEL", kj, "$.dropme") == 1
        manifest["json_keys"].append((kj, 15 + idx))
        manifest["all_keys"].append(kj)

    # 5. Native Scalable Bloom & Cuckoo across groups 0, 1, 2 (and 3, 4, 5)
    for gi in (0, 1, 2):
        t = tags[gi]
        kbf = f"{prefix}:{{{t}}}:bf"
        assert exec_fn("BF.RESERVE", kbf, "0.01", "500") == "OK"
        assert exec_fn("BF.ADD", kbf, "alpha") == 1
        assert exec_fn("BF.MADD", kbf, "beta", "gamma") == [1, 1]
        manifest["bf_keys"].append(kbf)
        manifest["all_keys"].append(kbf)

        kcf = f"{prefix}:{{{t}}}:cf"
        assert exec_fn("CF.RESERVE", kcf, "500") == "OK"
        assert exec_fn("CF.ADD", kcf, "c_keep") == 1
        assert exec_fn("CF.ADDNX", kcf, "c_nx") == 1
        assert exec_fn("CF.ADDNX", kcf, "c_nx") == 0
        assert exec_fn("CF.ADD", kcf, "c_del") == 1
        assert exec_fn("CF.DEL", kcf, "c_del") == 1
        manifest["cf_keys"].append(kcf)
        manifest["all_keys"].append(kcf)

    # 6. Native HNSW Vector Sets (NoQuant & Q8) across groups 6, 7, 8 and 9, 10, 11
    for gi in (6, 7, 8):
        t = tags[gi]
        kv_nq = f"{prefix}:{{{t}}}:vec_nq"
        assert exec_fn("VADD", kv_nq, "VALUES", "3", "1.0", "0.0", "0.0", "x_axis", "NOQUANT", "SETATTR", '{"cat":"a"}') == 1
        assert exec_fn("VADD", kv_nq, "VALUES", "3", "0.9", "0.1", "0.0", "near_x", "NOQUANT", "SETATTR", '{"cat":"b"}') == 1
        assert exec_fn("VADD", kv_nq, "VALUES", "3", "0.0", "1.0", "0.0", "y_axis", "NOQUANT", "SETATTR", '{"cat":"a"}') == 1
        manifest["vec_noquant_keys"].append(kv_nq)
        manifest["all_keys"].append(kv_nq)

    for gi in (9, 10, 11):
        t = tags[gi]
        kv_q8 = f"{prefix}:{{{t}}}:vec_q8"
        assert exec_fn("VADD", kv_q8, "VALUES", "3", "1.0", "0.0", "0.0", "q_x", "Q8", "SETATTR", '{"cat":"a"}') == 1
        assert exec_fn("VADD", kv_q8, "VALUES", "3", "0.85", "0.15", "0.0", "q_near", "Q8", "SETATTR", '{"cat":"b"}') == 1
        assert exec_fn("VADD", kv_q8, "VALUES", "3", "0.0", "1.0", "0.0", "q_y", "Q8", "SETATTR", '{"cat":"a"}') == 1
        manifest["vec_q8_keys"].append(kv_q8)
        manifest["all_keys"].append(kv_q8)

    # 7. Streams with consumer groups & pending entries across groups 3, 4, 5
    for gi in (3, 4, 5):
        t = tags[gi]
        kst = f"{prefix}:{{{t}}}:stream"
        sid1 = exec_fn("XADD", kst, "*", "ev", "one")
        sid2 = exec_fn("XADD", kst, "*", "ev", "two")
        assert isinstance(sid1, bytes) and isinstance(sid2, bytes)
        assert exec_fn("XGROUP", "CREATE", kst, "cg1", "0") == "OK"
        rd = exec_fn("XREADGROUP", "GROUP", "cg1", "worker1", "COUNT", "1", "STREAMS", kst, ">")
        assert isinstance(rd, list) and len(rd) == 1, f"bad XREADGROUP: {rd!r}"
        manifest["stream_keys"].append((kst, sid1))
        manifest["all_keys"].append(kst)

    if per_group_extra:
        # Ensure every single group 0..11 has at least 3+ keys
        for gi in range(ng):
            k_extra = f"{prefix}:{{{tags[gi]}}}:pad"
            assert exec_fn("SET", k_extra, f"pad:{gi}") == "OK"
            manifest["all_keys"].append(k_extra)

    # Wait past the 150ms short member TTLs so expired members are definitely dead
    time.sleep(0.28)
    return manifest


def verify_extended_dataset(exec_fn, manifest: Dict[str, Any], check_ttls: bool = True) -> None:
    for k in manifest["cas_keys"]:
        assert exec_fn("GET", k) == b"v3", f"cas key {k} mismatch"
    for k in manifest["incr_keys"]:
        assert exec_fn("GET", k) == b"5", f"incr key {k} mismatch"
        if check_ttls:
            assert exec_fn("TTL", k) > 0, f"incr key {k} lost TTL"
    for i in range(0, len(manifest["msetex_keys"]), 2):
        k1, k2 = manifest["msetex_keys"][i], manifest["msetex_keys"][i + 1]
        assert exec_fn("GET", k1) == b"mv1"
        assert exec_fn("GET", k2) == b"mv2"
        if check_ttls:
            assert exec_fn("TTL", k1) > 0
    for k in manifest["hsetex_keys"]:
        assert exec_fn("HGET", k, "f1") == b"hv1"
        assert exec_fn("HGET", k, "f2") == b"hv2"
        if check_ttls:
            assert exec_fn("HTTL", k, "FIELDS", "1", "f1")[0] > 0
    for k in manifest["delex_kept"]:
        assert exec_fn("GET", k) == b"stay"
    for k in manifest["delex_deleted"]:
        assert exec_fn("GET", k) is None

    for kh, lv, pv in manifest["hash_ttl_keys"]:
        assert exec_fn("HGET", kh, "live_f") == lv.encode()
        assert exec_fn("HGET", kh, "persist_f") == pv.encode()
        assert exec_fn("HGET", kh, "short_f") is None, f"expired hash field resurrected on {kh}!"
        if check_ttls:
            assert exec_fn("HTTL", kh, "FIELDS", "1", "live_f")[0] > 0, f"lost HTTL on {kh}"
            assert exec_fn("HTTL", kh, "FIELDS", "1", "persist_f") == [-1]

    for ks in manifest["set_ttl_keys"]:
        assert exec_fn("SISMEMBER", ks, "s_live") == 1
        assert exec_fn("SISMEMBER", ks, "s_pers") == 1
        assert exec_fn("SISMEMBER", ks, "s_short") == 0, f"expired set member resurrected on {ks}!"
        if check_ttls:
            assert exec_fn("STTL", ks, "MEMBERS", "1", "s_live")[0] > 0, f"lost STTL on {ks}"
            assert exec_fn("STTL", ks, "MEMBERS", "1", "s_pers") == [-1]

    for kz in manifest["zset_ttl_keys"]:
        assert exec_fn("ZSCORE", kz, "z_live") == b"1.5"
        assert exec_fn("ZSCORE", kz, "z_pers") == b"2.5"
        assert exec_fn("ZSCORE", kz, "z_short") is None, f"expired zset member resurrected on {kz}!"
        if check_ttls:
            assert exec_fn("ZTTL", kz, "MEMBERS", "1", "z_live")[0] > 0, f"lost ZTTL on {kz}"
            assert exec_fn("ZTTL", kz, "MEMBERS", "1", "z_pers") == [-1]

    for kg in manifest["geo_keys"]:
        dist = float(exec_fn("GEODIST", kg, "Palermo", "Catania", "km"))
        assert 166.0 < dist < 166.5, f"bad GEODIST {dist} on {kg}"
        hashes = exec_fn("GEOHASH", kg, "Palermo", "Catania")
        assert hashes == [b"sqc8b49rny0", b"sqdtr74hyu0"], f"bad GEOHASH {hashes} on {kg}"
        found = exec_fn("GEOSEARCH", kg, "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC")
        assert found == [b"Catania", b"Palermo"], f"bad GEOSEARCH {found} on {kg}"

    for kj, expected_score in manifest["json_keys"]:
        assert exec_fn("TYPE", kj) == "ReJSON-RL"
        assert exec_fn("JSON.GET", kj, "$.score") == f"[{expected_score}]".encode(), f"bad JSON.GET score on {kj}"
        assert exec_fn("JSON.GET", kj, "$.tags") == b'[["a","b","c"]]', f"bad JSON.GET tags on {kj}"
        assert exec_fn("JSON.OBJKEYS", kj, "$") == [[b"user", b"score", b"tags"]], f"bad JSON.OBJKEYS on {kj}"

    for kbf in manifest["bf_keys"]:
        assert exec_fn("BF.EXISTS", kbf, "alpha") == 1
        assert exec_fn("BF.EXISTS", kbf, "beta") == 1
        assert exec_fn("BF.EXISTS", kbf, "gamma") == 1
        assert exec_fn("BF.EXISTS", kbf, "never_added_xyz") == 0

    for kcf in manifest["cf_keys"]:
        assert exec_fn("CF.EXISTS", kcf, "c_keep") == 1
        assert exec_fn("CF.EXISTS", kcf, "c_nx") == 1
        assert exec_fn("CF.EXISTS", kcf, "c_del") == 0, f"deleted cuckoo item resurrected on {kcf}"

    for kv in manifest["vec_noquant_keys"]:
        assert exec_fn("VCARD", kv) == 3
        assert exec_fn("VDIM", kv) == 3
        ws = exec_fn("VSIM", kv, "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2", "WITHSCORES")
        assert isinstance(ws, list) and len(ws) == 4, f"bad VSIM WITHSCORES on {kv}: {ws!r}"
        assert ws[0] == b"x_axis" and ws[2] == b"near_x", f"bad VSIM order on {kv}: {ws!r}"
        assert float(ws[1]) >= float(ws[3]) > 0.8, f"bad VSIM scores on {kv}: {ws!r}"
        flt = exec_fn("VSIM", kv, "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2", "FILTER", '.cat == "a"')
        assert flt == [b"x_axis", b"y_axis"], f"bad VSIM FILTER on {kv}: {flt!r}"

    for kv in manifest["vec_q8_keys"]:
        assert exec_fn("VCARD", kv) == 3
        assert exec_fn("VDIM", kv) == 3
        ws = exec_fn("VSIM", kv, "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2", "WITHSCORES")
        assert isinstance(ws, list) and len(ws) == 4, f"bad Q8 VSIM WITHSCORES on {kv}: {ws!r}"
        assert ws[0] == b"q_x" and ws[2] == b"q_near", f"bad Q8 VSIM order on {kv}: {ws!r}"
        assert float(ws[1]) >= float(ws[3]) > 0.75, f"bad Q8 VSIM scores on {kv}: {ws!r}"
        flt = exec_fn("VSIM", kv, "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2", "FILTER", '.cat == "a"')
        assert flt == [b"q_x", b"q_y"], f"bad Q8 VSIM FILTER on {kv}: {flt!r}"

    for kst, sid1 in manifest["stream_keys"]:
        assert exec_fn("XLEN", kst) == 2
        xp = exec_fn("XPENDING", kst, "cg1")
        assert isinstance(xp, list) and len(xp) == 4, f"bad XPENDING on {kst}: {xp!r}"
        assert xp[0] == 1, f"expected 1 pending entry on {kst}, got {xp!r}"
        assert xp[1] == sid1 and xp[2] == sid1, f"bad XPENDING range on {kst}: {xp!r}"


# ---------------------------------------------------------------------------
# SECTION 1: Multi-Core Parity (1-pod 1C vs 1-pod 4C)
# ---------------------------------------------------------------------------

def test_section_1_multicore_parity(bin_path: str) -> None:
    print("\n==> [1/6] Multi-Core Parity (1-pod 1C vs 1-pod 4C)...", flush=True)
    sa1 = StandaloneServer(bin_path, port=31010, metrics_port=31020, cores=1, groups=12, label="s1-1c")
    sa4 = StandaloneServer(bin_path, port=31030, metrics_port=31040, cores=4, groups=12, label="s1-4c")
    try:
        sa1.start()
        sa4.start()
        c1 = sa1.client()
        c4 = sa4.client()
        try:
            slot_map = parse_cluster_slots(c4.cmd("CLUSTER", "SLOTS"))
            assert len(slot_map) == 12, f"expected 12 groups, got {len(slot_map)}"

            # Cross-check our local CRC16 slot calc against live CLUSTER KEYSLOT
            for sample_k in ("seed:0", "alpha:1", "obs:99", "{tag0}:x"):
                assert c4.cmd("CLUSTER", "KEYSLOT", sample_k) == redis_hash_slot(sample_k)

            # --- 1a. Seed 64+ keys spanning ALL 4 cores + Merged Telemetry (1C vs 4C) ---
            assert c1.cmd("HOTKEYS", "SAMPLE", "0") == "OK"
            assert c4.cmd("HOTKEYS", "SAMPLE", "0") == "OK"
            assert c1.cmd("HOTKEYS", "RESET") == "OK"
            assert c4.cmd("HOTKEYS", "RESET") == "OK"

            # 64 keys across 4 prefixes (16 per prefix, 4 per core per prefix)
            prefixes = ["alpha", "beta", "gamma", "delta"]
            seeded_keys: List[str] = []
            core_counts = {0: 0, 1: 0, 2: 0, 3: 0}
            for pfx in prefixes:
                p_keys, p_by_core = find_keys_spanning_cores(pfx, num_cores=4, per_core=4, slot_map=slot_map)
                for core_id, ks in p_by_core.items():
                    core_counts[core_id] += len(ks)
                for idx, k in enumerate(p_keys):
                    val = f"val-{pfx}-{idx}"
                    assert c1.cmd("SET", k, val) == "OK"
                    assert c4.cmd("SET", k, val) == "OK"
                    seeded_keys.append(k)

            assert len(seeded_keys) == 64
            assert all(cnt == 16 for cnt in core_counts.values()), f"keys did not span all 4 cores evenly: {core_counts}"
            assert c1.cmd("DBSIZE") == 64 and c4.cmd("DBSIZE") == 64

            # Add 4 big keys (one on each core!) with distinct large sizes
            big_keys, big_by_core = find_keys_spanning_cores("bigpayload", num_cores=4, per_core=1, slot_map=slot_map)
            big_sizes = [24576, 18432, 14336, 10240]
            for core_i in range(4):
                bk = big_by_core[core_i][0]
                payload = ("B" * big_sizes[core_i]).encode()
                assert c1.cmd("SET", bk, payload) == "OK"
                assert c4.cmd("SET", bk, payload) == "OK"

            assert c1.cmd("DBSIZE") == 68 and c4.cmd("DBSIZE") == 68

            # Hit 8 hot keys (2 per core!) with distinct deterministic counts
            hot_keys, hot_by_core = find_keys_spanning_cores("hot", num_cores=4, per_core=2, slot_map=slot_map)
            hot_plan = []
            hit_val = 200
            for i in range(2):
                for core_i in range(4):
                    hk = hot_by_core[core_i][i]
                    hot_plan.append((hk, core_i, hit_val))
                    hit_val -= 20  # 200, 180, 160, 140, 120, 100, 80, 60

            for hk, _ci, _cnt in hot_plan:
                assert c1.cmd("SET", hk, "hotval") == "OK"
                assert c4.cmd("SET", hk, "hotval") == "OK"
            for hk, _ci, cnt in hot_plan:
                for _ in range(cnt):
                    assert c1.cmd("GET", hk) == b"hotval"
                    assert c4.cmd("GET", hk) == b"hotval"

            # Verify HOTKEYS TOP 10 matches across 1C and 4C and spans all 4 cores
            hk1 = c1.cmd("HOTKEYS", "TOP", "10")
            hk4 = c4.cmd("HOTKEYS", "TOP", "10")
            assert isinstance(hk1, list) and isinstance(hk4, list), f"bad HOTKEYS replies: {hk1!r}, {hk4!r}"
            hk1_map = {hk1[i].decode(): hk1[i + 1] for i in range(0, len(hk1), 2)}
            hk4_map = {hk4[i].decode(): hk4[i + 1] for i in range(0, len(hk4), 2)}
            hot_cores_in_4c = set()
            for hk, core_i, cnt in hot_plan:
                assert hk in hk1_map, f"1C HOTKEYS missing {hk}: {hk1_map}"
                assert hk in hk4_map, f"4C HOTKEYS missing {hk} (core {core_i}): {hk4_map}"
                assert hk4_map[hk] >= cnt, f"4C HOTKEYS count too low for {hk}: {hk4_map[hk]} < {cnt}"
                assert hk1_map[hk] == hk4_map[hk], f"1C vs 4C HOTKEYS count mismatch for {hk}: 1C={hk1_map[hk]} 4C={hk4_map[hk]}"
                hot_cores_in_4c.add(core_i)
            assert hot_cores_in_4c == {0, 1, 2, 3}

            # Verify MEMORY PREFIXES matches 1C totals on 4C across all 4 cores
            mp1 = c1.cmd("MEMORY", "PREFIXES")
            mp4 = c4.cmd("MEMORY", "PREFIXES")
            mp1_map = {row[0].decode(): (row[1], row[2]) for row in mp1}
            mp4_map = {row[0].decode(): (row[1], row[2]) for row in mp4}
            for pfx in prefixes + ["bigpayload", "hot"]:
                assert pfx in mp1_map and pfx in mp4_map, f"prefix {pfx} missing: 1C={mp1_map} 4C={mp4_map}"
                assert mp1_map[pfx] == mp4_map[pfx], f"MEMORY PREFIXES mismatch for {pfx}: 1C={mp1_map[pfx]} 4C={mp4_map[pfx]}"

            # Verify MEMORY BIGKEYS matches 1C on 4C and includes all 4 big keys across all 4 cores
            mb1 = c1.cmd("MEMORY", "BIGKEYS", "10")
            mb4 = c4.cmd("MEMORY", "BIGKEYS", "10")
            mb1_map = {row[0].decode(): (row[1], row[2]) for row in mb1}
            mb4_map = {row[0].decode(): (row[1], row[2]) for row in mb4}
            for bk in big_keys:
                assert bk in mb1_map and bk in mb4_map, f"bigkey {bk} missing: 1C={mb1_map} 4C={mb4_map}"
                assert mb1_map[bk] == mb4_map[bk], f"MEMORY BIGKEYS mismatch for {bk}: 1C={mb1_map[bk]} 4C={mb4_map[bk]}"
            print("  [ok] 64+ keys across 4 cores + Merged Telemetry (HOTKEYS/MEMORY PREFIXES/BIGKEYS) 1C == 4C", flush=True)

            # --- 1b. FUNCTION LOAD / FUNCTION LIST / FCALL / FCALL_RO on 1C & 4C ---
            lib_src = (
                "#!lua name=mylib\n"
                "redis.register_function('my_inc', function(keys, args)\n"
                "  return redis.call('INCRBY', keys[1], tonumber(args[1]))\n"
                "end)\n"
                "redis.register_function{\n"
                "  function_name='my_get',\n"
                "  callback=function(keys, args)\n"
                "    return redis.call('GET', keys[1])\n"
                "  end,\n"
                "  flags={'no-writes'}\n"
                "}\n"
            )
            fn_keys, _ = find_keys_spanning_cores("fnk", num_cores=4, per_core=1, slot_map=slot_map)
            for label_c, cli in (("1C", c1), ("4C", c4)):
                assert cli.cmd("FUNCTION", "LOAD", lib_src) == b"mylib", f"{label_c} FUNCTION LOAD failed"
                flist = cli.cmd("FUNCTION", "LIST")
                assert isinstance(flist, list) and len(flist) == 1, f"{label_c} FUNCTION LIST bad: {flist!r}"
                # Parse RESP2 flat alternating map [b'library_name', b'mylib', ...]
                lib_entry = flist[0]
                if isinstance(lib_entry, list):
                    lib_dict = {lib_entry[i].decode(): lib_entry[i + 1] for i in range(0, len(lib_entry), 2)}
                else:
                    lib_dict = lib_entry
                assert lib_dict["library_name"] == b"mylib", f"{label_c} bad library_name: {lib_dict}"
                fn_names = set()
                for f_item in lib_dict["functions"]:
                    fd = {f_item[i].decode(): f_item[i + 1] for i in range(0, len(f_item), 2)} if isinstance(f_item, list) else f_item
                    fn_names.add(fd["name"].decode())
                    if fd["name"] == b"my_get":
                        assert b"no-writes" in fd["flags"], f"{label_c} my_get missing no-writes flag: {fd}"
                assert fn_names == {"my_inc", "my_get"}, f"{label_c} missing functions: {fn_names}"

                for fk in fn_keys:
                    assert cli.cmd("FCALL", "my_inc", "1", fk, "5") == 5, f"{label_c} FCALL my_inc failed on {fk}"
                    assert cli.cmd("FCALL", "my_inc", "1", fk, "7") == 12
                    assert cli.cmd("FCALL_RO", "my_get", "1", fk) == b"12", f"{label_c} FCALL_RO my_get failed on {fk}"
                    ro_rej = cli.cmd("FCALL_RO", "my_inc", "1", fk, "1")
                    assert is_err(ro_rej), f"{label_c} FCALL_RO my_inc MUST be rejected, got: {ro_rej!r}"
                    assert cli.cmd("GET", fk) == b"12", f"{label_c} rejected FCALL_RO mutated key {fk}!"
            print("  [ok] FUNCTION LOAD / LIST / FCALL / FCALL_RO (no-writes enforced) on 1C & 4C", flush=True)

            # --- 1c. CLIENT TRACKING (4C cross-core: 32 keys + NOLOOP) ---
            trk_keys, trk_by_core = find_keys_spanning_cores("trk", num_cores=4, per_core=8, slot_map=slot_map)
            assert len(trk_keys) == 32 and all(len(v) == 8 for v in trk_by_core.values())
            for k in trk_keys:
                assert c4.cmd("SET", k, "init") == "OK"

            c_trk = sa4.client()
            try:
                hello = c_trk.cmd("HELLO", "3")
                assert isinstance(hello, dict) or isinstance(hello, list), f"HELLO 3 failed: {hello!r}"
                assert c_trk.cmd("CLIENT", "TRACKING", "ON") == "OK"
                for k in trk_keys:
                    assert c_trk.cmd("GET", k) == b"init"

                # Mutate all 32 keys from second connection c4
                for k in trk_keys:
                    assert c4.cmd("SET", k, "mutated") == "OK"

                pushes = read_pushes(c_trk, 32, timeout=8.0)
                invalidated: Set[str] = set()
                for p in pushes:
                    assert isinstance(p, tuple) and p[0] == "PUSH", f"expected RESP3 PUSH, got {p!r}"
                    assert p[1][0] == b"invalidate", f"expected invalidate push, got {p!r}"
                    for kb in p[1][1]:
                        invalidated.add(kb.decode())
                assert invalidated == set(trk_keys), (
                    f"missing invalidations: got {len(invalidated)}/32, missing={set(trk_keys) - invalidated}"
                )
                assert_no_extra_push(c_trk, wait_s=0.2)
            finally:
                c_trk.close()

            # Verify NOLOOP suppresses self-invalidation across all 4 cores
            c_nl = sa4.client()
            try:
                c_nl.cmd("HELLO", "3")
                assert c_nl.cmd("CLIENT", "TRACKING", "ON", "NOLOOP") == "OK"
                nl_keys = [trk_by_core[ci][0] for ci in range(4)]
                for k in nl_keys:
                    assert c_nl.cmd("GET", k) == b"mutated"
                # Self-mutate from c_nl -> MUST NOT receive invalidation!
                for k in nl_keys:
                    assert c_nl.cmd("SET", k, "self_write") == "OK"
                assert c_nl.cmd("PING") == "PONG"
                assert_no_extra_push(c_nl, wait_s=0.25)

                # Re-read then mutate from OTHER connection c4 -> MUST receive all 4 invalidations!
                for k in nl_keys:
                    assert c_nl.cmd("GET", k) == b"self_write"
                for k in nl_keys:
                    assert c4.cmd("SET", k, "other_write") == "OK"
                nl_pushes = read_pushes(c_nl, 4, timeout=5.0)
                nl_inv = {kb.decode() for p in nl_pushes for kb in p[1][1]}
                assert nl_inv == set(nl_keys), f"NOLOOP external invalidation mismatch: {nl_inv} vs {set(nl_keys)}"
            finally:
                c_nl.close()
            print("  [ok] CLIENT TRACKING (4C cross-core 32/32 invalidations + NOLOOP suppression)", flush=True)

            # --- 1d. OBSERVE / UNOBSERVE (4C cross-core single/multi/prefix + 500-cycle leak check) ---
            obs_single, obs_s_cores = find_keys_spanning_cores("obss", num_cores=4, per_core=1, slot_map=slot_map)
            obs_multi, _ = find_keys_spanning_cores("obsm", num_cores=4, per_core=1, slot_map=slot_map)
            obs_pref, _ = find_keys_spanning_cores("obs", num_cores=4, per_core=2, slot_map=slot_map)
            c_obs = sa4.client()
            try:
                c_obs.cmd("HELLO", "3")
                # Single-key OBSERVE across all 4 cores
                for k in obs_single:
                    cnt = c_obs.cmd("OBSERVE", k)
                    assert isinstance(cnt, int) and cnt >= 1, f"OBSERVE {k} failed: {cnt!r}"
                for k in obs_single:
                    assert c4.cmd("SET", k, f"sv:{k}") == "OK"
                ps_single = read_pushes(c_obs, 4, timeout=5.0)
                got_single = {p[1][2].decode(): p[1][3].decode() for p in ps_single if p[0] == "PUSH" and p[1][0] == b"observe"}
                assert got_single == {k: f"sv:{k}" for k in obs_single}, f"single OBSERVE mismatch: {got_single}"

                # UNOBSERVE one key -> verify silence
                assert c_obs.cmd("UNOBSERVE", obs_single[0]) == 1
                assert c4.cmd("SET", obs_single[0], "silent") == "OK"
                assert c_obs.cmd("UNOBSERVE", "ALL") == 3
                assert_no_extra_push(c_obs, wait_s=0.2)

                # Multi-key OBSERVE k1 k2 k3 k4 spanning all 4 cores
                assert c_obs.cmd("OBSERVE", *obs_multi) == 4
                for k in obs_multi:
                    assert c4.cmd("SET", k, f"mv:{k}") == "OK"
                ps_multi = read_pushes(c_obs, 4, timeout=5.0)
                got_multi = {p[1][2].decode(): p[1][3].decode() for p in ps_multi if p[0] == "PUSH" and p[1][0] == b"observe"}
                assert got_multi == {k: f"mv:{k}" for k in obs_multi}, f"multi OBSERVE mismatch: {got_multi}"
                assert c_obs.cmd("UNOBSERVE", "ALL") == 4

                # OBSERVE PREFIX obs: across 4 cores (8 keys, 2 per core)
                assert c_obs.cmd("OBSERVE", "PREFIX", "obs:") == 1
                for k in obs_pref:
                    assert c4.cmd("SET", k, f"pv:{k}") == "OK"
                ps_pref = read_pushes(c_obs, len(obs_pref), timeout=6.0)
                got_pref = {p[1][2].decode(): p[1][3].decode() for p in ps_pref if p[0] == "PUSH" and p[1][0] == b"observe"}
                assert got_pref == {k: f"pv:{k}" for k in obs_pref}, f"OBSERVE PREFIX mismatch: {got_pref}"

                assert c_obs.cmd("UNOBSERVE", "PREFIX", "obs:") == 1
                assert c4.cmd("SET", obs_pref[0], "after_unobs") == "OK"
                assert_no_extra_push(c_obs, wait_s=0.2)
            finally:
                c_obs.close()

            # 500 connect -> OBSERVE -> disconnect cycles (leak / cap exhaustion test)
            for i in range(500):
                cl = sa4.client()
                try:
                    r1 = cl.cmd("OBSERVE", f"leak:k:{i}")
                    assert isinstance(r1, int) and r1 == 1, f"leak cycle {i} OBSERVE key failed: {r1!r}"
                    r2 = cl.cmd("OBSERVE", "PREFIX", f"leakp:{i}:")
                    assert isinstance(r2, int) and r2 == 2, f"leak cycle {i} OBSERVE prefix failed: {r2!r}"
                finally:
                    cl.close()

            # Verify new observers still register cleanly and receive live pushes across all 4 cores
            c_post = sa4.client()
            try:
                c_post.cmd("HELLO", "3")
                assert c_post.cmd("OBSERVE", *obs_single) == 4
                for k in obs_single:
                    assert c4.cmd("SET", k, f"postleak:{k}") == "OK"
                ps_post = read_pushes(c_post, 4, timeout=5.0)
                got_post = {p[1][2].decode(): p[1][3].decode() for p in ps_post if p[0] == "PUSH" and p[1][0] == b"observe"}
                assert got_post == {k: f"postleak:{k}" for k in obs_single}, f"post-500-cycle OBSERVE failed: {got_post}"
            finally:
                c_post.close()
            print("  [ok] OBSERVE / UNOBSERVE (single, multi, PREFIX across 4C + 500 connect/disconnect leak check)", flush=True)

            # --- 1e. notify-keyspace-events (4C cross-core, 32 keys, exactly once each!) ---
            assert c4.cmd("CONFIG", "SET", "notify-keyspace-events", "KEA") == "OK"
            assert c4.cmd("CONFIG", "GET", "notify-keyspace-events") == [b"notify-keyspace-events", b"KEA"]
            kse_keys, kse_by_core = find_keys_spanning_cores("kse", num_cores=4, per_core=8, slot_map=slot_map)
            assert len(kse_keys) == 32 and all(len(v) == 8 for v in kse_by_core.values())

            c_kse = sa4.client()
            try:
                sub_ack = c_kse.cmd("PSUBSCRIBE", "__keyspace@0__:kse:*")
                assert isinstance(sub_ack, list) and sub_ack[0] == b"psubscribe" and sub_ack[2] == 1, f"bad PSUBSCRIBE: {sub_ack!r}"

                for k in kse_keys:
                    assert c4.cmd("SET", k, "v") == "OK"

                events = read_pushes(c_kse, 32, timeout=8.0)
                seen_channels: List[str] = []
                for ev in events:
                    if isinstance(ev, tuple) and ev[0] == "PUSH":
                        ev = ev[1]
                    assert isinstance(ev, list) and len(ev) == 4 and ev[0] == b"pmessage", f"bad KSE event: {ev!r}"
                    assert ev[1] == b"__keyspace@0__:kse:*", f"bad KSE pattern: {ev!r}"
                    assert ev[3] == b"set", f"expected 'set' event, got {ev!r}"
                    seen_channels.append(ev[2].decode())

                expected_channels = [f"__keyspace@0__:{k}" for k in kse_keys]
                assert len(seen_channels) == 32
                assert len(set(seen_channels)) == 32, f"duplicate KSE events received: {len(seen_channels) - len(set(seen_channels))} dups"
                assert set(seen_channels) == set(expected_channels), (
                    f"KSE channel mismatch: missing={set(expected_channels) - set(seen_channels)}"
                )
                # Ensure NO duplicate extra events arrive
                assert_no_extra_push(c_kse, wait_s=0.35)
            finally:
                c_kse.close()
            print("  [ok] notify-keyspace-events (4C cross-core 32/32 events received exactly once)", flush=True)
        finally:
            c1.close()
            c4.close()
    except Exception:
        print(sa1.tail_log(30), file=sys.stderr)
        print(sa4.tail_log(30), file=sys.stderr)
        raise
    finally:
        sa1.cleanup()
        sa4.cleanup()


# ---------------------------------------------------------------------------
# SECTION 2: Exact Shard/Slot/Pod Placement & Replica Convergence
#            (3-Pod RF=3, both `moved` and `proxy` modes, 2 cores)
# ---------------------------------------------------------------------------

def _run_placement_mode(bin_path: str, mode: str, base_c: int, base_cl: int, base_m: int) -> None:
    proxy_mode = mode == "proxy"
    cl = ClusterHarness(
        bin_path,
        num_slots_pods=3,
        base_client_port=base_c,
        base_cluster_port=base_cl,
        base_metrics_port=base_m,
        cores=2,
        groups=12,
        rf=3,
        durability="quorum-durable",
        proxy_mode=proxy_mode,
        label=f"s2-{mode}",
    )
    try:
        for nid in range(3):
            cl.start_pod(nid, peer_ids=[0, 1, 2], join=False)
        cl.wait_ready([0, 1, 2], timeout=35.0)
        # On slow 2-vCPU CI runners, 2 pods may temporarily form quorum before the 3rd finishes
        # opening its WAL; wait briefly for automatic `rx_cluster_rebalance_primaries` to spread
        # primaries across all 3 pods.
        dl_bal = time.monotonic() + 12.0
        slot_map = cl.cluster_slots(0)
        prim_pods = {cl.nid_by_port(g["primary_port"]) for g in slot_map}
        while (len(slot_map) != 12 or prim_pods != {0, 1, 2}) and time.monotonic() < dl_bal:
            time.sleep(0.25)
            slot_map = cl.cluster_slots(0)
            prim_pods = {cl.nid_by_port(g["primary_port"]) for g in slot_map}
        assert len(slot_map) == 12, f"expected 12 groups, got {len(slot_map)}"
        assert prim_pods == {0, 1, 2}, f"primaries not spread across all 3 pods: {prim_pods}"

        def exec_fn(*args: Any) -> Any:
            if proxy_mode:
                dl = time.monotonic() + 5.0
                while True:
                    r = cl.cmd_on(0, *args)
                    if isinstance(r, tuple) and len(r) == 2 and r[0] == "ERR" and "TRYAGAIN" in str(r[1]):
                        if time.monotonic() < dl:
                            time.sleep(0.05)
                            continue
                    return r
            return cl.exec_redir([0, 1, 2], *args)

        manifest = seed_extended_dataset(exec_fn, slot_map, prefix=f"p2{mode}", per_group_extra=True)
        assert len(manifest["all_keys"]) >= 36, f"expected 36+ keys, got {len(manifest['all_keys'])}"

        # Verify keys cover ALL 12 groups & ALL 3 primary pods
        covered_groups = set()
        covered_pods = set()
        for k in manifest["all_keys"]:
            sl = cl.cmd_on(0, "CLUSTER", "KEYSLOT", k)
            assert sl == redis_hash_slot(k), f"KEYSLOT mismatch for {k}"
            g = group_for_slot(slot_map, sl)
            covered_groups.add(g["group_idx"])
            covered_pods.add(cl.nid_by_port(g["primary_port"]))
        assert covered_groups == set(range(12)), f"did not cover all 12 groups: {covered_groups}"
        assert covered_pods == {0, 1, 2}, f"did not cover all 3 pods: {covered_pods}"

        if not proxy_mode:
            # MOVED mode: test non-owner pods return exact -MOVED <slot> 127.0.0.1:<expected_primary_port>
            # and exact primary pod succeeds directly across all 8 killer-feature types!
            probe_cmds = [
                ("GET", manifest["cas_keys"]),
                ("HGET", [(k, "live_f") for k, _, _ in manifest["hash_ttl_keys"]]),
                ("SISMEMBER", [(k, "s_live") for k in manifest["set_ttl_keys"]]),
                ("ZSCORE", [(k, "z_live") for k in manifest["zset_ttl_keys"]]),
                ("GEODIST", [(k, "Palermo", "Catania", "km") for k in manifest["geo_keys"]]),
                ("JSON.GET", [(k, "$.score") for k, _ in manifest["json_keys"]]),
                ("BF.EXISTS", [(k, "alpha") for k in manifest["bf_keys"]]),
                ("CF.EXISTS", [(k, "c_keep") for k in manifest["cf_keys"]]),
                ("VCARD", manifest["vec_noquant_keys"] + manifest["vec_q8_keys"]),
                ("XLEN", [k for k, _ in manifest["stream_keys"]]),
            ]
            slot_map = cl.cluster_slots(0)
            for verb, items in probe_cmds:
                for item in items:
                    if isinstance(item, tuple):
                        key = item[0]
                        cmd = (verb, *item)
                    else:
                        key = item
                        cmd = (verb, item)
                    sl = cl.cmd_on(0, "CLUSTER", "KEYSLOT", key)
                    for attempt in range(4):
                        expected_port = group_for_slot(slot_map, sl)["primary_port"]
                        owner_nid = cl.nid_by_port(expected_port)
                        view_shifted = False
                        for nid in range(3):
                            rep = cl.cmd_on(nid, *cmd)
                            if nid == owner_nid:
                                if is_err(rep) and (rep[1].startswith("MOVED ") or "TRYAGAIN" in rep[1]) and attempt < 3:
                                    view_shifted = True
                                    break
                                assert not is_err(rep), f"MOVED mode: owner pod {owner_nid} returned error for {cmd}: {rep!r}"
                            else:
                                expected_err = f"MOVED {sl} 127.0.0.1:{expected_port}"
                                if is_err(rep) and (rep[1].startswith("MOVED ") or "TRYAGAIN" in rep[1]) and rep[1] != expected_err and attempt < 3:
                                    view_shifted = True
                                    break
                                assert is_err(rep) and rep[1] == expected_err, (
                                    f"MOVED mode: non-owner pod {nid} for {cmd} expected {expected_err!r}, got {rep!r}"
                                )
                        if not view_shifted:
                            break
                        time.sleep(0.15)
                        slot_map = cl.cluster_slots(0)
            # Full semantic verification routed to primaries
            verify_extended_dataset(exec_fn, manifest, check_ttls=True)

            # Verify replica convergence: DBSIZE on all 3 pods matches len(all_keys)
            expected_n = len(manifest["all_keys"])
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                sizes = [cl.cmd_on(nid, "DBSIZE") for nid in range(3)]
                if all(s == expected_n for s in sizes):
                    break
                time.sleep(0.1)
            sizes = [cl.cmd_on(nid, "DBSIZE") for nid in range(3)]
            assert all(s == expected_n for s in sizes), f"replica DBSIZE mismatch: {sizes} vs expected {expected_n}"
            print(f"  [ok] moved mode: exact -MOVED & direct primary hits across 12 groups / 3 pods / 8 types (DBSIZE={expected_n}x3)", flush=True)
        else:
            # PROXY mode: querying ANY pod (0, 1, 2) transparently returns the exact same data!
            def _proxy_cmd(target_nid: int, *a: Any) -> Any:
                dl = time.monotonic() + 5.0
                while True:
                    r = cl.cmd_on(target_nid, *a)
                    if is_err(r) and "TRYAGAIN" in r[1] and time.monotonic() < dl:
                        time.sleep(0.05)
                        continue
                    return r

            for nid in range(3):
                verify_extended_dataset(lambda *a, _n=nid: _proxy_cmd(_n, *a), manifest, check_ttls=True)

            # SCAN on pod 0 must return 100% of keys across all 3 pods!
            seen: Set[str] = set()
            cursor: Any = b"0"
            c0 = cl.client(0)
            try:
                for _ in range(300):
                    res = c0.cmd("SCAN", cursor, "COUNT", "25")
                    assert isinstance(res, list) and len(res) == 2, f"bad proxy SCAN reply: {res!r}"
                    cursor = res[0]
                    for kb in res[1]:
                        seen.add(kb.decode())
                    if cursor == b"0":
                        break
                else:
                    raise AssertionError(f"proxy SCAN did not terminate within 300 iterations; seen={len(seen)}")
            finally:
                c0.close()
            expected_set = set(manifest["all_keys"])
            assert seen == expected_set, (
                f"proxy SCAN missed keys: got {len(seen)}/{len(expected_set)}, "
                f"missing={sorted(expected_set - seen)[:10]}, extra={sorted(seen - expected_set)[:10]}"
            )
            print(f"  [ok] proxy mode: transparent read/query on ALL 3 pods + SCAN on pod 0 returned {len(seen)}/{len(expected_set)} keys", flush=True)

        # Cluster CLIENT TRACKING & Cluster OBSERVE on primary pod for keys across all 3 pods!
        for target_nid in range(3):
            # Pick a key whose primary is target_nid
            prim_groups = [g["group_idx"] for g in slot_map if cl.nid_by_port(g["primary_port"]) == target_nid]
            assert prim_groups, f"no primary groups on pod {target_nid}"
            k_trk, _ = find_key_in_group(f"cltrk-{mode}-p{target_nid}", prim_groups[0], slot_map)
            k_obs, _ = find_key_in_group(f"clobs-{mode}-p{target_nid}", prim_groups[0], slot_map)
            assert cl.cmd_on(target_nid, "SET", k_trk, "t0") == "OK"
            assert cl.cmd_on(target_nid, "SET", k_obs, "o0") == "OK"

            # Cluster CLIENT TRACKING on primary pod
            ct = cl.client(target_nid)
            try:
                ct.cmd("HELLO", "3")
                assert ct.cmd("CLIENT", "TRACKING", "ON") == "OK"
                assert ct.cmd("GET", k_trk) == b"t0"
                # Mutate from another connection (and in proxy mode mutate via a different pod!)
                writer_nid = (target_nid + 1) % 3 if proxy_mode else target_nid
                assert cl.cmd_on(writer_nid, "SET", k_trk, "t1") == "OK"
                inv = ct.read_reply(timeout=5.0)
                assert isinstance(inv, tuple) and inv[0] == "PUSH" and inv[1][0] == b"invalidate" and k_trk.encode() in inv[1][1], (
                    f"cluster CLIENT TRACKING ({mode}, pod {target_nid}) bad push: {inv!r}"
                )
            finally:
                ct.close()

            # Cluster OBSERVE on primary pod
            co = cl.client(target_nid)
            try:
                co.cmd("HELLO", "3")
                assert co.cmd("OBSERVE", k_obs) == 1
                writer_nid = (target_nid + 1) % 3 if proxy_mode else target_nid
                assert cl.cmd_on(writer_nid, "SET", k_obs, "o1") == "OK"
                obp = co.read_reply(timeout=5.0)
                assert (
                    isinstance(obp, tuple)
                    and obp[0] == "PUSH"
                    and obp[1][0] == b"observe"
                    and obp[1][2] == k_obs.encode()
                    and obp[1][3] == b"o1"
                ), f"cluster OBSERVE ({mode}, pod {target_nid}) bad push: {obp!r}"
            finally:
                co.close()
        print(f"  [ok] {mode} mode: cluster CLIENT TRACKING & cluster OBSERVE pushes verified on all 3 primary pods", flush=True)
    except Exception:
        print(cl.tail_logs(), file=sys.stderr)
        raise
    finally:
        cl.cleanup()


def test_section_2_placement_and_convergence(bin_path: str) -> None:
    print("\n==> [2/6] Exact Shard/Slot/Pod Placement & Replica Convergence (3-Pod RF=3, moved & proxy, 2C)...", flush=True)
    _run_placement_mode(bin_path, "moved", base_c=31100, base_cl=31110, base_m=31160)
    _run_placement_mode(bin_path, "proxy", base_c=31200, base_cl=31210, base_m=31260)


# ---------------------------------------------------------------------------
# SECTION 3: Full Serialization Matrix
#            (WAL + Checkpoint + DUMP/RESTORE + BGSAVE RDB/RDBLOAD on 1C, 4C & 3-Pod 2C)
# ---------------------------------------------------------------------------

def _verify_dump_restore_all_types(exec_fn, manifest: Dict[str, Any]) -> None:
    """Tests DUMP -> RESTORE for every extended type (preserving TYPE, content, VSIM, BF/CF, JSON,
    Geo, Stream cgroup+pending, and live member TTLs without resurrecting expired members).
    Restored keys share the source key's hash tag so cluster mode maps them to the same slot!
    """
    sample_keys = [
        manifest["json_keys"][0][0],
        manifest["bf_keys"][0],
        manifest["cf_keys"][0],
        manifest["vec_noquant_keys"][0],
        manifest["vec_q8_keys"][0],
        manifest["geo_keys"][0],
        manifest["stream_keys"][0][0],
        manifest["hash_ttl_keys"][0][0],
        manifest["set_ttl_keys"][0],
        manifest["zset_ttl_keys"][0],
    ]
    restored_keys: List[str] = []
    for src_k in sample_keys:
        dst_k = f"{src_k}:restored"
        src_type = exec_fn("TYPE", src_k)
        dump_bytes = exec_fn("DUMP", src_k)
        assert isinstance(dump_bytes, bytes) and len(dump_bytes) > 10, f"bad DUMP for {src_k}: {dump_bytes!r}"
        assert exec_fn("RESTORE", dst_k, "0", dump_bytes) == "OK", f"RESTORE failed for {dst_k}"
        assert exec_fn("TYPE", dst_k) == src_type, f"TYPE mismatch after RESTORE for {dst_k}: {exec_fn('TYPE', dst_k)} != {src_type}"
        restored_keys.append(dst_k)

    # Check content & semantics of every restored key
    kj, exp_score = manifest["json_keys"][0]
    assert exec_fn("JSON.GET", f"{kj}:restored", "$.score") == f"[{exp_score}]".encode()
    assert exec_fn("JSON.OBJKEYS", f"{kj}:restored", "$") == [[b"user", b"score", b"tags"]]

    kbf = manifest["bf_keys"][0]
    assert exec_fn("BF.EXISTS", f"{kbf}:restored", "alpha") == 1
    assert exec_fn("BF.EXISTS", f"{kbf}:restored", "gamma") == 1
    assert exec_fn("BF.EXISTS", f"{kbf}:restored", "never_added_xyz") == 0

    kcf = manifest["cf_keys"][0]
    assert exec_fn("CF.EXISTS", f"{kcf}:restored", "c_keep") == 1
    assert exec_fn("CF.EXISTS", f"{kcf}:restored", "c_nx") == 1
    assert exec_fn("CF.EXISTS", f"{kcf}:restored", "c_del") == 0

    kvn = manifest["vec_noquant_keys"][0]
    assert exec_fn("VCARD", f"{kvn}:restored") == 3
    assert exec_fn("VDIM", f"{kvn}:restored") == 3
    assert exec_fn("VSIM", f"{kvn}:restored", "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2") == [b"x_axis", b"near_x"]
    assert exec_fn("VSIM", f"{kvn}:restored", "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2", "FILTER", '.cat == "a"') == [b"x_axis", b"y_axis"]

    kvq = manifest["vec_q8_keys"][0]
    assert exec_fn("VCARD", f"{kvq}:restored") == 3
    assert exec_fn("VDIM", f"{kvq}:restored") == 3
    assert exec_fn("VSIM", f"{kvq}:restored", "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2") == [b"q_x", b"q_near"]
    assert exec_fn("VSIM", f"{kvq}:restored", "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2", "FILTER", '.cat == "a"') == [b"q_x", b"q_y"]

    kg = manifest["geo_keys"][0]
    assert exec_fn("GEOSEARCH", f"{kg}:restored", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC") == [b"Catania", b"Palermo"]

    kst, sid1 = manifest["stream_keys"][0]
    assert exec_fn("XLEN", f"{kst}:restored") == 2
    xp = exec_fn("XPENDING", f"{kst}:restored", "cg1")
    assert isinstance(xp, list) and xp[0] == 1 and xp[1] == sid1, f"Stream XPENDING lost in DUMP/RESTORE: {xp!r}"

    kh, lv, pv = manifest["hash_ttl_keys"][0]
    assert exec_fn("HGET", f"{kh}:restored", "live_f") == lv.encode()
    assert exec_fn("HGET", f"{kh}:restored", "persist_f") == pv.encode()
    assert exec_fn("HGET", f"{kh}:restored", "short_f") is None, "expired hash field resurrected by DUMP/RESTORE!"
    assert exec_fn("HTTL", f"{kh}:restored", "FIELDS", "1", "live_f")[0] > 0, "live hash member TTL lost in DUMP/RESTORE!"
    assert exec_fn("HTTL", f"{kh}:restored", "FIELDS", "1", "persist_f") == [-1]

    ks = manifest["set_ttl_keys"][0]
    assert exec_fn("SISMEMBER", f"{ks}:restored", "s_live") == 1
    assert exec_fn("SISMEMBER", f"{ks}:restored", "s_pers") == 1
    assert exec_fn("SISMEMBER", f"{ks}:restored", "s_short") == 0, "expired set member resurrected by DUMP/RESTORE!"
    assert exec_fn("STTL", f"{ks}:restored", "MEMBERS", "1", "s_live")[0] > 0, "live set member TTL lost in DUMP/RESTORE!"
    assert exec_fn("STTL", f"{ks}:restored", "MEMBERS", "1", "s_pers") == [-1]

    kz = manifest["zset_ttl_keys"][0]
    assert exec_fn("ZSCORE", f"{kz}:restored", "z_live") == b"1.5"
    assert exec_fn("ZSCORE", f"{kz}:restored", "z_pers") == b"2.5"
    assert exec_fn("ZSCORE", f"{kz}:restored", "z_short") is None, "expired zset member resurrected by DUMP/RESTORE!"
    assert exec_fn("ZTTL", f"{kz}:restored", "MEMBERS", "1", "z_live")[0] > 0, "live zset member TTL lost in DUMP/RESTORE!"
    assert exec_fn("ZTTL", f"{kz}:restored", "MEMBERS", "1", "z_pers") == [-1]

    # Clean up temporary :restored keys so DBSIZE matches manifest exactly
    for dk in restored_keys:
        assert exec_fn("DEL", dk) == 1


def _verify_rdbload_into_fresh_cluster(
    bin_path: str,
    rdb_path: str,
    expected_dbsize: int,
    manifest: Dict[str, Any],
    base_c: int,
    base_cl: int,
    base_m: int,
    src_label: str,
) -> None:
    tgt = ClusterHarness(
        bin_path,
        num_slots_pods=3,
        base_client_port=base_c,
        base_cluster_port=base_cl,
        base_metrics_port=base_m,
        cores=2,
        groups=12,
        rf=3,
        durability="quorum-durable",
        proxy_mode=False,
        label=f"s3-tgt-{src_label}",
    )
    try:
        for nid in range(3):
            tgt.start_pod(nid, peer_ids=[0, 1, 2], join=False)
        tgt.wait_ready([0, 1, 2], timeout=35.0)
        def _dbsize_ready(nid: int) -> Any:
            dl = time.monotonic() + 8.0
            last = None
            while time.monotonic() < dl:
                last = tgt.cmd_on(nid, "DBSIZE")
                if not is_err(last, "TRYAGAIN"):
                    return last
                time.sleep(0.05)
            return last

        for nid in range(3):
            sz0 = _dbsize_ready(nid)
            assert sz0 == 0, f"RDBLOAD target pod {nid} expected initial DBSIZE==0, got {sz0!r}"

        # Load RDB across all 3 pods (each pod loads & VSR-replicates its owned primary groups)
        loaded_total = 0
        for nid in range(3):
            n_loaded = tgt.cmd_on(nid, "RDBLOAD", rdb_path, timeout=15.0)
            assert isinstance(n_loaded, int), f"RDBLOAD on pod {nid} failed: {n_loaded!r}"
            loaded_total += n_loaded
        assert loaded_total == expected_dbsize, (
            f"RDBLOAD from {src_label}: loaded {loaded_total} != expected {expected_dbsize}"
        )

        # Wait for VSR replication convergence across ALL 3 pods
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            sizes = [tgt.cmd_on(nid, "DBSIZE") for nid in range(3)]
            if all(s == expected_dbsize for s in sizes):
                break
            time.sleep(0.1)
        sizes = [_dbsize_ready(nid) for nid in range(3)]
        assert all(s == expected_dbsize for s in sizes), (
            f"RDBLOAD from {src_label}: replicated DBSIZE mismatch {sizes} != {expected_dbsize}"
        )

        # Verify ALL extended types live on the fresh cluster
        verify_extended_dataset(lambda *a: tgt.exec_redir([0, 1, 2], *a), manifest, check_ttls=True)

        # Simultaneous kill -9 of ALL 3 pods + cold restart from disk WAL/checkpoint!
        for nid in range(3):
            tgt.kill9_pod(nid)
        time.sleep(0.3)
        for nid in range(3):
            tgt.start_pod(nid, peer_ids=[0, 1, 2], join=False)
        tgt.wait_ready([0, 1, 2], timeout=35.0)

        # Wait for all 3 restarted pods to apply committed WAL entries after CLUSTER READY
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            sizes_after = [_dbsize_ready(nid) for nid in range(3)]
            if all(s == expected_dbsize for s in sizes_after):
                break
            time.sleep(0.1)
        sizes_after = [_dbsize_ready(nid) for nid in range(3)]
        assert all(s == expected_dbsize for s in sizes_after), (
            f"post-kill9 DBSIZE mismatch after RDBLOAD({src_label}): {sizes_after} != {expected_dbsize}"
        )
        verify_extended_dataset(lambda *a: tgt.exec_redir([0, 1, 2], *a), manifest, check_ttls=True)
        print(
            f"  [ok] BGSAVE RDB ({src_label}) -> RDBLOAD into fresh 3-pod RF=3 quorum-durable "
            f"(DBSIZE={expected_dbsize}x3, survives simultaneous kill -9 + restart!)",
            flush=True,
        )
    except Exception:
        print(tgt.tail_logs(), file=sys.stderr)
        raise
    finally:
        tgt.cleanup()


def test_section_3_serialization_matrix(bin_path: str) -> None:
    print("\n==> [3/6] Full Serialization Matrix (WAL + Checkpoint + DUMP/RESTORE + BGSAVE RDB/RDBLOAD on 1C, 4C & 3-Pod 2C)...", flush=True)
    rdb_dir = tempfile.mkdtemp(prefix="solen-ext-s3-rdb-")
    try:
        # --- 3a. 1C standalone source ---
        sa1 = StandaloneServer(bin_path, port=31300, metrics_port=31305, cores=1, groups=12, durability="quorum-durable", label="s3-1c")
        rdb_1c = os.path.join(rdb_dir, "export-1c.rdb")
        try:
            sa1.start()
            c = sa1.client()
            try:
                smap = parse_cluster_slots(c.cmd("CLUSTER", "SLOTS"))
                m1 = seed_extended_dataset(c.cmd, smap, prefix="ser1c", per_group_extra=True)
                _verify_dump_restore_all_types(c.cmd, m1)
                expected_n = len(m1["all_keys"])
                assert c.cmd("DBSIZE") == expected_n
                assert c.cmd("BGSAVE", "RDB", rdb_1c) == "Background RDB saving completed"
                assert os.path.isfile(rdb_1c) and os.path.getsize(rdb_1c) > 64
            finally:
                c.close()
            # Also verify WAL/checkpoint survival on 1C across kill -9 + restart
            sa1.stop(sig=signal.SIGKILL)
            sa1.start()
            c2 = sa1.client()
            try:
                assert c2.cmd("DBSIZE") == expected_n
                verify_extended_dataset(c2.cmd, m1, check_ttls=True)
            finally:
                c2.close()
            print(f"  [ok] 1C: DUMP/RESTORE + WAL kill-9 recovery + BGSAVE RDB ({os.path.getsize(rdb_1c)} bytes)", flush=True)
        except Exception:
            print(sa1.tail_log(35), file=sys.stderr)
            raise
        finally:
            sa1.cleanup()
        _verify_rdbload_into_fresh_cluster(bin_path, rdb_1c, expected_n, m1, 31400, 31410, 31460, "1C")

        # --- 3b. 4C standalone source ---
        sa4 = StandaloneServer(bin_path, port=31310, metrics_port=31315, cores=4, groups=12, durability="quorum-durable", label="s3-4c")
        rdb_4c = os.path.join(rdb_dir, "export-4c.rdb")
        try:
            sa4.start()
            c = sa4.client()
            try:
                smap = parse_cluster_slots(c.cmd("CLUSTER", "SLOTS"))
                m4 = seed_extended_dataset(c.cmd, smap, prefix="ser4c", per_group_extra=True)
                _verify_dump_restore_all_types(c.cmd, m4)
                expected_n4 = len(m4["all_keys"])
                assert c.cmd("DBSIZE") == expected_n4
                assert c.cmd("BGSAVE", "RDB", rdb_4c) == "Background RDB saving completed"
                assert os.path.isfile(rdb_4c) and os.path.getsize(rdb_4c) > 64
            finally:
                c.close()
            # Also verify WAL/checkpoint survival on 4C across kill -9 + restart
            sa4.stop(sig=signal.SIGKILL)
            sa4.start()
            c2 = sa4.client()
            try:
                assert c2.cmd("DBSIZE") == expected_n4
                verify_extended_dataset(c2.cmd, m4, check_ttls=True)
            finally:
                c2.close()
            print(f"  [ok] 4C: DUMP/RESTORE + WAL kill-9 recovery + BGSAVE RDB ({os.path.getsize(rdb_4c)} bytes)", flush=True)
        except Exception:
            print(sa4.tail_log(35), file=sys.stderr)
            raise
        finally:
            sa4.cleanup()
        _verify_rdbload_into_fresh_cluster(bin_path, rdb_4c, expected_n4, m4, 31470, 31480, 31520, "4C")

        # --- 3c. 3-pod 2C cluster source ---
        cl3 = ClusterHarness(
            bin_path,
            num_slots_pods=3,
            base_client_port=31320,
            base_cluster_port=31330,
            base_metrics_port=31370,
            cores=2,
            groups=12,
            rf=3,
            durability="quorum-durable",
            proxy_mode=False,
            label="s3-cl3",
        )
        rdb_3p = os.path.join(rdb_dir, "export-3p2c.rdb")
        try:
            for nid in range(3):
                cl3.start_pod(nid, peer_ids=[0, 1, 2], join=False)
            cl3.wait_ready([0, 1, 2], timeout=35.0)
            smap = cl3.cluster_slots(0)
            exec_3p = lambda *a: cl3.exec_redir([0, 1, 2], *a)
            m3 = seed_extended_dataset(exec_3p, smap, prefix="ser3p", per_group_extra=True)
            _verify_dump_restore_all_types(exec_3p, m3)
            expected_n3 = len(m3["all_keys"])
            # Wait for pod 0 to have all replicated entries before BGSAVE RDB
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                if cl3.cmd_on(0, "DBSIZE") == expected_n3:
                    break
                time.sleep(0.1)
            assert cl3.cmd_on(0, "DBSIZE") == expected_n3, f"3p pod 0 DBSIZE={cl3.cmd_on(0, 'DBSIZE')} != {expected_n3}"
            assert cl3.cmd_on(0, "BGSAVE", "RDB", rdb_3p) == "Background RDB saving completed"
            assert os.path.isfile(rdb_3p) and os.path.getsize(rdb_3p) > 64
            print(f"  [ok] 3-pod 2C: DUMP/RESTORE + BGSAVE RDB ({os.path.getsize(rdb_3p)} bytes)", flush=True)
        except Exception:
            print(cl3.tail_logs(), file=sys.stderr)
            raise
        finally:
            cl3.cleanup()
        _verify_rdbload_into_fresh_cluster(bin_path, rdb_3p, expected_n3, m3, 31530, 31540, 31580, "3-pod-2C")
    finally:
        shutil.rmtree(rdb_dir, ignore_errors=True)


# ---------------------------------------------------------------------------
# SECTION 4: 5-Pod RF=3 Cluster-Wide Durable Admin State
#            (ACL / requirepass / CONFIG / FUNCTION) + Post-Compaction Rolling Restart
# ---------------------------------------------------------------------------

def test_section_4_5pod_durable_admin_state(bin_path: str) -> None:
    print("\n==> [4/6] 5-Pod RF=3 Durable Admin State (ACL/requirepass/CONFIG/FUNCTION) + Post-Compaction & CLI Flag Restart...", flush=True)
    auth_boot: Tuple[Optional[str], str] = (None, "bootpass1")
    auth_rot: Tuple[Optional[str], str] = (None, "rotatedboot2")
    cl = ClusterHarness(
        bin_path,
        num_slots_pods=5,
        base_client_port=31600,
        base_cluster_port=31610,
        base_metrics_port=31670,
        cores=2,
        groups=12,
        rf=3,
        durability="quorum-durable",
        proxy_mode=False,
        cluster_secret="sec-s4-admin-bus",
        requirepass="bootpass1",
        maxmemory="8mb",
        label="s4-5pod",
    )
    all_nids = [0, 1, 2, 3, 4]
    try:
        for nid in all_nids:
            cl.start_pod(nid, peer_ids=all_nids, join=False)
        for nid in all_nids:
            cl.assert_first_conn_noauth(nid, timeout=20.0)
        cl.wait_ready(all_nids, timeout=45.0, auth=auth_boot)

        # Verify initial boot --maxmemory 8mb and --requirepass bootpass1 on pod 0 before runtime admin changes
        init_mm = cl.cmd_on(0, "CONFIG", "GET", "maxmemory", auth=auth_boot)
        assert init_mm == [b"maxmemory", b"8388608"], f"unexpected initial pod-0 maxmemory: {init_mm!r}"
        init_rp = cl.cmd_on(0, "CONFIG", "GET", "requirepass", auth=auth_boot)
        assert init_rp == [b"requirepass", b"bootpass1"], f"unexpected initial pod-0 requirepass: {init_rp!r}"

        slot_map = cl.cluster_slots(0, auth=auth_boot)
        assert len(slot_map) == 12
        g0 = slot_map[0]
        g0_primary = cl.nid_by_port(g0["primary_port"])
        g0_voters = {g0_primary} | {cl.nid_by_port(p) for p in g0["replica_ports"]}
        non_g0_voters = sorted(set(all_nids) - g0_voters)
        assert len(g0_voters) == 3 and len(non_g0_voters) == 2, (
            f"expected 3 group-0 voters & 2 non-voters, got voters={g0_voters} non={non_g0_voters}"
        )
        print(f"  [info] group-0 primary={g0_primary}, voters={sorted(g0_voters)}, non-voters={non_g0_voters}", flush=True)

        # Phase 4A: Apply ONLY non-auth runtime admin mutations (KSE + FUNCTION) so ADMIN_OVR_AUTH is NOT set!
        non_g0_first = [non_g0_voters[0]] + [n for n in all_nids if n != non_g0_voters[0]]
        assert cl.exec_redir(non_g0_first, "CONFIG", "SET", "notify-keyspace-events", "Ex", auth=auth_boot) == "OK"
        echo_lib = (
            "#!lua name=admin5\n"
            "redis.register_function('f_echo', function(keys, args)\n"
            "  return args[1]\n"
            "end)\n"
        )
        assert cl.exec_redir(non_g0_first, "FUNCTION", "LOAD", echo_lib, auth=auth_boot) == b"admin5"

        # Wait for KSE + FUNCTION AdminSync convergence on all 5 pods (including pod 4)
        pre_auth_dl = time.monotonic() + 10.0
        while time.monotonic() < pre_auth_dl:
            if all(
                cl.cmd_on(nid, "CONFIG", "GET", "notify-keyspace-events", auth=auth_boot) == [b"notify-keyspace-events", b"Ex"]
                and cl.cmd_on(nid, "FCALL", "f_echo", "0", "pre_rot", auth=auth_boot) == b"pre_rot"
                for nid in all_nids
            ):
                break
            time.sleep(0.1)
        else:
            raise AssertionError("Phase 4A: KSE/FUNCTION did not converge across all 5 pods")

        # Restart pod 4 with a CHANGED CLI --requirepass rotatedboot2 while ADMIN_OVR_AUTH == 0!
        # Because runtime auth was NEVER mutated, admin-state.bin / AdminSync MUST NOT clobber
        # pod 4's rotated CLI --requirepass back to bootpass1!
        cl.stop_pod(4, sig=signal.SIGTERM)
        time.sleep(0.2)
        cl.start_pod(4, peer_ids=all_nids, join=False, requirepass="rotatedboot2")
        cl.assert_first_conn_noauth(4, timeout=20.0)
        cl.wait_ready([4], timeout=40.0, auth=auth_rot)
        cl.wait_ready([0, 1, 2, 3], timeout=40.0, auth=auth_boot)

        c4_old = cl.client(4, timeout=2.0)
        try:
            r_old = c4_old.cmd("AUTH", "bootpass1")
            assert is_err(r_old, "WRONGPASS"), (
                f"ADMIN_OVR_AUTH REGRESSION: pod 4 restarted with --requirepass rotatedboot2 (when ADMIN_OVR_AUTH==0) "
                f"still accepted stale bootpass1: {r_old!r}"
            )
        finally:
            c4_old.close()
        assert cl.cmd_on(4, "CONFIG", "GET", "requirepass", auth=auth_rot) == [b"requirepass", b"rotatedboot2"], (
            "pod 4 did not honor rotated CLI --requirepass when ADMIN_OVR_AUTH == 0!"
        )
        assert cl.cmd_on(4, "CONFIG", "GET", "notify-keyspace-events", auth=auth_rot) == [b"notify-keyspace-events", b"Ex"]
        assert cl.cmd_on(4, "FCALL", "f_echo", "0", "cli_rot_ok", auth=auth_rot) == b"cli_rot_ok"
        print(
            "  [ok] Phase 4A (ADMIN_OVR_AUTH==0): pod 4 restarted with --requirepass rotatedboot2 honored CLI password "
            "(rejected bootpass1) while preserving runtime KSE + FCALL!",
            flush=True,
        )

        # Phase 4B: Now run runtime CONFIG SET requirepass + ACL SETUSER app5 (sets ADMIN_OVR_AUTH!).
        auth_app = ("app5", "s3cret5")
        auth_def = (None, "clu5terpass")
        per_pod_auth = {0: auth_boot, 1: auth_boot, 2: auth_boot, 3: auth_boot, 4: auth_rot}
        cur_nid = g0_primary
        for _ in range(30):
            r_rp = cl.cmd_on(cur_nid, "CONFIG", "SET", "requirepass", "clu5terpass", auth=per_pod_auth[cur_nid])
            if r_rp == "OK":
                break
            if is_err(r_rp, "MOVED "):
                cur_nid = cl.nid_by_port(int(r_rp[1].split()[2].split(":")[1]))
                continue
            if is_err(r_rp) and any(tok in r_rp[1] for tok in ("TRYAGAIN", "CLUSTERDOWN", "LOADING", "NOTREADY")):
                time.sleep(0.15)
                continue
            raise AssertionError(f"CONFIG SET requirepass clu5terpass failed on pod {cur_nid}: {r_rp!r}")
        else:
            raise AssertionError("CONFIG SET requirepass clu5terpass exceeded redirect/retry limit")

        # Wait for requirepass AdminSync convergence across ALL 5 pods (overriding pod 4's rotatedboot2 too!)
        rp_deadline = time.monotonic() + 10.0
        while time.monotonic() < rp_deadline:
            all_authed = True
            for nid in all_nids:
                try:
                    r_no = cl.cmd_on(nid, "PING", timeout=2.0)
                    r_ok = cl.cmd_on(nid, "PING", timeout=2.0, auth=auth_def)
                    if not (is_err(r_no, "NOAUTH") and r_ok == "PONG"):
                        all_authed = False
                        break
                except Exception:
                    all_authed = False
                    break
            if all_authed:
                break
            time.sleep(0.05)
        else:
            raise AssertionError("CONFIG SET requirepass clu5terpass did not converge across all 5 pods within 10s")

        # Execute ACL SETUSER via a non-group-0 pod with runtime requirepass auth!
        assert cl.exec_redir(non_g0_first, "ACL", "SETUSER", "app5", "on", ">s3cret5", "~*", "+@all", auth=auth_def) == "OK"

        def assert_admin_state_on_all_5(phase: str, echo_arg: str) -> None:
            # Allow brief admin gossip convergence across all 5 pods (including non-group-0 voters)
            deadline = time.monotonic() + 10.0
            last_err: Optional[str] = None
            while time.monotonic() < deadline:
                ok_all = True
                for nid in all_nids:
                    try:
                        # 1. Unauthenticated PING must fail with NOAUTH
                        c_unauth = cl.client(nid, timeout=2.0)
                        try:
                            r_no = c_unauth.cmd("PING")
                            if not is_err(r_no, "NOAUTH"):
                                raise AssertionError(f"{phase} pod {nid}: expected NOAUTH, got {r_no!r}")
                        finally:
                            c_unauth.close()

                        # 2. requirepass default auth works
                        c_def = cl.client(nid, timeout=2.0, auth=auth_def)
                        try:
                            rp = c_def.cmd("CONFIG", "GET", "requirepass")
                            if rp != [b"requirepass", b"clu5terpass"]:
                                raise AssertionError(f"{phase} pod {nid}: requirepass mismatch {rp!r}")
                        finally:
                            c_def.close()

                        # 3. ACL app5 user auth + CONFIG GET + FCALL f_echo
                        c_app = cl.client(nid, timeout=2.0, auth=auth_app)
                        try:
                            cfg = c_app.cmd("CONFIG", "GET", "notify-keyspace-events")
                            if cfg != [b"notify-keyspace-events", b"Ex"]:
                                raise AssertionError(f"{phase} pod {nid}: notify-keyspace-events mismatch {cfg!r}")
                            ec = c_app.cmd("FCALL", "f_echo", "0", echo_arg)
                            if ec != echo_arg.encode():
                                raise AssertionError(f"{phase} pod {nid}: FCALL f_echo mismatch {ec!r}")
                        finally:
                            c_app.close()
                    except Exception as exc:
                        last_err = str(exc)
                        ok_all = False
                        break
                if ok_all:
                    return
                time.sleep(0.15)
            raise AssertionError(f"{phase}: admin state did not converge on all 5 pods: {last_err}")

        assert_admin_state_on_all_5("pre-compaction", "hello_5pod")
        print(f"  [ok] ALL 5 pods (including non-group-0 voters {non_g0_voters}) serve ACL + requirepass + CONFIG + FCALL f_echo", flush=True)

        # Commit >1,050 sequential individual writes on group 0 to force v3 snapshot compaction + WAL GC!
        g0_key, _ = find_key_in_group("g0compact", 0, slot_map)
        assert group_for_slot(slot_map, redis_hash_slot(g0_key))["group_idx"] == 0
        c_g0 = cl.client(g0_primary, timeout=5.0, auth=auth_app)
        try:
            for i in range(1, 1101):
                w_dl = time.monotonic() + 8.0
                while True:
                    r = c_g0.cmd("SET", g0_key, f"v{i}")
                    if r == "OK":
                        break
                    if is_err(r, "MOVED "):
                        new_port = int(r[1].split()[2].split(":")[1])
                        c_g0.close()
                        g0_primary = cl.nid_by_port(new_port)
                        c_g0 = cl.client(g0_primary, timeout=5.0, auth=auth_app)
                        continue
                    if is_err(r, "TRYAGAIN") and time.monotonic() < w_dl:
                        time.sleep(0.05)
                        continue
                    raise AssertionError(f"group-0 write {i} failed: {r!r}")
        finally:
            c_g0.close()

        # Verify snapshot compaction actually wrote a group-0 snapshot file on group-0 voters!
        snap_deadline = time.monotonic() + 8.0
        snap_found_on: Set[int] = set()
        while time.monotonic() < snap_deadline:
            for vid in g0_voters:
                dd = cl.pods[vid]["data_dir"]
                for root, _dirs, files in os.walk(dd):
                    if any(fn.startswith("snap-") for fn in files):
                        snap_found_on.add(vid)
            if len(snap_found_on) == len(g0_voters):
                break
            time.sleep(0.1)
        assert len(snap_found_on) >= 2, (
            f"expected group-0 snapshot compaction on voters {sorted(g0_voters)}, only found on {sorted(snap_found_on)}"
        )
        print(f"  [ok] committed 1,100 sequential writes on group 0 -> snapshot compaction verified on voters {sorted(snap_found_on)}", flush=True)

        # Rolling restart ALL 5 pods one by one (starting with non-g0 voters, then g0 voters!)
        # IMMEDIATELY on the very first connection (NO 10s polling grace!), assert unauthenticated
        # PING returns -NOAUTH (proving durable admin-state.bin enforces auth from millisecond 0 — P1-11!).
        restart_order = non_g0_voters + sorted(g0_voters)
        for nid in restart_order:
            cl.stop_pod(nid, sig=signal.SIGTERM)
            time.sleep(0.2)
            cl.start_pod(nid, peer_ids=all_nids, join=False)
            cl.assert_first_conn_noauth(nid, timeout=20.0)
            cl.wait_ready(all_nids, timeout=40.0, auth=auth_app)
        print(
            f"  [ok] immediate millisecond-0 -NOAUTH verified on first connection after rolling restart of all 5 pods "
            f"(non-g0 voters {non_g0_voters} + g0 voters {sorted(g0_voters)})",
            flush=True,
        )

        # Assert durable admin state STILL works on ALL 5 pods after post-compaction rolling restart!
        assert_admin_state_on_all_5("post-compaction-rolling-restart", "post_restart_ok")
        assert cl.exec_redir(all_nids, "GET", g0_key, auth=auth_app) == b"v1100", "group-0 compacted key value mismatch!"

        # Phase 4C (P1-7 & ADMIN_OVR_AUTH precedence):
        # Restart pod 4 with BOTH a new --maxmemory 16mb (ADMIN_OVR_MAXMEM==0 -> CLI wins!)
        # AND a stale CLI --requirepass staleclipass (ADMIN_OVR_AUTH!=0 -> durable runtime auth wins!).
        cl.stop_pod(4, sig=signal.SIGTERM)
        time.sleep(0.2)
        cl.start_pod(4, peer_ids=all_nids, join=False, maxmemory="16mb", requirepass="staleclipass")
        cl.assert_first_conn_noauth(4, timeout=20.0)
        cl.wait_ready(all_nids, timeout=40.0, auth=auth_app)

        # Stale CLI --requirepass MUST be rejected because ADMIN_OVR_AUTH was set at runtime!
        c4_stale = cl.client(4, timeout=2.0)
        try:
            r_stale = c4_stale.cmd("AUTH", "staleclipass")
            assert is_err(r_stale, "WRONGPASS"), (
                f"ADMIN_OVR_AUTH REGRESSION: pod 4 accepted CLI staleclipass despite runtime CONFIG SET requirepass: {r_stale!r}"
            )
        finally:
            c4_stale.close()

        assert cl.cmd_on(4, "CONFIG", "GET", "requirepass", auth=auth_def) == [b"requirepass", b"clu5terpass"]
        assert cl.cmd_on(4, "CONFIG", "GET", "notify-keyspace-events", auth=auth_app) == [b"notify-keyspace-events", b"Ex"]
        assert cl.cmd_on(4, "FCALL", "f_echo", "0", "boot_maxmem_16mb", auth=auth_app) == b"boot_maxmem_16mb"
        got_mm16 = cl.cmd_on(4, "CONFIG", "GET", "maxmemory", auth=auth_app)
        assert got_mm16 == [b"maxmemory", b"16777216"], (
            f"P1-7 REGRESSION: pod 4 restarted with --maxmemory 16mb reported {got_mm16!r} instead of 16777216 "
            f"(clobbered by admin-state.bin / snapshot!)"
        )
        assert cl.exec_redir(all_nids, "GET", g0_key, auth=auth_app) == b"v1100", "group-0 key lost after pod 4 16mb restart!"
        print(
            "  [ok] Phase 4C post-compaction pod-4 restart (--maxmemory 16mb + --requirepass staleclipass): "
            "CLI maxmemory==16777216 honored (ADMIN_OVR_MAXMEM==0), runtime requirepass+ACL won over stale CLI (ADMIN_OVR_AUTH!=0)!",
            flush=True,
        )
    except Exception:
        print(cl.tail_logs(), file=sys.stderr)
        raise
    finally:
        cl.cleanup()


# ---------------------------------------------------------------------------
# SECTION 5: Primary SIGKILL Failover & Elastic Scale (3 -> 5 -> 3)
#            Survival of ALL Killer-Feature Types (Password-Protected Cluster!)
# ---------------------------------------------------------------------------

def test_section_5_failover_and_elastic_scale(bin_path: str) -> None:
    print("\n==> [5/6] Primary SIGKILL Failover & Elastic Scale (3 -> 5 -> 3) on Password-Protected Cluster...", flush=True)
    auth_s5: Tuple[Optional[str], str] = (None, "scale5pass")
    cl = ClusterHarness(
        bin_path,
        num_slots_pods=5,
        base_client_port=31700,
        base_cluster_port=31710,
        base_metrics_port=31770,
        cores=2,
        groups=12,
        rf=3,
        durability="quorum-durable",
        proxy_mode=False,
        cluster_secret="sec-s5-scale-bus",
        requirepass="scale5pass",
        label="s5-scale",
    )
    try:
        # Boot initial 3-pod RF=3 password-protected cluster
        for nid in (0, 1, 2):
            cl.start_pod(nid, peer_ids=[0, 1, 2], join=False)
        for nid in (0, 1, 2):
            cl.assert_first_conn_noauth(nid, timeout=20.0)
        cl.wait_ready([0, 1, 2], timeout=35.0, auth=auth_s5)
        slot_map = cl.cluster_slots(0, auth=auth_s5)

        manifest = seed_extended_dataset(
            lambda *a: cl.exec_redir([0, 1, 2], *a, auth=auth_s5),
            slot_map,
            prefix="sc5",
            per_group_extra=True,
        )
        expected_dbsize = len(manifest["all_keys"])
        # Ensure all 3 pods have replicated all keys before failover
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if all(cl.cmd_on(nid, "DBSIZE", auth=auth_s5) == expected_dbsize for nid in (0, 1, 2)):
                break
            time.sleep(0.1)
        assert all(cl.cmd_on(nid, "DBSIZE", auth=auth_s5) == expected_dbsize for nid in (0, 1, 2))
        print(f"  [ok] seeded {expected_dbsize} killer-feature keys across 12 groups & 3 password-protected pods", flush=True)

        # --- 5a. SIGKILL primary pod 1 -> failover -> verify 100% survival ---
        victim = 1
        victim_prim_groups = [g["group_idx"] for g in slot_map if cl.nid_by_port(g["primary_port"]) == victim]
        assert len(victim_prim_groups) > 0, f"pod {victim} owns no primaries!"
        cl.kill9_pod(victim)

        # Wait until surviving pods {0, 2} elect new primaries for ALL groups previously led by pod 1
        failover_deadline = time.monotonic() + 25.0
        while time.monotonic() < failover_deadline:
            try:
                sm_live = cl.cluster_slots(0, auth=auth_s5)
                prim_set = {cl.nid_by_port(g["primary_port"]) for g in sm_live}
                if victim not in prim_set and prim_set.issubset({0, 2}):
                    # Also verify a read/write on a failed-over group succeeds
                    test_k, _ = find_key_in_group("fo-probe", victim_prim_groups[0], sm_live)
                    r = cl.exec_redir([0, 2], "SET", test_k, "fo_ok", auth=auth_s5)
                    if r == "OK":
                        assert cl.exec_redir([0, 2], "DEL", test_k, auth=auth_s5) == 1
                        break
            except Exception:
                pass
            time.sleep(0.2)
        else:
            raise TimeoutError(f"failover after SIGKILL pod {victim} timed out:\n{cl.tail_logs([0, 2])}")

        verify_extended_dataset(lambda *a: cl.exec_redir([0, 2], *a, auth=auth_s5), manifest, check_ttls=True)
        print(f"  [ok] SIGKILL pod {victim} failover complete: 100% of killer-feature keys & queries intact on new primaries!", flush=True)

        # Bring pod 1 back before scaling 3 -> 5
        cl.start_pod(victim, peer_ids=[0, 1, 2], join=False)
        cl.assert_first_conn_noauth(victim, timeout=20.0)
        cl.wait_ready([0, 1, 2], timeout=35.0, auth=auth_s5)

        # --- 5b. Scale 3 -> 5 via CLUSTER SCALEUP (with --requirepass + --cluster-secret + finalized cluster_version!) ---
        # Finalize cluster_version -> 2 (bumping admin_epoch >= 1) BEFORE starting --join pods,
        # reproducing solen-operator's exact upgrade+scale-up flow: joining pods MUST pull
        # AdminSync and pass CLUSTER READY BEFORE CLUSTER SCALEUP is issued!
        fin_rep = cl.cmd_on(0, "CLUSTER", "UPGRADE", "FINALIZE", auth=auth_s5)
        assert not is_err(fin_rep), f"CLUSTER UPGRADE FINALIZE failed: {fin_rep!r}"
        for nid in (3, 4):
            cl.start_pod(nid, peer_ids=[0, 1, 2, nid], join=True)
        for nid in (3, 4):
            cl.assert_first_conn_noauth(nid, timeout=20.0)
            cl.wait_ping(nid, timeout=20.0, auth=auth_s5)
        cl.wait_ready([3, 4], timeout=15.0, auth=auth_s5)
        for nid in (3, 4):
            cinfo = cl.cmd_on(nid, "CLUSTER", "INFO", auth=auth_s5)
            cinfo_s = cinfo.decode("utf-8", "replace") if isinstance(cinfo, bytes) else str(cinfo)
            assert "cluster_version:2" in cinfo_s, (
                f"--join pod {nid} did not sync finalized cluster_version=2 before SCALEUP:\n{cinfo_s}"
            )

        new_csv = cl.peers_csv([3, 4])
        swaps_up = cl.cmd_on(0, "CLUSTER", "SCALEUP", new_csv, auth=auth_s5)
        assert isinstance(swaps_up, int) and swaps_up > 0, f"CLUSTER SCALEUP returned bad swap count: {swaps_up!r}"

        voter_counts = cl.wait_balanced_voters({0, 1, 2, 3, 4}, query_nid=0, timeout=50.0, auth=auth_s5)
        # Wait for background primary rebalancer to finish balancing 12 groups across 5 pods (2..3 per pod)
        prim_deadline = time.monotonic() + 45.0
        prim_counts: Dict[int, int] = {}
        while time.monotonic() < prim_deadline:
            try:
                s5 = cl.cluster_slots(0, auth=auth_s5)
                pc = {nid: 0 for nid in range(5)}
                for g in s5:
                    pc[cl.nid_by_port(g["primary_port"])] += 1
                prim_counts = pc
                if min(pc.values()) >= 2 and max(pc.values()) <= 3:
                    break
            except Exception:
                pass
            time.sleep(0.2)
        else:
            prim_counts = cl.wait_balanced_primaries({0, 1, 2, 3, 4}, query_nid=0, timeout=15.0, auth=auth_s5)
        cl.wait_ready([0, 1, 2, 3, 4], timeout=40.0, auth=auth_s5)
        assert prim_counts[3] > 0 and prim_counts[4] > 0, f"pods 3 & 4 do not own primaries: {prim_counts}"
        print(f"  [ok] CLUSTER SCALEUP 3 -> 5 (authenticated) complete: voters={voter_counts} primaries={prim_counts}", flush=True)

        # Wait briefly for any in-flight primary transfers & linearizable leader leases to settle across all 12 groups
        settle_deadline = time.monotonic() + 10.0
        slot_map_5 = cl.cluster_slots(0, auth=auth_s5)
        last_probe_err: Any = None
        while time.monotonic() < settle_deadline:
            slot_map_5 = cl.cluster_slots(0, auth=auth_s5)
            all_settled = True
            for gi in range(len(slot_map_5)):
                probe_k = f"sc5:{{{manifest['tags'][gi]}}}:pad"
                owner_nid = cl.nid_by_port(slot_map_5[gi]["primary_port"])
                rep = cl.cmd_on(owner_nid, "GET", probe_k, auth=auth_s5)
                if rep != f"pad:{gi}".encode():
                    last_probe_err = (gi, owner_nid, rep)
                    all_settled = False
                    break
            if all_settled:
                break
            time.sleep(0.15)
        else:
            raise TimeoutError(
                f"5-pod primaries did not settle linearizable leases within 10s; last={last_probe_err!r}\n{cl.tail_logs()}"
            )

        # Query 100% of killer-feature keys directly from their NEW primary owners (ZERO retries!)
        def exec_direct_new_primary(*args: Any) -> Any:
            key = args[1]
            sl = redis_hash_slot(key)
            owner_nid = cl.nid_by_port(group_for_slot(slot_map_5, sl)["primary_port"])
            rep = cl.cmd_on(owner_nid, *args, auth=auth_s5)
            assert not is_err(rep), f"direct query on new primary pod {owner_nid} failed for {args!r}: {rep!r}"
            return rep

        # Explicitly verify keys moved onto pods 3 and 4 exist and answer directly on pods 3 & 4!
        keys_on_3_or_4 = [
            k for k in manifest["all_keys"]
            if cl.nid_by_port(group_for_slot(slot_map_5, redis_hash_slot(k))["primary_port"]) in (3, 4)
        ]
        assert len(keys_on_3_or_4) > 0, "no killer-feature keys rebalanced to new pods 3 or 4!"
        verify_extended_dataset(exec_direct_new_primary, manifest, check_ttls=True)
        print(
            f"  [ok] 5-pod authenticated cluster: 100% of killer-feature keys query cleanly from new primary owners "
            f"({len(keys_on_3_or_4)} keys directly served by pods 3 & 4!)",
            flush=True,
        )

        # --- 5c. Scale 5 -> 3 via CLUSTER DRAINNODE + CLUSTER SAFETOEXIT ---
        swaps_down = cl.cmd_on(0, "CLUSTER", "DRAINNODE", "4,3", auth=auth_s5)
        assert isinstance(swaps_down, int) and swaps_down > 0, f"CLUSTER DRAINNODE returned bad swap count: {swaps_down!r}"
        cl.wait_safe_to_exit([4, 3], [0, 1, 2], timeout=55.0, auth=auth_s5)
        cl.stop_pod(4, sig=signal.SIGTERM)
        cl.stop_pod(3, sig=signal.SIGTERM)
        cl.wait_ready([0, 1, 2], timeout=40.0, auth=auth_s5)

        # Verify CLUSTER SLOTS shows ALL 12 groups exclusively on {0, 1, 2}
        slot_map_3 = cl.cluster_slots(0, auth=auth_s5)
        for g in slot_map_3:
            p_nid = cl.nid_by_port(g["primary_port"])
            v_nids = {p_nid} | {cl.nid_by_port(rp) for rp in g["replica_ports"]}
            assert v_nids == {0, 1, 2}, f"group {g['group_idx']} still has departed voters: {v_nids}"

        # Verify 0 lost keys (DBSIZE == expected_dbsize on ALL 3 remaining pods) & 100% query accuracy
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            sizes_3 = [cl.cmd_on(nid, "DBSIZE", auth=auth_s5) for nid in (0, 1, 2)]
            if all(s == expected_dbsize for s in sizes_3):
                break
            time.sleep(0.1)
        sizes_3 = [cl.cmd_on(nid, "DBSIZE", auth=auth_s5) for nid in (0, 1, 2)]
        assert all(s == expected_dbsize for s in sizes_3), (
            f"5 -> 3 drain lost keys! DBSIZE={sizes_3}, expected={expected_dbsize}"
        )
        verify_extended_dataset(lambda *a: cl.exec_redir([0, 1, 2], *a, auth=auth_s5), manifest, check_ttls=True)
        print(f"  [ok] CLUSTER DRAINNODE 5 -> 3 (authenticated) complete: 0 lost keys (DBSIZE={expected_dbsize}x3) & 100% query accuracy!", flush=True)
    except Exception:
        print(cl.tail_logs(), file=sys.stderr)
        raise
    finally:
        cl.cleanup()


# ---------------------------------------------------------------------------
# SECTION 6: Cluster Bus Security & Raw Frame Rejection (Missing Test #1 / P0-1)
# ---------------------------------------------------------------------------

# Exact wire constants from src/cluster_bus.blood:
# Header (12B): magic:u32_le ("ARTB"=0x42545241), ver:u8 (1), tag:u8, reserved:u16_le (0), body_len:u32_le
BUS_MAGIC = 0x42545241
BUS_VERSION = 1
BUS_HEADER_BYTES = 12
BUS_TAG_VSR = 1
BUS_TAG_CHECKPOINT_REQ = 2
BUS_TAG_CHECKPOINT_DATA = 3
BUS_TAG_GROUP_CONFIG = 7
BUS_TAG_PEER_ADD = 9
BUS_TAG_AUTH = 10
BUS_TAG_CHECKPOINT_CHUNK = 13
BUS_TAG_STATUS_PROBE = 14
BUS_TAG_STATUS_REPLY = 15

# Exact VSR inner wire constants from vsr-blood/src/wire.blood:
VSR_WIRE_MAGIC = 0x42525356
VSR_WIRE_VERSION = 1
VSR_TAG_START_VIEW_CHANGE = 6


def _encode_bus_frame(tag: int, body: bytes) -> bytes:
    return struct.pack("<IBBHI", BUS_MAGIC, BUS_VERSION, tag, 0, len(body)) + body


def _encode_bus_auth(secret: bytes, node_id: int, nonce: int) -> bytes:
    msg = b"solen-cluster-bus-auth-v1:" + struct.pack("<HQ", node_id, nonce)
    mac = hmac.new(secret, msg, hashlib.sha256).digest()
    body = struct.pack("<HQ", node_id, nonce) + mac
    assert len(body) == 42
    return _encode_bus_frame(BUS_TAG_AUTH, body)


def _encode_checkpoint_req(group_id: int, from_node: int) -> bytes:
    return _encode_bus_frame(BUS_TAG_CHECKPOINT_REQ, struct.pack("<HH", group_id, from_node))


def _encode_status_probe(probe_id: int) -> bytes:
    return _encode_bus_frame(BUS_TAG_STATUS_PROBE, struct.pack("<Q", probe_id))


def _encode_forged_vsr_frame(group_id: int = 0, new_view: int = 99999, from_replica: int = 1) -> bytes:
    # Syntactically valid vsr.Message.StartViewChange wrapped in BusFrame.Vsr (tag 1)
    inner_body = struct.pack("<QBQ", new_view, from_replica, 0x7)
    vsr_msg = struct.pack("<IBBHI", VSR_WIRE_MAGIC, VSR_WIRE_VERSION, VSR_TAG_START_VIEW_CHANGE, group_id, len(inner_body)) + inner_body
    return _encode_bus_frame(BUS_TAG_VSR, vsr_msg)


def _encode_forged_group_config_frame(group_id: int = 0) -> bytes:
    # Syntactically valid BusFrame.GroupConfig (tag 7) attempting to hijack epoch & voters
    body = struct.pack("<HQQQQH3H", group_id, 9999, 9999, 999999, 0xDEADBEEF, 3, 99, 100, 101)
    return _encode_bus_frame(BUS_TAG_GROUP_CONFIG, body)


def _encode_forged_checkpoint_data_frame(group_id: int = 0) -> bytes:
    # Syntactically valid BusFrame.CheckpointData (tag 3) attempting to install bogus snapshot
    fake_snap = b"FORGED-CP-DATA-WIPE"
    body = struct.pack("<HQQQI", group_id, 999999, 999, 0x12345678, len(fake_snap)) + fake_snap
    return _encode_bus_frame(BUS_TAG_CHECKPOINT_DATA, body)


def _encode_forged_checkpoint_chunk_frame(group_id: int = 0) -> bytes:
    # Syntactically valid BusFrame.CheckpointChunk (tag 13)
    fake_chunk = b"FORGED-CP-CHUNK-WIPE"
    body = struct.pack("<HQQQIIQI", group_id, 999999, 999, 0x12345678, 0, 1, len(fake_chunk), len(fake_chunk)) + fake_chunk
    return _encode_bus_frame(BUS_TAG_CHECKPOINT_CHUNK, body)


def _encode_forged_peer_add_frame() -> bytes:
    # Syntactically valid BusFrame.PeerAdd (tag 9) attempting to inject rogue peer 99
    host = b"127.0.0.1"
    body = struct.pack("<HHHH", 99, 31999, 31998, len(host)) + host
    return _encode_bus_frame(BUS_TAG_PEER_ADD, body)


def _assert_bus_probe_rejected(port: int, payload: bytes, label: str, forbidden: Sequence[bytes] = ()) -> None:
    s = socket.create_connection(("127.0.0.1", port), timeout=3.0)
    s.settimeout(2.0)
    received = bytearray()
    closed = False
    try:
        s.sendall(payload)
        while True:
            try:
                chunk = s.recv(65536)
            except (ConnectionResetError, BrokenPipeError):
                closed = True
                break
            except socket.timeout:
                break
            if not chunk:
                closed = True
                break
            received.extend(chunk)
    finally:
        s.close()

    for secret_tok in forbidden:
        assert secret_tok not in received, (
            f"SECURITY LEAK [{label}]: forbidden token {secret_tok!r} leaked in bus reply ({len(received)} bytes)!"
        )
    assert len(received) == 0, (
        f"SECURITY FAILURE [{label}]: expected 0 reply bytes on rejected bus frame, got {len(received)} bytes: {bytes(received[:64])!r}"
    )
    assert closed, f"SECURITY FAILURE [{label}]: server did not close unauthenticated/rejected bus connection!"


def _send_bus_status_probe_expect_reply(port: int, payload: bytes, expected_probe_id: int) -> Tuple[int, int]:
    s = socket.create_connection(("127.0.0.1", port), timeout=3.0)
    s.settimeout(3.0)
    buf = bytearray()
    try:
        s.sendall(payload)
        deadline = time.monotonic() + 3.0
        while len(buf) < BUS_HEADER_BYTES and time.monotonic() < deadline:
            chunk = s.recv(65536)
            if not chunk:
                raise AssertionError(f"valid BusAuth + StatusProbe closed prematurely with {len(buf)} bytes")
            buf.extend(chunk)
        assert len(buf) >= BUS_HEADER_BYTES, f"incomplete StatusReply header: {len(buf)} bytes"
        magic, ver, tag, reserved, body_len = struct.unpack_from("<IBBHI", buf, 0)
        assert magic == BUS_MAGIC and ver == BUS_VERSION and reserved == 0, (
            f"bad StatusReply header: magic={magic:#x} ver={ver} rsv={reserved}"
        )
        assert tag == BUS_TAG_STATUS_REPLY, f"expected BUS_TAG_STATUS_REPLY ({BUS_TAG_STATUS_REPLY}), got tag={tag}"
        total = BUS_HEADER_BYTES + body_len
        while len(buf) < total and time.monotonic() < deadline:
            chunk = s.recv(65536)
            if not chunk:
                raise AssertionError(f"truncated StatusReply body: got {len(buf)}/{total} bytes")
            buf.extend(chunk)
        assert len(buf) >= total, f"timed out reading StatusReply body: {len(buf)}/{total}"
        assert body_len >= 32, f"StatusReply body too short: {body_len}"
        r_probe_id, max_commit_op, _rec_groups, _max_admin_epoch, cnt = struct.unpack_from("<QQIQI", buf, BUS_HEADER_BYTES)
        assert r_probe_id == expected_probe_id, f"StatusReply probe_id mismatch: got {r_probe_id:#x}, want {expected_probe_id:#x}"
        return max_commit_op, cnt
    finally:
        s.close()


def test_section_6_cluster_bus_security(bin_path: str) -> None:
    print("\n==> [6/6] Cluster Bus Security & Raw Frame Rejection (Fail-Closed Boot + Raw Bus Probes + Replay)...", flush=True)

    # --- 6A: Fail-closed boot with --requirepass and NO --cluster-secret and NO --cluster-tls ---
    bad_dir = tempfile.mkdtemp(prefix="solen-ext-s6a-")
    bad_proc: Optional[subprocess.Popen] = None
    try:
        c0, c1, c2 = check_port(31800), check_port(31801), check_port(31802)
        b0, b1, b2 = check_port(31810), check_port(31820), check_port(31830)
        m0 = check_port(31840)
        peers_csv = f"0=127.0.0.1:{c0}:{b0},1=127.0.0.1:{c1}:{b1},2=127.0.0.1:{c2}:{b2}"
        bad_log = os.path.join(bad_dir, "badboot.log")
        with open(bad_log, "wb") as fh:
            bad_proc = subprocess.Popen(
                [
                    bin_path,
                    "--cluster-mode", "cluster",
                    "--host", "127.0.0.1",
                    "--port", str(c0),
                    "--cluster-port", str(b0),
                    "--metrics-port", str(m0),
                    "--node-id", "0",
                    "--cores", "1",
                    "--groups", "12",
                    "--rf", "3",
                    "--durability", "quorum-ram",
                    "--peers", peers_csv,
                    "--requirepass", "badbootpass",
                ],
                stdout=fh,
                stderr=subprocess.STDOUT,
            )
        try:
            rc = bad_proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            kill_proc(bad_proc, sig=signal.SIGKILL)
            raise AssertionError(
                f"P0-1 VIOLATION: cluster pod booted with --requirepass and NO --cluster-secret / --cluster-tls!\n"
                f"{tail_file(bad_log)}"
            )
        log_txt = tail_file(bad_log, 40)
        assert rc != 0, f"expected non-zero exit for --requirepass without cluster bus auth, got rc={rc}\n{log_txt}"
        low = log_txt.lower()
        assert any(tok in low for tok in ("cluster-secret", "cluster_secret", "cluster-tls", "mtls", "requirepass")), (
            f"missing clear error message explaining fail-closed cluster bus auth requirement:\n{log_txt}"
        )
        print(f"  [ok] 6A fail-closed boot: --requirepass without --cluster-secret/--cluster-tls exited rc={rc}", flush=True)
    finally:
        kill_proc(bad_proc, sig=signal.SIGKILL)
        shutil.rmtree(bad_dir, ignore_errors=True)

    # --- 6B: Raw cluster-bus TCP probes on authenticated 3-pod cluster ---
    cl = ClusterHarness(
        bin_path,
        num_slots_pods=3,
        base_client_port=31850,
        base_cluster_port=31860,
        base_metrics_port=31900,
        cores=1,
        groups=12,
        rf=3,
        durability="quorum-durable",
        proxy_mode=True,
        cluster_secret="bus-hmac-key-99",
        requirepass="secret99",
        label="s6b-bus-sec",
    )
    auth_s6: Tuple[Optional[str], str] = (None, "secret99")
    try:
        for nid in (0, 1, 2):
            cl.start_pod(nid, peer_ids=[0, 1, 2], join=False)
        for nid in (0, 1, 2):
            cl.assert_first_conn_noauth(nid, timeout=20.0)
        cl.wait_ready([0, 1, 2], timeout=35.0, auth=auth_s6)

        slot_map = cl.cluster_slots(0, auth=auth_s6)
        k_secret, _ = find_key_in_group("k_secret", 0, slot_map)
        assert cl.cmd_on(0, "SET", k_secret, "topsecret", auth=auth_s6) == "OK"
        assert cl.cmd_on(0, "GET", k_secret, auth=auth_s6) == b"topsecret"

        # Also verify transparent client proxying works on a password-protected cluster for keys on pod 1 & pod 2!
        for target_nid in (1, 2):
            prim_gs = [g["group_idx"] for g in slot_map if cl.nid_by_port(g["primary_port"]) == target_nid]
            assert prim_gs, f"no primary group on pod {target_nid}"
            k_px, _ = find_key_in_group(f"pxauth-{target_nid}", prim_gs[0], slot_map)
            assert cl.cmd_on(0, "SET", k_px, f"pxval-{target_nid}", auth=auth_s6) == "OK"
            assert cl.cmd_on(0, "GET", k_px, auth=auth_s6) == f"pxval-{target_nid}".encode()

        # Wait briefly for group-0 commit visibility on pod 0
        time.sleep(0.2)
        pod0_bus_port = cl.pods[0]["cluster_port"]
        forbidden_tokens = (b"secret99", b"topsecret", b"bus-hmac-key-99")

        # Probe 1: Raw CheckpointReq { group_id: 0, from_node: 65000 } with NO BusAuth -> rejected / 0 bytes!
        _assert_bus_probe_rejected(
            pod0_bus_port,
            _encode_checkpoint_req(0, 65000),
            "1: raw CheckpointReq without BusAuth",
            forbidden=forbidden_tokens,
        )

        # Probe 2: Empty-key BusAuth (HMAC-SHA256 with key b"") + CheckpointReq(0, 65000) -> rejected / 0 bytes!
        _assert_bus_probe_rejected(
            pod0_bus_port,
            _encode_bus_auth(b"", 65000, 1) + _encode_checkpoint_req(0, 65000),
            "2: empty-key BusAuth + CheckpointReq",
            forbidden=forbidden_tokens,
        )

        # Probe 3: Wrong-secret BusAuth + CheckpointReq(0, 1) -> rejected / 0 bytes!
        _assert_bus_probe_rejected(
            pod0_bus_port,
            _encode_bus_auth(b"wrong-secret", 1, 2) + _encode_checkpoint_req(0, 1),
            "3: wrong-secret BusAuth + CheckpointReq",
            forbidden=forbidden_tokens,
        )

        # Probe 4: Valid-secret BusAuth (node_id=1, nonce=12345) + StatusProbe -> gets valid StatusReply,
        # then REPLAY of that exact same (node_id=1, nonce=12345) on a second TCP connection -> REJECTED!
        probe_id = 0x501E1234
        valid_auth_12345 = _encode_bus_auth(b"bus-hmac-key-99", 1, 12345)
        status_probe = _encode_status_probe(probe_id)

        max_commit_op, group_cnt = _send_bus_status_probe_expect_reply(
            pod0_bus_port,
            valid_auth_12345 + status_probe,
            expected_probe_id=probe_id,
        )
        assert max_commit_op >= 1, f"expected max_commit_op >= 1 on StatusReply, got {max_commit_op}"

        # Replay exact same (node_id=1, nonce=12345) BusAuth on a second TCP connection -> MUST BE REJECTED!
        _assert_bus_probe_rejected(
            pod0_bus_port,
            valid_auth_12345 + status_probe,
            "4: replayed valid BusAuth (node_id=1, nonce=12345)",
            forbidden=forbidden_tokens,
        )

        # Probes 5..9: Raw forged Vsr (tag 1), CheckpointData (tag 3), GroupConfig (tag 7),
        # PeerAdd (tag 9), and CheckpointChunk (tag 13) frames over BOTH unauthenticated AND
        # wrong-secret connections -> MUST return 0 bytes, close socket, and leave cluster untouched!
        forged_frames = [
            ("Vsr(tag=1)", _encode_forged_vsr_frame(0, 99999, 1)),
            ("CheckpointData(tag=3)", _encode_forged_checkpoint_data_frame(0)),
            ("GroupConfig(tag=7)", _encode_forged_group_config_frame(0)),
            ("PeerAdd(tag=9)", _encode_forged_peer_add_frame()),
            ("CheckpointChunk(tag=13)", _encode_forged_checkpoint_chunk_frame(0)),
        ]
        for idx_f, (fname, fbytes) in enumerate(forged_frames):
            _assert_bus_probe_rejected(
                pod0_bus_port,
                fbytes,
                f"5.{idx_f}a: raw forged {fname} without BusAuth",
                forbidden=forbidden_tokens,
            )
            _assert_bus_probe_rejected(
                pod0_bus_port,
                _encode_bus_auth(b"wrong-secret", 1, 50000 + idx_f) + fbytes,
                f"5.{idx_f}b: wrong-secret BusAuth + forged {fname}",
                forbidden=forbidden_tokens,
            )

        # Verify cluster state is 100% unaffected after all forged frames (voters, keys, live writes, readiness)
        cl.wait_ready([0, 1, 2], timeout=10.0, auth=auth_s6)
        post_slots = cl.cluster_slots(0, auth=auth_s6)
        assert len(post_slots) == 12, f"CLUSTER SLOTS altered after forged bus frames: {post_slots!r}"
        for g in post_slots:
            v_nids = {cl.nid_by_port(g["primary_port"])} | {cl.nid_by_port(p) for p in g["replica_ports"]}
            assert v_nids == {0, 1, 2}, f"group {g['group_idx']} voters altered by forged bus frame: {v_nids}"
        assert cl.cmd_on(0, "GET", k_secret, auth=auth_s6) == b"topsecret"
        assert cl.cmd_on(0, "SET", k_secret, "still-healthy", auth=auth_s6) == "OK"
        for nid in (0, 1, 2):
            assert cl.cmd_on(nid, "GET", k_secret, auth=auth_s6) == b"still-healthy"
        print(
            f"  [ok] 6B raw bus probes: unauthed/empty-key/wrong-secret/replayed BusAuth + forged "
            f"Vsr/CheckpointData/GroupConfig/PeerAdd/CheckpointChunk all rejected with 0 bytes "
            f"(valid auth got StatusReply max_commit_op={max_commit_op}, groups={group_cnt})",
            flush=True,
        )
    except Exception:
        print(cl.tail_logs(), file=sys.stderr)
        raise
    finally:
        cl.cleanup()

    # --- 6C: Runtime ACL LOAD guard on unprotected 3-pod cluster (no --cluster-secret, no mTLS) ---
    cl6c = ClusterHarness(
        bin_path,
        num_slots_pods=3,
        base_client_port=31910,
        base_cluster_port=31915,
        base_metrics_port=31945,
        cores=1,
        groups=12,
        rf=3,
        durability="quorum-ram",
        proxy_mode=True,
        label="s6c-acl-load",
    )
    try:
        acl_file_path = os.path.join(cl6c.work_dir, "users.acl")
        with open(acl_file_path, "w", encoding="utf-8") as af:
            af.write("user default on nopass ~* +@all\n")
        cl6c.acl_file = acl_file_path

        for nid in (0, 1, 2):
            cl6c.start_pod(nid, peer_ids=[0, 1, 2], join=False)
        cl6c.wait_ready([0, 1, 2], timeout=35.0)

        assert cl6c.cmd_on(0, "SET", "aclguard:k1", "before_load") == "OK"
        assert cl6c.cmd_on(1, "GET", "aclguard:k1") == b"before_load"

        # Edit ACL file on disk to require a password, then send ACL LOAD -> MUST return -ERR!
        with open(acl_file_path, "w", encoding="utf-8") as af:
            af.write("user default on >newpass ~* +@all\n")
            af.flush()

        for nid in (0, 1):
            rep_load = cl6c.cmd_on(nid, "ACL", "LOAD")
            assert is_err(rep_load), (
                f"6C SECURITY VIOLATION: ACL LOAD enabling auth on unprotected cluster succeeded on pod {nid}: {rep_load!r}"
            )
            low_err = rep_load[1].lower()
            assert any(tok in low_err for tok in ("cluster-secret", "mtls", "auth", "bus")), (
                f"6C unexpected ACL LOAD rejection message on pod {nid}: {rep_load!r}"
            )

        # Wait past any periodic ACL hot-reload sweep and verify cluster STILL serves cleanly without wedging!
        time.sleep(1.2)
        cl6c.wait_ready([0, 1, 2], timeout=10.0)
        for nid in (0, 1, 2):
            assert cl6c.cmd_on(nid, "PING") == "PONG", f"6C pod {nid} wedged or enabled auth after rejected ACL LOAD!"
        assert cl6c.cmd_on(0, "SET", "aclguard:k2", "after_load") == "OK"
        for nid in (0, 1, 2):
            assert cl6c.cmd_on(nid, "GET", "aclguard:k1") == b"before_load"
            assert cl6c.cmd_on(nid, "GET", "aclguard:k2") == b"after_load"
        print(
            "  [ok] 6C runtime ACL LOAD guard on unprotected 3-pod cluster: rejected password-requiring ACL file with -ERR "
            "and cluster kept serving cleanly without wedging!",
            flush=True,
        )
    except Exception:
        print(cl6c.tail_logs(), file=sys.stderr)
        raise
    finally:
        cl6c.cleanup()

    # --- 6D: --cluster-secret-transition zero-downtime migration & fail-closed with --requirepass ---
    cl6d = ClusterHarness(
        bin_path,
        num_slots_pods=3,
        base_client_port=31950,
        base_cluster_port=31955,
        base_metrics_port=31985,
        cores=1,
        groups=12,
        rf=3,
        durability="quorum-ram",
        proxy_mode=True,
        label="s6d-transition",
    )
    try:
        # Boot pods 0 & 1 WITHOUT --cluster-secret, and pod 2 WITH --cluster-secret my-sec --cluster-secret-transition!
        cl6d.start_pod(0, peer_ids=[0, 1, 2], join=False, cluster_secret=None, cluster_secret_transition=False)
        cl6d.start_pod(1, peer_ids=[0, 1, 2], join=False, cluster_secret=None, cluster_secret_transition=False)
        cl6d.start_pod(2, peer_ids=[0, 1, 2], join=False, cluster_secret="my-sec", cluster_secret_transition=True)
        cl6d.wait_ready([0, 1, 2], timeout=35.0)

        smap_6d = cl6d.cluster_slots(2)
        assert len(smap_6d) == 12
        tags_6d = [find_hashtag_for_group(g, smap_6d, seed=f"tr{g}t") for g in range(12)]
        trans_kv: Dict[str, bytes] = {}
        for g in range(12):
            k_a = f"{{{tags_6d[g]}}}:from0:{g}"
            k_b = f"{{{tags_6d[g]}}}:from2:{g}"
            assert cl6d.cmd_on(0, "SET", k_a, f"v0-{g}") == "OK"
            assert cl6d.cmd_on(2, "SET", k_b, f"v2-{g}") == "OK"
            trans_kv[k_a] = f"v0-{g}".encode()
            trans_kv[k_b] = f"v2-{g}".encode()

        # Verify all 24 keys replicate across ALL 3 pods (0, 1, 2)
        dl_6d = time.monotonic() + 10.0
        while time.monotonic() < dl_6d:
            if all(cl6d.cmd_on(nid, "DBSIZE") == 24 for nid in (0, 1, 2)):
                break
            time.sleep(0.1)
        assert [cl6d.cmd_on(nid, "DBSIZE") for nid in (0, 1, 2)] == [24, 24, 24], (
            f"6D replication DBSIZE mismatch across transition cluster: {[cl6d.cmd_on(n, 'DBSIZE') for n in (0, 1, 2)]}"
        )
        for k, v in trans_kv.items():
            assert cl6d.cmd_on(2, "GET", k) == v
            assert cl6d.cmd_on(0, "GET", k) == v

        # Kill pod 0 so transition pod 2 + plaintext pod 1 MUST form quorum and serve reads & new writes!
        cl6d.kill9_pod(0)
        k_q = f"{{{tags_6d[0]}}}:quorum_after_k0"
        assert cl6d.exec_redir([2, 1], "SET", k_q, "ok_trans_quorum", max_attempts=80) == "OK"
        assert cl6d.exec_redir([1, 2], "GET", k_q, max_attempts=80) == b"ok_trans_quorum"
        for k, v in trans_kv.items():
            assert cl6d.exec_redir([2, 1], "GET", k, max_attempts=80) == v
        print(
            "  [ok] 6D-1 --cluster-secret-transition mixed cluster (pods 0,1 unauthed + pod 2 transition): "
            "CLUSTER READY, 24/24 keys replicated across all 3 pods, survived pod 0 SIGKILL!",
            flush=True,
        )
    except Exception:
        print(cl6d.tail_logs(), file=sys.stderr)
        raise
    finally:
        cl6d.cleanup()

    # 6D-2: Booting with BOTH --requirepass AND --cluster-secret-transition (without mTLS) MUST fail closed!
    bad_tr_dir = tempfile.mkdtemp(prefix="solen-ext-s6d-bad-")
    bad_tr_proc: Optional[subprocess.Popen] = None
    try:
        c0, c1, c2 = check_port(31990), check_port(31991), check_port(31992)
        b0, b1, b2 = check_port(31993), check_port(31994), check_port(31995)
        m0 = check_port(31996)
        peers_csv = f"0=127.0.0.1:{c0}:{b0},1=127.0.0.1:{c1}:{b1},2=127.0.0.1:{c2}:{b2}"
        bad_tr_log = os.path.join(bad_tr_dir, "bad-transition.log")
        with open(bad_tr_log, "wb") as fh:
            bad_tr_proc = subprocess.Popen(
                [
                    bin_path,
                    "--cluster-mode", "cluster",
                    "--host", "127.0.0.1",
                    "--port", str(c0),
                    "--cluster-port", str(b0),
                    "--metrics-port", str(m0),
                    "--node-id", "0",
                    "--cores", "1",
                    "--groups", "12",
                    "--rf", "3",
                    "--durability", "quorum-ram",
                    "--peers", peers_csv,
                    "--requirepass", "transbadpass",
                    "--cluster-secret", "my-sec",
                    "--cluster-secret-transition",
                ],
                stdout=fh,
                stderr=subprocess.STDOUT,
            )
        try:
            rc_tr = bad_tr_proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            kill_proc(bad_tr_proc, sig=signal.SIGKILL)
            raise AssertionError(
                f"6D-2 VIOLATION: pod booted with BOTH --requirepass AND --cluster-secret-transition (no mTLS)!\n"
                f"{tail_file(bad_tr_log)}"
            )
        log_tr = tail_file(bad_tr_log, 40)
        assert rc_tr != 0, (
            f"6D-2 expected non-zero exit for --requirepass + --cluster-secret-transition (no mTLS), got rc={rc_tr}\n{log_tr}"
        )
        low_tr = log_tr.lower()
        assert any(tok in low_tr for tok in ("transition", "cluster-secret", "requirepass", "mtls")), (
            f"6D-2 missing clear fail-closed error message:\n{log_tr}"
        )
        print(
            f"  [ok] 6D-2 fail-closed boot: --requirepass + --cluster-secret-transition (no mTLS) exited rc={rc_tr}",
            flush=True,
        )
    finally:
        kill_proc(bad_tr_proc, sig=signal.SIGKILL)
        shutil.rmtree(bad_tr_dir, ignore_errors=True)


# ---------------------------------------------------------------------------
# Runner Entrypoint
# ---------------------------------------------------------------------------

def main() -> int:
    ap = argparse.ArgumentParser(description="Solen extensive killer-features & multi-pod placement test suite")
    ap.add_argument("--bin", required=True, help="Path to solen binary")
    ap.add_argument(
        "--only",
        choices=["1", "2", "3", "4", "5", "6"],
        default=None,
        help="Run only a single section (1..6); default runs all 6 sections",
    )
    ns = ap.parse_args()
    if not os.path.isfile(ns.bin):
        print(f"ERROR: binary not found: {ns.bin}", file=sys.stderr)
        return 2

    sections = [
        ("1", "Multi-Core Parity (1C vs 4C)", test_section_1_multicore_parity),
        ("2", "Exact Placement & Convergence (3-Pod RF=3 moved & proxy 2C)", test_section_2_placement_and_convergence),
        ("3", "Full Serialization Matrix (1C, 4C & 3-Pod 2C -> RDBLOAD)", test_section_3_serialization_matrix),
        ("4", "5-Pod RF=3 Durable Admin State + Post-Compaction & --maxmemory Restart", test_section_4_5pod_durable_admin_state),
        ("5", "Primary SIGKILL Failover & Elastic Scale (3 -> 5 -> 3) w/ Auth", test_section_5_failover_and_elastic_scale),
        ("6", "Cluster Bus Security & Raw Frame Rejection (P0-1)", test_section_6_cluster_bus_security),
    ]

    results: List[Tuple[str, str, bool, float, str]] = []
    t_all = time.monotonic()
    for sid, name, fn in sections:
        if ns.only is not None and ns.only != sid:
            continue
        t0 = time.monotonic()
        try:
            fn(ns.bin)
            results.append((sid, name, True, time.monotonic() - t0, ""))
        except Exception as exc:
            tb = traceback.format_exc()
            print(f"  [FAIL] Section {sid} ({name}): {exc}\n{tb}", file=sys.stderr, flush=True)
            results.append((sid, name, False, time.monotonic() - t0, f"{type(exc).__name__}: {exc}"))

    print("\n================ EXTENSIVE SUITE SUMMARY ================", flush=True)
    passed = 0
    for sid, name, ok, dt, err in results:
        tag = "PASS" if ok else "FAIL"
        if ok:
            passed += 1
        extra = f" — {err}" if err else ""
        print(f"  [{tag}] Section {sid}: {name} ({dt:.2f}s){extra}", flush=True)
    print(f"Total: {passed}/{len(results)} sections passed in {time.monotonic() - t_all:.2f}s", flush=True)
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
