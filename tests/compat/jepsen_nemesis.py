#!/usr/bin/env python3
"""Jepsen-style linearizability & nemesis soak harness for solen.

Spawns a live multi-pod RF=3 solen cluster (1-core or 4-core; quorum-ram or
quorum-durable) and runs concurrent client threads performing versioned monotonic
register SET / INCR / GET operations while recording exact
`(invoke_t, ok_t, op, key, val)` histories.

Simultaneously, a nemesis thread injects real infrastructure faults:
  1. Rolling single-pod `kill -9` + blank-RAM restart (or disk restart in
     `quorum-durable`), waiting for `CLUSTER READY`.
  2. Live elastic scaling:
       `3 -> 6` (`CLUSTER SCALEUP`) -> verify balance & reads
       `6 -> 4` partial drain (`CLUSTER DRAINNODE "5,4"` + `CLUSTER SAFETOEXIT`)
       `4 -> 3` full drain (`CLUSTER DRAINNODE "3"` + `CLUSTER SAFETOEXIT`)
  3. When `--durability quorum-durable`: simultaneous ALL-POD `kill -9` + cold
     disk restart from segmented CRC32C WAL, followed by post-recovery writes.

Linearizability & durability verifier enforces:
  - ZERO lost acknowledged writes (100% of acked SET/INCR + seeded keys survive).
  - ZERO duplicate INCR return values (catches split-brain / lost increments).
  - ZERO stale or regressed reads on monotonic registers
    (`val_read >= max_previously_acked_val_for_key` for every op strictly
     preceding the read in real time).
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple


# ---------------------------------------------------------------------------
# CRC16 / Redis Cluster Hash-Slot
# ---------------------------------------------------------------------------

def _build_crc16_lut() -> Tuple[int, ...]:
    tbl: List[int] = []
    for i in range(256):
        crc = i << 8
        for _ in range(8):
            crc = (((crc << 1) ^ 0x1021) & 0xFFFF) if (crc & 0x8000) else ((crc << 1) & 0xFFFF)
        tbl.append(crc)
    return tuple(tbl)


_CRC16_LUT = _build_crc16_lut()


def redis_hash_slot(key: bytes | str) -> int:
    raw = key.encode("utf-8") if isinstance(key, str) else key
    s = raw.find(b"{")
    if s != -1:
        e = raw.find(b"}", s + 1)
        if e != -1 and e > s + 1:
            raw = raw[s + 1 : e]
    crc = 0
    for b in raw:
        crc = ((crc << 8) ^ _CRC16_LUT[((crc >> 8) ^ b) & 0xFF]) & 0xFFFF
    return crc & 0x3FFF


# ---------------------------------------------------------------------------
# Pure-stdlib RESP2 Client & Cluster Slot Router
# ---------------------------------------------------------------------------

class RespError(Exception):
    """RESP `-ERR` / `-MOVED` / `-ASK` / `-TRYAGAIN` server error."""


def _b(v: Any) -> bytes:
    if isinstance(v, bytes):
        return v
    if isinstance(v, str):
        return v.encode("utf-8")
    return str(v).encode("utf-8")


def encode_resp(*args: Any) -> bytes:
    out = [f"*{len(args)}\r\n".encode("ascii")]
    for a in args:
        raw = _b(a)
        out.append(f"${len(raw)}\r\n".encode("ascii"))
        out.append(raw)
        out.append(b"\r\n")
    return b"".join(out)


class RawRespConn:
    def __init__(self, host: str, port: int, timeout: float = 2.0) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self._sock: Optional[socket.socket] = None
        self._buf = bytearray()
        self._pos = 0

    def connect(self) -> None:
        self.close()
        s = socket.create_connection((self.host, self.port), timeout=self.timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.settimeout(self.timeout)
        self._sock = s
        self._buf.clear()
        self._pos = 0

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        self._sock = None
        self._buf.clear()
        self._pos = 0

    def _fill(self, need: int = 1) -> None:
        assert self._sock is not None
        while len(self._buf) - self._pos < need:
            if self._pos > 65536:
                del self._buf[: self._pos]
                self._pos = 0
            chunk = self._sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF from peer")
            self._buf.extend(chunk)

    def _read_line(self) -> bytes:
        while True:
            idx = self._buf.find(b"\r\n", self._pos)
            if idx != -1:
                line = bytes(self._buf[self._pos : idx])
                self._pos = idx + 2
                return line
            self._fill(len(self._buf) - self._pos + 1)

    def _read_exact(self, n: int) -> bytes:
        self._fill(n)
        out = bytes(self._buf[self._pos : self._pos + n])
        self._pos += n
        return out

    def _read_val(self) -> Any:
        line = self._read_line()
        if not line:
            raise RespError("empty RESP line")
        pfx = line[:1]
        body = line[1:]
        if pfx == b"+":
            return body
        if pfx == b"-":
            raise RespError(body.decode("utf-8", errors="replace"))
        if pfx == b":":
            return int(body)
        if pfx == b"$":
            n = int(body)
            if n < 0:
                return None
            data = self._read_exact(n)
            self._read_exact(2)
            return data
        if pfx == b"*":
            n = int(body)
            if n < 0:
                return None
            return [self._read_val() for _ in range(n)]
        raise RespError(f"unsupported RESP prefix: {pfx!r}")

    def execute(self, *args: Any) -> Any:
        if self._sock is None:
            self.connect()
        assert self._sock is not None
        self._sock.sendall(encode_resp(*args))
        return self._read_val()


class SharedTopology:
    """Thread-safe shared view of active pod addresses and slot->primary routing."""

    def __init__(self, initial_nodes: Sequence[Tuple[int, str, int]]) -> None:
        self._lock = threading.RLock()
        self._nodes: Dict[int, Tuple[str, int]] = {nid: (h, p) for nid, h, p in initial_nodes}
        self._slot_map: Dict[int, Tuple[str, int]] = {}

    def set_active_nodes(self, nodes: Dict[int, Tuple[str, int]]) -> None:
        with self._lock:
            self._nodes = dict(nodes)

    def add_node(self, nid: int, host: str, port: int) -> None:
        with self._lock:
            self._nodes[nid] = (host, port)

    def remove_node(self, nid: int) -> None:
        with self._lock:
            addr = self._nodes.pop(nid, None)
            if addr is not None:
                self._slot_map = {s: a for s, a in self._slot_map.items() if a != addr}

    def active_addrs(self) -> List[Tuple[str, int]]:
        with self._lock:
            return list(self._nodes.values())

    def update_slot(self, slot: int, addr: Tuple[str, int]) -> None:
        with self._lock:
            self._slot_map[slot] = addr

    def invalidate_addr(self, addr: Tuple[str, int]) -> None:
        with self._lock:
            self._slot_map = {s: a for s, a in self._slot_map.items() if a != addr}

    def route_for_slot(self, slot: int, rng: random.Random) -> Tuple[str, int]:
        with self._lock:
            addr = self._slot_map.get(slot)
            if addr is not None and addr in self._nodes.values():
                return addr
            addrs = list(self._nodes.values())
            if not addrs:
                raise RuntimeError("no active cluster nodes")
            return rng.choice(addrs)

    def refresh_slots_from_any(self) -> bool:
        addrs = self.active_addrs()
        for host, port in addrs:
            conn = RawRespConn(host, port, timeout=1.5)
            try:
                conn.connect()
                slots = conn.execute("CLUSTER", "SLOTS")
                if not isinstance(slots, list) or not slots:
                    continue
                new_map: Dict[int, Tuple[str, int]] = {}
                for entry in slots:
                    start, end = int(entry[0]), int(entry[1])
                    prim = entry[2]
                    paddr = (prim[0].decode("utf-8"), int(prim[1]))
                    for s in range(start, end + 1):
                        new_map[s] = paddr
                with self._lock:
                    self._slot_map = new_map
                return True
            except Exception:
                pass
            finally:
                conn.close()
        return False


class ThreadLocalClusterClient:
    """Per-worker RESP client supporting MOVED/ASK redirects and fault-tolerant retries."""

    def __init__(self, topo: SharedTopology, proxy_mode: bool, seed: int) -> None:
        self.topo = topo
        self.proxy_mode = proxy_mode
        self.rng = random.Random(seed)
        self._conns: Dict[Tuple[str, int], RawRespConn] = {}

    def _get_conn(self, addr: Tuple[str, int]) -> RawRespConn:
        c = self._conns.get(addr)
        if c is None:
            c = RawRespConn(addr[0], addr[1], timeout=2.0)
            self._conns[addr] = c
        return c

    def _drop_conn(self, addr: Tuple[str, int]) -> None:
        c = self._conns.pop(addr, None)
        if c is not None:
            c.close()

    def close(self) -> None:
        for c in self._conns.values():
            c.close()
        self._conns.clear()

    def execute_once_routed(
        self,
        key: str,
        args: Tuple[Any, ...],
        is_write: bool,
        max_redirects: int = 6,
    ) -> Tuple[str, Any]:
        """Executes a command, following deterministic MOVED/ASK redirects.

        Returns:
          ("ok", value)            - Operation definitively acknowledged by quorum/leader.
          ("failed", reason)       - Operation definitely did NOT execute (refused before send / MOVED exhaustion / TRYAGAIN).
          ("indeterminate", reason)- Bytes were sent on the wire and socket broke/timed out before reply.
        """
        slot = redis_hash_slot(key)
        if self.proxy_mode:
            addrs = self.topo.active_addrs()
            addr = self.rng.choice(addrs)
        else:
            addr = self.topo.route_for_slot(slot, self.rng)

        for _ in range(max_redirects):
            conn = self._get_conn(addr)
            sent = False
            try:
                if conn._sock is None:
                    conn.connect()
                assert conn._sock is not None
                wire = encode_resp(*args)
                conn._sock.sendall(wire)
                sent = True
                reply = conn._read_val()
                return ("ok", reply)
            except RespError as exc:
                msg = str(exc)
                if msg.startswith("MOVED "):
                    parts = msg.split()
                    hp = parts[2].rsplit(":", 1)
                    addr = (hp[0], int(hp[1]))
                    self.topo.update_slot(slot, addr)
                    continue
                if msg.startswith("ASK "):
                    parts = msg.split()
                    hp = parts[2].rsplit(":", 1)
                    ask_addr = (hp[0], int(hp[1]))
                    ask_conn = self._get_conn(ask_addr)
                    try:
                        ask_conn.execute("ASKING")
                        reply = ask_conn.execute(*args)
                        return ("ok", reply)
                    except Exception as ask_exc:
                        self._drop_conn(ask_addr)
                        return ("indeterminate" if is_write else "failed", f"ASK error: {ask_exc}")
                # Definite server-side rejection (TRYAGAIN / LOADING / CLUSTERDOWN / NOT_LEADER)
                return ("failed", msg)
            except (ConnectionRefusedError, TimeoutError, socket.timeout, ConnectionError, OSError) as exc:
                self._drop_conn(addr)
                self.topo.invalidate_addr(addr)
                if not sent:
                    # Never transmitted on the wire -> safe to try another active node for reads or mark failed
                    addrs = self.topo.active_addrs()
                    if addrs:
                        addr = self.rng.choice(addrs)
                    return ("failed", f"connect error: {exc}")
                # Sent bytes on the wire and lost reply -> write outcome is indeterminate!
                return ("indeterminate" if is_write else "failed", f"in-flight io error: {exc}")

        return ("failed", "redirect limit exceeded")


# ---------------------------------------------------------------------------
# History Recording & O(N log N) Linearizability Checker
# ---------------------------------------------------------------------------

@dataclass
class OpRecord:
    invoke_t: int
    ok_t: int
    op: str          # "set" | "incr" | "get"
    key: str
    val: Optional[int]
    status: str      # "ok" | "indeterminate"


@dataclass
class Violation:
    kind: str
    key: str
    detail: str


class HistoryLog:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.records: List[OpRecord] = []
        self.invoked_set_vals: Dict[str, List[Tuple[int, int]]] = {}  # key -> [(val, invoke_t)]
        self.total_failed_definite: int = 0

    def record_set_invocation(self, key: str, val: int, invoke_t: int) -> None:
        with self._lock:
            self.invoked_set_vals.setdefault(key, []).append((val, invoke_t))

    def record(self, rec: OpRecord) -> None:
        with self._lock:
            self.records.append(rec)
            if rec.op == "set" and rec.val is not None:
                self.invoked_set_vals.setdefault(rec.key, []).append((rec.val, rec.invoke_t))

    def record_definite_failure(self) -> None:
        with self._lock:
            self.total_failed_definite += 1


def verify_history_linearizability(
    history: HistoryLog,
    final_values: Dict[str, Optional[int]],
    set_keys: Sequence[str],
    incr_keys: Sequence[str],
) -> Tuple[List[Violation], Dict[str, Any]]:
    """Checks strict monotonic linearizability and zero lost acknowledged writes."""
    violations: List[Violation] = []
    by_key: Dict[str, List[OpRecord]] = {}
    ok_set = 0
    ok_incr = 0
    ok_get = 0
    indet_writes = 0

    for rec in history.records:
        by_key.setdefault(rec.key, []).append(rec)
        if rec.status == "ok":
            if rec.op == "set":
                ok_set += 1
            elif rec.op == "incr":
                ok_incr += 1
            elif rec.op == "get":
                ok_get += 1
        elif rec.status == "indeterminate":
            indet_writes += 1

    set_key_set = set(set_keys)
    incr_key_set = set(incr_keys)

    # 1. Per-key real-time monotonicity sweep-line (O(N log N)) + INCR uniqueness + provenance
    for key, ops in by_key.items():
        completed = [r for r in ops if r.status == "ok"]
        if not completed:
            continue

        # 1a. Duplicate INCR detector (split-brain / lost increment)
        if key in incr_key_set:
            seen_incr: Dict[int, OpRecord] = {}
            for r in completed:
                if r.op == "incr":
                    assert r.val is not None
                    if r.val in seen_incr:
                        prev = seen_incr[r.val]
                        violations.append(
                            Violation(
                                kind="DUPLICATE_INCR",
                                key=key,
                                detail=(
                                    f"INCR returned duplicate val={r.val} "
                                    f"(prev ok_t={prev.ok_t}, dup ok_t={r.ok_t})"
                                ),
                            )
                        )
                    else:
                        seen_incr[r.val] = r

        # 1b. Value provenance check for SWMR SET keys (every read value must have been invoked)
        if key in set_key_set:
            invoked_map: Dict[int, int] = {}
            for v, inv_t in history.invoked_set_vals.get(key, []):
                if v not in invoked_map or inv_t < invoked_map[v]:
                    invoked_map[v] = inv_t
            for r in completed:
                if r.op == "get" and r.val is not None and r.val != 0:
                    inv_t = invoked_map.get(r.val)
                    if inv_t is None:
                        violations.append(
                            Violation(
                                kind="PHANTOM_VALUE",
                                key=key,
                                detail=f"GET returned uninvoked value {r.val} at ok_t={r.ok_t}",
                            )
                        )
                    elif inv_t > r.ok_t:
                        violations.append(
                            Violation(
                                kind="FUTURE_READ",
                                key=key,
                                detail=f"GET observed val={r.val} (ok_t={r.ok_t}) before SET invoked (invoke_t={inv_t})",
                            )
                        )

        # 1c. Strict real-time monotonicity:
        # For every completed op B, let M = max(A.val for all completed A on `key` with A.ok_t < B.invoke_t).
        # Then:
        #   - GET:  B.val >= M  (catches stale leader reads & regressions)
        #   - INCR: B.val >  M  (catches lost increments / stale primary)
        #   - SET:  B.val >= M  (SWMR monotonic writes)
        by_ok = sorted(completed, key=lambda r: r.ok_t)
        by_invoke = sorted(completed, key=lambda r: r.invoke_t)

        j = 0
        max_completed_val = 0
        max_completed_op: Optional[OpRecord] = None
        for b in by_invoke:
            while j < len(by_ok) and by_ok[j].ok_t < b.invoke_t:
                av = by_ok[j].val if by_ok[j].val is not None else 0
                if av >= max_completed_val:
                    max_completed_val = av
                    max_completed_op = by_ok[j]
                j += 1

            bv = b.val if b.val is not None else 0
            if b.op == "incr":
                if bv <= max_completed_val:
                    violations.append(
                        Violation(
                            kind="STALE_OR_REGRESSED_INCR",
                            key=key,
                            detail=(
                                f"INCR returned {bv} (invoke_t={b.invoke_t}, ok_t={b.ok_t}) "
                                f"<= previously completed {max_completed_op.op if max_completed_op else '?'}="
                                f"{max_completed_val} (ok_t={max_completed_op.ok_t if max_completed_op else 0})"
                            ),
                        )
                    )
            else:  # get or set
                if bv < max_completed_val:
                    violations.append(
                        Violation(
                            kind="STALE_OR_REGRESSED_READ" if b.op == "get" else "REGRESSED_SET",
                            key=key,
                            detail=(
                                f"{b.op.upper()} observed {bv} (invoke_t={b.invoke_t}, ok_t={b.ok_t}) "
                                f"< previously completed {max_completed_op.op if max_completed_op else '?'}="
                                f"{max_completed_val} (ok_t={max_completed_op.ok_t if max_completed_op else 0})"
                            ),
                        )
                    )

        # 2. Zero lost acknowledged writes check against quiesced final cluster state
        max_acked_write = 0
        for r in completed:
            if r.op in ("set", "incr") and r.val is not None and r.val > max_acked_write:
                max_acked_write = r.val
        if max_acked_write > 0:
            fval = final_values.get(key)
            if fval is None or fval < max_acked_write:
                violations.append(
                    Violation(
                        kind="LOST_ACKNOWLEDGED_WRITE",
                        key=key,
                        detail=f"final value={fval} < max_acked_write={max_acked_write}",
                    )
                )

    stats = {
        "ok_set": ok_set,
        "ok_incr": ok_incr,
        "ok_get": ok_get,
        "ok_total": ok_set + ok_incr + ok_get,
        "indeterminate_writes": indet_writes,
        "definite_transient_failures": history.total_failed_definite,
        "violations_count": len(violations),
    }
    return violations, stats


# ---------------------------------------------------------------------------
# Multi-Pod Cluster Lifecycle & Nemesis Controller
# ---------------------------------------------------------------------------

def _port_is_free(port: int) -> bool:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", port))
        return True
    except OSError:
        return False
    finally:
        s.close()


def allocate_jepsen_port_base(cores: int) -> int:
    stride = max(10, cores + 4)
    needed = 100 + 6 * stride + 10
    start = 26000 + (os.getpid() % 80) * 150
    for cand in range(start, 55000, 100):
        # Check the exact client ports (0..5) and cluster port bands (6 * stride)
        ports = [cand + i for i in range(6)]
        for nid in range(6):
            cb = cand + 100 + nid * stride
            ports.extend(range(cb, cb + max(cores, 4)))
        if all(_port_is_free(p) for p in ports):
            return cand
    raise RuntimeError(f"failed to allocate port block of size {needed}")


@dataclass
class PodSpec:
    node_id: int
    host: str
    client_port: int
    cluster_port: int
    data_dir: str
    log_path: str
    proc: Optional[subprocess.Popen[bytes]] = None


class ClusterHarness:
    """Manages 3..6 solen pods with real kill -9, blank-RAM/WAL restarts, and elastic scaling."""

    def __init__(
        self,
        bin_path: str,
        cores: int,
        durability: str,
        proxy_mode: bool,
    ) -> None:
        self.bin_path = os.path.abspath(bin_path)
        self.cores = cores
        self.durability = durability
        self.proxy_mode = proxy_mode
        self.tmpdir = tempfile.mkdtemp(prefix="solen-jepsen-")
        self.base_port = allocate_jepsen_port_base(cores)
        self.stride = max(10, cores + 4)

        self.pods: Dict[int, PodSpec] = {}
        for nid in range(6):
            self.pods[nid] = PodSpec(
                node_id=nid,
                host="127.0.0.1",
                client_port=self.base_port + nid,
                cluster_port=self.base_port + 100 + nid * self.stride,
                data_dir=os.path.join(self.tmpdir, f"pod-{nid}-data"),
                log_path=os.path.join(self.tmpdir, f"pod-{nid}.log"),
            )
            os.makedirs(self.pods[nid].data_dir, exist_ok=True)

        self.topo = SharedTopology([(nid, self.pods[nid].host, self.pods[nid].client_port) for nid in range(3)])
        self._lock = threading.Lock()

    def peers_csv(self, node_ids: Sequence[int]) -> str:
        return ",".join(
            f"{nid}={self.pods[nid].host}:{self.pods[nid].client_port}:{self.pods[nid].cluster_port}"
            for nid in node_ids
        )

    def start_pod(self, nid: int, peer_ids: Sequence[int], join: bool = False) -> None:
        pod = self.pods[nid]
        args = [
            "--cluster-mode", "cluster",
            "--node-id", str(nid),
            "--cores", str(self.cores),
            "--rf", "3",
            "--durability", self.durability,
            "--peers", self.peers_csv(peer_ids),
        ]
        if self.durability != "quorum-ram":
            args.extend(["--data-dir", pod.data_dir])
        if self.proxy_mode:
            args.append("--proxy-redirects")
        if join:
            args.append("--join")

        with self._lock:
            log_f = open(pod.log_path, "ab")
            log_f.write(f"\n=== START pod {nid} (join={join}) at {time.time():.3f} ===\n".encode("utf-8"))
            log_f.flush()
            pod.proc = subprocess.Popen(
                [self.bin_path] + args,
                stdout=log_f,
                stderr=subprocess.STDOUT,
            )
            log_f.close()
        self.topo.add_node(nid, pod.host, pod.client_port)

    def kill9_pod(self, nid: int) -> None:
        pod = self.pods[nid]
        with self._lock:
            p = pod.proc
            if p is not None and p.poll() is None:
                try:
                    os.kill(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                try:
                    p.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    pass
            pod.proc = None

    def stop_pod_graceful(self, nid: int) -> None:
        pod = self.pods[nid]
        self.topo.remove_node(nid)
        with self._lock:
            p = pod.proc
            if p is not None and p.poll() is None:
                try:
                    p.terminate()
                    p.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait(timeout=2.0)
                except OSError:
                    pass
            pod.proc = None

    def wait_ping(self, nid: int, timeout_s: float = 20.0) -> None:
        pod = self.pods[nid]
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if pod.proc is None or pod.proc.poll() is not None:
                raise RuntimeError(f"pod {nid} exited prematurely:\n{self.tail_logs([nid])}")
            conn = RawRespConn(pod.host, pod.client_port, timeout=1.0)
            try:
                conn.connect()
                if conn.execute("PING") == b"PONG":
                    return
            except Exception:
                pass
            finally:
                conn.close()
            time.sleep(0.05)
        raise TimeoutError(f"timed out waiting for PING on pod {nid}:\n{self.tail_logs([nid])}")

    def wait_cluster_ready(self, node_ids: Sequence[int], timeout_s: float = 35.0) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            all_ok = True
            for nid in node_ids:
                pod = self.pods[nid]
                if pod.proc is None or pod.proc.poll() is not None:
                    raise RuntimeError(f"pod {nid} exited prematurely:\n{self.tail_logs(node_ids)}")
                conn = RawRespConn(pod.host, pod.client_port, timeout=1.5)
                try:
                    conn.connect()
                    rep = conn.execute("CLUSTER", "READY")
                    if rep != b"OK":
                        all_ok = False
                except Exception:
                    all_ok = False
                finally:
                    conn.close()
                if not all_ok:
                    break
            if all_ok:
                self.topo.refresh_slots_from_any()
                return
            time.sleep(0.1)
        raise TimeoutError(f"timed out waiting for CLUSTER READY on {list(node_ids)}:\n{self.tail_logs(node_ids)}")

    def admin_cmd(self, nid: int, *args: Any, timeout: float = 5.0) -> Any:
        pod = self.pods[nid]
        conn = RawRespConn(pod.host, pod.client_port, timeout=timeout)
        try:
            conn.connect()
            return conn.execute(*args)
        finally:
            conn.close()

    def wait_balanced_voters(self, expected_nodes: Set[int], timeout_s: float = 35.0) -> Dict[int, int]:
        """Waits until CLUSTER SLOTS shows every pod in `expected_nodes` hosting >= 1 group voter."""
        deadline = time.monotonic() + timeout_s
        port_to_nid = {self.pods[nid].client_port: nid for nid in self.pods}
        last_counts: Dict[int, int] = {}
        while time.monotonic() < deadline:
            try:
                slots = self.admin_cmd(0, "CLUSTER", "SLOTS")
                counts: Dict[int, int] = {nid: 0 for nid in expected_nodes}
                for entry in slots:
                    for node_info in entry[2:]:
                        p = int(node_info[1])
                        nid = port_to_nid.get(p)
                        if nid in counts:
                            counts[nid] += 1
                last_counts = counts
                if all(counts[nid] > 0 for nid in expected_nodes) and sum(counts.values()) == len(slots) * 3:
                    self.topo.refresh_slots_from_any()
                    return counts
            except Exception:
                pass
            time.sleep(0.15)
        raise TimeoutError(f"timed out waiting for balanced placement across {sorted(expected_nodes)}; last={last_counts}")

    def wait_balanced_primaries(self, expected_nodes: Set[int], timeout_s: float = 35.0) -> Dict[int, int]:
        """Waits until CLUSTER SLOTS shows primary leadership spread across every pod in `expected_nodes`."""
        deadline = time.monotonic() + timeout_s
        port_to_nid = {self.pods[nid].client_port: nid for nid in self.pods}
        last_counts: Dict[int, int] = {}
        while time.monotonic() < deadline:
            try:
                slots = self.admin_cmd(0, "CLUSTER", "SLOTS")
                counts: Dict[int, int] = {nid: 0 for nid in expected_nodes}
                for entry in slots:
                    if len(entry) >= 3:
                        p = int(entry[2][1])
                        nid = port_to_nid.get(p)
                        if nid in counts:
                            counts[nid] += 1
                last_counts = counts
                if all(counts[nid] > 0 for nid in expected_nodes) and sum(counts.values()) == len(slots):
                    self.topo.refresh_slots_from_any()
                    return counts
            except Exception:
                pass
            time.sleep(0.2)
        raise TimeoutError(
            f"timed out waiting for balanced primaries across {sorted(expected_nodes)}; last={last_counts}"
        )

    def wait_safe_to_exit(self, departing_ids: Sequence[int], check_nodes: Sequence[int], timeout_s: float = 40.0) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            all_safe = True
            for dep in departing_ids:
                for chk in check_nodes:
                    try:
                        res = self.admin_cmd(chk, "CLUSTER", "SAFETOEXIT", str(dep))
                        if res != 1:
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
        raise TimeoutError(
            f"timed out waiting for CLUSTER SAFETOEXIT on {list(departing_ids)}:\n{self.tail_logs(check_nodes)}"
        )

    def tail_logs(self, node_ids: Sequence[int]) -> str:
        out: List[str] = []
        for nid in node_ids:
            pod = self.pods[nid]
            try:
                with open(pod.log_path, "rb") as f:
                    lines = f.read().decode("utf-8", errors="replace").splitlines()
                out.append(f"--- pod {nid} ---\n" + "\n".join(lines[-20:]))
            except OSError:
                pass
        return "\n".join(out)

    def cleanup(self) -> None:
        for nid in list(self.pods.keys()):
            self.stop_pod_graceful(nid)
        shutil.rmtree(self.tmpdir, ignore_errors=True)


# ---------------------------------------------------------------------------
# Concurrent Client Workers & Nemesis Orchestrator
# ---------------------------------------------------------------------------

def run_jepsen(args: argparse.Namespace) -> int:
    if not os.path.isfile(args.bin):
        print(f"ERROR: solen binary not found: {args.bin}", file=sys.stderr)
        return 2

    print(
        f"=== solen Jepsen Linearizability & Nemesis Harness ===\n"
        f"  bin={args.bin} durability={args.durability} cores={args.cores} "
        f"routing={args.routing} duration={args.duration}s clients={args.clients}"
    )

    harness = ClusterHarness(
        bin_path=args.bin,
        cores=args.cores,
        durability=args.durability,
        proxy_mode=(args.routing == "proxy"),
    )

    history = HistoryLog()
    nemesis_events: List[Dict[str, Any]] = []
    nemesis_errors: List[str] = []
    stop_event = threading.Event()

    set_keys = [f"jepsen:set:{i}" for i in range(args.set_keys)]
    incr_keys = [f"jepsen:incr:{i}" for i in range(args.incr_keys)]
    seed_keys = [f"jepsen:seed:{i}" for i in range(args.seed_keys)]

    try:
        # 1. Boot initial 3-pod RF=3 cluster
        t_boot = time.monotonic()
        for nid in range(3):
            harness.start_pod(nid, peer_ids=[0, 1, 2], join=False)
        harness.wait_cluster_ready([0, 1, 2], timeout_s=30.0)
        print(f"[setup] 3-pod RF=3 cluster READY in {time.monotonic() - t_boot:.2f}s")

        # 2. Seed baseline static keys to verify 100% survival across all faults
        seed_client = ThreadLocalClusterClient(harness.topo, proxy_mode=(args.routing == "proxy"), seed=args.seed)
        try:
            for idx, sk in enumerate(seed_keys):
                expected = f"seed-val-{idx}"
                for _ in range(15):
                    st, _ = seed_client.execute_once_routed(sk, ("SET", sk, expected), is_write=True)
                    if st == "ok":
                        break
                    time.sleep(0.05)
                else:
                    raise RuntimeError(f"failed to seed key {sk}")
        finally:
            seed_client.close()
        print(f"[setup] seeded {len(seed_keys)} durability baseline keys")

        # Partition SWMR SET keys cleanly across writer threads (no two threads write same SET key)
        num_clients = max(2, args.clients)
        writer_set_buckets: List[List[str]] = [[] for _ in range(num_clients)]
        for idx, k in enumerate(set_keys):
            writer_set_buckets[idx % num_clients].append(k)

        def client_worker(worker_id: int) -> None:
            cli = ThreadLocalClusterClient(
                harness.topo,
                proxy_mode=(args.routing == "proxy"),
                seed=args.seed + worker_id * 7919,
            )
            rng = random.Random(args.seed + worker_id * 104729)
            owned_set_keys = writer_set_buckets[worker_id]
            next_set_ver: Dict[str, int] = {k: 1 for k in owned_set_keys}
            all_readable_keys = set_keys + incr_keys

            try:
                while not stop_event.is_set():
                    roll = rng.random()
                    if roll < 0.35 and owned_set_keys:
                        # SWMR monotonic versioned SET
                        key = rng.choice(owned_set_keys)
                        val = next_set_ver[key]
                        next_set_ver[key] = val + 1
                        t0 = time.monotonic_ns()
                        history.record_set_invocation(key, val, t0)
                        st, _ = cli.execute_once_routed(key, ("SET", key, str(val)), is_write=True)
                        t1 = time.monotonic_ns()
                        if st == "ok":
                            history.record(OpRecord(t0, t1, "set", key, val, "ok"))
                        elif st == "indeterminate":
                            history.record(OpRecord(t0, t1, "set", key, val, "indeterminate"))
                        else:
                            history.record_definite_failure()
                            time.sleep(0.005)
                    elif roll < 0.70 and incr_keys:
                        # MWMR atomic monotonic INCR
                        key = rng.choice(incr_keys)
                        t0 = time.monotonic_ns()
                        st, reply = cli.execute_once_routed(key, ("INCR", key), is_write=True)
                        t1 = time.monotonic_ns()
                        if st == "ok":
                            history.record(OpRecord(t0, t1, "incr", key, int(reply), "ok"))
                        elif st == "indeterminate":
                            history.record(OpRecord(t0, t1, "incr", key, None, "indeterminate"))
                        else:
                            history.record_definite_failure()
                            time.sleep(0.005)
                    else:
                        # Concurrent linearizable GET across all SET and INCR keys
                        key = rng.choice(all_readable_keys)
                        t0 = time.monotonic_ns()
                        st, reply = cli.execute_once_routed(key, ("GET", key), is_write=False)
                        t1 = time.monotonic_ns()
                        if st == "ok":
                            val = 0 if reply is None else int(reply)
                            history.record(OpRecord(t0, t1, "get", key, val, "ok"))
                        else:
                            history.record_definite_failure()
                            time.sleep(0.005)
            finally:
                cli.close()

        def log_nemesis(phase: str, detail: str) -> None:
            ts = time.monotonic() - start_t
            nemesis_events.append({"t_s": round(ts, 3), "phase": phase, "detail": detail})
            print(f"[nemesis +{ts:5.1f}s] {phase}: {detail}", flush=True)

        def nemesis_runner() -> None:
            try:
                # Warm up traffic briefly before first fault
                time.sleep(1.5)

                # --- Fault 1: Rolling single-pod kill -9 + blank-RAM/disk restart ---
                for victim in (1, 2):
                    log_nemesis("kill9_single", f"SIGKILL pod {victim}")
                    harness.kill9_pod(victim)
                    time.sleep(1.5)
                    log_nemesis("restart_single", f"restarting pod {victim} (durability={args.durability})")
                    harness.start_pod(victim, peer_ids=[0, 1, 2], join=False)
                    harness.wait_cluster_ready([0, 1, 2], timeout_s=35.0)
                    log_nemesis("ready_single", f"pod {victim} rejoined & CLUSTER READY")
                    time.sleep(1.0)

                # --- Fault 2: Live elastic scaling 3 -> 6 -> 4 -> 3 ---
                if not args.skip_scale:
                    log_nemesis("scaleup_3_to_6", "launching joining pods 3, 4, 5")
                    for nid in (3, 4, 5):
                        harness.start_pod(nid, peer_ids=[0, 1, 2, 3, 4, 5], join=True)
                    for nid in (3, 4, 5):
                        harness.wait_ping(nid, timeout_s=20.0)

                    new_csv = harness.peers_csv([3, 4, 5])
                    swaps = harness.admin_cmd(0, "CLUSTER", "SCALEUP", new_csv)
                    log_nemesis("scaleup_dispatched", f"CLUSTER SCALEUP scheduled {swaps} swaps")
                    counts = harness.wait_balanced_voters({0, 1, 2, 3, 4, 5}, timeout_s=45.0)
                    harness.wait_cluster_ready([0, 1, 2, 3, 4, 5], timeout_s=35.0)
                    prim_counts = harness.wait_balanced_primaries({0, 1, 2, 3, 4, 5}, timeout_s=35.0)
                    log_nemesis("scaleup_verified", f"6-pod cluster READY & balanced voters={counts} primaries={prim_counts}")
                    time.sleep(2.0)

                    # Partial drain 6 -> 4
                    log_nemesis("drain_6_to_4", "CLUSTER DRAINNODE 5,4")
                    sw_4 = harness.admin_cmd(0, "CLUSTER", "DRAINNODE", "5,4")
                    log_nemesis("drain_6_to_4_dispatched", f"scheduled {sw_4} swaps")
                    harness.wait_safe_to_exit([5, 4], [0, 1, 2, 3], timeout_s=45.0)
                    harness.stop_pod_graceful(5)
                    harness.stop_pod_graceful(4)
                    harness.wait_cluster_ready([0, 1, 2, 3], timeout_s=30.0)
                    log_nemesis("drain_6_to_4_done", "pods 5,4 exited cleanly; 4-pod cluster READY")
                    time.sleep(1.5)

                    # Full drain 4 -> 3
                    log_nemesis("drain_4_to_3", "CLUSTER DRAINNODE 3")
                    sw_3 = harness.admin_cmd(0, "CLUSTER", "DRAINNODE", "3")
                    log_nemesis("drain_4_to_3_dispatched", f"scheduled {sw_3} swaps")
                    harness.wait_safe_to_exit([3], [0, 1, 2], timeout_s=45.0)
                    harness.stop_pod_graceful(3)
                    harness.wait_cluster_ready([0, 1, 2], timeout_s=30.0)
                    log_nemesis("drain_4_to_3_done", "pod 3 exited cleanly; 3-pod cluster READY")
                    time.sleep(1.0)

                # --- Fault 3 (quorum-durable): Simultaneous ALL-POD kill -9 + cold disk restart ---
                if args.durability == "quorum-durable":
                    log_nemesis("kill9_all_pods", "simultaneous SIGKILL on pods 0, 1, 2")
                    for nid in (0, 1, 2):
                        harness.kill9_pod(nid)
                    time.sleep(0.6)
                    log_nemesis("cold_restart_all", "cold-restarting all 3 pods from disk WAL")
                    for nid in (0, 1, 2):
                        harness.start_pod(nid, peer_ids=[0, 1, 2], join=False)
                    harness.wait_cluster_ready([0, 1, 2], timeout_s=40.0)
                    log_nemesis("cold_restart_ready", "all 3 pods recovered from disk WAL & CLUSTER READY")
                    time.sleep(2.0)

                # Continue rolling kills until requested --duration has elapsed
                cycle = 0
                while time.monotonic() < end_t:
                    victim = cycle % 3
                    cycle += 1
                    log_nemesis("soak_kill9", f"rolling SIGKILL pod {victim}")
                    harness.kill9_pod(victim)
                    time.sleep(min(1.5, max(0.3, end_t - time.monotonic())))
                    harness.start_pod(victim, peer_ids=[0, 1, 2], join=False)
                    harness.wait_cluster_ready([0, 1, 2], timeout_s=35.0)
                    log_nemesis("soak_ready", f"pod {victim} recovered & READY")
                    if time.monotonic() < end_t:
                        time.sleep(min(1.5, max(0.0, end_t - time.monotonic())))
            except Exception as exc:
                nemesis_errors.append(f"{type(exc).__name__}: {exc}")

        start_t = time.monotonic()
        end_t = start_t + args.duration

        workers = [threading.Thread(target=client_worker, args=(i,), daemon=True) for i in range(num_clients)]
        nem_thread = threading.Thread(target=nemesis_runner, daemon=True)

        for w in workers:
            w.start()
        nem_thread.start()

        nem_thread.join()
        # Allow a brief post-nemesis traffic window before quiescing
        time.sleep(0.5)
        stop_event.set()
        for w in workers:
            w.join(timeout=10.0)

        elapsed = time.monotonic() - start_t

        if nemesis_errors:
            print(f"\n[ERROR] Nemesis encountered error(s): {nemesis_errors}", file=sys.stderr)
            print(harness.tail_logs([0, 1, 2]), file=sys.stderr)
            return 1

        # 3. Quiesced final verification across all registers and seeded keys
        harness.wait_cluster_ready([0, 1, 2], timeout_s=30.0)
        verify_client = ThreadLocalClusterClient(harness.topo, proxy_mode=(args.routing == "proxy"), seed=args.seed + 999)
        final_values: Dict[str, Optional[int]] = {}
        seed_losses = 0
        try:
            for idx, sk in enumerate(seed_keys):
                expected = f"seed-val-{idx}".encode("utf-8")
                got = None
                for _ in range(10):
                    st, val = verify_client.execute_once_routed(sk, ("GET", sk), is_write=False)
                    if st == "ok":
                        got = val
                        break
                    time.sleep(0.05)
                if got != expected:
                    seed_losses += 1

            for k in set_keys + incr_keys:
                for _ in range(10):
                    st, val = verify_client.execute_once_routed(k, ("GET", k), is_write=False)
                    if st == "ok":
                        final_values[k] = None if val is None else int(val)
                        break
                    time.sleep(0.05)
                else:
                    raise RuntimeError(f"failed final GET for {k}")
        finally:
            verify_client.close()

        # Check pod DBSIZE convergence across all 3 pods
        dbsizes = [int(harness.admin_cmd(nid, "DBSIZE")) for nid in (0, 1, 2)]

        # 4. Run O(N log N) linearizability + lost-write checker
        violations, stats = verify_history_linearizability(history, final_values, set_keys, incr_keys)

        if seed_losses > 0:
            violations.append(
                Violation(
                    kind="LOST_SEED_KEYS",
                    key="jepsen:seed:*",
                    detail=f"{seed_losses}/{len(seed_keys)} seeded baseline keys lost or corrupted",
                )
            )

        if len(set(dbsizes)) != 1:
            violations.append(
                Violation(
                    kind="REPLICA_DBSIZE_DIVERGENCE",
                    key="*",
                    detail=f"pod DBSIZEs diverged across RF=3 replicas: {dbsizes}",
                )
            )

        print("\n=== Jepsen Verification Report ===")
        print(f"  Elapsed duration:          {elapsed:.2f} s")
        print(f"  Completed ops:             {stats['ok_total']} (SET={stats['ok_set']}, INCR={stats['ok_incr']}, GET={stats['ok_get']})")
        print(f"  Throughput (ok ops/s):     {stats['ok_total'] / max(elapsed, 0.001):.1f} ops/s")
        print(f"  Indeterminate writes:      {stats['indeterminate_writes']}")
        print(f"  Transient fault retries:   {stats['definite_transient_failures']}")
        print(f"  Seeded keys intact:        {len(seed_keys) - seed_losses}/{len(seed_keys)}")
        print(f"  Pod DBSIZE convergence:    {dbsizes}")
        print(f"  Nemesis events executed:   {len(nemesis_events)}")
        print(f"  Linearizability violations:{len(violations)}")

        if args.report_json:
            report = {
                "config": {
                    "bin": args.bin,
                    "duration": args.duration,
                    "durability": args.durability,
                    "cores": args.cores,
                    "routing": args.routing,
                    "clients": num_clients,
                },
                "elapsed_s": round(elapsed, 3),
                "stats": stats,
                "seed_keys_total": len(seed_keys),
                "seed_keys_lost": seed_losses,
                "dbsizes": dbsizes,
                "nemesis_events": nemesis_events,
                "violations": [{"kind": v.kind, "key": v.key, "detail": v.detail} for v in violations[:100]],
            }
            with open(args.report_json, "w", encoding="utf-8") as f:
                json.dump(report, f, indent=2)

        if violations:
            print("\n[FAIL] Linearizability / durability violations detected:", file=sys.stderr)
            for v in violations[:20]:
                print(f"  - [{v.kind}] {v.key}: {v.detail}", file=sys.stderr)
            print(harness.tail_logs([0, 1, 2]), file=sys.stderr)
            return 1

        print("\n[PASS] ZERO lost acknowledged writes, ZERO stale/regressed reads, ZERO split-brain.")
        return 0
    finally:
        harness.cleanup()


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Jepsen-style linearizability & nemesis harness for solen")
    p.add_argument("--bin", default="target/solen", help="Path to solen binary")
    p.add_argument("--duration", type=float, default=30.0, help="Minimum soak duration in seconds")
    p.add_argument(
        "--durability",
        choices=["quorum-ram", "quorum-ram-wal", "quorum-durable"],
        default="quorum-ram",
        help="Durability tier (quorum-durable also runs simultaneous all-pod kill -9 cold recovery)",
    )
    p.add_argument("--cores", type=int, default=1, help="Cores per pod (e.g. 1 or 4)")
    p.add_argument("--routing", choices=["moved", "proxy"], default="moved", help="Cluster routing mode")
    p.add_argument("--clients", type=int, default=8, help="Concurrent client threads")
    p.add_argument("--set-keys", type=int, default=16, help="Number of SWMR versioned monotonic SET keys")
    p.add_argument("--incr-keys", type=int, default=16, help="Number of MWMR monotonic INCR keys")
    p.add_argument("--seed-keys", type=int, default=500, help="Number of pre-seeded durability baseline keys")
    p.add_argument("--seed", type=int, default=42, help="PRNG seed for deterministic client scheduling")
    p.add_argument("--skip-scale", action="store_true", help="Skip 3->6->4->3 scaling phase")
    p.add_argument("--report-json", default=None, help="Optional path to write JSON summary report")
    return p.parse_args(argv)


if __name__ == "__main__":
    sys.exit(run_jepsen(parse_args()))
