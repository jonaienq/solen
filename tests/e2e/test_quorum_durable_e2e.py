#!/usr/bin/env python3
"""
Real-disk durability & non-blocking reactor E2E verification suite for Solen.

Verifies every public durability guarantee on a real non-tmpfs filesystem:
  1. RF=3 12-group `quorum-durable` (1 core/pod): simultaneous all-3-pods `kill -9` under
     active 8-writer + 4-reader load + cold restart -> 0 lost acknowledged writes, 0 stale reads,
     and bounded non-blocking read latency while fsyncing.
  2. RF=3 12-group `quorum-durable` (1 core/pod): mid-flight primary `kill -9` during active
     writes -> failover continues -> full cluster `kill -9` + cold restart -> 0 lost acked
     writes (proves no client ever receives `+OK` before a quorum has synced to disk).
  3. RF=3 12-group `quorum-durable` multi-core (`--cores 2`): simultaneous all-3-pods `kill -9`
     under active writes + cold restart -> 0 lost acknowledged writes.
  4. Standalone `quorum-durable`: pipelined mixed `SET`/`GET`/bad-arity/`SET`/`QUIT` strict
     FIFO ordering + read-your-own-writes + off-thread `BGSAVE RDB` + `kill -9` cold restart.
"""

from __future__ import annotations

import argparse
import os
import platform
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# Fail-closed real-disk detector (never silently test durability on tmpfs)
# ---------------------------------------------------------------------------

def detect_fs_type(path: str) -> str:
    os.makedirs(path, exist_ok=True)
    if platform.system() == "Linux":
        r = subprocess.run(["findmnt", "-no", "FSTYPE", "-T", path], capture_output=True, text=True)
        if r.returncode == 0 and r.stdout.strip():
            return r.stdout.strip().lower()
        r2 = subprocess.run(["stat", "-f", "-c", "%T", path], capture_output=True, text=True)
        if r2.returncode == 0 and r2.stdout.strip():
            return r2.stdout.strip().lower()
    elif platform.system() == "Darwin":
        return "apfs"
    return "unknown"


def choose_real_disk_root(explicit: Optional[str]) -> str:
    if explicit:
        root = os.path.abspath(explicit)
    else:
        root = os.path.join(os.path.expanduser("~"), ".cache", "solen-e2e-durability")
    os.makedirs(root, exist_ok=True)
    fstype = detect_fs_type(root)
    if fstype in ("tmpfs", "ramfs", "devtmpfs", "unknown", ""):
        raise RuntimeError(
            f"REFUSING to run real-disk durability E2E on unverified/memory fs {fstype!r} ({root}); pass --data-root on real disk"
        )
    return root


# ---------------------------------------------------------------------------
# Minimal RESP2 TCP client (supports pipelining + timeouts)
# ---------------------------------------------------------------------------

class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.host = host
        self.port = port
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    @staticmethod
    def encode_cmd(*args: str) -> bytes:
        parts = [f"*{len(args)}\r\n".encode()]
        for a in args:
            b = a.encode("utf-8")
            parts.append(f"${len(b)}\r\n".encode())
            parts.append(b)
            parts.append(b"\r\n")
        return b"".join(parts)

    def _read_line(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF from solen")
            self.buf.extend(chunk)

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF from solen")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def read_reply(self):
        line = self._read_line()
        if not line:
            raise ProtocolError("empty RESP line")
        tag = line[:1]
        body = line[1:]
        if tag == b"+":
            return ("+", body.decode("utf-8", errors="replace"))
        if tag == b"-":
            return ("-", body.decode("utf-8", errors="replace"))
        if tag == b":":
            return (":", int(body))
        if tag == b"$":
            n = int(body)
            if n < 0:
                return ("$", None)
            data = self._read_exact(n)
            crlf = self._read_exact(2)
            assert crlf == b"\r\n"
            return ("$", data.decode("utf-8", errors="replace"))
        if tag == b"*":
            n = int(body)
            if n < 0:
                return ("*", None)
            return ("*", [self.read_reply() for _ in range(n)])
        raise RuntimeError(f"unexpected RESP tag {line!r}")

    def cmd(self, *args: str):
        self.sock.sendall(self.encode_cmd(*args))
        return self.read_reply()

    def pipeline(self, cmds: List[Tuple[str, ...]]) -> List[Tuple[str, object]]:
        wire = b"".join(self.encode_cmd(*c) for c in cmds)
        self.sock.sendall(wire)
        return [self.read_reply() for _ in cmds]


class ProtocolError(RuntimeError):
    pass


def find_free_ports(count: int) -> List[int]:
    socks = []
    ports = []
    try:
        for _ in range(count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.bind(("127.0.0.1", 0))
            ports.append(s.getsockname()[1])
            socks.append(s)
    finally:
        for s in socks:
            s.close()
    return ports


# ---------------------------------------------------------------------------
# Cluster harness helpers
# ---------------------------------------------------------------------------

def spawn_cluster_node(
    solen_bin: str,
    node_id: int,
    cports: List[int],
    bports: List[int],
    data_dir: str,
    cores: int,
    log_path: str,
) -> subprocess.Popen:
    peers = ",".join(f"{i}=127.0.0.1:{cports[i]}:{bports[i]}" for i in range(len(cports)))
    cmd = [
        solen_bin,
        "--cluster-mode", "cluster",
        "--node-id", str(node_id),
        "--host", "127.0.0.1",
        "--port", str(cports[node_id]),
        "--cluster-port", str(bports[node_id]),
        "--peers", peers,
        "--groups", "12",
        "--rf", "3",
        "--cores", str(cores),
        "--durability", "quorum-durable",
        "--proxy-redirects",
        "--data-dir", data_dir,
    ]
    lf = open(log_path, "ab")
    return subprocess.Popen(cmd, stdout=lf, stderr=subprocess.STDOUT)


def wait_cluster_ready(cports: List[int], timeout: float = 30.0) -> None:
    dl = time.monotonic() + timeout
    while time.monotonic() < dl:
        ok = 0
        for p in cports:
            try:
                c = RespClient("127.0.0.1", p, timeout=1.5)
                try:
                    t, v = c.cmd("CLUSTER", "READY")
                    if t == "+" and v == "OK":
                        ok += 1
                finally:
                    c.close()
            except Exception:
                pass
        if ok == len(cports):
            # Confirm an actual durable write commits cleanly before starting traffic.
            try:
                c = RespClient("127.0.0.1", cports[0], timeout=3.0)
                try:
                    t, v = c.cmd("SET", "__ready_probe__", "1")
                    if t == "+" and v == "OK":
                        return
                finally:
                    c.close()
            except Exception:
                pass
        time.sleep(0.15)
    raise TimeoutError(f"cluster on ports {cports} did not become ready within {timeout}s")


def kill_all(procs: List[Optional[subprocess.Popen]]) -> None:
    for p in procs:
        if p is not None and p.poll() is None:
            try:
                os.kill(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    for p in procs:
        if p is not None:
            try:
                p.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                pass


def read_all_acked(cports: List[int], acked: Dict[str, str], label: str) -> None:
    assert len(acked) > 0, f"[{label}] no writes were acknowledged before crash!"
    cli = RespClient("127.0.0.1", cports[0], timeout=5.0)
    missing = []
    mismatched = []
    retry_items: List[Tuple[str, str]] = []
    try:
        items = list(acked.items())
        batch = 64
        for i in range(0, len(items), batch):
            chunk = items[i : i + batch]
            reps = cli.pipeline([("GET", k) for k, _ in chunk])
            for (k, want), (t, got) in zip(chunk, reps):
                if t == "$" and got == want:
                    continue
                if t == "-" and ("TRYAGAIN" in str(got) or "MOVED" in str(got)):
                    retry_items.append((k, want))
                elif t == "$" and got is None:
                    missing.append((k, want))
                else:
                    mismatched.append((k, want, (t, got)))
        # Retry ONLY transient `-TRYAGAIN`/`-MOVED` replies (e.g. post-scale leader rebalance).
        dl = time.monotonic() + 10.0
        while retry_items and time.monotonic() < dl:
            time.sleep(0.05)
            next_retry: List[Tuple[str, str]] = []
            for k, want in retry_items:
                t, got = cli.cmd("GET", k)
                if t == "$" and got == want:
                    continue
                if t == "-" and ("TRYAGAIN" in str(got) or "MOVED" in str(got)):
                    next_retry.append((k, want))
                elif t == "$" and got is None:
                    missing.append((k, want))
                else:
                    mismatched.append((k, want, (t, got)))
            retry_items = next_retry
        for k, want in retry_items:
            mismatched.append((k, want, ("-", "TRYAGAIN_TIMEOUT")))
    finally:
        cli.close()
    if missing or mismatched:
        raise AssertionError(
            f"[{label}] DATA LOSS / CORRUPTION after cold restart! "
            f"acked={len(acked)} missing={len(missing)} (sample={missing[:5]}) "
            f"mismatched={len(mismatched)} (sample={mismatched[:5]})"
        )
    print(f"  [PASS] {label}: {len(acked)}/{len(acked)} acked writes recovered intact (0 lost, 0 stale)", flush=True)


# ---------------------------------------------------------------------------
# Test 1 & Test 3: Simultaneous all-3-pods `kill -9` under active writes
# ---------------------------------------------------------------------------

def find_free_bus_ports(count: int, stride: int) -> List[int]:
    """Allocates `count` non-overlapping base ports, each with `stride` consecutive free ports."""
    base = 24000 + (os.getpid() % 200) * 100
    chosen: List[int] = []
    cand = base
    while len(chosen) < count and cand + stride < 60000:
        socks = []
        ok = True
        try:
            for offset in range(stride):
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.bind(("127.0.0.1", cand + offset))
                socks.append(s)
        except OSError:
            ok = False
        finally:
            for s in socks:
                s.close()
        if ok:
            chosen.append(cand)
            cand += max(stride, 10)
        else:
            cand += max(stride, 4)
    if len(chosen) < count:
        raise RuntimeError(f"failed to allocate {count} bus port ranges of stride {stride}")
    return chosen


def run_all3_sigkill_test(solen_bin: str, data_root: str, cores: int) -> None:
    label = f"rf3-quorum-durable-{cores}c-all3-sigkill"
    print(f"\n=== Test ({label}) ===", flush=True)
    work = tempfile.mkdtemp(prefix=f"e2e-{label}-", dir=data_root)
    cports = find_free_ports(3)
    bports = find_free_bus_ports(3, max(cores, 1))

    procs: List[Optional[subprocess.Popen]] = [None, None, None]
    try:
        for nid in range(3):
            ndir = os.path.join(work, f"n{nid}")
            os.makedirs(ndir, exist_ok=True)
            procs[nid] = spawn_cluster_node(solen_bin, nid, cports, bports, ndir, cores, os.path.join(work, f"n{nid}.log"))
        wait_cluster_ready(cports)

        # Seed 24 keys across all 12 groups AND verify every group serves reads before traffic starts
        # (ensures all cores in multi-core mode have completed initial peer handshakes and leases).
        seed_cli = RespClient("127.0.0.1", cports[0], timeout=5.0)
        seed_keys = [f"rdseed:{i}" for i in range(24)]
        try:
            for sk in seed_keys:
                dl_s = time.monotonic() + 10.0
                while True:
                    t, v = seed_cli.cmd("SET", sk, f"v-{sk}")
                    if t == "+" and v == "OK":
                        break
                    if time.monotonic() >= dl_s:
                        raise AssertionError(f"seed SET failed for {sk}: {(t, v)}")
                    time.sleep(0.05)
            for sk in seed_keys:
                dl_r = time.monotonic() + 10.0
                while True:
                    t, v = seed_cli.cmd("GET", sk)
                    if t == "$" and v == f"v-{sk}":
                        break
                    if time.monotonic() >= dl_r:
                        raise AssertionError(f"seed GET failed for {sk}: {(t, v)}")
                    time.sleep(0.05)
        finally:
            seed_cli.close()

        stop_ev = threading.Event()
        acked: Dict[str, str] = {}
        acked_lock = threading.Lock()
        read_stats = {"ok": 0, "tryagain": 0, "max_ms": 0.0}
        read_lock = threading.Lock()

        def writer_worker(tid: int) -> None:
            cli: Optional[RespClient] = None
            seq = 0
            while not stop_ev.is_set():
                try:
                    if cli is None:
                        cli = RespClient("127.0.0.1", cports[tid % 3], timeout=2.0)
                    k = f"qd:{cores}c:t{tid}:i{seq}"
                    v = f"val-{tid}-{seq}"
                    t, rep = cli.cmd("SET", k, v)
                    if t == "+" and rep == "OK":
                        with acked_lock:
                            acked[k] = v
                        seq += 1
                except Exception:
                    if cli is not None:
                        cli.close()
                        cli = None
                    if not stop_ev.is_set():
                        time.sleep(0.02)
            if cli is not None:
                cli.close()

        def reader_worker(tid: int) -> None:
            cli: Optional[RespClient] = None
            idx = tid
            while not stop_ev.is_set():
                try:
                    if cli is None:
                        cli = RespClient("127.0.0.1", cports[tid % 3], timeout=2.0)
                    sk = seed_keys[idx % len(seed_keys)]
                    t0 = time.monotonic()
                    t, rep = cli.cmd("GET", sk)
                    dt_ms = (time.monotonic() - t0) * 1000.0
                    idx += 1
                    with read_lock:
                        if t == "$" and rep == f"v-{sk}":
                            read_stats["ok"] += 1
                            if dt_ms > read_stats["max_ms"]:
                                read_stats["max_ms"] = dt_ms
                        elif t == "-" and "TRYAGAIN" in str(rep):
                            read_stats["tryagain"] += 1
                except Exception:
                    if cli is not None:
                        cli.close()
                        cli = None
                    if not stop_ev.is_set():
                        time.sleep(0.02)
            if cli is not None:
                cli.close()

        threads = [threading.Thread(target=writer_worker, args=(i,), daemon=True) for i in range(8)]
        threads += [threading.Thread(target=reader_worker, args=(i,), daemon=True) for i in range(4)]
        for th in threads:
            th.start()

        # Run concurrent writes + reads until we have plenty of acked writes across all 12 groups.
        t_start = time.monotonic()
        while time.monotonic() - t_start < 3.5:
            with acked_lock:
                if len(acked) >= 400 and time.monotonic() - t_start >= 1.5:
                    break
            time.sleep(0.05)

        # Capture pre-kill read stats, then SIMULTANEOUSLY `kill -9` ALL 3 PODS while writers are active!
        with read_lock:
            pre_reads_ok = read_stats["ok"]
            pre_reads_max_ms = read_stats["max_ms"]
            pre_reads_tryagain = read_stats["tryagain"]
        print(
            f"  pre-kill: acked_writes={len(acked)}, reads_ok={pre_reads_ok}, "
            f"read_max_ms={pre_reads_max_ms:.1f}ms, tryagain={pre_reads_tryagain}",
            flush=True,
        )
        assert pre_reads_ok >= 50, f"expected active concurrent reads, got {pre_reads_ok}"
        assert pre_reads_tryagain == 0, f"unexpected -TRYAGAIN during steady-state writes: {pre_reads_tryagain}"
        assert pre_reads_max_ms < 500.0, f"reads stalled during quorum-durable fsyncs: max={pre_reads_max_ms:.1f}ms"

        # Simultaneous SIGKILL all 3 pods!
        for p in procs:
            if p is not None and p.poll() is None:
                os.kill(p.pid, signal.SIGKILL)
        stop_ev.set()
        for th in threads:
            th.join(timeout=3.0)
        for p in procs:
            if p is not None:
                p.wait(timeout=5.0)

        # Cold restart ALL 3 pods from disk!
        for nid in range(3):
            ndir = os.path.join(work, f"n{nid}")
            procs[nid] = spawn_cluster_node(solen_bin, nid, cports, bports, ndir, cores, os.path.join(work, f"n{nid}.log"))
        wait_cluster_ready(cports, timeout=30.0)
        read_all_acked(cports, acked, label)

        # N6 (multi-core): disconnect mid-gather during BGSAVE RDB MUST NOT leak rdb_gather_conn_id!
        if cores > 1:
            rdb_abort = os.path.join(work, "n6-abort.rdb")
            rdb_after = os.path.join(work, "n6-after.rdb")
            for _ in range(5):
                ab = RespClient("127.0.0.1", cports[0], timeout=2.0)
                ab.sock.sendall(RespClient.encode_cmd("BGSAVE", "RDB", rdb_abort))
                ab.close()
            time.sleep(0.25)
            chk_rdb = RespClient("127.0.0.1", cports[0], timeout=10.0)
            try:
                dl_rdb = time.monotonic() + 10.0
                last_r = None
                while time.monotonic() < dl_rdb:
                    last_r = chk_rdb.cmd("BGSAVE", "RDB", rdb_after)
                    if last_r[0] == "+":
                        break
                    time.sleep(0.1)
                assert last_r is not None and last_r[0] == "+", f"N6: BGSAVE RDB wedged after disconnect: {last_r}"
                assert os.path.isfile(rdb_after) and os.path.getsize(rdb_after) > 20
            finally:
                chk_rdb.close()
            print(f"  [PASS] {label}: N6 multi-core BGSAVE RDB disconnect cleanup verified", flush=True)

        # P1-5 (cluster RDBLOAD quorum durability): BGSAVE RDB -> FLUSHALL -> RDBLOAD on node 0 ->
        # IMMEDIATELY SIGKILL node 0 after RDBLOAD replies -> verify loaded keys on surviving pods 1 & 2!
        if cores == 1:
            cl_rdb = os.path.join(work, "cluster-p15.rdb")
            c0 = RespClient("127.0.0.1", cports[0], timeout=10.0)
            try:
                assert c0.cmd("FLUSHALL") == ("+", "OK")
                for i in range(40):
                    dl_w = time.monotonic() + 5.0
                    while True:
                        r = c0.cmd("SET", f"p15cl:{i}", f"v15-{i}")
                        if r == ("+", "OK"):
                            break
                        if time.monotonic() >= dl_w:
                            raise AssertionError(f"P1-5 seed SET failed: {r}")
                        time.sleep(0.05)
                assert c0.cmd("BGSAVE", "RDB", cl_rdb)[0] == "+"
                assert c0.cmd("FLUSHALL") == ("+", "OK")
                t_rl, n_rl = c0.cmd("RDBLOAD", cl_rdb)
                assert t_rl == ":" and isinstance(n_rl, int) and n_rl >= 1, f"P1-5 cluster RDBLOAD failed: {(t_rl, n_rl)}"
            finally:
                c0.close()
            # Immediately SIGKILL pod 0 right after RDBLOAD returns!
            assert procs[0] is not None
            os.kill(procs[0].pid, signal.SIGKILL)
            procs[0].wait(timeout=5.0)
            procs[0] = None
            # Verify loaded keys owned by pod 0's groups survived on pods 1 & 2!
            surv_ok = 0
            c1 = RespClient("127.0.0.1", cports[1], timeout=10.0)
            try:
                dl_v = time.monotonic() + 15.0
                for i in range(40):
                    while time.monotonic() < dl_v:
                        tg, vg = c1.cmd("GET", f"p15cl:{i}")
                        if tg == "$":
                            if vg == f"v15-{i}":
                                surv_ok += 1
                            break
                        time.sleep(0.05)
            finally:
                c1.close()
            assert surv_ok == n_rl, (
                f"P1-5 cluster RDBLOAD lost committed keys after primary SIGKILL: loaded={n_rl} survived={surv_ok}"
            )
            print(f"  [PASS] {label}: P1-5 cluster RDBLOAD quorum durability verified ({surv_ok} keys survived primary SIGKILL)", flush=True)
    finally:
        kill_all(procs)
        shutil.rmtree(work, ignore_errors=True)


# ---------------------------------------------------------------------------
# Test 2: Mid-flight primary `kill -9` -> failover -> full cluster `kill -9`
# ---------------------------------------------------------------------------

def run_mid_sync_primary_kill_test(solen_bin: str, data_root: str) -> None:
    label = "rf3-quorum-durable-mid-sync-primary-kill"
    print(f"\n=== Test ({label}) ===", flush=True)
    work = tempfile.mkdtemp(prefix=f"e2e-{label}-", dir=data_root)
    ports = find_free_ports(6)
    cports, bports = ports[:3], ports[3:]
    procs: List[Optional[subprocess.Popen]] = [None, None, None]
    try:
        for nid in range(3):
            ndir = os.path.join(work, f"n{nid}")
            os.makedirs(ndir, exist_ok=True)
            procs[nid] = spawn_cluster_node(solen_bin, nid, cports, bports, ndir, 1, os.path.join(work, f"n{nid}.log"))
        wait_cluster_ready(cports)

        stop_ev = threading.Event()
        acked: Dict[str, str] = {}
        acked_lock = threading.Lock()

        def writer_worker(tid: int) -> None:
            cli: Optional[RespClient] = None
            seq = 0
            # Route across nodes 1 & 2 (and node 0 before kill) so failover seamlessly continues!
            port_idx = tid % 3
            while not stop_ev.is_set():
                try:
                    if cli is None:
                        cli = RespClient("127.0.0.1", cports[port_idx], timeout=1.5)
                    k = f"midsync:t{tid}:i{seq}"
                    v = f"mv-{tid}-{seq}"
                    t, rep = cli.cmd("SET", k, v)
                    if t == "+" and rep == "OK":
                        with acked_lock:
                            acked[k] = v
                        seq += 1
                    elif t == "-":
                        # Retry on surviving node during failover.
                        port_idx = 1 + ((port_idx + 1) % 2)
                        cli.close()
                        cli = None
                except Exception:
                    if cli is not None:
                        cli.close()
                        cli = None
                    port_idx = 1 + ((port_idx + 1) % 2)
                    if not stop_ev.is_set():
                        time.sleep(0.02)
            if cli is not None:
                cli.close()

        threads = [threading.Thread(target=writer_worker, args=(i,), daemon=True) for i in range(12)]
        for th in threads:
            th.start()

        time.sleep(1.2)
        with acked_lock:
            before_kill = len(acked)
        # Kill node 0 mid-write (between WAL write and fsync / commit)!
        assert procs[0] is not None
        os.kill(procs[0].pid, signal.SIGKILL)
        procs[0].wait(timeout=5.0)
        procs[0] = None

        # Keep writing for 2.5s on the 2 surviving pods (proves failover commits on real disk!).
        time.sleep(2.5)
        with acked_lock:
            after_failover = len(acked)
        print(f"  acked before node-0 kill={before_kill}, after failover={after_failover}", flush=True)
        assert after_failover > before_kill + 20, (
            f"expected writes to continue after primary kill: before={before_kill}, after={after_failover}"
        )

        # Now SIGKILL the 2 surviving pods mid-write as well and cold-restart all 3!
        for nid in (1, 2):
            if procs[nid] is not None and procs[nid].poll() is None:
                os.kill(procs[nid].pid, signal.SIGKILL)
        stop_ev.set()
        for th in threads:
            th.join(timeout=3.0)
        for nid in (1, 2):
            if procs[nid] is not None:
                procs[nid].wait(timeout=5.0)

        for nid in range(3):
            ndir = os.path.join(work, f"n{nid}")
            procs[nid] = spawn_cluster_node(solen_bin, nid, cports, bports, ndir, 1, os.path.join(work, f"n{nid}.log"))
        wait_cluster_ready(cports, timeout=30.0)
        read_all_acked(cports, acked, label)
    finally:
        kill_all(procs)
        shutil.rmtree(work, ignore_errors=True)


# ---------------------------------------------------------------------------
# Test 4: Standalone `quorum-durable` pipelining, RYW, BGSAVE RDB & `kill -9`
# ---------------------------------------------------------------------------

def run_standalone_durable_test(solen_bin: str, data_root: str) -> None:
    label = "standalone-quorum-durable-pipeline-rdb-sigkill"
    print(f"\n=== Test ({label}) ===", flush=True)
    work = tempfile.mkdtemp(prefix=f"e2e-{label}-", dir=data_root)
    port = find_free_ports(1)[0]
    rdb_path = os.path.join(work, "dump.rdb")
    log_path = os.path.join(work, "sa.log")
    proc: Optional[subprocess.Popen] = None

    def start_sa() -> subprocess.Popen:
        lf = open(log_path, "ab")
        return subprocess.Popen(
            [
                solen_bin,
                "--host", "127.0.0.1",
                "--port", str(port),
                "--groups", "4",
                "--durability", "quorum-durable",
                "--data-dir", work,
            ],
            stdout=lf,
            stderr=subprocess.STDOUT,
        )

    def wait_sa() -> None:
        dl = time.monotonic() + 15.0
        while time.monotonic() < dl:
            try:
                c = RespClient("127.0.0.1", port, timeout=1.0)
                try:
                    if c.cmd("PING") == ("+", "PONG"):
                        return
                finally:
                    c.close()
            except Exception:
                time.sleep(0.05)
        raise TimeoutError("standalone solen did not start")

    try:
        proc = start_sa()
        wait_sa()

        # 1. Mixed pipeline: SET -> SET -> bad-arity SET -> GET -> SET -> QUIT (strict FIFO + RYW!)
        cli = RespClient("127.0.0.1", port, timeout=5.0)
        try:
            reps = cli.pipeline([
                ("SET", "sa:k1", "v1"),
                ("SET", "sa:k2", "v2"),
                ("SET", "sa:onlykey"),
                ("GET", "sa:k1"),
                ("GET", "sa:k2"),
                ("SET", "sa:k3", "v3"),
                ("GET", "sa:k3"),
                ("QUIT",),
            ])
            assert reps[0] == ("+", "OK"), f"rep0={reps[0]}"
            assert reps[1] == ("+", "OK"), f"rep1={reps[1]}"
            assert reps[2][0] == "-", f"expected arity error on rep2, got {reps[2]}"
            assert reps[3] == ("$", "v1"), f"RYW failed on sa:k1: {reps[3]}"
            assert reps[4] == ("$", "v2"), f"RYW failed on sa:k2: {reps[4]}"
            assert reps[5] == ("+", "OK"), f"rep5={reps[5]}"
            assert reps[6] == ("$", "v3"), f"RYW failed on sa:k3: {reps[6]}"
            assert reps[7] == ("+", "OK"), f"QUIT failed: {reps[7]}"
        finally:
            cli.close()

        # 2. Cross-socket pipelined batch + off-thread BGSAVE RDB + immediate SIGKILL!
        cli2 = RespClient("127.0.0.1", port, timeout=5.0)
        acked: Dict[str, str] = {"sa:k1": "v1", "sa:k2": "v2", "sa:k3": "v3"}
        try:
            batch_cmds = [("SET", f"sa:p:{i}", f"pv-{i}") for i in range(64)]
            batch_reps = cli2.pipeline(batch_cmds)
            for i, r in enumerate(batch_reps):
                assert r == ("+", "OK"), f"pipeline SET {i} failed: {r}"
                acked[f"sa:p:{i}"] = f"pv-{i}"

            t, msg = cli2.cmd("BGSAVE", "RDB", rdb_path)
            assert t == "+" and "RDB" in str(msg), f"BGSAVE RDB failed: {(t, msg)}"
            assert os.path.isfile(rdb_path) and os.path.getsize(rdb_path) > 20, "RDB file missing/empty"
        finally:
            cli2.close()

        # 3. P0-8 ACL pipeline bypass regression: restricted user pipelines allowed SET + GET +
        #    allowed SET + forbidden SET in ONE TCP write -> forbidden SET MUST return -NOPERM!
        adm = RespClient("127.0.0.1", port, timeout=5.0)
        try:
            assert adm.cmd("ACL", "SETUSER", "limited", "on", ">secret", "~allowed:*", "+set", "+get") == ("+", "OK")
        finally:
            adm.close()
        lim = RespClient("127.0.0.1", port, timeout=5.0)
        try:
            assert lim.cmd("AUTH", "limited", "secret") == ("+", "OK")
            acl_reps = lim.pipeline([
                ("SET", "allowed:0", "ok0"),
                ("GET", "allowed:0"),
                ("SET", "allowed:1", "ok1"),
                ("SET", "forbidden", "pwned"),
            ])
            assert acl_reps[0] == ("+", "OK"), f"P0-8 allowed:0 failed: {acl_reps[0]}"
            assert acl_reps[1] == ("$", "ok0"), f"P0-8 GET allowed:0 failed: {acl_reps[1]}"
            assert acl_reps[2] == ("+", "OK"), f"P0-8 allowed:1 failed: {acl_reps[2]}"
            assert acl_reps[3][0] == "-" and "NOPERM" in str(acl_reps[3][1]).upper(), (
                f"P0-8 ACL bypass! expected -NOPERM on forbidden SET, got {acl_reps[3]}"
            )
        finally:
            lim.close()
        adm2 = RespClient("127.0.0.1", port, timeout=5.0)
        try:
            assert adm2.cmd("GET", "forbidden") == ("$", None), "P0-8: forbidden key was written!"
            acked["allowed:0"] = "ok0"
            acked["allowed:1"] = "ok1"

            # 4. P1-4 queued special command: SET + BGSAVE RDB in ONE pipeline!
            rdb_path2 = os.path.join(work, "queued.rdb")
            q_reps = adm2.pipeline([
                ("SET", "sa:pre_rdb", "yes"),
                ("BGSAVE", "RDB", rdb_path2),
            ])
            assert q_reps[0] == ("+", "OK"), f"P1-4 SET failed: {q_reps[0]}"
            assert q_reps[1][0] == "+" and "RDB" in str(q_reps[1][1]), f"P1-4 queued BGSAVE RDB failed: {q_reps[1]}"
            assert os.path.isfile(rdb_path2) and os.path.getsize(rdb_path2) > 20, "P1-4 queued RDB missing"
            acked["sa:pre_rdb"] = "yes"

            # 5. P0-9 deadlock & cap check: 200 pipelined BGSAVE RDB commands MUST NOT deadlock!
            rdb_flood_path = os.path.join(work, "flood.rdb")
            flood_reps = adm2.pipeline([("BGSAVE", "RDB", rdb_flood_path) for _ in range(200)])
            assert len(flood_reps) == 200
            ok_cnt = sum(1 for t, m in flood_reps if t == "+")
            busy_cnt = sum(1 for t, m in flood_reps if t == "-" and "already in progress" in str(m))
            assert ok_cnt >= 1 and (ok_cnt + busy_cnt) == 200, (
                f"P0-9 unexpected BGSAVE RDB flood replies: ok={ok_cnt} busy={busy_cnt} sample={flood_reps[:5]}"
            )
            assert adm2.cmd("PING") == ("+", "PONG")

            # 6. P1-5 5,000 pipelined SETEX (non-batchable -> queued past 4,096): ZERO drops!
            setex_cli = RespClient("127.0.0.1", port, timeout=20.0)
            try:
                setex_reps = setex_cli.pipeline([("SETEX", f"p15:{i}", "300", f"sv{i}") for i in range(5000)])
                assert len(setex_reps) == 5000
                for idx, sr in enumerate(setex_reps):
                    assert sr == ("+", "OK"), f"P1-5 SETEX {idx} failed: {sr}"
                for chk in (0, 2500, 4096, 4999):
                    assert setex_cli.cmd("GET", f"p15:{chk}") == ("$", f"sv{chk}")
                    acked[f"p15:{chk}"] = f"sv{chk}"
            finally:
                setex_cli.close()

            # 7. P2-1 sync SAVE: snap-g0.bin MUST exist on disk IMMEDIATELY upon +OK!
            assert adm2.cmd("SAVE") == ("+", "OK")
            snap0 = os.path.join(work, "node-0", "snap-g0.bin")
            assert os.path.isfile(snap0) and os.path.getsize(snap0) > 32, (
                f"P2-1: SAVE returned +OK before {snap0} committed on disk!"
            )

            # 8. P2-B queued command drain on trailing parse error:
            #    (a) [SET, SETEX, unbalanced-quote inline] in ONE TCP write hits fallback `.Err(perr)`
            #        while SET is pending WAL flush and SETEX is queued in `c.queued_cmds`.
            #    (b) Both SET and SETEX MUST execute and reply +OK before the parse error!
            p2b = RespClient("127.0.0.1", port, timeout=5.0)
            try:
                raw_pipe = (
                    RespClient.encode_cmd("SET", "p2b:a", "1")
                    + RespClient.encode_cmd("SETEX", "p2b:b", "300", "2")
                    + b'SET "unterminated\r\n'
                )
                p2b.sock.sendall(raw_pipe)
                r0 = p2b.read_reply()
                r1 = p2b.read_reply()
                r2 = p2b.read_reply()
                assert r0 == ("+", "OK"), f"P2-B rep0={r0}"
                assert r1 == ("+", "OK"), f"P2-B rep1={r1}"
                assert r2[0] == "-", f"P2-B expected parse error on rep2, got {r2}"
            finally:
                p2b.close()
            assert adm2.cmd("GET", "p2b:a") == ("$", "1"), "P2-B: p2b:a missing"
            assert adm2.cmd("GET", "p2b:b") == ("$", "2"), "P2-B: queued SETEX p2b:b dropped on parse error!"
            acked["p2b:a"] = "1"
            acked["p2b:b"] = "2"
            # 10. P1-3: Pipelined `SET` + `RDBLOAD` while a 2nd writer is active -> SIGKILL -> verify!
            p13_rdb = os.path.join(work, "p13.rdb")
            assert adm2.cmd("SET", "p13:seed", "sval") == ("+", "OK")
            assert adm2.cmd("BGSAVE", "RDB", p13_rdb)[0] == "+"
            p13_cli = RespClient("127.0.0.1", port, timeout=10.0)
            p13_other = RespClient("127.0.0.1", port, timeout=10.0)
            try:
                p13_other.sock.sendall(RespClient.encode_cmd("SET", "p13:other", "ov"))
                p13_reps = p13_cli.pipeline([
                    ("SET", "p13:pre", "pv"),
                    ("RDBLOAD", p13_rdb),
                ])
                assert p13_other.read_reply() == ("+", "OK")
                assert p13_reps[0] == ("+", "OK"), f"P1-3 SET failed: {p13_reps[0]}"
                assert p13_reps[1][0] == ":" and isinstance(p13_reps[1][1], int) and p13_reps[1][1] >= 1, (
                    f"P1-3 pipelined RDBLOAD failed: {p13_reps[1]}"
                )
            finally:
                p13_cli.close()
                p13_other.close()
            acked["p13:seed"] = "sval"
            acked["p13:pre"] = "pv"
            acked["p13:other"] = "ov"
        finally:
            adm2.close()

        # SIGKILL immediately and cold-restart!
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=5.0)
        proc = start_sa()
        wait_sa()
        read_all_acked([port], acked, label)

        # 9. N7: SAVE alongside concurrent FLUSHALL MUST complete +OK (never hang)!
        flusher_stop = threading.Event()
        def flush_loop() -> None:
            fc = RespClient("127.0.0.1", port, timeout=5.0)
            try:
                for i in range(6):
                    if flusher_stop.is_set():
                        break
                    fc.cmd("SET", f"n7:{i}", "x" * 1024)
                    fc.cmd("FLUSHALL")
                    time.sleep(0.01)
            finally:
                fc.close()
        ft = threading.Thread(target=flush_loop, daemon=True)
        ft.start()
        sv = RespClient("127.0.0.1", port, timeout=10.0)
        try:
            for _ in range(4):
                assert sv.cmd("SAVE") == ("+", "OK"), "N7: SAVE failed or hung alongside FLUSHALL!"
        finally:
            flusher_stop.set()
            ft.join(timeout=5.0)
            sv.close()
        print(f"  [PASS] {label}: P2-B parse-error drain + N7 SAVE/FLUSHALL passed", flush=True)
    finally:
        if proc is not None and proc.poll() is None:
            os.kill(proc.pid, signal.SIGKILL)
            proc.wait(timeout=5.0)
        shutil.rmtree(work, ignore_errors=True)


# ---------------------------------------------------------------------------
# Test 5: Live RF=3 -> 5 -> 3 scaling with `quorum-durable` on real disk (P0-1 + P1-6)
# ---------------------------------------------------------------------------

def run_cluster_scale_3_5_3_durable_test(solen_bin: str, data_root: str, cores: int = 1) -> None:
    label = f"rf3-scale-3-5-3-quorum-durable-{cores}c"
    print(f"\n=== Test ({label}) ===", flush=True)
    work = tempfile.mkdtemp(prefix=f"e2e-{label}-", dir=data_root)
    cports = find_free_ports(5)
    bports = find_free_bus_ports(5, cores)
    procs: List[Optional[subprocess.Popen]] = [None, None, None, None, None]

    def spawn_joining(nid: int) -> subprocess.Popen:
        seed_peers = ",".join(
            f"{i}=127.0.0.1:{cports[i]}:{bports[i]}" for i in (0, 1, 2, nid)
        )
        cmd = [
            solen_bin,
            "--cluster-mode", "cluster",
            "--node-id", str(nid),
            "--host", "127.0.0.1",
            "--port", str(cports[nid]),
            "--cluster-port", str(bports[nid]),
            "--peers", seed_peers,
            "--join",
            "--groups", "12",
            "--rf", "3",
            "--cores", str(cores),
            "--durability", "quorum-durable",
            "--proxy-redirects",
            "--data-dir", os.path.join(work, f"n{nid}"),
        ]
        lf = open(os.path.join(work, f"n{nid}.log"), "ab")
        return subprocess.Popen(cmd, stdout=lf, stderr=subprocess.STDOUT)

    def wait_no_reconf(port: int, timeout: float = 45.0) -> None:
        dl = time.monotonic() + timeout
        while time.monotonic() < dl:
            try:
                c = RespClient("127.0.0.1", port, timeout=2.0)
                try:
                    t, v = c.cmd("CLUSTER", "INFO")
                    if t == "$" and isinstance(v, str):
                        if "reconfiguring_groups:0" in v and "cluster_state:ok" in v:
                            return
                finally:
                    c.close()
            except Exception:
                pass
            time.sleep(0.2)
        raise TimeoutError("reconfiguration did not converge within timeout")

    try:
        for nid in range(3):
            procs[nid] = spawn_cluster_node(
                solen_bin, nid, cports[:3], bports[:3],
                os.path.join(work, f"n{nid}"), cores, os.path.join(work, f"n{nid}.log"),
            )
        wait_cluster_ready(cports[:3], timeout=30.0)

        def set_with_retry(port: int, k: str, v: str) -> None:
            dl = time.monotonic() + 10.0
            last = None
            while time.monotonic() < dl:
                c = RespClient("127.0.0.1", port, timeout=5.0)
                try:
                    r = c.cmd("SET", k, v)
                    if r == ("+", "OK"):
                        return
                    last = r
                    if r[0] == "-" and ("TRYAGAIN" in str(r[1]) or "MOVED" in str(r[1])):
                        time.sleep(0.05)
                        continue
                    raise AssertionError(f"unexpected SET error for {k}: {r}")
                finally:
                    c.close()
            raise AssertionError(f"SET {k} timed out retrying; last={last}")

        acked: Dict[str, str] = {}
        for i in range(120):
            k = f"scale:pre:{i}"
            v = f"val-pre-{i}"
            set_with_retry(cports[0], k, v)
            acked[k] = v

        # Continuous background writer thread during 3 -> 5, mid-scale pod kill, and 5 -> 3!
        wr_stop = threading.Event()
        wr_lock = threading.Lock()
        wr_seq = [0]

        def scale_writer(tid: int) -> None:
            cli: Optional[RespClient] = None
            pidx = tid % 3
            while not wr_stop.is_set():
                try:
                    if cli is None:
                        cli = RespClient("127.0.0.1", cports[pidx], timeout=1.5)
                    with wr_lock:
                        idx = wr_seq[0]
                        wr_seq[0] += 1
                    k = f"scale:live:{tid}:{idx}"
                    v = f"vl-{tid}-{idx}"
                    t, rep = cli.cmd("SET", k, v)
                    if t == "+" and rep == "OK":
                        with wr_lock:
                            acked[k] = v
                    else:
                        pidx = (pidx + 1) % 3
                        cli.close()
                        cli = None
                        time.sleep(0.02)
                except Exception:
                    if cli is not None:
                        cli.close()
                        cli = None
                    pidx = (pidx + 1) % 3
                    if not wr_stop.is_set():
                        time.sleep(0.02)
            if cli is not None:
                cli.close()

        wr_threads = [threading.Thread(target=scale_writer, args=(i,), daemon=True) for i in range(4)]
        for wt in wr_threads:
            wt.start()

        # Scale 3 -> 5 (exercises ConfigChanged + LeaderChanged + GroupConfig under WAL + active writes!).
        for nid in (3, 4):
            procs[nid] = spawn_joining(nid)
        time.sleep(1.0)
        cli_s = RespClient("127.0.0.1", cports[0], timeout=10.0)
        try:
            new_csv = ",".join(f"{nid}=127.0.0.1:{cports[nid]}:{bports[nid]}" for nid in (3, 4))
            t, v = cli_s.cmd("CLUSTER", "SCALEUP", new_csv)
            assert t == ":" and isinstance(v, int) and v > 0, f"SCALEUP 3->5 failed: {(t, v)}"
        finally:
            cli_s.close()
        wait_no_reconf(cports[0], timeout=45.0)
        wait_cluster_ready(cports, timeout=30.0)

        # Mid-scale primary SIGKILL on pod 1 (forces ViewChange + GroupConfig under active writes!),
        # then restart pod 1 cleanly before draining 5 -> 3!
        assert procs[1] is not None
        os.kill(procs[1].pid, signal.SIGKILL)
        procs[1].wait(timeout=5.0)
        time.sleep(1.0)
        procs[1] = spawn_cluster_node(
            solen_bin, 1, cports[:3], bports[:3],
            os.path.join(work, "n1"), cores, os.path.join(work, "n1.log"),
        )
        wait_cluster_ready(cports, timeout=30.0)

        # Write 120 more keys across the 5-pod cluster (proves NO group silenced by ConfigChanged!).
        for i in range(120):
            k = f"scale:mid:{i}"
            v = f"val-mid-{i}"
            set_with_retry(cports[3], k, v)
            with wr_lock:
                acked[k] = v

        # Scale 5 -> 3 via DRAINNODE on nodes 4 and 3.
        cli_d = RespClient("127.0.0.1", cports[0], timeout=10.0)
        try:
            for nid in (4, 3):
                t, v = cli_d.cmd("CLUSTER", "DRAINNODE", str(nid))
                assert t in ("+", ":"), f"DRAINNODE {nid} failed: {(t, v)}"
                wait_no_reconf(cports[0], timeout=45.0)
                dl = time.monotonic() + 30.0
                while time.monotonic() < dl:
                    st_t, st_v = cli_d.cmd("CLUSTER", "SAFETOEXIT", str(nid))
                    if st_t == ":" and st_v == 1:
                        break
                    time.sleep(0.2)
                else:
                    raise TimeoutError(f"node {nid} never became SAFETOEXIT=1")
                if procs[nid] is not None:
                    os.kill(procs[nid].pid, signal.SIGKILL)
                    procs[nid].wait(timeout=5.0)
                    procs[nid] = None
        finally:
            cli_d.close()

        wr_stop.set()
        for wt in wr_threads:
            wt.join(timeout=3.0)
        wait_cluster_ready(cports[:3], timeout=30.0)
        read_all_acked(cports[:3], acked, label)
        print(f"  [{label}] 3->5->3 + live writers + pod-1 SIGKILL converged & all {len(acked)} keys verified!", flush=True)
    finally:
        kill_all(procs)
        shutil.rmtree(work, ignore_errors=True)


# ---------------------------------------------------------------------------
# Test 6: N2 regression — >64 MiB RDBLOAD in BOTH durability modes + SIGKILL
# ---------------------------------------------------------------------------

def run_big_rdbload_test(solen_bin: str, data_root: str) -> None:
    label = "standalone-rdbload-over-64mib-both-modes"
    print(f"\n=== Test ({label}) ===", flush=True)
    work = tempfile.mkdtemp(prefix=f"e2e-{label}-", dir=data_root)
    rdb_path = os.path.join(work, "big68m.rdb")
    num_keys = 136  # 136 * 512 KiB = 68 MiB > RX_WAL_MAX_STAGED_BYTES (64 MiB)!
    val_sz = 512 * 1024
    proc: Optional[subprocess.Popen] = None

    def start_sa(port: int, ddir: str, durability: str, log_name: str) -> subprocess.Popen:
        os.makedirs(ddir, exist_ok=True)
        lf = open(os.path.join(work, log_name), "ab")
        return subprocess.Popen(
            [
                solen_bin,
                "--host", "127.0.0.1",
                "--port", str(port),
                "--groups", "4",
                "--durability", durability,
                "--data-dir", ddir,
            ],
            stdout=lf,
            stderr=subprocess.STDOUT,
        )

    def wait_sa(port: int) -> None:
        dl = time.monotonic() + 20.0
        while time.monotonic() < dl:
            try:
                c = RespClient("127.0.0.1", port, timeout=1.0)
                try:
                    if c.cmd("PING") == ("+", "PONG"):
                        return
                finally:
                    c.close()
            except Exception:
                time.sleep(0.05)
        raise TimeoutError(f"standalone solen on {port} did not start")

    try:
        # Step 1: Produce a real >64 MiB RDB file once on an ephemeral source instance.
        src_port = find_free_ports(1)[0]
        proc = start_sa(src_port, os.path.join(work, "src"), "quorum-ram-wal", "src.log")
        wait_sa(src_port)
        cli = RespClient("127.0.0.1", src_port, timeout=30.0)
        try:
            for i in range(num_keys):
                ch = chr(ord("a") + (i % 26))
                val = f"{i:06d}:" + (ch * (val_sz - 7))
                assert cli.cmd("SET", f"big:{i}", val) == ("+", "OK")
            t, msg = cli.cmd("BGSAVE", "RDB", rdb_path)
            assert t == "+", f"failed generating >64MiB RDB: {(t, msg)}"
        finally:
            cli.close()
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=5.0)
        proc = None
        rdb_size = os.path.getsize(rdb_path)
        assert rdb_size > 64 * 1024 * 1024, f"expected RDB > 64 MiB, got {rdb_size} bytes"
        print(f"  generated {rdb_size / (1024 * 1024):.1f} MiB RDB fixture ({num_keys} keys)", flush=True)

        # Step 2: RDBLOAD >64 MiB in BOTH `quorum-durable` and `quorum-ram-wal`, write one more key,
        #         SIGKILL, cold-restart, and verify BOTH the big keys AND post-RDBLOAD key survive!
        for mode in ("quorum-durable", "quorum-ram-wal"):
            p = find_free_ports(1)[0]
            ddir = os.path.join(work, f"dst-{mode}")
            proc = start_sa(p, ddir, mode, f"dst-{mode}.log")
            wait_sa(p)
            c = RespClient("127.0.0.1", p, timeout=30.0)
            try:
                t, loaded = c.cmd("RDBLOAD", rdb_path)
                assert t == ":" and loaded == num_keys, f"[{mode}] RDBLOAD failed: {(t, loaded)}"
                assert c.cmd("SET", "post_big_rdb", f"survived-{mode}") == ("+", "OK")
                if mode == "quorum-ram-wal":
                    # Wait > 1.2s so async periodic fsync commits the tail before SIGKILL.
                    time.sleep(1.3)
            finally:
                c.close()
            os.kill(proc.pid, signal.SIGKILL)
            proc.wait(timeout=5.0)
            proc = start_sa(p, ddir, mode, f"dst-{mode}-reopen.log")
            wait_sa(p)
            c2 = RespClient("127.0.0.1", p, timeout=10.0)
            try:
                assert c2.cmd("GET", "post_big_rdb") == ("$", f"survived-{mode}"), (
                    f"[{mode}] N2 regression: post_big_rdb lost after >64 MiB RDBLOAD!"
                )
                for chk in (0, num_keys // 2, num_keys - 1):
                    ch = chr(ord("a") + (chk % 26))
                    want = f"{chk:06d}:" + (ch * (val_sz - 7))
                    t_g, v_g = c2.cmd("GET", f"big:{chk}")
                    assert t_g == "$" and v_g == want, f"[{mode}] big:{chk} corrupted/missing after restart!"
            finally:
                c2.close()
            os.kill(proc.pid, signal.SIGKILL)
            proc.wait(timeout=5.0)
            proc = None
            print(f"  [PASS] {label} [{mode}]: >64 MiB RDBLOAD + post write survived SIGKILL", flush=True)
    finally:
        if proc is not None and proc.poll() is None:
            os.kill(proc.pid, signal.SIGKILL)
            proc.wait(timeout=5.0)
        shutil.rmtree(work, ignore_errors=True)


def main() -> None:
    ap = argparse.ArgumentParser(description="Solen real-disk quorum-durable E2E verification")
    ap.add_argument("--solen-bin", default="./target/solen")
    ap.add_argument("--data-root", default=None)
    args = ap.parse_args()

    solen_bin = os.path.abspath(args.solen_bin)
    if not os.path.isfile(solen_bin):
        raise SystemExit(f"solen binary not found: {solen_bin}")
    data_root = choose_real_disk_root(args.data_root)
    print(f"Real-disk E2E root: {data_root} (fs={detect_fs_type(data_root)})", flush=True)

    run_standalone_durable_test(solen_bin, data_root)
    run_big_rdbload_test(solen_bin, data_root)
    run_all3_sigkill_test(solen_bin, data_root, cores=1)
    run_mid_sync_primary_kill_test(solen_bin, data_root)
    run_all3_sigkill_test(solen_bin, data_root, cores=2)
    run_cluster_scale_3_5_3_durable_test(solen_bin, data_root, cores=1)
    run_cluster_scale_3_5_3_durable_test(solen_bin, data_root, cores=2)
    print("\nALL 7 REAL-DISK QUORUM-DURABLE E2E TESTS PASSED!", flush=True)


if __name__ == "__main__":
    main()
