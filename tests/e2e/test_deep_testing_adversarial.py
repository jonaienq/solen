#!/usr/bin/env python3
"""Deep-Testing Live Adversarial E2E Suite (Layers 1, 2, 3, 5, 6, 7).

Exercises every P0 and high-impact P1 hardening fix against the real `solen`
binary across 1-core standalone (quorum-ram & quorum-durable), 4-core
standalone, and 3-pod RF=3 clusters (direct & --proxy-redirects).

Zero external dependencies (Python 3 stdlib only).

Usage:
  python3 tests/e2e/test_deep_testing_adversarial.py --bin target/solen
"""

from __future__ import annotations

import argparse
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
import urllib.request
from typing import Any, Dict, List, Optional, Sequence, Tuple


# ---------------------------------------------------------------------------
# Minimal RESP2 Client
# ---------------------------------------------------------------------------

class RespError(Exception):
    pass


def _b(v: Any) -> bytes:
    if isinstance(v, (bytes, bytearray)):
        return bytes(v)
    return str(v).encode("utf-8")


def encode_resp(*args: Any) -> bytes:
    parts = [f"*{len(args)}\r\n".encode("ascii")]
    for a in args:
        raw = _b(a)
        parts.append(f"${len(raw)}\r\n".encode("ascii"))
        parts.append(raw)
        parts.append(b"\r\n")
    return b"".join(parts)


class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 8.0):
        self.host = host
        self.port = port
        self.s = socket.create_connection((host, port), timeout=timeout)
        self.s.settimeout(timeout)
        self.buf = bytearray()

    def close(self) -> None:
        try:
            self.s.close()
        except OSError:
            pass

    def __enter__(self) -> "RespClient":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _fill(self, n: int) -> None:
        while len(self.buf) < n:
            chunk = self.s.recv(65536)
            if not chunk:
                raise ConnectionError("EOF from server")
            self.buf.extend(chunk)

    def _read_line(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                out = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return out
            chunk = self.s.recv(65536)
            if not chunk:
                raise ConnectionError("EOF from server while reading line")
            self.buf.extend(chunk)

    def read_reply(self, raise_err: bool = True) -> Any:
        line = self._read_line()
        if not line:
            raise ProtocolError("empty RESP line")
        t = line[:1]
        body = line[1:]
        if t == b"+":
            return body.decode("utf-8", errors="replace")
        if t == b"-":
            msg = body.decode("utf-8", errors="replace")
            if raise_err:
                raise RespError(msg)
            return RespError(msg)
        if t == b":":
            return int(body)
        if t == b"$":
            n = int(body)
            if n < 0:
                return None
            self._fill(n + 2)
            val = bytes(self.buf[:n])
            del self.buf[: n + 2]
            return val
        if t == b"*":
            n = int(body)
            if n < 0:
                return None
            return [self.read_reply(raise_err=False) for _ in range(n)]
        if t == b"_":
            return None
        raise RuntimeError(f"unsupported RESP prefix {line!r}")

    def cmd(self, *args: Any) -> Any:
        self.s.sendall(encode_resp(*args))
        return self.read_reply(raise_err=True)

    def cmd_allow_err(self, *args: Any) -> Any:
        self.s.sendall(encode_resp(*args))
        return self.read_reply(raise_err=False)

    def pipeline(self, cmds: Sequence[Sequence[Any]], raise_err: bool = False) -> List[Any]:
        wire = b"".join(encode_resp(*c) for c in cmds)
        self.s.sendall(wire)
        return [self.read_reply(raise_err=raise_err) for _ in cmds]


class ProtocolError(Exception):
    pass


# ---------------------------------------------------------------------------
# Process Harnesses (Standalone & 3-Pod RF=3 Cluster)
# ---------------------------------------------------------------------------

def pick_free_ports(count: int) -> List[int]:
    socks = []
    ports = []
    for _ in range(count):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.bind(("127.0.0.1", 0))
        ports.append(s.getsockname()[1])
        socks.append(s)
    for s in socks:
        s.close()
    return ports


def wait_ping(port: int, timeout: float = 10.0, auth: Optional[Tuple[str, str]] = None) -> None:
    dl = time.monotonic() + timeout
    last_err: Any = None
    while time.monotonic() < dl:
        try:
            with RespClient("127.0.0.1", port, timeout=1.5) as c:
                if auth:
                    c.cmd("AUTH", auth[0], auth[1])
                r = c.cmd("PING")
                if r == "PONG" or r == b"PONG":
                    return
        except Exception as e:
            last_err = e
            time.sleep(0.05)
    raise RuntimeError(f"solen on port {port} did not become ready: {last_err}")


class SolenStandalone:
    def __init__(
        self,
        bin_path: str,
        cores: int = 1,
        durability: str = "quorum-ram",
        use_data_dir: bool = False,
        data_dir: Optional[str] = None,
        extra_args: Sequence[str] = (),
        metrics: bool = False,
    ):
        self.bin_path = bin_path
        self.cores = cores
        self.durability = durability
        self.use_data_dir = use_data_dir
        self.owned_work = data_dir is None
        self.work = data_dir or tempfile.mkdtemp(prefix="solen-adv-sa-")
        ports = pick_free_ports(2 if metrics else 1)
        self.port = ports[0]
        self.metrics_port = ports[1] if metrics else 0
        self.extra_args = list(extra_args)
        self.proc: Optional[subprocess.Popen] = None
        self.log_path = os.path.join(self.work, f"solen-{self.port}.log")
        self._log_f = None

    def start(self, auth: Optional[Tuple[str, str]] = None) -> None:
        args = [
            self.bin_path,
            "--host", "127.0.0.1",
            "--port", str(self.port),
            "--cores", str(self.cores),
            "--groups", "12",
            "--durability", self.durability,
        ]
        if self.use_data_dir:
            dd = os.path.join(self.work, "data")
            os.makedirs(dd, exist_ok=True)
            args += ["--data-dir", dd]
        if self.metrics_port:
            args += ["--metrics-port", str(self.metrics_port)]
        args += self.extra_args
        self._log_f = open(self.log_path, "wb")
        self.proc = subprocess.Popen(args, stdout=self._log_f, stderr=subprocess.STDOUT)
        wait_ping(self.port, timeout=12.0, auth=auth)

    def stop(self, sig: int = signal.SIGTERM) -> int:
        rc = 0
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.send_signal(sig)
                try:
                    rc = self.proc.wait(timeout=8.0)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    rc = self.proc.wait(timeout=5.0)
            else:
                rc = self.proc.returncode
            self.proc = None
        if self._log_f is not None:
            self._log_f.close()
            self._log_f = None
        return rc

    def __enter__(self) -> "SolenStandalone":
        self.start()
        return self

    def __exit__(self, *_: Any) -> None:
        self.stop()
        if self.owned_work:
            shutil.rmtree(self.work, ignore_errors=True)

    def client(self, timeout: float = 8.0) -> RespClient:
        return RespClient("127.0.0.1", self.port, timeout=timeout)


class SolenCluster3:
    def __init__(self, bin_path: str, proxy_redirects: bool = False, extra_args: Sequence[str] = ()):
        self.bin_path = bin_path
        self.proxy_redirects = proxy_redirects
        self.extra_args = list(extra_args)
        self.work = tempfile.mkdtemp(prefix="solen-adv-cl-")
        ports = pick_free_ports(9)
        self.client_ports = ports[0:3]
        self.cluster_ports = ports[3:6]
        self.metrics_ports = ports[6:9]
        self.procs: List[subprocess.Popen] = []
        self._logs = []

    def __enter__(self) -> "SolenCluster3":
        peers = ",".join(
            f"{i}=127.0.0.1:{self.client_ports[i]}:{self.cluster_ports[i]}"
            for i in range(3)
        )
        secret_file = os.path.join(self.work, "cluster.secret")
        with open(secret_file, "w") as f:
            f.write("adv-cluster-secret-0123456789\n")
        for nid in range(3):
            log_f = open(os.path.join(self.work, f"pod-{nid}.log"), "wb")
            self._logs.append(log_f)
            args = [
                self.bin_path,
                "--cluster-mode", "cluster",
                "--node-id", str(nid),
                "--host", "127.0.0.1",
                "--port", str(self.client_ports[nid]),
                "--cluster-port", str(self.cluster_ports[nid]),
                "--metrics-port", str(self.metrics_ports[nid]),
                "--peers", peers,
                "--groups", "12",
                "--rf", "3",
                "--cores", "1",
                "--durability", "quorum-ram",
                "--cluster-secret-file", secret_file,
            ]
            if self.proxy_redirects:
                args.append("--proxy-redirects")
            args += self.extra_args
            self.procs.append(subprocess.Popen(args, stdout=log_f, stderr=subprocess.STDOUT))
        for p in self.client_ports:
            wait_ping(p, timeout=15.0)
        # Wait for all 12 groups to elect primaries
        dl = time.monotonic() + 15.0
        while time.monotonic() < dl:
            try:
                with RespClient("127.0.0.1", self.client_ports[0], timeout=2.0) as c:
                    r = c.cmd_allow_err("CLUSTER", "READY")
                    if not isinstance(r, RespError):
                        break
            except Exception:
                pass
            time.sleep(0.1)
        return self

    def __exit__(self, *_: Any) -> None:
        for proc in self.procs:
            if proc.poll() is None:
                proc.terminate()
        for proc in self.procs:
            try:
                proc.wait(timeout=6.0)
            except subprocess.TimeoutExpired:
                proc.kill()
        for f in self._logs:
            f.close()
        shutil.rmtree(self.work, ignore_errors=True)

    def client(self, nid: int = 0, timeout: float = 8.0) -> RespClient:
        return RespClient("127.0.0.1", self.client_ports[nid], timeout=timeout)


def crc64_redis(data: bytes) -> int:
    """Redis RDB CRC-64-Jones (little-endian 8 bytes)."""
    poly = 0x95AC9329AC4BC9B5
    crc = 0
    for byte in data:
        crc ^= byte
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ poly
            else:
                crc >>= 1
    return crc


def make_dump_payload(type_byte: int, body: bytes) -> bytes:
    raw = bytes([type_byte]) + body + struct.pack("<H", 11)
    crc = crc64_redis(raw)
    return raw + struct.pack("<Q", crc)


def _rdb_len(n: int) -> bytes:
    if n < 64:
        return bytes([n])
    if n < 16384:
        return bytes([0x40 | (n >> 8), n & 0xFF])
    return bytes([0x80]) + struct.pack(">I", n)


def _rdb_str(b: bytes) -> bytes:
    return _rdb_len(len(b)) + b


def assert_err(res: Any, substr: Optional[str] = None, ctx: str = "") -> None:
    assert isinstance(res, RespError), f"{ctx}: expected RespError, got {res!r}"
    if substr is not None:
        assert substr.lower() in str(res).lower(), f"{ctx}: expected {substr!r} in error {str(res)!r}"


def get_rss_kb(pid: int) -> int:
    out = subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)], text=True).strip()
    return int(out) if out else 0


def _contains_bytes(obj: Any, needle: bytes) -> bool:
    if isinstance(obj, (bytes, bytearray)):
        return needle in bytes(obj)
    if isinstance(obj, str):
        return needle.decode("utf-8", errors="ignore") in obj
    if isinstance(obj, (list, tuple)):
        return any(_contains_bytes(x, needle) for x in obj)
    return False


def find_hashtags_by_primary_pod(cl: SolenCluster3) -> Dict[int, str]:
    """Uses CLUSTER SLOTS + CLUSTER KEYSLOT to map every pod ID (0, 1, 2) to a hashtag whose primary is that pod."""
    port_to_pod = {cl.client_ports[i]: i for i in range(3)}
    with cl.client(0) as adm:
        slots = adm.cmd("CLUSTER", "SLOTS")
        assert isinstance(slots, list) and len(slots) > 0, f"unexpected CLUSTER SLOTS: {slots!r}"
        ranges: List[Tuple[int, int, int]] = []
        for entry in slots:
            s_start = int(entry[0])
            s_end = int(entry[1])
            primary_port = int(entry[2][1])
            assert primary_port in port_to_pod, f"unknown primary port {primary_port} in {entry!r}"
            ranges.append((s_start, s_end, port_to_pod[primary_port]))

        def owner_pod(slot: int) -> int:
            for lo, hi, pid in ranges:
                if lo <= slot <= hi:
                    return pid
            raise AssertionError(f"slot {slot} not found in CLUSTER SLOTS {ranges!r}")

        tags = [f"p{i}" for i in range(96)]
        keyslots = adm.pipeline([("CLUSTER", "KEYSLOT", f"{{{t}}}") for t in tags], raise_err=True)
        found: Dict[int, str] = {}
        for t, sl in zip(tags, keyslots):
            pid = owner_pod(int(sl))
            if pid not in found:
                found[pid] = t
            if len(found) == 3:
                break
        assert set(found.keys()) == {0, 1, 2}, f"did not cover all 3 pods via CLUSTER SLOTS: found={found!r}, ranges={ranges!r}"
        return found


# ---------------------------------------------------------------------------
# Group 1: L1 Hostile Boundary Inputs, Codec Bombs & P0-17
# ---------------------------------------------------------------------------

def test_group1_boundaries_and_codecs(bin_path: str) -> None:
    print("==> [Group 1] L1 Hostile Boundaries, Codecs, OOM Bombs, Slowlog & P0-17 (1C)", flush=True)
    with SolenStandalone(bin_path, cores=1, durability="quorum-ram", use_data_dir=False) as srv:
        with srv.client(timeout=10.0) as c:
            # 1a. u64::MAX / i64::MAX overflow probes (must NOT panic/crash)
            huge_u64 = "18446744073709551615"
            max_i64 = "9223372036854775807"
            c.cmd("HSET", "ov:h", "f1", "v1")
            c.cmd("SADD", "ov:s", "m1")
            c.cmd("ZADD", "ov:z", "1", "m1")
            for probe in [
                ("HSETEX", "ov:h", "EX", max_i64, "FIELDS", huge_u64, "f1", "v2"),
                ("HEXPIRE", "ov:h", max_i64, "FIELDS", huge_u64, "f1"),
                ("SEXPIRE", "ov:s", max_i64, "MEMBERS", huge_u64, "m1"),
                ("SPERSIST", "ov:s", "MEMBERS", huge_u64, "m1"),
                ("STTL", "ov:s", "MEMBERS", huge_u64, "m1"),
                ("ZTTL", "ov:z", "MEMBERS", huge_u64, "m1"),
                ("SEXPIREAT", "ov:s", max_i64, "MEMBERS", "1", "m1"),
                ("ZEXPIREAT", "ov:z", max_i64, "MEMBERS", "1", "m1"),
                ("COMMAND", "GETKEYS", "MSETEX", huge_u64, "k1", "v1"),
                ("ACL", "DRYRUN", "default", "EVAL", "return 1", huge_u64, "k1"),
                ("ACL", "DRYRUN", "default", "MSETEX", huge_u64, "k1", "v1"),
            ]:
                r = c.cmd_allow_err(*probe)
                # Must stay alive and reply cleanly
                assert c.cmd("PING") == "PONG", f"server died after {probe}"
            print("    [1a ok] u64::MAX/i64::MAX overflow probes survived cleanly", flush=True)

            # 1b. JSONPath self-mutation & exponential wildcard hang
            c.cmd("JSON.SET", "j:self", "$", '{"a":{"a":{"x":1}}}')
            r = c.cmd_allow_err("JSON.SET", "j:self", "$..a.a", '{"y":2}')
            assert not isinstance(r, RespError), f"JSON.SET $..a.a failed: {r}"
            c.cmd("JSON.SET", "j:arr", "$", "[[[]]]")
            r = c.cmd_allow_err("JSON.ARRAPPEND", "j:arr", "$..*", "1")
            assert not isinstance(r, RespError), f"JSON.ARRAPPEND $..* failed: {r}"
            # Nested depth-60 array + $..*..*..* must collapse and finish fast!
            deep = "[" * 60 + "1" + "]" * 60
            c.cmd("JSON.SET", "j:deep", "$", deep)
            t0 = time.monotonic()
            r_deep = c.cmd_allow_err("JSON.GET", "j:deep", "$..*..*..*..*..*")
            dt = time.monotonic() - t0
            assert dt < 2.0, f"JSONPath wildcard took too long: {dt:.2f}s"
            assert c.cmd("PING") == "PONG"
            print(f"    [1b ok] JSONPath self-mutation & wildcard collapse clean ({dt*1000:.1f}ms)", flush=True)

            # 1c. Stream u64::MAX rollover, saturating counters & multi-stream XREADGROUP atomicity
            c.cmd("XADD", "st:max", "18446744073709551614-18446744073709551615", "f", "v1")
            next_id = c.cmd("XADD", "st:max", "*", "f", "v2")
            assert next_id == b"18446744073709551615-0", f"expected seq rollover to MAX-0, got {next_id!r}"
            assert_err(
                c.cmd_allow_err("XSETID", "st:max", "18446744073709551615-0", "ENTRIESADDED", huge_u64),
                ctx="XSETID ENTRIESADDED u64::MAX rejected",
            )
            c.cmd("XSETID", "st:max", "18446744073709551615-0", "ENTRIESADDED", max_i64)
            id2 = c.cmd("XADD", "st:max", "*", "f", "v3")
            assert id2 == b"18446744073709551615-1", f"expected MAX-1 after XSETID i64::MAX, got {id2!r}"
            # Multi-stream XREADGROUP: stream 2 missing group must NOT consume stream 1!
            c.cmd("XADD", "st:a", "1-1", "k", "v1")
            c.cmd("XADD", "st:b", "1-1", "k", "v2")
            c.cmd("XGROUP", "CREATE", "st:a", "g1", "0")
            err_xg = c.cmd_allow_err("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", "st:a", "st:b", ">", ">")
            assert_err(err_xg, "NOGROUP", "multi-stream XREADGROUP missing group on stream 2")
            pend = c.cmd("XPENDING", "st:a", "g1")
            assert pend[0] == 0, f"stream 1 was partially mutated on failed multi-stream XREADGROUP! pending={pend!r}"
            print("    [1c ok] Stream u64::MAX rollover/saturation & multi-stream XREADGROUP atomicity", flush=True)

            # 1d. Lua ^ recursion depth cap, float truncation & oversized bulk error
            pow_expr = "return " + "^".join(["1"] * 120)
            r_pow = c.cmd_allow_err("EVAL", pow_expr, "0")
            assert_err(r_pow, ctx="Lua 120-deep ^ power recursion")
            assert c.cmd("EVAL", "return 2^3^2", "0") == 512
            assert c.cmd("EVAL", "return -1.5", "0") == -1, "Lua float truncation (-1.5 -> -1)"
            # >1 MiB bulk in redis.call / redis.pcall must error (never silently become false/nil)
            c.cmd("SET", "lua:big", b"X" * (1024 * 1024 + 64))
            r_call_big = c.cmd_allow_err("EVAL", "return redis.call('GET', KEYS[1])", "1", "lua:big")
            assert_err(r_call_big, "exceeds", "Lua redis.call >1MiB bulk")
            r_pcall_big = c.cmd("EVAL", "local r = redis.pcall('GET', KEYS[1]); return type(r) == 'table' and r.err or 'BAD'", "1", "lua:big")
            assert isinstance(r_pcall_big, bytes) and b"exceeds" in r_pcall_big, f"unexpected pcall reply: {r_pcall_big!r}"
            c.cmd("DEL", "lua:big")
            # C1-P1-4: FUNCTION LOAD top-level `return {'fake', 0}` MUST NOT spoof function registration!
            c.cmd_allow_err("FUNCTION", "LOAD", "REPLACE", "#!lua name=retex\nreturn {'fake', 0}\n")
            flist = c.cmd("FUNCTION", "LIST")
            assert not _contains_bytes(flist, b"fake"), f"C1-P1-4 REGRESSION: top-level return registered 'fake' in FUNCTION LIST: {flist!r}"
            assert_err(
                c.cmd_allow_err("FCALL", "fake", "0"),
                "Function not found",
                "C1-P1-4 FCALL spoofed 'fake'",
            )
            c.cmd_allow_err("FUNCTION", "DELETE", "retex")
            print("    [1d ok] Lua ^ depth cap, trunc(-1.5)==-1, >1MiB bulk error & FUNCTION LOAD return spoof blocked", flush=True)

            # 1e. VectorSet 1M-node RESTORE OOM bomb, scaled L2 norm 1e20, RDB NaN ZSet, SORT cap
            c.cmd("VADD", "vec:big", "VALUES", "2", "1e20", "1e20", "el1")
            c.cmd("VADD", "vec:big", "VALUES", "2", "1e20", "0", "el2")
            dumped_vec = c.cmd("DUMP", "vec:big")
            assert isinstance(dumped_vec, bytes) and len(dumped_vec) > 56
            c.cmd("RESTORE", "vec:restored", "0", dumped_vec, "REPLACE")
            assert c.cmd("COPY", "vec:restored", "vec:copied", "REPLACE") == 1
            vsim = c.cmd("VSIM", "vec:copied", "VALUES", "2", "1e20", "1e20", "WITHSCORES")
            assert len(vsim) >= 2 and vsim[0] == b"el1", f"unexpected VSIM after 1e20 roundtrip: {vsim!r}"
            # Real tampered 1M-node VectorSet RESTORE OOM bomb:
            # Inside SLVS binary header (src/vector_hnsw.blood): magic(4)+ver(1)+dim(4)+m(4)+ef(4)+quant(1)+has_ep(1)+ep(4)+max_lvl(4)+live(8)+rng(8) = 43 bytes -> num_nodes u32_le at +43.
            orig_crc = struct.unpack_from("<Q", dumped_vec, len(dumped_vec) - 8)[0]
            assert crc64_redis(dumped_vec[:-8]) == orig_crc, "Python CRC64 mismatch against live DUMP"
            slvs_off = dumped_vec.find(b"SLVS")
            assert slvs_off != -1, f"SLVS header not found in VectorSet DUMP ({len(dumped_vec)}B)"
            assert dumped_vec[slvs_off + 4] == 1, f"unexpected SLVS version {dumped_vec[slvs_off + 4]}"
            orig_nodes = struct.unpack_from("<I", dumped_vec, slvs_off + 43)[0]
            assert orig_nodes == 2, f"expected 2 nodes in dumped VectorSet, got {orig_nodes}"
            tampered_vec = bytearray(dumped_vec)
            struct.pack_into("<I", tampered_vec, slvs_off + 43, 1_000_000)
            new_crc = crc64_redis(bytes(tampered_vec[:-8]))
            struct.pack_into("<Q", tampered_vec, len(tampered_vec) - 8, new_crc)
            rss_before = get_rss_kb(srv.proc.pid)
            r_vec_bomb = c.cmd_allow_err("RESTORE", "vec:oom_bomb", "0", bytes(tampered_vec), "REPLACE")
            assert_err(r_vec_bomb, ctx="RESTORE tampered 1M-node VectorSet OOM bomb")
            # Also reject RDB ZSET2 (type 5) with NaN score
            nan_zset_body = _rdb_len(1) + _rdb_str(b"a") + struct.pack("<d", float("nan"))
            r_nan = c.cmd_allow_err("RESTORE", "z:nan", "0", make_dump_payload(5, nan_zset_body), "REPLACE")
            assert_err(r_nan, ctx="RESTORE NaN ZSet")
            rss_after = get_rss_kb(srv.proc.pid)
            assert rss_after - rss_before < 10 * 1024, f"RSS spiked by {rss_after - rss_before}KB (>= 10MiB) on VectorSet OOM bomb"
            # SORT with huge GET expansion (exceeding 64 MiB output) must error cleanly
            # Create 140 items in list, each referencing a 512KB key -> 70 MiB > 64 MiB cap
            big512 = b"S" * (512 * 1024)
            c.cmd("SET", "sort:bigval", big512)
            c.pipeline([("RPUSH", "sort:list", "bigval")] * 140)
            r_sort_oom = c.cmd_allow_err("SORT", "sort:list", "ALPHA", "GET", "sort:*")
            assert_err(r_sort_oom, ctx="SORT >64MiB output cap")
            c.cmd("DEL", "sort:bigval", "sort:list")
            print(f"    [1e ok] VectorSet 1e20 roundtrip, tampered 1M-node VectorSet OOM bomb rejected (RSS +{max(0, rss_after - rss_before)}KB), NaN ZSet & SORT cap", flush=True)

            # 1f. No-op ZADD WATCH + expired per-member TTL pruning
            c.cmd("ZADD", "wz:k", "10", "m1")
            with srv.client() as c2:
                assert c.cmd("WATCH", "wz:k") == "OK"
                # Re-inserting identical score is a no-op -> must NOT abort WATCH!
                assert c2.cmd("ZADD", "wz:k", "10", "m1") == 0
                assert c.cmd("MULTI") == "OK"
                assert c.cmd("SET", "wz:ok", "1") == "QUEUED"
                assert c.cmd("EXEC") == ["OK"], "no-op ZADD falsely aborted WATCH!"
            c.cmd("SADD", "ttl:s", "live", "die")
            c.cmd("SEXPIRE", "ttl:s", "1", "MEMBERS", "1", "die")
            c.cmd("ZADD", "ttl:z", "1", "live", "2", "die")
            c.cmd("ZEXPIRE", "ttl:z", "1", "MEMBERS", "1", "die")
            time.sleep(1.3)
            assert c.cmd("SMEMBERS", "ttl:s") == [b"live"]
            assert c.cmd("SCARD", "ttl:s") == 1
            assert c.cmd("ZRANGE", "ttl:z", "0", "-1") == [b"live"]
            assert c.cmd("ZCARD", "ttl:z") == 1
            print("    [1f ok] No-op ZADD WATCH & per-member TTL pruning across Sets/ZSets", flush=True)

            # 1g. P0-17 BGSAVE RDB (no WAL!), '..' path traversal, SLOWLOG redaction, sentinel & MULTI disallow
            rdb_ok = os.path.join(srv.work, "p0_17_ok.rdb")
            t0 = time.monotonic()
            bs = c.cmd("BGSAVE", "RDB", rdb_ok)
            dt_bs = time.monotonic() - t0
            assert bs == "Background RDB saving completed", f"P0-17 BGSAVE RDB failed: {bs!r}"
            assert dt_bs < 3.0 and os.path.exists(rdb_ok), f"BGSAVE RDB slow or missing ({dt_bs:.2f}s)"
            assert_err(c.cmd_allow_err("BGSAVE", "RDB", "/tmp/../solen_escape.rdb"), "traversal", "BGSAVE ..")
            assert_err(c.cmd_allow_err("RDBLOAD", "/tmp/../solen_escape.rdb"), "traversal", "RDBLOAD ..")

            # Reserved sentinel key rejection (direct SET + C1-P0-2 MULTI BITFIELD + EVAL BITFIELD bypasses)
            sentinel = b"\x00\xff__solen_admin_meta__"
            assert_err(c.cmd_allow_err("SET", sentinel, "pwn"), ctx="reserved sentinel key")
            with srv.client() as c_sen:
                assert c_sen.cmd("MULTI") == "OK"
                r_bf_q = c_sen.cmd_allow_err("BITFIELD", sentinel, "SET", "u8", "0", "65")
                if isinstance(r_bf_q, RespError):
                    assert_err(c_sen.cmd_allow_err("EXEC"), "EXECABORT", "MULTI BITFIELD sentinel EXECABORT")
                else:
                    assert r_bf_q == "QUEUED", f"unexpected MULTI BITFIELD sentinel queue reply: {r_bf_q!r}"
                    r_bf_ex = c_sen.cmd_allow_err("EXEC")
                    assert isinstance(r_bf_ex, list) and len(r_bf_ex) == 1 and isinstance(r_bf_ex[0], RespError), (
                        f"C1-P0-2 REGRESSION: MULTI BITFIELD wrote to reserved sentinel! EXEC={r_bf_ex!r}"
                    )
            r_ev_bf = c.cmd_allow_err(
                "EVAL",
                "return redis.call('BITFIELD', KEYS[1], 'SET', 'u8', 0, 65)",
                "1",
                sentinel,
            )
            assert_err(r_ev_bf, ctx="C1-P0-2 EVAL BITFIELD reserved sentinel")
            assert c.cmd("EXISTS", sentinel) == 0, "reserved sentinel key exists after rejected BITFIELD attempts"

            # SLOWLOG password redaction
            c.cmd("CONFIG", "SET", "slowlog-log-slower-than", "0")
            c.cmd("SLOWLOG", "RESET")
            c.cmd("ACL", "SETUSER", "sltest", "on", ">SuperSecretPw999", "+ping")
            c.cmd_allow_err("AUTH", "sltest", "SuperSecretPw999")
            # Re-auth default (nopass) to read slowlog
            with srv.client() as c_adm:
                sl = c_adm.cmd("SLOWLOG", "GET", "20")
                flat = repr(sl)
                assert "SuperSecretPw999" not in flat, f"Password leaked into SLOWLOG: {flat}"
                assert "(redacted)" in flat, f"Expected (redacted) in SLOWLOG: {flat}"

            # MULTI disallows FLUSHDB / FLUSHALL / CONFIG / ACL
            with srv.client() as c_m:
                for forbidden in [
                    ("FLUSHDB",),
                    ("FLUSHALL",),
                    ("CONFIG", "GET", "maxmemory"),
                    ("ACL", "LIST"),
                ]:
                    assert c_m.cmd("MULTI") == "OK"
                    r_q = c_m.cmd_allow_err(*forbidden)
                    assert_err(r_q, ctx=f"MULTI disallow {forbidden}")
                    r_ex = c_m.cmd_allow_err("EXEC")
                    assert_err(r_ex, "EXECABORT", f"MULTI EXECABORT after {forbidden}")
            print(f"    [1g ok] P0-17 BGSAVE RDB ({dt_bs*1000:.1f}ms), .. traversal, SLOWLOG redaction, sentinel & MULTI guards", flush=True)


# ---------------------------------------------------------------------------
# Group 2: L2/L3 Multi-Core 4C Standalone Parity & Cross-Core Correctness
# ---------------------------------------------------------------------------

def test_group2_multicore_4c(bin_path: str) -> None:
    print("==> [Group 2] L2/L3 Multi-Core 4C Overflows, Lua Core-0, Cross-Core Blocking/WATCH & ACL DELUSER", flush=True)
    with SolenStandalone(bin_path, cores=4, durability="quorum-ram", use_data_dir=False, metrics=True) as srv:
        with srv.client(timeout=10.0) as c:
            # 2a. 4C huge nk overflows
            huge = "18446744073709551615"
            for probe in [
                ("BLMPOP", "0", huge, "k1", "LEFT"),
                ("LMPOP", huge, "k1", "LEFT"),
                ("SINTERCARD", huge, "k1"),
                ("ZUNION", huge, "k1"),
                ("ZUNIONSTORE", "zdst", huge, "k1"),
                ("MSETEX", huge, "k1", "v1"),
            ]:
                r = c.cmd_allow_err(*probe)
                assert isinstance(r, RespError), f"expected error for {probe}, got {r!r}"
                assert c.cmd("PING") == "PONG"
            print("    [2a ok] 4C huge nk overflow probes survived cleanly", flush=True)

            # 2b. 4C Lua Core-0 + worker-core keys (P0-10!)
            keys = [f"mc:lua:{i}" for i in range(32)]
            mset_args: List[Any] = ["MSET"]
            for i, k in enumerate(keys):
                mset_args += [k, f"val:{i}"]
            assert c.cmd(*mset_args) == "OK"
            assert c.cmd("DBSIZE") == 32
            # Lua DBSIZE, MGET, DEL, MSET must include Core 0's keys!
            lua_db = c.cmd("EVAL", "return redis.call('DBSIZE')", "0")
            assert lua_db == 32, f"P0-10 REGRESSION: 4C Lua DBSIZE={lua_db}, expected 32 (Core 0 keys dropped!)"
            lua_vals = c.cmd("EVAL", "return redis.call('MGET', unpack(KEYS))", str(len(keys)), *keys)
            assert lua_vals == [f"val:{i}".encode() for i in range(32)], f"4C Lua MGET dropped Core-0 keys: {lua_vals!r}"
            lua_del = c.cmd("EVAL", "return redis.call('DEL', unpack(KEYS))", str(len(keys)), *keys)
            assert lua_del == 32, f"4C Lua DEL returned {lua_del}, expected 32"
            assert c.cmd("DBSIZE") == 0
            # Lua MSET across all 4 cores
            pairs_lua = "local a={}; for i=1,#KEYS do a[#a+1]=KEYS[i]; a[#a+1]='nv:'..i end; return redis.call('MSET', unpack(a))"
            assert c.cmd("EVAL", pairs_lua, str(len(keys)), *keys) == "OK"
            assert c.cmd("DBSIZE") == 32
            assert c.cmd("EVAL", "return redis.call('FLUSHDB')", "0") == "OK"
            assert c.cmd("DBSIZE") == 0
            print("    [2b ok] 4C Lua DBSIZE/MGET/DEL/MSET/FLUSHDB hit ALL 4 cores including Core 0", flush=True)

            # 2c. Cross-core BLPOP, XREAD BLOCK $, multi-stream XREAD, RENAME dst WATCH & ACL DELUSER
            # Find 4 distinct keys across shards (multiple keys ensures cross-core hits)
            woken_blpop: List[Any] = []
            def do_blpop():
                with srv.client(timeout=6.0) as cb:
                    woken_blpop.append(cb.cmd("BLPOP", "xblk:0", "xblk:1", "xblk:2", "xblk:3", "5"))
            th = threading.Thread(target=do_blpop)
            th.start()
            time.sleep(0.15)
            c.cmd("RPUSH", "xblk:3", "hello-xcore")
            th.join(timeout=5.0)
            assert woken_blpop == [[b"xblk:3", b"hello-xcore"]], f"Cross-core BLPOP failed: {woken_blpop!r}"

            # Cross-core XREAD BLOCK $ must only return entries added AFTER blocking started!
            c.cmd("XADD", "xst:0", "*", "old", "1")
            c.cmd("XADD", "xst:1", "*", "old", "2")
            c.cmd("XADD", "xst:2", "*", "old", "3")
            woken_xread: List[Any] = []
            def do_xread():
                with srv.client(timeout=6.0) as cx:
                    woken_xread.append(cx.cmd("XREAD", "BLOCK", "4000", "STREAMS", "xst:0", "xst:1", "xst:2", "$", "$", "$"))
            th2 = threading.Thread(target=do_xread)
            th2.start()
            time.sleep(0.15)
            new_id = c.cmd("XADD", "xst:2", "*", "fresh", "yes")
            th2.join(timeout=5.0)
            assert woken_xread and len(woken_xread[0]) == 1, f"Cross-core XREAD BLOCK $ failed: {woken_xread!r}"
            assert woken_xread[0][0][0] == b"xst:2"
            assert woken_xread[0][0][1][0][0] == new_id, f"XREAD BLOCK $ returned stale entry: {woken_xread!r}"

            # Non-blocking multi-stream XREAD across cores merges ALL streams
            mr = c.cmd("XREAD", "STREAMS", "xst:0", "xst:1", "xst:2", "0-0", "0-0", "0-0")
            got_streams = {entry[0] for entry in mr}
            assert got_streams == {b"xst:0", b"xst:1", b"xst:2"}, f"Multi-stream XREAD dropped streams: {mr!r}"

            # Cross-core RENAME invalidates WATCH on dst_key!
            # Test multiple key pairs to guarantee hitting cross-core src != dst
            for idx in range(8):
                sk = f"rnsrc:{idx}"
                dk = f"rndst:{idx + 100}"
                c.cmd("SET", sk, "v1")
                c.cmd("SET", dk, "old_dst")
                with srv.client() as cw:
                    assert cw.cmd("WATCH", dk) == "OK"
                    assert c.cmd("RENAME", sk, dk) == "OK"
                    assert cw.cmd("MULTI") == "OK"
                    assert cw.cmd("SET", dk, "stale_write") == "QUEUED"
                    ex = cw.cmd("EXEC")
                    assert ex is None, f"Cross-core RENAME did NOT invalidate WATCH on dst {dk}! EXEC={ex!r}"

            # C1-P0-2 (4C): RENAME and COPY onto reserved sentinel key must be rejected!
            sentinel = b"\x00\xff__solen_admin_meta__"
            assert c.cmd("SET", "rn:src", "x") == "OK"
            assert_err(c.cmd_allow_err("RENAME", "rn:src", sentinel), ctx="4C RENAME onto reserved sentinel")
            assert_err(c.cmd_allow_err("COPY", "rn:src", sentinel), ctx="4C COPY onto reserved sentinel")
            assert c.cmd("EXISTS", sentinel) == 0, "4C sentinel key created via RENAME/COPY"
            c.cmd("DEL", "rn:src")

            # C2-P1-8 (4C): MULTI disallows ACL / CONFIG / FLUSHDB / FLUSHALL and aborts EXEC!
            with srv.client() as cm4:
                for forbidden in [
                    ("FLUSHDB",),
                    ("FLUSHALL",),
                    ("CONFIG", "GET", "maxmemory"),
                    ("ACL", "LIST"),
                ]:
                    assert cm4.cmd("MULTI") == "OK"
                    assert_err(cm4.cmd_allow_err(*forbidden), ctx=f"4C MULTI disallow {forbidden}")
                    assert_err(cm4.cmd_allow_err("EXEC"), "EXECABORT", f"4C MULTI EXECABORT after {forbidden}")

            # Multi-core ACL DELUSER returns integer :1 (not +OK)
            assert c.cmd("ACL", "SETUSER", "delme", "on", ">pw", "+ping") == "OK"
            del_r = c.cmd("ACL", "DELUSER", "delme")
            assert del_r == 1, f"4C ACL DELUSER returned {del_r!r}, expected integer 1"

            # L7 Live /metrics vs DBSIZE ground truth (wait up to 2.5s for 1s pod telemetry publish across all 4 cores)
            c.cmd("FLUSHALL")
            c.pipeline([("SET", f"met:{i}", "v") for i in range(50)])
            assert c.cmd("DBSIZE") == 50
            got_keys = -1
            dl_met = time.monotonic() + 2.5
            while time.monotonic() < dl_met:
                with urllib.request.urlopen(f"http://127.0.0.1:{srv.metrics_port}/metrics", timeout=5.0) as resp:
                    metrics_text = resp.read().decode("utf-8")
                m = re.search(r"^solen_keys_total\s+([0-9]+)", metrics_text, re.MULTILINE)
                if m is not None:
                    got_keys = int(m.group(1))
                    if got_keys == 50:
                        break
                time.sleep(0.1)
            assert got_keys == 50, f"metrics solen_keys_total mismatch across 4 cores: got {got_keys}, expected 50"
            print("    [2c ok] 4C cross-core BLPOP, XREAD $, multi-stream XREAD, RENAME dst WATCH, ACL DELUSER==1 & /metrics==50", flush=True)


# ---------------------------------------------------------------------------
# Group 3: L5 Security & ACL Trust Boundaries (1C, 4C, Cluster Direct & Proxy)
# ---------------------------------------------------------------------------

def _run_acl_gauntlet(make_client, label: str, cluster_mode: bool = False) -> None:
    with make_client() as adm:
        adm.cmd("FLUSHALL")
        # Use shared hashtag {t} so multi-key commands (LCS, GEORADIUS STORE, JSON.MGET, single-shard EVAL)
        # land on the SAME cluster shard and actually exercise -NOPERM rather than -CROSSSLOT!
        adm.cmd("SET", "app:{t}:k1", "pubval")
        adm.cmd("SET", "app:{t}:k2", "abcdef")
        adm.cmd("SET", "secret:{t}:k1", "topsecret")
        adm.cmd("SET", "secret:{t}:k2", "abcxyz")
        adm.cmd("GEOADD", "app:{t}:geo", "13.361389", "38.115556", "Palermo")
        adm.cmd("JSON.SET", "app:{t}:j1", "$", '{"v":1}')
        adm.cmd("JSON.SET", "secret:{t}:j1", "$", '{"v":9}')
        adm.cmd("XADD", "secret:{t}:st", "*", "k", "v")
        adm.cmd("XGROUP", "CREATE", "secret:{t}:st", "STREAMS", "0")
        # Load recursive + helper read function library as admin
        rec_lib = (
            "#!lua name=advrec\n"
            "redis.register_function('f_rec', function(k, a) return redis.call('FCALL', 'f_rec', 0) end)\n"
            "redis.register_function('f_read_arg', function(k, a) return redis.call('GET', a[1]) end)\n"
        )
        adm.cmd("FUNCTION", "LOAD", "REPLACE", rec_lib)
        # Create restricted user `app`
        adm.cmd(
            "ACL", "SETUSER", "app", "on", ">apppw",
            "~app:*", "&chan:app:*",
            "-@all", "+ping", "+get", "+set", "+multi", "+exec", "+discard", "+watch",
            "+eval", "+eval_ro", "+fcall", "+geoadd", "+georadius", "+geosearchstore",
            "+lcs", "+json.mget", "+xreadgroup", "+subscribe", "+publish", "+observe",
        )
        adm.cmd("ACL", "SETUSER", "who", "on", ">whopw", "-@all", "+acl", "+ping")

    with make_client() as u:
        assert u.cmd("AUTH", "app", "apppw") == "OK"
        assert u.cmd("GET", "app:{t}:k1") == b"pubval"
        assert_err(u.cmd_allow_err("GET", "secret:{t}:k1"), "NOPERM", f"{label} direct GET secret")

        # 1. MULTI queue ACL enforcement (cannot smuggle secret:* or ACL SETUSER inside MULTI!)
        assert u.cmd("MULTI") == "OK"
        assert_err(u.cmd_allow_err("SET", "secret:{t}:pwn", "1"), "NOPERM", f"{label} MULTI SET secret")
        assert_err(u.cmd_allow_err("EXEC"), "EXECABORT", f"{label} EXECABORT after MULTI SET secret")

        assert u.cmd("MULTI") == "OK"
        assert_err(u.cmd_allow_err("ACL", "SETUSER", "app", "+@all"), "NOPERM", f"{label} MULTI ACL SETUSER")
        assert_err(u.cmd_allow_err("EXEC"), "EXECABORT", f"{label} EXECABORT after MULTI ACL SETUSER")

        # 2. Live ACL revocation between MULTI and EXEC!
        assert u.cmd("MULTI") == "OK"
        assert u.cmd("GET", "app:{t}:k1") == "QUEUED"
        with make_client() as adm:
            adm.cmd("ACL", "SETUSER", "app", "-get")
        r_rev = u.cmd_allow_err("EXEC")
        assert_err(r_rev, "NOPERM", f"{label} EXEC after live ACL revocation")
        with make_client() as adm:
            adm.cmd("ACL", "SETUSER", "app", "+get")

        # 3. Lua ACL enforcement (foreign key on SAME shard, forbidden command, recursive FCALL, BLPOP!)
        assert_err(
            u.cmd_allow_err("EVAL", "return redis.call('GET', 'secret:{t}:k1')", "1", "app:{t}:k1"),
            "NOPERM",
            f"{label} Lua GET secret:{{t}}:k1",
        )
        assert_err(
            u.cmd_allow_err("EVAL", "return redis.call('FLUSHALL')", "1", "app:{t}:k1"),
            ctx=f"{label} Lua FLUSHALL",
        )
        assert_err(
            u.cmd_allow_err("EVAL", "return redis.call('BLPOP', 'app:{t}:list', 1)", "1", "app:{t}:list"),
            "not allowed",
            f"{label} Lua BLPOP",
        )
        assert_err(
            u.cmd_allow_err("FCALL", "f_rec", "1", "app:{t}:k1"),
            "not allowed",
            f"{label} recursive FCALL",
        )
        # Verify Lua works cleanly right after rejected FCALL (in_lua reset!)
        assert u.cmd("EVAL", "return redis.call('GET', KEYS[1])", "1", "app:{t}:k1") == b"pubval"

        # 4. GEORADIUS STORE, LCS, JSON.MGET, XREADGROUP keyword collision, OBSERVE PREFIX, &channel Pub/Sub
        assert_err(
            u.cmd_allow_err("GEORADIUS", "app:{t}:geo", "13.36", "38.11", "100", "km", "STORE", "secret:{t}:geo_pwn"),
            "NOPERM",
            f"{label} GEORADIUS STORE secret",
        )
        assert_err(
            u.cmd_allow_err("LCS", "app:{t}:k2", "secret:{t}:k2"),
            "NOPERM",
            f"{label} LCS secret",
        )
        assert_err(
            u.cmd_allow_err("JSON.MGET", "app:{t}:j1", "secret:{t}:j1", "$"),
            "NOPERM",
            f"{label} JSON.MGET secret",
        )
        assert_err(
            u.cmd_allow_err("XREADGROUP", "GROUP", "STREAMS", "c1", "STREAMS", "secret:{t}:st", ">"),
            "NOPERM",
            f"{label} XREADGROUP group-named-STREAMS bypass",
        )
        assert_err(
            u.cmd_allow_err("OBSERVE", "PREFIX", ""),
            "NOPERM",
            f"{label} OBSERVE PREFIX empty",
        )
        assert_err(
            u.cmd_allow_err("SUBSCRIBE", "chan:secret:x"),
            "NOPERM",
            f"{label} SUBSCRIBE forbidden channel",
        )
        assert_err(
            u.cmd_allow_err("PUBLISH", "chan:secret:x", "hi"),
            "NOPERM",
            f"{label} PUBLISH forbidden channel",
        )
        assert u.cmd("PUBLISH", "chan:app:ok", "hi") == 0

    with make_client() as adm:
        assert adm.cmd("GET", "secret:{t}:pwn") is None
        assert adm.cmd("GET", "secret:{t}:geo_pwn") is None
    print(f"    [{label} ok] All ACL trust-boundary probes enforced", flush=True)


def test_group3_security_and_durability(bin_path: str) -> None:
    print("==> [Group 3] L5 Security & ACL Trust Boundaries (1C Durable, 4C, Cluster Direct & Proxy)", flush=True)
    # 3a. 1C standalone durable + admin-state.bin persistence across restart
    work = tempfile.mkdtemp(prefix="solen-adv-dur-")
    try:
        srv1 = SolenStandalone(bin_path, cores=1, durability="quorum-durable", use_data_dir=True, data_dir=work)
        srv1.start()
        try:
            _run_acl_gauntlet(lambda: srv1.client(), "1C-durable")
        finally:
            rc = srv1.stop(signal.SIGTERM)
            assert rc == 0, f"1C durable SIGTERM exited with {rc}"

        # Restart on same data dir — `app` ACL user (including &channel rules) MUST survive via admin-state.bin!
        srv2 = SolenStandalone(bin_path, cores=1, durability="quorum-durable", use_data_dir=True, data_dir=work)
        srv2.start()
        try:
            with srv2.client() as c:
                assert c.cmd("AUTH", "app", "apppw") == "OK", "ACL user did NOT survive standalone restart via admin-state.bin!"
                assert c.cmd("GET", "app:{t}:k1") == b"pubval"
                assert_err(c.cmd_allow_err("GET", "secret:{t}:k1"), "NOPERM", "post-restart ACL secret")
                # C1-P0-1: &channel ACL rules MUST survive durable restart!
                assert_err(c.cmd_allow_err("PUBLISH", "chan:secret:x", "hi"), "NOPERM", "C1-P0-1 post-restart PUBLISH forbidden channel")
                assert c.cmd("PUBLISH", "chan:app:ok", "hi") == 0
            with srv2.client() as cw:
                assert cw.cmd("AUTH", "who", "whopw") == "OK"
                assert cw.cmd("ACL", "WHOAMI") == b"who"
            print("    [1C-durable restart ok] ACL admin-state.bin & &channel rules survived restart", flush=True)
        finally:
            srv2.stop()
    finally:
        shutil.rmtree(work, ignore_errors=True)

    # 3b. 4C standalone + C2-P0-2 pipelined AUTH + EVAL + RESET in a single socket write across 8 connections
    with SolenStandalone(bin_path, cores=4, durability="quorum-ram") as srv4:
        _run_acl_gauntlet(lambda: srv4.client(), "4C-standalone")
        for conn_idx in range(8):
            with srv4.client() as pc:
                replies = pc.pipeline(
                    [
                        ("AUTH", "app", "apppw"),
                        ("EVAL", "return redis.call('GET', 'secret:{t}:k1')", "0"),
                        ("RESET",),
                    ],
                    raise_err=False,
                )
                assert replies[0] == "OK", f"C2-P0-2 conn[{conn_idx}] AUTH failed: {replies!r}"
                assert_err(replies[1], "NOPERM", f"C2-P0-2 conn[{conn_idx}] 4C pipelined EVAL secret")
                assert replies[2] == "RESET", f"C2-P0-2 conn[{conn_idx}] RESET failed: {replies!r}"
        print("    [4C-pipeline ok] C2-P0-2 pipelined AUTH+EVAL+RESET enforced -NOPERM on all 8 connections", flush=True)

    # 3c. 3-pod RF=3 cluster with --proxy-redirects
    with SolenCluster3(bin_path, proxy_redirects=True) as cl:
        _run_acl_gauntlet(lambda: cl.client(0), "3pod-cluster-proxy", cluster_mode=True)

        # C1-P0-1: &channel ACL rules MUST replicate to Pod 1 and Pod 2 (not only Pod 0!)
        for peer_pod in (1, 2):
            dl_sync = time.monotonic() + 3.0
            while time.monotonic() < dl_sync:
                with cl.client(peer_pod) as cp:
                    if cp.cmd_allow_err("AUTH", "app", "apppw") == "OK":
                        assert_err(
                            cp.cmd_allow_err("PUBLISH", "chan:secret:x", "hi"),
                            "NOPERM",
                            f"C1-P0-1 Pod {peer_pod} PUBLISH forbidden channel",
                        )
                        assert cp.cmd("PUBLISH", "chan:app:ok", "hi") == 0
                        break
                time.sleep(0.05)
            else:
                raise AssertionError(f"ACL user 'app' did not replicate to Pod {peer_pod}")
            with cl.client(peer_pod) as cw:
                assert cw.cmd("AUTH", "who", "whopw") == "OK"
                assert cw.cmd("ACL", "WHOAMI") == b"who", f"Pod {peer_pod} ACL WHOAMI drift"

        # Discover hashtags covering ALL 3 primary pods (Pod 0 local, Pod 1 & Pod 2 remote from Pod 0)
        pod_tags = find_hashtags_by_primary_pod(cl)
        loc_tag = pod_tags[0]
        rem_tag = pod_tags[2]

        with cl.client(0) as adm:
            adm.cmd("FLUSHALL")
            for pid, tag in pod_tags.items():
                adm.cmd("SET", f"app:{{{tag}}}:k1", "pubval")
                adm.cmd("SET", f"secret:{{{tag}}}:k1", f"topsecret_pod{pid}")

        # C2-P0-1: Cluster LOCAL-primary & remote-primary EVAL/FCALL + ACL WHOAMI across ALL 3 pods!
        with cl.client(0) as cw0:
            assert cw0.cmd("AUTH", "who", "whopw") == "OK"
            assert cw0.cmd("ACL", "WHOAMI") == b"who", "C2-P0-1 REGRESSION: Pod 0 ACL WHOAMI != b'who'"
        with cl.client(0) as u0:
            assert u0.cmd("AUTH", "app", "apppw") == "OK"
            for pid, tag in pod_tags.items():
                assert u0.cmd("EVAL", "return redis.call('GET', KEYS[1])", "1", f"app:{{{tag}}}:k1") == b"pubval"
                assert_err(
                    u0.cmd_allow_err("EVAL", f"return redis.call('GET', 'secret:{{{tag}}}:k1')", "1", f"app:{{{tag}}}:k1"),
                    "NOPERM",
                    f"C2-P0-1 Pod 0 -> primary Pod {pid} 1-key EVAL secret",
                )
                assert_err(
                    u0.cmd_allow_err("FCALL", "f_read_arg", "1", f"app:{{{tag}}}:k1", f"secret:{{{tag}}}:k1"),
                    "NOPERM",
                    f"C2-P0-1 Pod 0 -> primary Pod {pid} FCALL secret",
                )
                assert u0.cmd("FCALL", "f_read_arg", "1", f"app:{{{tag}}}:k1", f"app:{{{tag}}}:k1") == b"pubval"
            # Local-primary 0-key EVAL on Pod 0 MUST return -NOPERM!
            assert_err(
                u0.cmd_allow_err("EVAL", f"return redis.call('GET', 'secret:{{{loc_tag}}}:k1')", "0"),
                "NOPERM",
                "C2-P0-1 Pod 0 local-primary 0-key EVAL secret",
            )

        # Also test direct local-primary 1-key + 0-key EVAL and ACL WHOAMI on Pod 1 and Pod 2 directly!
        for pid in (1, 2):
            ptag = pod_tags[pid]
            with cl.client(pid) as up:
                assert up.cmd("AUTH", "app", "apppw") == "OK"
                assert up.cmd("EVAL", "return redis.call('GET', KEYS[1])", "1", f"app:{{{ptag}}}:k1") == b"pubval"
                assert_err(
                    up.cmd_allow_err("EVAL", f"return redis.call('GET', 'secret:{{{ptag}}}:k1')", "1", f"app:{{{ptag}}}:k1"),
                    "NOPERM",
                    f"C2-P0-1 Pod {pid} local-primary 1-key EVAL secret",
                )
                assert_err(
                    up.cmd_allow_err("EVAL", f"return redis.call('GET', 'secret:{{{ptag}}}:k1')", "0"),
                    "NOPERM",
                    f"C2-P0-1 Pod {pid} local-primary 0-key EVAL secret",
                )

        # C2-P0-3: Cluster --proxy-redirects MULTI/EXEC Lua with & without WATCH on remote shard (Pod 2)!
        with cl.client(0) as u0:
            assert u0.cmd("AUTH", "app", "apppw") == "OK"
            assert u0.cmd("WATCH", f"app:{{{rem_tag}}}:k1") == "OK"
            assert u0.cmd("MULTI") == "OK"
            assert u0.cmd("EVAL", f"return redis.call('GET', 'secret:{{{rem_tag}}}:k1')", "1", f"app:{{{rem_tag}}}:k1") == "QUEUED"
            ex_w = u0.cmd("EXEC")
            assert isinstance(ex_w, list) and len(ex_w) == 1, f"C2-P0-3 unexpected WATCH+MULTI+EVAL EXEC: {ex_w!r}"
            assert_err(ex_w[0], "NOPERM", "C2-P0-3 cluster proxy WATCH+MULTI+EVAL remote shard")

            assert u0.cmd("MULTI") == "OK"
            assert u0.cmd("GET", f"app:{{{rem_tag}}}:k1") == "QUEUED"
            assert u0.cmd("EVAL", f"return redis.call('GET', 'secret:{{{rem_tag}}}:k1')", "1", f"app:{{{rem_tag}}}:k1") == "QUEUED"
            ex_nw = u0.cmd("EXEC")
            assert isinstance(ex_nw, list) and len(ex_nw) == 2, f"C2-P0-3 unexpected MULTI+GET+EVAL EXEC: {ex_nw!r}"
            assert ex_nw[0] == b"pubval", f"C2-P0-3 unexpected GET inside MULTI: {ex_nw!r}"
            assert_err(ex_nw[1], "NOPERM", "C2-P0-3 cluster proxy MULTI+GET+EVAL remote shard")

        # C2-P1-3: Cluster --proxy-redirects remote single-shard EVAL when `default` has an ACL password!
        with cl.client(0) as adm:
            assert adm.cmd("ACL", "SETUSER", "default", ">adminpw99") == "OK"
        try:
            dl_pw = time.monotonic() + 3.0
            while time.monotonic() < dl_pw:
                with cl.client(2) as c2chk:
                    if isinstance(c2chk.cmd_allow_err("PING"), RespError):
                        break
                time.sleep(0.05)
            else:
                raise AssertionError("C2-P1-3: default password did not replicate to pod 2 within 3s")
            with cl.client(0) as u_pw:
                assert u_pw.cmd("AUTH", "app", "apppw") == "OK"
                got_rem = u_pw.cmd("EVAL", "return redis.call('GET', KEYS[1])", "1", f"app:{{{rem_tag}}}:k1")
                assert got_rem == b"pubval", f"C2-P1-3 REGRESSION: remote single-shard EVAL under default password returned {got_rem!r}"
                assert_err(
                    u_pw.cmd_allow_err("EVAL", f"return redis.call('GET', 'secret:{{{rem_tag}}}:k1')", "1", f"app:{{{rem_tag}}}:k1"),
                    "NOPERM",
                    "C2-P1-3 remote EVAL secret under default password",
                )
        finally:
            with cl.client(0) as adm_rst:
                assert adm_rst.cmd("AUTH", "default", "adminpw99") == "OK"
                assert adm_rst.cmd("ACL", "SETUSER", "default", "nopass") == "OK"
            dl_rst = time.monotonic() + 3.0
            while time.monotonic() < dl_rst:
                with cl.client(2) as c2chk:
                    if c2chk.cmd_allow_err("PING") == "PONG":
                        break
                time.sleep(0.05)
            else:
                raise AssertionError("C2-P1-3: default nopass reset did not replicate to pod 2 within 3s")

        # P0-7 (multi-shard Lua BLPOP no-deadlock) + multi-shard Lua internal ACL + non-tautological pipelined WATCH
        with cl.client(0) as adm:
            k_g1 = f"app:{{{loc_tag}}}:ms1"
            k_g2 = f"app:{{{rem_tag}}}:ms2"
            s_g2 = f"secret:{{{rem_tag}}}:ms2"
            adm.cmd("SET", k_g1, "v1")
            adm.cmd("SET", k_g2, "v2")
            adm.cmd("SET", s_g2, "topsecret_ms")
            # Multi-shard Lua BLPOP must return error quickly (NOT deadlock Core 0!)
            t0 = time.monotonic()
            r_bl = adm.cmd_allow_err(
                "EVAL",
                "redis.call('GET', KEYS[1]); return redis.call('BLPOP', KEYS[2], 5)",
                "2", k_g1, k_g2,
            )
            dt = time.monotonic() - t0
            assert dt < 2.0, f"P0-7 REGRESSION: cluster multi-shard Lua BLPOP stalled {dt:.2f}s"
            assert_err(r_bl, "not allowed", "cluster multi-shard Lua BLPOP")
            assert adm.cmd("PING") == "PONG"

            # Multi-shard Lua INTERNAL ACL: declare 2 allowed app:* keys on distinct shards so outer
            # ACL passes & multi-shard Lua runs, then attempt undeclared redis.call('GET', secret:*)!
            with cl.client(0) as u:
                assert u.cmd("AUTH", "app", "apppw") == "OK"
                ok_ms = u.cmd(
                    "EVAL",
                    "return {redis.call('GET', KEYS[1]), redis.call('GET', KEYS[2])}",
                    "2", k_g1, k_g2,
                )
                assert ok_ms == [b"v1", b"v2"], f"multi-shard Lua allowed read failed: {ok_ms!r}"
                r_ms = u.cmd_allow_err(
                    "EVAL",
                    "local a = redis.call('GET', KEYS[1]); local b = redis.call('GET', ARGV[1]); return {a, b}",
                    "2", k_g1, k_g2, s_g2,
                )
                assert_err(r_ms, "NOPERM", "cluster multi-shard Lua internal ACL")

            # Non-tautological pipelined WATCH on BOTH local & remote proxied shards:
            # watch TWO distinct keys and verify mutation of EITHER aborts, plus erroring WATCH + valid WATCH!
            for w_label, w_tag in (("local", loc_tag), ("remote", rem_tag)):
                wk1 = f"app:{{{w_tag}}}:wk1"
                wk2 = f"app:{{{w_tag}}}:wk2"
                adm.cmd("SET", wk1, "init1")
                adm.cmd("SET", wk2, "init2")
                with cl.client(0) as cw1:
                    assert cw1.pipeline([("WATCH", wk1), ("WATCH", wk2)]) == ["OK", "OK"]
                    adm.cmd("SET", wk1, "mutated1")
                    assert cw1.cmd("MULTI") == "OK"
                    assert cw1.cmd("SET", wk1, "stale1") == "QUEUED"
                    assert cw1.cmd("EXEC") is None, f"Cluster ({w_label}) pipelined WATCH did not abort on mutation of key 1!"
                with cl.client(0) as cw2:
                    assert cw2.pipeline([("WATCH", wk1), ("WATCH", wk2)]) == ["OK", "OK"]
                    adm.cmd("SET", wk2, "mutated2")
                    assert cw2.cmd("MULTI") == "OK"
                    assert cw2.cmd("SET", wk1, "stale2") == "QUEUED"
                    assert cw2.cmd("EXEC") is None, f"Cluster ({w_label}) pipelined WATCH did not abort on mutation of key 2!"
                with cl.client(0) as cw3:
                    res_err_watch = cw3.pipeline([("WATCH",), ("WATCH", wk1)], raise_err=False)
                    assert_err(res_err_watch[0], ctx=f"pipelined invalid 0-arg WATCH ({w_label})")
                    assert res_err_watch[1] == "OK", f"second valid pipelined WATCH ({w_label}) failed: {res_err_watch!r}"
                    adm.cmd("SET", wk1, "mutated3")
                    assert cw3.cmd("MULTI") == "OK"
                    assert cw3.cmd("SET", wk1, "stale3") == "QUEUED"
                    assert cw3.cmd("EXEC") is None, f"Cluster ({w_label}) pipelined WATCH after erroring WATCH did not abort!"
        print("    [3pod-cluster-proxy ok] C1-P0-1, C2-P0-1, C2-P0-3, C2-P1-3, P0-7 & multi-key pipelined WATCH", flush=True)

    # 3d. Direct cluster mode (NO --proxy-redirects): local-primary EVAL/FCALL + ACL WHOAMI
    with SolenCluster3(bin_path, proxy_redirects=False) as cl_dir:
        dir_tags = find_hashtags_by_primary_pod(cl_dir)
        d_loc = dir_tags[0]
        with cl_dir.client(0) as adm:
            adm.cmd("SET", f"app:{{{d_loc}}}:k1", "pubval")
            adm.cmd("SET", f"secret:{{{d_loc}}}:k1", "topsecret_dir")
            adm.cmd(
                "FUNCTION", "LOAD", "REPLACE",
                "#!lua name=dirlib\nredis.register_function('f_read_dir', function(k, a) return redis.call('GET', a[1]) end)\n",
            )
            adm.cmd(
                "ACL", "SETUSER", "app", "on", ">apppw",
                "~app:*", "&chan:app:*",
                "-@all", "+ping", "+get", "+set", "+eval", "+fcall", "+acl",
            )
        with cl_dir.client(0) as ud:
            assert ud.cmd("AUTH", "app", "apppw") == "OK"
            assert ud.cmd("ACL", "WHOAMI") == b"app", "direct cluster ACL WHOAMI != b'app'"
            assert ud.cmd("EVAL", "return redis.call('GET', KEYS[1])", "1", f"app:{{{d_loc}}}:k1") == b"pubval"
            assert_err(
                ud.cmd_allow_err("EVAL", f"return redis.call('GET', 'secret:{{{d_loc}}}:k1')", "1", f"app:{{{d_loc}}}:k1"),
                "NOPERM",
                "direct cluster local-primary 1-key EVAL secret",
            )
            assert_err(
                ud.cmd_allow_err("EVAL", f"return redis.call('GET', 'secret:{{{d_loc}}}:k1')", "0"),
                "NOPERM",
                "direct cluster local-primary 0-key EVAL secret",
            )
            assert_err(
                ud.cmd_allow_err("FCALL", "f_read_dir", "1", f"app:{{{d_loc}}}:k1", f"secret:{{{d_loc}}}:k1"),
                "NOPERM",
                "direct cluster local-primary FCALL secret",
            )
        print("    [3pod-cluster-direct ok] C2-P0-1 direct-mode local-primary EVAL/FCALL & ACL WHOAMI", flush=True)

    # 3e. Live `solen --check-live` & `--check-ready` probes with 2-arg ACL auth on `default off` ACL-only instance
    probe_work = tempfile.mkdtemp(prefix="solen-adv-probe-")
    try:
        acl_file = os.path.join(probe_work, "users.acl")
        good_pass_file = os.path.join(probe_work, "probe.pass")
        good_user_file = os.path.join(probe_work, "probe.user")
        bad_pass_file = os.path.join(probe_work, "bad.pass")
        with open(acl_file, "w") as f:
            f.write("user default off\nuser op-probe on >probe-secret-42 ~* &* +@all\n")
        with open(good_pass_file, "w") as f:
            f.write("probe-secret-42\n")
        with open(good_user_file, "w") as f:
            f.write("op-probe\n")
        with open(bad_pass_file, "w") as f:
            f.write("wrong-pass-99\n")

        srv_acl = SolenStandalone(
            bin_path,
            cores=1,
            durability="quorum-ram",
            data_dir=probe_work,
            extra_args=["--acl-file", acl_file],
        )
        srv_acl.start(auth=("op-probe", "probe-secret-42"))
        try:
            target = f"127.0.0.1:{srv_acl.port}"
            base_env = {
                k: v for k, v in os.environ.items()
                if not k.startswith("SOLEN_")
            }

            # Unauthenticated probes MUST fail (non-zero) because `default` is off
            for flag in ("--check-live", "--check-ready"):
                r_unauth = subprocess.run([bin_path, flag, target], env=base_env, capture_output=True, timeout=8.0)
                assert r_unauth.returncode != 0, f"{flag} unexpectedly exited 0 without auth on default-off server"

            # Valid 2-arg ACL auth via SOLEN_PROBE_USER + SOLEN_PROBE_PASS_FILE -> exit 0!
            env_good = dict(base_env, SOLEN_PROBE_USER="op-probe", SOLEN_PROBE_PASS_FILE=good_pass_file)
            for flag in ("--check-live", "--check-ready"):
                r_ok = subprocess.run([bin_path, flag, target], env=env_good, capture_output=True, timeout=8.0)
                assert r_ok.returncode == 0, f"{flag} with SOLEN_PROBE_USER+SOLEN_PROBE_PASS_FILE failed (rc={r_ok.returncode}): {r_ok.stderr!r}"

            # Valid 2-arg ACL auth via operator file env vars (SOLEN_REQUIREPASS_USER_FILE + SOLEN_PROBE_PASS_FILE) -> exit 0!
            env_op = dict(base_env, SOLEN_REQUIREPASS_USER_FILE=good_user_file, SOLEN_PROBE_PASS_FILE=good_pass_file)
            for flag in ("--check-live", "--check-ready"):
                r_op = subprocess.run([bin_path, flag, target], env=env_op, capture_output=True, timeout=8.0)
                assert r_op.returncode == 0, f"{flag} with SOLEN_REQUIREPASS_USER_FILE+SOLEN_PROBE_PASS_FILE failed (rc={r_op.returncode}): {r_op.stderr!r}"

            # Wrong password -> MUST fail (non-zero)!
            env_bad = dict(base_env, SOLEN_PROBE_USER="op-probe", SOLEN_PROBE_PASS_FILE=bad_pass_file)
            for flag in ("--check-live", "--check-ready"):
                r_bad = subprocess.run([bin_path, flag, target], env=env_bad, capture_output=True, timeout=8.0)
                assert r_bad.returncode != 0, f"{flag} unexpectedly exited 0 with wrong password"
            print("    [acl-probes ok] --check-live & --check-ready 2-arg ACL probes verified on default-off instance", flush=True)
        finally:
            srv_acl.stop()
    finally:
        shutil.rmtree(probe_work, ignore_errors=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="target/solen", help="Path to solen binary")
    ns = ap.parse_args()
    if not os.path.exists(ns.bin):
        print(f"ERROR: binary not found: {ns.bin}", file=sys.stderr)
        return 2

    t0 = time.monotonic()
    test_group1_boundaries_and_codecs(ns.bin)
    test_group2_multicore_4c(ns.bin)
    test_group3_security_and_durability(ns.bin)
    print(f"\nALL DEEP-TESTING ADVERSARIAL E2E CHECKS PASSED in {time.monotonic() - t0:.2f}s!", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
