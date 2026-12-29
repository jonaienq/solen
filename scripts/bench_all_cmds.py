#!/usr/bin/env python3
"""Reproducible 56-command apples-to-apples benchmark harness:
   solen vs Redis vs Valkey vs DragonflyDB.

All engines run in identical `--network host` Docker containers with equal core/thread
counts, persistence disabled, and parallel `valkey-benchmark` workers.

Usage:
  # Build release solen binary first (Linux / Docker):
  #   blood build solen.main -o target/solen --opt 3 --lto full
  #
  # Run all 4 engines (4 cores each, optional CPU pinning for zero noise):
  #   python3 scripts/bench_all_cmds.py --server-cpus 2-5 --client-cpus 6-9
  #
  # Quick single-engine re-run against a saved baseline:
  #   python3 scripts/bench_all_cmds.py --servers solen --compare bench_results.json
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import re
import shlex
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

HOST = "127.0.0.1"
VAL64 = "x" * 64
VAL32 = "y" * 32
LUA_SRC = "return redis.call('INCR', KEYS[1])"


# ---------------------------------------------------------------------------
# Minimal fast pipelined RESP2 client for seeding & sanity checks
# ---------------------------------------------------------------------------


def encode_cmd(args: Sequence[str | bytes]) -> bytes:
    parts = [f"*{len(args)}\r\n".encode()]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        parts.append(f"${len(b)}\r\n".encode())
        parts.append(b)
        parts.append(b"\r\n")
    return b"".join(parts)


class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 10.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def _readline(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF")
            self.buf.extend(chunk)

    def _readexact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(max(65536, n - len(self.buf)))
            if not chunk:
                raise ConnectionError("EOF")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def read_reply(self) -> Tuple[str, Any]:
        line = self._readline()
        tag = chr(line[0])
        rest = line[1:]
        if tag == "+":
            return ("+", rest.decode("utf-8", "replace"))
        if tag == "-":
            return ("-", rest.decode("utf-8", "replace"))
        if tag == ":":
            return (":", int(rest))
        if tag == "$":
            n = int(rest)
            if n < 0:
                return ("$", None)
            data = self._readexact(n + 2)[:-2]
            return ("$", data)
        if tag == "*":
            n = int(rest)
            if n < 0:
                return ("*", None)
            return ("*", [self.read_reply() for _ in range(n)])
        return (tag, rest)

    def cmd(self, *args: str | bytes) -> Tuple[str, Any]:
        self.sock.sendall(encode_cmd(args))
        return self.read_reply()

    def pipeline(self, cmds: Sequence[Sequence[str | bytes]], chunk_size: int = 1000) -> None:
        for i in range(0, len(cmds), chunk_size):
            batch = cmds[i : i + chunk_size]
            self.sock.sendall(b"".join(encode_cmd(c) for c in batch))
            for _ in range(len(batch)):
                self.read_reply()


def wait_server_ready(port: int, timeout_s: float = 25.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            c = RespClient(HOST, port, timeout=1.0)
            try:
                t, v = c.cmd("PING")
                if t == "+" and str(v).upper() == "PONG":
                    return
            finally:
                c.close()
        except Exception:
            time.sleep(0.1)
    raise RuntimeError(f"server on {HOST}:{port} did not become ready within {timeout_s}s")


def detect_server_version(port: int, fallback: str) -> str:
    c = RespClient(HOST, port)
    try:
        t, v = c.cmd("INFO", "server")
        if t == "$" and isinstance(v, bytes):
            txt = v.decode("utf-8", "replace")
            for key in ("valkey_version:", "dragonfly_version:", "redis_version:"):
                for line in txt.splitlines():
                    if line.startswith(key):
                        return line.split(":", 1)[1].strip()
    except Exception:
        pass
    finally:
        c.close()
    return fallback


def flushall(port: int) -> None:
    c = RespClient(HOST, port)
    try:
        c.cmd("FLUSHALL")
    finally:
        c.close()


# ---------------------------------------------------------------------------
# Category seeders (12-digit zero-padded keys matching valkey-benchmark __rand_int__)
# ---------------------------------------------------------------------------


def seed_strings(port: int) -> None:
    c = RespClient(HOST, port)
    try:
        cmds: List[List[str]] = []
        for i in range(0, 10000, 20):
            mset = ["MSET"]
            for j in range(i, min(i + 20, 10000)):
                k = f"{j:012d}"
                mset.extend([
                    f"str:{k}", VAL64,
                    f"cnt:{k}", "100",
                    f"m0:{k}", VAL32,
                    f"m1:{k}", VAL32,
                    f"m2:{k}", VAL32,
                    f"m3:{k}", VAL32,
                ])
            cmds.append(mset)
        c.pipeline(cmds, chunk_size=100)
    finally:
        c.close()


def seed_keys(port: int) -> None:
    c = RespClient(HOST, port)
    try:
        cmds: List[List[str]] = []
        for i in range(0, 50000, 50):
            mset = ["MSET"]
            for j in range(i, min(i + 50, 50000)):
                k = f"{j:012d}"
                mset.extend([f"del:{k}", VAL64])
                if j < 10000:
                    mset.extend([f"str:{k}", VAL64])
            cmds.append(mset)
        for j in range(10000):
            cmds.append(["EXPIRE", f"str:{j:012d}", "3600"])
        c.pipeline(cmds, chunk_size=200)
    finally:
        c.close()


def seed_hashes(port: int) -> None:
    c = RespClient(HOST, port)
    try:
        cmds: List[List[str]] = []
        fields: List[str] = []
        for fi in range(10):
            fields.extend([f"f{fi}", VAL64])
        for i in range(1000):
            k = f"{i:012d}"
            cmds.append(["HSET", f"h:{k}"] + fields)
            cmds.append(["HSET", f"hnum:{k}", "c", "1"])
        for i in range(20000):
            cmds.append(["HSET", f"hdel:{i:012d}", "f0", VAL32, "f1", VAL32])
        c.pipeline(cmds, chunk_size=200)
    finally:
        c.close()


def seed_lists(port: int) -> None:
    c = RespClient(HOST, port)
    try:
        cmds: List[List[str]] = []
        items100 = [f"item-{n:03d}-" + "z" * 24 for n in range(100)]
        for i in range(1000):
            k = f"{i:012d}"
            cmds.append(["RPUSH", f"lread:{k}"] + items100)
        for i in range(1000):
            k = f"{i:012d}"
            for _ in range(5):
                cmds.append(["RPUSH", f"lpop:{k}"] + items100)
                cmds.append(["RPUSH", f"rpop:{k}"] + items100)
        c.pipeline(cmds, chunk_size=100)
    finally:
        c.close()


def seed_sets(port: int) -> None:
    c = RespClient(HOST, port)
    try:
        cmds: List[List[str]] = []
        m20 = [f"m{n}" for n in range(20)]
        m20b = [f"m{n}" for n in range(10, 30)]
        m500 = [f"p{n}" for n in range(500)]
        cmds.append(["SADD", "{sinter}:sa"] + m20)
        cmds.append(["SADD", "{sinter}:sb"] + m20b)
        for i in range(1000):
            k = f"{i:012d}"
            cmds.append(["SADD", f"sread:{k}"] + m20)
            cmds.append(["SADD", f"spop:{k}"] + m500)
        c.pipeline(cmds, chunk_size=50)
    finally:
        c.close()


def seed_zsets(port: int) -> None:
    c = RespClient(HOST, port)
    try:
        cmds: List[List[str]] = []
        z50: List[str] = []
        for n in range(50):
            z50.extend([str(n * 10), f"m{n}"])
        z500: List[str] = []
        for n in range(500):
            z500.extend([str(n), f"p{n}"])
        for i in range(1000):
            k = f"{i:012d}"
            cmds.append(["ZADD", f"zread:{k}"] + z50)
            cmds.append(["ZADD", f"zpop:{k}"] + z500)
        c.pipeline(cmds, chunk_size=50)
    finally:
        c.close()


def seed_streams(port: int) -> None:
    c = RespClient(HOST, port)
    try:
        cmds: List[List[str]] = []
        for i in range(200):
            k = f"{i:012d}"
            for n in range(50):
                cmds.append(["XADD", f"stread:{k}", "*", "f1", f"val-{n:03d}"])
        c.pipeline(cmds, chunk_size=250)
    finally:
        c.close()


def seed_bitmaps(port: int) -> None:
    c = RespClient(HOST, port)
    try:
        cmds: List[List[str]] = []
        for i in range(1000):
            k = f"{i:012d}"
            cmds.append(["SETBIT", f"bm:{k}", "1023", "1"])
            cmds.append(["SETBIT", f"bm:{k}", "512", "1"])
            cmds.append(["SETBIT", f"bm:{k}", "128", "1"])
        c.pipeline(cmds, chunk_size=250)
    finally:
        c.close()


def seed_hll(port: int) -> None:
    c = RespClient(HOST, port)
    try:
        cmds: List[List[str]] = []
        elems = [f"elem-{n}" for n in range(50)]
        for i in range(1000):
            k = f"{i:012d}"
            cmds.append(["PFADD", f"hllread:{k}"] + elems)
        c.pipeline(cmds, chunk_size=100)
    finally:
        c.close()


def seed_lua(port: int) -> str:
    c = RespClient(HOST, port)
    try:
        t, v = c.cmd("SCRIPT", "LOAD", LUA_SRC)
        if t != "$" or not v:
            raise RuntimeError(f"SCRIPT LOAD failed: {t} {v}")
        return v.decode("utf-8")
    finally:
        c.close()


# ---------------------------------------------------------------------------
# 56-command suite definition
# ---------------------------------------------------------------------------


def build_suite(lua_sha: str) -> List[Tuple[str, Optional[Callable[[int], None]], List[Dict[str, Any]]]]:
    return [
        (
            "Protocol",
            None,
            [
                {"name": "PING", "r": 1, "n": 100000, "args": ["PING"]},
            ],
        ),
        (
            "Strings",
            seed_strings,
            [
                {"name": "SET", "r": 10000, "n": 100000, "args": ["SET", "str:__rand_int__", VAL64]},
                {"name": "GET", "r": 10000, "n": 100000, "args": ["GET", "str:__rand_int__"]},
                {"name": "INCR", "r": 10000, "n": 100000, "args": ["INCR", "cnt:__rand_int__"]},
                {"name": "DECR", "r": 10000, "n": 100000, "args": ["DECR", "cnt:__rand_int__"]},
                {"name": "INCRBY", "r": 10000, "n": 100000, "args": ["INCRBY", "cnt:__rand_int__", "5"]},
                {"name": "APPEND", "r": 10000, "n": 100000, "args": ["APPEND", "app:__rand_int__", "abcdefgh"]},
                {"name": "STRLEN", "r": 10000, "n": 100000, "args": ["STRLEN", "str:__rand_int__"]},
                {"name": "GETRANGE", "r": 10000, "n": 100000, "args": ["GETRANGE", "str:__rand_int__", "0", "31"]},
                {
                    "name": "MSET (4 keys)",
                    "r": 10000,
                    "n": 50000,
                    "args": [
                        "MSET",
                        "m0:__rand_int__", VAL32,
                        "m1:__rand_int__", VAL32,
                        "m2:__rand_int__", VAL32,
                        "m3:__rand_int__", VAL32,
                    ],
                },
                {
                    "name": "MGET (4 keys)",
                    "r": 10000,
                    "n": 50000,
                    "args": [
                        "MGET",
                        "m0:__rand_int__",
                        "m1:__rand_int__",
                        "m2:__rand_int__",
                        "m3:__rand_int__",
                    ],
                },
            ],
        ),
        (
            "Keys & TTL",
            seed_keys,
            [
                {"name": "EXISTS", "r": 10000, "n": 100000, "args": ["EXISTS", "str:__rand_int__"]},
                {"name": "TYPE", "r": 10000, "n": 100000, "args": ["TYPE", "str:__rand_int__"]},
                {"name": "EXPIRE", "r": 10000, "n": 100000, "args": ["EXPIRE", "str:__rand_int__", "3600"]},
                {"name": "TTL", "r": 10000, "n": 100000, "args": ["TTL", "str:__rand_int__"]},
                {"name": "DEL", "r": 50000, "n": 50000, "args": ["DEL", "del:__rand_int__"]},
            ],
        ),
        (
            "Hashes",
            seed_hashes,
            [
                {"name": "HSET", "r": 1000, "n": 100000, "args": ["HSET", "h:__rand_int__", "f0", VAL64]},
                {"name": "HGET", "r": 1000, "n": 100000, "args": ["HGET", "h:__rand_int__", "f0"]},
                {"name": "HMGET (4f)", "r": 1000, "n": 100000, "args": ["HMGET", "h:__rand_int__", "f0", "f1", "f2", "f3"]},
                {"name": "HINCRBY", "r": 1000, "n": 100000, "args": ["HINCRBY", "hnum:__rand_int__", "c", "1"]},
                {"name": "HLEN", "r": 1000, "n": 100000, "args": ["HLEN", "h:__rand_int__"]},
                {"name": "HGETALL (10f)", "r": 1000, "n": 50000, "args": ["HGETALL", "h:__rand_int__"]},
                {"name": "HDEL", "r": 20000, "n": 50000, "args": ["HDEL", "hdel:__rand_int__", "f0"]},
                {"name": "HEXPIRE", "r": 1000, "n": 50000, "args": ["HEXPIRE", "h:__rand_int__", "3600", "FIELDS", "1", "f0"]},
            ],
        ),
        (
            "Lists",
            seed_lists,
            [
                {"name": "LPUSH", "r": 1000, "n": 100000, "args": ["LPUSH", "lpush:__rand_int__", VAL64]},
                {"name": "RPUSH", "r": 1000, "n": 100000, "args": ["RPUSH", "rpush:__rand_int__", VAL64]},
                {"name": "LPOP", "r": 1000, "n": 100000, "args": ["LPOP", "lpop:__rand_int__"]},
                {"name": "RPOP", "r": 1000, "n": 100000, "args": ["RPOP", "rpop:__rand_int__"]},
                {"name": "LLEN", "r": 1000, "n": 100000, "args": ["LLEN", "lread:__rand_int__"]},
                {"name": "LRANGE (10)", "r": 1000, "n": 50000, "args": ["LRANGE", "lread:__rand_int__", "0", "9"]},
                {"name": "LRANGE (100)", "r": 1000, "n": 25000, "args": ["LRANGE", "lread:__rand_int__", "0", "99"]},
            ],
        ),
        (
            "Sets",
            seed_sets,
            [
                {"name": "SADD", "r": 1000, "n": 100000, "args": ["SADD", "s:__rand_int__", "m:__rand_int__"]},
                {"name": "SISMEMBER", "r": 1000, "n": 100000, "args": ["SISMEMBER", "sread:__rand_int__", "m0"]},
                {"name": "SCARD", "r": 1000, "n": 100000, "args": ["SCARD", "sread:__rand_int__"]},
                {"name": "SMEMBERS (20)", "r": 1000, "n": 50000, "args": ["SMEMBERS", "sread:__rand_int__"]},
                {"name": "SPOP", "r": 1000, "n": 100000, "args": ["SPOP", "spop:__rand_int__"]},
                {"name": "SINTER (2x20)", "r": 1, "n": 50000, "args": ["SINTER", "{sinter}:sa", "{sinter}:sb"]},
            ],
        ),
        (
            "Sorted Sets",
            seed_zsets,
            [
                {"name": "ZADD", "r": 1000, "n": 100000, "args": ["ZADD", "z:__rand_int__", "__rand_int__", "m:__rand_int__"]},
                {"name": "ZSCORE", "r": 1000, "n": 100000, "args": ["ZSCORE", "zread:__rand_int__", "m10"]},
                {"name": "ZCARD", "r": 1000, "n": 100000, "args": ["ZCARD", "zread:__rand_int__"]},
                {"name": "ZRANK", "r": 1000, "n": 100000, "args": ["ZRANK", "zread:__rand_int__", "m10"]},
                {"name": "ZRANGE (10)", "r": 1000, "n": 50000, "args": ["ZRANGE", "zread:__rand_int__", "0", "9"]},
                {"name": "ZINCRBY", "r": 1000, "n": 100000, "args": ["ZINCRBY", "zread:__rand_int__", "1", "m10"]},
                {"name": "ZPOPMIN", "r": 1000, "n": 100000, "args": ["ZPOPMIN", "zpop:__rand_int__"]},
            ],
        ),
        (
            "Streams",
            seed_streams,
            [
                {"name": "XADD", "r": 200, "n": 50000, "args": ["XADD", "st:__rand_int__", "*", "f1", VAL32]},
                {"name": "XLEN", "r": 200, "n": 100000, "args": ["XLEN", "stread:__rand_int__"]},
                {"name": "XRANGE (10)", "r": 200, "n": 50000, "args": ["XRANGE", "stread:__rand_int__", "-", "+", "COUNT", "10"]},
                {"name": "XREAD (5)", "r": 200, "n": 50000, "args": ["XREAD", "COUNT", "5", "STREAMS", "stread:__rand_int__", "0-0"]},
            ],
        ),
        (
            "Bitmaps",
            seed_bitmaps,
            [
                {"name": "SETBIT", "r": 1000, "n": 100000, "args": ["SETBIT", "bm:__rand_int__", "512", "1"]},
                {"name": "GETBIT", "r": 1000, "n": 100000, "args": ["GETBIT", "bm:__rand_int__", "512"]},
                {"name": "BITCOUNT", "r": 1000, "n": 100000, "args": ["BITCOUNT", "bm:__rand_int__"]},
            ],
        ),
        (
            "HyperLogLog",
            seed_hll,
            [
                {"name": "PFADD", "r": 1000, "n": 100000, "args": ["PFADD", "hll:__rand_int__", "e:__rand_int__"]},
                {"name": "PFCOUNT", "r": 1000, "n": 100000, "args": ["PFCOUNT", "hllread:__rand_int__"]},
            ],
        ),
        (
            "Pub/Sub",
            None,
            [
                {"name": "PUBLISH", "r": 1000, "n": 100000, "args": ["PUBLISH", "ch:__rand_int__", VAL64]},
            ],
        ),
        (
            "Lua Scripting",
            None,
            [
                {"name": "EVAL (INCR)", "r": 10000, "n": 50000, "args": ["EVAL", LUA_SRC, "1", "lua:__rand_int__"]},
                {"name": "EVALSHA (INCR)", "r": 10000, "n": 50000, "args": ["EVALSHA", lua_sha, "1", "lua:__rand_int__"]},
            ],
        ),
    ]


def build_server_specs(args: argparse.Namespace) -> List[Dict[str, Any]]:
    solen_bin = os.path.abspath(args.solen_bin)
    cpuset = [f"--cpuset-cpus={args.server_cpus}"] if args.server_cpus else []
    common = cpuset + [
        "--network", "host",
        "--security-opt", "seccomp=unconfined",
        "--ulimit", "memlock=-1",
    ]
    all_specs: Dict[str, Dict[str, Any]] = {
        "solen": {
            "id": "solen",
            "label": f"solen ({args.cores}c, io_uring)",
            "docker_args": common + [
                "--entrypoint", "",
                "-v", f"{solen_bin}:/usr/local/bin/solen:ro",
                args.solen_base_image,
                "/usr/local/bin/solen",
                "--host", "0.0.0.0",
                "--port", str(args.port),
                "--cores", str(args.cores),
                "--cluster-mode", "standalone",
            ],
        },
        "redis": {
            "id": "redis",
            "label": f"Redis ({args.cores} io-threads)",
            "docker_args": common + [
                args.redis_image,
                "redis-server",
                "--port", str(args.port),
                "--save", "",
                "--appendonly", "no",
                "--io-threads", str(args.cores),
                "--protected-mode", "no",
            ],
        },
        "valkey": {
            "id": "valkey",
            "label": f"Valkey ({args.cores} io-threads)",
            "docker_args": common + [
                args.valkey_image,
                "valkey-server",
                "--port", str(args.port),
                "--save", "",
                "--appendonly", "no",
                "--io-threads", str(args.cores),
                "--protected-mode", "no",
            ],
        },
        "dragonfly": {
            "id": "dragonfly",
            "label": f"DragonflyDB ({args.cores} proactors)",
            "docker_args": common + [
                args.dragonfly_image,
                f"--port={args.port}",
                f"--proactor_threads={args.cores}",
                "--dbfilename=",
                "--bind=0.0.0.0",
            ],
        },
    }
    selected = [s.strip() for s in args.servers.split(",") if s.strip()]
    for s in selected:
        if s not in all_specs:
            raise SystemExit(f"Unknown server '{s}'. Choose from: {', '.join(all_specs)}")
    if "solen" in selected and not os.path.isfile(solen_bin):
        raise SystemExit(
            f"solen binary not found at {solen_bin}.\n"
            f"Build it first: blood build solen.main -o target/solen --opt 3 --lto full"
        )
    return [all_specs[s] for s in selected]


def sanity_check_cmd(port: int, cmd_args: Sequence[str]) -> Tuple[bool, str]:
    concrete = [a.replace("__rand_int__", "000000000000") for a in cmd_args]
    c = RespClient(HOST, port)
    try:
        tag, val = c.cmd(*concrete)
        if tag == "-":
            return (False, str(val))
        return (True, "")
    except Exception as exc:
        return (False, str(exc))
    finally:
        c.close()


def run_one_cmd_bench(
    spec: Dict[str, Any],
    port: int,
    workers: int,
    clients: int,
    pipeline: int,
) -> Dict[str, Any]:
    ok, err = sanity_check_cmd(port, spec["args"])
    if not ok:
        return {"supported": False, "error": err}

    cmd_quoted = " ".join(shlex.quote(a) for a in spec["args"])
    n = spec["n"]
    r = spec["r"]
    worker_seq = " ".join(str(i) for i in range(workers))
    shell_script = (
        f"rm -f /tmp/b_*.txt; "
        f"for i in {worker_seq}; do "
        f"valkey-benchmark -h {HOST} -p {port} -c {clients} -P {pipeline} -n {n} -r {r} "
        f"--seed $((100 + i)) --precision 2 -q {cmd_quoted} >/tmp/b_${{i}}.txt 2>&1 & "
        f"done; wait; cat /tmp/b_*.txt"
    )
    proc = subprocess.run(
        ["docker", "exec", "bench-client", "sh", "-c", shell_script],
        capture_output=True,
        text=True,
        timeout=180,
    )
    out = proc.stdout + "\n" + proc.stderr
    if "Error from server:" in out:
        first_err = next((ln for ln in out.splitlines() if "Error from server:" in ln), "server error")
        return {"supported": False, "error": first_err.strip()}

    ms = re.findall(r"([\d.]+)\s+requests per second,\s+p50=([\d.]+)", out)
    if len(ms) != workers:
        return {"supported": False, "error": f"parse failed ({len(ms)}/{workers}): {out.strip()[:160]}"}
    rps = sum(float(m[0]) for m in ms)
    p50 = sum(float(m[1]) for m in ms) / len(ms)
    return {"supported": True, "rps": round(rps, 1), "p50_ms": round(p50, 2)}


def run_server(srv: Dict[str, Any], args: argparse.Namespace) -> Dict[str, Any]:
    cname = f"bench-srv-{srv['id']}"
    subprocess.run(["docker", "rm", "-f", cname], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    cmd = ["docker", "run", "-d", "--rm", "--name", cname] + srv["docker_args"]
    subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL)
    results: Dict[str, Any] = {"label": srv["label"], "version": "", "cmds": {}}
    try:
        wait_server_ready(args.port, timeout_s=25.0)
        results["version"] = detect_server_version(args.port, srv["id"])
        # Warm up server & CPU clocks
        _ = run_one_cmd_bench(
            {"name": "WARMUP", "r": 1, "n": 50000, "args": ["PING"]},
            args.port,
            args.workers,
            args.clients_per_worker,
            args.pipeline,
        )
        flushall(args.port)
        lua_sha = seed_lua(args.port)
        suite = build_suite(lua_sha)

        for cat, seeder, specs in suite:
            flushall(args.port)
            if cat == "Lua Scripting":
                lua_sha = seed_lua(args.port)
                for sp in specs:
                    if sp["name"].startswith("EVALSHA"):
                        sp["args"][1] = lua_sha
            if seeder is not None:
                seeder(args.port)
            for sp in specs:
                res = run_one_cmd_bench(
                    sp,
                    args.port,
                    args.workers,
                    args.clients_per_worker,
                    args.pipeline,
                )
                results["cmds"][sp["name"]] = res
                if res["supported"]:
                    print(f"  [{srv['id']:9s}] {sp['name']:16s} -> {res['rps']:11,.0f} rps (p50={res['p50_ms']:.2f} ms)", flush=True)
                else:
                    print(f"  [{srv['id']:9s}] {sp['name']:16s} -> N/A ({res['error']})", flush=True)
    finally:
        subprocess.run(["docker", "rm", "-f", cname], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(0.5)
    return results


def print_summary(all_res: Dict[str, Any], compare_res: Optional[Dict[str, Any]] = None) -> None:
    dummy_suite = build_suite("0" * 40)
    server_ids = [sid for sid in ("solen", "redis", "valkey", "dragonfly") if sid in all_res]
    peers = [sid for sid in ("redis", "valkey", "dragonfly") if sid in all_res]

    headers = ["Category", "Command"]
    for sid in server_ids:
        ver = all_res[sid].get("version", "")
        tag = f"{sid} {ver}".strip() if ver and ver != sid else sid
        headers.append(tag)
    if "solen" in all_res:
        for p in peers:
            headers.append(f"vs {p}")
        if compare_res and "solen" in compare_res:
            headers.append("vs baseline")

    print("\n| " + " | ".join(headers) + " |")
    print("|" + "|".join(["---", "---"] + ["---:"] * (len(headers) - 2)) + "|")

    wins: Dict[str, List[int]] = {p: [0, 0] for p in peers}
    wins["fastest"] = [0, 0]

    for cat, _, specs in dummy_suite:
        for sp in specs:
            name = sp["name"]
            vals: Dict[str, Optional[float]] = {}
            for sid in server_ids:
                r = all_res[sid]["cmds"].get(name, {})
                vals[sid] = r["rps"] if r.get("supported") else None

            row = [cat, f"`{name}`"]
            for sid in server_ids:
                v = vals[sid]
                row.append("N/A" if v is None else f"{v:,.0f}")

            if "solen" in all_res:
                a = vals["solen"]
                for p in peers:
                    b = vals[p]
                    if a is None or b is None or b == 0:
                        row.append("—")
                    else:
                        wins[p][1] += 1
                        if a >= b:
                            wins[p][0] += 1
                        if a >= b * 2.0:
                            row.append(f"**{a / b:.2f}×**")
                        else:
                            pct = (a / b - 1.0) * 100.0
                            row.append(f"**{pct:+.0f}%**" if pct >= 0 else f"{pct:+.0f}%")

                if compare_res and "solen" in compare_res:
                    base_r = compare_res["solen"]["cmds"].get(name, {})
                    bv = base_r["rps"] if base_r.get("supported") else None
                    if a is None or bv is None or bv == 0:
                        row.append("—")
                    elif a >= bv * 2.0:
                        row.append(f"**{a / bv:.2f}×**")
                    else:
                        pct = (a / bv - 1.0) * 100.0
                        row.append(f"**{pct:+.0f}%**" if pct >= 0 else f"{pct:+.0f}%")

                present = [v for v in vals.values() if v is not None]
                if a is not None and len(present) > 1:
                    wins["fastest"][1] += 1
                    if a == max(present):
                        wins["fastest"][0] += 1

            print("| " + " | ".join(row) + " |")

    if "solen" in all_res and peers:
        print("\n=== Win Tally ===")
        for p in peers:
            print(f"  solen >= {p:11s}: {wins[p][0]} / {wins[p][1]}")
        print(f"  solen #1 overall    : {wins['fastest'][0]} / {wins['fastest'][1]}")


def parse_args() -> argparse.Namespace:
    repo_root = Path(__file__).resolve().parent.parent
    p = argparse.ArgumentParser(description="56-command apples-to-apples benchmark (solen vs Redis/Valkey/DragonflyDB)")
    p.add_argument("--solen-bin", default=str(repo_root / "target" / "solen"), help="Path to compiled Linux solen binary")
    p.add_argument("--solen-base-image", default="debian:trixie-slim", help="Base container image for running solen binary")
    p.add_argument("--redis-image", default="redis:alpine", help="Docker image for Redis")
    p.add_argument("--valkey-image", default="valkey/valkey:8.1-alpine", help="Docker image for Valkey + valkey-benchmark client")
    p.add_argument("--dragonfly-image", default="docker.dragonflydb.io/dragonflydb/dragonfly:latest", help="Docker image for DragonflyDB")
    p.add_argument("--servers", default="solen,redis,valkey,dragonfly", help="Comma-separated list of servers to benchmark")
    p.add_argument("--cores", type=int, default=4, help="Threads/cores allocated to each server")
    p.add_argument("--server-cpus", default="", help="Optional Docker --cpuset-cpus for server containers (e.g. '2-5')")
    p.add_argument("--client-cpus", default="", help="Optional Docker --cpuset-cpus for benchmark client container (e.g. '6-9')")
    p.add_argument("--workers", type=int, default=4, help="Parallel valkey-benchmark client processes")
    p.add_argument("--clients-per-worker", type=int, default=32, help="Connections per valkey-benchmark process (-c)")
    p.add_argument("--pipeline", type=int, default=16, help="Pipeline depth per connection (-P)")
    p.add_argument("--port", type=int, default=16379, help="TCP port on host network")
    p.add_argument("--out", default="bench_results.json", help="Output JSON results path")
    p.add_argument("--compare", default="", help="Optional baseline JSON path to merge/compare against")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    servers = build_server_specs(args)
    compare_res: Optional[Dict[str, Any]] = None
    if args.compare:
        with open(args.compare) as f:
            compare_res = json.load(f)

    print(
        f"Host: {platform.machine()} / {platform.platform()} | "
        f"cores={args.cores} server_cpus={args.server_cpus or 'auto'} client_cpus={args.client_cpus or 'auto'} | "
        f"workers={args.workers} c={args.clients_per_worker} P={args.pipeline}",
        flush=True,
    )

    subprocess.run(["docker", "rm", "-f", "bench-client"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    client_cmd = ["docker", "run", "-d", "--rm", "--name", "bench-client", "--network", "host"]
    if args.client_cpus:
        client_cmd.append(f"--cpuset-cpus={args.client_cpus}")
    client_cmd.extend([args.valkey_image, "sleep", "3600"])
    subprocess.run(client_cmd, check=True, stdout=subprocess.DEVNULL)

    all_res: Dict[str, Any] = {}
    try:
        for srv in servers:
            print(f"\n=== Benchmarking {srv['label']} ===", flush=True)
            all_res[srv["id"]] = run_server(srv, args)
    finally:
        subprocess.run(["docker", "rm", "-f", "bench-client"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    # If benchmarking a subset with --compare, carry peer baselines forward for comparison table
    display_res = dict(all_res)
    if compare_res:
        for k, v in compare_res.items():
            if k not in display_res:
                display_res[k] = v

    with open(args.out, "w") as f:
        json.dump(all_res, f, indent=2)
    print(f"\nSaved JSON results to {args.out}", flush=True)
    print_summary(display_res, compare_res=compare_res)


if __name__ == "__main__":
    main()
