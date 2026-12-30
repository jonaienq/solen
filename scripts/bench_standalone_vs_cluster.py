#!/usr/bin/env python3
"""
Apples-to-apples Standalone (NO cluster mode) vs Cluster/HA Benchmark Suite:
  solen vs Redis 8 vs Valkey 8.1 vs DragonflyDB 2.2

Scientifically rigorous methodology (eliminating two well-known `valkey-benchmark` pitfalls):
  1. Never uses `valkey-benchmark --cluster -t get` (which generates fresh random `{tag}`s
     causing ~99% cache misses returning 5-byte `$-1\r\n` instead of real 64-byte values).
  2. Never uses built-in `-t hset,lpush,zadd` (which hit only 1 key: `myhash`/`mylist`/`myzset`).
  Instead, selects 12 deterministic CRC16 hash tags (1 per slot range 0..11, evenly spanning
  all 3 cluster masters, all 12 Solen groups, and all 4 standalone cores), pre-seeds 1,000
  keys per tag (12,000 keys total) before GET, resolves each tag's exact owning primary via
  `CLUSTER SLOTS` (or round-robins across all 3 pods for transparent proxy mode), and runs
  the EXACT SAME command stream, keyspace, and client concurrency across BOTH Standalone
  and Cluster/HA configurations!

Matrix covered:
  - Section 1 — Standalone 1-Core (`1c`, NO cluster mode, persistence off):
      * Core 6 commands (`SET`, `GET`, `INCR`, `HSET`, `LPUSH`, `ZADD`) at BOTH `-P 1`
        (unpipelined RPS + p50/p99) and `-P 16` (pipelined peak), 3x interleaved.
      * 20-command focused `-P 16` matrix (pure per-core speed across all data types,
        all big leads, and all 4 prior lagging commands), 3x interleaved.
  - Section 2 — Standalone 4-Core (`4c`, NO cluster mode, persistence off):
      * Core 6 commands at BOTH `-P 1` and `-P 16` (same 12-tag generator as Cluster/HA
        for an exact 1:1 Standalone vs Cluster ratio!), 3x interleaved.
  - Section 3 — Cluster / HA Mode (exact same 12-tag Core 6 commands at `-P 1` & `-P 16`, 3x):
      * Solen 3-pod RF=3 Cluster (`quorum-ram` 1c & 2c direct, `quorum-ram` 2c proxy,
        `quorum-durable` 1c WAL fdatasync — all with HMAC bus auth enabled)
      * Redis 8 Cluster 6-pod (3 Masters + 3 Replicas, 1c/pod, AOF off & AOF everysec)
      * Valkey 8.1 Cluster 6-pod (3 Masters + 3 Replicas, 1c/pod, AOF off & AOF everysec)
      * DragonflyDB 2.2 (`--cluster_mode=emulated` 4c single-node & 3-pod 1M+2R HA 2c/pod)
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import re
import shlex
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))
import bench_all_cmds as bac  # noqa: E402

HOST = "127.0.0.1"
ROTATIONS = [
    ["solen", "redis", "valkey", "dragonfly"],
    ["redis", "valkey", "dragonfly", "solen"],
    ["valkey", "dragonfly", "solen", "redis"],
]
CORE_6_NAMES = ["SET", "GET", "INCR", "HSET", "LPUSH", "ZADD"]


def crc16_xmodem(data: bytes) -> int:
    crc = 0
    for b in data:
        crc ^= b << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
    return crc


def key_hash_slot(key: str) -> int:
    s = key.find("{")
    if s != -1:
        e = key.find("}", s + 1)
        if e != -1 and e > s + 1:
            key = key[s + 1 : e]
    return crc16_xmodem(key.encode("utf-8")) & 16383


def pick_group_tags(num_groups: int = 12) -> List[Tuple[str, int]]:
    """Deterministic [(tag, slot), ...] with 1 tag inside each of the 12 slot buckets 0..11."""
    found: Dict[int, Tuple[str, int]] = {}
    i = 0
    while len(found) < num_groups:
        tag = f"bg{i}"
        slot = key_hash_slot(f"{{{tag}}}")
        g = (slot * num_groups) // 16384
        if g not in found:
            found[g] = (tag, slot)
        i += 1
    return [found[g] for g in range(num_groups)]


GROUP_TAGS = pick_group_tags(12)


def run(cmd: Sequence[str], check: bool = True, capture: bool = False, timeout: int = 240) -> subprocess.CompletedProcess:
    return subprocess.run(list(cmd), check=check, text=True, capture_output=capture, timeout=timeout)


def wait_port(host: str, port: int, timeout: float = 25.0) -> None:
    dl = time.monotonic() + timeout
    while time.monotonic() < dl:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"port {host}:{port} not ready after {timeout}s")


def resolve_tag_ports_via_cluster_slots(seed_port: int) -> List[int]:
    """Resolves the exact owning primary port for each of the 12 GROUP_TAGS via `CLUSTER SLOTS`."""
    c = bac.RespClient(HOST, seed_port, timeout=5.0)
    try:
        tag, raw = c.cmd("CLUSTER", "SLOTS")
        if tag != "*" or not raw:
            raise RuntimeError(f"CLUSTER SLOTS failed on :{seed_port}: {tag} {raw}")
        ranges: List[Tuple[int, int, int]] = []
        for entry_tag, entry in raw:
            if entry_tag != "*" or len(entry) < 3:
                continue
            s0 = int(entry[0][1])
            s1 = int(entry[1][1])
            prim = entry[2][1]
            p_port = int(prim[1][1])
            ranges.append((s0, s1, p_port))
        out: List[int] = []
        for _, slot in GROUP_TAGS:
            owner = None
            for s0, s1, pp in ranges:
                if s0 <= slot <= s1:
                    owner = pp
                    break
            if owner is None:
                raise RuntimeError(f"slot {slot} not covered in CLUSTER SLOTS: {ranges}")
            out.append(owner)
        return out
    finally:
        c.close()


def seed_12tag_strings(tag_ports: Sequence[int], keys_per_tag: int = 1000) -> None:
    """Seeds 100% of GET keys (`str:{tag}:000000000000..000000000999`) directly on each owning port."""
    by_port: Dict[int, List[str]] = {}
    for (tag, _), port in zip(GROUP_TAGS, tag_ports):
        by_port.setdefault(port, []).append(tag)
    for port, tags in by_port.items():
        c = bac.RespClient(HOST, port, timeout=15.0)
        try:
            cmds: List[List[str]] = []
            for tag in tags:
                for i in range(keys_per_tag):
                    cmds.append(["SET", f"str:{{{tag}}}:{i:012d}", bac.VAL64])
            c.pipeline(cmds, chunk_size=250)
        finally:
            c.close()


def verify_12tag_get_hits(tag_ports: Sequence[int]) -> Tuple[bool, str]:
    """Confirms every single tag returns a real 64-byte string (never nil / MOVED)."""
    for (tag, _), port in zip(GROUP_TAGS, tag_ports):
        c = bac.RespClient(HOST, port, timeout=5.0)
        try:
            t, v = c.cmd("GET", f"str:{{{tag}}}:000000000000")
            if t != "$" or v != bac.VAL64.encode():
                return (False, f"tag={tag} port={port} got ({t}, {v!r})")
        finally:
            c.close()
    return (True, "")


def parse_vb_full(out: str) -> Optional[Dict[str, float]]:
    m_rps = re.search(r"throughput summary:\s+([\d.]+)\s+requests per second", out)
    m_lat = re.search(
        r"latency summary \(msec\):\s*\n\s*avg\s+min\s+p50\s+p95\s+p99\s+max\s*\n\s*"
        r"([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)",
        out,
    )
    if not m_rps or not m_lat:
        return None
    return {
        "rps": float(m_rps.group(1)),
        "avg_ms": float(m_lat.group(1)),
        "min_ms": float(m_lat.group(2)),
        "p50_ms": float(m_lat.group(3)),
        "p95_ms": float(m_lat.group(4)),
        "p99_ms": float(m_lat.group(5)),
        "max_ms": float(m_lat.group(6)),
    }


def make_core6_cmd_args(cmd_name: str, tag: str) -> List[str]:
    if cmd_name == "SET":
        return ["SET", f"str:{{{tag}}}:__rand_int__", bac.VAL64]
    if cmd_name == "GET":
        return ["GET", f"str:{{{tag}}}:__rand_int__"]
    if cmd_name == "INCR":
        return ["INCR", f"cnt:{{{tag}}}:__rand_int__"]
    if cmd_name == "HSET":
        return ["HSET", f"h:{{{tag}}}:__rand_int__", "f0", bac.VAL64]
    if cmd_name == "LPUSH":
        return ["LPUSH", f"l:{{{tag}}}:__rand_int__", bac.VAL64]
    if cmd_name == "ZADD":
        return ["ZADD", f"z:{{{tag}}}:__rand_int__", "__rand_int__", "m:__rand_int__"]
    raise ValueError(f"unknown core6 cmd {cmd_name}")


def run_12tag_benchmark(
    client_container: str,
    tag_ports: Sequence[int],
    cmd_name: str,
    *,
    clients_per_tag: int,
    pipeline: int,
    n_per_tag: int,
    r_per_tag: int = 1000,
    retries: int = 2,
) -> Dict[str, Any]:
    """
    Runs 12 parallel `valkey-benchmark` workers (1 per slot tag 0..11) simultaneously,
    routing each tag directly to `tag_ports[g]`. Guarantees 100% identical workload,
    0 MOVED redirects, and 100% real GET hits across both Standalone and Cluster/HA!
    """
    assert len(tag_ports) == 12
    launch_cmds = []
    for g in range(12):
        tag = GROUP_TAGS[g][0]
        port = tag_ports[g]
        cargs = " ".join(shlex.quote(a) for a in make_core6_cmd_args(cmd_name, tag))
        launch_cmds.append(
            f"valkey-benchmark -h {HOST} -p {port} -c {clients_per_tag} -P {pipeline} "
            f"-n {n_per_tag} -r {r_per_tag} --seed $((300 + {g})) --precision 2 {cargs} "
            f">/tmp/vb12_{g}.txt 2>&1 &"
        )
    sh = (
        "rm -f /tmp/vb12_*.txt; "
        + " ".join(launch_cmds)
        + " wait; for i in 0 1 2 3 4 5 6 7 8 9 10 11; do echo '===W==='; cat /tmp/vb12_${i}.txt; done"
    )
    last_err = ""
    for attempt in range(max(1, retries)):
        proc = run(["docker", "exec", client_container, "sh", "-c", sh], check=False, capture=True, timeout=240)
        out = proc.stdout + "\n" + proc.stderr
        if "Error from server:" in out or "MOVED " in out:
            first_err = next(
                (ln.strip() for ln in out.splitlines() if "Error from server:" in ln or "MOVED " in ln),
                "server error",
            )
            last_err = first_err
            if attempt + 1 < retries:
                time.sleep(1.0)
                continue
            return {"supported": False, "error": first_err}
        parts = [p for p in out.split("===W===") if p.strip()]
        valid = [x for x in (parse_vb_full(p) for p in parts) if x is not None]
        if proc.returncode == 0 and len(valid) == 12:
            return {
                "supported": True,
                "rps": round(sum(x["rps"] for x in valid), 1),
                "p50_ms": round(statistics.median(x["p50_ms"] for x in valid), 2),
                "p95_ms": round(statistics.median(x["p95_ms"] for x in valid), 2),
                "p99_ms": round(max(x["p99_ms"] for x in valid), 2),
            }
        last_err = f"rc={proc.returncode} parsed={len(valid)}/12: {out.strip()[-240:]}"
        if attempt + 1 < retries:
            time.sleep(1.0)
    return {"supported": False, "error": last_err}


def run_4worker_custom(
    client_container: str,
    port: int,
    cmd_args: Sequence[str],
    *,
    workers: int,
    clients: int,
    pipeline: int,
    n: int,
    r: int,
) -> Dict[str, Any]:
    ok, err = bac.sanity_check_cmd(port, cmd_args)
    if not ok:
        return {"supported": False, "error": err}
    cmd_q = " ".join(shlex.quote(a) for a in cmd_args)
    wseq = " ".join(str(i) for i in range(workers))
    sh = (
        f"rm -f /tmp/vbc_*.txt; "
        f"for i in {wseq}; do "
        f"valkey-benchmark -h {HOST} -p {port} -c {clients} -P {pipeline} -n {n} -r {r} "
        f"--seed $((100 + i)) --precision 2 {cmd_q} >/tmp/vbc_${{i}}.txt 2>&1 & "
        f"done; wait; "
        f"for i in {wseq}; do echo '===W==='; cat /tmp/vbc_${{i}}.txt; done"
    )
    proc = run(["docker", "exec", client_container, "sh", "-c", sh], check=False, capture=True, timeout=240)
    out = proc.stdout + "\n" + proc.stderr
    if "Error from server:" in out:
        first_err = next((ln.strip() for ln in out.splitlines() if "Error from server:" in ln), "server error")
        return {"supported": False, "error": first_err}
    parts = [p for p in out.split("===W===") if p.strip()]
    valid = [x for x in (parse_vb_full(p) for p in parts) if x is not None]
    if proc.returncode != 0 or len(valid) != workers:
        return {"supported": False, "error": f"parse failed ({len(valid)}/{workers}): {out.strip()[-200:]}"}
    return {
        "supported": True,
        "rps": round(sum(x["rps"] for x in valid), 1),
        "p50_ms": round(statistics.median(x["p50_ms"] for x in valid), 2),
        "p95_ms": round(statistics.median(x["p95_ms"] for x in valid), 2),
        "p99_ms": round(max(x["p99_ms"] for x in valid), 2),
    }


def agg_runs(runs: List[Dict[str, Any]]) -> Dict[str, Any]:
    ok_runs = [x for x in runs if x.get("supported")]
    if not ok_runs:
        err = runs[0].get("error", "unsupported") if runs else "no runs"
        return {"supported": False, "error": err}
    rpss = sorted(x["rps"] for x in ok_runs)
    med = statistics.median(rpss)
    spread = round((rpss[-1] - rpss[0]) / med * 100.0, 2) if med > 0 else 0.0
    return {
        "supported": True,
        "runs_rps": [x["rps"] for x in ok_runs],
        "median_rps": round(med, 1),
        "min_rps": round(rpss[0], 1),
        "max_rps": round(rpss[-1], 1),
        "spread_pct": spread,
        "median_p50_ms": round(statistics.median(x["p50_ms"] for x in ok_runs), 2),
        "median_p99_ms": round(statistics.median(x["p99_ms"] for x in ok_runs), 2),
    }


def start_client_container(name: str, valkey_image: str, client_cpus: str) -> None:
    run(["docker", "rm", "-f", name], check=False)
    cmd = ["docker", "run", "-d", "--rm", "--name", name, "--network", "host"]
    if client_cpus:
        cmd.append(f"--cpuset-cpus={client_cpus}")
    cmd.extend([valkey_image, "sleep", "7200"])
    run(cmd, check=True)


def stop_containers(names: Sequence[str]) -> None:
    if names:
        run(["docker", "rm", "-f", *names], check=False)


def build_standalone_docker_args(
    srv_id: str,
    cores: int,
    port: int,
    server_cpus: str,
    solen_bin: str,
    redis_image: str,
    valkey_image: str,
    dragonfly_image: str,
    extra_df_args: Optional[List[str]] = None,
) -> List[str]:
    cpuset = [f"--cpuset-cpus={server_cpus}"] if server_cpus else []
    common = cpuset + [
        "--network", "host",
        "--security-opt", "seccomp=unconfined",
        "--ulimit", "memlock=-1",
    ]
    if srv_id == "solen":
        return common + [
            "--entrypoint", "",
            "-v", f"{solen_bin}:/usr/local/bin/solen:ro",
            "debian:trixie-slim",
            "/usr/local/bin/solen",
            "--host", "0.0.0.0",
            "--port", str(port),
            "--cores", str(cores),
            "--cluster-mode", "standalone",
        ]
    if srv_id == "redis":
        return common + [
            redis_image,
            "redis-server",
            "--port", str(port),
            "--save", "",
            "--appendonly", "no",
            "--io-threads", str(cores),
            "--protected-mode", "no",
        ]
    if srv_id == "valkey":
        return common + [
            valkey_image,
            "valkey-server",
            "--port", str(port),
            "--save", "",
            "--appendonly", "no",
            "--io-threads", str(cores),
            "--protected-mode", "no",
        ]
    if srv_id == "dragonfly":
        args = common + [
            dragonfly_image,
            f"--port={port}",
            f"--proactor_threads={cores}",
            "--dbfilename=",
            "--bind=0.0.0.0",
        ]
        if extra_df_args:
            args.extend(extra_df_args)
        return args
    raise ValueError(f"unknown srv_id {srv_id}")


# ---------------------------------------------------------------------------
# Standalone 1c & 4c (NO cluster mode)
# ---------------------------------------------------------------------------

def build_standalone_1c_20cmd_suite(lua_sha: str) -> List[Tuple[str, Optional[Callable[[int], None]], List[Dict[str, Any]]]]:
    """20 focused commands covering every data type, all big leads, and all 4 prior lagging cmds."""
    return [
        ("Strings", bac.seed_strings, [
            {"name": "SET", "r": 10000, "n": 100000, "args": ["SET", "str:__rand_int__", bac.VAL64]},
            {"name": "GET", "r": 10000, "n": 100000, "args": ["GET", "str:__rand_int__"]},
            {"name": "GETRANGE", "r": 10000, "n": 100000, "args": ["GETRANGE", "str:__rand_int__", "0", "31"]},
            {"name": "INCR", "r": 10000, "n": 100000, "args": ["INCR", "cnt:__rand_int__"]},
        ]),
        ("Hashes", bac.seed_hashes, [
            {"name": "HSET", "r": 1000, "n": 100000, "args": ["HSET", "h:__rand_int__", "f0", bac.VAL64]},
            {"name": "HGET", "r": 1000, "n": 100000, "args": ["HGET", "h:__rand_int__", "f0"]},
            {"name": "HGETALL (10f)", "r": 1000, "n": 50000, "args": ["HGETALL", "h:__rand_int__"]},
            {"name": "HEXPIRE", "r": 1000, "n": 50000, "args": ["HEXPIRE", "h:__rand_int__", "3600", "FIELDS", "1", "f0"]},
        ]),
        ("Lists", bac.seed_lists, [
            {"name": "LPUSH", "r": 1000, "n": 100000, "args": ["LPUSH", "lpush:__rand_int__", bac.VAL64]},
            {"name": "RPUSH", "r": 1000, "n": 100000, "args": ["RPUSH", "rpush:__rand_int__", bac.VAL64]},
            {"name": "LPOP", "r": 1000, "n": 100000, "args": ["LPOP", "lpop:__rand_int__"]},
            {"name": "LRANGE (10)", "r": 1000, "n": 50000, "args": ["LRANGE", "lread:__rand_int__", "0", "9"]},
            {"name": "LRANGE (100)", "r": 1000, "n": 25000, "args": ["LRANGE", "lread:__rand_int__", "0", "99"]},
        ]),
        ("Sets", bac.seed_sets, [
            {"name": "SADD", "r": 1000, "n": 100000, "args": ["SADD", "s:__rand_int__", "m:__rand_int__"]},
            {"name": "SMEMBERS (20)", "r": 1000, "n": 50000, "args": ["SMEMBERS", "sread:__rand_int__"]},
            {"name": "SINTER (2x20)", "r": 1, "n": 50000, "args": ["SINTER", "{sinter}:sa", "{sinter}:sb"]},
        ]),
        ("Sorted Sets", bac.seed_zsets, [
            {"name": "ZADD", "r": 1000, "n": 100000, "args": ["ZADD", "z:__rand_int__", "__rand_int__", "m:__rand_int__"]},
            {"name": "ZRANGE (10)", "r": 1000, "n": 50000, "args": ["ZRANGE", "zread:__rand_int__", "0", "9"]},
        ]),
        ("Streams", bac.seed_streams, [
            {"name": "XADD", "r": 200, "n": 50000, "args": ["XADD", "st:__rand_int__", "*", "f1", bac.VAL32]},
        ]),
        ("Lua", None, [
            {"name": "EVAL (INCR)", "r": 10000, "n": 50000, "args": ["EVAL", bac.LUA_SRC, "1", "lua:__rand_int__"]},
            {"name": "EVALSHA (INCR)", "r": 10000, "n": 50000, "args": ["EVALSHA", lua_sha, "1", "lua:__rand_int__"]},
        ]),
    ]


def measure_12tag_core6(
    client_container: str,
    tag_ports: Sequence[int],
    *,
    repeats: int,
    label: str,
    flush_fn: Callable[[], None],
    n_p1_per_tag: int = 5000,
    n_p16_write_per_tag: int = 25000,
    n_p16_read_per_tag: int = 40000,
) -> Dict[str, Any]:
    """
    Measures all 6 core commands at BOTH `-P 1` (72 total conns = 6/tag) and `-P 16`
    (120 total conns = 10/tag) with 100% real GET hits verified before measuring GET.
    """
    p1_runs: Dict[str, List[Dict[str, Any]]] = {c: [] for c in CORE_6_NAMES}
    p16_runs: Dict[str, List[Dict[str, Any]]] = {c: [] for c in CORE_6_NAMES}

    # Warmup
    _ = run_12tag_benchmark(client_container, tag_ports, "SET", clients_per_tag=6, pipeline=16, n_per_tag=5000)

    for r_idx in range(repeats):
        for cname in CORE_6_NAMES:
            if cname == "GET":
                flush_fn()
                seed_12tag_strings(tag_ports, keys_per_tag=1000)
                ok_hit, hit_err = verify_12tag_get_hits(tag_ports)
                if not ok_hit:
                    raise RuntimeError(f"[{label}] GET pre-check failed: {hit_err}")
            else:
                flush_fn()

            res_p1 = run_12tag_benchmark(
                client_container, tag_ports, cname,
                clients_per_tag=6, pipeline=1, n_per_tag=n_p1_per_tag, r_per_tag=1000, retries=3,
            )
            p1_runs[cname].append(res_p1)

            if cname != "GET":
                flush_fn()
            res_p16 = run_12tag_benchmark(
                client_container, tag_ports, cname,
                clients_per_tag=10, pipeline=16,
                n_per_tag=(n_p16_read_per_tag if cname == "GET" else n_p16_write_per_tag),
                r_per_tag=1000, retries=3,
            )
            p16_runs[cname].append(res_p16)
            print(
                f"  [{label:34s} r{r_idx + 1}/{repeats}] {cname:5s} "
                f"P=1: {res_p1.get('rps', 0):9,.0f} rps (p50={res_p1.get('p50_ms', 0):.2f}ms p99={res_p1.get('p99_ms', 0):.2f}ms) | "
                f"P=16: {res_p16.get('rps', 0):10,.0f} rps (p50={res_p16.get('p50_ms', 0):.2f}ms)",
                flush=True,
            )
    return {
        "core6_p1": {c: agg_runs(p1_runs[c]) for c in CORE_6_NAMES},
        "core6_p16": {c: agg_runs(p16_runs[c]) for c in CORE_6_NAMES},
    }


def run_standalone_profile(
    client_container: str,
    cores: int,
    server_cpus: str,
    port: int,
    rounds: int,
    include_p16_20cmd: bool,
    args: argparse.Namespace,
) -> Dict[str, Any]:
    p1_runs: Dict[str, Dict[str, List[Dict[str, Any]]]] = {s: {c: [] for c in CORE_6_NAMES} for s in ("solen", "redis", "valkey", "dragonfly")}
    p16_core_runs: Dict[str, Dict[str, List[Dict[str, Any]]]] = {s: {c: [] for c in CORE_6_NAMES} for s in ("solen", "redis", "valkey", "dragonfly")}
    p16_20_runs: Dict[str, Dict[str, List[Dict[str, Any]]]] = {s: {} for s in ("solen", "redis", "valkey", "dragonfly")}
    versions: Dict[str, str] = {}
    tag_ports = [port] * 12

    for r_idx in range(rounds):
        order = ROTATIONS[r_idx % len(ROTATIONS)]
        print(f"\n==> [Standalone {cores}c Round {r_idx + 1}/{rounds}] order={order} cpus={server_cpus}", flush=True)
        for srv in order:
            cname = f"bsvc-sa-{cores}c-{srv}"
            stop_containers([cname])
            dargs = build_standalone_docker_args(
                srv, cores, port, server_cpus, args.solen_bin,
                args.redis_image, args.valkey_image, args.dragonfly_image,
            )
            run(["docker", "run", "-d", "--rm", "--name", cname, *dargs])
            try:
                bac.wait_server_ready(port, timeout_s=25.0)
                versions[srv] = bac.detect_server_version(port, srv)

                res_c6 = measure_12tag_core6(
                    client_container, tag_ports,
                    repeats=1,
                    label=f"standalone-{cores}c-{srv}",
                    flush_fn=lambda p=port: bac.flushall(p),
                    n_p1_per_tag=(5000 if cores == 1 else 8000),
                    n_p16_write_per_tag=(25000 if cores == 1 else 35000),
                    n_p16_read_per_tag=(35000 if cores == 1 else 50000),
                )
                for cmd_n in CORE_6_NAMES:
                    # Extract single-run entry
                    p1_entry = res_c6["core6_p1"][cmd_n]
                    p16_entry = res_c6["core6_p16"][cmd_n]
                    if p1_entry.get("supported"):
                        p1_runs[srv][cmd_n].append({
                            "supported": True,
                            "rps": p1_entry["median_rps"],
                            "p50_ms": p1_entry["median_p50_ms"],
                            "p99_ms": p1_entry["median_p99_ms"],
                        })
                    else:
                        p1_runs[srv][cmd_n].append(p1_entry)
                    if p16_entry.get("supported"):
                        p16_core_runs[srv][cmd_n].append({
                            "supported": True,
                            "rps": p16_entry["median_rps"],
                            "p50_ms": p16_entry["median_p50_ms"],
                            "p99_ms": p16_entry["median_p99_ms"],
                        })
                    else:
                        p16_core_runs[srv][cmd_n].append(p16_entry)

                if include_p16_20cmd:
                    bac.flushall(port)
                    lua_sha = bac.seed_lua(port)
                    suite = build_standalone_1c_20cmd_suite(lua_sha)
                    for cat, seeder, specs in suite:
                        bac.flushall(port)
                        if cat == "Lua":
                            lua_sha = bac.seed_lua(port)
                            for sp in specs:
                                if sp["name"].startswith("EVALSHA"):
                                    sp["args"][1] = lua_sha
                        if seeder is not None:
                            seeder(port)
                        for sp in specs:
                            r20 = run_4worker_custom(
                                client_container, port, sp["args"],
                                workers=4, clients=32, pipeline=16, n=sp["n"], r=sp["r"],
                            )
                            p16_20_runs[srv].setdefault(sp["name"], []).append(r20)
                            if r20.get("supported"):
                                print(f"    [{srv:9s} 1c P=16] {sp['name']:15s} -> {r20['rps']:10,.0f} rps (p50={r20['p50_ms']:.2f}ms)", flush=True)
                            else:
                                print(f"    [{srv:9s} 1c P=16] {sp['name']:15s} -> N/A ({r20.get('error')})", flush=True)
            finally:
                stop_containers([cname])
                time.sleep(0.4)

    out: Dict[str, Any] = {
        "cores": cores,
        "server_cpus": server_cpus,
        "rounds": rounds,
        "versions": versions,
        "workload_note": "12 deterministic slot-tag workers (1,000 keys/tag = 12,000 keys), 100% verified GET hits; P=1 uses 72 conns, P=16 uses 120 conns",
        "core6_p1": {srv: {c: agg_runs(p1_runs[srv][c]) for c in CORE_6_NAMES} for srv in ("solen", "redis", "valkey", "dragonfly")},
        "core6_p16": {srv: {c: agg_runs(p16_core_runs[srv][c]) for c in CORE_6_NAMES} for srv in ("solen", "redis", "valkey", "dragonfly")},
    }
    if include_p16_20cmd:
        cmd_names = list(p16_20_runs["solen"].keys())
        out["p16_20cmd"] = {
            cname: {srv: agg_runs(p16_20_runs[srv].get(cname, [])) for srv in ("solen", "redis", "valkey", "dragonfly")}
            for cname in cmd_names
        }
    return out


# ---------------------------------------------------------------------------
def detect_fs_info(path: str) -> Dict[str, str]:
    """Detects mount source, filesystem type, and mount target for `path` (fail-closed tmpfs guard)."""
    os.makedirs(path, exist_ok=True)
    fstype = "unknown"
    source = "unknown"
    target = "unknown"
    if platform.system() == "Linux":
        r = run(["findmnt", "-no", "SOURCE,FSTYPE,TARGET", "-T", path], check=False, capture=True)
        if r.returncode == 0 and r.stdout.strip():
            parts = r.stdout.strip().split(None, 2)
            if len(parts) >= 3:
                source, fstype, target = parts[0], parts[1], parts[2]
        if fstype == "unknown":
            r2 = run(["stat", "-f", "-c", "%T", path], check=False, capture=True)
            if r2.returncode == 0 and r2.stdout.strip():
                fstype = r2.stdout.strip().lower()
    else:
        r = run(["df", "-T", path], check=False, capture=True)
        if r.returncode == 0:
            lines = [ln for ln in r.stdout.splitlines() if ln.strip()]
            if len(lines) >= 2:
                parts = lines[-1].split()
                if len(parts) >= 2:
                    source, fstype = parts[0], parts[1]
        if fstype == "unknown":
            r2 = run(["df", "-h", path], check=False, capture=True)
            if r2.returncode == 0:
                lines = [ln for ln in r2.stdout.splitlines() if ln.strip()]
                if len(lines) >= 2:
                    parts = lines[-1].split()
                    source = parts[0]
                    target = parts[-1]
                    fstype = "apfs" if platform.system() == "Darwin" else "unknown"
    return {
        "data_root": os.path.abspath(path),
        "fstype": fstype,
        "mount_source": source,
        "mount_target": target,
    }


def require_real_disk(data_root: str, allow_tmpfs: bool, label: str) -> Dict[str, str]:
    info = detect_fs_info(data_root)
    if not allow_tmpfs and info["fstype"].lower() in ("tmpfs", "ramfs", "devtmpfs", "unknown", ""):
        raise RuntimeError(
            f"REFUSING to benchmark disk-backed mode '{label}' on unverified/memory filesystem "
            f"({info['fstype']} at {info['data_root']}). Pass --data-root on a real disk "
            f"(e.g. $HOME/.cache/solen-bench) or explicitly pass --allow-tmpfs."
        )
    return info


# Cluster / HA Mode Matrix (Solen, Redis Cluster, Valkey Cluster, Dragonfly)
# ---------------------------------------------------------------------------

def measure_solen_cluster_config(
    client_container: str,
    solen_bin: str,
    durability: str,
    cores_per_pod: int,
    proxy_redirects: bool,
    use_hmac: bool,
    repeats: int,
    data_root: str,
    allow_tmpfs: bool = False,
) -> Dict[str, Any]:
    base_c = 17479
    base_b = 27479
    peers = ",".join(f"{i}=127.0.0.1:{base_c + i}:{base_b + i * 10}" for i in range(3))
    label = f"solen-3pod-{durability}-{cores_per_pod}c-{'proxy' if proxy_redirects else 'direct'}"
    fs_info = (
        require_real_disk(data_root, allow_tmpfs, label)
        if durability != "quorum-ram"
        else detect_fs_info(data_root)
    )
    work = tempfile.mkdtemp(prefix=f"bsvc-solen-{durability}-{cores_per_pod}c-", dir=data_root)
    names = [f"bsvc-solen-p{i}" for i in range(3)]
    stop_containers(names)
    print(
        f"\n==> [{label}] starting 3-pod RF=3 Solen cluster (hmac={use_hmac}, "
        f"fs={fs_info['fstype']} on {fs_info['mount_source']} @ {work})...",
        flush=True,
    )
    try:
        procs = []
        for i in range(3):
            pdir = os.path.join(work, f"p{i}")
            os.makedirs(pdir, exist_ok=True)
            cmd = [
                "docker", "run", "-d", "--rm", "--name", names[i],
                "--user", f"{os.getuid()}:{os.getgid()}",
                "--network", "host",
                "--security-opt", "seccomp=unconfined",
                "--ulimit", "memlock=-1",
                "-v", f"{solen_bin}:/usr/local/bin/solen:ro",
                "-v", f"{pdir}:/var/lib/solen",
                "debian:trixie-slim",
                "/usr/local/bin/solen",
                "--cluster-mode", "cluster",
                "--node-id", str(i),
                "--host", "127.0.0.1",
                "--port", str(base_c + i),
                "--cluster-port", str(base_b + i * 10),
                "--peers", peers,
                "--cores", str(cores_per_pod),
                "--groups", "12",
                "--rf", "3",
                "--durability", durability,
            ]
            if proxy_redirects:
                cmd.append("--proxy-redirects")
            if use_hmac:
                cmd.extend(["--cluster-secret", "bench-bus-secret"])
            if durability != "quorum-ram":
                cmd.extend(["--data-dir", "/var/lib/solen"])
            procs.append(subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
        for p in procs:
            out_s, err_s = p.communicate(timeout=30)
            if p.returncode != 0:
                raise RuntimeError(f"solen pod failed: {out_s} {err_s}")

        for i in range(3):
            wait_port(HOST, base_c + i, timeout=25.0)

        # Wait for full 3-pod quorum + stable balanced slot map across all 3 pods
        dl = time.monotonic() + 45.0
        streak = 0
        last_map = ""
        while time.monotonic() < dl:
            ready = 0
            for i in range(3):
                r = run(["docker", "exec", client_container, "valkey-cli", "-p", str(base_c + i), "CLUSTER", "READY"], check=False, capture=True)
                if r.returncode == 0 and r.stdout.strip() == "OK":
                    ready += 1
            if ready == 3:
                maps = []
                balanced = True
                for i in range(3):
                    r = run(["docker", "exec", client_container, "valkey-cli", "-p", str(base_c + i), "CLUSTER", "NODES"], check=False, capture=True)
                    if r.returncode != 0:
                        maps = []
                        break
                    lines = []
                    slot_counts = []
                    for ln in r.stdout.strip().splitlines():
                        parts = ln.split()
                        if len(parts) < 8 or "fail" in parts[2] or "disconnected" in parts[7]:
                            lines = []
                            break
                        slots = " ".join(sorted(parts[8:]))
                        if "master" in parts[2] and slots:
                            slot_counts.append(len(parts[8:]))
                        lines.append(f"{parts[0]}:{parts[1]}:{slots}")
                    if len(lines) != 3:
                        maps = []
                        break
                    if sorted(slot_counts) != [4, 4, 4]:
                        balanced = False
                    maps.append("|".join(sorted(lines)))
                if len(maps) == 3 and len(set(maps)) == 1 and balanced:
                    if maps[0] == last_map:
                        streak += 1
                    else:
                        last_map = maps[0]
                        streak = 1
                    if streak >= 4:
                        break
                else:
                    streak = 0
            time.sleep(0.4)
        else:
            raise RuntimeError(f"{label} did not converge")

        if proxy_redirects:
            # Simulate a K8s Service spreading connections evenly across all 3 pods (2/3 forwarded, 1/3 local)
            tag_ports = [base_c + (g % 3) for g in range(12)]
        else:
            # Standard cluster-aware client routing each tag to its exact owning primary via CLUSTER SLOTS
            tag_ports = resolve_tag_ports_via_cluster_slots(base_c)

        def flush_all_pods() -> None:
            for i in range(3):
                run(["docker", "exec", client_container, "valkey-cli", "-p", str(base_c + i), "FLUSHALL"], check=False, capture=True)

        data = measure_12tag_core6(
            client_container, tag_ports,
            repeats=repeats,
            label=label,
            flush_fn=flush_all_pods,
            n_p1_per_tag=(1000 if durability == "quorum-durable" else 5000),
            n_p16_write_per_tag=(10000 if durability == "quorum-durable" else 25000),
            n_p16_read_per_tag=40000,
        )
        dbsizes = []
        for i in range(3):
            r = run(["docker", "exec", client_container, "valkey-cli", "-p", str(base_c + i), "DBSIZE"], check=False, capture=True)
            dbsizes.append(r.stdout.strip())
        dur_sem = (
            "synchronous_quorum_fdatasync"
            if durability == "quorum-durable"
            else ("synchronous_quorum_ram_wal_1s" if durability == "quorum-ram-wal" else "synchronous_quorum_ram")
        )
        return {
            "engine": "solen",
            "topology": f"3 pods RF=3 Multi-VSR+ synchronous quorum ({durability}, {cores_per_pod}c/pod, {'proxy' if proxy_redirects else 'cluster-aware direct'}, HMAC={'on' if use_hmac else 'off'})",
            "durability_semantics": dur_sem,
            "storage": fs_info,
            "tag_ports": tag_ports,
            "post_dbsize_per_pod": dbsizes,
            **data,
        }
    finally:
        stop_containers(names)
        run(["docker", "run", "--rm", "-v", f"{work}:/cleanup", "debian:trixie-slim", "sh", "-c", "rm -rf /cleanup/*"], check=False)
        run(["rm", "-rf", work], check=False)


def measure_redis_or_valkey_cluster_6pod(
    client_container: str,
    engine: str,
    image: str,
    server_bin: str,
    cli_bin: str,
    aof_everysec: bool,
    repeats: int,
    data_root: str,
    allow_tmpfs: bool = False,
) -> Dict[str, Any]:
    """Starts a real 6-pod (3 Masters + 3 Replicas) Redis/Valkey Cluster (1c/pod) and benchmarks 12-tag Core 6."""
    base_p = 17500 if engine == "redis" else 17600
    names = [f"bsvc-{engine}-c{i}" for i in range(6)]
    aof_tag = "aof" if aof_everysec else "noaof"
    label = f"{engine}-cluster-6pod-3m3r-{aof_tag}"
    fs_info = (
        require_real_disk(data_root, allow_tmpfs, label)
        if aof_everysec
        else detect_fs_info(data_root)
    )
    work = tempfile.mkdtemp(prefix=f"bsvc-{engine}-cl-", dir=data_root)
    os.chmod(work, 0o755)
    stop_containers(names)
    print(
        f"\n==> [{label}] starting 6-pod (3M+3R) {engine} Cluster (aof_everysec={aof_everysec}, "
        f"fs={fs_info['fstype']} on {fs_info['mount_source']} @ {work})...",
        flush=True,
    )
    try:
        for i in range(6):
            pdir = os.path.join(work, f"n{i}")
            os.makedirs(pdir, exist_ok=True)
            os.chmod(pdir, 0o777)
            port = base_p + i
            cmd = [
                "docker", "run", "-d", "--name", names[i],
                "--network", "host",
                "-v", f"{pdir}:/data",
                image,
                server_bin,
                "--port", str(port),
                "--dir", "/data",
                "--cluster-enabled", "yes",
                "--cluster-config-file", f"nodes-{port}.conf",
                "--cluster-node-timeout", "5000",
                "--cluster-announce-ip", "127.0.0.1",
                "--protected-mode", "no",
                "--io-threads", "1",
                "--save", "",
                "--appendonly", "yes" if aof_everysec else "no",
            ]
            if engine == "redis":
                # Redis 8.12+ enables cluster-bus-port-protected-mode by default and exits
                # immediately unless tls-cluster is enabled or protected mode is disabled.
                cmd.extend(["--cluster-bus-port-protected-mode", "no"])
            if aof_everysec:
                cmd.extend(["--appendfsync", "everysec"])
            run(cmd, check=True)

        for i in range(6):
            try:
                wait_port(HOST, base_p + i, timeout=25.0)
            except TimeoutError:
                logs = run(["docker", "logs", names[i]], check=False, capture=True)
                print(f"!!! [{label}] container {names[i]} failed to open port {base_p + i}:\n{logs.stdout}\n{logs.stderr}", flush=True)
                raise

        addrs = [f"127.0.0.1:{base_p + i}" for i in range(6)]
        run(
            ["docker", "exec", names[0], cli_bin, "--cluster", "create", *addrs, "--cluster-replicas", "1", "--cluster-yes"],
            check=True, capture=True, timeout=60,
        )

        dl = time.monotonic() + 30.0
        while time.monotonic() < dl:
            ok_cnt = 0
            for i in range(6):
                r = run(["docker", "exec", names[0], cli_bin, "-p", str(base_p + i), "CLUSTER", "INFO"], check=False, capture=True)
                if r.returncode == 0 and "cluster_state:ok" in r.stdout:
                    ok_cnt += 1
            if ok_cnt == 6:
                break
            time.sleep(0.3)
        else:
            raise RuntimeError(f"{label} cluster_state never reached ok")

        tag_ports = resolve_tag_ports_via_cluster_slots(base_p)

        def flush_masters() -> None:
            for p in sorted(set(tag_ports)):
                run(["docker", "exec", names[0], cli_bin, "-p", str(p), "FLUSHALL"], check=False, capture=True)

        data = measure_12tag_core6(
            client_container, tag_ports,
            repeats=repeats,
            label=label,
            flush_fn=flush_masters,
            n_p1_per_tag=5000,
            n_p16_write_per_tag=25000,
            n_p16_read_per_tag=40000,
        )
        dbsizes = []
        for i in range(6):
            r = run(["docker", "exec", names[0], cli_bin, "-p", str(base_p + i), "DBSIZE"], check=False, capture=True)
            dbsizes.append(r.stdout.strip())
        ver = bac.detect_server_version(base_p, engine)
        return {
            "engine": engine,
            "version": ver,
            "topology": f"6 pods (3 Masters + 3 Replicas, 1c/pod, async replication, AOF={'everysec' if aof_everysec else 'off'})",
            "durability_semantics": "async_replication_aof_everysec" if aof_everysec else "async_replication_ram",
            "storage": fs_info,
            "tag_ports": tag_ports,
            "post_dbsize_per_pod": dbsizes,
            **data,
        }
    finally:
        stop_containers(names)
        run(["docker", "run", "--rm", "-v", f"{work}:/cleanup", "debian:trixie-slim", "sh", "-c", "rm -rf /cleanup/*"], check=False)
        run(["rm", "-rf", work], check=False)


def measure_dragonfly_cluster_and_ha(
    client_container: str,
    dragonfly_image: str,
    server_cpus: str,
    repeats: int,
) -> Dict[str, Any]:
    out: Dict[str, Any] = {}

    # 1. Single-node --cluster_mode=emulated (4c)
    cname = "bsvc-df-emulated"
    port = 17700
    stop_containers([cname])
    print("\n==> [dragonfly-emulated-4c] starting DragonflyDB --cluster_mode=emulated (4c)...", flush=True)
    dargs = build_standalone_docker_args(
        "dragonfly", 4, port, server_cpus, "", "", "", dragonfly_image,
        extra_df_args=["--cluster_mode=emulated"],
    )
    run(["docker", "run", "-d", "--rm", "--name", cname, *dargs])
    try:
        bac.wait_server_ready(port, timeout_s=25.0)
        ver = bac.detect_server_version(port, "dragonfly")
        tag_ports = resolve_tag_ports_via_cluster_slots(port)
        data = measure_12tag_core6(
            client_container, tag_ports,
            repeats=repeats,
            label="dragonfly-emulated-4c",
            flush_fn=lambda: bac.flushall(port),
            n_p1_per_tag=6000,
            n_p16_write_per_tag=30000,
            n_p16_read_per_tag=45000,
        )
        out["dragonfly-cluster-emulated-4c"] = {
            "engine": "dragonfly",
            "version": ver,
            "topology": "1 pod, 4 proactors, --cluster_mode=emulated (no replication; measures emulated cluster-slot routing)",
            "durability_semantics": "single_node_ram",
            "tag_ports": tag_ports,
            **data,
        }
    finally:
        stop_containers([cname])
        time.sleep(0.5)

    # 2. 3-Pod HA (1 Master + 2 Async Replicas, 2c/pod) — OSS DragonflyDB HA topology
    names = [f"bsvc-df-ha-{i}" for i in range(3)]
    base_p = 17710
    stop_containers(names)
    print("\n==> [dragonfly-ha-3pod-1m2r-2c] starting 3-pod DragonflyDB HA (1M + 2 async replicas, 2c/pod)...", flush=True)
    try:
        for i in range(3):
            p_i = base_p + i
            cmd = [
                "docker", "run", "-d", "--rm", "--name", names[i],
                "--network", "host",
                "--security-opt", "seccomp=unconfined",
                "--ulimit", "memlock=-1",
                dragonfly_image,
                f"--port={p_i}",
                "--proactor_threads=2",
                "--dbfilename=",
                "--bind=0.0.0.0",
            ]
            run(cmd, check=True)
        for i in range(3):
            wait_port(HOST, base_p + i, timeout=25.0)
        for i in (1, 2):
            run(["docker", "exec", client_container, "valkey-cli", "-p", str(base_p + i), "REPLICAOF", "127.0.0.1", str(base_p)], check=True, capture=True)
        dl = time.monotonic() + 25.0
        while time.monotonic() < dl:
            r = run(["docker", "exec", client_container, "valkey-cli", "-p", str(base_p), "INFO", "replication"], check=False, capture=True)
            if r.returncode == 0 and "connected_slaves:2" in r.stdout:
                break
            time.sleep(0.3)
        ver = bac.detect_server_version(base_p, "dragonfly")
        data = measure_12tag_core6(
            client_container, [base_p] * 12,
            repeats=repeats,
            label="dragonfly-ha-3pod-1m2r-2c",
            flush_fn=lambda: bac.flushall(base_p),
            n_p1_per_tag=5000,
            n_p16_write_per_tag=25000,
            n_p16_read_per_tag=40000,
        )
        dbsizes = []
        for i in range(3):
            r = run(["docker", "exec", client_container, "valkey-cli", "-p", str(base_p + i), "DBSIZE"], check=False, capture=True)
            dbsizes.append(r.stdout.strip())
        out["dragonfly-ha-3pod-1m2r-2c"] = {
            "engine": "dragonfly",
            "version": ver,
            "topology": "3 pods (1 Master + 2 Async Replicas, 2 proactors/pod, persistence off — OSS Dragonfly HA topology)",
            "durability_semantics": "async_replication_ram",
            "post_dbsize_per_pod": dbsizes,
            **data,
        }
    finally:
        stop_containers(names)
    return out


def print_markdown_report(doc: Dict[str, Any]) -> None:
    if "standalone_1c" in doc:
        s1 = doc["standalone_1c"]
        print("\n### 1-Core Standalone (NO cluster mode) `-P 1` (RPS / p50 / p99)")
        print("| Cmd | Solen 1c | Redis 1c | Valkey 1c | Dragonfly 1c |")
        print("|---|---:|---:|---:|---:|")
        for c in CORE_6_NAMES:
            cols = [c]
            for eng in ("solen", "redis", "valkey", "dragonfly"):
                e = s1["core6_p1"][eng][c]
                cols.append(f"{e['median_rps']:,.0f} ({e['median_p50_ms']:.2f}/{e['median_p99_ms']:.2f}ms)" if e.get("supported") else "N/A")
            print("| " + " | ".join(cols) + " |")

        print("\n### 1-Core Standalone (NO cluster mode) `-P 16` (20-Command Focused Matrix)")
        print("| Cmd | Solen 1c | Redis 1c | Valkey 1c | Dragonfly 1c |")
        print("|---|---:|---:|---:|---:|")
        for cname, per_eng in s1.get("p16_20cmd", {}).items():
            cols = [cname]
            for eng in ("solen", "redis", "valkey", "dragonfly"):
                e = per_eng[eng]
                cols.append(f"{e['median_rps']:,.0f}" if e.get("supported") else "N/A")
            print("| " + " | ".join(cols) + " |")

    if "standalone_4c" in doc:
        s4 = doc["standalone_4c"]
        print("\n### 4-Core Standalone (NO cluster mode, same 12-tag workload) `-P 1` & `-P 16`")
        print("| Cmd | Solen 4c P=16 | Redis 4t P=16 | Valkey 4t P=16 | Dragonfly 4c P=16 | Solen 4c P=1 (p50) | Redis 4t P=1 (p50) |")
        print("|---|---:|---:|---:|---:|---:|---:|")
        for c in CORE_6_NAMES:
            def f16(eng: str) -> str:
                e = s4["core6_p16"][eng][c]
                return f"{e['median_rps']:,.0f}" if e.get("supported") else "N/A"
            def f1(eng: str) -> str:
                e = s4["core6_p1"][eng][c]
                return f"{e['median_rps']:,.0f} ({e['median_p50_ms']:.2f}ms)" if e.get("supported") else "N/A"
            print(f"| {c} | {f16('solen')} | {f16('redis')} | {f16('valkey')} | {f16('dragonfly')} | {f1('solen')} | {f1('redis')} |")

    if "cluster_ha" in doc:
        print("\n### Cluster / HA Mode Matrix (same 12-tag workload, 100% verified GET hits)")
        print("| Configuration | SET P=16 | GET P=16 | LPUSH P=16 | ZADD P=16 | SET P=1 (p50/p99) | GET P=1 (p50/p99) |")
        print("|---|---:|---:|---:|---:|---:|---:|")
        for name, cfg in doc["cluster_ha"].items():
            c16 = cfg["core6_p16"]
            c1 = cfg["core6_p1"]
            def g16(k: str) -> str:
                e = c16.get(k, {})
                return f"{e['median_rps']:,.0f}" if e.get("supported") else "N/A"
            def g1(k: str) -> str:
                e = c1.get(k, {})
                return f"{e['median_rps']:,.0f} ({e['median_p50_ms']:.2f}/{e['median_p99_ms']:.2f}ms)" if e.get("supported") else "N/A"
            print(f"| {name} | {g16('SET')} | {g16('GET')} | {g16('LPUSH')} | {g16('ZADD')} | {g1('SET')} | {g1('GET')} |")


def main() -> None:
    ap = argparse.ArgumentParser(description="Apples-to-apples Standalone vs Cluster/HA benchmark suite")
    ap.add_argument("--solen-bin", required=True)
    ap.add_argument("--redis-image", default="redis:alpine")
    ap.add_argument("--valkey-image", default="valkey/valkey:8.1-alpine")
    ap.add_argument("--dragonfly-image", default="docker.dragonflydb.io/dragonflydb/dragonfly:latest")
    ap.add_argument("--server-cpu-1c", default="2")
    ap.add_argument("--server-cpus-4c", default="2-5")
    ap.add_argument("--client-cpus", default="6-9")
    ap.add_argument("--port", type=int, default=16479)
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--cluster-repeats", type=int, default=3)
    ap.add_argument("--skip-standalone-1c", action="store_true")
    ap.add_argument("--skip-standalone-4c", action="store_true")
    ap.add_argument("--skip-cluster", action="store_true")
    ap.add_argument(
        "--data-root",
        default=os.path.join(os.path.expanduser("~"), ".cache", "solen-bench"),
        help="Real-disk directory for WAL/AOF benchmark volumes (refuses tmpfs unless --allow-tmpfs)",
    )
    ap.add_argument("--allow-tmpfs", action="store_true", help="Explicitly allow tmpfs for disk-backed modes (for debugging only)")
    ap.add_argument(
        "--cluster-filter",
        default="",
        help="Optional comma-separated subset of cluster_ha config keys to run",
    )
    ap.add_argument("--commit", default="unknown")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    args.solen_bin = os.path.abspath(args.solen_bin)
    args.data_root = os.path.abspath(os.path.expanduser(args.data_root))
    os.makedirs(args.data_root, exist_ok=True)
    storage_info = detect_fs_info(args.data_root)
    cli_name = "bsvc-client"
    start_client_container(cli_name, args.valkey_image, args.client_cpus)

    want_cluster = {k.strip() for k in args.cluster_filter.split(",") if k.strip()}

    def run_cl(key: str) -> bool:
        return (not want_cluster) or (key in want_cluster)

    doc: Dict[str, Any] = {
        "schema_version": 3,
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "solen_commit": args.commit,
        "machine": {"platform": platform.platform(), "arch": platform.machine(), "cpus": os.cpu_count()},
        "storage": storage_info,
        "group_tags": [{"group": i, "tag": t, "slot": s} for i, (t, s) in enumerate(GROUP_TAGS)],
    }
    try:
        if not args.skip_standalone_1c:
            doc["standalone_1c"] = run_standalone_profile(
                cli_name, 1, args.server_cpu_1c, args.port, args.rounds, True, args,
            )
        if not args.skip_standalone_4c:
            doc["standalone_4c"] = run_standalone_profile(
                cli_name, 4, args.server_cpus_4c, args.port, args.rounds, False, args,
            )
        if not args.skip_cluster:
            cl: Dict[str, Any] = {}
            if run_cl("solen-cluster-3pod-quorum-ram-1c"):
                cl["solen-cluster-3pod-quorum-ram-1c"] = measure_solen_cluster_config(
                    cli_name, args.solen_bin, "quorum-ram", 1, False, True, args.cluster_repeats, args.data_root, args.allow_tmpfs,
                )
            if run_cl("solen-cluster-3pod-quorum-ram-2c"):
                cl["solen-cluster-3pod-quorum-ram-2c"] = measure_solen_cluster_config(
                    cli_name, args.solen_bin, "quorum-ram", 2, False, True, args.cluster_repeats, args.data_root, args.allow_tmpfs,
                )
            if run_cl("solen-cluster-3pod-quorum-ram-2c-proxy"):
                cl["solen-cluster-3pod-quorum-ram-2c-proxy"] = measure_solen_cluster_config(
                    cli_name, args.solen_bin, "quorum-ram", 2, True, True, args.cluster_repeats, args.data_root, args.allow_tmpfs,
                )
            if run_cl("solen-cluster-3pod-quorum-ram-wal-1c"):
                cl["solen-cluster-3pod-quorum-ram-wal-1c"] = measure_solen_cluster_config(
                    cli_name, args.solen_bin, "quorum-ram-wal", 1, False, True, args.cluster_repeats, args.data_root, args.allow_tmpfs,
                )
            if run_cl("solen-cluster-3pod-quorum-durable-1c"):
                cl["solen-cluster-3pod-quorum-durable-1c"] = measure_solen_cluster_config(
                    cli_name, args.solen_bin, "quorum-durable", 1, False, True, args.cluster_repeats, args.data_root, args.allow_tmpfs,
                )
            if run_cl("redis-cluster-6pod-3m3r-noaof"):
                cl["redis-cluster-6pod-3m3r-noaof"] = measure_redis_or_valkey_cluster_6pod(
                    cli_name, "redis", args.redis_image, "redis-server", "redis-cli", False, args.cluster_repeats, args.data_root, args.allow_tmpfs,
                )
            if run_cl("redis-cluster-6pod-3m3r-aof"):
                cl["redis-cluster-6pod-3m3r-aof"] = measure_redis_or_valkey_cluster_6pod(
                    cli_name, "redis", args.redis_image, "redis-server", "redis-cli", True, args.cluster_repeats, args.data_root, args.allow_tmpfs,
                )
            if run_cl("valkey-cluster-6pod-3m3r-noaof"):
                cl["valkey-cluster-6pod-3m3r-noaof"] = measure_redis_or_valkey_cluster_6pod(
                    cli_name, "valkey", args.valkey_image, "valkey-server", "valkey-cli", False, args.cluster_repeats, args.data_root, args.allow_tmpfs,
                )
            if run_cl("valkey-cluster-6pod-3m3r-aof"):
                cl["valkey-cluster-6pod-3m3r-aof"] = measure_redis_or_valkey_cluster_6pod(
                    cli_name, "valkey", args.valkey_image, "valkey-server", "valkey-cli", True, args.cluster_repeats, args.data_root, args.allow_tmpfs,
                )
            if run_cl("dragonfly"):
                cl.update(measure_dragonfly_cluster_and_ha(cli_name, args.dragonfly_image, args.server_cpus_4c, args.cluster_repeats))
            doc["cluster_ha"] = cl
    finally:
        stop_containers([cli_name])

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(doc, indent=2) + "\n")
    print_markdown_report(doc)
    print(f"\n==> Wrote {out_path}", flush=True)


if __name__ == "__main__":
    main()
