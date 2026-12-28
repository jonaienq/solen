#!/usr/bin/env python3
"""Multi-topology Redis/Valkey compatibility test suite for solen.

Supports:
  - `--mode stdlib`   : Pure Python 3 stdlib RESP2/RESP3 client with cluster MOVED/ASK routing.
  - `--mode redis-py` : Official `redis-py` (`redis.Redis` & `redis.RedisCluster`).
  - `--mode auto`     : Uses `redis-py` if installed, otherwise falls back cleanly to `stdlib`.

Supports targeting either:
  - A compiled `solen` binary (`--bin target/solen`), automatically exercising:
      1. standalone-1c  (Standalone 1-core)
      2. standalone-4c  (Standalone 4-core, including cross-core MSET/MGET/RENAME/SCAN/MULTI)
      3. cluster-moved  (3-Pod RF=3 Cluster, client-side MOVED / RedisCluster)
      4. cluster-proxy  (3-Pod RF=3 Cluster with --proxy-redirects transparent proxying)
  - An already-running server (`--host 127.0.0.1 --port 6379 --target-mode standalone|cluster|proxy`).

Suite filtering:
  - `--suite core`     : Core KV, Hashes (+HEXPIRE/HPTTL), Lists, Sets, ZSets, MULTI/EXEC, SCAN, RENAME, FLUSHALL.
  - `--suite extended` : Extended commands (Streams, Bitmaps, HLL, Pub/Sub, Lua, WATCH, AUTH, SLOWLOG, /metrics, etc.).
  - `--suite all`      : Both core and extended suites (default).
"""

from __future__ import annotations

import argparse
import hashlib
import math
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

try:
    import redis as redis_py  # type: ignore
    from redis.cluster import RedisCluster as RedisPyCluster  # type: ignore
    from redis.exceptions import ResponseError as RedisPyResponseError  # type: ignore
    from redis.exceptions import WatchError as RedisPyWatchError  # type: ignore

    HAS_REDIS_PY = True
except ImportError:
    redis_py = None  # type: ignore
    RedisPyCluster = None  # type: ignore
    RedisPyResponseError = Exception  # type: ignore
    RedisPyWatchError = Exception  # type: ignore
    HAS_REDIS_PY = False


# ---------------------------------------------------------------------------
# CRC16 / Redis Cluster Hash-Slot (XMODEM, poly 0x1021)
# ---------------------------------------------------------------------------

def _build_crc16_table() -> Tuple[int, ...]:
    table: List[int] = []
    for i in range(256):
        crc = i << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
        table.append(crc)
    return tuple(table)


_CRC16_LUT = _build_crc16_table()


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


def _b(v: Any) -> bytes:
    if isinstance(v, bytes):
        return v
    if isinstance(v, bytearray):
        return bytes(v)
    if isinstance(v, str):
        return v.encode("utf-8")
    return str(v).encode("utf-8")


def _s(v: Any) -> str:
    if isinstance(v, (bytes, bytearray)):
        return v.decode("utf-8", errors="replace")
    return str(v)


def _as_float(v: Any) -> float:
    if isinstance(v, (int, float)):
        return float(v)
    return float(_s(v))


def _as_int(v: Any) -> int:
    if isinstance(v, int):
        return v
    return int(_s(v))


def _as_set_bytes(v: Any) -> set[bytes]:
    if isinstance(v, (set, frozenset, list, tuple)):
        return {_b(x) for x in v}
    raise AssertionError(f"expected set/list, got {type(v).__name__}: {v!r}")


def _as_dict_bytes(v: Any) -> Dict[bytes, bytes]:
    if isinstance(v, dict):
        return {_b(k): _b(val) for k, val in v.items()}
    if isinstance(v, (list, tuple)):
        assert len(v) % 2 == 0, f"expected even list for map, got {v!r}"
        return {_b(v[i]): _b(v[i + 1]) for i in range(0, len(v), 2)}
    raise AssertionError(f"expected dict/flat-list, got {type(v).__name__}: {v!r}")


def _ok_reply(v: Any) -> bool:
    if v is True:
        return True
    if isinstance(v, (bytes, bytearray)):
        return v.upper() == b"OK"
    if isinstance(v, str):
        return v.upper() == "OK"
    return False


# ---------------------------------------------------------------------------
# Pure-stdlib RESP2 / RESP3 Codec & Client
# ---------------------------------------------------------------------------

class RespError(Exception):
    """Server-returned RESP error frame (`-ERR ...`, `-MOVED ...`, etc.)."""


def encode_resp_command(*args: Any) -> bytes:
    parts = [f"*{len(args)}\r\n".encode("ascii")]
    for arg in args:
        raw = _b(arg)
        parts.append(f"${len(raw)}\r\n".encode("ascii"))
        parts.append(raw)
        parts.append(b"\r\n")
    return b"".join(parts)


class RespReader:
    """Buffered streaming RESP2/RESP3 reader over a TCP socket."""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buf = bytearray()
        self._pos = 0

    def _fill(self, min_bytes: int = 1) -> None:
        while len(self._buf) - self._pos < min_bytes:
            if self._pos > 65536:
                del self._buf[: self._pos]
                self._pos = 0
            chunk = self._sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF from server while reading RESP reply")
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

    def read_value(self) -> Any:
        line = self._read_line()
        if not line:
            raise RespError("empty RESP frame")
        prefix = line[:1]
        payload = line[1:]

        if prefix == b"+":
            return payload
        if prefix == b"-":
            raise RespError(payload.decode("utf-8", errors="replace"))
        if prefix == b":":
            return int(payload)
        if prefix == b"$":
            n = int(payload)
            if n < 0:
                return None
            data = self._read_exact(n)
            crlf = self._read_exact(2)
            if crlf != b"\r\n":
                raise RespError("malformed bulk string terminator")
            return data
        if prefix in (b"*", b"~", b">"):
            n = int(payload)
            if n < 0:
                return None
            return [self.read_value() for _ in range(n)]
        if prefix == b"%":
            n = int(payload)
            if n < 0:
                return None
            out: Dict[Any, Any] = {}
            for _ in range(n):
                k = self.read_value()
                v = self.read_value()
                out[k] = v
            return out
        if prefix == b"_":
            return None
        if prefix == b"#":
            return payload == b"t"
        if prefix == b",":
            if payload == b"inf":
                return float("inf")
            if payload == b"-inf":
                return float("-inf")
            if payload == b"nan":
                return float("nan")
            return float(payload)
        if prefix == b"(":
            return int(payload)
        if prefix == b"=":
            n = int(payload)
            data = self._read_exact(n)
            self._read_exact(2)
            return data[4:] if len(data) >= 4 and data[3:4] == b":" else data
        if prefix == b"!":
            n = int(payload)
            data = self._read_exact(n)
            self._read_exact(2)
            raise RespError(data.decode("utf-8", errors="replace"))
        raise RespError(f"unsupported RESP prefix: {prefix!r}")


class RespConn:
    """Single TCP connection with RESP2/RESP3 request-response & pipelining."""

    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self._sock: Optional[socket.socket] = None
        self._reader: Optional[RespReader] = None

    def connect(self) -> None:
        self.close()
        sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.settimeout(self.timeout)
        self._sock = sock
        self._reader = RespReader(sock)

    def ensure_connected(self) -> None:
        if self._sock is None or self._reader is None:
            self.connect()

    def set_timeout(self, timeout: float) -> None:
        self.timeout = timeout
        if self._sock is not None:
            self._sock.settimeout(timeout)

    def send_raw(self, data: bytes) -> None:
        self.ensure_connected()
        assert self._sock is not None
        self._sock.sendall(data)

    def read_reply(self) -> Any:
        self.ensure_connected()
        assert self._reader is not None
        return self._reader.read_value()

    def execute(self, *args: Any) -> Any:
        self.ensure_connected()
        assert self._sock is not None and self._reader is not None
        self._sock.sendall(encode_resp_command(*args))
        return self._reader.read_value()

    def pipeline(self, commands: Sequence[Sequence[Any]]) -> List[Any]:
        self.ensure_connected()
        assert self._sock is not None and self._reader is not None
        wire = b"".join(encode_resp_command(*c) for c in commands)
        self._sock.sendall(wire)
        out: List[Any] = []
        for _ in commands:
            out.append(self._reader.read_value())
        return out

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        self._sock = None
        self._reader = None


# Commands whose routing key is NOT arg[1] (or that carry no key)
_KEYLESS_CMDS = {
    "PING", "ECHO", "HELLO", "INFO", "CLIENT", "CONFIG", "DBSIZE", "FLUSHALL",
    "FLUSHDB", "CLUSTER", "SCAN", "AUTH", "SLOWLOG", "MULTI", "EXEC", "DISCARD",
    "UNWATCH", "SCRIPT", "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE",
    "COMMAND", "QUIT", "SELECT", "TIME", "READONLY", "READWRITE", "RESET",
}


def _extract_routing_key(args: Sequence[Any]) -> Optional[bytes]:
    if not args:
        return None
    op = _s(args[0]).upper()
    if op in _KEYLESS_CMDS:
        return None
    if op in ("EVAL", "EVALSHA"):
        # EVAL script numkeys [key ...]
        if len(args) >= 4 and int(_s(args[2])) >= 1:
            return _b(args[3])
        return None
    if op == "BITOP":
        # BITOP op destkey key [key ...]
        return _b(args[2]) if len(args) >= 3 else None
    if op == "XREAD":
        # XREAD [COUNT n] [BLOCK ms] STREAMS key ...
        for i in range(1, len(args) - 1):
            if _s(args[i]).upper() == "STREAMS":
                return _b(args[i + 1])
        return None
    if op == "XREADGROUP":
        for i in range(1, len(args) - 1):
            if _s(args[i]).upper() == "STREAMS":
                return _b(args[i + 1])
        return None
    if op == "XGROUP":
        # XGROUP CREATE key group ...
        return _b(args[2]) if len(args) >= 3 else None
    if op in ("SSUBSCRIBE", "SPUBLISH", "SUNSUBSCRIBE"):
        return _b(args[1]) if len(args) >= 2 else None
    if len(args) >= 2:
        return _b(args[1])
    return None


class CompatClient:
    """Unified client facade supporting both `stdlib` and `redis-py` in standalone & cluster modes."""

    def __init__(
        self,
        host: str,
        port: int,
        mode: str,
        cluster_aware: bool,
        all_nodes: Optional[List[Tuple[str, int]]] = None,
        password: Optional[str] = None,
    ) -> None:
        self.host = host
        self.port = port
        self.mode = mode  # "stdlib" or "redis-py"
        self.cluster_aware = cluster_aware
        self.password = password
        self.all_nodes: List[Tuple[str, int]] = list(all_nodes) if all_nodes else [(host, port)]

        self._std_conn: Optional[RespConn] = None
        self._std_pool: Dict[Tuple[str, int], RespConn] = {}
        self._slot_map: Dict[int, Tuple[str, int]] = {}
        self._r: Any = None

        if self.mode == "redis-py":
            if not HAS_REDIS_PY:
                raise RuntimeError("redis-py requested (--mode redis-py) but `import redis` failed")
            if self.cluster_aware:
                self._r = RedisPyCluster(
                    host=host,
                    port=port,
                    password=password,
                    decode_responses=False,
                    socket_timeout=5.0,
                    socket_connect_timeout=5.0,
                )
            else:
                self._r = redis_py.Redis(
                    host=host,
                    port=port,
                    password=password,
                    decode_responses=False,
                    socket_timeout=5.0,
                    socket_connect_timeout=5.0,
                )
        else:
            if self.cluster_aware:
                self._refresh_slots()
            else:
                self._std_conn = RespConn(host, port)
                self._std_conn.connect()
                if password:
                    self._std_conn.execute("AUTH", password)

    def _get_std_node_conn(self, addr: Tuple[str, int]) -> RespConn:
        conn = self._std_pool.get(addr)
        if conn is None:
            conn = RespConn(addr[0], addr[1])
            conn.connect()
            if self.password:
                conn.execute("AUTH", self.password)
            self._std_pool[addr] = conn
        return conn

    def _refresh_slots(self) -> None:
        last_err: Optional[Exception] = None
        for addr in self.all_nodes:
            try:
                conn = self._get_std_node_conn(addr)
                slots = conn.execute("CLUSTER", "SLOTS")
                new_map: Dict[int, Tuple[str, int]] = {}
                discovered: List[Tuple[str, int]] = []
                for entry in slots:
                    start, end = int(entry[0]), int(entry[1])
                    prim = entry[2]
                    paddr = (_s(prim[0]), int(prim[1]))
                    if paddr not in discovered:
                        discovered.append(paddr)
                    for s in range(start, end + 1):
                        new_map[s] = paddr
                if new_map:
                    self._slot_map = new_map
                for d in discovered:
                    if d not in self.all_nodes:
                        self.all_nodes.append(d)
                return
            except Exception as exc:
                last_err = exc
        if last_err is not None:
            raise last_err

    def route_addr_for_key(self, key: bytes | str) -> Tuple[str, int]:
        if not self.cluster_aware:
            return (self.host, self.port)
        slot = redis_hash_slot(key)
        if self.mode == "stdlib":
            if slot not in self._slot_map:
                self._refresh_slots()
            return self._slot_map.get(slot, (self.host, self.port))
        # redis-py cluster: resolve node from slots cache
        node = self._r.nodes_manager.get_node_from_slot(slot)
        return (node.host, int(node.port))

    def cmd(self, *args: Any, routing_key: Optional[bytes | str] = None) -> Any:
        if self.mode == "redis-py":
            try:
                op = _s(args[0]).upper() if args else ""
                extra_kw: Dict[str, Any] = {}
                if op == "SET" and any(_s(a).upper() == "GET" for a in args[3:]):
                    extra_kw["get"] = True
                if self.cluster_aware:
                    if routing_key is not None:
                        addr = self.route_addr_for_key(routing_key)
                        node = self._r.get_node(addr[0], addr[1])
                        return self._r.execute_command(*args, target_nodes=node, **extra_kw)
                    if op in _KEYLESS_CMDS or (op in ("EVAL", "EVALSHA") and len(args) >= 3 and int(_s(args[2])) == 0):
                        return self._r.execute_command(*args, target_nodes=self._r.get_default_node(), **extra_kw)
                return self._r.execute_command(*args, **extra_kw)
            except RedisPyResponseError as exc:
                raise RespError(str(exc)) from exc

        # stdlib mode
        if not self.cluster_aware:
            assert self._std_conn is not None
            return self._std_conn.execute(*args)

        rkey = _b(routing_key) if routing_key is not None else _extract_routing_key(args)
        addr = self.route_addr_for_key(rkey) if rkey is not None else (self.host, self.port)

        for attempt in range(8):
            conn = self._get_std_node_conn(addr)
            try:
                return conn.execute(*args)
            except RespError as exc:
                msg = str(exc)
                if msg.startswith("MOVED "):
                    parts = msg.split()
                    slot = int(parts[1])
                    hp = parts[2].rsplit(":", 1)
                    addr = (hp[0], int(hp[1]))
                    self._slot_map[slot] = addr
                    continue
                if msg.startswith("ASK "):
                    parts = msg.split()
                    hp = parts[2].rsplit(":", 1)
                    ask_addr = (hp[0], int(hp[1]))
                    ask_conn = self._get_std_node_conn(ask_addr)
                    ask_conn.execute("ASKING")
                    return ask_conn.execute(*args)
                if msg.startswith("TRYAGAIN") and attempt < 7:
                    time.sleep(0.05)
                    continue
                raise
            except (ConnectionError, OSError):
                conn.close()
                self._std_pool.pop(addr, None)
                if attempt < 7:
                    time.sleep(0.05)
                    self._refresh_slots()
                    addr = self.route_addr_for_key(rkey) if rkey is not None else (self.host, self.port)
                    continue
                raise
        raise RespError(f"exhausted retries for command {args[0]!r}")

    def open_dedicated_conn(self, routing_key: Optional[bytes | str] = None) -> RespConn:
        addr = self.route_addr_for_key(routing_key) if (self.cluster_aware and routing_key is not None) else (self.host, self.port)
        conn = RespConn(addr[0], addr[1])
        conn.connect()
        if self.password:
            conn.execute("AUTH", self.password)
        return conn

    def pipeline(self, commands: Sequence[Sequence[Any]], routing_key: Optional[bytes | str] = None) -> List[Any]:
        if self.mode == "redis-py":
            pipe = self._r.pipeline(transaction=False)
            for c in commands:
                pipe.execute_command(*c)
            return list(pipe.execute())
        if not self.cluster_aware:
            assert self._std_conn is not None
            return self._std_conn.pipeline(commands)
        # In cluster mode, pipeline same-slot commands directly to primary or route sequentially
        if routing_key is not None:
            addr = self.route_addr_for_key(routing_key)
            conn = self._get_std_node_conn(addr)
            return conn.pipeline(commands)
        return [self.cmd(*c) for c in commands]

    def multi_exec(
        self,
        commands: Sequence[Sequence[Any]],
        routing_key: Optional[bytes | str] = None,
        discard: bool = False,
    ) -> Any:
        if self.mode == "redis-py" and not self.cluster_aware and not discard:
            pipe = self._r.pipeline(transaction=True)
            for c in commands:
                pipe.execute_command(*c)
            return pipe.execute()

        # Dedicated connection ensures MULTI/QUEUED/EXEC or DISCARD stay on one socket & target primary
        conn = self.open_dedicated_conn(routing_key)
        try:
            assert _ok_reply(conn.execute("MULTI"))
            for c in commands:
                q = conn.execute(*c)
                assert _b(q).upper() == b"QUEUED", f"expected QUEUED, got {q!r}"
            if discard:
                res = conn.execute("DISCARD")
                assert _ok_reply(res), f"expected OK on DISCARD, got {res!r}"
                return res
            return conn.execute("EXEC")
        finally:
            conn.close()

    def scan_all(
        self,
        match: Optional[str] = None,
        count: int = 100,
        key_type: Optional[str] = None,
    ) -> set[bytes]:
        found: set[bytes] = set()
        if self.mode == "redis-py":
            if self.cluster_aware:
                for node in self._r.get_nodes():
                    cursor: Any = "0"
                    while True:
                        sargs: List[Any] = ["SCAN", cursor]
                        if match is not None:
                            sargs.extend(["MATCH", match])
                        if count is not None:
                            sargs.extend(["COUNT", str(count)])
                        if key_type is not None:
                            sargs.extend(["TYPE", key_type])
                        res = self._r.execute_command(*sargs, target_nodes=node)
                        if isinstance(res, dict):
                            res = next(iter(res.values()))
                        cursor, batch = res[0], res[1]
                        if isinstance(cursor, dict):
                            cursor = next(iter(cursor.values()))
                        for k in batch:
                            found.add(_b(k))
                        if int(cursor) == 0:
                            break
                return found
            cursor = 0
            while True:
                kwargs: Dict[str, Any] = {"cursor": cursor, "count": count}
                if match is not None:
                    kwargs["match"] = match
                if key_type is not None:
                    kwargs["_type"] = key_type
                cursor, batch = self._r.scan(**kwargs)
                for k in batch:
                    found.add(_b(k))
                if int(cursor) == 0:
                    break
            return found

        targets = list(self.all_nodes) if self.cluster_aware else [(self.host, self.port)]
        for addr in targets:
            conn = self._get_std_node_conn(addr) if self.cluster_aware else self._std_conn
            assert conn is not None
            cursor = b"0"
            for _ in range(10000):
                args: List[Any] = ["SCAN", cursor]
                if match is not None:
                    args.extend(["MATCH", match])
                if count is not None:
                    args.extend(["COUNT", str(count)])
                if key_type is not None:
                    args.extend(["TYPE", key_type])
                res = conn.execute(*args)
                cursor = _b(res[0])
                for k in res[1]:
                    found.add(_b(k))
                if cursor == b"0":
                    break
        return found

    def flushall(self) -> None:
        if self.mode == "redis-py":
            if self.cluster_aware:
                self._r.flushall()
            else:
                self._r.flushall()
            return
        self.cmd("FLUSHALL")

    def script_flush_all_nodes(self) -> None:
        if self.mode == "redis-py":
            if self.cluster_aware:
                self._r.execute_command("SCRIPT", "FLUSH", target_nodes=RedisPyCluster.ALL_NODES)
            else:
                self._r.script_flush()
            return
        if self.cluster_aware:
            for addr in self.all_nodes:
                self._get_std_node_conn(addr).execute("SCRIPT", "FLUSH")
        else:
            self.cmd("SCRIPT", "FLUSH")

    def close(self) -> None:
        if self._std_conn is not None:
            self._std_conn.close()
            self._std_conn = None
        for c in self._std_pool.values():
            c.close()
        self._std_pool.clear()
        if self._r is not None:
            try:
                self._r.close()
            except Exception:
                pass
            self._r = None


# ---------------------------------------------------------------------------
# Port Allocation & solen Process Lifecycle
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


def allocate_port_block(count: int, start_hint: int = 23000) -> int:
    """Find a contiguous block of `count` free TCP ports on 127.0.0.1."""
    pid_jitter = (os.getpid() % 100) * 100
    base = start_hint + pid_jitter
    for candidate in range(base, 58000, max(count, 20)):
        if all(_port_is_free(candidate + i) for i in range(count)):
            return candidate
    raise RuntimeError(f"could not allocate {count} contiguous free ports")


@dataclass
class ManagedProc:
    label: str
    proc: subprocess.Popen[bytes]
    host: str
    client_port: int
    log_path: str


class ServerClusterManager:
    """Manages ephemeral standalone or 3-pod RF=3 solen processes for tests."""

    def __init__(self, bin_path: str) -> None:
        self.bin_path = os.path.abspath(bin_path)
        self._tmpdir = tempfile.mkdtemp(prefix="solen-compat-")
        self._procs: List[ManagedProc] = []
        self._next_port_hint = 24000

    def _spawn(self, label: str, args: List[str], host: str, client_port: int) -> ManagedProc:
        log_path = os.path.join(self._tmpdir, f"{label}.log")
        log_f = open(log_path, "wb")
        proc = subprocess.Popen(
            [self.bin_path] + args,
            stdout=log_f,
            stderr=subprocess.STDOUT,
        )
        log_f.close()
        mp = ManagedProc(label=label, proc=proc, host=host, client_port=client_port, log_path=log_path)
        self._procs.append(mp)
        return mp

    def _tail_logs(self) -> str:
        chunks: List[str] = []
        for mp in self._procs:
            try:
                with open(mp.log_path, "rb") as f:
                    data = f.read().decode("utf-8", errors="replace")
                tail = "\n".join(data.splitlines()[-25:])
                chunks.append(f"--- {mp.label} (rc={mp.proc.poll()}) ---\n{tail}")
            except OSError:
                pass
        return "\n".join(chunks)

    def wait_ping(self, mp: ManagedProc, timeout_s: float = 15.0, password: Optional[str] = None) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if mp.proc.poll() is not None:
                raise RuntimeError(f"{mp.label} exited prematurely (rc={mp.proc.returncode}):\n{self._tail_logs()}")
            conn = RespConn(mp.host, mp.client_port, timeout=1.0)
            try:
                conn.connect()
                if password is not None:
                    conn.execute("AUTH", password)
                res = conn.execute("PING")
                if _b(res).upper() == b"PONG":
                    return
            except Exception:
                pass
            finally:
                conn.close()
            time.sleep(0.05)
        raise TimeoutError(f"timed out waiting for PING on {mp.label}:\n{self._tail_logs()}")

    def wait_cluster_ready(self, procs: Sequence[ManagedProc], timeout_s: float = 25.0) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            all_ok = True
            for mp in procs:
                if mp.proc.poll() is not None:
                    raise RuntimeError(f"{mp.label} exited prematurely (rc={mp.proc.returncode}):\n{self._tail_logs()}")
                conn = RespConn(mp.host, mp.client_port, timeout=1.0)
                try:
                    conn.connect()
                    rep = conn.execute("CLUSTER", "READY")
                    if not _ok_reply(rep):
                        all_ok = False
                except Exception:
                    all_ok = False
                finally:
                    conn.close()
                if not all_ok:
                    break
            if all_ok:
                return
            time.sleep(0.1)
        raise TimeoutError(f"timed out waiting for CLUSTER READY on all pods:\n{self._tail_logs()}")

    def start_standalone(
        self,
        cores: int = 1,
        extra_args: Optional[List[str]] = None,
        password: Optional[str] = None,
    ) -> Tuple[str, int, ManagedProc]:
        base = allocate_port_block(4, start_hint=self._next_port_hint)
        self._next_port_hint = base + 10
        port = base
        args = ["--host", "127.0.0.1", "--port", str(port), "--cores", str(cores)]
        if extra_args:
            args.extend(extra_args)
        mp = self._spawn(f"standalone-{cores}c-{port}", args, "127.0.0.1", port)
        self.wait_ping(mp, password=password)
        return ("127.0.0.1", port, mp)

    def start_cluster_rf3(
        self,
        cores: int = 1,
        proxy_redirects: bool = False,
    ) -> List[Tuple[str, int]]:
        # Space cluster ports by 10 so multi-core cluster ports (cluster_port + c) never collide.
        base = allocate_port_block(50, start_hint=self._next_port_hint)
        self._next_port_hint = base + 60
        client_ports = [base + i for i in range(3)]
        cluster_ports = [base + 10 + i * 10 for i in range(3)]
        peers = ",".join(f"{i}=127.0.0.1:{client_ports[i]}:{cluster_ports[i]}" for i in range(3))

        procs: List[ManagedProc] = []
        for nid in range(3):
            args = [
                "--cluster-mode", "cluster",
                "--node-id", str(nid),
                "--cores", str(cores),
                "--rf", "3",
                "--peers", peers,
            ]
            if proxy_redirects:
                args.append("--proxy-redirects")
            tag = "proxy" if proxy_redirects else "moved"
            mp = self._spawn(f"cluster-{tag}-pod{nid}", args, "127.0.0.1", client_ports[nid])
            procs.append(mp)

        self.wait_cluster_ready(procs)
        return [("127.0.0.1", p) for p in client_ports]

    def stop_all(self) -> None:
        for mp in self._procs:
            if mp.proc.poll() is None:
                try:
                    mp.proc.terminate()
                except OSError:
                    pass
        deadline = time.monotonic() + 3.0
        for mp in self._procs:
            rem = max(0.05, deadline - time.monotonic())
            if mp.proc.poll() is None:
                try:
                    mp.proc.wait(timeout=rem)
                except subprocess.TimeoutExpired:
                    try:
                        mp.proc.kill()
                        mp.proc.wait(timeout=1.0)
                    except OSError:
                        pass
        self._procs.clear()

    def cleanup(self) -> None:
        self.stop_all()
        shutil.rmtree(self._tmpdir, ignore_errors=True)


# ---------------------------------------------------------------------------
# Test Context & Helper Key Namespacing
# ---------------------------------------------------------------------------

@dataclass
class TestCtx:
    client: CompatClient
    topology: str  # standalone-1c | standalone-4c | cluster-moved | cluster-proxy | external-*
    is_cluster: bool
    is_multi_core: bool
    allow_flushall: bool
    bin_path: Optional[str]
    prefix: str

    def k(self, name: str, tag: Optional[str] = None) -> str:
        if tag is not None:
            return f"{{{self.prefix}:{tag}}}:{name}"
        return f"{self.prefix}:{name}"


# ---------------------------------------------------------------------------
# CORE SUITE TESTS
# ---------------------------------------------------------------------------

def test_connection_and_protocol(ctx: TestCtx) -> None:
    c = ctx.client
    pong = c.cmd("PING")
    assert pong is True or _b(pong).upper() == b"PONG"
    assert _b(c.cmd("ECHO", "echo-payload")) == b"echo-payload"

    # INFO & CLIENT ID
    info_raw = c.cmd("INFO")
    assert info_raw is not None and (
        (isinstance(info_raw, dict) and len(info_raw) > 0) or len(_s(info_raw)) > 0
    )
    cid = _as_int(c.cmd("CLIENT", "ID"))
    assert cid >= 0

    # HELLO 2 and HELLO 3 negotiation + PING <msg> on dedicated raw connection
    conn = c.open_dedicated_conn()
    try:
        assert _b(conn.execute("PING", "hello-solen")) == b"hello-solen"
        h2 = conn.execute("HELLO", "2")
        assert h2 is not None
        h3 = conn.execute("HELLO", "3")
        assert isinstance(h3, (dict, list))
        assert _b(conn.execute("PING")).upper() == b"PONG"
    finally:
        conn.close()

    # Cluster metadata commands in cluster topologies
    if ctx.is_cluster:
        cinfo = c.cmd("CLUSTER", "INFO")
        if isinstance(cinfo, dict):
            assert str(cinfo.get("cluster_state", cinfo.get(b"cluster_state", ""))).lower() in ("ok", "b'ok'"), (
                f"unexpected CLUSTER INFO: {cinfo!r}"
            )
        else:
            assert "cluster_state:ok" in _s(cinfo), f"unexpected CLUSTER INFO: {cinfo!r}"
        cnodes = c.cmd("CLUSTER", "NODES")
        if isinstance(cnodes, dict):
            assert len(cnodes) >= 3, f"unexpected CLUSTER NODES: {cnodes!r}"
        else:
            assert "connected" in _s(cnodes), f"unexpected CLUSTER NODES: {cnodes!r}"
        cslots = c.cmd("CLUSTER", "SLOTS")
        assert isinstance(cslots, (list, dict)) and len(cslots) > 0
        cshards = c.cmd("CLUSTER", "SHARDS")
        assert isinstance(cshards, (list, dict)) and len(cshards) > 0
        myid = _s(c.cmd("CLUSTER", "MYID"))
        assert len(myid) > 0
        assert _as_int(c.cmd("CLUSTER", "KEYSLOT", "{tag}:abc")) == redis_hash_slot("{tag}:abc")
        assert _ok_reply(c.cmd("CLUSTER", "READY"))


def test_strings_core(ctx: TestCtx) -> None:
    c = ctx.client
    k1 = ctx.k("str1", tag="str")
    k2 = ctx.k("str2", tag="str")
    k3 = ctx.k("str3", tag="str")
    knum = ctx.k("num", tag="str")

    # SET basic + NX / XX / GET
    assert _ok_reply(c.cmd("SET", k1, "hello"))
    assert _b(c.cmd("GET", k1)) == b"hello"
    assert c.cmd("SET", k1, "nope", "NX") is None
    assert _b(c.cmd("GET", k1)) == b"hello"
    assert _ok_reply(c.cmd("SET", k1, "world", "XX"))
    assert _b(c.cmd("GET", k1)) == b"world"
    assert c.cmd("SET", k2, "only-if-exists", "XX") is None
    assert _ok_reply(c.cmd("SET", k2, "created-nx", "NX"))
    assert _b(c.cmd("SET", k2, "replaced", "GET")) == b"created-nx"
    assert _b(c.cmd("GET", k2)) == b"replaced"

    # SET EX / PX / KEEPTTL
    assert _ok_reply(c.cmd("SET", k3, "ttlval", "EX", "60"))
    ttl = _as_int(c.cmd("TTL", k3))
    assert 1 <= ttl <= 60, f"unexpected TTL={ttl}"
    assert _ok_reply(c.cmd("SET", k3, "ttlval2", "KEEPTTL"))
    assert _b(c.cmd("GET", k3)) == b"ttlval2"
    ttl2 = _as_int(c.cmd("TTL", k3))
    assert 1 <= ttl2 <= 60, f"KEEPTTL lost TTL: {ttl2}"

    kpx = ctx.k("strpx", tag="str")
    assert _ok_reply(c.cmd("SET", kpx, "pxv", "PX", "20000"))
    pttl = _as_int(c.cmd("PTTL", kpx))
    assert 1 <= pttl <= 20000, f"unexpected PTTL={pttl}"

    # GETEX (EX, PX, PERSIST) & GETDEL
    assert _b(c.cmd("GETEX", k3, "EX", "120")) == b"ttlval2"
    assert 60 < _as_int(c.cmd("TTL", k3)) <= 120
    assert _b(c.cmd("GETEX", k3, "PX", "50000")) == b"ttlval2"
    assert 1 <= _as_int(c.cmd("PTTL", k3)) <= 50000
    assert _b(c.cmd("GETEX", k3, "PERSIST")) == b"ttlval2"
    assert _as_int(c.cmd("TTL", k3)) == -1
    assert _b(c.cmd("GETDEL", k3)) == b"ttlval2"
    assert c.cmd("GET", k3) is None

    # APPEND, STRLEN, GETRANGE, SETRANGE
    kapp = ctx.k("app", tag="str")
    assert _as_int(c.cmd("APPEND", kapp, "foo")) == 3
    assert _as_int(c.cmd("APPEND", kapp, "bar!")) == 7
    assert _as_int(c.cmd("STRLEN", kapp)) == 7
    assert _b(c.cmd("GET", kapp)) == b"foobar!"
    assert _b(c.cmd("GETRANGE", kapp, "0", "2")) == b"foo"
    assert _b(c.cmd("GETRANGE", kapp, "-4", "-1")) == b"bar!"
    assert _b(c.cmd("GETRANGE", kapp, "10", "2")) == b""
    assert _as_int(c.cmd("SETRANGE", kapp, "3", "BAZ")) == 7
    assert _b(c.cmd("GET", kapp)) == b"fooBAZ!"
    kpad = ctx.k("pad", tag="str")
    assert _as_int(c.cmd("SETRANGE", kpad, "4", "")) == 0
    assert _as_int(c.cmd("EXISTS", kpad)) == 0
    assert _as_int(c.cmd("SETRANGE", kpad, "3", "xy")) == 5
    assert _b(c.cmd("GETRANGE", kpad, "3", "4")) == b"xy"

    # INCR / DECR / INCRBY / DECRBY
    assert _as_int(c.cmd("INCR", knum)) == 1
    assert _as_int(c.cmd("INCR", knum)) == 2
    assert _as_int(c.cmd("INCRBY", knum, "10")) == 12
    assert _as_int(c.cmd("DECR", knum)) == 11
    assert _as_int(c.cmd("DECRBY", knum, "15")) == -4
    assert _b(c.cmd("GET", knum)) == b"-4"

    # MSET / MGET (hash-tagged so valid in cluster mode too)
    mk1 = ctx.k("m1", tag="mset")
    mk2 = ctx.k("m2", tag="mset")
    mk3 = ctx.k("m3", tag="mset")
    assert _ok_reply(c.cmd("MSET", mk1, "v1", mk2, "v2"))
    mres = c.cmd("MGET", mk1, mk2, mk3)
    assert [_b(x) if x is not None else None for x in mres] == [b"v1", b"v2", None]

    # Standalone multi-core cross-core MSET / MGET without hash-tags
    if not ctx.is_cluster and ctx.is_multi_core:
        ck = [ctx.k(f"crosscore-{i}") for i in range(16)]
        pairs: List[str] = []
        for i, key in enumerate(ck):
            pairs.extend([key, f"val-{i}"])
        assert _ok_reply(c.cmd("MSET", *pairs))
        got = c.cmd("MGET", *ck)
        assert [_b(x) for x in got] == [f"val-{i}".encode() for i in range(16)]
        assert _as_int(c.cmd("DEL", *ck)) == 16

    # Cleanup
    assert _as_int(c.cmd("DEL", k1, k2, kpx, kapp, knum)) == 5
    assert _as_int(c.cmd("DEL", mk1, mk2)) == 2


def test_hashes_core(ctx: TestCtx) -> None:
    c = ctx.client
    kh = ctx.k("hash1", tag="hash")

    assert _as_int(c.cmd("HSET", kh, "f1", "v1", "f2", "v2", "f3", "v3")) == 3
    assert _as_int(c.cmd("HSET", kh, "f1", "v1-updated")) == 0
    assert _b(c.cmd("HGET", kh, "f1")) == b"v1-updated"
    assert c.cmd("HGET", kh, "missing") is None

    hm = c.cmd("HMGET", kh, "f1", "missing", "f3")
    assert [_b(x) if x is not None else None for x in hm] == [b"v1-updated", None, b"v3"]

    assert _as_int(c.cmd("HEXISTS", kh, "f2")) == 1
    assert _as_int(c.cmd("HEXISTS", kh, "nope")) == 0
    assert _as_int(c.cmd("HLEN", kh)) == 3
    assert _as_set_bytes(c.cmd("HKEYS", kh)) == {b"f1", b"f2", b"f3"}
    assert _as_set_bytes(c.cmd("HVALS", kh)) == {b"v1-updated", b"v2", b"v3"}
    assert _as_dict_bytes(c.cmd("HGETALL", kh)) == {
        b"f1": b"v1-updated",
        b"f2": b"v2",
        b"f3": b"v3",
    }

    assert _as_int(c.cmd("HDEL", kh, "f2", "nope")) == 1
    assert _as_int(c.cmd("HLEN", kh)) == 2

    # HEXPIRE & HPTTL (Redis 7.4+ per-field hash TTL)
    hexp = c.cmd("HEXPIRE", kh, "30", "FIELDS", "2", "f1", "missing")
    assert [_as_int(x) for x in hexp] == [1, -2], f"unexpected HEXPIRE: {hexp!r}"
    # NX on already-expiring f1 returns 0; XX updates to 60 returns 1
    assert [_as_int(x) for x in c.cmd("HEXPIRE", kh, "10", "NX", "FIELDS", "1", "f1")] == [0]
    assert [_as_int(x) for x in c.cmd("HEXPIRE", kh, "60", "XX", "FIELDS", "1", "f1")] == [1]

    hpttl = [_as_int(x) for x in c.cmd("HPTTL", kh, "FIELDS", "3", "f1", "f3", "missing")]
    assert 1 <= hpttl[0] <= 60000, f"unexpected HPTTL for f1: {hpttl}"
    assert hpttl[1] == -1, f"expected -1 for non-expiring f3, got {hpttl}"
    assert hpttl[2] == -2, f"expected -2 for missing field, got {hpttl}"

    # Verify short HEXPIRE actually expires the field
    assert _as_int(c.cmd("HSET", kh, "ephemeral", "soon-gone")) == 1
    assert [_as_int(x) for x in c.cmd("HEXPIRE", kh, "1", "FIELDS", "1", "ephemeral")] == [1]
    time.sleep(1.15)
    assert c.cmd("HGET", kh, "ephemeral") is None

    assert _as_int(c.cmd("DEL", kh)) == 1


def test_lists_core(ctx: TestCtx) -> None:
    c = ctx.client
    kl = ctx.k("list1", tag="list")

    assert _as_int(c.cmd("LPUSH", kl, "b", "a")) == 2  # [a, b]
    assert _as_int(c.cmd("RPUSH", kl, "c", "d")) == 4  # [a, b, c, d]
    assert _as_int(c.cmd("LLEN", kl)) == 4
    assert [_b(x) for x in c.cmd("LRANGE", kl, "0", "-1")] == [b"a", b"b", b"c", b"d"]
    assert _b(c.cmd("LINDEX", kl, "1")) == b"b"
    assert _b(c.cmd("LINDEX", kl, "-1")) == b"d"
    assert c.cmd("LINDEX", kl, "99") is None

    assert _b(c.cmd("LPOP", kl)) == b"a"
    assert _b(c.cmd("RPOP", kl)) == b"d"
    assert [_b(x) for x in c.cmd("LPOP", kl, "2")] == [b"b", b"c"]
    assert _as_int(c.cmd("LLEN", kl)) == 0


def test_sets_core(ctx: TestCtx) -> None:
    c = ctx.client
    ks = ctx.k("set1", tag="set")

    assert _as_int(c.cmd("SADD", ks, "a", "b", "c", "a")) == 3
    assert _as_int(c.cmd("SCARD", ks)) == 3
    assert _as_int(c.cmd("SISMEMBER", ks, "b")) == 1
    assert _as_int(c.cmd("SISMEMBER", ks, "z")) == 0
    assert _as_set_bytes(c.cmd("SMEMBERS", ks)) == {b"a", b"b", b"c"}
    assert _as_int(c.cmd("SREM", ks, "b", "missing")) == 1
    assert _as_set_bytes(c.cmd("SMEMBERS", ks)) == {b"a", b"c"}
    assert _as_int(c.cmd("DEL", ks)) == 1


def test_zsets_core(ctx: TestCtx) -> None:
    c = ctx.client
    kz = ctx.k("zset1", tag="zset")

    assert _as_int(c.cmd("ZADD", kz, "1.0", "alice", "2.0", "bob", "3.0", "carol")) == 3
    # NX ignores existing, adds new
    assert _as_int(c.cmd("ZADD", kz, "NX", "9.0", "alice", "4.0", "dave")) == 1
    assert math.isclose(_as_float(c.cmd("ZSCORE", kz, "alice")), 1.0)
    # XX updates existing, ignores new
    assert _as_int(c.cmd("ZADD", kz, "XX", "CH", "1.5", "alice", "5.0", "eve")) == 1
    assert c.cmd("ZSCORE", kz, "eve") is None
    assert math.isclose(_as_float(c.cmd("ZSCORE", kz, "alice")), 1.5)
    # GT only increases score; LT only decreases score
    assert _as_int(c.cmd("ZADD", kz, "GT", "CH", "1.0", "alice")) == 0
    assert _as_int(c.cmd("ZADD", kz, "GT", "CH", "2.5", "alice")) == 1
    assert math.isclose(_as_float(c.cmd("ZSCORE", kz, "alice")), 2.5)
    assert _as_int(c.cmd("ZADD", kz, "LT", "CH", "3.0", "alice")) == 0
    assert _as_int(c.cmd("ZADD", kz, "LT", "CH", "1.0", "alice")) == 1

    # ZINCRBY / ZRANK / ZCARD
    assert math.isclose(_as_float(c.cmd("ZINCRBY", kz, "0.5", "alice")), 1.5)
    assert _as_int(c.cmd("ZCARD", kz)) == 4
    assert _as_int(c.cmd("ZRANK", kz, "alice")) == 0
    assert _as_int(c.cmd("ZRANK", kz, "bob")) == 1

    # ZRANGE / ZREVRANGE / ZRANGEBYSCORE
    assert [_b(x) for x in c.cmd("ZRANGE", kz, "0", "-1")] == [b"alice", b"bob", b"carol", b"dave"]
    assert [_b(x) for x in c.cmd("ZREVRANGE", kz, "0", "1")] == [b"dave", b"carol"]
    assert [_b(x) for x in c.cmd("ZRANGEBYSCORE", kz, "1.5", "3.0")] == [b"alice", b"bob", b"carol"]

    # ZREM
    assert _as_int(c.cmd("ZREM", kz, "bob", "ghost")) == 1
    assert _as_int(c.cmd("ZCARD", kz)) == 3
    assert _as_int(c.cmd("DEL", kz)) == 1


def test_transactions_and_pipeline_core(ctx: TestCtx) -> None:
    c = ctx.client
    kt1 = ctx.k("tx1", tag="tx")
    kt2 = ctx.k("tx2", tag="tx")

    # MULTI / EXEC
    res = c.multi_exec(
        [
            ("SET", kt1, "10"),
            ("INCRBY", kt1, "5"),
            ("SET", kt2, "committed"),
            ("GET", kt1),
        ],
        routing_key=kt1,
    )
    assert len(res) == 4
    assert _ok_reply(res[0])
    assert _as_int(res[1]) == 15
    assert _ok_reply(res[2])
    assert _b(res[3]) == b"15"

    # MULTI / DISCARD
    c.multi_exec([("SET", kt2, "aborted")], routing_key=kt1, discard=True)
    assert _b(c.cmd("GET", kt2)) == b"committed"

    # Pipeline ordering test (30 mixed commands on same slot)
    pk = ctx.k("pipe", tag="pipe")
    cmds: List[Tuple[Any, ...]] = [("SET", pk, "0")]
    for _ in range(25):
        cmds.append(("INCR", pk))
    cmds.append(("GET", pk))
    p_res = c.pipeline(cmds, routing_key=pk)
    assert _ok_reply(p_res[0])
    for i in range(1, 26):
        assert _as_int(p_res[i]) == i
    assert _b(p_res[26]) == b"25"

    assert _as_int(c.cmd("DEL", kt1, kt2)) == 2
    assert _as_int(c.cmd("DEL", pk)) == 1


def test_scan_rename_flushall_core(ctx: TestCtx) -> None:
    c = ctx.client
    # RENAME (co-located hash-tag for cluster, cross-core without hash-tag for standalone 4c)
    r1 = ctx.k("ren-src", tag="ren")
    r2 = ctx.k("ren-dst", tag="ren")
    assert _ok_reply(c.cmd("SET", r1, "movable", "EX", "60"))
    assert _ok_reply(c.cmd("RENAME", r1, r2))
    assert c.cmd("GET", r1) is None
    assert _b(c.cmd("GET", r2)) == b"movable"
    assert 1 <= _as_int(c.cmd("TTL", r2)) <= 60
    assert _as_int(c.cmd("DEL", r2)) == 1

    if not ctx.is_cluster and ctx.is_multi_core:
        # Cross-core RENAME across arbitrary keys
        s1 = ctx.k("xcore-rename-alpha")
        s2 = ctx.k("xcore-rename-omega")
        assert _ok_reply(c.cmd("SET", s1, "across-cores"))
        assert _ok_reply(c.cmd("RENAME", s1, s2))
        assert c.cmd("GET", s1) is None
        assert _b(c.cmd("GET", s2)) == b"across-cores"
        assert _as_int(c.cmd("DEL", s2)) == 1

    # SCAN with MATCH and TYPE
    scan_prefix = f"{ctx.prefix}:scanitem"
    expected_str = {f"{scan_prefix}:s:{i}".encode() for i in range(20)}
    for k in expected_str:
        assert _ok_reply(c.cmd("SET", k, "v"))
    hkey = f"{scan_prefix}:h:0".encode()
    assert _as_int(c.cmd("HSET", hkey, "a", "1")) == 1

    found_all = c.scan_all(match=f"{scan_prefix}:*", count=10)
    assert expected_str.issubset(found_all), f"SCAN missed keys: {expected_str - found_all}"
    assert hkey in found_all

    found_hashes = c.scan_all(match=f"{scan_prefix}:*", count=10, key_type="hash")
    assert hkey in found_hashes
    assert expected_str.isdisjoint(found_hashes)

    # FLUSHALL + DBSIZE (only on ephemeral test instances owned by this harness)
    if ctx.allow_flushall:
        c.flushall()
        # Allow brief replication convergence in cluster mode
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if _as_int(c.cmd("DBSIZE")) == 0:
                break
            time.sleep(0.05)
        assert _as_int(c.cmd("DBSIZE")) == 0, f"DBSIZE non-zero after FLUSHALL: {c.cmd('DBSIZE')!r}"
    else:
        for k in expected_str:
            c.cmd("DEL", k)
        c.cmd("DEL", hkey)


# ---------------------------------------------------------------------------
# EXTENDED SUITE TESTS (Wave 2 Redis/Valkey Compatibility)
# ---------------------------------------------------------------------------

def test_strings_extended(ctx: TestCtx) -> None:
    c = ctx.client
    kf = ctx.k("flt", tag="extstr")
    assert math.isclose(_as_float(c.cmd("INCRBYFLOAT", kf, "10.5")), 10.5)
    assert math.isclose(_as_float(c.cmd("INCRBYFLOAT", kf, "-2.25")), 8.25)
    assert math.isclose(_as_float(c.cmd("INCRBYFLOAT", kf, "0.75")), 9.0)
    assert _as_int(c.cmd("DEL", kf)) == 1


def test_hashes_extended(ctx: TestCtx) -> None:
    c = ctx.client
    kh = ctx.k("exthash", tag="exth")
    assert _as_int(c.cmd("HINCRBY", kh, "cnt", "5")) == 5
    assert _as_int(c.cmd("HINCRBY", kh, "cnt", "-2")) == 3
    assert math.isclose(_as_float(c.cmd("HINCRBYFLOAT", kh, "flt", "1.25")), 1.25)
    assert math.isclose(_as_float(c.cmd("HINCRBYFLOAT", kh, "flt", "2.5")), 3.75)

    for i in range(15):
        c.cmd("HSET", kh, f"item:{i}", f"val:{i}")

    seen: Dict[bytes, bytes] = {}
    cursor = b"0"
    for _ in range(1000):
        res = c.cmd("HSCAN", kh, cursor, "MATCH", "item:*", "COUNT", "5")
        cursor = _b(res[0])
        seen.update(_as_dict_bytes(res[1]))
        if cursor == b"0":
            break
    assert len(seen) == 15, f"HSCAN returned {len(seen)} items, expected 15"
    assert seen[b"item:0"] == b"val:0"
    assert _as_int(c.cmd("DEL", kh)) == 1


def test_lists_extended(ctx: TestCtx) -> None:
    c = ctx.client
    kl = ctx.k("extlist", tag="extl")
    assert _as_int(c.cmd("RPUSH", kl, "a", "b", "a", "c", "a", "d")) == 6
    assert _ok_reply(c.cmd("LSET", kl, "1", "B"))
    assert _b(c.cmd("LINDEX", kl, "1")) == b"B"
    assert _as_int(c.cmd("LREM", kl, "2", "a")) == 2  # [B, c, a, d]
    assert [_b(x) for x in c.cmd("LRANGE", kl, "0", "-1")] == [b"B", b"c", b"a", b"d"]
    assert _ok_reply(c.cmd("LTRIM", kl, "1", "2"))  # [c, a]
    assert [_b(x) for x in c.cmd("LRANGE", kl, "0", "-1")] == [b"c", b"a"]

    # Immediate BLPOP / BRPOP
    bl = c.cmd("BLPOP", kl, "1")
    assert [_b(x) for x in bl] == [_b(kl), b"c"]
    br = c.cmd("BRPOP", kl, "1")
    assert [_b(x) for x in br] == [_b(kl), b"a"]

    # Concurrent blocking BLPOP woken by pusher thread
    kblk = ctx.k("blklist", tag="extl")
    result_box: List[Any] = []
    err_box: List[Exception] = []

    def waiter() -> None:
        wconn = c.open_dedicated_conn(routing_key=kblk)
        try:
            wconn.set_timeout(5.0)
            result_box.append(wconn.execute("BLPOP", kblk, "3"))
        except Exception as exc:
            err_box.append(exc)
        finally:
            wconn.close()

    t = threading.Thread(target=waiter, daemon=True)
    t.start()
    time.sleep(0.15)
    assert _as_int(c.cmd("RPUSH", kblk, "woken-item")) == 1
    t.join(timeout=5.0)
    assert not err_box, f"BLPOP waiter error: {err_box[0]}"
    assert len(result_box) == 1 and result_box[0] is not None
    assert [_b(x) for x in result_box[0]] == [_b(kblk), b"woken-item"]

    # Blocking BRPOP woken by LPUSH
    result_box.clear()

    def br_waiter() -> None:
        wconn = c.open_dedicated_conn(routing_key=kblk)
        try:
            wconn.set_timeout(5.0)
            result_box.append(wconn.execute("BRPOP", kblk, "3"))
        except Exception as exc:
            err_box.append(exc)
        finally:
            wconn.close()

    t2 = threading.Thread(target=br_waiter, daemon=True)
    t2.start()
    time.sleep(0.15)
    assert _as_int(c.cmd("LPUSH", kblk, "brpop-item")) == 1
    t2.join(timeout=5.0)
    assert not err_box, f"BRPOP waiter error: {err_box[0]}"
    assert [_b(x) for x in result_box[0]] == [_b(kblk), b"brpop-item"]


def test_sets_extended(ctx: TestCtx) -> None:
    c = ctx.client
    s1 = ctx.k("es1", tag="exts")
    s2 = ctx.k("es2", tag="exts")

    c.cmd("SADD", s1, "a", "b", "c", "d")
    c.cmd("SADD", s2, "c", "d", "e")

    assert _as_set_bytes(c.cmd("SUNION", s1, s2)) == {b"a", b"b", b"c", b"d", b"e"}
    assert _as_set_bytes(c.cmd("SINTER", s1, s2)) == {b"c", b"d"}
    assert _as_set_bytes(c.cmd("SDIFF", s1, s2)) == {b"a", b"b"}

    rand1 = _b(c.cmd("SRANDMEMBER", s1))
    assert rand1 in {b"a", b"b", b"c", b"d"}
    rand_n = [_b(x) for x in c.cmd("SRANDMEMBER", s1, "2")]
    assert len(rand_n) == 2 and len(set(rand_n)) == 2

    popped = _b(c.cmd("SPOP", s1))
    assert popped in {b"a", b"b", b"c", b"d"}
    assert _as_int(c.cmd("SCARD", s1)) == 3

    # SSCAN
    ks = ctx.k("sscan", tag="exts")
    expected = {f"mem:{i}".encode() for i in range(12)}
    c.cmd("SADD", ks, *list(expected))
    seen: set[bytes] = set()
    cursor = b"0"
    for _ in range(1000):
        res = c.cmd("SSCAN", ks, cursor, "MATCH", "mem:*", "COUNT", "4")
        cursor = _b(res[0])
        for m in res[1]:
            seen.add(_b(m))
        if cursor == b"0":
            break
    assert seen == expected

    c.cmd("DEL", s1, s2, ks)


def test_zsets_extended(ctx: TestCtx) -> None:
    c = ctx.client
    kz = ctx.k("extz", tag="extz")
    c.cmd("ZADD", kz, "1", "a", "2", "b", "3", "c", "4", "d", "5", "e", "6", "f")

    assert _as_int(c.cmd("ZCOUNT", kz, "2", "5")) == 4

    # ZPOPMIN / ZPOPMAX
    pmin = c.cmd("ZPOPMIN", kz, "1")
    # redis-py may return [(b'a', 1.0)] or flat [b'a', b'1']
    if isinstance(pmin[0], (tuple, list)):
        assert _b(pmin[0][0]) == b"a"
    else:
        assert _b(pmin[0]) == b"a"

    pmax = c.cmd("ZPOPMAX", kz, "1")
    if isinstance(pmax[0], (tuple, list)):
        assert _b(pmax[0][0]) == b"f"
    else:
        assert _b(pmax[0]) == b"f"

    # Remaining: b(2), c(3), d(4), e(5)
    assert _as_int(c.cmd("ZREMRANGEBYSCORE", kz, "2", "3")) == 2  # leaves d(4), e(5)
    assert _as_int(c.cmd("ZCARD", kz)) == 2
    assert _as_int(c.cmd("ZREMRANGEBYRANK", kz, "0", "0")) == 1  # leaves e(5)
    assert [_b(x) for x in c.cmd("ZRANGE", kz, "0", "-1")] == [b"e"]

    # ZSCAN
    for i in range(10):
        c.cmd("ZADD", kz, str(10 + i), f"zs:{i}")
    seen: Dict[bytes, float] = {}
    cursor = b"0"
    for _ in range(1000):
        res = c.cmd("ZSCAN", kz, cursor, "MATCH", "zs:*", "COUNT", "4")
        cursor = _b(res[0])
        items = res[1]
        if items and isinstance(items[0], (tuple, list)):
            for m, sc in items:
                seen[_b(m)] = _as_float(sc)
        else:
            for idx in range(0, len(items), 2):
                seen[_b(items[idx])] = _as_float(items[idx + 1])
        if cursor == b"0":
            break
    assert len(seen) == 10, f"ZSCAN expected 10 entries, got {len(seen)}"
    c.cmd("DEL", kz)


def test_streams_extended(ctx: TestCtx) -> None:
    c = ctx.client
    ks = ctx.k("stream1", tag="strm")

    id1 = _b(c.cmd("XADD", ks, "1000-1", "sensor", "t1", "temp", "21.5"))
    id2 = _b(c.cmd("XADD", ks, "1000-2", "sensor", "t2", "temp", "22.0"))
    id3 = _b(c.cmd("XADD", ks, "*", "sensor", "t3", "temp", "23.0"))
    assert id1 == b"1000-1" and id2 == b"1000-2" and b"-" in id3
    assert _as_int(c.cmd("XLEN", ks)) == 3

    xr = c.cmd("XRANGE", ks, "-", "+")
    assert len(xr) == 3 and _b(xr[0][0]) == id1
    xrr = c.cmd("XREVRANGE", ks, "+", "-", "COUNT", "2")
    assert len(xrr) == 2 and _b(xrr[0][0]) == id3

    xrd = c.cmd("XREAD", "COUNT", "2", "STREAMS", ks, "0-0")
    assert xrd is not None and len(xrd) == 1

    # Consumer groups: XGROUP CREATE / XREADGROUP / XACK
    assert _ok_reply(c.cmd("XGROUP", "CREATE", ks, "workers", "0"))
    grp_read = c.cmd("XREADGROUP", "GROUP", "workers", "c1", "COUNT", "2", "STREAMS", ks, ">")
    assert grp_read is not None and len(grp_read) == 1
    assert _as_int(c.cmd("XACK", ks, "workers", id1, id2)) == 2

    # XDEL & XTRIM
    assert _as_int(c.cmd("XDEL", ks, id1)) == 1
    assert _as_int(c.cmd("XLEN", ks)) == 2
    assert _as_int(c.cmd("XTRIM", ks, "MAXLEN", "1")) >= 1
    assert _as_int(c.cmd("XLEN", ks)) == 1

    c.cmd("DEL", ks)


def test_bitmaps_and_hll_extended(ctx: TestCtx) -> None:
    c = ctx.client
    # Bitmaps
    b1 = ctx.k("bm1", tag="bm")
    b2 = ctx.k("bm2", tag="bm")
    bdst = ctx.k("bmdst", tag="bm")

    assert _as_int(c.cmd("SETBIT", b1, "1", "1")) == 0
    assert _as_int(c.cmd("SETBIT", b1, "7", "1")) == 0
    assert _as_int(c.cmd("GETBIT", b1, "1")) == 1
    assert _as_int(c.cmd("GETBIT", b1, "2")) == 0
    assert _as_int(c.cmd("BITCOUNT", b1)) == 2
    assert _as_int(c.cmd("BITPOS", b1, "1")) == 1

    assert _as_int(c.cmd("SETBIT", b2, "7", "1")) == 0
    assert _as_int(c.cmd("SETBIT", b2, "3", "1")) == 0
    assert _as_int(c.cmd("BITOP", "AND", bdst, b1, b2)) >= 1
    assert _as_int(c.cmd("BITCOUNT", bdst)) == 1
    assert _as_int(c.cmd("GETBIT", bdst, "7")) == 1
    assert _as_int(c.cmd("BITOP", "OR", bdst, b1, b2)) >= 1
    assert _as_int(c.cmd("BITCOUNT", bdst)) == 3
    assert _as_int(c.cmd("BITOP", "XOR", bdst, b1, b2)) >= 1
    assert _as_int(c.cmd("BITCOUNT", bdst)) == 2

    # HyperLogLog
    h1 = ctx.k("hll1", tag="hll")
    h2 = ctx.k("hll2", tag="hll")
    hm = ctx.k("hllm", tag="hll")

    assert _as_int(c.cmd("PFADD", h1, *[f"u:{i}" for i in range(100)])) == 1
    assert _as_int(c.cmd("PFADD", h2, *[f"u:{i}" for i in range(50, 150)])) == 1
    cnt1 = _as_int(c.cmd("PFCOUNT", h1))
    assert 90 <= cnt1 <= 110, f"unexpected PFCOUNT(h1)={cnt1}"
    assert _ok_reply(c.cmd("PFMERGE", hm, h1, h2))
    cntm = _as_int(c.cmd("PFCOUNT", hm))
    assert 135 <= cntm <= 165, f"unexpected PFCOUNT(hm)={cntm}"

    c.cmd("DEL", b1, b2, bdst)
    c.cmd("DEL", h1, h2, hm)


def test_pubsub_extended(ctx: TestCtx) -> None:
    c = ctx.client
    chan = f"{ctx.prefix}:news"
    pchan = f"{ctx.prefix}:events:*"
    pmsg_chan = f"{ctx.prefix}:events:login"
    schan = f"{{{ctx.prefix}:shard}}:alerts"

    # 1. SUBSCRIBE + PUBLISH (same node for standalone/cluster)
    sub_conn = c.open_dedicated_conn()
    try:
        ack = sub_conn.execute("SUBSCRIBE", chan)
        assert _b(ack[0]).lower() == b"subscribe" and _b(ack[1]) == _b(chan)
        pub_conn = c.open_dedicated_conn()
        try:
            receivers = _as_int(pub_conn.execute("PUBLISH", chan, "hello-pubsub"))
            assert receivers >= 1
        finally:
            pub_conn.close()
        msg = sub_conn.read_reply()
        assert _b(msg[0]).lower() == b"message" and _b(msg[1]) == _b(chan) and _b(msg[2]) == b"hello-pubsub"
    finally:
        sub_conn.close()

    # 2. PSUBSCRIBE + PUBLISH
    psub_conn = c.open_dedicated_conn()
    try:
        ack = psub_conn.execute("PSUBSCRIBE", pchan)
        assert _b(ack[0]).lower() == b"psubscribe"
        pub_conn = c.open_dedicated_conn()
        try:
            receivers = _as_int(pub_conn.execute("PUBLISH", pmsg_chan, "user-42"))
            assert receivers >= 1
        finally:
            pub_conn.close()
        msg = psub_conn.read_reply()
        assert _b(msg[0]).lower() == b"pmessage"
        assert _b(msg[1]) == _b(pchan)
        assert _b(msg[2]) == _b(pmsg_chan)
        assert _b(msg[3]) == b"user-42"
    finally:
        psub_conn.close()

    # 3. SSUBSCRIBE + SPUBLISH (sharded pub/sub routed to channel's slot primary)
    ssub_conn = c.open_dedicated_conn(routing_key=schan)
    try:
        ack = ssub_conn.execute("SSUBSCRIBE", schan)
        assert _b(ack[0]).lower() == b"ssubscribe" and _b(ack[1]) == _b(schan)
        receivers = _as_int(c.cmd("SPUBLISH", schan, "shard-payload", routing_key=schan))
        assert receivers >= 1
        msg = ssub_conn.read_reply()
        assert _b(msg[0]).lower() == b"smessage" and _b(msg[1]) == _b(schan) and _b(msg[2]) == b"shard-payload"
    finally:
        ssub_conn.close()


def test_lua_scripting_extended(ctx: TestCtx) -> None:
    c = ctx.client
    klock = ctx.k("lock", tag="lua")
    krate = ctx.k("rate", tag="lua")

    # Basic EVAL
    assert _as_int(c.cmd("EVAL", "return tonumber(ARGV[1]) + tonumber(ARGV[2])", "0", "20", "22")) == 42

    # Redlock release Lua script via SCRIPT LOAD + EVALSHA + SCRIPT EXISTS + SCRIPT FLUSH
    redlock_release = (
        "if redis.call('GET', KEYS[1]) == ARGV[1] then "
        "return redis.call('DEL', KEYS[1]) "
        "else return 0 end"
    )
    expected_sha = hashlib.sha1(redlock_release.encode("utf-8")).hexdigest()
    sha = _s(c.cmd("SCRIPT", "LOAD", redlock_release, routing_key=klock))
    assert sha.lower() == expected_sha.lower(), f"SHA mismatch: got {sha}, expected {expected_sha}"

    exists = c.cmd("SCRIPT", "EXISTS", sha, "0" * 40, routing_key=klock)
    assert [_as_int(x) for x in exists] == [1, 0]

    assert _ok_reply(c.cmd("SET", klock, "tok-owner-1", "NX", "PX", "30000"))
    # Wrong owner token cannot release
    assert _as_int(c.cmd("EVALSHA", sha, "1", klock, "tok-wrong", routing_key=klock)) == 0
    assert _b(c.cmd("GET", klock)) == b"tok-owner-1"
    # Matching owner token releases atomically
    assert _as_int(c.cmd("EVALSHA", sha, "1", klock, "tok-owner-1", routing_key=klock)) == 1
    assert c.cmd("GET", klock) is None

    # Fixed-window rate-limiter Lua script (limit 3 requests / 10s)
    rate_limiter = (
        "local c = redis.call('INCR', KEYS[1]) "
        "if c == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[2]) end "
        "if c <= tonumber(ARGV[1]) then return 1 else return 0 end"
    )
    assert _as_int(c.cmd("EVAL", rate_limiter, "1", krate, "3", "10000", routing_key=krate)) == 1
    assert _as_int(c.cmd("EVAL", rate_limiter, "1", krate, "3", "10000", routing_key=krate)) == 1
    assert _as_int(c.cmd("EVAL", rate_limiter, "1", krate, "3", "10000", routing_key=krate)) == 1
    assert _as_int(c.cmd("EVAL", rate_limiter, "1", krate, "3", "10000", routing_key=krate)) == 0
    assert _as_int(c.cmd("PTTL", krate)) > 0

    # SCRIPT FLUSH -> NOSCRIPT
    c.script_flush_all_nodes()
    exists_after = c.cmd("SCRIPT", "EXISTS", sha, routing_key=klock)
    assert [_as_int(x) for x in exists_after] == [0]
    try:
        c.cmd("EVALSHA", sha, "1", klock, "tok-owner-1", routing_key=klock)
        raise AssertionError("expected NOSCRIPT error after SCRIPT FLUSH")
    except RespError as exc:
        msg = str(exc).upper()
        assert "NOSCRIPT" in msg or "NO MATCHING SCRIPT" in msg, f"expected NOSCRIPT, got: {exc}"

    c.cmd("DEL", krate)


def test_watch_transactions_extended(ctx: TestCtx) -> None:
    c = ctx.client
    kw = ctx.k("watched", tag="watch")
    assert _ok_reply(c.cmd("SET", kw, "initial"))

    # 1. WATCH with no concurrent modification -> EXEC succeeds
    conn1 = c.open_dedicated_conn(routing_key=kw)
    try:
        assert _ok_reply(conn1.execute("WATCH", kw))
        assert _ok_reply(conn1.execute("MULTI"))
        assert _b(conn1.execute("SET", kw, "v2")).upper() == b"QUEUED"
        res = conn1.execute("EXEC")
        assert isinstance(res, list) and len(res) == 1 and _ok_reply(res[0])
        assert _b(c.cmd("GET", kw)) == b"v2"

        # 2. WATCH with concurrent modification -> EXEC aborts (returns None)
        assert _ok_reply(conn1.execute("WATCH", kw))
        assert _ok_reply(c.cmd("SET", kw, "concurrent-write"))
        assert _ok_reply(conn1.execute("MULTI"))
        assert _b(conn1.execute("SET", kw, "should-abort")).upper() == b"QUEUED"
        aborted = conn1.execute("EXEC")
        assert aborted is None, f"expected None from aborted WATCH EXEC, got {aborted!r}"
        assert _b(c.cmd("GET", kw)) == b"concurrent-write"

        # 3. UNWATCH clears watch so concurrent write does not abort
        assert _ok_reply(conn1.execute("WATCH", kw))
        assert _ok_reply(c.cmd("SET", kw, "modified-before-unwatch"))
        assert _ok_reply(conn1.execute("UNWATCH"))
        assert _ok_reply(conn1.execute("MULTI"))
        assert _b(conn1.execute("SET", kw, "after-unwatch")).upper() == b"QUEUED"
        res2 = conn1.execute("EXEC")
        assert isinstance(res2, list) and len(res2) == 1 and _ok_reply(res2[0])
        assert _b(c.cmd("GET", kw)) == b"after-unwatch"
    finally:
        conn1.close()

    c.cmd("DEL", kw)


def test_slowlog_extended(ctx: TestCtx) -> None:
    c = ctx.client
    assert _ok_reply(c.cmd("SLOWLOG", "RESET"))
    slen = _as_int(c.cmd("SLOWLOG", "LEN"))
    assert slen >= 0
    entries = c.cmd("SLOWLOG", "GET", "10")
    assert isinstance(entries, list)


def test_auth_and_metrics_extended(ctx: TestCtx) -> None:
    """Tests AUTH enforcement and Prometheus /metrics exposition against an ephemeral solen instance."""
    if not ctx.bin_path or ctx.topology != "standalone-1c":
        return

    # 1. AUTH verification
    secret = "solen-super-secret-42"
    mgr = ServerClusterManager(ctx.bin_path)
    try:
        auth_started = False
        port = 0
        for flag in ("--requirepass", "--password"):
            try:
                _, port, _ = mgr.start_standalone(cores=1, extra_args=[flag, secret], password=secret)
                auth_started = True
                break
            except RuntimeError:
                mgr.stop_all()

        if not auth_started:
            # Fallback: try runtime CONFIG SET requirepass
            _, port, _ = mgr.start_standalone(cores=1)
            setup_conn = RespConn("127.0.0.1", port)
            setup_conn.connect()
            try:
                setup_conn.execute("CONFIG", "SET", "requirepass", secret)
            finally:
                setup_conn.close()

        # Unauthenticated client must receive NOAUTH
        unauth = RespConn("127.0.0.1", port)
        unauth.connect()
        try:
            try:
                unauth.execute("GET", "anykey")
                raise AssertionError("unauthenticated GET succeeded despite requirepass")
            except RespError as exc:
                assert "NOAUTH" in str(exc).upper() or "AUTH" in str(exc).upper(), f"unexpected error: {exc}"

            # Wrong password must fail
            try:
                unauth.execute("AUTH", "wrong-secret")
                raise AssertionError("AUTH with wrong password succeeded")
            except RespError:
                pass

            # Correct password unlocks connection (1-arg and 2-arg default user)
            assert _ok_reply(unauth.execute("AUTH", secret))
            assert _ok_reply(unauth.execute("SET", "auth:ok", "1"))
            assert _b(unauth.execute("GET", "auth:ok")) == b"1"
        finally:
            unauth.close()

        auth2 = RespConn("127.0.0.1", port)
        auth2.connect()
        try:
            assert _ok_reply(auth2.execute("AUTH", "default", secret))
            assert _b(auth2.execute("GET", "auth:ok")) == b"1"
        finally:
            auth2.close()
    finally:
        mgr.cleanup()

    # 2. Prometheus /metrics HTTP endpoint verification
    mgr2 = ServerClusterManager(ctx.bin_path)
    try:
        mport = allocate_port_block(2, start_hint=31000)
        scrape_port = mport
        started_dedicated = False
        try:
            _, cport, _ = mgr2.start_standalone(cores=1, extra_args=["--metrics-port", str(mport)])
            started_dedicated = True
            scrape_port = mport
        except RuntimeError:
            mgr2.stop_all()
            _, cport, _ = mgr2.start_standalone(cores=1)
            scrape_port = cport

        # Execute a couple commands so counters increment
        c = RespConn("127.0.0.1", cport)
        c.connect()
        try:
            c.execute("SET", "metrics:probe", "ok")
            c.execute("GET", "metrics:probe")
        finally:
            c.close()

        url = f"http://127.0.0.1:{scrape_port}/metrics"
        with urllib.request.urlopen(url, timeout=5.0) as resp:
            assert resp.status == 200, f"expected HTTP 200 from {url}, got {resp.status}"
            body = resp.read().decode("utf-8", errors="replace")
        assert "solen_up" in body and "solen_commands_total" in body and "# TYPE" in body, (
            f"unexpected Prometheus /metrics body (dedicated={started_dedicated}): {body[:300]!r}"
        )
    finally:
        mgr2.cleanup()


# ---------------------------------------------------------------------------
# Suite Registry & Runner
# ---------------------------------------------------------------------------

TEST_CASES: List[Tuple[str, str, Callable[[TestCtx], None]]] = [
    ("core", "connection_and_protocol", test_connection_and_protocol),
    ("core", "strings_core", test_strings_core),
    ("core", "hashes_core", test_hashes_core),
    ("core", "lists_core", test_lists_core),
    ("core", "sets_core", test_sets_core),
    ("core", "zsets_core", test_zsets_core),
    ("core", "transactions_and_pipeline_core", test_transactions_and_pipeline_core),
    ("core", "scan_rename_flushall_core", test_scan_rename_flushall_core),
    ("extended", "strings_extended", test_strings_extended),
    ("extended", "hashes_extended", test_hashes_extended),
    ("extended", "lists_extended", test_lists_extended),
    ("extended", "sets_extended", test_sets_extended),
    ("extended", "zsets_extended", test_zsets_extended),
    ("extended", "streams_extended", test_streams_extended),
    ("extended", "bitmaps_and_hll_extended", test_bitmaps_and_hll_extended),
    ("extended", "pubsub_extended", test_pubsub_extended),
    ("extended", "lua_scripting_extended", test_lua_scripting_extended),
    ("extended", "watch_transactions_extended", test_watch_transactions_extended),
    ("extended", "slowlog_extended", test_slowlog_extended),
    ("extended", "auth_and_metrics_extended", test_auth_and_metrics_extended),
]


def run_suite_on_target(
    ctx: TestCtx,
    suite: str,
    name_filter: Optional[str] = None,
) -> Tuple[int, int]:
    passed = 0
    failed = 0
    for tag, name, fn in TEST_CASES:
        if suite != "all" and tag != suite:
            continue
        if name_filter and name_filter not in name:
            continue
        t0 = time.monotonic()
        try:
            fn(ctx)
            dt = (time.monotonic() - t0) * 1000.0
            print(f"  [PASS] {ctx.topology:14s} | {ctx.client.mode:8s} | {name} ({dt:.1f} ms)")
            passed += 1
        except Exception as exc:
            dt = (time.monotonic() - t0) * 1000.0
            print(f"  [FAIL] {ctx.topology:14s} | {ctx.client.mode:8s} | {name} ({dt:.1f} ms): {exc}", file=sys.stderr)
            failed += 1
    return passed, failed


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="solen Redis/Valkey compatibility test suite")
    p.add_argument("--bin", default=None, help="Path to solen binary (spawns standalone + 3-pod RF=3 cluster)")
    p.add_argument("--host", default="127.0.0.1", help="Target host when testing an existing server")
    p.add_argument("--port", type=int, default=6379, help="Target port when testing an existing server")
    p.add_argument(
        "--target-mode",
        choices=["standalone", "cluster", "proxy"],
        default="standalone",
        help="Target topology mode when connecting to --host/--port",
    )
    p.add_argument(
        "--mode",
        choices=["auto", "stdlib", "redis-py"],
        default="auto",
        help="Client driver: auto (redis-py if available, else stdlib), stdlib, or redis-py",
    )
    p.add_argument(
        "--suite",
        choices=["core", "extended", "all"],
        default="all",
        help="Command suite to run (core, extended, or all)",
    )
    p.add_argument(
        "--topologies",
        default="standalone-1c,standalone-4c,cluster-moved,cluster-proxy",
        help="Comma-separated topologies to run when --bin is set",
    )
    p.add_argument("--filter", default=None, help="Substring filter on test case names")
    p.add_argument("--password", default=None, help="AUTH password for external target")
    p.add_argument("--allow-flushall", action="store_true", help="Allow FLUSHALL against external --host/--port")
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    resolved_mode = args.mode
    if resolved_mode == "auto":
        resolved_mode = "redis-py" if HAS_REDIS_PY else "stdlib"
    elif resolved_mode == "redis-py" and not HAS_REDIS_PY:
        print("ERROR: --mode redis-py requested, but `redis` package is not installed.", file=sys.stderr)
        return 2

    print(f"=== solen Redis Compatibility Suite (driver={resolved_mode}, suite={args.suite}) ===")

    total_passed = 0
    total_failed = 0

    if args.bin is None:
        is_cluster = args.target_mode in ("cluster", "proxy")
        cluster_aware = args.target_mode == "cluster"
        client = CompatClient(
            host=args.host,
            port=args.port,
            mode=resolved_mode,
            cluster_aware=cluster_aware,
            password=args.password,
        )
        try:
            ctx = TestCtx(
                client=client,
                topology=f"ext-{args.target_mode}",
                is_cluster=is_cluster,
                is_multi_core=False,
                allow_flushall=args.allow_flushall,
                bin_path=None,
                prefix=f"solencompat-{os.getpid()}",
            )
            p, f = run_suite_on_target(ctx, args.suite, args.filter)
            total_passed += p
            total_failed += f
        finally:
            client.close()
    else:
        if not os.path.isfile(args.bin):
            print(f"ERROR: solen binary not found at {args.bin}", file=sys.stderr)
            return 2
        topos = [t.strip() for t in args.topologies.split(",") if t.strip()]
        valid_topos = {"standalone-1c", "standalone-4c", "cluster-moved", "cluster-proxy"}
        for t in topos:
            if t not in valid_topos:
                print(f"ERROR: unknown topology '{t}' (valid: {sorted(valid_topos)})", file=sys.stderr)
                return 2

        for topo in topos:
            print(f"\n--- Topology: {topo} ---")
            mgr = ServerClusterManager(args.bin)
            client: Optional[CompatClient] = None
            try:
                if topo == "standalone-1c":
                    host, port, _ = mgr.start_standalone(cores=1)
                    client = CompatClient(host, port, resolved_mode, cluster_aware=False)
                    ctx = TestCtx(client, topo, is_cluster=False, is_multi_core=False, allow_flushall=True, bin_path=args.bin, prefix=f"t-{topo}")
                elif topo == "standalone-4c":
                    host, port, _ = mgr.start_standalone(cores=4)
                    client = CompatClient(host, port, resolved_mode, cluster_aware=False)
                    ctx = TestCtx(client, topo, is_cluster=False, is_multi_core=True, allow_flushall=True, bin_path=args.bin, prefix=f"t-{topo}")
                elif topo == "cluster-moved":
                    nodes = mgr.start_cluster_rf3(cores=1, proxy_redirects=False)
                    client = CompatClient(nodes[0][0], nodes[0][1], resolved_mode, cluster_aware=True, all_nodes=nodes)
                    ctx = TestCtx(client, topo, is_cluster=True, is_multi_core=False, allow_flushall=True, bin_path=args.bin, prefix=f"t-{topo}")
                else:  # cluster-proxy
                    nodes = mgr.start_cluster_rf3(cores=1, proxy_redirects=True)
                    client = CompatClient(nodes[0][0], nodes[0][1], resolved_mode, cluster_aware=False, all_nodes=nodes)
                    ctx = TestCtx(client, topo, is_cluster=True, is_multi_core=False, allow_flushall=True, bin_path=args.bin, prefix=f"t-{topo}")

                p, f = run_suite_on_target(ctx, args.suite, args.filter)
                total_passed += p
                total_failed += f
                if f > 0:
                    print(mgr._tail_logs(), file=sys.stderr)
            finally:
                if client is not None:
                    client.close()
                mgr.cleanup()

    print(f"\n=== Summary: {total_passed} passed, {total_failed} failed ===")
    return 0 if total_failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
