#!/usr/bin/env python3
"""Consolidated E2E peer conformance, security, concurrency & durability suite for solen.

Zero-external-dependency Python 3 (stdlib only) test harness porting the highest-signal
regressions and invariants from Valkey, DragonflyDB, Garnet, and Kvrocks across 9 groups:

  1. command_parity  - Zero phantom commands, all 24 previously-phantom commands, TIME/CLIENT/CONFIG
  2. security        - RESP injection, AUTH/HELLO/RESET, glob DoS, HLL CVE-2025-32023,
                       CVE-2026-111279, Lua bombs, maxmemory noeviction, MAX_CONN_READ_BUF
  3. protocol        - RESP2/RESP3 wire types, Garnet/Dragonfly fuzz regressions, >1 MiB chunking,
                       arity error names, expire overflow
  4. collections     - Kvrocks/Valkey Hash-TTL matrix, LPOS, Set algebra, ZSet algebra/ZMPOP, Bitops
  5. transactions    - MULTI/EXEC queue errors & EXECABORT cleanup, WATCH invariants, >128 queue
  6. streams         - XADD ms-*, XRANGE (, XTRIM MINID/MAXLEN ~, XSETID, XINFO, XGROUP,
                       XREADGROUP NOACK/pending, XCLAIM/XAUTOCLAIM, XPENDING range, XREAD BLOCK
  7. lua             - EVAL_RO/EVALSHA_RO, SCRIPT SHOW, pcall, cjson/bit/table.sort/replicate_commands,
                       SCRIPT FLUSH inside MULTI/EXEC, non-blocking BLPOP inside EVAL, BullMQ/Asynq
  8. multicore       - 4-core MEMORY USAGE, PUBSUB aggregation, subscribed PING, cross-core parity,
                       Kvrocks pipelined double-BLPOP, blocking EOF cleanup, contended WATCH/MULTI
  9. durability      - WAL SIGKILL no-resurrection, Garnet torn-tail & bad-CRC recovery, SIGTERM exit 0

Usage:
  tests/compat/test_peer_consolidated.py --bin ./target/solen [--cores both|1|4] [--group all|...]
  tests/compat/test_peer_consolidated.py --host 127.0.0.1 --port 6379 [--group all|...]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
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
import traceback
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple


# ---------------------------------------------------------------------------
# Helpers & Low-Level RESP2 / RESP3 Wire Codec
# ---------------------------------------------------------------------------

class RespError(Exception):
    """Server-returned RESP error frame (`-ERR ...`, `-NOAUTH ...`, `-OOM ...`, etc.)."""


class SkipTest(Exception):
    """Raised when a test cannot run in the current target mode (e.g. external --host/--port)."""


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


def _as_int(v: Any) -> int:
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, int):
        return v
    return int(_s(v))


def _as_float(v: Any) -> float:
    if isinstance(v, (int, float)):
        return float(v)
    return float(_s(v))


def _is_ok(v: Any) -> bool:
    if v is True:
        return True
    if isinstance(v, (bytes, bytearray)):
        return v.upper() == b"OK"
    if isinstance(v, str):
        return v.upper() == "OK"
    return False


def _to_map(v: Any) -> Dict[bytes, Any]:
    if isinstance(v, dict):
        return {_b(k): val for k, val in v.items()}
    if isinstance(v, (list, tuple)):
        assert len(v) % 2 == 0, f"expected even-length map list, got {v!r}"
        return {_b(v[i]): v[i + 1] for i in range(0, len(v), 2)}
    raise AssertionError(f"expected dict or flat list, got {type(v).__name__}: {v!r}")


def _to_set(v: Any) -> Set[bytes]:
    if isinstance(v, (set, frozenset, list, tuple)):
        return {_b(x) for x in v}
    raise AssertionError(f"expected set/list, got {type(v).__name__}: {v!r}")


def _popcount(data: bytes) -> int:
    return sum(bin(b).count("1") for b in data)


def _popcount_bit_range(data: bytes, start_bit: int, end_bit: int) -> int:
    total_bits = len(data) * 8
    if total_bits == 0:
        return 0
    if start_bit < 0:
        start_bit += total_bits
    if end_bit < 0:
        end_bit += total_bits
    if start_bit < 0:
        start_bit = 0
    if end_bit >= total_bits:
        end_bit = total_bits - 1
    if start_bit > end_bit or start_bit >= total_bits or end_bit < 0:
        return 0
    cnt = 0
    for bit_idx in range(start_bit, end_bit + 1):
        byte_val = data[bit_idx >> 3]
        mask = 0x80 >> (bit_idx & 7)
        if byte_val & mask:
            cnt += 1
    return cnt


def encode_resp(*args: Any) -> bytes:
    parts = [f"*{len(args)}\r\n".encode("ascii")]
    for arg in args:
        raw = _b(arg)
        parts.append(f"${len(raw)}\r\n".encode("ascii"))
        parts.append(raw)
        parts.append(b"\r\n")
    return b"".join(parts)


class RespReader:
    """Streaming RESP2/RESP3 reader that also exposes raw leading wire type prefixes."""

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

    def read_line_raw(self) -> bytes:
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

    def read_typed(self, raise_on_error: bool = True) -> Tuple[bytes, Any]:
        line = self.read_line_raw()
        if not line:
            raise RespError("empty RESP frame")
        prefix = line[:1]
        payload = line[1:]

        if prefix == b"+":
            return prefix, payload
        if prefix == b"-":
            err = RespError(payload.decode("utf-8", errors="replace"))
            if raise_on_error:
                raise err
            return prefix, err
        if prefix == b":":
            return prefix, int(payload)
        if prefix == b"$":
            n = int(payload)
            if n < 0:
                return prefix, None
            data = self._read_exact(n)
            crlf = self._read_exact(2)
            if crlf != b"\r\n":
                raise RespError(f"malformed bulk string terminator: {crlf!r}")
            return prefix, data
        if prefix in (b"*", b"~", b">"):
            n = int(payload)
            if n < 0:
                return prefix, None
            items = [self.read_typed(raise_on_error=raise_on_error)[1] for _ in range(n)]
            return prefix, items
        if prefix == b"%":
            n = int(payload)
            if n < 0:
                return prefix, None
            out: Dict[Any, Any] = {}
            for _ in range(n):
                _, k = self.read_typed(raise_on_error=raise_on_error)
                _, v = self.read_typed(raise_on_error=raise_on_error)
                out[k] = v
            return prefix, out
        if prefix == b"_":
            return prefix, None
        if prefix == b"#":
            return prefix, payload == b"t"
        if prefix == b",":
            low = payload.lower()
            if low == b"inf":
                return prefix, float("inf")
            if low == b"-inf":
                return prefix, float("-inf")
            if low == b"nan":
                return prefix, float("nan")
            return prefix, float(payload)
        if prefix == b"(":
            return prefix, int(payload)
        if prefix == b"=":
            n = int(payload)
            data = self._read_exact(n)
            self._read_exact(2)
            return prefix, data[4:] if len(data) >= 4 and data[3:4] == b":" else data
        if prefix == b"!":
            n = int(payload)
            data = self._read_exact(n)
            self._read_exact(2)
            err = RespError(data.decode("utf-8", errors="replace"))
            if raise_on_error:
                raise err
            return prefix, err
        raise RespError(f"unsupported RESP wire prefix: {prefix!r} (line={line!r})")

    def read_typed_tree(self, raise_on_error: bool = True) -> Tuple[bytes, Any]:
        """Like read_typed, but preserves `(prefix, value)` recursively for array elements."""
        line = self.read_line_raw()
        if not line:
            raise RespError("empty RESP frame")
        prefix = line[:1]
        payload = line[1:]
        if prefix == b"*":
            n = int(payload)
            if n < 0:
                return prefix, None
            return prefix, [self.read_typed_tree(raise_on_error=raise_on_error) for _ in range(n)]
        if prefix == b"%":
            n = int(payload)
            if n < 0:
                return prefix, None
            pairs = []
            for _ in range(n):
                k = self.read_typed_tree(raise_on_error=raise_on_error)
                v = self.read_typed_tree(raise_on_error=raise_on_error)
                pairs.append((k, v))
            return prefix, pairs
        # Re-insert line and delegate scalar parsing cleanly.
        self._buf[self._pos : self._pos] = line + b"\r\n"
        return self.read_typed(raise_on_error=raise_on_error)

    def read_value(self, raise_on_error: bool = True) -> Any:
        return self.read_typed(raise_on_error=raise_on_error)[1]


class RawRespClient:
    """Single TCP RESP2/RESP3 client with raw wire access, pipelining, and context management."""

    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.sock: Optional[socket.socket] = None
        self.reader: Optional[RespReader] = None

    def connect(self) -> "RawRespClient":
        self.close()
        s = socket.create_connection((self.host, self.port), timeout=self.timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.settimeout(self.timeout)
        self.sock = s
        self.reader = RespReader(s)
        return self

    def __enter__(self) -> "RawRespClient":
        if self.sock is None:
            self.connect()
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def ensure(self) -> None:
        if self.sock is None or self.reader is None:
            self.connect()

    def set_timeout(self, timeout: float) -> None:
        self.timeout = timeout
        if self.sock is not None:
            self.sock.settimeout(timeout)

    def send_raw(self, data: bytes) -> None:
        self.ensure()
        assert self.sock is not None
        self.sock.sendall(data)

    def read_line_raw(self) -> bytes:
        self.ensure()
        assert self.reader is not None
        return self.reader.read_line_raw()

    def read_reply(self, raise_on_error: bool = True) -> Any:
        self.ensure()
        assert self.reader is not None
        return self.reader.read_value(raise_on_error=raise_on_error)

    def read_typed(self, raise_on_error: bool = True) -> Tuple[bytes, Any]:
        self.ensure()
        assert self.reader is not None
        return self.reader.read_typed(raise_on_error=raise_on_error)

    def cmd(self, *args: Any) -> Any:
        self.ensure()
        assert self.sock is not None and self.reader is not None
        self.sock.sendall(encode_resp(*args))
        return self.reader.read_value(raise_on_error=True)

    def cmd_allow_err(self, *args: Any) -> Any:
        self.ensure()
        assert self.sock is not None and self.reader is not None
        self.sock.sendall(encode_resp(*args))
        return self.reader.read_value(raise_on_error=False)

    def cmd_typed(self, *args: Any, raise_on_error: bool = True) -> Tuple[bytes, Any]:
        self.ensure()
        assert self.sock is not None and self.reader is not None
        self.sock.sendall(encode_resp(*args))
        return self.reader.read_typed(raise_on_error=raise_on_error)

    def cmd_typed_tree(self, *args: Any, raise_on_error: bool = True) -> Tuple[bytes, Any]:
        self.ensure()
        assert self.sock is not None and self.reader is not None
        self.sock.sendall(encode_resp(*args))
        return self.reader.read_typed_tree(raise_on_error=raise_on_error)

    def pipeline(self, commands: Sequence[Sequence[Any]], raise_on_error: bool = True) -> List[Any]:
        self.ensure()
        assert self.sock is not None and self.reader is not None
        wire = b"".join(encode_resp(*c) for c in commands)
        self.sock.sendall(wire)
        return [self.reader.read_value(raise_on_error=raise_on_error) for _ in commands]

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
        self.sock = None
        self.reader = None


# ---------------------------------------------------------------------------
# Ephemeral Server Process Manager
# ---------------------------------------------------------------------------

def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class SolenServer:
    """Manages an isolated solen server subprocess with clean shutdown / SIGKILL support."""

    def __init__(
        self,
        bin_path: str,
        cores: int = 1,
        extra_args: Optional[Sequence[str]] = None,
        requirepass: Optional[str] = None,
        data_dir: Optional[str] = None,
    ) -> None:
        self.bin_path = bin_path
        self.cores = cores
        self.extra_args = list(extra_args) if extra_args else []
        self.requirepass = requirepass
        self.data_dir = data_dir
        self.host = "127.0.0.1"
        self.port = pick_free_port()
        self.proc: Optional[subprocess.Popen[bytes]] = None
        self._tmp_dir = tempfile.mkdtemp(prefix="solen-peer-srv-")
        self.log_path = os.path.join(self._tmp_dir, "solen.log")
        self._log_file: Optional[Any] = None

    def start(self, ready_timeout: float = 8.0) -> "SolenServer":
        cmd = [
            self.bin_path,
            "--host",
            self.host,
            "--port",
            str(self.port),
            "--cores",
            str(self.cores),
        ]
        if self.requirepass is not None:
            cmd.extend(["--requirepass", self.requirepass])
        if self.data_dir is not None:
            cmd.extend(["--data-dir", self.data_dir])
        cmd.extend(self.extra_args)

        self._log_file = open(self.log_path, "wb")
        self.proc = subprocess.Popen(
            cmd,
            stdout=self._log_file,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

        deadline = time.monotonic() + ready_timeout
        last_err: Optional[Exception] = None
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"solen exited prematurely with rc={self.proc.returncode}\n"
                    f"cmd={cmd}\nlog:\n{self.tail_log()}"
                )
            try:
                with RawRespClient(self.host, self.port, timeout=0.4) as c:
                    if self.requirepass is not None:
                        rep = c.cmd_allow_err("AUTH", self.requirepass)
                        if _is_ok(rep):
                            return self
                    else:
                        if c.cmd("PING") == b"PONG":
                            return self
            except Exception as exc:
                last_err = exc
                time.sleep(0.04)

        self.kill_sigkill()
        raise RuntimeError(
            f"solen did not become ready on {self.host}:{self.port} within {ready_timeout}s "
            f"(last_err={last_err})\nlog:\n{self.tail_log()}"
        )

    def tail_log(self, max_chars: int = 4000) -> str:
        try:
            with open(self.log_path, "rb") as f:
                raw = f.read()
            text = raw.decode("utf-8", errors="replace")
            return text[-max_chars:]
        except OSError:
            return "<log unavailable>"

    def kill_sigkill(self) -> int:
        rc = -9
        if self.proc is not None:
            if self.proc.poll() is None:
                try:
                    os.kill(self.proc.pid, signal.SIGKILL)
                except OSError:
                    pass
            try:
                rc = self.proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                rc = -9
            self.proc = None
        if self._log_file is not None:
            try:
                self._log_file.close()
            except OSError:
                pass
            self._log_file = None
        return rc

    def stop_sigterm(self, timeout: float = 5.0) -> int:
        if self.proc is None:
            return 0
        if self.proc.poll() is None:
            try:
                os.kill(self.proc.pid, signal.SIGTERM)
            except OSError:
                pass
        try:
            rc = self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            rc = self.kill_sigkill()
        else:
            self.proc = None
            if self._log_file is not None:
                try:
                    self._log_file.close()
                except OSError:
                    pass
                self._log_file = None
        return rc

    def cleanup(self) -> None:
        self.stop_sigterm(timeout=2.0)
        shutil.rmtree(self._tmp_dir, ignore_errors=True)

    def __enter__(self) -> "SolenServer":
        return self.start()

    def __exit__(self, *_: Any) -> None:
        self.cleanup()


# ---------------------------------------------------------------------------
# Test Context & Assertion Utilities
# ---------------------------------------------------------------------------

@dataclass
class TestCtx:
    host: str
    port: int
    cores: int
    bin_path: Optional[str]
    prefix: str

    def conn(self, timeout: float = 5.0) -> RawRespClient:
        return RawRespClient(self.host, self.port, timeout=timeout).connect()

    def k(self, suffix: str) -> str:
        return f"{self.prefix}:{suffix}"

    def require_bin(self, reason: str) -> str:
        if not self.bin_path:
            raise SkipTest(f"requires --bin ({reason})")
        return self.bin_path


def assert_resp_error(fn: Callable[[], Any], pattern: Optional[str] = None, label: str = "") -> str:
    try:
        res = fn()
    except RespError as exc:
        msg = str(exc)
        if pattern is not None and not re.search(pattern, msg, re.IGNORECASE):
            raise AssertionError(
                f"{label}: expected error matching /{pattern}/i, got {msg!r}"
            ) from exc
        return msg
    raise AssertionError(f"{label}: expected RespError (/{pattern}/), but succeeded with {res!r}")


def assert_server_alive(ctx: TestCtx, host: Optional[str] = None, port: Optional[int] = None) -> None:
    h = host or ctx.host
    p = port or ctx.port
    with RawRespClient(h, p, timeout=3.0) as c:
        pong = c.cmd("PING")
        assert pong == b"PONG", f"server liveness PING failed: got {pong!r}"


def parse_info_int(info_text: str, field: str) -> int:
    for line in info_text.splitlines():
        if line.startswith(f"{field}:"):
            return int(line.split(":", 1)[1].strip())
    raise AssertionError(f"INFO field {field!r} not found in:\n{info_text[:600]}")


# ---------------------------------------------------------------------------
# Group 1: command_parity (Self-Check & Phantom Command Elimination)
# ---------------------------------------------------------------------------

def test_command_no_phantom_commands(ctx: TestCtx) -> None:
    """[Solen Self-Check / Valkey unit/command] Every command advertised by COMMAND must be dispatched (zero ERR unknown command)."""
    skip_direct_probe = {
        "QUIT", "SHUTDOWN", "SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE",
        "MONITOR", "SYNC", "PSYNC", "DEBUG", "RESET", "MIGRATE",
        "FLUSHALL", "FLUSHDB", "SWAPDB", "FAILOVER",
    }
    with ctx.conn() as c:
        entries = c.cmd("COMMAND")
        assert isinstance(entries, list) and len(entries) >= 80, (
            f"COMMAND returned unexpectedly few commands: {len(entries) if isinstance(entries, list) else entries!r}"
        )
        cmd_count = _as_int(c.cmd("COMMAND", "COUNT"))
        assert cmd_count == len(entries), f"COMMAND COUNT ({cmd_count}) != len(COMMAND) ({len(entries)})"

        names: List[str] = []
        for entry in entries:
            assert isinstance(entry, list) and len(entry) >= 6, f"malformed COMMAND entry: {entry!r}"
            names.append(_s(entry[0]).upper())

        phantoms: List[str] = []
        for name in sorted(set(names)):
            if name in skip_direct_probe:
                # Verify COMMAND INFO recognizes it cleanly without perturbing connection state.
                info = c.cmd("COMMAND", "INFO", name)
                assert isinstance(info, list) and len(info) == 1 and info[0] is not None, (
                    f"COMMAND INFO missing advertised command {name}"
                )
                continue
            # Probe with zero arguments (sufficient to hit dispatcher before arity check).
            # Any arity/syntax/subcommand error proves the command IS implemented; ONLY
            # `ERR unknown command` indicates a phantom command!
            try:
                res = c.cmd_allow_err(name)
            except (ConnectionError, OSError):
                # Reconnect if a command closed the socket (shouldn't happen for non-skipped cmds).
                c.connect()
                continue
            if isinstance(res, RespError) and "unknown command" in str(res).lower():
                phantoms.append(f"{name}: {res}")
            # If the command happened to enter MULTI (e.g. `MULTI`), immediately DISCARD!
            if name == "MULTI" and not isinstance(res, RespError):
                c.cmd_allow_err("DISCARD")

        assert not phantoms, f"Phantom commands advertised by COMMAND but unimplemented ({len(phantoms)}): {phantoms}"


def test_previously_phantom_generic_and_string_commands(ctx: TestCtx) -> None:
    """[Solen / Valkey parity] Previously-phantom generic & string commands: GETSET, MSETNX, KEYS, SELECT, SAVE, BGSAVE, READONLY, READWRITE."""
    with ctx.conn() as c:
        k_gs = ctx.k("p:getset")
        c.cmd("DEL", k_gs)
        assert c.cmd("GETSET", k_gs, "v1") is None
        assert c.cmd("GETSET", k_gs, "v2") == b"v1"
        assert c.cmd("GET", k_gs) == b"v2"

        k1, k2, k3 = ctx.k("p:msetnx:1"), ctx.k("p:msetnx:2"), ctx.k("p:msetnx:3")
        c.cmd("DEL", k1, k2, k3)
        assert _as_int(c.cmd("MSETNX", k1, "a", k2, "b")) == 1
        assert c.cmd("MGET", k1, k2) == [b"a", b"b"]
        # Atomic fail when k2 already exists: k3 MUST NOT be written.
        assert _as_int(c.cmd("MSETNX", k2, "overwrite", k3, "should_not_exist")) == 0
        assert c.cmd("GET", k2) == b"b"
        assert c.cmd("GET", k3) is None

        kp = ctx.k("p:keys:")
        c.cmd("SET", kp + "cat", "1")
        c.cmd("SET", kp + "cot", "2")
        c.cmd("SET", kp + "dog", "3")
        matched = _to_set(c.cmd("KEYS", kp + "c?t"))
        assert matched == {_b(kp + "cat"), _b(kp + "cot")}, f"unexpected KEYS result: {matched!r}"

        assert _is_ok(c.cmd("SELECT", "0"))
        assert _is_ok(c.cmd("READONLY"))
        assert _is_ok(c.cmd("READWRITE"))

        # SAVE and BGSAVE must be recognized (either OK/background-started or persistence-disabled error, never unknown command).
        for scmd in ("SAVE", "BGSAVE"):
            res = c.cmd_allow_err(scmd)
            if isinstance(res, RespError):
                assert "unknown command" not in str(res).lower(), f"{scmd} returned unknown command: {res}"


def test_previously_phantom_hash_and_list_commands(ctx: TestCtx) -> None:
    """[Solen / Valkey parity] Previously-phantom hash & list commands: HMSET, HSETNX, HTTL, HPERSIST, LPOS."""
    with ctx.conn() as c:
        hk = ctx.k("p:hash")
        c.cmd("DEL", hk)
        assert _is_ok(c.cmd("HMSET", hk, "f1", "v1", "f2", "v2"))
        assert c.cmd("HMGET", hk, "f1", "f2") == [b"v1", b"v2"]
        assert _as_int(c.cmd("HSETNX", hk, "f1", "nope")) == 0
        assert _as_int(c.cmd("HSETNX", hk, "f3", "v3")) == 1
        assert c.cmd("HGET", hk, "f3") == b"v3"

        assert c.cmd("HEXPIRE", hk, "120", "FIELDS", "1", "f1") == [1]
        ttl_res = c.cmd("HTTL", hk, "FIELDS", "2", "f1", "f2")
        assert ttl_res[0] > 0 and ttl_res[1] == -1, f"unexpected HTTL: {ttl_res!r}"
        assert c.cmd("HPERSIST", hk, "FIELDS", "2", "f1", "f2") == [1, -1]
        assert c.cmd("HTTL", hk, "FIELDS", "1", "f1") == [-1]

        lk = ctx.k("p:list")
        c.cmd("DEL", lk)
        c.cmd("RPUSH", lk, "a", "b", "c", "b", "d", "b")
        assert _as_int(c.cmd("LPOS", lk, "b")) == 1
        assert _as_int(c.cmd("LPOS", lk, "b", "RANK", "2")) == 3
        assert _as_int(c.cmd("LPOS", lk, "b", "RANK", "-1")) == 5
        assert c.cmd("LPOS", lk, "b", "COUNT", "0") == [1, 3, 5]


def test_previously_phantom_set_and_zset_commands(ctx: TestCtx) -> None:
    """[Solen / Valkey parity] Previously-phantom set & zset commands: SMISMEMBER, SINTERCARD, S*STORE, ZMSCORE, ZREVRANK, ZREVRANGEBYSCORE."""
    with ctx.conn() as c:
        s1, s2 = ctx.k("p:s1"), ctx.k("p:s2")
        si, su, sd = ctx.k("p:sinter"), ctx.k("p:sunion"), ctx.k("p:sdiff")
        c.cmd("DEL", s1, s2, si, su, sd)
        c.cmd("SADD", s1, "a", "b", "c", "d")
        c.cmd("SADD", s2, "b", "c", "d", "e")

        assert c.cmd("SMISMEMBER", s1, "a", "z", "d") == [1, 0, 1]
        assert _as_int(c.cmd("SINTERCARD", "2", s1, s2)) == 3
        assert _as_int(c.cmd("SINTERCARD", "2", s1, s2, "LIMIT", "2")) == 2
        assert _as_int(c.cmd("SINTERSTORE", si, s1, s2)) == 3
        assert _to_set(c.cmd("SMEMBERS", si)) == {b"b", b"c", b"d"}
        assert _as_int(c.cmd("SUNIONSTORE", su, s1, s2)) == 5
        assert _as_int(c.cmd("SDIFFSTORE", sd, s1, s2)) == 1
        assert _to_set(c.cmd("SMEMBERS", sd)) == {b"a"}

        zk = ctx.k("p:zset")
        c.cmd("DEL", zk)
        c.cmd("ZADD", zk, "1.5", "alpha", "2.5", "beta", "3.5", "gamma")
        scores = c.cmd("ZMSCORE", zk, "alpha", "missing", "gamma")
        assert len(scores) == 3 and abs(_as_float(scores[0]) - 1.5) < 1e-9
        assert scores[1] is None
        assert abs(_as_float(scores[2]) - 3.5) < 1e-9
        assert _as_int(c.cmd("ZREVRANK", zk, "gamma")) == 0
        assert _as_int(c.cmd("ZREVRANK", zk, "alpha")) == 2
        assert c.cmd("ZREVRANK", zk, "missing") is None
        assert c.cmd("ZREVRANGEBYSCORE", zk, "3.5", "2.0") == [b"gamma", b"beta"]


def test_previously_phantom_scripting_ro_commands(ctx: TestCtx) -> None:
    """[Solen / Valkey parity] Previously-phantom EVAL_RO & EVALSHA_RO execute read scripts cleanly."""
    with ctx.conn() as c:
        k = ctx.k("p:evalro")
        c.cmd("SET", k, "hello-ro")
        assert c.cmd("EVAL_RO", "return redis.call('GET', KEYS[1])", "1", k) == b"hello-ro"
        sha = c.cmd("SCRIPT", "LOAD", "return redis.call('GET', KEYS[1])")
        assert c.cmd("EVALSHA_RO", sha, "1", k) == b"hello-ro"


def test_time_client_and_config_parity(ctx: TestCtx) -> None:
    """[Dragonfly#8709 / Lettuce / Kvrocks client_setinfo_test.go] TIME returns 2 bulk strings; CLIENT SETNAME/GETNAME/SETINFO/LIST & CONFIG GET work."""
    with ctx.conn() as c:
        prefix, tree = c.cmd_typed_tree("TIME")
        assert prefix == b"*" and isinstance(tree, list) and len(tree) == 2, f"bad TIME frame: {(prefix, tree)!r}"
        (p0, v0), (p1, v1) = tree
        # Lettuce specifically requires TIME elements to be bulk strings ($), NOT integers (:).
        assert p0 == b"$" and p1 == b"$", f"TIME must return 2 bulk strings, got prefixes {(p0, p1)!r}"
        sec, usec = int(v0), int(v1)
        assert sec > 1_700_000_000, f"TIME unix seconds out of range: {sec}"
        assert 0 <= usec < 1_000_000, f"TIME microseconds out of range: {usec}"

        assert _is_ok(c.cmd("CLIENT", "SETNAME", "peer-harness-conn"))
        assert c.cmd("CLIENT", "GETNAME") == b"peer-harness-conn"
        assert _is_ok(c.cmd("CLIENT", "SETINFO", "LIB-NAME", "solen-peer-suite"))
        assert _is_ok(c.cmd("CLIENT", "SETINFO", "LIB-VER", "1.0.0"))
        clist = _s(c.cmd("CLIENT", "LIST"))
        assert "name=peer-harness-conn" in clist, f"CLIENT LIST missing client name:\n{clist}"

        cfg_all = _to_map(c.cmd("CONFIG", "GET", "*"))
        assert len(cfg_all) >= 1, "CONFIG GET * returned empty map"
        cfg_pol = _to_map(c.cmd("CONFIG", "GET", "maxmemory-policy"))
        assert b"maxmemory-policy" in cfg_pol, f"CONFIG GET maxmemory-policy missing key: {cfg_pol!r}"


# ---------------------------------------------------------------------------
# Group 2: security (CVEs, Auth, RESP Injection & DoS Regressions)
# ---------------------------------------------------------------------------

def test_no_resp_injection(ctx: TestCtx) -> None:
    """[Dragonfly eval_test.py] CRLF & NUL bytes in Lua replies/errors and unknown commands must NEVER inject RESP frames."""
    payloads: List[Tuple[Any, ...]] = [
        ("EVAL", 'return redis.error_reply("ERR msg\\r\\n+INJECTED\\r\\n")', "0"),
        ("EVAL", 'return redis.status_reply("OK\\r\\n+INJECTED\\r\\n")', "0"),
        ("EVAL", 'error("msg\\r\\n+INJECTED\\r\\n")', "0"),
        ("EVAL", "local a = 1 'x\\r\\n+INJECTED\\r\\n'", "0"),
        ("NOSUCH\r\n+INJECTED\r\n",),
        ("CLIENT", "NOSUCH\r\n+INJECTED\r\n"),
        ("EVAL", 'return redis.error_reply("ERR a\\0\\r\\n+INJECTED\\r\\n")', "0"),
        ("EVAL", 'return redis.status_reply("OK\\0\\r\\n+INJECTED\\r\\n")', "0"),
    ]
    for cmd in payloads:
        with ctx.conn() as c:
            replies = c.pipeline([cmd, ("PING",)], raise_on_error=False)
            assert replies[1] == b"PONG", (
                f"RESP injection detected for {cmd!r}: PING reply was {replies[1]!r} (first={replies[0]!r})"
            )


def test_no_resp_injection_before_auth(ctx: TestCtx) -> None:
    """[Dragonfly eval_test.py] CRLF in unknown command before AUTH must not inject a frame before next command's -NOAUTH."""
    bin_path = ctx.require_bin("needs --requirepass server")
    with SolenServer(bin_path, cores=ctx.cores, requirepass="testpass") as srv:
        with RawRespClient(srv.host, srv.port, timeout=3.0) as c:
            bad_name = b"NOSUCH\r\n+INJECTED\r\n"
            wire = (
                f"*1\r\n${len(bad_name)}\r\n".encode("ascii")
                + bad_name
                + b"\r\n*1\r\n$4\r\nPING\r\n"
            )
            c.send_raw(wire)
            r0 = c.read_line_raw()
            r1 = c.read_line_raw()
            assert r0.startswith(b"-"), f"expected error on pre-auth bad cmd, got {r0!r}"
            assert b"INJECTED" not in r1, f"RESP injection leaked into reply 1: {r1!r}"
            assert r1.startswith(b"-NOAUTH"), f"expected -NOAUTH for unauthenticated PING, got {r1!r} (r0={r0!r})"


def test_auth_requirepass_hello_and_reset(ctx: TestCtx) -> None:
    """[Valkey Auth / Dragonfly connection_test.py] Under --requirepass: PING/HELLO require auth, HELLO 3 AUTH works, RESET deauthenticates."""
    bin_path = ctx.require_bin("needs --requirepass server")
    with SolenServer(bin_path, cores=ctx.cores, requirepass="secret-42") as srv:
        with RawRespClient(srv.host, srv.port, timeout=3.0) as c:
            assert_resp_error(lambda: c.cmd("PING"), r"NOAUTH", "unauth PING")
            assert_resp_error(lambda: c.cmd("GET", "k"), r"NOAUTH", "unauth GET")
            assert_resp_error(lambda: c.cmd("HELLO", "3"), r"NOAUTH", "unauth HELLO 3")
            assert_resp_error(
                lambda: c.cmd("HELLO", "3", "AUTH", "default", "wrong-pass"),
                r"WRONGPASS|ERR",
                "HELLO 3 wrong password",
            )

            prefix, hello = c.cmd_typed("HELLO", "3", "AUTH", "default", "secret-42")
            assert prefix == b"%" and isinstance(hello, dict), f"expected RESP3 map from HELLO 3, got {(prefix, hello)!r}"
            assert _as_int(hello[b"proto"]) == 3
            assert c.cmd("PING") == b"PONG"
            assert _is_ok(c.cmd("SET", "auth:k", "val"))

            # RESET deauthenticates back to -NOAUTH (and returns to RESP2).
            reset_rep = c.cmd("RESET")
            assert _s(reset_rep).upper() == "RESET", f"unexpected RESET reply: {reset_rep!r}"
            assert_resp_error(lambda: c.cmd("GET", "auth:k"), r"NOAUTH", "post-RESET GET")
            assert_resp_error(lambda: c.cmd("PING"), r"NOAUTH", "post-RESET PING")

            # Re-authenticating restores full access.
            assert _is_ok(c.cmd("AUTH", "secret-42"))
            assert c.cmd("GET", "auth:k") == b"val"


def test_keys_and_scan_deep_glob_pattern_dos(ctx: TestCtx) -> None:
    """[Dragonfly generic_test.py] Pathological deep glob '*?' * 20000 against KEYS and SCAN MATCH completes in <1s without crashing."""
    with ctx.conn(timeout=5.0) as c:
        # Clean isolated key for deterministic match
        deep_key = "a" * 20000
        pattern = "*?" * 20000
        c.cmd("SET", deep_key, "1")
        try:
            t0 = time.monotonic()
            matched_keys = c.cmd("KEYS", pattern)
            dt_keys = time.monotonic() - t0
            assert dt_keys < 1.0, f"KEYS with deep glob took {dt_keys:.3f}s (>= 1.0s DoS threshold)"
            assert _b(deep_key) in _to_set(matched_keys), "KEYS deep glob did not match expected 20k key"

            t1 = time.monotonic()
            cursor = b"0"
            found: Set[bytes] = set()
            iters = 0
            while True:
                iters += 1
                assert iters < 2000, "SCAN did not terminate"
                res = c.cmd("SCAN", cursor, "MATCH", pattern, "COUNT", "100")
                cursor = _b(res[0])
                for item in res[1]:
                    found.add(_b(item))
                if cursor == b"0":
                    break
            dt_scan = time.monotonic() - t1
            assert dt_scan < 1.0, f"SCAN MATCH with deep glob took {dt_scan:.3f}s (>= 1.0s DoS threshold)"
            assert _b(deep_key) in found, "SCAN MATCH deep glob did not return expected 20k key"

            # Non-matching catastrophic backtracking pattern must also be linear-time.
            t2 = time.monotonic()
            bad_pat = ("*a" * 500) + "b"
            assert c.cmd("KEYS", bad_pat) == []
            assert (time.monotonic() - t2) < 0.5, "non-matching glob backtracked exponentially"
            assert c.cmd("PING") == b"PONG"
        finally:
            c.cmd("DEL", deep_key)


def test_hll_cve_2025_32023_corrupted_sparse_and_dense(ctx: TestCtx) -> None:
    """[Valkey hyperloglog.tcl / CVE-2025-32023] Corrupted sparse (truncated XZERO, register overflow, tail junk) & wrong-length dense HLL must error safely."""
    with ctx.conn() as c:
        # 1. Truncated XZERO at tail (exact Valkey hyperloglog.tcl payload)
        k_trunc = ctx.k("hll:trunc")
        c.cmd("DEL", k_trunc)
        c.cmd("PFADD", k_trunc)
        c.cmd("SETRANGE", k_trunc, "15", b"\x80\x3f\x3f\x3f\x3e\x7f")
        assert_resp_error(lambda: c.cmd("PFCOUNT", k_trunc), r"INVALIDOBJ|WRONGTYPE|ERR", "truncated XZERO PFCOUNT")
        assert_resp_error(lambda: c.cmd("PFADD", k_trunc, "x"), r"INVALIDOBJ|WRONGTYPE|ERR", "truncated XZERO PFADD")

        # 2. Sparse XZERO register index overflow (> 16384 registers)
        k_ovf = ctx.k("hll:overflow")
        # 16-byte sparse header ("HYLL", encoding=1, 3 reserved, 8 cached-card bytes)
        # + four XZERO(16384) opcodes (0x7f 0xff = 65536 regs > 16384) + VAL(0x80)
        ovf_blob = b"HYLL\x01\x00\x00\x00" + (b"\x00" * 8) + (b"\x7f\xff" * 4) + b"\x80"
        c.cmd("SET", k_ovf, ovf_blob)
        k_src = ctx.k("hll:src")
        c.cmd("DEL", k_src)
        c.cmd("PFADD", k_src, "hello")
        assert_resp_error(lambda: c.cmd("PFCOUNT", k_ovf), r"INVALIDOBJ|WRONGTYPE|ERR", "overflow sparse PFCOUNT")
        assert_resp_error(lambda: c.cmd("PFADD", k_ovf, "foo"), r"INVALIDOBJ|WRONGTYPE|ERR", "overflow sparse PFADD")
        assert_resp_error(
            lambda: c.cmd("PFMERGE", ctx.k("hll:dst"), k_ovf, k_src),
            r"INVALIDOBJ|WRONGTYPE|ERR",
            "overflow sparse PFMERGE",
        )

        # 3. Extra trailing garbage appended to valid sparse HLL
        k_tail = ctx.k("hll:tail")
        c.cmd("DEL", k_tail)
        c.cmd("PFADD", k_tail, "a", "b", "c")
        c.cmd("APPEND", k_tail, "hello")
        assert_resp_error(lambda: c.cmd("PFCOUNT", k_tail), r"INVALIDOBJ|WRONGTYPE|ERR", "sparse tail junk PFCOUNT")

        # 4. Dense HLL with wrong byte length (must be 16 + 12288 = 12304 bytes)
        k_dense = ctx.k("hll:baddense")
        bad_dense = b"HYLL\x00\x00\x00\x00" + (b"\x00" * 8) + (b"\x00" * 100)
        c.cmd("SET", k_dense, bad_dense)
        assert_resp_error(lambda: c.cmd("PFCOUNT", k_dense), r"INVALIDOBJ|WRONGTYPE|ERR", "short dense HLL PFCOUNT")

        # 5. Broken magic and invalid encoding byte
        k_magic = ctx.k("hll:badmagic")
        c.cmd("SET", k_magic, b"0123\x01\x00\x00\x00" + (b"\x00" * 10))
        assert_resp_error(lambda: c.cmd("PFCOUNT", k_magic), r"WRONGTYPE|INVALIDOBJ|ERR", "bad HLL magic")
        k_enc = ctx.k("hll:badenc")
        c.cmd("SET", k_enc, b"HYLL\x09\x00\x00\x00" + (b"\x00" * 10))
        assert_resp_error(lambda: c.cmd("PFCOUNT", k_enc), r"WRONGTYPE|INVALIDOBJ|ERR", "bad HLL encoding")

        assert c.cmd("PING") == b"PONG"


def test_cve_2026_111279_extreme_negative_rand_count(ctx: TestCtx) -> None:
    """[Dragonfly CVE-2026-111279] Extreme negative count on SRANDMEMBER/HRANDFIELD/ZRANDMEMBER rejects/caps safely without OOM."""
    with ctx.conn(timeout=4.0) as c:
        sk, hk, zk = ctx.k("cve:s"), ctx.k("cve:h"), ctx.k("cve:z")
        c.cmd("DEL", sk, hk, zk)
        c.cmd("SADD", sk, "a", "b")
        c.cmd("HSET", hk, "f1", "v1", "f2", "v2")
        c.cmd("ZADD", zk, "1", "m1", "2", "m2")

        cases = [
            ("SRANDMEMBER", sk, "-1000000000"),
            ("SRANDMEMBER", sk, "-9223372036854775808"),
            ("HRANDFIELD", hk, "-1000000000"),
            ("HRANDFIELD", hk, "-1000000000", "WITHVALUES"),
            ("ZRANDMEMBER", zk, "-1000000000"),
        ]
        for cmd in cases:
            t0 = time.monotonic()
            res = c.cmd_allow_err(*cmd)
            dt = time.monotonic() - t0
            assert dt < 2.0, f"{cmd} took {dt:.2f}s (potential OOM/DoS)"
            if not isinstance(res, RespError):
                # If capped instead of returning error, it must be a modest bounded reply.
                assert isinstance(res, list) and len(res) <= 1_000_000, (
                    f"{cmd} returned unbounded result of len={len(res) if isinstance(res, list) else type(res)}"
                )
        assert c.cmd("PING") == b"PONG"


def test_lua_dag_table_return_bomb(ctx: TestCtx) -> None:
    """[Solen / Dragonfly Lua Bombs] 30-level DAG table return bomb (2^30 logical nodes) must fail safely without OOM or hang."""
    script = "local t = {1}; for i = 1, 30 do t = {t, t} end; return t"
    with ctx.conn(timeout=4.0) as c:
        t0 = time.monotonic()
        assert_resp_error(lambda: c.cmd("EVAL", script, "0"), label="30-level DAG Lua return bomb")
        assert (time.monotonic() - t0) < 2.5, "DAG Lua bomb took too long to reject"
        assert c.cmd("PING") == b"PONG"


def test_lua_memory_oom_bomb_and_unpack_bounds(ctx: TestCtx) -> None:
    """[Solen / Dragonfly Lua Bombs] 1 MiB x 10k table OOM bomb, extreme i64 unpack bounds, and math.huge return are handled safely."""
    with ctx.conn(timeout=5.0) as c:
        # 1. 1 MiB x 10,000 (~10 GiB) Lua allocation bomb
        oom_script = (
            'local s = string.rep("x", 1048576); '
            'local t = {}; '
            'for i = 1, 10000 do t[i] = s .. tostring(i) end; '
            'return #t'
        )
        t0 = time.monotonic()
        assert_resp_error(lambda: c.cmd("EVAL", oom_script, "0"), label="Lua 1MiB x 10k OOM bomb")
        assert (time.monotonic() - t0) < 4.0, "Lua OOM bomb took too long"

        # 2. unpack extreme i64 bounds
        assert_resp_error(
            lambda: c.cmd("EVAL", "return unpack({1, 2, 3}, 1, 9223372036854775807)", "0"),
            label="Lua unpack +i64 max",
        )
        assert_resp_error(
            lambda: c.cmd("EVAL", "return unpack({1, 2, 3}, -9223372036854775808, 1)", "0"),
            label="Lua unpack -i64 min",
        )

        # 3. math.huge / -math.huge must never crash or corrupt RESP framing
        for expr in ("return math.huge", "return -math.huge"):
            _ = c.cmd_allow_err("EVAL", expr, "0")
            assert c.cmd("PING") == b"PONG", f"framing corrupted after {expr}"


def test_lua_eval_ro_denies_write_and_admin_commands(ctx: TestCtx) -> None:
    """[Valkey / Dragonfly Lua Security] EVAL_RO denies SET, FLUSHALL, CONFIG SET, and SUBSCRIBE cleanly."""
    with ctx.conn() as c:
        k = ctx.k("sec:evalro")
        c.cmd("DEL", k)
        for script, label in [
            ("return redis.call('SET', KEYS[1], 'pwn')", "EVAL_RO SET"),
            ("return redis.call('FLUSHALL')", "EVAL_RO FLUSHALL"),
            ("return redis.call('CONFIG', 'SET', 'maxmemory-policy', 'noeviction')", "EVAL_RO CONFIG SET"),
            ("return redis.call('SUBSCRIBE', 'sec:ch')", "EVAL_RO SUBSCRIBE"),
        ]:
            assert_resp_error(lambda s=script: c.cmd("EVAL_RO", s, "1", k), label=label)
        assert c.cmd("GET", k) is None, "EVAL_RO leaked write side effect"

        # SUBSCRIBE must also be disallowed inside regular EVAL (must not hijack conn into pubsub).
        assert_resp_error(
            lambda: c.cmd("EVAL", "return redis.call('SUBSCRIBE', 'sec:ch')", "0"),
            label="EVAL SUBSCRIBE",
        )
        assert c.cmd("PING") == b"PONG"


def test_maxmemory_noeviction_strict_oom(ctx: TestCtx) -> None:
    """[Solen / Dragonfly maxmemory] Strict --maxmemory under noeviction rejects oversized single SET and steady growth with -OOM."""
    bin_path = ctx.require_bin("needs --maxmemory server")
    # Use 64 KiB budget per core so both 1C and 4C have a deterministic tight cap.
    budget = 65536 * ctx.cores
    with SolenServer(
        bin_path,
        cores=ctx.cores,
        extra_args=["--maxmemory", str(budget), "--eviction", "noeviction"],
    ) as srv:
        with RawRespClient(srv.host, srv.port, timeout=3.0) as c:
            # 1. Single SET larger than total maxmemory must NOT bypass enforcement.
            big_val = b"Z" * (budget * 2)
            assert_resp_error(
                lambda: c.cmd("SET", "oom:giant", big_val),
                r"OOM",
                "single giant SET must hit -OOM",
            )
            assert c.cmd("GET", "oom:giant") is None

            # 2. Steady writes must hit -OOM without silently bypassing cap.
            chunk = b"X" * 4096
            stored: List[str] = []
            hit_oom = False
            for i in range(64 * ctx.cores):
                key = f"oom:k:{i}"
                res = c.cmd_allow_err("SET", key, chunk)
                if isinstance(res, RespError):
                    assert "oom" in str(res).lower(), f"expected OOM error, got {res}"
                    hit_oom = True
                    break
                stored.append(key)
            assert hit_oom, f"wrote {len(stored)} x 4KiB keys under maxmemory={budget} without hitting -OOM"

            # 3. Reads still work under OOM; DEL frees memory so writes succeed again.
            assert stored, "expected at least one small key to succeed before OOM"
            assert c.cmd("GET", stored[0]) == chunk
            c.cmd("DEL", *stored)
            assert _is_ok(c.cmd("SET", "oom:recovered", "ok"))
            assert c.cmd("GET", "oom:recovered") == b"ok"


def test_max_conn_read_buf_oversized_frame_no_spin(ctx: TestCtx) -> None:
    """[Solen MAX_CONN_READ_BUF] Incomplete 17 MiB bulk frame (>16 MiB cap) closes/errors cleanly without CPU busy-spin."""
    with ctx.conn(timeout=4.0) as bad:
        assert bad.sock is not None
        # Send header declaring a 17 MiB bulk arg (exceeding MAX_CONN_READ_BUF = 16 MiB).
        bad.sock.sendall(b"*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n$17825792\r\n")
        chunk = b"A" * 65536
        sent = 0
        closed_or_err = False
        t0 = time.monotonic()
        try:
            while sent < 17_825_792 and (time.monotonic() - t0) < 4.0:
                bad.sock.sendall(chunk)
                sent += len(chunk)
        except (socket.timeout, TimeoutError):
            closed_or_err = False
        except (BrokenPipeError, ConnectionResetError, OSError):
            closed_or_err = True

        if not closed_or_err:
            # Server may have queued an error reply and closed the socket.
            bad.sock.settimeout(2.0)
            try:
                resp = bad.sock.recv(1024)
                if resp == b"" or resp.startswith(b"-"):
                    closed_or_err = True
            except (socket.timeout, TimeoutError):
                closed_or_err = False
            except (ConnectionResetError, BrokenPipeError, OSError):
                closed_or_err = True

        assert closed_or_err, (
            f"server accepted/hung on 17 MiB frame (>MAX_CONN_READ_BUF) without closing or erroring (sent={sent})"
        )

    # Sibling connection must remain fast and unaffected (no busy-spin wedging reactor).
    t_ping = time.monotonic()
    assert_server_alive(ctx)
    assert (time.monotonic() - t_ping) < 0.5, "server sluggish after oversized frame (possible busy-spin)"


# ---------------------------------------------------------------------------
# Group 3: protocol (RESP2/RESP3 & Fuzz Regressions)
# ---------------------------------------------------------------------------

def test_resp_fuzz_zero_and_negative_array_headers(ctx: TestCtx) -> None:
    """[Garnet RespParseFuzzRegressionTests] *0, *-1, *00, and byte-by-byte fragmented frames never crash server."""
    for wire in (b"*0\r\n", b"*-1\r\n", b"*00\r\n", b"*0\r\n$4\r\nPING\r\n"):
        with ctx.conn(timeout=1.5) as c:
            c.send_raw(wire)
            try:
                _ = c.read_reply(raise_on_error=False)
            except (socket.timeout, ConnectionError, OSError):
                pass
        assert_server_alive(ctx)

    # Byte-by-byte fragmented valid command must assemble cleanly.
    with ctx.conn(timeout=3.0) as c:
        assert c.sock is not None
        frame = b"*1\r\n$4\r\nPING\r\n"
        for i in range(len(frame)):
            c.sock.sendall(frame[i : i + 1])
            time.sleep(0.002)
        assert c.read_reply() == b"PONG"


def test_resp_fuzz_dragonfly_5931_5949_malformed_and_nil_bulk(ctx: TestCtx) -> None:
    """[Dragonfly #5931/#5949 / Garnet RespParseFuzzRegressionTests] Malformed binary frames, $-1 inside MULTI, Garnet fuzz bytes, and huge lengths."""
    crash_payloads = [
        # Dragonfly #5931 exact crash bytes
        b"*0\r\n$5\r\nMULTI\r\n*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\xf4)1\r\n$4\r\nEXEC\r\n",
        # Dragonfly #5949 exact crash bytes ($-1 nil bulk arg inside MULTI)
        b"*1\r\n$5\r\nMULTI\r\n*3\r\n$3\r\nSET\r\n$1\r\na\r\n$-1\r\n1\r\n*1\r\n$4\r\nEXEC\r\n",
        # Garnet RespParseFuzzRegressionTests MakeUpperCaseAccessViolation exact vectors
        bytes([0x2A, 0x33, 0x0D, 0x0A, 0x24, 0x36, 0x0D, 0x0A, 0x6C, 0x78, 0x4A, 0x43, 0x34, 0x0D, 0xFF, 0x00, 0xFF, 0x87, 0x0D, 0x00, 0x87]),
        bytes([0x2A, 0x31, 0x0D, 0x0A, 0x24, 0x37, 0x0D, 0x0A, 0x0D, 0x32, 0x0D, 0x6B, 0x6B, 0x6B, 0x6B, 0x6B, 0x6B, 0x6B, 0x6B]),
        bytes([0x2A, 0x32, 0x0D, 0x0A, 0x24, 0x35, 0x0D, 0x0A, 0x42, 0x38, 0xFF, 0xFF, 0xFF, 0xFF, 0x01, 0xFF, 0xFF, 0x00, 0x87]),
        # Oversized array & bulk length headers (DoS / i32 overflow)
        b"*2147483647\r\n",
        b"*1\r\n$536870913\r\n",
    ]
    for payload in crash_payloads:
        with ctx.conn(timeout=1.0) as c:
            try:
                c.send_raw(payload)
                _ = c.read_reply(raise_on_error=False)
            except (socket.timeout, ConnectionError, OSError):
                pass
        assert_server_alive(ctx)


def test_resp_inline_edge_cases_and_binary_safety(ctx: TestCtx) -> None:
    """[Valkey unit/protocol / Garnet RespParseFuzzRegressionTests] Bare LF inline commands, unbalanced quotes rejected, full 0..255 binary safety."""
    # Bare \n inline command
    with ctx.conn(timeout=2.0) as c:
        c.send_raw(b"PING\n")
        assert c.read_reply() == b"PONG"

    # Unbalanced double and single quotes in inline commands must error cleanly
    for bad_inline in (b'SET k "unclosed\r\n', b"SET k 'unclosed\r\n"):
        with ctx.conn(timeout=2.0) as c:
            c.send_raw(bad_inline)
            res = c.read_reply(raise_on_error=False)
            assert isinstance(res, RespError), f"expected error on {bad_inline!r}, got {res!r}"
        assert_server_alive(ctx)

    # Full 0x00..0xFF binary bytes in keys and values
    all_bytes = bytes(range(256))
    bin_key = _b(ctx.k("bin:")) + b"\x00\r\n\xff" + all_bytes[:32]
    with ctx.conn() as c:
        c.cmd("DEL", bin_key)
        assert _is_ok(c.cmd("SET", bin_key, all_bytes))
        assert c.cmd("GET", bin_key) == all_bytes

        hk = _b(ctx.k("binh:")) + b"\x00\x01"
        c.cmd("DEL", hk)
        c.cmd("HSET", hk, b"f\x00k\r\n", all_bytes)
        assert c.cmd("HGET", hk, b"f\x00k\r\n") == all_bytes


def test_resp3_hello_wire_types(ctx: TestCtx) -> None:
    """[Garnet RESP3 / Valkey RESP3] HELLO 3 returns % map; HGETALL returns % map (%0 when missing); ZRANGE WITHSCORES nested pairs; LPOP/RPOP count=1 array."""
    with ctx.conn() as c:
        p_h, hello = c.cmd_typed("HELLO", "3")
        assert p_h == b"%" and isinstance(hello, dict) and _as_int(hello[b"proto"]) == 3

        hk = ctx.k("r3:hash")
        hmiss = ctx.k("r3:hash:missing")
        c.cmd("DEL", hk, hmiss)
        c.cmd("HSET", hk, "a", "1", "b", "2")

        p_ha, ha = c.cmd_typed("HGETALL", hk)
        assert p_ha == b"%", f"RESP3 HGETALL must use '%' map prefix, got {p_ha!r}"
        assert ha == {b"a": b"1", b"b": b"2"}

        p_hm, hm = c.cmd_typed("HGETALL", hmiss)
        assert p_hm == b"%" and hm == {}, f"RESP3 HGETALL on missing key must return %0 map, got {(p_hm, hm)!r}"

        zk = ctx.k("r3:zset")
        c.cmd("DEL", zk)
        c.cmd("ZADD", zk, "1.5", "m1", "2.5", "m2")
        p_zr, zr = c.cmd_typed("ZRANGE", zk, "0", "-1", "WITHSCORES")
        assert p_zr == b"*" and len(zr) == 2, f"RESP3 ZRANGE WITHSCORES must return nested pairs, got {(p_zr, zr)!r}"
        assert isinstance(zr[0], list) and len(zr[0]) == 2 and zr[0][0] == b"m1" and abs(_as_float(zr[0][1]) - 1.5) < 1e-9
        assert isinstance(zr[1], list) and len(zr[1]) == 2 and zr[1][0] == b"m2" and abs(_as_float(zr[1][1]) - 2.5) < 1e-9

        lk = ctx.k("r3:list")
        c.cmd("DEL", lk)
        c.cmd("RPUSH", lk, "x", "y")
        p_lp, lp = c.cmd_typed("LPOP", lk, "1")
        assert p_lp == b"*" and lp == [b"x"], f"LPOP count=1 must return array, got {(p_lp, lp)!r}"
        p_rp, rp = c.cmd_typed("RPOP", lk, "1")
        assert p_rp == b"*" and rp == [b"y"], f"RPOP count=1 must return array, got {(p_rp, rp)!r}"


def test_garnet_edge_cases_set_xx_sinterstore_rename(ctx: TestCtx) -> None:
    """[Garnet #2323/#2324/#2366/#2394/#2399] SET NX/XX on hash/list/set, SINTERSTORE WRONGTYPE preserves dest, RENAME k k."""
    with ctx.conn() as c:
        # 1. SET NX and SET XX GET on non-string keys must NOT delete hash/list/set;
        #    SET XX without GET overwrites non-string key to string (never deletes leaving empty).
        for kind in ("hash", "list", "set"):
            k = ctx.k(f"g:non_str:{kind}")
            c.cmd("DEL", k)
            if kind == "hash":
                c.cmd("HSET", k, "f", "v")
            elif kind == "list":
                c.cmd("RPUSH", k, "a", "b")
            else:
                c.cmd("SADD", k, "m1")

            assert c.cmd("SET", k, "nxval", "NX") is None
            assert _s(c.cmd("TYPE", k)) == kind, f"SET NX altered/deleted existing {kind}"

            # SET XX GET on non-string key must return WRONGTYPE and leave collection intact!
            assert_resp_error(
                lambda key=k: c.cmd("SET", key, "xxval", "XX", "GET"),
                r"WRONGTYPE",
                f"SET XX GET on {kind}",
            )
            assert _s(c.cmd("TYPE", k)) == kind, f"failed SET XX GET deleted existing {kind}"
            if kind == "hash":
                assert c.cmd("HGET", k, "f") == b"v"
            elif kind == "list":
                assert c.cmd("LRANGE", k, "0", "-1") == [b"a", b"b"]
            else:
                assert _as_int(c.cmd("SISMEMBER", k, "m1")) == 1

            # Plain SET XX overwrites existing collection to string (must NOT leave it deleted).
            assert _is_ok(c.cmd("SET", k, "overwritten-xx", "XX"))
            assert _s(c.cmd("TYPE", k)) == "string" and c.cmd("GET", k) == b"overwritten-xx"

        # SET XX on missing key returns None without creating it.
        km = ctx.k("g:missing_xx")
        c.cmd("DEL", km)
        assert c.cmd("SET", km, "v", "XX") is None
        assert _as_int(c.cmd("EXISTS", km)) == 0

        # 2. SINTERSTORE checks WRONGTYPE on sources BEFORE deleting/overwriting dest!
        dst, str_k, set_k = ctx.k("g:dst"), ctx.k("g:str"), ctx.k("g:set")
        c.cmd("DEL", dst, str_k, set_k)
        c.cmd("SET", dst, "precious-dest")
        c.cmd("SET", str_k, "not-a-set")
        c.cmd("SADD", set_k, "a", "b")
        assert_resp_error(
            lambda: c.cmd("SINTERSTORE", dst, str_k, set_k),
            r"WRONGTYPE",
            "SINTERSTORE with string source",
        )
        assert c.cmd("GET", dst) == b"precious-dest", "SINTERSTORE deleted dest before checking WRONGTYPE!"

        # 3. RENAME k k: +OK when exists (preserving value), ERR no such key when missing.
        rk, rmiss = ctx.k("g:ren_self"), ctx.k("g:ren_missing")
        c.cmd("DEL", rk, rmiss)
        c.cmd("SET", rk, "keepme")
        assert _is_ok(c.cmd("RENAME", rk, rk))
        assert c.cmd("GET", rk) == b"keepme"
        assert_resp_error(lambda: c.cmd("RENAME", rmiss, rmiss), r"no such key", "RENAME missing missing")


def test_large_response_chunking_over_1mib(ctx: TestCtx) -> None:
    """[Garnet LargeResponseChunkingTests] 1 MiB+ responses over LRANGE, HGETALL, SMEMBERS, ZRANGE transmit completely without truncation."""
    item_count = 200
    payload_size = 6144  # 200 * 6 KiB = 1.2 MiB > 1 MiB
    with ctx.conn(timeout=15.0) as c:
        lk, hk, sk, zk = ctx.k("big:l"), ctx.k("big:h"), ctx.k("big:s"), ctx.k("big:z")
        c.cmd("DEL", lk, hk, sk, zk)

        expected_items = [f"{i:04d}:".encode("ascii") + (b"x" * (payload_size - 5)) for i in range(item_count)]

        # LRANGE
        for start in range(0, item_count, 25):
            c.cmd("RPUSH", lk, *expected_items[start : start + 25])
        got_list = c.cmd("LRANGE", lk, "0", "-1")
        assert len(got_list) == item_count and got_list == expected_items, "LRANGE >1MiB mismatch/truncated"

        # HGETALL
        for start in range(0, item_count, 25):
            args: List[Any] = []
            for idx in range(start, min(start + 25, item_count)):
                args.extend([f"f{idx:04d}", expected_items[idx]])
            c.cmd("HSET", hk, *args)
        got_hash = _to_map(c.cmd("HGETALL", hk))
        assert len(got_hash) == item_count and got_hash[b"f0199"] == expected_items[199], "HGETALL >1MiB mismatch"

        # SMEMBERS
        for start in range(0, item_count, 25):
            c.cmd("SADD", sk, *expected_items[start : start + 25])
        got_set = _to_set(c.cmd("SMEMBERS", sk))
        assert len(got_set) == item_count and expected_items[0] in got_set and expected_items[-1] in got_set

        # ZRANGE
        for start in range(0, item_count, 25):
            zargs: List[Any] = []
            for idx in range(start, min(start + 25, item_count)):
                zargs.extend([str(idx), expected_items[idx]])
            c.cmd("ZADD", zk, *zargs)
        got_z = c.cmd("ZRANGE", zk, "0", "-1")
        assert len(got_z) == item_count and got_z == expected_items, "ZRANGE >1MiB mismatch/truncated"

        assert c.cmd("PING") == b"PONG"
        c.cmd("DEL", lk, hk, sk, zk)


def test_arity_error_includes_command_name(ctx: TestCtx) -> None:
    """[Valkey unit/protocol] Arity errors must include command name: ERR wrong number of arguments for '<cmd>' command."""
    cases = [
        ("ping", ("PING", "a", "b")),
        ("get", ("GET",)),
        ("set", ("SET", "onlykey")),
        ("hset", ("HSET", "onlykey")),
        ("lpush", ("LPUSH", "onlykey")),
        ("sadd", ("SADD", "onlykey")),
        ("zadd", ("ZADD", "onlykey")),
        ("expire", ("EXPIRE", "onlykey")),
    ]
    with ctx.conn() as c:
        for expected_cmd, args in cases:
            msg = assert_resp_error(lambda a=args: c.cmd(*a), r"wrong number of arguments", f"arity {expected_cmd}")
            assert expected_cmd in msg.lower(), (
                f"arity error for {expected_cmd} missing command name: {msg!r}"
            )


def test_expire_overflow_rejected(ctx: TestCtx) -> None:
    """[Valkey unit/expire] Zero, negative, and overflowing EX/PX/EXPIRE/PEXPIRE timestamps rejected with invalid expire time."""
    with ctx.conn() as c:
        k = ctx.k("exp:ovf")
        c.cmd("SET", k, "orig")
        huge = "9223372036854775807"
        for args in [
            ("SET", k, "v", "EX", "0"),
            ("SET", k, "v", "EX", "-5"),
            ("SET", k, "v", "PX", "0"),
            ("SET", k, "v", "EX", huge),
            ("SET", k, "v", "PX", huge),
            ("EXPIRE", k, huge),
            ("PEXPIRE", k, huge),
        ]:
            assert_resp_error(
                lambda a=args: c.cmd(*a),
                r"invalid expire time",
                f"overflow expire {args}",
            )
        assert c.cmd("GET", k) == b"orig"
        assert _as_int(c.cmd("TTL", k)) == -1


# ---------------------------------------------------------------------------
# Group 4: collections (Hash-TTL Matrix, Lists, Sets, ZSets, Bitops)
# ---------------------------------------------------------------------------

def test_hash_ttl_hincrby_and_hincrbyfloat_preserve_live_reset_expired(ctx: TestCtx) -> None:
    """[Kvrocks hash_hfe_test.go / Valkey hashexpire.tcl] HINCRBY/HINCRBYFLOAT preserve live field TTL and treat expired fields as fresh (TTL=-1)."""
    with ctx.conn() as c:
        k = ctx.k("hfe:incr")
        c.cmd("DEL", k)
        c.cmd("HSET", k, "persist", "10", "live", "20", "exp", "30", "livef", "1.5", "expf", "9.5")
        assert c.cmd("HEXPIRE", k, "300", "FIELDS", "2", "live", "livef") == [1, 1]
        assert c.cmd("HPEXPIRE", k, "120", "FIELDS", "2", "exp", "expf") == [1, 1]
        time.sleep(0.22)

        # HINCRBY on live field preserves TTL; on expired field starts from 0 with no TTL.
        assert _as_int(c.cmd("HINCRBY", k, "live", "5")) == 25
        assert c.cmd("HPTTL", k, "FIELDS", "1", "live")[0] > 100_000
        assert _as_int(c.cmd("HINCRBY", k, "exp", "7")) == 7
        assert c.cmd("HPTTL", k, "FIELDS", "1", "exp") == [-1]

        # HINCRBYFLOAT on live field preserves TTL; on expired field starts from 0 with no TTL.
        assert abs(_as_float(c.cmd("HINCRBYFLOAT", k, "livef", "2.25")) - 3.75) < 1e-6
        assert c.cmd("HPTTL", k, "FIELDS", "1", "livef")[0] > 100_000
        assert abs(_as_float(c.cmd("HINCRBYFLOAT", k, "expf", "4.5")) - 4.5) < 1e-6
        assert c.cmd("HPTTL", k, "FIELDS", "1", "expf") == [-1]


def test_hash_ttl_hset_hmset_hsetnx_clear_and_overwrite_expired(ctx: TestCtx) -> None:
    """[Kvrocks hash_hfe_test.go] HSET clears field TTL & returns 1 on expired field; HMSET clears TTL; HSETNX writes over expired fields."""
    with ctx.conn() as c:
        k = ctx.k("hfe:writes")
        c.cmd("DEL", k)
        c.cmd("HSET", k, "live1", "a", "live2", "b", "exp1", "c", "exp2", "d")
        assert c.cmd("HEXPIRE", k, "300", "FIELDS", "2", "live1", "live2") == [1, 1]
        assert c.cmd("HPEXPIRE", k, "120", "FIELDS", "2", "exp1", "exp2") == [1, 1]
        time.sleep(0.22)

        # HSET on live1 returns 0 (existing) and clears TTL; on exp1 returns 1 (expired = new) with TTL -1.
        added = _as_int(c.cmd("HSET", k, "live1", "a2", "exp1", "c2"))
        assert added == 1, f"expected HSET to count only expired field as new (1), got {added}"
        assert c.cmd("HTTL", k, "FIELDS", "2", "live1", "exp1") == [-1, -1]

        # HMSET clears TTL on live2.
        assert _is_ok(c.cmd("HMSET", k, "live2", "b2"))
        assert c.cmd("HTTL", k, "FIELDS", "1", "live2") == [-1]

        # HSETNX fails on live/persistent field, succeeds on expired field exp2.
        assert _as_int(c.cmd("HSETNX", k, "live1", "nope")) == 0
        assert _as_int(c.cmd("HSETNX", k, "exp2", "revived")) == 1
        assert c.cmd("HGET", k, "exp2") == b"revived"
        assert c.cmd("HTTL", k, "FIELDS", "1", "exp2") == [-1]


def test_hash_ttl_hexpire_flags_zero_and_hpersist(ctx: TestCtx) -> None:
    """[Kvrocks hash_hfe_test.go / Valkey hashexpire.tcl] HEXPIRE 0 returns 2 & deletes; NX/XX/GT/LT flags; HPERSIST/HTTL/HPTTL matrix."""
    with ctx.conn() as c:
        k = ctx.k("hfe:flags")
        c.cmd("DEL", k)
        c.cmd("HSET", k, "p", "1", "t", "2", "z", "3")
        assert c.cmd("HEXPIRE", k, "100", "FIELDS", "1", "t") == [1]

        # NX: sets only on persistent field 'p', skips 't' (returns 0), missing 'm' returns -2.
        assert c.cmd("HEXPIRE", k, "200", "NX", "FIELDS", "3", "p", "t", "m") == [1, 0, -2]
        assert c.cmd("HPERSIST", k, "FIELDS", "1", "p") == [1]

        # XX: sets only on field with existing TTL ('t'), skips persistent 'p'.
        assert c.cmd("HEXPIRE", k, "150", "XX", "FIELDS", "2", "p", "t") == [0, 1]

        # GT: updates only when new TTL > current (~150s).
        assert c.cmd("HEXPIRE", k, "50", "GT", "FIELDS", "2", "p", "t") == [0, 0]
        assert c.cmd("HEXPIRE", k, "300", "GT", "FIELDS", "1", "t") == [1]

        # LT: updates only when new TTL < current (~300s) — persistent has infinite TTL so LT sets it!
        assert c.cmd("HEXPIRE", k, "500", "LT", "FIELDS", "1", "t") == [0]
        assert c.cmd("HEXPIRE", k, "60", "LT", "FIELDS", "2", "p", "t") == [1, 1]

        # HEXPIRE 0 deletes field immediately and returns 2!
        assert c.cmd("HEXPIRE", k, "0", "FIELDS", "2", "z", "missing") == [2, -2]
        assert c.cmd("HGET", k, "z") is None

        # HPERSIST matrix
        assert c.cmd("HPERSIST", k, "FIELDS", "3", "p", "t", "missing") == [1, 1, -2]
        assert c.cmd("HPERSIST", k, "FIELDS", "1", "p") == [-1]
        assert c.cmd("HTTL", k, "FIELDS", "2", "p", "missing") == [-1, -2]


def test_hash_ttl_hsetex_hgetex_hgetdel_and_last_field_expiry(ctx: TestCtx) -> None:
    """[Valkey hashexpire.tcl / Kvrocks hash_hsetex_hgetex_test.go] HSETEX, HGETEX, HGETDEL, and last-field expiry deletes empty hash key."""
    with ctx.conn() as c:
        k = ctx.k("hfe:ex")
        c.cmd("DEL", k)
        assert _as_int(c.cmd("HSETEX", k, "EX", "120", "FIELDS", "2", "f1", "v1", "f2", "v2")) == 1
        assert c.cmd("HTTL", k, "FIELDS", "1", "f1")[0] > 0

        # FNX fails when any field already exists.
        assert _as_int(c.cmd("HSETEX", k, "FNX", "EX", "120", "FIELDS", "2", "f1", "x", "f3", "v3")) == 0
        assert c.cmd("HGET", k, "f3") is None

        # HGETEX reads & updates TTL / PERSIST.
        assert c.cmd("HGETEX", k, "PERSIST", "FIELDS", "1", "f1") == [b"v1"]
        assert c.cmd("HTTL", k, "FIELDS", "1", "f1") == [-1]
        assert c.cmd("HGETEX", k, "EX", "60", "FIELDS", "1", "f1") == [b"v1"]
        assert c.cmd("HTTL", k, "FIELDS", "1", "f1")[0] > 0

        # HGETDEL atomically reads and deletes fields.
        assert c.cmd("HGETDEL", k, "FIELDS", "2", "f1", "missing") == [b"v1", None]
        assert c.cmd("HGET", k, "f1") is None

        # Last-field expiry removes the empty hash key completely (EXISTS -> 0).
        klast = ctx.k("hfe:last")
        c.cmd("DEL", klast)
        c.cmd("HSET", klast, "only", "val")
        assert c.cmd("HPEXPIRE", klast, "120", "FIELDS", "1", "only") == [1]
        time.sleep(0.24)
        assert _as_int(c.cmd("EXISTS", klast)) == 0, "empty hash key was not removed after last field expired"
        assert _as_int(c.cmd("HLEN", klast)) == 0


def test_list_lpos_rank_count_maxlen(ctx: TestCtx) -> None:
    """[Valkey unit/type/list] LPOS supports RANK (pos/neg), COUNT (0 and N), and MAXLEN."""
    with ctx.conn() as c:
        k = ctx.k("list:lpos")
        c.cmd("DEL", k)
        c.cmd("RPUSH", k, "a", "b", "c", "1", "2", "3", "c", "c")
        assert _as_int(c.cmd("LPOS", k, "c")) == 2
        assert _as_int(c.cmd("LPOS", k, "c", "RANK", "2")) == 6
        assert _as_int(c.cmd("LPOS", k, "c", "RANK", "-1")) == 7
        assert _as_int(c.cmd("LPOS", k, "c", "RANK", "-2")) == 6
        assert c.cmd("LPOS", k, "c", "COUNT", "0") == [2, 6, 7]
        assert c.cmd("LPOS", k, "c", "COUNT", "2") == [2, 6]
        assert c.cmd("LPOS", k, "c", "RANK", "-1", "COUNT", "2") == [7, 6]
        assert c.cmd("LPOS", k, "c", "MAXLEN", "2") is None
        assert c.cmd("LPOS", k, "c", "COUNT", "0", "MAXLEN", "4") == [2]
        assert c.cmd("LPOS", k, "nope") is None
        assert c.cmd("LPOS", k, "nope", "COUNT", "2") == []


def test_set_smismember_sintercard_and_store_ops(ctx: TestCtx) -> None:
    """[Valkey unit/type/set] SMISMEMBER, SINTERCARD LIMIT, SINTERSTORE/SUNIONSTORE/SDIFFSTORE (incl. empty-result dest deletion)."""
    with ctx.conn() as c:
        s1, s2, s3 = ctx.k("set:1"), ctx.k("set:2"), ctx.k("set:3")
        dst = ctx.k("set:dst")
        c.cmd("DEL", s1, s2, s3, dst)
        c.cmd("SADD", s1, "a", "b", "c", "d")
        c.cmd("SADD", s2, "b", "c", "d", "e")
        c.cmd("SADD", s3, "x", "y")

        assert c.cmd("SMISMEMBER", s1, "a", "x", "d", "a") == [1, 0, 1, 1]
        assert c.cmd("SMISMEMBER", ctx.k("set:missing"), "a", "b") == [0, 0]

        assert _as_int(c.cmd("SINTERCARD", "2", s1, s2)) == 3
        assert _as_int(c.cmd("SINTERCARD", "2", s1, s2, "LIMIT", "1")) == 1
        assert _as_int(c.cmd("SINTERCARD", "2", s1, s2, "LIMIT", "0")) == 3

        assert _as_int(c.cmd("SINTERSTORE", dst, s1, s2)) == 3
        assert _to_set(c.cmd("SMEMBERS", dst)) == {b"b", b"c", b"d"}
        # Disjoint intersection must delete existing dest key.
        assert _as_int(c.cmd("SINTERSTORE", dst, s1, s3)) == 0
        assert _as_int(c.cmd("EXISTS", dst)) == 0

        assert _as_int(c.cmd("SUNIONSTORE", dst, s1, s3)) == 6
        assert _as_int(c.cmd("SDIFFSTORE", dst, s1, s2)) == 1
        assert _to_set(c.cmd("SMEMBERS", dst)) == {b"a"}


def test_zset_zrange_byscore_bylex_rev_limit_and_compat_cmds(ctx: TestCtx) -> None:
    """[Valkey unit/type/zset] ZRANGE BYSCORE/BYLEX/REV/LIMIT, ZREVRANGEBYSCORE, ZREVRANK, ZMSCORE, ZLEXCOUNT, ZREMRANGEBYLEX."""
    with ctx.conn() as c:
        zs = ctx.k("z:score")
        c.cmd("DEL", zs)
        c.cmd("ZADD", zs, "1", "a", "2", "b", "3", "c", "4", "d", "5", "e")

        assert c.cmd("ZRANGE", zs, "(1", "4", "BYSCORE") == [b"b", b"c", b"d"]
        assert c.cmd("ZRANGE", zs, "4", "(1", "BYSCORE", "REV", "LIMIT", "1", "2") == [b"c", b"b"]
        assert c.cmd("ZREVRANGEBYSCORE", zs, "4", "(1", "LIMIT", "0", "2") == [b"d", b"c"]
        assert _as_int(c.cmd("ZREVRANK", zs, "e")) == 0
        assert _as_int(c.cmd("ZREVRANK", zs, "a")) == 4
        ms = c.cmd("ZMSCORE", zs, "a", "nope", "e")
        assert abs(_as_float(ms[0]) - 1.0) < 1e-9 and ms[1] is None and abs(_as_float(ms[2]) - 5.0) < 1e-9

        zl = ctx.k("z:lex")
        c.cmd("DEL", zl)
        c.cmd("ZADD", zl, "0", "alpha", "0", "beta", "0", "gamma", "0", "delta", "0", "epsilon")
        assert c.cmd("ZRANGE", zl, "[beta", "(gamma", "BYLEX") == [b"beta", b"delta", b"epsilon"]
        assert c.cmd("ZRANGE", zl, "(gamma", "[beta", "BYLEX", "REV", "LIMIT", "0", "2") == [b"epsilon", b"delta"]
        assert _as_int(c.cmd("ZLEXCOUNT", zl, "[beta", "[epsilon")) == 3
        assert _as_int(c.cmd("ZREMRANGEBYLEX", zl, "[delta", "[epsilon")) == 2
        assert c.cmd("ZRANGE", zl, "0", "-1") == [b"alpha", b"beta", b"gamma"]


def test_zset_algebra_weights_aggregate_and_zmpop(ctx: TestCtx) -> None:
    """[Valkey unit/type/zset] ZUNION/ZINTER/ZDIFF (+STORE) with WEIGHTS & AGGREGATE SUM/MIN/MAX, plus ZMPOP."""
    with ctx.conn() as c:
        z1, z2 = ctx.k("za:1"), ctx.k("za:2")
        dst = ctx.k("za:dst")
        c.cmd("DEL", z1, z2, dst)
        c.cmd("ZADD", z1, "1", "a", "2", "b", "3", "c")
        c.cmd("ZADD", z2, "10", "b", "20", "c", "30", "d")

        # ZUNION with WEIGHTS 2 3 AGGREGATE SUM: a=2, b=4+30=34, c=6+60=66, d=90
        u = c.cmd("ZUNION", "2", z1, z2, "WEIGHTS", "2", "3", "AGGREGATE", "SUM", "WITHSCORES")
        u_map = {u[i]: _as_float(u[i + 1]) for i in range(0, len(u), 2)}
        assert u_map == {b"a": 2.0, b"b": 34.0, b"c": 66.0, b"d": 90.0}, f"unexpected ZUNION: {u_map!r}"

        assert _as_int(c.cmd("ZUNIONSTORE", dst, "2", z1, z2, "WEIGHTS", "2", "3", "AGGREGATE", "MIN")) == 4
        assert abs(_as_float(c.cmd("ZSCORE", dst, "b")) - 4.0) < 1e-9

        # ZINTER AGGREGATE MAX: b=max(2,10)=10, c=max(3,20)=20
        inter = c.cmd("ZINTER", "2", z1, z2, "AGGREGATE", "MAX", "WITHSCORES")
        i_map = {inter[i]: _as_float(inter[i + 1]) for i in range(0, len(inter), 2)}
        assert i_map == {b"b": 10.0, b"c": 20.0}, f"unexpected ZINTER: {i_map!r}"
        assert _as_int(c.cmd("ZINTERSTORE", dst, "2", z1, z2, "AGGREGATE", "MIN")) == 2
        assert abs(_as_float(c.cmd("ZSCORE", dst, "c")) - 3.0) < 1e-9

        # ZDIFF / ZDIFFSTORE
        assert c.cmd("ZDIFF", "2", z1, z2) == [b"a"]
        assert _as_int(c.cmd("ZDIFFSTORE", dst, "2", z1, z2)) == 1
        assert c.cmd("ZRANGE", dst, "0", "-1") == [b"a"]

        # ZMPOP skips empty first key, pops MIN COUNT 2 from z1
        zempty = ctx.k("za:empty")
        c.cmd("DEL", zempty)
        popped = c.cmd("ZMPOP", "2", zempty, z1, "MIN", "COUNT", "2")
        assert popped[0] == _b(z1) and len(popped[1]) == 2
        assert popped[1][0][0] == b"a" and popped[1][1][0] == b"b"
        assert c.cmd("ZRANGE", z1, "0", "-1") == [b"c"]


def test_bitops_bitcount_single_start_and_bit_unit(ctx: TestCtx) -> None:
    """[Valkey unit/bitops] BITCOUNT full, single-start index, byte range, and BIT unit (pos & neg indices)."""
    with ctx.conn() as c:
        k = ctx.k("bit:cnt")
        s = b"foobar"
        c.cmd("SET", k, s)

        assert _as_int(c.cmd("BITCOUNT", k)) == _popcount(s)
        # Single-start form (Valkey 8.x `BITCOUNT key start`)
        assert _as_int(c.cmd("BITCOUNT", k, "0")) == _popcount(b"foobar")
        assert _as_int(c.cmd("BITCOUNT", k, "1")) == _popcount(b"oobar")
        assert _as_int(c.cmd("BITCOUNT", k, "-1")) == _popcount(b"r")
        assert _as_int(c.cmd("BITCOUNT", k, "-2")) == _popcount(b"ar")
        assert _as_int(c.cmd("BITCOUNT", k, "1000")) == 0
        # Byte & BIT range forms
        assert _as_int(c.cmd("BITCOUNT", k, "1", "-2")) == _popcount(b"ooba")
        assert _as_int(c.cmd("BITCOUNT", k, "10", "14", "BIT")) == _popcount_bit_range(s, 10, 14)
        assert _as_int(c.cmd("BITCOUNT", k, "3", "-19", "BIT")) == _popcount_bit_range(s, 3, -19)
        assert _as_int(c.cmd("BITCOUNT", k, "-8", "-1", "BIT")) == _popcount(b"r")


def test_bitops_bitpos_edge_cases(ctx: TestCtx) -> None:
    """[Valkey unit/bitops] BITPOS 2-arg, missing/empty key, all-1s bit=0 returning len*8 vs explicit end returning -1, BIT unit."""
    with ctx.conn() as c:
        k_miss = ctx.k("bit:miss")
        k_empty = ctx.k("bit:empty")
        k_ones = ctx.k("bit:ones")
        k_mix = ctx.k("bit:mix")
        c.cmd("DEL", k_miss, k_empty, k_ones, k_mix)
        c.cmd("SET", k_empty, b"")
        c.cmd("SET", k_ones, b"\xff\xff")
        c.cmd("SET", k_mix, b"\x00\x0f\x00")

        # Missing key: bit=0 -> 0, bit=1 -> -1
        assert _as_int(c.cmd("BITPOS", k_miss, "0")) == 0
        assert _as_int(c.cmd("BITPOS", k_miss, "1")) == -1
        # Empty string key: bit=0 -> -1, bit=1 -> -1
        assert _as_int(c.cmd("BITPOS", k_empty, "0")) == -1
        assert _as_int(c.cmd("BITPOS", k_empty, "1")) == -1

        # All-1s: without explicit end, bit=0 returns len*8 (16); with explicit end, returns -1!
        assert _as_int(c.cmd("BITPOS", k_ones, "0")) == 16
        assert _as_int(c.cmd("BITPOS", k_ones, "0", "0", "1")) == -1
        assert _as_int(c.cmd("BITPOS", k_ones, "1")) == 0

        # Mixed bytes & BIT unit
        assert _as_int(c.cmd("BITPOS", k_mix, "1")) == 12
        assert _as_int(c.cmd("BITPOS", k_mix, "1", "8", "15", "BIT")) == 12
        assert _as_int(c.cmd("BITPOS", k_mix, "1", "0", "7", "BIT")) == -1


# ---------------------------------------------------------------------------
# Group 5: transactions (MULTI/EXEC/WATCH Invariants)
# ---------------------------------------------------------------------------

def test_multi_queue_unknown_cmd_execabort_and_state_cleanup(ctx: TestCtx) -> None:
    """[Valkey unit/multi / Dragonfly #8274/#8275] Unknown command during MULTI aborts EXEC with -EXECABORT and resets MULTI state cleanly."""
    with ctx.conn() as c:
        k1, k2 = ctx.k("tx:unk:1"), ctx.k("tx:unk:2")
        c.cmd("DEL", k1, k2)

        assert _is_ok(c.cmd("MULTI"))
        assert _s(c.cmd("SET", k1, "v1")).upper() == "QUEUED"
        assert_resp_error(lambda: c.cmd("TOTALLY_UNKNOWN_CMD_XYZ"), r"unknown command", "unknown cmd in MULTI")
        assert _s(c.cmd("SET", k2, "v2")).upper() == "QUEUED"
        assert_resp_error(lambda: c.cmd("EXEC"), r"EXECABORT", "EXEC after unknown cmd must EXECABORT")

        assert c.cmd("GET", k1) is None and c.cmd("GET", k2) is None

        # Connection MULTI state MUST be clean for subsequent WATCH + MULTI + EXEC!
        assert _is_ok(c.cmd("WATCH", k1))
        assert _is_ok(c.cmd("MULTI"))
        assert _s(c.cmd("SET", k1, "clean-after")).upper() == "QUEUED"
        res = c.cmd("EXEC")
        assert isinstance(res, list) and len(res) == 1 and _is_ok(res[0])
        assert c.cmd("GET", k1) == b"clean-after"


def test_multi_queue_arity_error_and_rejected_exec_cleanup(ctx: TestCtx) -> None:
    """[Dragonfly multi_test.cc] Arity error inside MULTI causes EXECABORT; bad EXEC arity discards MULTI state."""
    with ctx.conn() as c:
        k1, k2 = ctx.k("tx:arity:1"), ctx.k("tx:arity:2")
        c.cmd("DEL", k1, k2)

        assert _is_ok(c.cmd("MULTI"))
        assert _s(c.cmd("SET", k1, "v1")).upper() == "QUEUED"
        assert_resp_error(lambda: c.cmd("SET", k1), r"wrong number of arguments", "arity err inside MULTI")
        assert _s(c.cmd("SET", k2, "v2")).upper() == "QUEUED"
        assert_resp_error(lambda: c.cmd("EXEC"), r"EXECABORT", "EXEC after arity err")
        assert c.cmd("GET", k1) is None and c.cmd("GET", k2) is None

        # Rejected EXEC (wrong arity) must still exit MULTI mode cleanly.
        assert _is_ok(c.cmd("MULTI"))
        assert _s(c.cmd("SET", k1, "discarded")).upper() == "QUEUED"
        assert_resp_error(lambda: c.cmd("EXEC", "extra_arg"), r"EXECABORT|wrong number", "EXEC with extra arg")
        assert_resp_error(lambda: c.cmd("EXEC"), r"EXEC without MULTI", "subsequent EXEC must report not in MULTI")
        assert c.cmd("GET", k1) is None

        # New MULTI works immediately.
        assert _is_ok(c.cmd("MULTI"))
        assert _s(c.cmd("SET", k1, "recovered")).upper() == "QUEUED"
        res = c.cmd("EXEC")
        assert isinstance(res, list) and len(res) == 1 and _is_ok(res[0])
        assert c.cmd("GET", k1) == b"recovered"


def test_watch_detects_set_setrange_del_flushdb(ctx: TestCtx) -> None:
    """[Garnet #2445/#1369/#2495 / Valkey unit/multi] WATCH detects concurrent SET, SETRANGE, DEL, and FLUSHDB."""
    with ctx.conn() as c1, ctx.conn() as c2:
        k = ctx.k("w:mut")
        out = ctx.k("w:out")

        mutations: List[Tuple[str, Callable[[], Any]]] = [
            ("SET", lambda: c2.cmd("SET", k, "changed")),
            ("SETRANGE", lambda: c2.cmd("SETRANGE", k, "0", "X")),
            ("DEL", lambda: c2.cmd("DEL", k)),
            ("FLUSHDB", lambda: c2.cmd("FLUSHDB")),
        ]
        for label, mutate in mutations:
            c2.cmd("DEL", out)
            c2.cmd("SET", k, "initial")
            assert _is_ok(c1.cmd("WATCH", k))
            mutate()
            assert _is_ok(c1.cmd("MULTI"))
            assert _s(c1.cmd("SET", out, label)).upper() == "QUEUED"
            res = c1.cmd("EXEC")
            assert res is None, f"WATCH failed to abort EXEC after concurrent {label}: got {res!r}"
            assert c2.cmd("GET", out) is None, f"aborted tx wrote output after {label}"


def test_watch_detects_key_expiry(ctx: TestCtx) -> None:
    """[Valkey unit/multi / Garnet Watch] WATCH detects watched key expiration before EXEC."""
    with ctx.conn() as c1, ctx.conn() as c2:
        k = ctx.k("w:exp")
        out = ctx.k("w:exp:out")
        c2.cmd("DEL", k, out)
        c2.cmd("SET", k, "ephemeral", "PX", "140")
        assert _is_ok(c1.cmd("WATCH", k))
        time.sleep(0.26)
        # Touch via sibling GET to guarantee lazy expiry triggers even if active-expire interval is coarser.
        assert c2.cmd("GET", k) is None
        assert _is_ok(c1.cmd("MULTI"))
        assert _s(c1.cmd("SET", out, "should_not_commit")).upper() == "QUEUED"
        res = c1.cmd("EXEC")
        assert res is None, f"WATCH did not abort after watched key expired: got {res!r}"
        assert c2.cmd("GET", out) is None


def test_watch_noop_set_nx_does_not_abort_and_unwatch(ctx: TestCtx) -> None:
    """[Garnet TransactionTests.cs #2445] Failed SET NX does not spuriously abort WATCH or hide later mutations; UNWATCH clears watches."""
    with ctx.conn() as c1, ctx.conn() as c2:
        k = ctx.k("w:noop")
        out = ctx.k("w:noop:out")
        c2.cmd("DEL", k, out)
        c2.cmd("SET", k, "1")

        # 1. Failed SET NX (returns None) must NOT abort WATCH.
        assert _is_ok(c1.cmd("WATCH", k))
        assert c2.cmd("SET", k, "2", "NX") is None
        assert _is_ok(c1.cmd("MULTI"))
        assert _s(c1.cmd("SET", out, "committed")).upper() == "QUEUED"
        res = c1.cmd("EXEC")
        assert isinstance(res, list) and len(res) == 1 and _is_ok(res[0]), (
            f"failed SET NX spuriously aborted WATCH: got {res!r}"
        )
        assert c2.cmd("GET", out) == b"committed"

        # 2. Failed SET NX followed by real INCR MUST still abort WATCH.
        assert _is_ok(c1.cmd("WATCH", k))
        assert c2.cmd("SET", k, "3", "NX") is None
        assert _as_int(c2.cmd("INCR", k)) == 2
        assert _is_ok(c1.cmd("MULTI"))
        assert _s(c1.cmd("SET", out, "should_abort")).upper() == "QUEUED"
        assert c1.cmd("EXEC") is None
        assert c2.cmd("GET", out) == b"committed"

        # 3. UNWATCH clears previously dirtied watch so subsequent MULTI/EXEC commits.
        assert _is_ok(c1.cmd("WATCH", k))
        c2.cmd("SET", k, "mutated")
        assert _is_ok(c1.cmd("UNWATCH"))
        assert _is_ok(c1.cmd("MULTI"))
        assert _s(c1.cmd("SET", out, "after-unwatch")).upper() == "QUEUED"
        res2 = c1.cmd("EXEC")
        assert isinstance(res2, list) and len(res2) == 1 and _is_ok(res2[0])
        assert c2.cmd("GET", out) == b"after-unwatch"


def test_multi_large_queue_over_128_commands(ctx: TestCtx) -> None:
    """[Garnet LargeTxn / Solen queue limit] >128 commands (256 SETs) queued inside one MULTI/EXEC succeed without transaction queue full."""
    count = 256
    with ctx.conn(timeout=10.0) as c:
        assert _is_ok(c.cmd("MULTI"))
        q_cmds = [("SET", ctx.k(f"bigtx:{i}"), str(i)) for i in range(count)]
        q_replies = c.pipeline(q_cmds, raise_on_error=True)
        assert all(_s(r).upper() == "QUEUED" for r in q_replies), "not all 256 commands were QUEUED"
        exec_res = c.cmd("EXEC")
        assert isinstance(exec_res, list) and len(exec_res) == count and all(_is_ok(r) for r in exec_res)
        assert c.cmd("GET", ctx.k("bigtx:0")) == b"0"
        assert c.cmd("GET", ctx.k("bigtx:128")) == b"128"
        assert c.cmd("GET", ctx.k(f"bigtx:{count - 1}")) == _b(count - 1)


# ---------------------------------------------------------------------------
# Group 6: streams (Streams & Consumer Groups)
# ---------------------------------------------------------------------------

def test_stream_xadd_partial_auto_seq_and_xrange_exclusive(ctx: TestCtx) -> None:
    """[Valkey unit/type/stream / Dragonfly stream_family_test.cc] XADD <ms>-* auto-seq and XRANGE/XREVRANGE exclusive '(' bounds."""
    with ctx.conn() as c:
        s = ctx.k("st:range")
        c.cmd("DEL", s)
        assert c.cmd("XADD", s, "1000-*", "f", "a") == b"1000-0"
        assert c.cmd("XADD", s, "1000-*", "f", "b") == b"1000-1"
        assert c.cmd("XADD", s, "2000-*", "f", "c") == b"2000-0"

        xr = c.cmd("XRANGE", s, "(1000-0", "(2000-0")
        assert len(xr) == 1 and xr[0][0] == b"1000-1", f"unexpected exclusive XRANGE: {xr!r}"

        xrr = c.cmd("XREVRANGE", s, "(2000-0", "(1000-0")
        assert len(xrr) == 1 and xrr[0][0] == b"1000-1", f"unexpected exclusive XREVRANGE: {xrr!r}"

        lim = c.cmd("XRANGE", s, "1000-0", "2000-0", "COUNT", "2")
        assert [e[0] for e in lim] == [b"1000-0", b"1000-1"]


def test_stream_xtrim_minid_maxlen_approx_and_xsetid(ctx: TestCtx) -> None:
    """[Valkey unit/type/stream] XTRIM MINID, XTRIM MAXLEN ~ and =, and XSETID monotonic enforcement."""
    with ctx.conn() as c:
        s = ctx.k("st:trim")
        c.cmd("DEL", s)
        for i in range(10):
            c.cmd("XADD", s, f"{100 + i}-0", "n", str(i))

        removed = _as_int(c.cmd("XTRIM", s, "MINID", "105-0"))
        assert removed == 5 and _as_int(c.cmd("XLEN", s)) == 5
        rem_ids = [e[0] for e in c.cmd("XRANGE", s, "-", "+")]
        assert rem_ids == [b"105-0", b"106-0", b"107-0", b"108-0", b"109-0"]

        for i in range(20):
            c.cmd("XADD", s, f"{200 + i}-0", "n", str(i))
        # Approximate MAXLEN ~ must succeed without syntax error; exact MAXLEN = trims to 5.
        _ = _as_int(c.cmd("XTRIM", s, "MAXLEN", "~", "5"))
        _ = _as_int(c.cmd("XTRIM", s, "MAXLEN", "=", "5"))
        assert _as_int(c.cmd("XLEN", s)) == 5

        assert _is_ok(c.cmd("XSETID", s, "9999-0"))
        assert_resp_error(
            lambda: c.cmd("XADD", s, "5000-0", "f", "old"),
            r"equal or smaller|ERR",
            "XADD smaller than XSETID",
        )
        assert c.cmd("XADD", s, "10000-0", "f", "new") == b"10000-0"


def test_stream_xinfo_stream_groups_consumers(ctx: TestCtx) -> None:
    """[Valkey unit/type/stream-cgroups] XINFO STREAM, XINFO GROUPS, and XINFO CONSUMERS report live metadata."""
    with ctx.conn() as c:
        s = ctx.k("st:info")
        c.cmd("DEL", s)
        c.cmd("XADD", s, "10-0", "k", "v1")
        c.cmd("XADD", s, "20-0", "k", "v2")
        assert _is_ok(c.cmd("XGROUP", "CREATE", s, "grp1", "0"))
        c.cmd("XREADGROUP", "GROUP", "grp1", "alice", "COUNT", "1", "STREAMS", s, ">")

        sinfo = _to_map(c.cmd("XINFO", "STREAM", s))
        assert _as_int(sinfo[b"length"]) == 2
        assert sinfo[b"last-generated-id"] == b"20-0"
        assert _as_int(sinfo[b"groups"]) == 1

        glist = c.cmd("XINFO", "GROUPS", s)
        assert len(glist) == 1
        gmap = _to_map(glist[0])
        assert gmap[b"name"] == b"grp1"
        assert _as_int(gmap[b"consumers"]) >= 1
        assert _as_int(gmap[b"pending"]) == 1

        clist = c.cmd("XINFO", "CONSUMERS", s, "grp1")
        assert len(clist) == 1
        cmap = _to_map(clist[0])
        assert cmap[b"name"] == b"alice"
        assert _as_int(cmap[b"pending"]) == 1


def test_stream_xgroup_lifecycle_and_xreadgroup_noack_pending(ctx: TestCtx) -> None:
    """[Valkey unit/type/stream-cgroups] XGROUP CREATE/SETID/DELCONSUMER/DESTROY, XREADGROUP NOACK & pending ID replay."""
    with ctx.conn() as c:
        s = ctx.k("st:grp")
        c.cmd("DEL", s)
        assert _is_ok(c.cmd("XGROUP", "CREATE", s, "g1", "0", "MKSTREAM"))
        id1 = c.cmd("XADD", s, "100-0", "m", "one")
        id2 = c.cmd("XADD", s, "101-0", "m", "two")
        id3 = c.cmd("XADD", s, "102-0", "m", "three")

        # Read 1 entry normally (enters PEL)
        r1 = c.cmd("XREADGROUP", "GROUP", "g1", "c1", "COUNT", "1", "STREAMS", s, ">")
        assert r1[0][1][0][0] == id1

        # Replay consumer's own pending entries with specific ID "0"
        rep = c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", s, "0")
        assert len(rep[0][1]) == 1 and rep[0][1][0][0] == id1

        # Read next entry with NOACK: must NOT add to PEL
        r2 = c.cmd("XREADGROUP", "GROUP", "g1", "c1", "COUNT", "1", "NOACK", "STREAMS", s, ">")
        assert r2[0][1][0][0] == id2
        pend_summary = c.cmd("XPENDING", s, "g1")
        assert _as_int(pend_summary[0]) == 1, f"NOACK entry polluted PEL: {pend_summary!r}"

        # XGROUP SETID resets last-delivered-id back to 101-0 so '>' delivers id3
        assert _is_ok(c.cmd("XGROUP", "SETID", s, "g1", id2))
        r3 = c.cmd("XREADGROUP", "GROUP", "g1", "c2", "STREAMS", s, ">")
        assert r3[0][1][0][0] == id3

        # DELCONSUMER removes c1 and reports its 1 pending entry; DESTROY removes group
        assert _as_int(c.cmd("XGROUP", "DELCONSUMER", s, "g1", "c1")) == 1
        assert _as_int(c.cmd("XGROUP", "DESTROY", s, "g1")) == 1


def test_stream_xclaim_xautoclaim_and_xpending_range(ctx: TestCtx) -> None:
    """[Valkey unit/type/stream-cgroups] XPENDING range form, XCLAIM, and XAUTOCLAIM transfer pending entries."""
    with ctx.conn() as c:
        s = ctx.k("st:claim")
        c.cmd("DEL", s)
        id1 = c.cmd("XADD", s, "10-0", "v", "1")
        id2 = c.cmd("XADD", s, "20-0", "v", "2")
        id3 = c.cmd("XADD", s, "30-0", "v", "3")
        assert _is_ok(c.cmd("XGROUP", "CREATE", s, "g1", "0"))
        c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", s, ">")

        prange = c.cmd("XPENDING", s, "g1", "-", "+", "10")
        assert len(prange) == 3, f"expected 3 pending entries in XPENDING range, got {prange!r}"
        assert [row[0] for row in prange] == [id1, id2, id3]
        assert all(row[1] == b"c1" for row in prange)

        # XCLAIM id1 from c1 -> c2
        claimed = c.cmd("XCLAIM", s, "g1", "c2", "0", id1)
        assert len(claimed) == 1 and claimed[0][0] == id1
        c2_pend = c.cmd("XPENDING", s, "g1", "-", "+", "10", "c2")
        assert len(c2_pend) == 1 and c2_pend[0][0] == id1

        # XAUTOCLAIM transfers remaining entries to c3
        auto = c.cmd("XAUTOCLAIM", s, "g1", "c3", "0", "0-0", "COUNT", "2")
        assert isinstance(auto, list) and len(auto) >= 2
        claimed_ids = [e[0] for e in auto[1]]
        assert len(claimed_ids) == 2, f"unexpected XAUTOCLAIM result: {auto!r}"


def test_stream_xread_block_wakes_on_xadd(ctx: TestCtx) -> None:
    """[Dragonfly stream_family_test.cc / Valkey unit/type/stream] XREAD BLOCK wakes immediately when sibling XADD arrives."""
    s = ctx.k("st:block")
    with ctx.conn() as setup:
        setup.cmd("DEL", s)
        setup.cmd("XADD", s, "1-0", "init", "yes")

    result_box: Dict[str, Any] = {}

    def reader_thread() -> None:
        t0 = time.monotonic()
        try:
            with ctx.conn(timeout=6.0) as rc:
                res = rc.cmd("XREAD", "BLOCK", "3000", "STREAMS", s, "$")
                result_box["res"] = res
                result_box["dt"] = time.monotonic() - t0
        except Exception as exc:
            result_box["err"] = exc

    th = threading.Thread(target=reader_thread, daemon=True)
    th.start()
    time.sleep(0.15)
    with ctx.conn() as writer:
        new_id = writer.cmd("XADD", s, "*", "msg", "wakeup-hello")
    th.join(timeout=4.0)

    assert not th.is_alive(), "XREAD BLOCK thread hung past timeout"
    assert "err" not in result_box, f"XREAD BLOCK raised: {result_box.get('err')}"
    res = result_box["res"]
    assert res is not None and len(res) == 1 and res[0][0] == _b(s), f"unexpected XREAD BLOCK reply: {res!r}"
    entries = res[0][1]
    assert len(entries) == 1 and entries[0][0] == new_id and entries[0][1] == [b"msg", b"wakeup-hello"]
    assert result_box["dt"] < 1.5, f"XREAD BLOCK took {result_box['dt']:.2f}s (did not wake promptly)"


# ---------------------------------------------------------------------------
# Group 7: lua (Lua VM & Scripting)
# ---------------------------------------------------------------------------

def test_lua_eval_ro_and_evalsha_ro_read_ok_write_denied(ctx: TestCtx) -> None:
    """[Valkey unit/scripting] EVAL_RO & EVALSHA_RO allow reads and reject writes without mutating state."""
    with ctx.conn() as c:
        k = ctx.k("lua:ro")
        c.cmd("SET", k, "immutable")
        read_src = "return redis.call('GET', KEYS[1])"
        write_src = "return redis.call('SET', KEYS[1], 'mutated')"

        assert c.cmd("EVAL_RO", read_src, "1", k) == b"immutable"
        r_sha = c.cmd("SCRIPT", "LOAD", read_src)
        assert c.cmd("EVALSHA_RO", r_sha, "1", k) == b"immutable"

        assert_resp_error(lambda: c.cmd("EVAL_RO", write_src, "1", k), r"write|readonly|ERR", "EVAL_RO write")
        w_sha = c.cmd("SCRIPT", "LOAD", write_src)
        assert_resp_error(lambda: c.cmd("EVALSHA_RO", w_sha, "1", k), r"write|readonly|ERR", "EVALSHA_RO write")
        assert c.cmd("GET", k) == b"immutable"


def test_lua_script_show_and_pcall_error_capture(ctx: TestCtx) -> None:
    """[Valkey unit/scripting] SCRIPT SHOW returns loaded source; pcall and redis.pcall catch redis.call errors cleanly."""
    with ctx.conn() as c:
        src = "return tonumber(ARGV[1]) * 3"
        sha = c.cmd("SCRIPT", "LOAD", src)
        assert c.cmd("SCRIPT", "EXISTS", sha) == [1]
        assert c.cmd("SCRIPT", "SHOW", sha) == _b(src)
        assert _as_int(c.cmd("EVALSHA", sha, "0", "14")) == 42

        k = ctx.k("lua:pcall")
        c.cmd("SET", k, "not-a-list")
        # Standard Lua pcall wrapping redis.call error
        res = c.cmd(
            "EVAL",
            "local ok, err = pcall(redis.call, 'LPUSH', KEYS[1], 'x'); return {ok and 1 or 0, tostring(err)}",
            "1",
            k,
        )
        assert _as_int(res[0]) == 0 and "wrongtype" in _s(res[1]).lower(), f"unexpected pcall result: {res!r}"

        # redis.pcall returning error table
        res2 = c.cmd(
            "EVAL",
            "local r = redis.pcall('LPUSH', KEYS[1], 'x'); return type(r) == 'table' and r.err or 'NO_ERR'",
            "1",
            k,
        )
        assert "wrongtype" in _s(res2).lower(), f"unexpected redis.pcall result: {res2!r}"


def test_lua_cjson_bit_table_sort_and_replicate_commands(ctx: TestCtx) -> None:
    """[BullMQ / Sidekiq / Valkey unit/scripting] cjson.encode/decode, bit.*, table.sort, and redis.replicate_commands()."""
    with ctx.conn() as c:
        script = """
        local rep = redis.replicate_commands()
        local obj = cjson.decode(ARGV[1])
        local nums = obj.nums
        table.sort(nums, function(a, b) return a > b end)
        local b_and = bit.band(0xF0, 0x3C)
        local b_or  = bit.bor(0xA0, 0x05)
        local b_xor = bit.bxor(0xFF, 0x0F)
        local b_lsh = bit.lshift(1, 5)
        local b_rsh = bit.rshift(64, 3)
        return cjson.encode({
            rep = rep and 1 or 0,
            sorted = nums,
            band = b_and,
            bor = b_or,
            bxor = b_xor,
            lsh = b_lsh,
            rsh = b_rsh,
        })
        """
        raw = c.cmd("EVAL", script, "0", json.dumps({"nums": [3, 1, 4, 2]}))
        parsed = json.loads(_s(raw))
        assert parsed["rep"] == 1
        assert parsed["sorted"] == [4, 3, 2, 1]
        assert parsed["band"] == 0x30
        assert parsed["bor"] == 0xA5
        assert parsed["bxor"] == 0xF0
        assert parsed["lsh"] == 32
        assert parsed["rsh"] == 8


def test_lua_script_flush_inside_multi_exec_no_deadlock(ctx: TestCtx) -> None:
    """[Dragonfly eval_test.py] SCRIPT FLUSH inside MULTI/EXEC with surrounding EVALs completes without deadlocking."""
    with ctx.conn(timeout=5.0) as c:
        assert _is_ok(c.cmd("MULTI"))
        assert _s(c.cmd("EVAL", "return 42", "0")).upper() == "QUEUED"
        assert _s(c.cmd("SCRIPT", "FLUSH")).upper() == "QUEUED"
        assert _s(c.cmd("EVAL", "return 42", "0")).upper() == "QUEUED"
        res = c.cmd("EXEC")
        assert isinstance(res, list) and len(res) == 3, f"unexpected EXEC result: {res!r}"
        assert _as_int(res[0]) == 42 and _is_ok(res[1]) and _as_int(res[2]) == 42
        k = ctx.k("lua:after_flush")
        assert _is_ok(c.cmd("SET", k, "alive"))
        assert c.cmd("GET", k) == b"alive"


def test_lua_blpop_nonblocking_inside_eval(ctx: TestCtx) -> None:
    """[Valkey unit/scripting / BullMQ] BLPOP inside EVAL never blocks the server; pops immediately if non-empty, returns nil if empty."""
    with ctx.conn(timeout=4.0) as c:
        k_empty = ctx.k("lua:blpop:empty")
        k_full = ctx.k("lua:blpop:full")
        c.cmd("DEL", k_empty, k_full)
        c.cmd("RPUSH", k_full, "job-1")

        t0 = time.monotonic()
        res_empty = c.cmd_allow_err("EVAL", "return redis.call('BLPOP', KEYS[1], 2)", "1", k_empty)
        dt = time.monotonic() - t0
        assert dt < 0.8, f"BLPOP inside Lua blocked for {dt:.2f}s instead of non-blocking!"
        # Valkey/Redis converts BLPOP in Lua to non-blocking LPOP returning nil (or explicit error if disallowed).
        if not isinstance(res_empty, RespError):
            assert res_empty is None, f"expected nil for empty BLPOP in Lua, got {res_empty!r}"
            res_full = c.cmd("EVAL", "return redis.call('BLPOP', KEYS[1], 2)", "1", k_full)
            assert res_full == [_b(k_full), b"job-1"], f"unexpected non-empty BLPOP in Lua: {res_full!r}"


def test_lua_bullmq_style_atomic_state_transition(ctx: TestCtx) -> None:
    """[Dragonfly eval_test.py / Asynq / BullMQ] Atomic multi-structure enqueue & dequeue Lua scripts across Hash, List, and ZSet."""
    enqueue = """
    if redis.call("EXISTS", KEYS[1]) == 1 then return 0 end
    redis.call("HSET", KEYS[1], "msg", ARGV[1], "state", "pending", "ts", ARGV[3])
    redis.call("LPUSH", KEYS[2], ARGV[2])
    return 1
    """
    dequeue = """
    local id = redis.call("RPOP", KEYS[1])
    if id then
        redis.call("LPUSH", KEYS[2], id)
        local jkey = ARGV[2] .. id
        redis.call("HSET", jkey, "state", "active")
        redis.call("HDEL", jkey, "ts")
        redis.call("ZADD", KEYS[3], ARGV[1], id)
        return redis.call("HGET", jkey, "msg")
    end
    return nil
    """
    with ctx.conn() as c:
        pfx = ctx.k("job:")
        q_pend = ctx.k("q:pending")
        q_act = ctx.k("q:active")
        z_dead = ctx.k("z:deadlines")
        c.cmd("DEL", pfx + "j1", q_pend, q_act, z_dead)

        assert _as_int(c.cmd("EVAL", enqueue, "2", pfx + "j1", q_pend, "payload-1", "j1", "1000")) == 1
        assert _as_int(c.cmd("EVAL", enqueue, "2", pfx + "j1", q_pend, "dup", "j1", "1001")) == 0

        msg = c.cmd("EVAL", dequeue, "3", q_pend, q_act, z_dead, "2000", pfx)
        assert msg == b"payload-1"
        assert c.cmd("HGET", pfx + "j1", "state") == b"active"
        assert c.cmd("HGET", pfx + "j1", "ts") is None
        assert c.cmd("LRANGE", q_act, "0", "-1") == [b"j1"]
        assert abs(_as_float(c.cmd("ZSCORE", z_dead, "j1")) - 2000.0) < 1e-9


# ---------------------------------------------------------------------------
# Group 8: multicore (Shared-Nothing 4-Core Parity & Concurrency)
# ---------------------------------------------------------------------------

def test_4c_memory_usage_all_cores(ctx: TestCtx) -> None:
    """[Solen 4C Bugs] MEMORY USAGE returns >0 for every key regardless of owning worker core, and nil for missing keys."""
    with ctx.conn() as c:
        keys = [ctx.k(f"mc:mem:{i}") for i in range(40)]
        val = "M" * 256
        for k in keys:
            c.cmd("SET", k, val)
        for k in keys:
            usage = c.cmd("MEMORY", "USAGE", k)
            assert isinstance(usage, int) and usage > 0, (
                f"MEMORY USAGE returned {usage!r} for existing key {k} on {ctx.cores}C"
            )
        assert c.cmd("MEMORY", "USAGE", ctx.k("mc:mem:missing")) is None


def test_4c_pubsub_numpat_channels_numsub_cross_core(ctx: TestCtx) -> None:
    """[Solen 4C Bugs] PUBSUB CHANNELS, NUMSUB, and NUMPAT aggregate across all 4 worker cores."""
    ch_pfx = ctx.k("mc:ps:")
    channels = [f"{ch_pfx}c{i}" for i in range(4)]
    patterns = [f"{ch_pfx}pat0:*", f"{ch_pfx}pat1:*"]
    subs: List[RawRespClient] = []
    try:
        # Open 6 independent subscriber sockets so they spread across worker cores.
        for ch in channels:
            sc = ctx.conn(timeout=4.0)
            ack = sc.cmd("SUBSCRIBE", ch)
            assert ack[0] == b"subscribe" and ack[1] == _b(ch)
            subs.append(sc)
        for pat in patterns:
            sc = ctx.conn(timeout=4.0)
            ack = sc.cmd("PSUBSCRIBE", pat)
            assert ack[0] == b"psubscribe" and ack[1] == _b(pat)
            subs.append(sc)

        with ctx.conn() as ctrl:
            found_ch = _to_set(ctrl.cmd("PUBSUB", "CHANNELS", f"{ch_pfx}c*"))
            expected_ch = {_b(ch) for ch in channels}
            assert expected_ch.issubset(found_ch), (
                f"PUBSUB CHANNELS missing cross-core channels: expected {expected_ch!r}, got {found_ch!r}"
            )

            numsub = _to_map(ctrl.cmd("PUBSUB", "NUMSUB", *channels))
            for ch in channels:
                assert _as_int(numsub.get(_b(ch), 0)) >= 1, f"PUBSUB NUMSUB missed {ch}: {numsub!r}"

            numpat = _as_int(ctrl.cmd("PUBSUB", "NUMPAT"))
            assert numpat >= len(patterns), f"PUBSUB NUMPAT returned {numpat}, expected >= {len(patterns)}"

            # Verify cross-core delivery on both channel and pattern
            assert _as_int(ctrl.cmd("PUBLISH", channels[0], "hello-ch")) >= 1
            msg = subs[0].read_reply()
            assert msg == [b"message", _b(channels[0]), b"hello-ch"], f"bad channel delivery: {msg!r}"

            assert _as_int(ctrl.cmd("PUBLISH", f"{ch_pfx}pat0:event", "hello-pat")) >= 1
            pmsg = subs[4].read_reply()
            assert pmsg == [b"pmessage", _b(patterns[0]), _b(f"{ch_pfx}pat0:event"), b"hello-pat"], (
                f"bad pattern delivery: {pmsg!r}"
            )
    finally:
        for sc in subs:
            sc.close()


def test_4c_resp2_subscribed_ping(ctx: TestCtx) -> None:
    """[Solen 4C Bugs / Valkey unit/pubsub] RESP2 subscribed connection returns ['pong', ''] and ['pong', msg] for PING."""
    with ctx.conn() as c:
        ch = ctx.k("mc:subping")
        ack = c.cmd("SUBSCRIBE", ch)
        assert ack[0] == b"subscribe"
        assert c.cmd("PING") == [b"pong", b""]
        assert c.cmd("PING", "echo-me") == [b"pong", b"echo-me"]


def _run_cross_core_workload(host: str, port: int, pfx: str) -> Dict[str, Any]:
    with RawRespClient(host, port, timeout=5.0) as c:
        s1, s2, s3 = f"{pfx}:s1", f"{pfx}:s2", f"{pfx}:s3"
        dst_i, dst_u, dst_d = f"{pfx}:dst_i", f"{pfx}:dst_u", f"{pfx}:dst_d"
        c.cmd("DEL", s1, s2, s3, dst_i, dst_u, dst_d)
        c.cmd("SADD", s1, "a", "b", "c", "d", "e")
        c.cmd("SADD", s2, "c", "d", "e", "f", "g")
        c.cmd("SADD", s3, "e", "f", "h")

        sinter = sorted(_to_set(c.cmd("SINTER", s1, s2)))
        sunion = sorted(_to_set(c.cmd("SUNION", s1, s2, s3)))
        sdiff = sorted(_to_set(c.cmd("SDIFF", s1, s2)))
        ni = _as_int(c.cmd("SINTERSTORE", dst_i, s1, s2))
        inter_stored = sorted(_to_set(c.cmd("SMEMBERS", dst_i)))
        nu = _as_int(c.cmd("SUNIONSTORE", dst_u, s1, s3))
        nd = _as_int(c.cmd("SDIFFSTORE", dst_d, s1, s2))

        # Cross-core COPY
        src_k, dst_k = f"{pfx}:copy_src_alpha", f"{pfx}:copy_dst_omega"
        c.cmd("DEL", src_k, dst_k)
        c.cmd("HSET", src_k, "f1", "v1", "f2", "v2")
        cp1 = _as_int(c.cmd("COPY", src_k, dst_k))
        cp_dup = _as_int(c.cmd("COPY", src_k, dst_k))
        c.cmd("HSET", src_k, "f1", "mutated")
        dst_after = _to_map(c.cmd("HGETALL", dst_k))
        cp_rep = _as_int(c.cmd("COPY", src_k, dst_k, "REPLACE"))
        dst_replaced = _to_map(c.cmd("HGETALL", dst_k))

        # Cross-core MSETNX across 8 keys
        mkeys = [f"{pfx}:msetnx:{i}" for i in range(8)]
        c.cmd("DEL", *mkeys)
        m1 = _as_int(c.cmd("MSETNX", *[x for i, k in enumerate(mkeys[:6]) for x in (k, f"v{i}")]))
        m2 = _as_int(c.cmd("MSETNX", *[x for i, k in enumerate(mkeys[5:]) for x in (k, f"bad{i}")]))
        mvals = c.cmd("MGET", *mkeys)

        return {
            "sinter": sinter,
            "sunion": sunion,
            "sdiff": sdiff,
            "ni": ni,
            "inter_stored": inter_stored,
            "nu": nu,
            "nd": nd,
            "cp1": cp1,
            "cp_dup": cp_dup,
            "dst_after": dst_after,
            "cp_rep": cp_rep,
            "dst_replaced": dst_replaced,
            "m1": m1,
            "m2": m2,
            "mvals": mvals,
        }


def test_4c_cross_core_multi_key_ops_parity(ctx: TestCtx) -> None:
    """[Solen 4C Parity] Cross-core SINTER/SUNION/SDIFF/SINTERSTORE/COPY/MSETNX match 1-core outputs identically."""
    res_target = _run_cross_core_workload(ctx.host, ctx.port, ctx.k("mc:parity"))
    assert res_target["sinter"] == [b"c", b"d", b"e"]
    assert res_target["sunion"] == [b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h"]
    assert res_target["sdiff"] == [b"a", b"b"]
    assert res_target["ni"] == 3 and res_target["inter_stored"] == [b"c", b"d", b"e"]
    assert res_target["nu"] == 7 and res_target["nd"] == 2
    assert res_target["cp1"] == 1 and res_target["cp_dup"] == 0 and res_target["cp_rep"] == 1
    assert res_target["dst_after"] == {b"f1": b"v1", b"f2": b"v2"}
    assert res_target["dst_replaced"] == {b"f1": b"mutated", b"f2": b"v2"}
    assert res_target["m1"] == 1 and res_target["m2"] == 0
    assert res_target["mvals"] == [b"v0", b"v1", b"v2", b"v3", b"v4", b"v5", None, None]

    # When --bin is available, compare directly against a fresh --cores 1 instance.
    if ctx.bin_path:
        with SolenServer(ctx.bin_path, cores=1) as srv1:
            res_1c = _run_cross_core_workload(srv1.host, srv1.port, ctx.k("mc:parity"))
        assert res_target == res_1c, f"4C diverged from 1C!\n4C={res_target!r}\n1C={res_1c!r}"


def test_4c_pipelined_double_blpop_kvrocks_regression(ctx: TestCtx) -> None:
    """[Kvrocks protocol/regression_test.go] Pipelined double-BLPOP on one socket woken by two RPUSHes from a sibling client."""
    key = ctx.k("mc:kvr_blpop")
    with ctx.conn() as setup:
        setup.cmd("DEL", key)

    with ctx.conn(timeout=5.0) as blocker, ctx.conn(timeout=5.0) as pusher:
        one = encode_resp("BLPOP", key, "0")
        blocker.send_raw(one + one)
        time.sleep(0.10)

        assert _as_int(pusher.cmd("RPUSH", key, "a")) == 1
        assert blocker.read_reply() == [_b(key), b"a"]

        assert _as_int(pusher.cmd("RPUSH", key, "b")) == 1
        assert blocker.read_reply() == [_b(key), b"b"]


def test_4c_blocking_client_eof_cleanup_and_info_blocked_clients(ctx: TestCtx) -> None:
    """[Dragonfly connection_test.py] Closing sockets parked on BLPOP cleans up waiters and restores INFO blocked_clients accurately."""
    key = ctx.k("mc:eof_blpop")
    num_waiters = 12
    with ctx.conn() as ctrl:
        ctrl.cmd("DEL", key)
        baseline = parse_info_int(_s(ctrl.cmd("INFO")), "blocked_clients")

        socks: List[socket.socket] = []
        try:
            cmd_wire = encode_resp("BLPOP", key, "0")
            for _ in range(num_waiters):
                s = socket.create_connection((ctx.host, ctx.port), timeout=3.0)
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                s.sendall(cmd_wire)
                socks.append(s)

            # Wait until INFO reports all 12 blocked clients across all cores.
            deadline = time.monotonic() + 3.0
            seen_blocked = 0
            while time.monotonic() < deadline:
                seen_blocked = parse_info_int(_s(ctrl.cmd("INFO")), "blocked_clients")
                if seen_blocked >= baseline + num_waiters:
                    break
                time.sleep(0.05)
            assert seen_blocked >= baseline + num_waiters, (
                f"INFO blocked_clients did not reflect {num_waiters} parked BLPOPs "
                f"(baseline={baseline}, seen={seen_blocked})"
            )
        finally:
            for s in socks:
                try:
                    s.close()
                except OSError:
                    pass

        # After client EOF, blocked_clients must return to baseline promptly.
        deadline = time.monotonic() + 3.0
        after_blocked = -1
        while time.monotonic() < deadline:
            after_blocked = parse_info_int(_s(ctrl.cmd("INFO")), "blocked_clients")
            if after_blocked <= baseline:
                break
            time.sleep(0.05)
        assert after_blocked <= baseline, (
            f"blocked_clients leaked after EOF cleanup: baseline={baseline}, after={after_blocked}"
        )

        # Ensure no ghost waiter swallows a subsequent push.
        assert _as_int(ctrl.cmd("RPUSH", key, "survivor")) == 1
        assert _as_int(ctrl.cmd("LLEN", key)) == 1
        assert ctrl.cmd("LPOP", key) == b"survivor"


def test_4c_concurrent_watch_multi_contended_keys(ctx: TestCtx) -> None:
    """[Dragonfly multi_test.cc] Concurrent WATCH/MULTI CAS increments + permutated multi-key MULTI across 4 cores (zero lost updates, zero deadlocks)."""
    keys = [ctx.k(f"mc:cas:{i}") for i in range(4)]
    with ctx.conn() as init:
        for k in keys:
            init.cmd("SET", k, "0")

    num_threads = 6
    incs_per_thread = 20
    errors: List[str] = []
    err_lock = threading.Lock()

    def cas_worker(tid: int) -> None:
        try:
            with ctx.conn(timeout=8.0) as c:
                for step in range(incs_per_thread):
                    target = keys[(tid + step) % len(keys)]
                    committed = False
                    for _attempt in range(200):
                        c.cmd("WATCH", target)
                        cur = int(c.cmd("GET", target) or b"0")
                        c.cmd("MULTI")
                        c.cmd("SET", target, str(cur + 1))
                        res = c.cmd("EXEC")
                        if res is not None:
                            committed = True
                            break
                    if not committed:
                        raise AssertionError(f"worker {tid} step {step} exceeded CAS retry budget")
        except Exception as exc:
            with err_lock:
                errors.append(f"cas_worker-{tid}: {exc}")

    # Also run 2 concurrent threads doing permutated multi-key SET transactions (deadlock stress).
    perm_keys = [ctx.k(f"mc:perm:{i}") for i in range(4)]

    def perm_worker(rev: bool) -> None:
        try:
            order = list(reversed(perm_keys)) if rev else list(perm_keys)
            with ctx.conn(timeout=8.0) as c:
                for r in range(25):
                    c.cmd("MULTI")
                    for pk in order:
                        c.cmd("SET", pk, f"v-{rev}-{r}")
                    res = c.cmd("EXEC")
                    assert isinstance(res, list) and len(res) == len(order)
        except Exception as exc:
            with err_lock:
                errors.append(f"perm_worker(rev={rev}): {exc}")

    threads = [threading.Thread(target=cas_worker, args=(t,)) for t in range(num_threads)]
    threads.append(threading.Thread(target=perm_worker, args=(False,)))
    threads.append(threading.Thread(target=perm_worker, args=(True,)))
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=20.0)

    assert all(not th.is_alive() for th in threads), "concurrent WATCH/MULTI worker hung (possible deadlock)"
    assert not errors, f"concurrent WATCH/MULTI errors: {errors}"

    with ctx.conn() as verify:
        total = sum(int(verify.cmd("GET", k) or b"0") for k in keys)
        expected = num_threads * incs_per_thread
        assert total == expected, f"lost updates under 4C WATCH/MULTI contention: got sum={total}, expected {expected}"


# ---------------------------------------------------------------------------
# Group 9: durability (WAL Crash Recovery, Torn-Tail & Resurrection)
# ---------------------------------------------------------------------------

def _find_latest_wal_segment(data_dir: str) -> str:
    candidates: List[str] = []
    for root, _dirs, files in os.walk(data_dir):
        for fn in files:
            if fn.startswith("wal-") and fn.endswith(".log"):
                candidates.append(os.path.join(root, fn))
    assert candidates, f"no wal-*.log segment files found under {data_dir}"
    candidates.sort()
    return candidates[-1]


def test_durability_sigkill_no_resurrection_flushdb_del_rename_hexpire(ctx: TestCtx) -> None:
    """[Solen WAL audit / Garnet AofFlushReplayTests] SIGKILL recovery must NOT resurrect FLUSHDB, DEL, RENAME-src, or expired hash fields."""
    bin_path = ctx.require_bin("needs --durability quorum-durable server")
    data_dir = tempfile.mkdtemp(prefix="solen-wal-nores-")
    try:
        srv1 = SolenServer(
            bin_path,
            cores=1,
            data_dir=data_dir,
            extra_args=["--durability", "quorum-durable"],
        ).start()
        try:
            with RawRespClient(srv1.host, srv1.port, timeout=5.0) as c:
                # Pre-flush keys that MUST stay gone after FLUSHDB + SIGKILL
                c.cmd("MSET", "pre:1", "old1", "pre:2", "old2")
                c.cmd("HSET", "pre:hash", "f", "v")
                assert _is_ok(c.cmd("FLUSHDB"))

                # Post-flush dataset exercising MSET, DEL, RENAME, HSET/HDEL/HEXPIRE
                assert _is_ok(c.cmd("MSET", "post:1", "v1", "post:2", "v2", "post:del", "gone"))
                assert _as_int(c.cmd("DEL", "post:del")) == 1
                assert _is_ok(c.cmd("SET", "ren:src", "moved-value"))
                assert _is_ok(c.cmd("RENAME", "ren:src", "ren:dst"))

                c.cmd("HSET", "h:dur", "keep", "ok", "removed", "bye", "exp0", "now", "live", "stay")
                assert _as_int(c.cmd("HDEL", "h:dur", "removed")) == 1
                assert c.cmd("HEXPIRE", "h:dur", "0", "FIELDS", "1", "exp0") == [2]
                assert c.cmd("HEXPIRE", "h:dur", "300", "FIELDS", "1", "live") == [1]

            # Abrupt crash (SIGKILL)
            srv1.kill_sigkill()
        finally:
            srv1.cleanup()

        # Restart on identical WAL data-dir and verify zero resurrection
        with SolenServer(
            bin_path,
            cores=1,
            data_dir=data_dir,
            extra_args=["--durability", "quorum-durable"],
        ) as srv2:
            with RawRespClient(srv2.host, srv2.port, timeout=5.0) as c:
                assert c.cmd("GET", "pre:1") is None, "FLUSHDB key pre:1 resurrected after SIGKILL!"
                assert c.cmd("GET", "pre:2") is None, "FLUSHDB key pre:2 resurrected after SIGKILL!"
                assert _as_int(c.cmd("EXISTS", "pre:hash")) == 0, "FLUSHDB hash resurrected after SIGKILL!"
                assert c.cmd("GET", "post:del") is None, "DEL key post:del resurrected after SIGKILL!"
                assert c.cmd("GET", "ren:src") is None, "RENAME source key resurrected after SIGKILL!"

                assert c.cmd("GET", "post:1") == b"v1"
                assert c.cmd("GET", "post:2") == b"v2"
                assert c.cmd("GET", "ren:dst") == b"moved-value"
                assert c.cmd("HGET", "h:dur", "keep") == b"ok"
                assert c.cmd("HGET", "h:dur", "removed") is None, "HDEL field resurrected after SIGKILL!"
                assert c.cmd("HGET", "h:dur", "exp0") is None, "HEXPIRE 0 field resurrected after SIGKILL!"
                assert c.cmd("HGET", "h:dur", "live") == b"stay"
                assert c.cmd("HTTL", "h:dur", "FIELDS", "1", "live")[0] > 0
    finally:
        shutil.rmtree(data_dir, ignore_errors=True)


def test_durability_wal_torn_tail_recovery_and_continued_writes(ctx: TestCtx) -> None:
    """[Garnet RespAofTornTailTests] Truncated torn WAL record at segment tail recovers cleanly, preserves all committed keys, and stays writable."""
    bin_path = ctx.require_bin("needs --durability quorum-durable server")
    data_dir = tempfile.mkdtemp(prefix="solen-wal-torn-")
    num_keys = 50
    try:
        srv1 = SolenServer(
            bin_path,
            cores=1,
            data_dir=data_dir,
            extra_args=["--durability", "quorum-durable"],
        ).start()
        try:
            with RawRespClient(srv1.host, srv1.port, timeout=5.0) as c:
                for i in range(num_keys):
                    assert _is_ok(c.cmd("SET", f"torn:{i}", f"val-{i}"))
            srv1.kill_sigkill()
        finally:
            srv1.cleanup()

        # Append a torn partial WAL frame (valid AWAL magic claiming 200-byte body, truncated to 23 bytes).
        wal_path = _find_latest_wal_segment(data_dir)
        torn_header = struct.pack("<IBBHI", 0x4C415741, 1, 0, 0, 200)
        torn_partial_body = b"\xde\xad\xbe\xef" * 5 + b"\xaa\xbb\xcc"
        with open(wal_path, "ab") as wf:
            wf.write(torn_header + torn_partial_body)

        # First recovery: all 50 committed keys intact, and post-recovery writes succeed.
        srv2 = SolenServer(
            bin_path,
            cores=1,
            data_dir=data_dir,
            extra_args=["--durability", "quorum-durable"],
        ).start()
        try:
            with RawRespClient(srv2.host, srv2.port, timeout=5.0) as c:
                for i in range(num_keys):
                    assert c.cmd("GET", f"torn:{i}") == f"val-{i}".encode(), (
                        f"committed key torn:{i} lost after torn-tail recovery"
                    )
                for i in range(num_keys, num_keys + 20):
                    assert _is_ok(c.cmd("SET", f"torn:{i}", f"val-{i}"))
            srv2.kill_sigkill()
        finally:
            srv2.cleanup()

        # Second recovery (Garnet RespAofTornTailTests step 6): post-recovery writes must also survive!
        with SolenServer(
            bin_path,
            cores=1,
            data_dir=data_dir,
            extra_args=["--durability", "quorum-durable"],
        ) as srv3:
            with RawRespClient(srv3.host, srv3.port, timeout=5.0) as c:
                for i in range(num_keys + 20):
                    assert c.cmd("GET", f"torn:{i}") == f"val-{i}".encode(), (
                        f"key torn:{i} lost on second recovery after torn tail"
                    )
    finally:
        shutil.rmtree(data_dir, ignore_errors=True)


def test_durability_wal_corrupt_crc_tail_ignored(ctx: TestCtx) -> None:
    """[Garnet RespAofTornTailTests / Solen WAL] Complete WAL frame with corrupted CRC32C at segment tail is rejected without losing prior commits."""
    bin_path = ctx.require_bin("needs --durability quorum-durable server")
    data_dir = tempfile.mkdtemp(prefix="solen-wal-crc-")
    try:
        srv1 = SolenServer(
            bin_path,
            cores=1,
            data_dir=data_dir,
            extra_args=["--durability", "quorum-durable"],
        ).start()
        try:
            with RawRespClient(srv1.host, srv1.port, timeout=5.0) as c:
                for i in range(20):
                    assert _is_ok(c.cmd("SET", f"crc:{i}", f"v{i}"))
            srv1.kill_sigkill()
        finally:
            srv1.cleanup()

        wal_path = _find_latest_wal_segment(data_dir)
        fake_body = b"\x11" * 64
        bad_frame = struct.pack("<IBBHI", 0x4C415741, 1, 0, 0, len(fake_body)) + fake_body + struct.pack("<I", 0xDEADBEEF)
        with open(wal_path, "ab") as wf:
            wf.write(bad_frame)

        with SolenServer(
            bin_path,
            cores=1,
            data_dir=data_dir,
            extra_args=["--durability", "quorum-durable"],
        ) as srv2:
            with RawRespClient(srv2.host, srv2.port, timeout=5.0) as c:
                for i in range(20):
                    assert c.cmd("GET", f"crc:{i}") == f"v{i}".encode()
                assert _is_ok(c.cmd("SET", "crc:after", "ok"))
                assert c.cmd("GET", "crc:after") == b"ok"
    finally:
        shutil.rmtree(data_dir, ignore_errors=True)


def test_durability_graceful_sigterm_flush_and_exit_zero(ctx: TestCtx) -> None:
    """[Solen WAL / Dragonfly shutdown_test.py] Graceful SIGTERM flushes WAL cleanly, exits with code 0, and preserves all keys on restart."""
    bin_path = ctx.require_bin("needs --durability quorum-durable server")
    data_dir = tempfile.mkdtemp(prefix="solen-wal-term-")
    try:
        srv1 = SolenServer(
            bin_path,
            cores=1,
            data_dir=data_dir,
            extra_args=["--durability", "quorum-durable"],
        ).start()
        try:
            with RawRespClient(srv1.host, srv1.port, timeout=5.0) as c:
                for i in range(30):
                    assert _is_ok(c.cmd("SET", f"term:{i}", f"graceful-{i}"))
            rc = srv1.stop_sigterm(timeout=5.0)
            assert rc == 0, f"expected graceful SIGTERM exit code 0, got rc={rc}\nlog:\n{srv1.tail_log()}"
        finally:
            srv1.cleanup()

        with SolenServer(
            bin_path,
            cores=1,
            data_dir=data_dir,
            extra_args=["--durability", "quorum-durable"],
        ) as srv2:
            with RawRespClient(srv2.host, srv2.port, timeout=5.0) as c:
                for i in range(30):
                    assert c.cmd("GET", f"term:{i}") == f"graceful-{i}".encode()
    finally:
        shutil.rmtree(data_dir, ignore_errors=True)


# ---------------------------------------------------------------------------
# Test Registry & CLI Runner
# ---------------------------------------------------------------------------

GROUPS: Dict[str, List[Callable[[TestCtx], None]]] = {
    "command_parity": [
        test_command_no_phantom_commands,
        test_previously_phantom_generic_and_string_commands,
        test_previously_phantom_hash_and_list_commands,
        test_previously_phantom_set_and_zset_commands,
        test_previously_phantom_scripting_ro_commands,
        test_time_client_and_config_parity,
    ],
    "security": [
        test_no_resp_injection,
        test_no_resp_injection_before_auth,
        test_auth_requirepass_hello_and_reset,
        test_keys_and_scan_deep_glob_pattern_dos,
        test_hll_cve_2025_32023_corrupted_sparse_and_dense,
        test_cve_2026_111279_extreme_negative_rand_count,
        test_lua_dag_table_return_bomb,
        test_lua_memory_oom_bomb_and_unpack_bounds,
        test_lua_eval_ro_denies_write_and_admin_commands,
        test_maxmemory_noeviction_strict_oom,
        test_max_conn_read_buf_oversized_frame_no_spin,
    ],
    "protocol": [
        test_resp_fuzz_zero_and_negative_array_headers,
        test_resp_fuzz_dragonfly_5931_5949_malformed_and_nil_bulk,
        test_resp_inline_edge_cases_and_binary_safety,
        test_resp3_hello_wire_types,
        test_garnet_edge_cases_set_xx_sinterstore_rename,
        test_large_response_chunking_over_1mib,
        test_arity_error_includes_command_name,
        test_expire_overflow_rejected,
    ],
    "collections": [
        test_hash_ttl_hincrby_and_hincrbyfloat_preserve_live_reset_expired,
        test_hash_ttl_hset_hmset_hsetnx_clear_and_overwrite_expired,
        test_hash_ttl_hexpire_flags_zero_and_hpersist,
        test_hash_ttl_hsetex_hgetex_hgetdel_and_last_field_expiry,
        test_list_lpos_rank_count_maxlen,
        test_set_smismember_sintercard_and_store_ops,
        test_zset_zrange_byscore_bylex_rev_limit_and_compat_cmds,
        test_zset_algebra_weights_aggregate_and_zmpop,
        test_bitops_bitcount_single_start_and_bit_unit,
        test_bitops_bitpos_edge_cases,
    ],
    "transactions": [
        test_multi_queue_unknown_cmd_execabort_and_state_cleanup,
        test_multi_queue_arity_error_and_rejected_exec_cleanup,
        test_watch_detects_set_setrange_del_flushdb,
        test_watch_detects_key_expiry,
        test_watch_noop_set_nx_does_not_abort_and_unwatch,
        test_multi_large_queue_over_128_commands,
    ],
    "streams": [
        test_stream_xadd_partial_auto_seq_and_xrange_exclusive,
        test_stream_xtrim_minid_maxlen_approx_and_xsetid,
        test_stream_xinfo_stream_groups_consumers,
        test_stream_xgroup_lifecycle_and_xreadgroup_noack_pending,
        test_stream_xclaim_xautoclaim_and_xpending_range,
        test_stream_xread_block_wakes_on_xadd,
    ],
    "lua": [
        test_lua_eval_ro_and_evalsha_ro_read_ok_write_denied,
        test_lua_script_show_and_pcall_error_capture,
        test_lua_cjson_bit_table_sort_and_replicate_commands,
        test_lua_script_flush_inside_multi_exec_no_deadlock,
        test_lua_blpop_nonblocking_inside_eval,
        test_lua_bullmq_style_atomic_state_transition,
    ],
    "multicore": [
        test_4c_memory_usage_all_cores,
        test_4c_pubsub_numpat_channels_numsub_cross_core,
        test_4c_resp2_subscribed_ping,
        test_4c_cross_core_multi_key_ops_parity,
        test_4c_pipelined_double_blpop_kvrocks_regression,
        test_4c_blocking_client_eof_cleanup_and_info_blocked_clients,
        test_4c_concurrent_watch_multi_contended_keys,
    ],
    "durability": [
        test_durability_sigkill_no_resurrection_flushdb_del_rename_hexpire,
        test_durability_wal_torn_tail_recovery_and_continued_writes,
        test_durability_wal_corrupt_crc_tail_ignored,
        test_durability_graceful_sigterm_flush_and_exit_zero,
    ],
}

CORE_MATRIX_GROUPS = (
    "command_parity",
    "security",
    "protocol",
    "collections",
    "transactions",
    "streams",
    "lua",
)


def _extract_origin(fn: Callable[..., Any]) -> str:
    doc = (fn.__doc__ or "").strip()
    m = re.match(r"^(\[[^\]]+\])", doc)
    return m.group(1) if m else "[Peer]"


@dataclass
class CaseResult:
    group: str
    cores: int
    name: str
    origin: str
    status: str  # PASS | FAIL | SKIP
    elapsed_ms: float
    detail: str = ""


def run_test_group(
    group: str,
    ctx: TestCtx,
    name_filter: Optional[str],
    verbose: bool,
) -> List[CaseResult]:
    results: List[CaseResult] = []
    for fn in GROUPS[group]:
        if name_filter and name_filter not in fn.__name__:
            continue
        origin = _extract_origin(fn)
        t0 = time.monotonic()
        try:
            fn(ctx)
            dt = (time.monotonic() - t0) * 1000.0
            print(f"  [PASS] {ctx.cores}C | {group:14s} | {fn.__name__} {origin} ({dt:.1f} ms)")
            results.append(CaseResult(group, ctx.cores, fn.__name__, origin, "PASS", dt))
        except SkipTest as exc:
            dt = (time.monotonic() - t0) * 1000.0
            print(f"  [SKIP] {ctx.cores}C | {group:14s} | {fn.__name__} {origin}: {exc}")
            results.append(CaseResult(group, ctx.cores, fn.__name__, origin, "SKIP", dt, str(exc)))
        except Exception as exc:
            dt = (time.monotonic() - t0) * 1000.0
            print(
                f"  [FAIL] {ctx.cores}C | {group:14s} | {fn.__name__} {origin} ({dt:.1f} ms): {exc}",
                file=sys.stderr,
            )
            if verbose:
                traceback.print_exc(file=sys.stderr)
            results.append(CaseResult(group, ctx.cores, fn.__name__, origin, "FAIL", dt, str(exc)))
    return results


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    valid_groups = ["all"] + list(GROUPS.keys())
    p = argparse.ArgumentParser(
        description="Consolidated peer (Valkey/Dragonfly/Garnet/Kvrocks) E2E conformance harness for solen"
    )
    p.add_argument("--bin", default=None, help="Path to solen binary (spawns fresh servers automatically)")
    p.add_argument("--host", default="127.0.0.1", help="Target host when testing an already-running server")
    p.add_argument("--port", type=int, default=6379, help="Target port when testing an already-running server")
    p.add_argument(
        "--group",
        default="all",
        help=f"Group(s) to run (comma-separated or 'all'): {', '.join(valid_groups)}",
    )
    p.add_argument(
        "--cores",
        choices=["1", "4", "both"],
        default="both",
        help="Core modes to run when --bin is specified (default: both)",
    )
    p.add_argument("--filter", default=None, help="Only run tests whose name contains this substring")
    p.add_argument("--verbose", action="store_true", help="Print full tracebacks on test failure")
    p.add_argument("--list", action="store_true", help="List all consolidated tests with peer origins and exit")
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)

    if args.list:
        total = 0
        for grp, fns in GROUPS.items():
            for fn in fns:
                total += 1
                print(f"{total:2d}. [{grp:14s}] {fn.__name__} {_extract_origin(fn)}")
        print(f"\nTotal: {total} tests across {len(GROUPS)} groups.")
        return 0

    if args.group == "all":
        selected_groups = list(GROUPS.keys())
    else:
        selected_groups = [g.strip() for g in args.group.split(",") if g.strip()]
        for g in selected_groups:
            if g not in GROUPS:
                print(f"ERROR: unknown group {g!r}. Valid: all, {', '.join(GROUPS.keys())}", file=sys.stderr)
                return 2

    if args.bin is not None and not os.path.isfile(args.bin):
        print(f"ERROR: solen binary not found at {args.bin}", file=sys.stderr)
        return 2

    all_results: List[CaseResult] = []
    run_id = f"peer-{os.getpid()}"

    if args.bin is None:
        print(f"=== solen Consolidated Peer Suite (external {args.host}:{args.port}, groups={','.join(selected_groups)}) ===")
        ctx = TestCtx(host=args.host, port=args.port, cores=0, bin_path=None, prefix=run_id)
        for grp in selected_groups:
            print(f"\n--- Group: {grp} ---")
            all_results.extend(run_test_group(grp, ctx, args.filter, args.verbose))
    else:
        core_list = [1, 4] if args.cores == "both" else [int(args.cores)]
        print(
            f"=== solen Consolidated Peer Suite (bin={args.bin}, cores={core_list}, "
            f"groups={','.join(selected_groups)}) ==="
        )

        # 1. Run core-matrix groups (groups 1..7) across every requested core count.
        matrix_groups = [g for g in selected_groups if g in CORE_MATRIX_GROUPS]
        for core_cnt in core_list:
            if not matrix_groups:
                break
            print(f"\n=== Server Mode: --cores {core_cnt} ===")
            with SolenServer(args.bin, cores=core_cnt) as srv:
                ctx = TestCtx(
                    host=srv.host,
                    port=srv.port,
                    cores=core_cnt,
                    bin_path=args.bin,
                    prefix=f"{run_id}-{core_cnt}c",
                )
                for grp in matrix_groups:
                    print(f"\n--- Group: {grp} ({core_cnt}C) ---")
                    res = run_test_group(grp, ctx, args.filter, args.verbose)
                    all_results.extend(res)
                    if any(r.status == "FAIL" for r in res) and srv.proc is not None and srv.proc.poll() is not None:
                        print(f"Server crashed during {grp} ({core_cnt}C):\n{srv.tail_log()}", file=sys.stderr)
                        break

        # 2. Run multicore group on a dedicated --cores 4 server.
        if "multicore" in selected_groups:
            print("\n=== Server Mode: --cores 4 (multicore) ===")
            with SolenServer(args.bin, cores=4) as srv4:
                ctx4 = TestCtx(
                    host=srv4.host,
                    port=srv4.port,
                    cores=4,
                    bin_path=args.bin,
                    prefix=f"{run_id}-mc4c",
                )
                all_results.extend(run_test_group("multicore", ctx4, args.filter, args.verbose))

        # 3. Run durability group (each test spawns its own isolated WAL data-dir).
        if "durability" in selected_groups:
            print("\n=== Server Mode: WAL durability (quorum-durable) ===")
            ctx_dur = TestCtx(
                host="127.0.0.1",
                port=0,
                cores=1,
                bin_path=args.bin,
                prefix=f"{run_id}-dur",
            )
            all_results.extend(run_test_group("durability", ctx_dur, args.filter, args.verbose))

    # Summary table
    print("\n### Consolidated Peer Suite Summary\n")
    print("| Group | Pass | Fail | Skip |")
    print("| --- | ---: | ---: | ---: |")
    tot_p = tot_f = tot_s = 0
    for grp in selected_groups:
        grp_res = [r for r in all_results if r.group == grp]
        p = sum(1 for r in grp_res if r.status == "PASS")
        f = sum(1 for r in grp_res if r.status == "FAIL")
        s = sum(1 for r in grp_res if r.status == "SKIP")
        tot_p += p
        tot_f += f
        tot_s += s
        print(f"| `{grp}` | {p} | {f} | {s} |")
    print(f"| **TOTAL** | **{tot_p}** | **{tot_f}** | **{tot_s}** |")

    # 1C vs 4C divergence check when both ran
    if args.bin is not None and args.cores == "both":
        by_name_1c = {r.name: r.status for r in all_results if r.cores == 1 and r.group in CORE_MATRIX_GROUPS}
        by_name_4c = {r.name: r.status for r in all_results if r.cores == 4 and r.group in CORE_MATRIX_GROUPS}
        diffs = [
            (n, by_name_1c[n], by_name_4c[n])
            for n in sorted(set(by_name_1c) & set(by_name_4c))
            if by_name_1c[n] != by_name_4c[n]
        ]
        if diffs:
            print("\n### 1C vs 4C Divergences\n")
            for n, s1, s4 in diffs:
                print(f"- `{n}`: 1C={s1} vs 4C={s4}")

    return 0 if tot_f == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
