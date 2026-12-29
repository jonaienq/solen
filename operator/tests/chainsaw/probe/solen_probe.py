#!/usr/bin/env python3
"""
Pure-stdlib RESP2/Cluster/TLS probe, verifier, and continuous client service
for Kyverno Chainsaw Kind E2E tests of Solen and solen-operator.
"""
from __future__ import annotations

import argparse
import http.server
import json
import math
import socket
import ssl
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Tuple


# ============================================================================
# Redis Cluster CRC16-CCITT (XMODEM)
# ============================================================================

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


# ============================================================================
# Minimal RESP2 Client (Plaintext + OpenSSL TLS/mTLS + AUTH)
# ============================================================================

class RespError(Exception):
    pass


class RespClient:
    def __init__(
        self,
        host: str,
        port: int = 6379,
        timeout: float = 3.0,
        password: str = "",
        username: str = "",
        use_tls: bool = False,
        ca_file: str = "",
        cert_file: str = "",
        key_file: str = "",
        server_name: str = "",
    ) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.password = password
        self.username = username
        self.use_tls = use_tls
        self.ca_file = ca_file
        self.cert_file = cert_file
        self.key_file = key_file
        self.server_name = server_name or host
        self.sock: Optional[socket.socket] = None
        self.buf = bytearray()
        self._connect()

    def _connect(self) -> None:
        raw = socket.create_connection((self.host, self.port), timeout=self.timeout)
        raw.settimeout(self.timeout)
        try:
            raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        if self.use_tls:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            if self.ca_file:
                ctx.load_verify_locations(cafile=self.ca_file)
                ctx.verify_mode = ssl.CERT_REQUIRED
                ctx.check_hostname = True
            else:
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
            if self.cert_file and self.key_file:
                ctx.load_cert_chain(certfile=self.cert_file, keyfile=self.key_file)
            sni = self.server_name
            try:
                self.sock = ctx.wrap_socket(raw, server_hostname=sni)
            except Exception:
                raw.close()
                raise
        else:
            self.sock = raw

        if self.password:
            if self.username:
                rep = self.cmd("AUTH", self.username, self.password)
            else:
                rep = self.cmd("AUTH", self.password)
            if rep != "OK":
                self.close()
                raise RespError(f"AUTH failed: {rep!r}")

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None

    def _read_exact(self, n: int) -> bytes:
        assert self.sock is not None
        while len(self.buf) < n:
            chunk = self.sock.recv(max(4096, n - len(self.buf)))
            if not chunk:
                raise ConnectionError("EOF reading RESP reply")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def _read_line(self) -> bytes:
        assert self.sock is not None
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("EOF reading RESP line")
            self.buf.extend(chunk)

    def _read_value(self) -> Any:
        line = self._read_line()
        if not line:
            raise RespError("empty RESP line")
        prefix = chr(line[0])
        rest = line[1:]
        if prefix == "+":
            return rest.decode("utf-8", errors="replace")
        if prefix == "-":
            raise RespError(rest.decode("utf-8", errors="replace"))
        if prefix == ":":
            return int(rest)
        if prefix == "$":
            n = int(rest)
            if n < 0:
                return None
            payload = self._read_exact(n + 2)
            return payload[:-2].decode("utf-8", errors="replace")
        if prefix == "*":
            cnt = int(rest)
            if cnt < 0:
                return None
            return [self._read_value() for _ in range(cnt)]
        raise RespError(f"unknown RESP prefix {prefix!r}")

    def cmd(self, *args: Any) -> Any:
        assert self.sock is not None
        parts = [f"*{len(args)}\r\n".encode("utf-8")]
        for a in args:
            b = a if isinstance(a, bytes) else str(a).encode("utf-8")
            parts.append(f"${len(b)}\r\n".encode("utf-8"))
            parts.append(b)
            parts.append(b"\r\n")
        self.sock.sendall(b"".join(parts))
        return self._read_value()


def make_client_kwargs(ns: argparse.Namespace) -> Dict[str, Any]:
    return dict(
        port=ns.port,
        timeout=ns.timeout,
        password=ns.password,
        username=ns.username,
        use_tls=ns.tls,
        ca_file=ns.ca,
        cert_file=ns.cert,
        key_file=ns.key,
    )


def exec_with_redirects(
    seed_hosts: List[str],
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
    max_hops: int = 4,
) -> Any:
    last_err: Optional[Exception] = None
    for host in seed_hosts:
        cur_host = host
        cur_port = kwargs.get("port", 6379)
        for _ in range(max_hops):
            cli = None
            try:
                kw = dict(kwargs)
                kw["port"] = cur_port
                cli = RespClient(cur_host, **kw)
                return cli.cmd(*args)
            except RespError as exc:
                msg = str(exc)
                if msg.startswith("MOVED ") or msg.startswith("ASK "):
                    parts = msg.split()
                    if len(parts) >= 3 and ":" in parts[2]:
                        nh, np = parts[2].rsplit(":", 1)
                        cur_host = nh
                        cur_port = int(np)
                        continue
                last_err = exc
                break
            except Exception as exc:
                last_err = exc
                break
            finally:
                if cli is not None:
                    cli.close()
    assert last_err is not None
    raise last_err


# ============================================================================
# Topology Parsing & Assertions (`CLUSTER NODES` + `CLUSTER SLOTS`)
# ============================================================================

def parse_cluster_nodes(raw: str) -> List[Dict[str, Any]]:
    out = []
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        cols = line.split()
        if len(cols) < 8:
            continue
        hex_id = cols[0]
        nid = int(hex_id, 16) & 0xFFFF
        flags = set(cols[2].split(","))
        link = cols[7]
        out.append(
            {
                "node_id": nid,
                "addr": cols[1],
                "flags": flags,
                "is_failed": ("fail" in flags or "fail?" in flags),
                "is_draining": ("draining" in flags),
                "link": link,
            }
        )
    return out


def parse_cluster_slots(raw: Any) -> List[Dict[str, Any]]:
    groups = []
    if not isinstance(raw, list):
        return groups
    for entry in raw:
        if not isinstance(entry, list) or len(entry) < 3:
            continue
        start = int(entry[0])
        end = int(entry[1])
        primary = entry[2]
        p_id = int(primary[2], 16) & 0xFFFF if len(primary) >= 3 and primary[2] else -1
        voters = []
        for node in entry[2:]:
            if isinstance(node, list) and len(node) >= 3 and node[2]:
                voters.append(int(node[2], 16) & 0xFFFF)
        groups.append(
            {
                "start": start,
                "end": end,
                "primary": p_id,
                "voters": voters,
            }
        )
    return groups


def cmd_assert_topology(ns: argparse.Namespace) -> int:
    hosts = [h.strip() for h in ns.hosts.split(",") if h.strip()]
    kw = make_client_kwargs(ns)
    deadline = time.monotonic() + ns.wait
    last_reason = "no response"

    while True:
        try:
            nodes_raw = exec_with_redirects(hosts, ("CLUSTER", "NODES"), kw)
            slots_raw = exec_with_redirects(hosts, ("CLUSTER", "SLOTS"), kw)
            nodes = parse_cluster_nodes(nodes_raw)
            groups = parse_cluster_slots(slots_raw)

            active = sorted(n["node_id"] for n in nodes if not n["is_failed"] and not n["is_draining"])
            draining = sorted(n["node_id"] for n in nodes if n["is_draining"])
            failed = sorted(n["node_id"] for n in nodes if n["is_failed"])
            expected_ids = list(range(ns.pods))

            ok = True
            reason = ""
            if active != expected_ids:
                ok = False
                reason = f"active={active} != expected={expected_ids} (draining={draining}, failed={failed})"
            elif ns.no_failed and (failed or draining):
                ok = False
                reason = f"non-empty failed={failed} or draining={draining}"
            elif len(groups) != ns.groups:
                ok = False
                reason = f"groups={len(groups)} != expected={ns.groups}"
            else:
                # Check full slot coverage 0..16383 and RF per group.
                ordered = sorted(groups, key=lambda g: g["start"])
                cur = 0
                voter_counts: Dict[int, int] = {i: 0 for i in expected_ids}
                primary_counts: Dict[int, int] = {i: 0 for i in expected_ids}
                for g in ordered:
                    if g["start"] != cur:
                        ok = False
                        reason = f"slot gap at {cur}, got {g['start']}..{g['end']}"
                        break
                    cur = g["end"] + 1
                    if len(g["voters"]) != ns.rf:
                        ok = False
                        reason = f"group {g['start']}..{g['end']} has {len(g['voters'])} voters != rf={ns.rf}: {g['voters']}"
                        break
                    if g["primary"] not in primary_counts:
                        ok = False
                        reason = f"group {g['start']}..{g['end']} primary {g['primary']} not in {expected_ids}"
                        break
                    primary_counts[g["primary"]] += 1
                    for v in g["voters"]:
                        if v not in voter_counts:
                            ok = False
                            reason = f"group {g['start']}..{g['end']} voter {v} not in {expected_ids}"
                            break
                        voter_counts[v] += 1
                    if not ok:
                        break
                if ok and cur != 16384:
                    ok = False
                    reason = f"slot coverage ended at {cur} != 16384"

                if ok:
                    total_v = ns.groups * ns.rf
                    vmin = total_v // ns.pods
                    vmax = math.ceil(total_v / ns.pods)
                    for nid, cnt in voter_counts.items():
                        if cnt < vmin or cnt > vmax:
                            ok = False
                            gsum = [(g["primary"], g["voters"]) for g in groups]
                            reason = f"unbalanced voters={voter_counts} (expected [{vmin}, {vmax}]) groups={gsum}"
                            break

                if ok and ns.balanced_primaries:
                    pmin = ns.groups // ns.pods
                    pmax = math.ceil(ns.groups / ns.pods)
                    for nid, cnt in primary_counts.items():
                        if cnt < pmin or cnt > pmax:
                            ok = False
                            gsum = [(g["primary"], g["voters"]) for g in groups]
                            reason = f"unbalanced primaries={primary_counts} (expected [{pmin}, {pmax}]) groups={gsum}"
                            break

                if ok:
                    print(
                        json.dumps(
                            {
                                "status": "ok",
                                "active": active,
                                "draining": draining,
                                "failed": failed,
                                "groups": len(groups),
                                "voters": voter_counts,
                                "primaries": primary_counts,
                            }
                        ),
                        flush=True,
                    )
                    return 0

            last_reason = reason
        except Exception as exc:
            last_reason = f"query error: {exc}"

        if time.monotonic() >= deadline:
            print(f"ERROR assert-topology timed out: {last_reason}", file=sys.stderr, flush=True)
            return 1
        time.sleep(1.0)


# ============================================================================
# Seed / Verify / Raw Command
# ============================================================================

def cmd_seed(ns: argparse.Namespace) -> int:
    hosts = [h.strip() for h in ns.hosts.split(",") if h.strip()]
    kw = make_client_kwargs(ns)
    ok = 0
    for i in range(ns.count):
        k = f"{ns.prefix}:{i:04d}"
        v = f"val-{ns.prefix}-{i:04d}"
        last_err = None
        for attempt in range(8):
            try:
                rep = exec_with_redirects(hosts, ("SET", k, v), kw)
                if rep != "OK":
                    raise RespError(f"unexpected SET reply {rep!r}")
                ok += 1
                last_err = None
                break
            except Exception as exc:
                last_err = exc
                time.sleep(0.25)
        if last_err is not None:
            print(f"ERROR seed failed on {k}: {last_err}", file=sys.stderr, flush=True)
            return 1
    print(f"SEED_OK count={ok} prefix={ns.prefix}", flush=True)
    return 0


def cmd_verify(ns: argparse.Namespace) -> int:
    hosts = [h.strip() for h in ns.hosts.split(",") if h.strip()]
    kw = make_client_kwargs(ns)
    missing = 0
    corrupted = 0
    ok = 0
    for i in range(ns.count):
        k = f"{ns.prefix}:{i:04d}"
        want = f"val-{ns.prefix}-{i:04d}"
        got = None
        last_err = None
        for attempt in range(8):
            try:
                got = exec_with_redirects(hosts, ("GET", k), kw)
                last_err = None
                break
            except Exception as exc:
                last_err = exc
                time.sleep(0.25)
        if last_err is not None:
            print(f"ERROR verify failed on {k}: {last_err}", file=sys.stderr, flush=True)
            return 1
        if got is None:
            missing += 1
        elif got != want:
            corrupted += 1
        else:
            ok += 1
    print(f"VERIFY ok={ok}/{ns.count} missing={missing} corrupted={corrupted}", flush=True)
    return 0 if (ok == ns.count and missing == 0 and corrupted == 0) else 1


def cmd_raw(ns: argparse.Namespace) -> int:
    hosts = [h.strip() for h in ns.hosts.split(",") if h.strip()]
    kw = make_client_kwargs(ns)
    args = tuple(ns.command)
    if args and args[0] == "--":
        args = args[1:]
    try:
        if ns.follow_redirects:
            rep = exec_with_redirects(hosts, args, kw)
        else:
            cli = RespClient(hosts[0], **kw)
            try:
                rep = cli.cmd(*args)
            finally:
                cli.close()
        if isinstance(rep, (dict, list)):
            print(json.dumps(rep), flush=True)
        else:
            print("" if rep is None else str(rep), flush=True)
        return 0
    except Exception as exc:
        print(f"ERR: {exc}", file=sys.stderr, flush=True)
        return 1


# ============================================================================
# Continuous Dual-Mode Service Client (`serve`: VIP + Cluster-Aware Slot Cache)
# ============================================================================

class ModeStats:
    def __init__(self, name: str) -> None:
        self.name = name
        self.lock = threading.Lock()
        self.writes_ok = 0
        self.writes_err = 0
        self.reads_ok = 0
        self.reads_err = 0
        self.loss = 0
        self.stale = 0
        self.redirects = 0
        self.max_gap_ms = 0.0
        self._first_err_ts: Optional[float] = None
        self.acked: Dict[str, int] = {}

    def record_ok(self, is_write: bool) -> None:
        now = time.monotonic()
        with self.lock:
            if is_write:
                self.writes_ok += 1
            else:
                self.reads_ok += 1
            if self._first_err_ts is not None:
                gap = (now - self._first_err_ts) * 1000.0
                if gap > self.max_gap_ms:
                    self.max_gap_ms = gap
                self._first_err_ts = None

    def record_err(self, is_write: bool) -> None:
        now = time.monotonic()
        with self.lock:
            if is_write:
                self.writes_err += 1
            else:
                self.reads_err += 1
            if self._first_err_ts is None:
                self._first_err_ts = now

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            total_ok = self.writes_ok + self.reads_ok
            total_err = self.writes_err + self.reads_err
            total = total_ok + total_err
            avail = (100.0 * total_ok / total) if total > 0 else 100.0
            cur_gap = ((time.monotonic() - self._first_err_ts) * 1000.0) if self._first_err_ts else 0.0
            return {
                "mode": self.name,
                "writes_ok": self.writes_ok,
                "writes_err": self.writes_err,
                "reads_ok": self.reads_ok,
                "reads_err": self.reads_err,
                "loss": self.loss,
                "stale": self.stale,
                "redirects": self.redirects,
                "avail_pct": round(avail, 3),
                "max_gap_ms": round(max(self.max_gap_ms, cur_gap), 1),
            }


def vip_worker(vip_host: str, kw: Dict[str, Any], stats: ModeStats, stop_ev: threading.Event, keys: int) -> None:
    cli: Optional[RespClient] = None
    seq = 0
    while not stop_ev.is_set():
        idx = seq % keys
        k = f"probe:vip:{idx:03d}"
        ver = seq + 1
        seq += 1
        try:
            if cli is None:
                cli = RespClient(vip_host, **kw)
            rep = cli.cmd("SET", k, str(ver))
            if rep == "OK":
                with stats.lock:
                    stats.acked[k] = ver
                stats.record_ok(True)
            else:
                stats.record_err(True)
        except Exception:
            stats.record_err(True)
            if cli is not None:
                cli.close()
                cli = None
            time.sleep(0.03)
            continue

        # Read back a previously acknowledged key to check linearizability / zero loss.
        with stats.lock:
            check_k = k if k in stats.acked else None
            want_ver = stats.acked.get(k, 0)
        if check_k is not None:
            try:
                got = cli.cmd("GET", check_k)
                if got is None:
                    with stats.lock:
                        stats.loss += 1
                    stats.record_err(False)
                else:
                    got_v = int(got)
                    if got_v < want_ver:
                        with stats.lock:
                            stats.stale += 1
                        stats.record_err(False)
                    else:
                        stats.record_ok(False)
            except Exception:
                stats.record_err(False)
                if cli is not None:
                    cli.close()
                    cli = None
        time.sleep(0.015)
    if cli is not None:
        cli.close()


def cluster_worker(
    seed_hosts: List[str],
    kw: Dict[str, Any],
    stats: ModeStats,
    stop_ev: threading.Event,
    keys: int,
) -> None:
    slot_map: List[Tuple[int, int, str, int]] = []
    conns: Dict[Tuple[str, int], RespClient] = {}

    def close_conn(ep: Tuple[str, int]) -> None:
        c = conns.pop(ep, None)
        if c is not None:
            c.close()

    def get_conn(ep: Tuple[str, int]) -> RespClient:
        c = conns.get(ep)
        if c is None:
            ckw = dict(kw)
            ckw["port"] = ep[1]
            c = RespClient(ep[0], **ckw)
            conns[ep] = c
        return c

    def refresh_slots() -> None:
        nonlocal slot_map
        for h in seed_hosts:
            cli = None
            try:
                cli = RespClient(h, **kw)
                raw = cli.cmd("CLUSTER", "SLOTS")
                new_map = []
                if isinstance(raw, list):
                    for entry in raw:
                        if isinstance(entry, list) and len(entry) >= 3 and isinstance(entry[2], list):
                            new_map.append((int(entry[0]), int(entry[1]), str(entry[2][0]), int(entry[2][1])))
                if new_map:
                    slot_map = new_map
                    return
            except Exception:
                continue
            finally:
                if cli is not None:
                    cli.close()

    def target_for_key(key: str) -> Tuple[str, int]:
        slot = key_hash_slot(key)
        for s, e, h, p in slot_map:
            if s <= slot <= e:
                return (h, p)
        return (seed_hosts[0], kw.get("port", 6379))

    def run_cmd(key: str, *args: Any) -> Any:
        ep = target_for_key(key)
        for _ in range(3):
            try:
                return get_conn(ep).cmd(*args)
            except RespError as exc:
                msg = str(exc)
                if msg.startswith("MOVED ") or msg.startswith("ASK "):
                    parts = msg.split()
                    if len(parts) >= 3 and ":" in parts[2]:
                        nh, np = parts[2].rsplit(":", 1)
                        with stats.lock:
                            stats.redirects += 1
                        ep = (nh, int(np))
                        refresh_slots()
                        continue
                raise
            except Exception:
                close_conn(ep)
                refresh_slots()
                ep = target_for_key(key)
                raise

    refresh_slots()
    seq = 0
    while not stop_ev.is_set():
        idx = seq % keys
        k = f"probe:cls:{idx:03d}"
        ver = seq + 1
        seq += 1
        try:
            rep = run_cmd(k, "SET", k, str(ver))
            if rep == "OK":
                with stats.lock:
                    stats.acked[k] = ver
                stats.record_ok(True)
            else:
                stats.record_err(True)
        except Exception:
            stats.record_err(True)
            time.sleep(0.03)
            continue

        with stats.lock:
            want_ver = stats.acked.get(k, 0)
        if want_ver > 0:
            try:
                got = run_cmd(k, "GET", k)
                if got is None:
                    with stats.lock:
                        stats.loss += 1
                    stats.record_err(False)
                else:
                    if int(got) < want_ver:
                        with stats.lock:
                            stats.stale += 1
                        stats.record_err(False)
                    else:
                        stats.record_ok(False)
            except Exception:
                stats.record_err(False)
        time.sleep(0.015)

    for ep in list(conns.keys()):
        close_conn(ep)


def cmd_serve(ns: argparse.Namespace) -> int:
    vip_host = ns.vip
    seed_hosts = [h.strip() for h in ns.seeds.split(",") if h.strip()]
    kw = make_client_kwargs(ns)
    vip_stats = ModeStats("vip")
    cls_stats = ModeStats("cluster")
    stop_ev = threading.Event()
    started_at = time.time()

    t_vip = threading.Thread(target=vip_worker, args=(vip_host, kw, vip_stats, stop_ev, ns.keys), daemon=True)
    t_cls = threading.Thread(target=cluster_worker, args=(seed_hosts, kw, cls_stats, stop_ev, ns.keys), daemon=True)
    t_vip.start()
    t_cls.start()

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/healthz":
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"ok\n")
                return
            if self.path == "/stats":
                body = json.dumps(
                    {
                        "uptime_s": round(time.time() - started_at, 1),
                        "vip": vip_stats.snapshot(),
                        "cluster": cls_stats.snapshot(),
                    }
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(404)
            self.end_headers()

        def log_message(self, fmt: str, *args: Any) -> None:
            return

    srv = http.server.ThreadingHTTPServer(("0.0.0.0", ns.http_port), Handler)

    def log_loop() -> None:
        while not stop_ev.is_set():
            time.sleep(5.0)
            v = vip_stats.snapshot()
            c = cls_stats.snapshot()
            print(
                f"CLIENT_STATS vip_ok={v['writes_ok']+v['reads_ok']} vip_err={v['writes_err']+v['reads_err']} "
                f"vip_avail={v['avail_pct']}% vip_gap={v['max_gap_ms']}ms vip_loss={v['loss']} vip_stale={v['stale']} | "
                f"cls_ok={c['writes_ok']+c['reads_ok']} cls_err={c['writes_err']+c['reads_err']} "
                f"cls_avail={c['avail_pct']}% cls_gap={c['max_gap_ms']}ms cls_loss={c['loss']} cls_stale={c['stale']}",
                flush=True,
            )

    threading.Thread(target=log_loop, daemon=True).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_ev.set()
        srv.shutdown()
    return 0


# ============================================================================
# CLI
# ============================================================================

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Solen Chainsaw E2E probe & continuous client")
    p.add_argument("--port", type=int, default=6379)
    p.add_argument("--timeout", type=float, default=2.5)
    p.add_argument("--password", default="")
    p.add_argument("--username", default="")
    p.add_argument("--tls", action="store_true")
    p.add_argument("--ca", default="")
    p.add_argument("--cert", default="")
    p.add_argument("--key", default="")

    sub = p.add_subparsers(dest="subcmd", required=True)

    s_topo = sub.add_parser("assert-topology")
    s_topo.add_argument("--hosts", required=True)
    s_topo.add_argument("--pods", type=int, required=True)
    s_topo.add_argument("--groups", type=int, default=12)
    s_topo.add_argument("--rf", type=int, default=3)
    s_topo.add_argument("--balanced-primaries", action="store_true")
    s_topo.add_argument("--no-failed", action="store_true")
    s_topo.add_argument("--wait", type=float, default=90.0)
    s_topo.set_defaults(func=cmd_assert_topology)

    s_seed = sub.add_parser("seed")
    s_seed.add_argument("--hosts", required=True)
    s_seed.add_argument("--count", type=int, default=240)
    s_seed.add_argument("--prefix", default="seed")
    s_seed.set_defaults(func=cmd_seed)

    s_ver = sub.add_parser("verify")
    s_ver.add_argument("--hosts", required=True)
    s_ver.add_argument("--count", type=int, default=240)
    s_ver.add_argument("--prefix", default="seed")
    s_ver.set_defaults(func=cmd_verify)

    s_cmd = sub.add_parser("cmd")
    s_cmd.add_argument("--hosts", required=True)
    s_cmd.add_argument("--follow-redirects", action="store_true")
    s_cmd.add_argument("command", nargs=argparse.REMAINDER)
    s_cmd.set_defaults(func=cmd_raw)

    s_srv = sub.add_parser("serve")
    s_srv.add_argument("--vip", required=True)
    s_srv.add_argument("--seeds", required=True)
    s_srv.add_argument("--keys", type=int, default=120)
    s_srv.add_argument("--http-port", type=int, default=8090)
    s_srv.set_defaults(func=cmd_serve)

    return p


def main() -> int:
    ns = build_parser().parse_args()
    return int(ns.func(ns))


if __name__ == "__main__":
    sys.exit(main())
