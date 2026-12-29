#!/usr/bin/env python3
"""
In-cluster Kubernetes Service load generator for Solen 500 MiB cgroup memory-saturation
and live 3 -> 5 -> 3 scaling stress test.

Connects strictly to the Kubernetes ClusterIP Service (`<cluster>.<ns>.svc.cluster.local:6379`)
without any cluster-slot awareness (exercising Solen's `proxyRedirects: true` transparent proxy
routing + Kubernetes Service kube-proxy load balancing across changing pod endpoints).
"""
from __future__ import annotations

import argparse
import http.server
import json
import os
import random
import socket
import socketserver
import threading
import time
import urllib.parse
from typing import Any, Dict, List, Optional, Tuple


class RespError(Exception):
    pass


class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.sock: Optional[socket.socket] = None
        self.buf = bytearray()

    def connect(self) -> None:
        self.close()
        s = socket.create_connection((self.host, self.port), timeout=self.timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.settimeout(self.timeout)
        self.sock = s
        self.buf.clear()

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None
        self.buf.clear()

    def _read_exact(self, n: int) -> bytes:
        assert self.sock is not None
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def _read_line(self) -> bytes:
        assert self.sock is not None
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                out = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return out
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF")
            self.buf.extend(chunk)

    def _read_resp(self) -> Any:
        line = self._read_line()
        if not line:
            raise ConnectionError("empty RESP line")
        t = line[:1]
        rest = line[1:]
        if t == b"+":
            return rest.decode("utf-8", errors="replace")
        if t == b"-":
            raise RespError(rest.decode("utf-8", errors="replace"))
        if t == b":":
            return int(rest)
        if t == b"$":
            ln = int(rest)
            if ln < 0:
                return None
            data = self._read_exact(ln + 2)
            return data[:-2]
        if t == b"*":
            cnt = int(rest)
            if cnt < 0:
                return None
            return [self._read_resp() for _ in range(cnt)]
        raise ConnectionError(f"unexpected RESP tag: {line!r}")

    def cmd(self, *args: Any) -> Any:
        if self.sock is None:
            self.connect()
        parts = [f"*{len(args)}\r\n".encode("ascii")]
        for a in args:
            b = a if isinstance(a, (bytes, bytearray)) else str(a).encode("utf-8")
            parts.append(f"${len(b)}\r\n".encode("ascii"))
            parts.append(b)
            parts.append(b"\r\n")
        payload = b"".join(parts)
        assert self.sock is not None
        self.sock.sendall(payload)
        return self._read_resp()


def percentile(vals: List[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int((len(s) - 1) * p)))
    return round(s[idx], 3)


class StressEngine:
    def __init__(
        self,
        service_host: str,
        service_port: int,
        service_workers: int,
        fill_workers: int,
        hot_keys: int,
        payload_kb: int,
    ) -> None:
        self.service_host = service_host
        self.service_port = service_port
        self.service_workers = service_workers
        self.fill_workers = fill_workers
        self.hot_keys = hot_keys

        self.lock = threading.Lock()
        self.stop_ev = threading.Event()
        self.fill_enabled = False
        self.fill_payload_bytes = payload_kb * 1024
        self.fill_pause_s = 0.002

        self.wall_t0 = time.time()
        self.mono_t0 = time.monotonic()
        self.current_phase = "init"
        self.phase_events: List[Dict[str, Any]] = []

        # Per-second buckets
        self.buckets: Dict[int, Dict[str, Any]] = {}
        self.totals: Dict[str, Any] = {
            "service_writes_ok": 0,
            "service_reads_ok": 0,
            "service_errors": 0,
            "service_oom_errors": 0,
            "hot_hits": 0,
            "hot_misses": 0,
            "fill_writes_ok": 0,
            "fill_bytes_written": 0,
            "fill_errors": 0,
            "fill_oom_errors": 0,
            "reconnects": 0,
        }
        self.fill_seq = 0
        self.service_seq = 0
        self.threads: List[threading.Thread] = []

    def _bucket(self, sec: int) -> Dict[str, Any]:
        b = self.buckets.get(sec)
        if b is None:
            b = {
                "sec": sec,
                "phase": self.current_phase,
                "svc_w_ok": 0,
                "svc_r_ok": 0,
                "svc_err": 0,
                "svc_oom": 0,
                "hot_hits": 0,
                "hot_misses": 0,
                "fill_w_ok": 0,
                "fill_bytes": 0,
                "fill_err": 0,
                "fill_oom": 0,
                "w_lat_ms": [],
                "r_lat_ms": [],
                "err_samples": [],
            }
            self.buckets[sec] = b
        return b

    def seed_hot_keys(self) -> int:
        c = RespClient(self.service_host, self.service_port, timeout=10.0)
        seeded = 0
        try:
            for i in range(self.hot_keys):
                k = f"hot:svc:{i:04d}"
                v = f"hot-val-{i:04d}-" + ("H" * 256)
                for _ in range(10):
                    try:
                        res = c.cmd("SET", k, v)
                        if res == "OK":
                            seeded += 1
                            break
                    except Exception:
                        c.close()
                        time.sleep(0.05)
        finally:
            c.close()
        return seeded

    def _service_worker(self, wid: int) -> None:
        rng = random.Random(1000 + wid)
        c = RespClient(self.service_host, self.service_port, timeout=4.0)
        val_blob = ("S" * 512).encode("ascii")
        op_count = 0
        try:
            while not self.stop_ev.is_set():
                op_count += 1
                is_write = (op_count % 3 == 0)
                t0 = time.monotonic()
                sec = int(t0 - self.mono_t0)
                try:
                    if is_write:
                        with self.lock:
                            self.service_seq += 1
                            seq = self.service_seq
                        k = f"svc:w:{wid}:{seq % 4000}"
                        res = c.cmd("SET", k, val_blob)
                        if res != "OK":
                            raise RespError(f"unexpected SET reply: {res!r}")
                        lat_ms = (time.monotonic() - t0) * 1000.0
                        with self.lock:
                            b = self._bucket(sec)
                            b["svc_w_ok"] += 1
                            if len(b["w_lat_ms"]) < 2000:
                                b["w_lat_ms"].append(lat_ms)
                            self.totals["service_writes_ok"] += 1
                    else:
                        hk_idx = rng.randrange(self.hot_keys)
                        k = f"hot:svc:{hk_idx:04d}"
                        res = c.cmd("GET", k)
                        lat_ms = (time.monotonic() - t0) * 1000.0
                        hit = res is not None and isinstance(res, (bytes, bytearray)) and res.startswith(f"hot-val-{hk_idx:04d}-".encode("ascii"))
                        with self.lock:
                            b = self._bucket(sec)
                            b["svc_r_ok"] += 1
                            if hit:
                                b["hot_hits"] += 1
                                self.totals["hot_hits"] += 1
                            else:
                                b["hot_misses"] += 1
                                self.totals["hot_misses"] += 1
                            if len(b["r_lat_ms"]) < 2000:
                                b["r_lat_ms"].append(lat_ms)
                            self.totals["service_reads_ok"] += 1
                except RespError as e:
                    msg = str(e)
                    is_oom = "OOM" in msg.upper()
                    with self.lock:
                        b = self._bucket(sec)
                        b["svc_err"] += 1
                        self.totals["service_errors"] += 1
                        if is_oom:
                            b["svc_oom"] += 1
                            self.totals["service_oom_errors"] += 1
                        if len(b["err_samples"]) < 5:
                            b["err_samples"].append(msg[:120])
                    if "MOVED" in msg or "TRYAGAIN" in msg or "CLUSTERDOWN" in msg or "LOADING" in msg:
                        c.close()
                        with self.lock:
                            self.totals["reconnects"] += 1
                        time.sleep(0.02)
                except Exception as e:
                    msg = f"{type(e).__name__}: {e}"
                    c.close()
                    with self.lock:
                        b = self._bucket(sec)
                        b["svc_err"] += 1
                        self.totals["service_errors"] += 1
                        self.totals["reconnects"] += 1
                        if len(b["err_samples"]) < 5:
                            b["err_samples"].append(msg[:120])
                    time.sleep(0.02)
                # Periodic reconnect every 500 ops so kube-proxy distributes traffic across newly added pods!
                if op_count % 500 == 0:
                    c.close()
                    with self.lock:
                        self.totals["reconnects"] += 1
                time.sleep(0.001)
        finally:
            c.close()

    def _fill_worker(self, wid: int) -> None:
        c = RespClient(self.service_host, self.service_port, timeout=6.0)
        cached_sz = -1
        payload = b""
        op_count = 0
        try:
            while not self.stop_ev.is_set():
                if not self.fill_enabled:
                    time.sleep(0.05)
                    continue
                sz = self.fill_payload_bytes
                if sz != cached_sz:
                    # Non-trivial byte pattern (compressible-resistant header + deterministic body)
                    payload = os.urandom(min(sz, 1024)) * ((sz + 1023) // 1024)
                    payload = payload[:sz]
                    cached_sz = sz
                op_count += 1
                t0 = time.monotonic()
                sec = int(t0 - self.mono_t0)
                with self.lock:
                    self.fill_seq += 1
                    seq = self.fill_seq
                k = f"fill:{wid}:{seq:09d}"
                try:
                    res = c.cmd("SET", k, payload)
                    if res != "OK":
                        raise RespError(f"unexpected fill SET reply: {res!r}")
                    with self.lock:
                        b = self._bucket(sec)
                        b["fill_w_ok"] += 1
                        b["fill_bytes"] += len(k) + len(payload)
                        self.totals["fill_writes_ok"] += 1
                        self.totals["fill_bytes_written"] += len(k) + len(payload)
                except RespError as e:
                    msg = str(e)
                    is_oom = "OOM" in msg.upper()
                    with self.lock:
                        b = self._bucket(sec)
                        b["fill_err"] += 1
                        self.totals["fill_errors"] += 1
                        if is_oom:
                            b["fill_oom"] += 1
                            self.totals["fill_oom_errors"] += 1
                        if len(b["err_samples"]) < 5:
                            b["err_samples"].append(f"fill:{msg[:100]}")
                    if not is_oom:
                        c.close()
                    time.sleep(0.02)
                except Exception as e:
                    msg = f"fill:{type(e).__name__}: {e}"
                    c.close()
                    with self.lock:
                        b = self._bucket(sec)
                        b["fill_err"] += 1
                        self.totals["fill_errors"] += 1
                        self.totals["reconnects"] += 1
                        if len(b["err_samples"]) < 5:
                            b["err_samples"].append(msg[:120])
                    time.sleep(0.03)
                if op_count % 200 == 0:
                    c.close()
                if self.fill_pause_s > 0:
                    time.sleep(self.fill_pause_s)
        finally:
            c.close()

    def start(self) -> None:
        for i in range(self.service_workers):
            th = threading.Thread(target=self._service_worker, args=(i,), daemon=True)
            th.start()
            self.threads.append(th)
        for i in range(self.fill_workers):
            th = threading.Thread(target=self._fill_worker, args=(i,), daemon=True)
            th.start()
            self.threads.append(th)

    def set_phase(self, name: str, fill: Optional[bool], payload_kb: Optional[int], fill_pause_ms: Optional[float]) -> Dict[str, Any]:
        with self.lock:
            t_s = round(time.monotonic() - self.mono_t0, 3)
            self.current_phase = name
            if fill is not None:
                self.fill_enabled = fill
            if payload_kb is not None and payload_kb > 0:
                self.fill_payload_bytes = payload_kb * 1024
            if fill_pause_ms is not None and fill_pause_ms >= 0:
                self.fill_pause_s = fill_pause_ms / 1000.0
            ev = {
                "phase": name,
                "t_s": t_s,
                "wall_ts": time.time(),
                "fill_enabled": self.fill_enabled,
                "fill_payload_kb": self.fill_payload_bytes // 1024,
            }
            self.phase_events.append(ev)
            return ev

    def status(self) -> Dict[str, Any]:
        with self.lock:
            now_s = int(time.monotonic() - self.mono_t0)
            recent = self.buckets.get(max(0, now_s - 1), {})
            return {
                "t_s": round(time.monotonic() - self.mono_t0, 2),
                "phase": self.current_phase,
                "fill_enabled": self.fill_enabled,
                "totals": dict(self.totals),
                "last_sec": {
                    "svc_w_ok": recent.get("svc_w_ok", 0),
                    "svc_r_ok": recent.get("svc_r_ok", 0),
                    "svc_err": recent.get("svc_err", 0),
                    "fill_w_ok": recent.get("fill_w_ok", 0),
                    "fill_bytes": recent.get("fill_bytes", 0),
                    "w_p50_ms": percentile(recent.get("w_lat_ms", []), 0.50),
                    "w_p99_ms": percentile(recent.get("w_lat_ms", []), 0.99),
                    "r_p50_ms": percentile(recent.get("r_lat_ms", []), 0.50),
                    "r_p99_ms": percentile(recent.get("r_lat_ms", []), 0.99),
                },
            }

    def finish(self) -> Dict[str, Any]:
        self.stop_ev.set()
        for th in self.threads:
            th.join(timeout=5.0)
        with self.lock:
            timeline = []
            by_phase: Dict[str, Dict[str, Any]] = {}
            for sec in sorted(self.buckets.keys()):
                b = self.buckets[sec]
                ph = b["phase"]
                entry = {
                    "sec": sec,
                    "phase": ph,
                    "svc_w_ok": b["svc_w_ok"],
                    "svc_r_ok": b["svc_r_ok"],
                    "svc_err": b["svc_err"],
                    "svc_oom": b["svc_oom"],
                    "hot_hits": b["hot_hits"],
                    "hot_misses": b["hot_misses"],
                    "fill_w_ok": b["fill_w_ok"],
                    "fill_mib": round(b["fill_bytes"] / (1024 * 1024), 3),
                    "fill_err": b["fill_err"],
                    "fill_oom": b["fill_oom"],
                    "w_p50_ms": percentile(b["w_lat_ms"], 0.50),
                    "w_p99_ms": percentile(b["w_lat_ms"], 0.99),
                    "r_p50_ms": percentile(b["r_lat_ms"], 0.50),
                    "r_p99_ms": percentile(b["r_lat_ms"], 0.99),
                    "err_samples": b["err_samples"],
                }
                timeline.append(entry)
                pa = by_phase.setdefault(
                    ph,
                    {
                        "secs": 0,
                        "svc_w_ok": 0,
                        "svc_r_ok": 0,
                        "svc_err": 0,
                        "svc_oom": 0,
                        "hot_hits": 0,
                        "hot_misses": 0,
                        "fill_w_ok": 0,
                        "fill_bytes": 0,
                        "fill_err": 0,
                        "fill_oom": 0,
                        "w_lat": [],
                        "r_lat": [],
                        "err_samples": [],
                    },
                )
                pa["secs"] += 1
                pa["svc_w_ok"] += b["svc_w_ok"]
                pa["svc_r_ok"] += b["svc_r_ok"]
                pa["svc_err"] += b["svc_err"]
                pa["svc_oom"] += b["svc_oom"]
                pa["hot_hits"] += b["hot_hits"]
                pa["hot_misses"] += b["hot_misses"]
                pa["fill_w_ok"] += b["fill_w_ok"]
                pa["fill_bytes"] += b["fill_bytes"]
                pa["fill_err"] += b["fill_err"]
                pa["fill_oom"] += b["fill_oom"]
                pa["w_lat"].extend(b["w_lat_ms"])
                pa["r_lat"].extend(b["r_lat_ms"])
                for es in b["err_samples"]:
                    if len(pa["err_samples"]) < 10 and es not in pa["err_samples"]:
                        pa["err_samples"].append(es)

            phase_summary = {}
            for ph, pa in by_phase.items():
                secs = max(1, pa["secs"])
                hot_tot = pa["hot_hits"] + pa["hot_misses"]
                phase_summary[ph] = {
                    "duration_s": pa["secs"],
                    "svc_ops_s": round((pa["svc_w_ok"] + pa["svc_r_ok"]) / secs, 1),
                    "svc_w_ok": pa["svc_w_ok"],
                    "svc_r_ok": pa["svc_r_ok"],
                    "svc_err": pa["svc_err"],
                    "svc_oom": pa["svc_oom"],
                    "hot_hit_pct": round((100.0 * pa["hot_hits"] / hot_tot), 2) if hot_tot > 0 else 100.0,
                    "fill_w_ok": pa["fill_w_ok"],
                    "fill_mib": round(pa["fill_bytes"] / (1024 * 1024), 2),
                    "fill_err": pa["fill_err"],
                    "fill_oom": pa["fill_oom"],
                    "w_p50_ms": percentile(pa["w_lat"], 0.50),
                    "w_p99_ms": percentile(pa["w_lat"], 0.99),
                    "r_p50_ms": percentile(pa["r_lat"], 0.50),
                    "r_p99_ms": percentile(pa["r_lat"], 0.99),
                    "err_samples": pa["err_samples"],
                }

            return {
                "wall_t0": self.wall_t0,
                "service_target": f"{self.service_host}:{self.service_port}",
                "totals": dict(self.totals),
                "phase_events": list(self.phase_events),
                "phase_summary": phase_summary,
                "timeline_1s": timeline,
            }


class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--service-host", required=True)
    ap.add_argument("--service-port", type=int, default=6379)
    ap.add_argument("--service-workers", type=int, default=8)
    ap.add_argument("--fill-workers", type=int, default=4)
    ap.add_argument("--hot-keys", type=int, default=200)
    ap.add_argument("--payload-kb", type=int, default=16)
    ap.add_argument("--http-port", type=int, default=8080)
    args = ap.parse_args()

    eng = StressEngine(
        service_host=args.service_host,
        service_port=args.service_port,
        service_workers=args.service_workers,
        fill_workers=args.fill_workers,
        hot_keys=args.hot_keys,
        payload_kb=args.payload_kb,
    )
    seeded = eng.seed_hot_keys()
    print(f"[stress-worker] seeded {seeded}/{args.hot_keys} hot keys via {args.service_host}:{args.service_port}", flush=True)
    eng.start()

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *a: Any) -> None:
            pass

        def _send_json(self, obj: Any, code: int = 200) -> None:
            body = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            u = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(u.query)
            if u.path == "/status":
                self._send_json(eng.status())
                return
            if u.path == "/phase":
                name = qs.get("name", ["unnamed"])[0]
                fill_raw = qs.get("fill", [None])[0]
                fill_b = None if fill_raw is None else (fill_raw in ("1", "true", "yes"))
                pkb = int(qs["payload_kb"][0]) if "payload_kb" in qs else None
                pms = float(qs["fill_pause_ms"][0]) if "fill_pause_ms" in qs else None
                self._send_json(eng.set_phase(name, fill_b, pkb, pms))
                return
            if u.path == "/finish":
                self._send_json(eng.finish())
                return
            self._send_json({"error": "not found"}, 404)

    srv = ThreadingHTTPServer(("0.0.0.0", args.http_port), Handler)
    print(f"[stress-worker] HTTP control listening on :{args.http_port}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
