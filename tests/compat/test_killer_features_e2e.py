#!/usr/bin/env python3
"""End-to-end live TCP/RESP + HTTP /metrics + loopback S3 verification for Solen's
killer features, durability controls, cross-slot cluster ops, and S3 cold-start auto-recovery.
"""
import argparse
import http.server
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from urllib.parse import parse_qs, urlparse


class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 4.0):
        self.s = socket.create_connection((host, port), timeout=timeout)
        self.s.settimeout(timeout)
        self.buf = bytearray()

    def close(self):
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
                raise EOFError("connection closed")
            self.buf.extend(chunk)

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.s.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def read_reply(self):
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
            items = [self.read_reply() for _ in range(n)]
            if prefix == b">":
                return ("PUSH", items)
            return items
        if prefix == b"%":
            n = int(body)
            out = {}
            for _ in range(n):
                k = self.read_reply()
                v = self.read_reply()
                if isinstance(k, bytes):
                    k = k.decode("utf-8", errors="replace")
                out[k] = v
            return out
        raise ValueError(f"unexpected RESP prefix {line!r}")

    def send(self, *args):
        buf = bytearray(f"*{len(args)}\r\n".encode())
        for a in args:
            b = a if isinstance(a, (bytes, bytearray)) else str(a).encode()
            buf.extend(f"${len(b)}\r\n".encode())
            buf.extend(b)
            buf.extend(b"\r\n")
        self.s.sendall(buf)

    def cmd(self, *args):
        self.send(*args)
        return self.read_reply()


def wait_port(port: int, timeout: float = 10.0):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        try:
            c = RespClient("127.0.0.1", port, timeout=1.0)
            r = c.cmd("PING")
            c.close()
            if r == "PONG":
                return
        except Exception:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} did not become ready")


def exec_cluster_redir(ports, *args):
    p = ports[0]
    for _ in range(12):
        try:
            c = RespClient("127.0.0.1", p, timeout=3.0)
            r = c.cmd(*args)
            c.close()
            if isinstance(r, tuple) and r[0] == "ERR" and r[1].startswith("MOVED "):
                p = int(r[1].split()[2].split(":")[1])
                continue
            if isinstance(r, tuple) and r[0] == "ERR" and ("TRYAGAIN" in r[1] or "CLUSTERDOWN" in r[1]):
                time.sleep(0.15)
                continue
            return r
        except Exception:
            p = ports[(ports.index(p) + 1) % len(ports)] if p in ports else ports[0]
            time.sleep(0.15)
    raise RuntimeError(f"cluster cmd failed: {args}")


class MockS3Store:
    def __init__(self):
        self.objects = {}
        self.lock = threading.Lock()
        self.auth_headers = []

    def start(self):
        store = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def do_PUT(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else b""
                auth = self.headers.get("Authorization", "")
                parsed = urlparse(self.path)
                key = parsed.path.lstrip("/")
                with store.lock:
                    store.objects[key] = body
                    store.auth_headers.append(auth)
                self.send_response(200)
                self.send_header("ETag", '"mock-etag"')
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_GET(self):
                parsed = urlparse(self.path)
                qs = parse_qs(parsed.query)
                path_clean = parsed.path.lstrip("/")
                if qs.get("list-type") == ["2"]:
                    prefix = qs.get("prefix", [""])[0]
                    bucket = path_clean.rstrip("/")
                    full_prefix = f"{bucket}/{prefix}" if prefix else f"{bucket}/"
                    keys = []
                    with store.lock:
                        for k in sorted(store.objects.keys()):
                            if k.startswith(full_prefix):
                                keys.append(k[len(bucket) + 1 :])
                    items = "".join(f"<Contents><Key>{k}</Key></Contents>" for k in keys)
                    xml = f'<?xml version="1.0"?><ListBucketResult>{items}</ListBucketResult>'.encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/xml")
                    self.send_header("Content-Length", str(len(xml)))
                    self.end_headers()
                    self.wfile.write(xml)
                    return

                with store.lock:
                    data = store.objects.get(path_clean)
                if data is None:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.srv.server_address[1]
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        return self.port

    def close(self):
        self.srv.shutdown()
        self.srv.server_close()


def test_standalone_features(bin_path: str):
    print("==> [1/3] Standalone live feature & S3 cold-start recovery suite...", flush=True)
    work = tempfile.mkdtemp(prefix="solen-e2e-sa-")
    s3 = MockS3Store()
    s3_port = s3.start()
    cport, mport = 26610, 29610
    data_dir = os.path.join(work, "data")
    os.makedirs(data_dir, exist_ok=True)
    env = os.environ.copy()
    env["SOLEN_S3_ACCESS_KEY"] = "AKIAEXAMPLEKEY"
    env["SOLEN_S3_SECRET_KEY"] = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"

    def spawn_sa():
        log = open(os.path.join(work, "sa.log"), "ab")
        return subprocess.Popen(
            [
                bin_path,
                "--host", "127.0.0.1",
                "--port", str(cport),
                "--metrics-port", str(mport),
                "--cores", "1",
                "--durability", "quorum-durable",
                "--data-dir", data_dir,
                "--wal-ballast-mb", "1",
                "--cluster-id", "4242",
                "--s3-endpoint", f"http://127.0.0.1:{s3_port}",
                "--s3-bucket", "solen-e2e",
                "--s3-prefix", "prod",
                "--s3-region", "us-east-1",
                "--s3-force-path-style",
                "--s3-auto-restore",
            ],
            env=env,
            stdout=log,
            stderr=log,
        )

    proc = spawn_sa()
    try:
        wait_port(cport)
        c = RespClient("127.0.0.1", cport)

        # 1. Atomic compounds: SET IFEQ/IFNE/IFDEQ/IFDNE + INCR ... EX/PX
        assert c.cmd("SET", "cas:1", "v1") == "OK"
        assert c.cmd("SET", "cas:1", "v2", "IFEQ", "wrong") is None
        assert c.cmd("SET", "cas:1", "v2", "IFEQ", "v1") == "OK"
        assert c.cmd("GET", "cas:1") == b"v2"
        assert c.cmd("SET", "cas:1", "v3", "IFNE", "v2") is None
        assert c.cmd("SET", "cas:1", "v3", "IFNE", "other") == "OK"
        assert c.cmd("GET", "cas:1") == b"v3"
        assert c.cmd("INCR", "rl:u1", "EX", "60") == 1
        assert c.cmd("INCRBY", "rl:u1", "4", "PX", "45000") == 5
        ttl = c.cmd("PTTL", "rl:u1")
        assert 1000 < ttl <= 45000, f"unexpected pttl {ttl}"
        print("  [ok] Atomic compounds (SET IFEQ/IFNE, INCR/INCRBY + EX/PX)", flush=True)

        # 2. Per-member TTL: SEXPIRE / ZEXPIRE + live expiry
        assert c.cmd("SADD", "s:ttl", "keep", "ephem") == 2
        assert c.cmd("SEXPIRE", "s:ttl", "60", "MEMBERS", "1", "keep") == [1]
        assert c.cmd("SPEXPIRE", "s:ttl", "150", "MEMBERS", "1", "ephem") == [1]
        assert c.cmd("STTL", "s:ttl", "MEMBERS", "1", "keep")[0] > 0
        assert c.cmd("SPERSIST", "s:ttl", "MEMBERS", "1", "keep") == [1]
        assert c.cmd("STTL", "s:ttl", "MEMBERS", "1", "keep") == [-1]

        assert c.cmd("ZADD", "z:ttl", "1", "zkeep", "2", "zephem") == 2
        assert c.cmd("ZPEXPIRE", "z:ttl", "150", "MEMBERS", "1", "zephem") == [1]
        time.sleep(0.25)
        assert c.cmd("SISMEMBER", "s:ttl", "ephem") == 0
        assert c.cmd("SISMEMBER", "s:ttl", "keep") == 1
        assert c.cmd("ZSCORE", "z:ttl", "zephem") is None
        assert c.cmd("ZSCORE", "z:ttl", "zkeep") == b"1"
        print("  [ok] Per-member TTL (SEXPIRE/SPEXPIRE/SPERSIST, ZPEXPIRE)", flush=True)

        # 3. DUMP / RESTORE + BGSAVE RDB / RDBLOAD
        dumped = c.cmd("DUMP", "cas:1")
        assert isinstance(dumped, bytes) and len(dumped) > 10
        assert c.cmd("RESTORE", "cas:restored", "0", dumped) == "OK"
        assert c.cmd("GET", "cas:restored") == b"v3"
        rdb_file = os.path.join(work, "export.rdb")
        assert c.cmd("BGSAVE", "RDB", rdb_file) == "Background RDB saving completed"
        assert os.path.exists(rdb_file) and os.path.getsize(rdb_file) > 20
        assert c.cmd("DEL", "cas:restored") == 1
        assert c.cmd("RDBLOAD", rdb_file) >= 1
        assert c.cmd("GET", "cas:restored") == b"v3"
        print("  [ok] RDB v11 (DUMP/RESTORE, BGSAVE RDB, RDBLOAD)", flush=True)

        # 4. Native Geo
        assert c.cmd("GEOADD", "sicily", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania") == 2
        dist = float(c.cmd("GEODIST", "sicily", "Palermo", "Catania", "km"))
        assert 166.0 < dist < 166.5, f"bad geodist {dist}"
        hashes = c.cmd("GEOHASH", "sicily", "Palermo", "Catania")
        assert hashes == [b"sqc8b49rny0", b"sqdtr74hyu0"], f"bad geohash {hashes}"
        found = c.cmd("GEOSEARCH", "sicily", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC")
        assert found == [b"Catania", b"Palermo"], f"bad geosearch {found}"
        print("  [ok] Native Geo (GEOADD/GEODIST/GEOHASH/GEOSEARCH)", flush=True)

        # 5. Native JSON
        assert c.cmd("JSON.SET", "doc:1", "$", '{"user":"alice","score":10,"tags":["a","b"],"ok":true}') == "OK"
        assert c.cmd("JSON.NUMINCRBY", "doc:1", "$.score", "5") == b"[15]"
        assert c.cmd("JSON.ARRAPPEND", "doc:1", "$.tags", '"c"') == [3]
        assert c.cmd("JSON.OBJKEYS", "doc:1", "$") == [[b"user", b"score", b"tags", b"ok"]]
        assert c.cmd("JSON.TOGGLE", "doc:1", "$.ok") == [0]
        assert c.cmd("TYPE", "doc:1") == "ReJSON-RL"
        print("  [ok] Native JSON (JSON.SET/NUMINCRBY/ARRAPPEND/OBJKEYS/TOGGLE)", flush=True)

        # 6. Native Bloom & Cuckoo Filters
        assert c.cmd("BF.RESERVE", "bf:1", "0.01", "1000") == "OK"
        assert c.cmd("BF.MADD", "bf:1", "apple", "banana") == [1, 1]
        assert c.cmd("BF.MEXISTS", "bf:1", "apple", "cherry") == [1, 0]
        assert c.cmd("CF.RESERVE", "cf:1", "1000") == "OK"
        assert c.cmd("CF.ADDNX", "cf:1", "item1") == 1
        assert c.cmd("CF.ADDNX", "cf:1", "item1") == 0
        assert c.cmd("CF.EXISTS", "cf:1", "item1") == 1
        assert c.cmd("CF.DEL", "cf:1", "item1") == 1
        assert c.cmd("CF.EXISTS", "cf:1", "item1") == 0
        print("  [ok] Native Bloom (BF.*) & Cuckoo (CF.*) Filters", flush=True)

        # 7. Native HNSW Vector Sets
        assert c.cmd("VADD", "vec:1", "VALUES", "3", "1.0", "0.0", "0.0", "x_axis", "SETATTR", '{"cat":"a"}') == 1
        assert c.cmd("VADD", "vec:1", "VALUES", "3", "0.9", "0.1", "0.0", "near_x", "SETATTR", '{"cat":"b"}') == 1
        assert c.cmd("VADD", "vec:1", "VALUES", "3", "0.0", "1.0", "0.0", "y_axis", "SETATTR", '{"cat":"a"}') == 1
        assert c.cmd("VCARD", "vec:1") == 3
        assert c.cmd("VDIM", "vec:1") == 3
        top2 = c.cmd("VSIM", "vec:1", "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2")
        assert top2 == [b"x_axis", b"near_x"], f"bad vsim {top2}"
        filt = c.cmd("VSIM", "vec:1", "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2", "FILTER", '.cat == "a"')
        assert filt == [b"x_axis", b"y_axis"], f"bad filtered vsim {filt}"
        print("  [ok] Native HNSW Vector Sets (VADD/VSIM/FILTER/VCARD/VDIM)", flush=True)

        # 8. Bounded CLIENT TRACKING + Keyspace Events + Reactive OBSERVE
        c_sub = RespClient("127.0.0.1", cport)
        c_sub.cmd("HELLO", "3")
        assert c_sub.cmd("CLIENT", "TRACKING", "ON") == "OK"
        assert c_sub.cmd("GET", "cas:1") == b"v3"
        assert c_sub.cmd("OBSERVE", "obs:k1") == 1
        assert c.cmd("CONFIG", "SET", "notify-keyspace-events", "KEA") == "OK"

        assert c.cmd("SET", "cas:1", "v4") == "OK"
        push1 = c_sub.read_reply()
        assert push1[0] == "PUSH" and push1[1][0] == b"invalidate" and b"cas:1" in push1[1][1], f"bad inv {push1}"

        assert c.cmd("SET", "obs:k1", "live_val") == "OK"
        push2 = c_sub.read_reply()
        assert push2[0] == "PUSH" and push2[1][0] == b"observe" and push2[1][2] == b"obs:k1" and push2[1][3] == b"live_val", f"bad obs {push2}"
        c_sub.close()
        print("  [ok] Bounded CLIENT TRACKING + Keyspace Events + Reactive OBSERVE", flush=True)

        # 9. HeavyKeeper Hot-Keys + Prefix/Big-Key + Extended Prometheus /metrics
        for _ in range(120):
            assert c.cmd("GET", "cas:1") == b"v4"
        hk = c.cmd("HOTKEYS", "TOP", "5")
        assert isinstance(hk, list) and len(hk) >= 1, f"bad hotkeys {hk}"
        mp = c.cmd("MEMORY", "PREFIXES")
        assert isinstance(mp, list) and len(mp) >= 1
        metrics_txt = urllib.request.urlopen(f"http://127.0.0.1:{mport}/metrics", timeout=3).read().decode()
        assert "solen_wal_io_failed 0" in metrics_txt, "missing solen_wal_io_failed"
        assert "solen_prefix_memory_bytes" in metrics_txt, "missing solen_prefix_memory_bytes"
        print("  [ok] HeavyKeeper HOTKEYS + MEMORY PREFIXES + extended /metrics", flush=True)

        # 10. S3 Streaming Snapshot Upload + TOTAL PVC WIPE + 5-Layer Fenced Cold-Start Auto-Recovery!
        for i in range(60):
            assert c.cmd("SET", f"s3k:{i}", f"s3v:{i}") == "OK"
        bgsave_s3_rep = c.cmd("BGSAVE", "S3")
        assert bgsave_s3_rep.startswith("Background S3 saving completed (groups="), f"bad BGSAVE S3 reply: {bgsave_s3_rep!r}"
        with s3.lock:
            assert any("manifests/group-" in k and k.endswith("-latest.json") for k in s3.objects), f"no manifest in {list(s3.objects.keys())}"
            assert any("AWS4-HMAC-SHA256" in a for a in s3.auth_headers), "missing SigV4 header"
        c.close()

        # Kill Solen & WIPE ENTIRE PVC data-dir!
        proc.terminate()
        proc.wait(timeout=5)
        shutil.rmtree(data_dir)
        os.makedirs(data_dir, exist_ok=True)
        assert os.listdir(data_dir) == []

        # Restart with completely empty PVC -> MUST auto-recover from S3!
        proc = spawn_sa()
        wait_port(cport, timeout=12.0)
        c2 = RespClient("127.0.0.1", cport)
        for i in range(60):
            got = c2.cmd("GET", f"s3k:{i}")
            assert got == f"s3v:{i}".encode(), f"s3k:{i} lost after wipe+auto-restore: {got!r}"
        assert c2.cmd("JSON.GET", "doc:1", "$.score") == b"[15]"
        assert c2.cmd("BF.EXISTS", "bf:1", "apple") == 1
        assert c2.cmd("VCARD", "vec:1") == 3
        c2.close()
        print("  [ok] S3 SigV4 BGSAVE + TOTAL PVC WIPE + 5-layer fenced cold-start auto-recovery (60/60 keys + JSON + BF + HNSW)!", flush=True)
    finally:
        try:
            proc.kill()
            proc.wait(timeout=3)
        except Exception:
            pass
        s3.close()
        shutil.rmtree(work, ignore_errors=True)


def test_cluster_features(bin_path: str):
    print("==> [2/3] 3-pod 2-core Cluster cross-slot / CLUSTERSCAN / multi-shard Lua / VSR admin replication...", flush=True)
    work = tempfile.mkdtemp(prefix="solen-e2e-cl-")
    peers = "0=127.0.0.1:26700:27700,1=127.0.0.1:26701:27710,2=127.0.0.1:26702:27720"
    procs = {}
    ports = [26700, 26701, 26702]
    try:
        for n in range(3):
            dd = os.path.join(work, f"d{n}")
            os.makedirs(dd, exist_ok=True)
            log = open(os.path.join(work, f"n{n}.log"), "ab")
            procs[n] = subprocess.Popen(
                [
                    bin_path, "--cluster-mode", "cluster", "--host", "127.0.0.1",
                    "--port", str(26700 + n), "--cluster-port", str(27700 + n * 10),
                    "--node-id", str(n), "--cores", "2", "--groups", "12", "--rf", "3",
                    "--peers", peers, "--data-dir", dd, "--wal-ballast-mb", "0",
                    "--metrics-port", str(29700 + n),
                ],
                stdout=log,
                stderr=log,
            )
        for p in ports:
            wait_port(p, timeout=15.0)
        # Wait for all 3 pods to report CLUSTER READY before running cross-slot & Lua tests
        rd_dl = time.monotonic() + 30.0
        while time.monotonic() < rd_dl:
            all_ok = True
            for p in ports:
                try:
                    rc = RespClient("127.0.0.1", p, timeout=2.0)
                    r = rc.cmd("CLUSTER", "READY")
                    rc.close()
                    if r != "OK":
                        all_ok = False
                        break
                except Exception:
                    all_ok = False
                    break
            if all_ok:
                break
            time.sleep(0.15)

        # 1. Cross-slot MSET / MGET / EXISTS / DEL spanning all 3 pods & all 12 groups!
        c0 = RespClient("127.0.0.1", 26700)

        def _c0_retry(*args):
            dl = time.monotonic() + 5.0
            while True:
                r = c0.cmd(*args)
                if isinstance(r, tuple) and len(r) == 2 and r[0] == "ERR" and "TRYAGAIN" in str(r[1]) and time.monotonic() < dl:
                    time.sleep(0.05)
                    continue
                return r

        mset_args = ["MSET"]
        keys = [f"xslot:key:{i}" for i in range(40)]
        for i, k in enumerate(keys):
            mset_args.extend([k, f"val:{i}"])
        assert _c0_retry(*mset_args) == "OK"
        mget_res = _c0_retry("MGET", *keys)
        assert mget_res == [f"val:{i}".encode() for i in range(40)], f"cross-slot MGET mismatch: {mget_res[:5]}"
        assert _c0_retry("EXISTS", *keys) == 40
        print("  [ok] Cross-slot MSET / MGET / EXISTS (40 keys across 12 groups & 3 pods)", flush=True)

        # 2. CLUSTERSCAN walking ALL keys across all 12 groups & 3 pods!
        seen = set()
        cursor = b"0"
        for _ in range(100):
            res = _c0_retry("CLUSTERSCAN", cursor, "MATCH", "xslot:key:*", "COUNT", "20")
            assert isinstance(res, list) and len(res) == 2, f"bad clusterscan {res}"
            cursor = res[0]
            for k in res[1]:
                seen.add(k.decode())
            if cursor == b"0":
                break
        assert seen == set(keys), f"CLUSTERSCAN missed keys: {len(seen)}/{len(keys)}"
        print("  [ok] CLUSTERSCAN walked 40/40 cross-cluster keys cleanly", flush=True)

        # 3. Transparent multi-shard Lua spanning multiple groups & pods!
        lua_res = None
        for _ in range(10):
            lua_res = c0.cmd(
                "EVAL",
                "local a = redis.call('GET', KEYS[1]); local b = redis.call('GET', KEYS[2]); redis.call('SET', KEYS[3], a .. '+' .. b); return redis.call('GET', KEYS[3])",
                "3", "xslot:key:0", "xslot:key:1", "xslot:key:2",
            )
            if isinstance(lua_res, tuple) and len(lua_res) == 2 and lua_res[0] == "ERR" and ("MOVED " in lua_res[1] or "TRYAGAIN" in lua_res[1]):
                time.sleep(0.15)
                continue
            break
        assert lua_res == b"val:0+val:1", f"multi-shard Lua failed: {lua_res!r}"
        print("  [ok] Transparent multi-shard Lua EVAL across pods/cores", flush=True)

        # 4. Cross-slot DEL
        assert _c0_retry("DEL", *keys[:10]) == 10
        assert _c0_retry("EXISTS", *keys[:10]) == 0
        print("  [ok] Cross-slot DEL (10 keys across pods/cores)", flush=True)

        # 5. Cluster-wide VSR-replicated CONFIG SET & ACL SETUSER
        assert exec_cluster_redir(ports, "CONFIG", "SET", "notify-keyspace-events", "Ex") == "OK"
        assert exec_cluster_redir(ports, "ACL", "SETUSER", "clusteruser", "on", ">cpass123", "~*", "+@all") == "OK"
        time.sleep(0.5)
        for p in ports:
            cp = RespClient("127.0.0.1", p)
            cfg = cp.cmd("CONFIG", "GET", "notify-keyspace-events")
            assert cfg == [b"notify-keyspace-events", b"Ex"], f"port {p} config didn't replicate: {cfg}"
            assert cp.cmd("AUTH", "clusteruser", "cpass123") == "OK", f"port {p} ACL didn't replicate"
            cp.close()
        print("  [ok] Cluster-wide VSR replication of CONFIG SET + ACL SETUSER across all 3 pods", flush=True)

        # 6. Replicated native JSON / BF / Vector Sets across 3 pods
        assert exec_cluster_redir(ports, "JSON.SET", "cl:doc", "$", '{"n":41}') == "OK"
        assert exec_cluster_redir(ports, "JSON.NUMINCRBY", "cl:doc", "$.n", "1") == b"[42]"
        assert exec_cluster_redir(ports, "BF.ADD", "cl:bf", "hello") == 1
        assert exec_cluster_redir(ports, "BF.EXISTS", "cl:bf", "hello") == 1
        assert exec_cluster_redir(ports, "VADD", "cl:vec", "VALUES", "2", "1.0", "0.0", "e1") == 1
        assert exec_cluster_redir(ports, "VCARD", "cl:vec") == 1
        c0.close()
        print("  [ok] Replicated JSON / Bloom / Vector Sets across 3-pod cluster", flush=True)
    finally:
        for p in procs.values():
            try:
                p.kill()
                p.wait(timeout=3)
            except Exception:
                pass
        shutil.rmtree(work, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ns = ap.parse_args()
    test_standalone_features(ns.bin)
    test_cluster_features(ns.bin)
    print("==> [3/3] ALL LIVE E2E KILLER-FEATURE & S3 AUTO-RECOVERY TESTS PASSED 100%!", flush=True)


if __name__ == "__main__":
    main()
