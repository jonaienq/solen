#!/usr/bin/env bash
# Multi-SDK Docker compatibility verification for solen.
# Runs official redis-py (python:3.12-slim), ioredis (node:22-slim), and
# go-redis (golang:1.23-alpine) against a live HOST:PORT in standalone or cluster mode.
#
# Usage:
#   ./tests/compat/test_clients_docker.sh [--mode standalone|cluster] [--suite core|extended|all] \
#       [--clients python,node,go] [--network host|bridge] <HOST:PORT> [standalone|cluster]
#
# Examples:
#   ./tests/compat/test_clients_docker.sh 127.0.0.1:6379
#   ./tests/compat/test_clients_docker.sh --mode cluster --suite all 127.0.0.1:17000
#   ./tests/compat/test_clients_docker.sh --clients python,go --suite core 127.0.0.1:6379

set -euo pipefail

MODE="standalone"
SUITE="all"
CLIENTS="python,node,go"
NETWORK="auto"
TARGET=""

usage() {
  cat <<'EOF'
Usage: test_clients_docker.sh [OPTIONS] <HOST:PORT> [standalone|cluster]

Options:
  --mode standalone|cluster   Target server topology (default: standalone)
  --suite core|extended|all   Command suite to run (default: all)
  --clients LIST              Comma-separated SDKs: python,node,go (default: python,node,go)
  --network auto|host|bridge  Docker networking mode (default: auto)
  -h, --help                  Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)
      MODE="$2"
      shift 2
      ;;
    --suite)
      SUITE="$2"
      shift 2
      ;;
    --clients)
      CLIENTS="$2"
      shift 2
      ;;
    --network)
      NETWORK="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    -*)
      echo "ERROR: unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
    *)
      if [[ -z "$TARGET" ]]; then
        TARGET="$1"
      else
        MODE="$1"
      fi
      shift
      ;;
  esac
done

if [[ -z "$TARGET" || "$TARGET" != *:* ]]; then
  echo "ERROR: target HOST:PORT is required (e.g. 127.0.0.1:6379)" >&2
  usage >&2
  exit 2
fi

if [[ "$MODE" != "standalone" && "$MODE" != "cluster" ]]; then
  echo "ERROR: --mode must be standalone or cluster (got '$MODE')" >&2
  exit 2
fi

if [[ "$SUITE" != "core" && "$SUITE" != "extended" && "$SUITE" != "all" ]]; then
  echo "ERROR: --suite must be core, extended, or all (got '$SUITE')" >&2
  exit 2
fi

if ! command -v docker >/dev/null 2>&1; then
  echo "ERROR: docker CLI not found in PATH" >&2
  exit 2
fi

RAW_HOST="${TARGET%:*}"
PORT="${TARGET##*:}"

DOCKER_NET_ARGS=()
DOCKER_HOST="$RAW_HOST"
REMAP_LOOPBACK="0"

if [[ "$NETWORK" == "auto" ]]; then
  if [[ "$(uname -s)" == "Linux" ]]; then
    NETWORK="host"
  else
    NETWORK="bridge"
  fi
fi

if [[ "$NETWORK" == "host" ]]; then
  DOCKER_NET_ARGS+=(--network host)
else
  DOCKER_NET_ARGS+=(--add-host=host.docker.internal:host-gateway)
  if [[ "$RAW_HOST" == "127.0.0.1" || "$RAW_HOST" == "localhost" ]]; then
    DOCKER_HOST="host.docker.internal"
    REMAP_LOOPBACK="1"
  fi
fi

echo "=== solen Multi-SDK Docker Compatibility Check ==="
echo "Target: ${RAW_HOST}:${PORT} (container host=${DOCKER_HOST}, mode=${MODE}, suite=${SUITE}, network=${NETWORK})"

TMP_WORK="$(mktemp -d)"
cleanup() {
  rm -rf "$TMP_WORK"
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# 1. Python redis-py test script (python:3.12-slim)
# ---------------------------------------------------------------------------
cat > "$TMP_WORK/test_redis_py.py" <<'PYEOF'
import hashlib
import math
import os
import sys
import threading
import time
import redis
from redis.cluster import RedisCluster

HOST = os.environ["SOLEN_HOST"]
PORT = int(os.environ["SOLEN_PORT"])
MODE = os.environ["SOLEN_MODE"]
SUITE = os.environ["SOLEN_SUITE"]
REMAP = os.environ.get("SOLEN_REMAP_LOOPBACK", "0") == "1"
PREFIX = f"dockerpy-{os.getpid()}"


def k(name: str, tag: str = "t") -> str:
    return f"{{{PREFIX}:{tag}}}:{name}"


def remap_addr(addr):
    h, p = addr
    if REMAP and h in ("127.0.0.1", "localhost"):
        return (HOST, p)
    return (h, p)


def make_client():
    if MODE == "cluster":
        kwargs = dict(host=HOST, port=PORT, decode_responses=False, socket_timeout=5.0)
        if REMAP:
            kwargs["address_remap"] = remap_addr
        return RedisCluster(**kwargs)
    return redis.Redis(host=HOST, port=PORT, decode_responses=False, socket_timeout=5.0)


def target_default(r):
    if MODE == "cluster":
        return {"target_nodes": r.get_default_node()}
    return {}


def main():
    r = make_client()
    try:
        # Core checks
        if SUITE in ("core", "all"):
            assert r.ping() is True
            assert r.execute_command("ECHO", b"hi-solen", **target_default(r)) == b"hi-solen"

            # Strings
            ks1, ks2, knum = k("s1", "s"), k("s2", "s"), k("num", "s")
            assert r.set(ks1, b"v1") is True
            assert r.get(ks1) == b"v1"
            assert r.set(ks1, b"no", nx=True) is None
            assert r.set(ks1, b"v2", xx=True, ex=60) is True
            assert 1 <= r.ttl(ks1) <= 60
            assert r.set(ks1, b"v3", keepttl=True) is True
            assert 1 <= r.ttl(ks1) <= 60
            assert r.getex(ks1, persist=True) == b"v3"
            assert r.ttl(ks1) == -1
            assert r.getdel(ks1) == b"v3"
            assert r.get(ks1) is None

            assert r.append(ks2, b"abc") == 3
            assert r.append(ks2, b"def") == 6
            assert r.strlen(ks2) == 6
            assert r.incr(knum) == 1
            assert r.incrby(knum, 9) == 10
            assert r.decr(knum) == 9
            assert r.decrby(knum, 4) == 5

            m1, m2 = k("m1", "m"), k("m2", "m")
            assert r.mset({m1: b"one", m2: b"two"}) is True
            assert r.mget([m1, m2]) == [b"one", b"two"]

            # Hashes + HEXPIRE/HPTTL
            kh = k("h1", "h")
            assert r.hset(kh, mapping={"a": "1", "b": "2"}) == 2
            assert r.hget(kh, "a") == b"1"
            assert r.hmget(kh, ["a", "z", "b"]) == [b"1", None, b"2"]
            assert r.hexists(kh, "b") is True
            assert r.hlen(kh) == 2
            assert set(r.hkeys(kh)) == {b"a", b"b"}
            assert set(r.hvals(kh)) == {b"1", b"2"}
            assert r.hgetall(kh) == {b"a": b"1", b"b": b"2"}
            assert r.execute_command("HEXPIRE", kh, "30", "FIELDS", "1", "a") == [1]
            pttls = r.execute_command("HPTTL", kh, "FIELDS", "2", "a", "b")
            assert 1 <= pttls[0] <= 30000 and pttls[1] == -1
            assert r.hdel(kh, "b") == 1

            # Lists
            kl = k("l1", "l")
            assert r.lpush(kl, "b", "a") == 2
            assert r.rpush(kl, "c") == 3
            assert r.lrange(kl, 0, -1) == [b"a", b"b", b"c"]
            assert r.llen(kl) == 3
            assert r.lindex(kl, 1) == b"b"
            assert r.lpop(kl) == b"a"
            assert r.rpop(kl) == b"c"

            # Sets
            ks = k("set1", "set")
            assert r.sadd(ks, "x", "y", "z") == 3
            assert r.scard(ks) == 3
            assert r.sismember(ks, "y") in (1, True)
            assert r.smembers(ks) == {b"x", b"y", b"z"}
            assert r.srem(ks, "y") == 1

            # Sorted Sets
            kz = k("z1", "z")
            assert r.zadd(kz, {"a": 1.0, "b": 2.0, "c": 3.0}) == 3
            assert r.zadd(kz, {"a": 9.0, "d": 4.0}, nx=True) == 1
            assert math.isclose(r.zscore(kz, "a"), 1.0)
            assert r.zadd(kz, {"a": 2.5}, xx=True, gt=True, ch=True) == 1
            assert math.isclose(r.zincrby(kz, 0.5, "a"), 3.0)
            assert r.zcard(kz) == 4
            assert r.zrank(kz, "b") == 0
            assert r.zrange(kz, 0, -1) == [b"b", b"a", b"c", b"d"]
            assert r.zrevrange(kz, 0, 0) == [b"d"]
            assert r.zrangebyscore(kz, 2.0, 3.5) == [b"b", b"a", b"c"]
            assert r.zrem(kz, "d") == 1

            # Pipeline + RENAME + SCAN
            p = r.pipeline(transaction=(MODE == "standalone"))
            kp = k("pipe", "p")
            p.set(kp, b"10")
            p.incr(kp)
            p.get(kp)
            pres = p.execute()
            assert pres[1] == 11 and pres[2] == b"11"

            kr1, kr2 = k("ren1", "r"), k("ren2", "r")
            r.set(kr1, b"moved")
            assert r.rename(kr1, kr2) is True
            assert r.get(kr2) == b"moved"

            for dk in (ks2, knum, m1, m2, kh, kl, ks, kz, kp, kr2):
                r.delete(dk)

        # Extended checks
        if SUITE in ("extended", "all"):
            kf = k("flt", "e")
            assert math.isclose(r.incrbyfloat(kf, 2.5), 2.5)
            kh = k("eh", "e")
            assert r.hincrby(kh, "n", 3) == 3
            assert math.isclose(r.hincrbyfloat(kh, "f", 1.5), 1.5)
            cur, data = r.hscan(kh, cursor=0, match="*")
            assert b"n" in data

            kl = k("el", "e")
            r.rpush(kl, "a", "b", "c", "d")
            assert r.lset(kl, 1, "B") is True
            assert r.ltrim(kl, 0, 2) is True
            assert r.lrem(kl, 1, "B") == 1
            assert r.blpop([kl], timeout=1) == (kl.encode(), b"a")
            assert r.brpop([kl], timeout=1) == (kl.encode(), b"c")

            s1, s2 = k("es1", "es"), k("es2", "es")
            r.sadd(s1, "a", "b", "c")
            r.sadd(s2, "b", "c", "d")
            assert r.sunion(s1, s2) == {b"a", b"b", b"c", b"d"}
            assert r.sinter(s1, s2) == {b"b", b"c"}
            assert r.sdiff(s1, s2) == {b"a"}
            assert r.srandmember(s1) in {b"a", b"b", b"c"}
            assert r.spop(s1) in {b"a", b"b", b"c"}

            kz = k("ez", "ez")
            r.zadd(kz, {"a": 1, "b": 2, "c": 3, "d": 4})
            assert r.zcount(kz, 2, 3) == 2
            assert r.zpopmin(kz, 1)[0][0] == b"a"
            assert r.zpopmax(kz, 1)[0][0] == b"d"
            assert r.zremrangebyscore(kz, 2, 2) == 1
            assert r.zremrangebyrank(kz, 0, 0) == 1

            # Streams
            kst = k("strm", "st")
            sid = r.xadd(kst, {"f": "v"}, id="1000-1")
            assert sid == b"1000-1"
            assert r.xlen(kst) == 1
            assert len(r.xrange(kst, "-", "+")) == 1
            assert len(r.xrevrange(kst, "+", "-")) == 1
            assert len(r.xread({kst: "0-0"}, count=1)) == 1
            r.xgroup_create(kst, "g1", id="0")
            assert len(r.xreadgroup("g1", "c1", {kst: ">"}, count=1)) == 1
            assert r.xack(kst, "g1", sid) == 1
            assert r.xdel(kst, sid) == 1

            # Bitmaps + HLL
            kb1, kb2, kbd = k("bm1", "bm"), k("bm2", "bm"), k("bmd", "bm")
            r.setbit(kb1, 2, 1)
            r.setbit(kb2, 2, 1)
            assert r.getbit(kb1, 2) == 1
            assert r.bitcount(kb1) == 1
            assert r.bitpos(kb1, 1) == 2
            r.bitop("AND", kbd, kb1, kb2)
            assert r.bitcount(kbd) == 1

            kh1, kh2, khm = k("pf1", "pf"), k("pf2", "pf"), k("pfm", "pf")
            r.pfadd(kh1, "a", "b", "c")
            r.pfadd(kh2, "c", "d", "e")
            assert r.pfcount(kh1) >= 2
            r.pfmerge(khm, kh1, kh2)
            assert r.pfcount(khm) >= 4

            # Lua scripting (Redlock release)
            klua = k("lock", "lua")
            lua_src = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end"
            r.set(klua, b"tok1")
            if MODE == "cluster":
                node = r.nodes_manager.get_node_from_slot(r.keyslot(klua))
                sha = r.execute_command("SCRIPT", "LOAD", lua_src, target_nodes=node)
                assert r.execute_command("EVALSHA", sha, 1, klua, "tok1", target_nodes=node) == 1
            else:
                sha = r.script_load(lua_src)
                assert r.script_exists(sha) == [True]
                assert r.evalsha(sha, 1, klua, "tok1") == 1

            # Pub/Sub
            ch = f"{PREFIX}:ps"
            if MODE == "cluster":
                def_node = r.get_default_node()
                ps = r.pubsub(node=def_node)
                ps.subscribe(ch)
                ps.get_message(timeout=1.0)
                r.execute_command("PUBLISH", ch, b"hello-ps", target_nodes=def_node)
            else:
                ps = r.pubsub()
                ps.subscribe(ch)
                ps.get_message(timeout=1.0)
                r.publish(ch, b"hello-ps")
            got = None
            for _ in range(10):
                m = ps.get_message(timeout=0.5)
                if m and m.get("type") == "message":
                    got = m.get("data")
                    break
            assert got == b"hello-ps", f"expected pubsub message, got {got!r}"
            ps.close()

            # SLOWLOG
            assert r.execute_command("SLOWLOG", "LEN", **target_default(r)) >= 0

            for dk in (kf, kh, s1, s2, kz, kst, kb1, kb2, kbd, kh1, kh2, khm):
                r.delete(dk)

        print(f"redis-py ({MODE}, suite={SUITE}): ALL CHECKS PASSED")
    finally:
        r.close()


if __name__ == "__main__":
    main()
PYEOF

# ---------------------------------------------------------------------------
# 2. Node.js ioredis test script (node:22-slim)
# ---------------------------------------------------------------------------
cat > "$TMP_WORK/test_ioredis.mjs" <<'JSEOF'
import assert from "node:assert/strict";
import Redis from "ioredis";

const HOST = process.env.SOLEN_HOST;
const PORT = Number(process.env.SOLEN_PORT);
const MODE = process.env.SOLEN_MODE;
const SUITE = process.env.SOLEN_SUITE;
const REMAP = process.env.SOLEN_REMAP_LOOPBACK === "1";
const PREFIX = `dockernode-${process.pid}`;

const k = (name, tag = "t") => `{${PREFIX}:${tag}}:${name}`;

function makeClient() {
  if (MODE === "cluster") {
    const opts = { redisOptions: { connectTimeout: 5000 } };
    if (REMAP) {
      opts.natMap = (addr) => {
        const [h, p] = addr.split(":");
        if (h === "127.0.0.1" || h === "localhost") {
          return { host: HOST, port: Number(p) };
        }
        return { host: h, port: Number(p) };
      };
    }
    return new Redis.Cluster([{ host: HOST, port: PORT }], opts);
  }
  return new Redis({ host: HOST, port: PORT, connectTimeout: 5000 });
}

async function run() {
  const r = makeClient();
  try {
    if (SUITE === "core" || SUITE === "all") {
      assert.equal(await r.ping(), "PONG");
      assert.equal(await r.echo("hi-node"), "hi-node");

      // Strings
      const ks1 = k("s1", "s");
      const ks2 = k("s2", "s");
      const knum = k("num", "s");
      assert.equal(await r.set(ks1, "v1"), "OK");
      assert.equal(await r.get(ks1), "v1");
      assert.equal(await r.set(ks1, "no", "NX"), null);
      assert.equal(await r.set(ks1, "v2", "XX", "EX", 60), "OK");
      const ttl1 = await r.ttl(ks1);
      assert.ok(ttl1 >= 1 && ttl1 <= 60);
      assert.equal(await r.set(ks1, "v3", "KEEPTTL"), "OK");
      assert.equal(await r.getex(ks1, "PERSIST"), "v3");
      assert.equal(await r.ttl(ks1), -1);
      assert.equal(await r.getdel(ks1), "v3");
      assert.equal(await r.get(ks1), null);

      assert.equal(await r.append(ks2, "foo"), 3);
      assert.equal(await r.append(ks2, "bar"), 6);
      assert.equal(await r.strlen(ks2), 6);
      assert.equal(await r.incr(knum), 1);
      assert.equal(await r.incrby(knum, 5), 6);
      assert.equal(await r.decr(knum), 5);
      assert.equal(await r.decrby(knum, 2), 3);

      const m1 = k("m1", "m");
      const m2 = k("m2", "m");
      assert.equal(await r.mset(m1, "a", m2, "b"), "OK");
      assert.deepEqual(await r.mget(m1, m2), ["a", "b"]);

      // Hashes + HEXPIRE / HPTTL
      const kh = k("h1", "h");
      assert.equal(await r.hset(kh, "f1", "1", "f2", "2"), 2);
      assert.equal(await r.hget(kh, "f1"), "1");
      assert.deepEqual(await r.hmget(kh, "f1", "missing", "f2"), ["1", null, "2"]);
      assert.equal(await r.hexists(kh, "f2"), 1);
      assert.equal(await r.hlen(kh), 2);
      assert.deepEqual((await r.hkeys(kh)).sort(), ["f1", "f2"]);
      assert.deepEqual((await r.hvals(kh)).sort(), ["1", "2"]);
      assert.deepEqual(await r.hgetall(kh), { f1: "1", f2: "2" });
      assert.deepEqual(await r.call("HEXPIRE", kh, "30", "FIELDS", "1", "f1"), [1]);
      const pttls = await r.call("HPTTL", kh, "FIELDS", "2", "f1", "f2");
      assert.ok(pttls[0] >= 1 && pttls[0] <= 30000 && pttls[1] === -1);
      assert.equal(await r.hdel(kh, "f2"), 1);

      // Lists
      const kl = k("l1", "l");
      assert.equal(await r.lpush(kl, "b", "a"), 2);
      assert.equal(await r.rpush(kl, "c"), 3);
      assert.deepEqual(await r.lrange(kl, 0, -1), ["a", "b", "c"]);
      assert.equal(await r.llen(kl), 3);
      assert.equal(await r.lindex(kl, 1), "b");
      assert.equal(await r.lpop(kl), "a");
      assert.equal(await r.rpop(kl), "c");

      // Sets
      const ks = k("set1", "set");
      assert.equal(await r.sadd(ks, "a", "b", "c"), 3);
      assert.equal(await r.scard(ks), 3);
      assert.equal(await r.sismember(ks, "b"), 1);
      assert.deepEqual((await r.smembers(ks)).sort(), ["a", "b", "c"]);
      assert.equal(await r.srem(ks, "b"), 1);

      // Sorted Sets
      const kz = k("z1", "z");
      assert.equal(await r.zadd(kz, 1, "a", 2, "b", 3, "c"), 3);
      assert.equal(await r.zadd(kz, "NX", 9, "a", 4, "d"), 1);
      assert.equal(Number(await r.zscore(kz, "a")), 1);
      assert.equal(await r.zadd(kz, "XX", "GT", "CH", 2.5, "a"), 1);
      assert.equal(Number(await r.zincrby(kz, 0.5, "a")), 3);
      assert.equal(await r.zcard(kz), 4);
      assert.equal(await r.zrank(kz, "b"), 0);
      assert.deepEqual(await r.zrange(kz, 0, -1), ["b", "a", "c", "d"]);
      assert.deepEqual(await r.zrevrange(kz, 0, 0), ["d"]);
      assert.deepEqual(await r.zrangebyscore(kz, 2, 3.5), ["b", "a", "c"]);
      assert.equal(await r.zrem(kz, "d"), 1);

      // Pipeline + RENAME
      const kp = k("pipe", "p");
      const pipe = r.pipeline();
      pipe.set(kp, "10");
      pipe.incr(kp);
      pipe.get(kp);
      const pres = await pipe.exec();
      assert.equal(pres[1][1], 11);
      assert.equal(pres[2][1], "11");

      const kr1 = k("ren1", "r");
      const kr2 = k("ren2", "r");
      await r.set(kr1, "ok");
      assert.equal(await r.rename(kr1, kr2), "OK");
      assert.equal(await r.get(kr2), "ok");

      for (const dk of [ks2, knum, m1, m2, kh, kl, ks, kz, kp, kr2]) {
        await r.del(dk);
      }
    }

    if (SUITE === "extended" || SUITE === "all") {
      const kf = k("flt", "e");
      assert.equal(Number(await r.incrbyfloat(kf, 3.5)), 3.5);

      const kh = k("eh", "e");
      assert.equal(await r.hincrby(kh, "n", 4), 4);
      assert.equal(Number(await r.hincrbyfloat(kh, "f", 1.25)), 1.25);
      const [, hitems] = await r.hscan(kh, "0", "MATCH", "*");
      assert.ok(hitems.includes("n"));

      const kl = k("el", "e");
      await r.rpush(kl, "a", "b", "c", "d");
      assert.equal(await r.lset(kl, 1, "B"), "OK");
      assert.equal(await r.ltrim(kl, 0, 2), "OK");
      assert.equal(await r.lrem(kl, 1, "B"), 1);
      assert.deepEqual(await r.blpop(kl, 1), [kl, "a"]);
      assert.deepEqual(await r.brpop(kl, 1), [kl, "c"]);

      const s1 = k("es1", "es");
      const s2 = k("es2", "es");
      await r.sadd(s1, "a", "b", "c");
      await r.sadd(s2, "b", "c", "d");
      assert.deepEqual((await r.sunion(s1, s2)).sort(), ["a", "b", "c", "d"]);
      assert.deepEqual((await r.sinter(s1, s2)).sort(), ["b", "c"]);
      assert.deepEqual(await r.sdiff(s1, s2), ["a"]);
      assert.ok(["a", "b", "c"].includes(await r.srandmember(s1)));
      assert.ok(["a", "b", "c"].includes(await r.spop(s1)));

      const kz = k("ez", "ez");
      await r.zadd(kz, 1, "a", 2, "b", 3, "c", 4, "d");
      assert.equal(await r.zcount(kz, 2, 3), 2);
      assert.equal((await r.zpopmin(kz, 1))[0], "a");
      assert.equal((await r.zpopmax(kz, 1))[0], "d");
      assert.equal(await r.zremrangebyscore(kz, 2, 2), 1);
      assert.equal(await r.zremrangebyrank(kz, 0, 0), 1);

      // Streams
      const kst = k("strm", "st");
      const sid = await r.xadd(kst, "1000-1", "k", "v");
      assert.equal(sid, "1000-1");
      assert.equal(await r.xlen(kst), 1);
      assert.equal((await r.xrange(kst, "-", "+")).length, 1);
      assert.equal((await r.xrevrange(kst, "+", "-")).length, 1);
      assert.equal((await r.xread("COUNT", 1, "STREAMS", kst, "0-0")).length, 1);
      assert.equal(await r.xgroup("CREATE", kst, "g1", "0"), "OK");
      assert.equal((await r.xreadgroup("GROUP", "g1", "c1", "COUNT", 1, "STREAMS", kst, ">")).length, 1);
      assert.equal(await r.xack(kst, "g1", sid), 1);
      assert.equal(await r.xdel(kst, sid), 1);

      // Bitmaps + HLL
      const kb1 = k("bm1", "bm");
      const kb2 = k("bm2", "bm");
      const kbd = k("bmd", "bm");
      await r.setbit(kb1, 2, 1);
      await r.setbit(kb2, 2, 1);
      assert.equal(await r.getbit(kb1, 2), 1);
      assert.equal(await r.bitcount(kb1), 1);
      assert.equal(await r.bitpos(kb1, 1), 2);
      await r.bitop("AND", kbd, kb1, kb2);
      assert.equal(await r.bitcount(kbd), 1);

      const kh1 = k("pf1", "pf");
      const kh2 = k("pf2", "pf");
      const khm = k("pfm", "pf");
      await r.pfadd(kh1, "a", "b", "c");
      await r.pfadd(kh2, "c", "d", "e");
      assert.ok((await r.pfcount(kh1)) >= 2);
      await r.pfmerge(khm, kh1, kh2);
      assert.ok((await r.pfcount(khm)) >= 4);

      // Lua scripting
      const klua = k("lock", "lua");
      await r.set(klua, "tok-js");
      const luaSrc = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end";
      assert.equal(await r.eval(luaSrc, 1, klua, "tok-js"), 1);

      for (const dk of [kf, kh, s1, s2, kz, kst, kb1, kb2, kbd, kh1, kh2, khm]) {
        await r.del(dk);
      }
    }

    console.log(`ioredis (${MODE}, suite=${SUITE}): ALL CHECKS PASSED`);
  } finally {
    await r.quit().catch(() => r.disconnect());
  }
}

run().catch((err) => {
  console.error("ioredis compat check failed:", err);
  process.exit(1);
});
JSEOF

# ---------------------------------------------------------------------------
# 3. Go go-redis/v9 test program (golang:1.23-alpine)
# ---------------------------------------------------------------------------
cat > "$TMP_WORK/main.go" <<'GOEOF'
package main

import (
	"context"
	"fmt"
	"math"
	"net"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

func must(err error, msg string) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "FAIL %s: %v\n", msg, err)
		os.Exit(1)
	}
}

func check(cond bool, msg string) {
	if !cond {
		fmt.Fprintf(os.Stderr, "FAIL assertion: %s\n", msg)
		os.Exit(1)
	}
}

func main() {
	host := os.Getenv("SOLEN_HOST")
	port := os.Getenv("SOLEN_PORT")
	mode := os.Getenv("SOLEN_MODE")
	suite := os.Getenv("SOLEN_SUITE")
	remap := os.Getenv("SOLEN_REMAP_LOOPBACK") == "1"
	prefix := fmt.Sprintf("dockergo-%d", os.Getpid())
	k := func(name, tag string) string {
		return fmt.Sprintf("{%s:%s}:%s", prefix, tag, name)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	addr := net.JoinHostPort(host, port)
	var rdb redis.UniversalClient
	if mode == "cluster" {
		opts := &redis.ClusterOptions{
			Addrs:       []string{addr},
			DialTimeout: 5 * time.Second,
			ReadTimeout: 5 * time.Second,
		}
		if remap {
			opts.Dialer = func(ctx context.Context, network, target string) (net.Conn, error) {
				h, p, err := net.SplitHostPort(target)
				if err == nil && (h == "127.0.0.1" || h == "localhost") {
					target = net.JoinHostPort(host, p)
				}
				var d net.Dialer
				return d.DialContext(ctx, network, target)
			}
		}
		rdb = redis.NewClusterClient(opts)
	} else {
		rdb = redis.NewClient(&redis.Options{
			Addr:        addr,
			DialTimeout: 5 * time.Second,
			ReadTimeout: 5 * time.Second,
		})
	}
	defer rdb.Close()

	if suite == "core" || suite == "all" {
		pong, err := rdb.Ping(ctx).Result()
		must(err, "PING")
		check(strings.EqualFold(pong, "PONG"), "PING reply")

		echo, err := rdb.Echo(ctx, "hi-go").Result()
		must(err, "ECHO")
		check(echo == "hi-go", "ECHO reply")

		// Strings
		ks1, ks2, knum := k("s1", "s"), k("s2", "s"), k("num", "s")
		must(rdb.Set(ctx, ks1, "v1", 0).Err(), "SET")
		val, err := rdb.Get(ctx, ks1).Result()
		must(err, "GET")
		check(val == "v1", "GET value")

		ok, err := rdb.SetNX(ctx, ks1, "no", 0).Result()
		must(err, "SETNX")
		check(!ok, "SETNX existing")

		ok, err = rdb.SetXX(ctx, ks1, "v2", 60*time.Second).Result()
		must(err, "SETXX EX")
		check(ok, "SETXX")
		ttl, err := rdb.TTL(ctx, ks1).Result()
		must(err, "TTL")
		check(ttl > 0 && ttl <= 60*time.Second, "TTL range")

		must(rdb.Set(ctx, ks1, "v3", redis.KeepTTL).Err(), "SET KEEPTTL")
		val, err = rdb.GetEx(ctx, ks1, 0).Result()
		must(err, "GETEX")
		check(val == "v3", "GETEX value")
		val, err = rdb.GetDel(ctx, ks1).Result()
		must(err, "GETDEL")
		check(val == "v3", "GETDEL value")

		n, err := rdb.Append(ctx, ks2, "abc").Result()
		must(err, "APPEND")
		check(n == 3, "APPEND len")
		n, err = rdb.StrLen(ctx, ks2).Result()
		must(err, "STRLEN")
		check(n == 3, "STRLEN")

		iv, err := rdb.Incr(ctx, knum).Result()
		must(err, "INCR")
		check(iv == 1, "INCR")
		iv, err = rdb.IncrBy(ctx, knum, 9).Result()
		must(err, "INCRBY")
		check(iv == 10, "INCRBY")
		iv, err = rdb.Decr(ctx, knum).Result()
		must(err, "DECR")
		check(iv == 9, "DECR")
		iv, err = rdb.DecrBy(ctx, knum, 4).Result()
		must(err, "DECRBY")
		check(iv == 5, "DECRBY")

		m1, m2 := k("m1", "m"), k("m2", "m")
		must(rdb.MSet(ctx, m1, "x", m2, "y").Err(), "MSET")
		mvals, err := rdb.MGet(ctx, m1, m2).Result()
		must(err, "MGET")
		check(len(mvals) == 2 && mvals[0] == "x" && mvals[1] == "y", "MGET vals")

		// Hashes + HEXPIRE / HPTTL
		kh := k("h1", "h")
		n, err = rdb.HSet(ctx, kh, "f1", "1", "f2", "2").Result()
		must(err, "HSET")
		check(n == 2, "HSET count")
		hv, err := rdb.HGet(ctx, kh, "f1").Result()
		must(err, "HGET")
		check(hv == "1", "HGET val")
		hm, err := rdb.HMGet(ctx, kh, "f1", "missing", "f2").Result()
		must(err, "HMGET")
		check(hm[0] == "1" && hm[1] == nil && hm[2] == "2", "HMGET")
		he, err := rdb.HExists(ctx, kh, "f2").Result()
		must(err, "HEXISTS")
		check(he, "HEXISTS")
		hl, err := rdb.HLen(ctx, kh).Result()
		must(err, "HLEN")
		check(hl == 2, "HLEN")
		hall, err := rdb.HGetAll(ctx, kh).Result()
		must(err, "HGETALL")
		check(hall["f1"] == "1" && hall["f2"] == "2", "HGETALL")
		_, err = rdb.Do(ctx, "HEXPIRE", kh, 30, "FIELDS", 1, "f1").Result()
		must(err, "HEXPIRE")
		_, err = rdb.Do(ctx, "HPTTL", kh, "FIELDS", 2, "f1", "f2").Result()
		must(err, "HPTTL")
		n, err = rdb.HDel(ctx, kh, "f2").Result()
		must(err, "HDEL")
		check(n == 1, "HDEL")

		// Lists
		kl := k("l1", "l")
		n, err = rdb.LPush(ctx, kl, "b", "a").Result()
		must(err, "LPUSH")
		check(n == 2, "LPUSH")
		n, err = rdb.RPush(ctx, kl, "c").Result()
		must(err, "RPUSH")
		check(n == 3, "RPUSH")
		lr, err := rdb.LRange(ctx, kl, 0, -1).Result()
		must(err, "LRANGE")
		check(len(lr) == 3 && lr[0] == "a" && lr[2] == "c", "LRANGE")
		li, err := rdb.LIndex(ctx, kl, 1).Result()
		must(err, "LINDEX")
		check(li == "b", "LINDEX")
		lp, err := rdb.LPop(ctx, kl).Result()
		must(err, "LPOP")
		check(lp == "a", "LPOP")
		rp, err := rdb.RPop(ctx, kl).Result()
		must(err, "RPOP")
		check(rp == "c", "RPOP")

		// Sets
		ks := k("set1", "set")
		n, err = rdb.SAdd(ctx, ks, "a", "b", "c").Result()
		must(err, "SADD")
		check(n == 3, "SADD")
		sc, err := rdb.SCard(ctx, ks).Result()
		must(err, "SCARD")
		check(sc == 3, "SCARD")
		sm, err := rdb.SMembers(ctx, ks).Result()
		must(err, "SMEMBERS")
		sort.Strings(sm)
		check(len(sm) == 3 && sm[0] == "a" && sm[2] == "c", "SMEMBERS")
		n, err = rdb.SRem(ctx, ks, "b").Result()
		must(err, "SREM")
		check(n == 1, "SREM")

		// Sorted Sets
		kz := k("z1", "z")
		n, err = rdb.ZAdd(ctx, kz,
			redis.Z{Score: 1, Member: "a"},
			redis.Z{Score: 2, Member: "b"},
			redis.Z{Score: 3, Member: "c"},
		).Result()
		must(err, "ZADD")
		check(n == 3, "ZADD")
		n, err = rdb.ZAddArgs(ctx, kz, redis.ZAddArgs{
			NX:      true,
			Members: []redis.Z{{Score: 9, Member: "a"}, {Score: 4, Member: "d"}},
		}).Result()
		must(err, "ZADD NX")
		check(n == 1, "ZADD NX")
		zs, err := rdb.ZScore(ctx, kz, "a").Result()
		must(err, "ZSCORE")
		check(math.Abs(zs-1.0) < 1e-9, "ZSCORE")
		zs, err = rdb.ZIncrBy(ctx, kz, 1.5, "a").Result()
		must(err, "ZINCRBY")
		check(math.Abs(zs-2.5) < 1e-9, "ZINCRBY")
		zr, err := rdb.ZRange(ctx, kz, 0, -1).Result()
		must(err, "ZRANGE")
		check(len(zr) == 4 && zr[0] == "b" && zr[1] == "a", "ZRANGE order")
		zrev, err := rdb.ZRevRange(ctx, kz, 0, 0).Result()
		must(err, "ZREVRANGE")
		check(len(zrev) == 1 && zrev[0] == "d", "ZREVRANGE")
		n, err = rdb.ZRem(ctx, kz, "d").Result()
		must(err, "ZREM")
		check(n == 1, "ZREM")

		// Pipeline + RENAME
		kp := k("pipe", "p")
		pipe := rdb.Pipeline()
		pipe.Set(ctx, kp, "10", 0)
		incCmd := pipe.Incr(ctx, kp)
		getCmd := pipe.Get(ctx, kp)
		_, err = pipe.Exec(ctx)
		must(err, "PIPELINE")
		check(incCmd.Val() == 11 && getCmd.Val() == "11", "PIPELINE values")

		kr1, kr2 := k("ren1", "r"), k("ren2", "r")
		must(rdb.Set(ctx, kr1, "ok", 0).Err(), "SET ren")
		must(rdb.Rename(ctx, kr1, kr2).Err(), "RENAME")
		rv, err := rdb.Get(ctx, kr2).Result()
		must(err, "GET ren")
		check(rv == "ok", "RENAME value")

		for _, dk := range []string{ks2, knum, m1, m2, kh, kl, ks, kz, kp, kr2} {
			rdb.Del(ctx, dk)
		}
	}

	if suite == "extended" || suite == "all" {
		kf := k("flt", "e")
		fv, err := rdb.IncrByFloat(ctx, kf, 2.5).Result()
		must(err, "INCRBYFLOAT")
		check(math.Abs(fv-2.5) < 1e-9, "INCRBYFLOAT")

		kh := k("eh", "e")
		hi, err := rdb.HIncrBy(ctx, kh, "n", 5).Result()
		must(err, "HINCRBY")
		check(hi == 5, "HINCRBY")
		hf, err := rdb.HIncrByFloat(ctx, kh, "f", 1.25).Result()
		must(err, "HINCRBYFLOAT")
		check(math.Abs(hf-1.25) < 1e-9, "HINCRBYFLOAT")

		kl := k("el", "e")
		must(rdb.RPush(ctx, kl, "a", "b", "c", "d").Err(), "RPUSH ext")
		must(rdb.LSet(ctx, kl, 1, "B").Err(), "LSET")
		must(rdb.LTrim(ctx, kl, 0, 2).Err(), "LTRIM")
		n, err := rdb.LRem(ctx, kl, 1, "B").Result()
		must(err, "LREM")
		check(n == 1, "LREM")
		bp, err := rdb.BLPop(ctx, time.Second, kl).Result()
		must(err, "BLPOP")
		check(len(bp) == 2 && bp[1] == "a", "BLPOP")
		br, err := rdb.BRPop(ctx, time.Second, kl).Result()
		must(err, "BRPOP")
		check(len(br) == 2 && br[1] == "c", "BRPOP")

		s1, s2 := k("es1", "es"), k("es2", "es")
		must(rdb.SAdd(ctx, s1, "a", "b", "c").Err(), "SADD s1")
		must(rdb.SAdd(ctx, s2, "b", "c", "d").Err(), "SADD s2")
		su, err := rdb.SUnion(ctx, s1, s2).Result()
		must(err, "SUNION")
		check(len(su) == 4, "SUNION")
		si, err := rdb.SInter(ctx, s1, s2).Result()
		must(err, "SINTER")
		check(len(si) == 2, "SINTER")
		sd, err := rdb.SDiff(ctx, s1, s2).Result()
		must(err, "SDIFF")
		check(len(sd) == 1 && sd[0] == "a", "SDIFF")
		_, err = rdb.SPop(ctx, s1).Result()
		must(err, "SPOP")

		kz := k("ez", "ez")
		must(rdb.ZAdd(ctx, kz,
			redis.Z{Score: 1, Member: "a"},
			redis.Z{Score: 2, Member: "b"},
			redis.Z{Score: 3, Member: "c"},
			redis.Z{Score: 4, Member: "d"},
		).Err(), "ZADD ext")
		zc, err := rdb.ZCount(ctx, kz, "2", "3").Result()
		must(err, "ZCOUNT")
		check(zc == 2, "ZCOUNT")
		pm, err := rdb.ZPopMin(ctx, kz, 1).Result()
		must(err, "ZPOPMIN")
		check(len(pm) == 1 && pm[0].Member == "a", "ZPOPMIN")
		px, err := rdb.ZPopMax(ctx, kz, 1).Result()
		must(err, "ZPOPMAX")
		check(len(px) == 1 && px[0].Member == "d", "ZPOPMAX")
		n, err = rdb.ZRemRangeByScore(ctx, kz, "2", "2").Result()
		must(err, "ZREMRANGEBYSCORE")
		check(n == 1, "ZREMRANGEBYSCORE")
		n, err = rdb.ZRemRangeByRank(ctx, kz, 0, 0).Result()
		must(err, "ZREMRANGEBYRANK")
		check(n == 1, "ZREMRANGEBYRANK")

		// Streams
		kst := k("strm", "st")
		sid, err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: kst, ID: "1000-1", Values: map[string]any{"k": "v"}}).Result()
		must(err, "XADD")
		check(sid == "1000-1", "XADD ID")
		xl, err := rdb.XLen(ctx, kst).Result()
		must(err, "XLEN")
		check(xl == 1, "XLEN")
		must(rdb.XGroupCreate(ctx, kst, "g1", "0").Err(), "XGROUP CREATE")
		_, err = rdb.XReadGroup(ctx, &redis.XReadGroupArgs{Group: "g1", Consumer: "c1", Streams: []string{kst, ">"}, Count: 1}).Result()
		must(err, "XREADGROUP")
		n, err = rdb.XAck(ctx, kst, "g1", sid).Result()
		must(err, "XACK")
		check(n == 1, "XACK")
		n, err = rdb.XDel(ctx, kst, sid).Result()
		must(err, "XDEL")
		check(n == 1, "XDEL")

		// Bitmaps + HLL
		kb1, kb2, kbd := k("bm1", "bm"), k("bm2", "bm"), k("bmd", "bm")
		must(rdb.SetBit(ctx, kb1, 2, 1).Err(), "SETBIT")
		must(rdb.SetBit(ctx, kb2, 2, 1).Err(), "SETBIT 2")
		bv, err := rdb.GetBit(ctx, kb1, 2).Result()
		must(err, "GETBIT")
		check(bv == 1, "GETBIT")
		bc, err := rdb.BitCount(ctx, kb1, nil).Result()
		must(err, "BITCOUNT")
		check(bc == 1, "BITCOUNT")
		must(rdb.BitOpAnd(ctx, kbd, kb1, kb2).Err(), "BITOP AND")

		kh1, kh2, khm := k("pf1", "pf"), k("pf2", "pf"), k("pfm", "pf")
		must(rdb.PFAdd(ctx, kh1, "a", "b", "c").Err(), "PFADD 1")
		must(rdb.PFAdd(ctx, kh2, "c", "d", "e").Err(), "PFADD 2")
		must(rdb.PFMerge(ctx, khm, kh1, kh2).Err(), "PFMERGE")
		pfc, err := rdb.PFCount(ctx, khm).Result()
		must(err, "PFCOUNT")
		check(pfc >= 4, "PFCOUNT")

		// Lua scripting
		klua := k("lock", "lua")
		must(rdb.Set(ctx, klua, "tok-go", 0).Err(), "SET lock")
		luaSrc := "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end"
		ev, err := rdb.Eval(ctx, luaSrc, []string{klua}, "tok-go").Int()
		must(err, "EVAL")
		check(ev == 1, "EVAL redlock")

		for _, dk := range []string{kf, kh, s1, s2, kz, kst, kb1, kb2, kbd, kh1, kh2, khm} {
			rdb.Del(ctx, dk)
		}
	}

	fmt.Printf("go-redis (%s, suite=%s): ALL CHECKS PASSED\n", mode, suite)
}
GOEOF

FAILED=0
RESULTS=()

run_python() {
  echo ""
  echo "--- [1/3] Running redis-py in python:3.12-slim ---"
  if docker run --rm \
    "${DOCKER_NET_ARGS[@]}" \
    -v "$TMP_WORK:/work:ro" \
    -e "SOLEN_HOST=$DOCKER_HOST" \
    -e "SOLEN_PORT=$PORT" \
    -e "SOLEN_MODE=$MODE" \
    -e "SOLEN_SUITE=$SUITE" \
    -e "SOLEN_REMAP_LOOPBACK=$REMAP_LOOPBACK" \
    python:3.12-slim \
    bash -c 'pip install --no-cache-dir -q redis && python3 /work/test_redis_py.py'; then
    RESULTS+=("python (redis-py): PASS")
  else
    RESULTS+=("python (redis-py): FAIL")
    FAILED=1
  fi
}

run_node() {
  echo ""
  echo "--- [2/3] Running ioredis in node:22-slim ---"
  if docker run --rm \
    "${DOCKER_NET_ARGS[@]}" \
    -v "$TMP_WORK:/work:ro" \
    -e "SOLEN_HOST=$DOCKER_HOST" \
    -e "SOLEN_PORT=$PORT" \
    -e "SOLEN_MODE=$MODE" \
    -e "SOLEN_SUITE=$SUITE" \
    -e "SOLEN_REMAP_LOOPBACK=$REMAP_LOOPBACK" \
    node:22-slim \
    bash -c 'mkdir -p /tmp/app && cd /tmp/app && npm init -y >/dev/null && npm install --no-audit --no-fund --silent ioredis && cp /work/test_ioredis.mjs . && node test_ioredis.mjs'; then
    RESULTS+=("node   (ioredis):  PASS")
  else
    RESULTS+=("node   (ioredis):  FAIL")
    FAILED=1
  fi
}

run_go() {
  echo ""
  echo "--- [3/3] Running go-redis/v9 in golang:1.23-alpine ---"
  if docker run --rm \
    "${DOCKER_NET_ARGS[@]}" \
    -v "$TMP_WORK:/work:ro" \
    -e "SOLEN_HOST=$DOCKER_HOST" \
    -e "SOLEN_PORT=$PORT" \
    -e "SOLEN_MODE=$MODE" \
    -e "SOLEN_SUITE=$SUITE" \
    -e "SOLEN_REMAP_LOOPBACK=$REMAP_LOOPBACK" \
    golang:1.23-alpine \
    sh -c 'mkdir -p /tmp/app && cd /tmp/app && cp /work/main.go . && go mod init solen-compat >/dev/null 2>&1 && go get github.com/redis/go-redis/v9@v9.7.3 >/dev/null && go run main.go'; then
    RESULTS+=("go     (go-redis): PASS")
  else
    RESULTS+=("go     (go-redis): FAIL")
    FAILED=1
  fi
}

IFS=',' read -ra CLIENT_LIST <<< "$CLIENTS"
for c in "${CLIENT_LIST[@]}"; do
  case "$c" in
    python|redis-py) run_python ;;
    node|ioredis)    run_node ;;
    go|go-redis)     run_go ;;
    *)
      echo "ERROR: unknown client '$c' (expected python, node, go)" >&2
      exit 2
      ;;
  esac
done

echo ""
echo "=== Multi-SDK Docker Summary ==="
for line in "${RESULTS[@]}"; do
  echo "  $line"
done

exit "$FAILED"
