#!/usr/bin/env bash
# Reproducible two-stage Profile-Guided Optimization (PGO) build for solen
# using Blood 0.0.26+ (--opt 3 --lto full --pgo).
#
# Requirements:
#   - blood 0.0.26+ in PATH
#   - clang / lld + compiler-rt profile runtime (e.g. libclang-rt-19-dev)
#   - llvm-profdata (or llvm-profdata-19) in PATH
#   - valkey-benchmark (or redis-benchmark) in PATH
#
# Usage:
#   ./scripts/build_pgo.sh [output-path]
set -euo pipefail

OUT="${1:-target/solen}"
PROF_DIR="${SOLEN_PGO_DIR:-target/pgo-prof}"
PORT="${SOLEN_PGO_PORT:-16399}"
CORES="${SOLEN_PGO_CORES:-4}"

PROFDATA_BIN="${LLVM_PROFDATA:-$(command -v llvm-profdata-19 || command -v llvm-profdata || true)}"
BENCH_BIN="${BENCH_BIN:-$(command -v valkey-benchmark || command -v redis-benchmark || true)}"
CLI_BIN="${CLI_BIN:-$(command -v valkey-cli || command -v redis-cli || true)}"

if [[ -z "$PROFDATA_BIN" ]]; then
  echo "error: llvm-profdata (or llvm-profdata-19) not found in PATH" >&2
  exit 1
fi
if [[ -z "$BENCH_BIN" ]]; then
  echo "error: valkey-benchmark (or redis-benchmark) not found in PATH" >&2
  exit 1
fi

mkdir -p "$(dirname "$OUT")" "$PROF_DIR"
rm -f "$PROF_DIR"/*.profraw "$PROF_DIR"/merged.profdata

echo "==> [1/4] Building instrumented binary (--opt 3 --lto full --pgo generate=$PROF_DIR)"
blood build solen.main -o "$PROF_DIR/solen-pgo-gen" --opt 3 --lto full --pgo "generate=$PROF_DIR"

echo "==> [2/4] Collecting representative multi-core profile on port $PORT (--cores $CORES)"
"$PROF_DIR/solen-pgo-gen" --host 127.0.0.1 --port "$PORT" --cores "$CORES" >/dev/null 2>&1 &
SRV_PID=$!
cleanup() {
  if kill -0 "$SRV_PID" 2>/dev/null; then
    kill -TERM "$SRV_PID" 2>/dev/null || true
    wait "$SRV_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

sleep 0.8
if [[ -n "$CLI_BIN" ]]; then
  VAL64="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  "$CLI_BIN" -h 127.0.0.1 -p "$PORT" SET str:1 "$VAL64" >/dev/null
  "$CLI_BIN" -h 127.0.0.1 -p "$PORT" HSET h:1 f0 "$VAL64" f1 "$VAL64" f2 "$VAL64" f3 "$VAL64" f4 "$VAL64" f5 "$VAL64" f6 "$VAL64" f7 "$VAL64" f8 "$VAL64" f9 "$VAL64" >/dev/null
  (for i in $(seq 0 99); do echo "RPUSH l:1 item_$i"; done) | "$CLI_BIN" -h 127.0.0.1 -p "$PORT" --pipe >/dev/null
  (for i in $(seq 0 19); do echo "SADD s:1 m$i"; done) | "$CLI_BIN" -h 127.0.0.1 -p "$PORT" --pipe >/dev/null
  (for i in $(seq 0 19); do echo "SADD {si}:a m$i"; done; for i in $(seq 10 29); do echo "SADD {si}:b m$i"; done) | "$CLI_BIN" -h 127.0.0.1 -p "$PORT" --pipe >/dev/null
  (for i in $(seq 0 49); do echo "ZADD z:1 $((i * 10)) m$i"; done) | "$CLI_BIN" -h 127.0.0.1 -p "$PORT" --pipe >/dev/null
  (for i in $(seq 0 199); do echo "PFADD pf:1 e$i"; done) | "$CLI_BIN" -h 127.0.0.1 -p "$PORT" --pipe >/dev/null
  "$CLI_BIN" -h 127.0.0.1 -p "$PORT" SETBIT bm:1 1023 1 >/dev/null
  "$CLI_BIN" -h 127.0.0.1 -p "$PORT" SETBIT bm:1 512 1 >/dev/null
  (for i in $(seq 0 49); do echo "XADD st:1 * f1 val-$i"; done) | "$CLI_BIN" -h 127.0.0.1 -p "$PORT" --pipe >/dev/null
fi
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 50000 -r 10000 \
  -t ping,set,get,incr,lpush,rpush,lpop,rpop,sadd,hset,spop,zadd,zpopmin,mset -q >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 30000 -r 10000 -q MSET m0:__rand_int__ v0 m1:__rand_int__ v1 m2:__rand_int__ v2 m3:__rand_int__ v3 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 30000 -r 10000 -q MGET m0:__rand_int__ m1:__rand_int__ m2:__rand_int__ m3:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q DECR ctr:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q INCRBY ctr:__rand_int__ 5 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q STRLEN str:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q GETRANGE str:1 0 31 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q APPEND app:__rand_int__ xxxxxxxx >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q EXISTS str:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q TYPE str:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q EXPIRE key:__rand_int__ 3600 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q TTL key:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q DEL del:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 1000 -q HSET h:__rand_int__ f0 val0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q HGET h:1 f0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q HMGET h:1 f0 f1 f2 f3 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 1000 -q HINCRBY hnum:__rand_int__ c 1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q HLEN h:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q HGETALL h:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 10000 -q HKEYS h:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 10000 -q HVALS h:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 1000 -q HDEL h:__rand_int__ f0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q HEXPIRE h:1 3600 FIELDS 1 f0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q LLEN l:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q LRANGE l:1 0 9 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 15000 -q LRANGE l:1 0 99 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q SISMEMBER s:1 m5 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q SCARD s:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q SMEMBERS s:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q SINTER "{si}:a" "{si}:b" >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q ZSCORE z:1 m10 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q ZRANK z:1 m10 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q ZCARD z:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q ZRANGE z:1 0 9 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q ZINCRBY z:1 1 m10 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 1000 -q PFADD pf:__rand_int__ e:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q PFCOUNT pf:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 1000 -q SETBIT bm:__rand_int__ 512 1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q GETBIT bm:1 512 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q BITCOUNT bm:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 200 -q XADD st:__rand_int__ "*" f1 val-000 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q XLEN st:1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q XRANGE st:1 - + COUNT 10 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -q XREAD COUNT 5 STREAMS st:1 0-0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 10000 -r 10000 -q PUBLISH ch:__rand_int__ msg >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 10000 -r 10000 -q EVAL 'return redis.call("INCR", KEYS[1])' 1 lua:__rand_int__ >/dev/null
if [[ -n "$CLI_BIN" ]]; then
  SHA="$("$CLI_BIN" -h 127.0.0.1 -p "$PORT" SCRIPT LOAD 'return redis.call("INCR", KEYS[1])' | tr -d '\r\n')"
  if [[ -n "$SHA" ]]; then
    "$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 10000 -r 10000 -q EVALSHA "$SHA" 1 lua:__rand_int__ >/dev/null
  fi
fi

# Clean SIGTERM flushes LLVM profraw counters before exit
kill -TERM "$SRV_PID"
wait "$SRV_PID" || true
trap - EXIT

echo "==> [3/4] Merging raw profile data"
"$PROFDATA_BIN" merge -o "$PROF_DIR/merged.profdata" "$PROF_DIR"/*.profraw

echo "==> [4/4] Building PGO-optimized release binary -> $OUT"
blood build solen.main -o "$OUT" --opt 3 --lto full --pgo "use=$PROF_DIR/merged.profdata"
ls -lh "$OUT"
