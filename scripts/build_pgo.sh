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
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 50000 -r 10000 \
  -t ping,set,get,incr,lpush,rpush,lpop,rpop,sadd,hset,spop,zadd,zpopmin,mset -q >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 30000 -r 10000 -q MGET key:__rand_int__ key:__rand_int__ key:__rand_int__ key:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q DECR ctr:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q INCRBY ctr:__rand_int__ 5 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q STRLEN key:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q GETRANGE key:__rand_int__ 0 15 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q APPEND app:__rand_int__ xxxxxxxx >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q EXISTS key:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q TYPE key:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q EXPIRE key:__rand_int__ 3600 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q TTL key:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q DEL del:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q HSET h:__rand_int__ f0 val0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q HGET h:__rand_int__ f0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q HMGET h:__rand_int__ f0 f1 f2 f3 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q HINCRBY hnum:__rand_int__ c 1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q HLEN h:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 10000 -r 10000 -q HGETALL h:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q HDEL h:__rand_int__ f0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q HEXPIRE h:__rand_int__ 3600 FIELDS 1 f0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q LLEN l:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 10000 -r 10000 -q LRANGE l:__rand_int__ 0 9 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q SISMEMBER s:__rand_int__ m0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q SCARD s:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 10000 -r 10000 -q SMEMBERS s:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 10000 -r 10000 -q SINTER "{si}:a" "{si}:b" >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q ZSCORE z:__rand_int__ m0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q ZRANK z:__rand_int__ m0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q ZCARD z:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q ZRANGE z:__rand_int__ 0 9 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q ZINCRBY z:__rand_int__ 1.5 m0 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q PFADD pf:__rand_int__ e:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q PFCOUNT pf:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q SETBIT bm:__rand_int__ 100 1 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q GETBIT bm:__rand_int__ 100 >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q BITCOUNT bm:__rand_int__ >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q XADD st:__rand_int__ MAXLEN 1000 "*" f v >/dev/null
"$BENCH_BIN" -h 127.0.0.1 -p "$PORT" -c 32 -P 16 -n 20000 -r 10000 -q XLEN st:__rand_int__ >/dev/null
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
