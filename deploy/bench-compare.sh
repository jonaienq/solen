#!/usr/bin/env bash
set -euo pipefail

# Head-to-head RESP benchmark comparing solen vs Valkey 8.1 vs DragonflyDB.
# Uses Docker valkey-benchmark (or local valkey-benchmark/memtier_benchmark if present).

SOLEN_BIN="${SOLEN_BIN:-./target/solen}"
REQUESTS="${REQUESTS:-200000}"
CLIENTS="${CLIENTS:-50}"
PIPELINE="${PIPELINE:-16}"
DATA_SIZE="${DATA_SIZE:-64}"

run_bench() {
    local label="$1"
    local port="$2"
    echo "================================================================"
    echo "Benchmark: ${label} (port=${port}, clients=${CLIENTS}, pipeline=${PIPELINE}, reqs=${REQUESTS}, bytes=${DATA_SIZE})"
    echo "================================================================"
    if command -v valkey-benchmark >/dev/null 2>&1; then
        valkey-benchmark -h 127.0.0.1 -p "${port}" -c "${CLIENTS}" -P "${PIPELINE}" -n "${REQUESTS}" -d "${DATA_SIZE}" -t set,get,incr,lpush,hset,zadd -q
    else
        docker run --rm --network host valkey/valkey:8.1-alpine \
            valkey-benchmark -h 127.0.0.1 -p "${port}" -c "${CLIENTS}" -P "${PIPELINE}" -n "${REQUESTS}" -d "${DATA_SIZE}" -t set,get,incr,lpush,hset,zadd -q
    fi
}

echo "Starting solen standalone on :16391 ..."
"${SOLEN_BIN}" --port 16391 --cores 4 &
SOLEN_PID=$!
trap 'kill ${SOLEN_PID} 2>/dev/null || true; docker rm -f bench-valkey bench-dragonfly 2>/dev/null || true' EXIT
sleep 1
run_bench "solen (RF=1, 4 cores)" 16391
kill "${SOLEN_PID}" 2>/dev/null || true
wait "${SOLEN_PID}" 2>/dev/null || true

if command -v docker >/dev/null 2>&1; then
    echo "Starting Valkey 8.1 (4 io-threads) on :16392 ..."
    docker rm -f bench-valkey >/dev/null 2>&1 || true
    docker run -d --name bench-valkey -p 16392:6379 valkey/valkey:8.1-alpine \
        valkey-server --save "" --appendonly no --io-threads 4 --io-threads-do-reads yes >/dev/null
    sleep 1
    run_bench "Valkey 8.1 (4 io-threads, no persistence)" 16392
    docker rm -f bench-valkey >/dev/null 2>&1 || true

    echo "Starting DragonflyDB (4 threads) on :16393 ..."
    docker rm -f bench-dragonfly >/dev/null 2>&1 || true
    docker run -d --name bench-dragonfly -p 16393:6379 docker.dragonflydb.io/dragonflydb/dragonfly \
        --proactor_threads=4 --dbfilename="" >/dev/null
    sleep 2
    run_bench "DragonflyDB (4 threads, no persistence)" 16393
    docker rm -f bench-dragonfly >/dev/null 2>&1 || true
fi
