#!/usr/bin/env bash
# Reproducible Valkey TCL compatibility harness for aorta.
#
# Runs upstream Valkey TCL unit suites against fresh aorta instances across one
# or more core counts (default: 1 and 4), flags any 1C vs 4C divergence, and
# prints a markdown summary table with pass rates.
#
# Usage:
#   tests/compat/run_valkey_tcl.sh [options]
#
# Options:
#   --bin <path>               Path to aorta binary (default: ./target/aorta)
#   --cores <list>             Comma- or space-separated core counts (default: 1,4)
#   --suites <list>            Space- or comma-separated Valkey unit suites
#   --include-scripting        Also run EVAL-only unit/scripting (redis.* API)
#   --valkey-tests-dir <path>  Path to Valkey tests/ dir (default: /tmp/peer-tests/valkey/tests;
#                              auto-clones sparse valkey-io/valkey tests/ if missing)
#   --timeout <sec>            Per-suite timeout in seconds (default: 60)
#   --strict                   Fail on any test failure, timeout, crash, or 1C vs 4C divergence
#   --min-pass <n>             Fail if total passed count for any core drops below <n>
#   --runner <auto|local|docker>
#                              Force local tclsh or Docker fallback (default: auto)
#   --out-dir <dir>            Persist raw per-suite logs in <dir>
#   -h, --help                 Show this help message

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
EXTERNAL_SERVER_TCL="$SCRIPT_DIR/valkey_external_server.tcl"

AORTA_BIN="./target/aorta"
CORES_ARG="1,4"
DEFAULT_SUITES="unit/type/string unit/type/incr unit/type/hash unit/hashexpire unit/type/list unit/type/set unit/type/zset unit/type/stream unit/type/stream-cgroups unit/expire unit/keyspace unit/scan unit/multi unit/pubsub unit/protocol unit/bitops unit/hyperloglog"
SUITES_ARG="$DEFAULT_SUITES"
INCLUDE_SCRIPTING=0
VALKEY_TESTS_DIR="/tmp/peer-tests/valkey/tests"
SUITE_TIMEOUT=60
STRICT=0
MIN_PASS=0
RUNNER_MODE="auto"
OUT_DIR=""

DENY_TAGS="-slow -needs:debug -needs:repl -needs:pfdebug -needs:config-maxmemory -external:skip"

usage() {
    sed -n '2,24p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --bin)
            AORTA_BIN="${2:?--bin requires a value}"
            shift 2
            ;;
        --bin=*)
            AORTA_BIN="${1#*=}"
            shift
            ;;
        --cores)
            CORES_ARG="${2:?--cores requires a value}"
            shift 2
            ;;
        --cores=*)
            CORES_ARG="${1#*=}"
            shift
            ;;
        --suites)
            SUITES_ARG="${2:?--suites requires a value}"
            shift 2
            ;;
        --suites=*)
            SUITES_ARG="${1#*=}"
            shift
            ;;
        --include-scripting)
            INCLUDE_SCRIPTING=1
            shift
            ;;
        --valkey-tests-dir)
            VALKEY_TESTS_DIR="${2:?--valkey-tests-dir requires a value}"
            shift 2
            ;;
        --valkey-tests-dir=*)
            VALKEY_TESTS_DIR="${1#*=}"
            shift
            ;;
        --timeout)
            SUITE_TIMEOUT="${2:?--timeout requires a value}"
            shift 2
            ;;
        --timeout=*)
            SUITE_TIMEOUT="${1#*=}"
            shift
            ;;
        --strict)
            STRICT=1
            shift
            ;;
        --min-pass)
            MIN_PASS="${2:?--min-pass requires a value}"
            shift 2
            ;;
        --min-pass=*)
            MIN_PASS="${1#*=}"
            shift
            ;;
        --runner)
            RUNNER_MODE="${2:?--runner requires a value}"
            shift 2
            ;;
        --runner=*)
            RUNNER_MODE="${1#*=}"
            shift
            ;;
        --out-dir)
            OUT_DIR="${2:?--out-dir requires a value}"
            shift 2
            ;;
        --out-dir=*)
            OUT_DIR="${1#*=}"
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "ERROR: unknown option: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

# Resolve binary path relative to current working directory or repo root.
if [[ ! -x "$AORTA_BIN" ]]; then
    if [[ -x "$REPO_ROOT/$AORTA_BIN" ]]; then
        AORTA_BIN="$REPO_ROOT/$AORTA_BIN"
    else
        echo "ERROR: aorta binary not found or not executable: $AORTA_BIN" >&2
        exit 2
    fi
fi
AORTA_BIN="$(cd "$(dirname "$AORTA_BIN")" && pwd)/$(basename "$AORTA_BIN")"

if [[ ! -f "$EXTERNAL_SERVER_TCL" ]]; then
    echo "ERROR: missing external server harness: $EXTERNAL_SERVER_TCL" >&2
    exit 2
fi

if ! [[ "$SUITE_TIMEOUT" =~ ^[0-9]+$ ]] || [[ "$SUITE_TIMEOUT" -le 0 ]]; then
    echo "ERROR: --timeout must be a positive integer, got: $SUITE_TIMEOUT" >&2
    exit 2
fi

# Parse cores and suites into indexed arrays (Bash 3.2 compatible).
CORES=()
for tok in ${CORES_ARG//,/ }; do
    if [[ -n "$tok" ]]; then
        if ! [[ "$tok" =~ ^[0-9]+$ ]] || [[ "$tok" -le 0 ]]; then
            echo "ERROR: invalid core count '$tok'" >&2
            exit 2
        fi
        CORES+=("$tok")
    fi
done
if [[ ${#CORES[@]} -eq 0 ]]; then
    echo "ERROR: --cores must specify at least one core count" >&2
    exit 2
fi

SUITES=()
HAS_SCRIPTING=0
for tok in ${SUITES_ARG//,/ }; do
    if [[ -n "$tok" ]]; then
        SUITES+=("$tok")
        if [[ "$tok" == "unit/scripting" ]]; then
            HAS_SCRIPTING=1
        fi
    fi
done
if [[ "$INCLUDE_SCRIPTING" -eq 1 && "$HAS_SCRIPTING" -eq 0 ]]; then
    SUITES+=("unit/scripting")
fi
if [[ ${#SUITES[@]} -eq 0 ]]; then
    echo "ERROR: --suites must specify at least one suite" >&2
    exit 2
fi

# ---------------------------------------------------------------------------
# Workspace & Cleanup Trap
# ---------------------------------------------------------------------------

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/aorta-valkey-tcl.XXXXXX")"
if [[ -n "$OUT_DIR" ]]; then
    mkdir -p "$OUT_DIR"
    RESULTS_DIR="$OUT_DIR"
else
    RESULTS_DIR="$WORK_DIR/results"
    mkdir -p "$RESULTS_DIR"
fi

ACTIVE_AORTA_PID=""
ACTIVE_DOCKER_NAME=""

stop_active_aorta() {
    if [[ -n "$ACTIVE_AORTA_PID" ]]; then
        if kill -0 "$ACTIVE_AORTA_PID" 2>/dev/null; then
            kill "$ACTIVE_AORTA_PID" 2>/dev/null || true
            local i=0
            while [[ $i -lt 30 ]] && kill -0 "$ACTIVE_AORTA_PID" 2>/dev/null; do
                sleep 0.05
                i=$((i + 1))
            done
            if kill -0 "$ACTIVE_AORTA_PID" 2>/dev/null; then
                kill -9 "$ACTIVE_AORTA_PID" 2>/dev/null || true
            fi
        fi
        wait "$ACTIVE_AORTA_PID" 2>/dev/null || true
        ACTIVE_AORTA_PID=""
    fi
}

stop_active_docker() {
    if [[ -n "$ACTIVE_DOCKER_NAME" ]]; then
        docker rm -f "$ACTIVE_DOCKER_NAME" >/dev/null 2>&1 || true
        ACTIVE_DOCKER_NAME=""
    fi
}

cleanup() {
    stop_active_docker
    stop_active_aorta
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT INT TERM

# ---------------------------------------------------------------------------
# Ensure Valkey tests/ directory exists (auto sparse-clone if absent)
# ---------------------------------------------------------------------------

ensure_valkey_tests() {
    if [[ -f "$VALKEY_TESTS_DIR/test_helper.tcl" ]]; then
        return 0
    fi
    echo "Valkey tests not found at '$VALKEY_TESTS_DIR'; sparse-cloning valkey-io/valkey tests/..." >&2
    if ! command -v git >/dev/null 2>&1; then
        echo "ERROR: git is required to auto-clone valkey-io/valkey tests/" >&2
        exit 2
    fi

    local clone_root=""
    if [[ "$(basename "$VALKEY_TESTS_DIR")" == "tests" ]]; then
        clone_root="$(dirname "$VALKEY_TESTS_DIR")"
    else
        clone_root="$WORK_DIR/valkey-src"
    fi

    if [[ -d "$clone_root/.git" ]]; then
        git -C "$clone_root" sparse-checkout set tests >/dev/null
    else
        mkdir -p "$(dirname "$clone_root")"
        rm -rf "$clone_root"
        git clone --depth 1 --filter=blob:none --sparse \
            https://github.com/valkey-io/valkey.git "$clone_root" >&2
        git -C "$clone_root" sparse-checkout set tests >&2
    fi

    if [[ "$(basename "$VALKEY_TESTS_DIR")" != "tests" ]]; then
        mkdir -p "$(dirname "$VALKEY_TESTS_DIR")"
        rm -rf "$VALKEY_TESTS_DIR"
        ln -s "$clone_root/tests" "$VALKEY_TESTS_DIR"
    fi

    if [[ ! -f "$VALKEY_TESTS_DIR/test_helper.tcl" ]]; then
        echo "ERROR: failed to locate test_helper.tcl under $VALKEY_TESTS_DIR" >&2
        exit 2
    fi
}

ensure_valkey_tests
VALKEY_TESTS_ABS="$(cd "$VALKEY_TESTS_DIR" && pwd)"

# Prepare EVAL-only unit/scripting.tcl overlay if needed.
EVAL_ONLY_SCRIPTING_TCL=""
if [[ "$INCLUDE_SCRIPTING" -eq 1 && -f "$VALKEY_TESTS_ABS/unit/scripting.tcl" ]]; then
    EVAL_ONLY_SCRIPTING_TCL="$WORK_DIR/valkey_scripting_eval_only.tcl"
    sed \
        -e '1,10s/^foreach is_eval {0 1} {/foreach is_eval {1} {/' \
        -e '1,10s/^foreach script_compatibility_api {server redis} {/foreach script_compatibility_api {redis} {/' \
        "$VALKEY_TESTS_ABS/unit/scripting.tcl" > "$EVAL_ONLY_SCRIPTING_TCL"
fi

# ---------------------------------------------------------------------------
# Detect Tcl runner (local tclsh >= 8.5 or Docker fallback)
# ---------------------------------------------------------------------------

TCLSH_BIN=""
DOCKER_IMAGE=""
EFFECTIVE_RUNNER=""

detect_local_tclsh() {
    local cand
    for cand in tclsh8.6 tclsh8.7 tclsh9.0 tclsh; do
        if command -v "$cand" >/dev/null 2>&1; then
            local ok
            ok="$(printf 'puts [expr {[package vcompare [info tclversion] 8.5] >= 0}]\n' | "$cand" 2>/dev/null || true)"
            if [[ "$ok" == "1" ]]; then
                TCLSH_BIN="$(command -v "$cand")"
                return 0
            fi
        fi
    done
    return 1
}

ensure_docker_tcl_image() {
    if ! command -v docker >/dev/null 2>&1; then
        return 1
    fi
    if docker image inspect aorta-valkey-tcl:local >/dev/null 2>&1; then
        DOCKER_IMAGE="aorta-valkey-tcl:local"
        return 0
    fi
    echo "Building cached Tcl runner image 'aorta-valkey-tcl:local' (alpine:3.21 + tcl)..." >&2
    local df_dir="$WORK_DIR/docker-tcl"
    mkdir -p "$df_dir"
    cat > "$df_dir/Dockerfile.alpine" <<'EOF'
FROM alpine:3.21
RUN apk add --no-cache tcl
ENTRYPOINT ["tclsh"]
EOF
    if docker build -q -t aorta-valkey-tcl:local -f "$df_dir/Dockerfile.alpine" "$df_dir" >/dev/null 2>&1; then
        DOCKER_IMAGE="aorta-valkey-tcl:local"
        return 0
    fi
    echo "Alpine build unavailable; falling back to debian:trixie-slim + tcl..." >&2
    cat > "$df_dir/Dockerfile.debian" <<'EOF'
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends tcl && rm -rf /var/lib/apt/lists/*
ENTRYPOINT ["tclsh"]
EOF
    if docker build -q -t aorta-valkey-tcl:local -f "$df_dir/Dockerfile.debian" "$df_dir" >/dev/null 2>&1; then
        DOCKER_IMAGE="aorta-valkey-tcl:local"
        return 0
    fi
    return 1
}

case "$RUNNER_MODE" in
    local)
        if ! detect_local_tclsh; then
            echo "ERROR: --runner local requested, but no Tcl >= 8.5 interpreter found" >&2
            exit 2
        fi
        EFFECTIVE_RUNNER="local"
        ;;
    docker)
        if ! ensure_docker_tcl_image; then
            echo "ERROR: --runner docker requested, but Docker Tcl image could not be prepared" >&2
            exit 2
        fi
        EFFECTIVE_RUNNER="docker"
        ;;
    auto)
        if detect_local_tclsh; then
            EFFECTIVE_RUNNER="local"
        elif ensure_docker_tcl_image; then
            EFFECTIVE_RUNNER="docker"
        else
            echo "ERROR: neither local tclsh (>= 8.5) nor Docker is available" >&2
            exit 2
        fi
        ;;
    *)
        echo "ERROR: invalid --runner '$RUNNER_MODE' (expected auto, local, or docker)" >&2
        exit 2
        ;;
esac

# Prepare an isolated overlay tree for local tclsh so --valkey-tests-dir is never mutated.
LOCAL_VALKEY_ROOT=""
if [[ "$EFFECTIVE_RUNNER" == "local" ]]; then
    LOCAL_VALKEY_ROOT="$WORK_DIR/valkey-overlay"
    mkdir -p "$LOCAL_VALKEY_ROOT/tests/support" "$LOCAL_VALKEY_ROOT/tests/tmp"
    local_item=""
    for local_item in "$VALKEY_TESTS_ABS"/*; do
        base="$(basename "$local_item")"
        if [[ "$base" == "support" || "$base" == "tmp" || "$base" == "unit" ]]; then
            continue
        fi
        ln -s "$local_item" "$LOCAL_VALKEY_ROOT/tests/$base"
    done
    for local_item in "$VALKEY_TESTS_ABS/support"/*; do
        base="$(basename "$local_item")"
        if [[ "$base" == "server.tcl" ]]; then
            continue
        fi
        ln -s "$local_item" "$LOCAL_VALKEY_ROOT/tests/support/$base"
    done
    cp "$EXTERNAL_SERVER_TCL" "$LOCAL_VALKEY_ROOT/tests/support/server.tcl"

    mkdir -p "$LOCAL_VALKEY_ROOT/tests/unit"
    for local_item in "$VALKEY_TESTS_ABS/unit"/*; do
        base="$(basename "$local_item")"
        if [[ "$base" == "scripting.tcl" && -n "$EVAL_ONLY_SCRIPTING_TCL" ]]; then
            cp "$EVAL_ONLY_SCRIPTING_TCL" "$LOCAL_VALKEY_ROOT/tests/unit/scripting.tcl"
        else
            ln -s "$local_item" "$LOCAL_VALKEY_ROOT/tests/unit/$base"
        fi
    done
fi

# ---------------------------------------------------------------------------
# Helpers: Ephemeral port, timeout command, server startup & readiness check
# ---------------------------------------------------------------------------

TIMEOUT_BIN=""
if command -v timeout >/dev/null 2>&1; then
    TIMEOUT_BIN="timeout"
elif command -v gtimeout >/dev/null 2>&1; then
    TIMEOUT_BIN="gtimeout"
fi

pick_free_port() {
    if command -v python3 >/dev/null 2>&1; then
        python3 -c 'import socket; s=socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()'
    else
        # Fallback: pick an ephemeral port in [22000, 31000).
        echo $((22000 + (RANDOM % 9000)))
    fi
}

wait_for_ping() {
    local host="$1"
    local port="$2"
    local pid="$3"
    if command -v python3 >/dev/null 2>&1; then
        python3 - "$host" "$port" "$pid" <<'PY'
import os, socket, sys, time
host, port, pid = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
deadline = time.monotonic() + 8.0
while time.monotonic() < deadline:
    try:
        os.kill(pid, 0)
    except OSError:
        sys.exit(1)
    try:
        with socket.create_connection((host, port), timeout=0.3) as s:
            s.sendall(b"*1\r\n$4\r\nPING\r\n")
            data = s.recv(64)
            if b"PONG" in data:
                sys.exit(0)
    except OSError:
        time.sleep(0.05)
sys.exit(1)
PY
    else
        local tries=0
        while [[ $tries -lt 80 ]]; do
            if ! kill -0 "$pid" 2>/dev/null; then
                return 1
            fi
            if (exec 3<>"/dev/tcp/$host/$port") 2>/dev/null; then
                printf '*1\r\n$4\r\nPING\r\n' >&3
                if head -c 7 <&3 2>/dev/null | grep -q "PONG"; then
                    exec 3>&- 3<&-
                    return 0
                fi
                exec 3>&- 3<&-
            fi
            sleep 0.1
            tries=$((tries + 1))
        done
        return 1
    fi
}

run_with_timeout() {
    local secs="$1"
    shift
    if [[ -n "$TIMEOUT_BIN" ]]; then
        "$TIMEOUT_BIN" --kill-after=5 "$secs" "$@"
        return $?
    elif command -v python3 >/dev/null 2>&1; then
        python3 - "$secs" "$@" <<'PY'
import os, signal, subprocess, sys
secs = int(sys.argv[1])
cmd = sys.argv[2:]
p = subprocess.Popen(cmd, start_new_session=True)
try:
    sys.exit(p.wait(timeout=secs))
except subprocess.TimeoutExpired:
    try:
        os.killpg(p.pid, signal.SIGTERM)
    except OSError:
        pass
    try:
        p.wait(timeout=3)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except OSError:
            pass
    sys.exit(124)
PY
        return $?
    else
        "$@"
        return $?
    fi
}

# ---------------------------------------------------------------------------
# Run Suites
# ---------------------------------------------------------------------------

HOST_OS="$(uname -s)"
BIND_HOST="127.0.0.1"
TARGET_HOST="127.0.0.1"
if [[ "$EFFECTIVE_RUNNER" == "docker" && "$HOST_OS" == "Darwin" ]]; then
    BIND_HOST="0.0.0.0"
    TARGET_HOST="host.docker.internal"
fi

FAKE_BIN_DIR="$WORK_DIR/fake-bin"
mkdir -p "$FAKE_BIN_DIR"
printf '#!/bin/sh\nexit 0\n' > "$FAKE_BIN_DIR/valkey-server"
chmod +x "$FAKE_BIN_DIR/valkey-server"
cp "$FAKE_BIN_DIR/valkey-server" "$FAKE_BIN_DIR/valkey-cli"

echo "=== aorta Valkey TCL Parity Harness ==="
echo "  binary:  $AORTA_BIN"
echo "  runner:  $EFFECTIVE_RUNNER (${TCLSH_BIN:-$DOCKER_IMAGE})"
echo "  tests:   $VALKEY_TESTS_ABS"
echo "  cores:   ${CORES[*]}"
echo "  suites:  ${#SUITES[@]} (timeout=${SUITE_TIMEOUT}s/suite, strict=$STRICT)"
echo ""

for core in "${CORES[@]}"; do
    mkdir -p "$RESULTS_DIR/${core}c"
    echo "--- Running ${#SUITES[@]} suites on --cores ${core} ---"

    for suite in "${SUITES[@]}"; do
        slug="${suite//\//_}"
        out_file="$RESULTS_DIR/${core}c/${slug}.out"
        srv_log="$RESULTS_DIR/${core}c/${slug}.server.log"
        meta_file="$RESULTS_DIR/${core}c/${slug}.meta"

        port="$(pick_free_port)"
        "$AORTA_BIN" --host "$BIND_HOST" --port "$port" --cores "$core" >"$srv_log" 2>&1 &
        ACTIVE_AORTA_PID=$!

        if ! wait_for_ping "127.0.0.1" "$port" "$ACTIVE_AORTA_PID"; then
            echo "  [${core}C] ${suite}: SERVER_START_FAILED (see $srv_log)" >&2
            printf 'status=CRASH\nexit_code=1\nelapsed_ms=0\n' > "$meta_file"
            : > "$out_file"
            stop_active_aorta
            continue
        fi

        t0_ms="$(python3 -c 'import time; print(int(time.monotonic()*1000))' 2>/dev/null || echo $(( $(date +%s) * 1000 )))"
        rc=0
        if [[ "$EFFECTIVE_RUNNER" == "local" ]]; then
            set +e
            (
                cd "$LOCAL_VALKEY_ROOT" && \
                VALKEY_BIN_DIR="$FAKE_BIN_DIR" run_with_timeout "$SUITE_TIMEOUT" "$TCLSH_BIN" tests/test_helper.tcl \
                    --host "$TARGET_HOST" \
                    --port "$port" \
                    --singledb \
                    --durable \
                    --clients 1 \
                    --ignore-encoding \
                    --ignore-digest \
                    --tags "$DENY_TAGS" \
                    --single "$suite"
            ) >"$out_file" 2>&1
            rc=$?
            set -e
        else
            ACTIVE_DOCKER_NAME="aorta-vtcl-${$}-${core}c-${slug}"
            docker_args=(
                run --rm
                --name "$ACTIVE_DOCKER_NAME"
                --entrypoint tclsh
                -w /valkey
                -e VALKEY_BIN_DIR=/valkey/fake-bin
                -v "$FAKE_BIN_DIR:/valkey/fake-bin:ro"
                -v "$VALKEY_TESTS_ABS:/valkey/tests:ro"
                --tmpfs /valkey/tests/tmp:rw,mode=1777
                -v "$EXTERNAL_SERVER_TCL:/valkey/tests/support/server.tcl:ro"
            )
            if [[ "$suite" == "unit/scripting" && -n "$EVAL_ONLY_SCRIPTING_TCL" ]]; then
                docker_args+=(-v "$EVAL_ONLY_SCRIPTING_TCL:/valkey/tests/unit/scripting.tcl:ro")
            fi
            if [[ "$HOST_OS" == "Linux" ]]; then
                docker_args+=(--network host)
            else
                docker_args+=(--add-host=host.docker.internal:host-gateway)
            fi
            set +e
            run_with_timeout "$SUITE_TIMEOUT" docker "${docker_args[@]}" "$DOCKER_IMAGE" \
                tests/test_helper.tcl \
                --host "$TARGET_HOST" \
                --port "$port" \
                --singledb \
                --durable \
                --clients 1 \
                --ignore-encoding \
                --ignore-digest \
                --tags "$DENY_TAGS" \
                --single "$suite" >"$out_file" 2>&1
            rc=$?
            set -e
            stop_active_docker
        fi
        t1_ms="$(python3 -c 'import time; print(int(time.monotonic()*1000))' 2>/dev/null || echo $(( $(date +%s) * 1000 )))"
        elapsed_ms=$((t1_ms - t0_ms))

        server_alive=1
        if ! kill -0 "$ACTIVE_AORTA_PID" 2>/dev/null; then
            server_alive=0
        fi
        stop_active_aorta

        status="OK"
        if [[ "$rc" -eq 124 ]]; then
            status="TIMEOUT"
        elif [[ "$server_alive" -eq 0 ]]; then
            status="CRASH"
        fi
        printf 'status=%s\nexit_code=%d\nelapsed_ms=%d\n' "$status" "$rc" "$elapsed_ms" > "$meta_file"

        ok_cnt="$(grep -c '^\[ok\]:' "$out_file" 2>/dev/null || true)"
        err_cnt="$(grep -c '^\[err\]:' "$out_file" 2>/dev/null || true)"
        ign_cnt="$(grep -c '^\[ignore\]:' "$out_file" 2>/dev/null || true)"
        exc_cnt="$(grep -c '^\[exception\]:' "$out_file" 2>/dev/null || true)"
        ok_cnt="${ok_cnt:-0}"
        err_cnt="${err_cnt:-0}"
        ign_cnt="${ign_cnt:-0}"
        exc_cnt="${exc_cnt:-0}"
        err_total=$((err_cnt + exc_cnt))
        elapsed_s="$(awk "BEGIN { printf \"%.1f\", $elapsed_ms / 1000.0 }")"

        tag=""
        if [[ "$status" != "OK" ]]; then
            tag=" [$status]"
        fi
        printf '  [%sC] %-26s %4d ok  %4d fail  %3d skip  (%ss)%s\n' \
            "$core" "$suite" "$ok_cnt" "$err_total" "$ign_cnt" "$elapsed_s" "$tag"
    done
    echo ""
done

# ---------------------------------------------------------------------------
# Summary Markdown Table + 1C vs 4C Parity Diff + Exit Decision
# ---------------------------------------------------------------------------

python3 - "$RESULTS_DIR" "$STRICT" "$MIN_PASS" "${CORES[*]}" "${SUITES[*]}" <<'PY'
import os
import re
import sys
from typing import Dict, List, Set, Tuple

results_dir = sys.argv[1]
strict = int(sys.argv[2]) == 1
min_pass = int(sys.argv[3])
cores = sys.argv[4].split()
suites = sys.argv[5].split()

OK_RE = re.compile(r"^\[ok\]:\s+(.+?)\s+\(\d+\s+ms\)\s*$")
ERR_RE = re.compile(r"^\[err\]:\s+(.+?)(?:\s+in\s+tests/.*)?\s*$")
EXC_RE = re.compile(r"^\[exception\]:\s+(.*)$")
IGN_RE = re.compile(r"^\[ignore\]:\s+(.*)$")


def parse_suite(core: str, suite: str) -> Dict[str, object]:
    slug = suite.replace("/", "_")
    out_path = os.path.join(results_dir, f"{core}c", f"{slug}.out")
    meta_path = os.path.join(results_dir, f"{core}c", f"{slug}.meta")
    meta: Dict[str, str] = {}
    if os.path.isfile(meta_path):
        with open(meta_path, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                if "=" in line:
                    k, v = line.strip().split("=", 1)
                    meta[k] = v

    ok_names: Set[str] = set()
    err_names: Set[str] = set()
    ok_count = 0
    err_count = 0
    ign_count = 0
    exc_count = 0

    if os.path.isfile(out_path):
        with open(out_path, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                m = OK_RE.match(line)
                if m:
                    ok_count += 1
                    ok_names.add(m.group(1).strip())
                    continue
                m = ERR_RE.match(line)
                if m:
                    err_count += 1
                    err_names.add(m.group(1).strip())
                    continue
                if EXC_RE.match(line):
                    exc_count += 1
                    continue
                if IGN_RE.match(line):
                    ign_count += 1
                    continue

    return {
        "status": meta.get("status", "OK"),
        "exit_code": int(meta.get("exit_code", "0")),
        "elapsed_ms": int(meta.get("elapsed_ms", "0")),
        "ok": ok_count,
        "err": err_count + exc_count,
        "ign": ign_count,
        "ok_names": ok_names,
        "err_names": err_names,
    }


data: Dict[str, Dict[str, Dict[str, object]]] = {}
for c in cores:
    data[c] = {}
    for s in suites:
        data[c][s] = parse_suite(c, s)

print("### Valkey TCL Parity Summary\n")
header = ["Suite"]
sep = ["---"]
for c in cores:
    header.append(f"{c}C Pass/Fail (Rate)")
    sep.append("---:")
if "1" in cores and "4" in cores:
    header.append("1C vs 4C")
    sep.append(":---:")

print("| " + " | ".join(header) + " |")
print("| " + " | ".join(sep) + " |")

totals: Dict[str, Tuple[int, int, int, int]] = {}  # core -> (ok, err, ign, bad_status)
for c in cores:
    totals[c] = (0, 0, 0, 0)

divergent_suites: List[Tuple[str, List[str], List[str]]] = []

for s in suites:
    row = [f"`{s}`"]
    for c in cores:
        r = data[c][s]
        ok = int(r["ok"])
        err = int(r["err"])
        ign = int(r["ign"])
        st = str(r["status"])
        tot = ok + err
        rate = (100.0 * ok / tot) if tot > 0 else 0.0
        suffix = f" **{st}**" if st != "OK" else ""
        row.append(f"{ok}/{err} ({rate:.1f}%){suffix}")
        po, pe, pi, pb = totals[c]
        totals[c] = (po + ok, pe + err, pi + ign, pb + (0 if st == "OK" else 1))

    if "1" in cores and "4" in cores:
        r1 = data["1"][s]
        r4 = data["4"][s]
        ok1, err1, st1 = int(r1["ok"]), int(r1["err"]), str(r1["status"])
        ok4, err4, st4 = int(r4["ok"]), int(r4["err"]), str(r4["status"])
        regressed_4c = sorted((r1["ok_names"] & r4["err_names"]))  # type: ignore[operator]
        regressed_1c = sorted((r4["ok_names"] & r1["err_names"]))  # type: ignore[operator]
        if ok1 == ok4 and err1 == err4 and st1 == st4 and not regressed_4c and not regressed_1c:
            row.append("PARITY")
        else:
            delta = ok4 - ok1
            sign = "+" if delta >= 0 else ""
            row.append(f"**DIFF ({sign}{delta})**")
            divergent_suites.append((s, regressed_4c, regressed_1c))

    print("| " + " | ".join(row) + " |")

tot_row = ["**TOTAL**"]
for c in cores:
    ok, err, ign, bad = totals[c]
    tot = ok + err
    rate = (100.0 * ok / tot) if tot > 0 else 0.0
    extra = f" ({bad} timeout/crash)" if bad else ""
    tot_row.append(f"**{ok}/{err} ({rate:.1f}%)**{extra}")
if "1" in cores and "4" in cores:
    ok1, err1, _, bad1 = totals["1"]
    ok4, err4, _, bad4 = totals["4"]
    if not divergent_suites and ok1 == ok4 and err1 == err4 and bad1 == bad4:
        tot_row.append("**EXACT PARITY**")
    else:
        delta = ok4 - ok1
        sign = "+" if delta >= 0 else ""
        tot_row.append(f"**{len(divergent_suites)} suite diff ({sign}{delta})**")

print("| " + " | ".join(tot_row) + " |")
print("")

if "1" in cores and "4" in cores:
    print("### 1C vs 4C Parity Check\n")
    if not divergent_suites:
        print("All suites achieved exact 1C vs 4C pass/fail parity.")
    else:
        print(f"Detected 1C vs 4C divergence in {len(divergent_suites)} suite(s):\n")
        for s, reg4, reg1 in divergent_suites:
            r1 = data["1"][s]
            r4 = data["4"][s]
            print(
                f"- `{s}`: 1C={r1['ok']} ok / {r1['err']} fail ({r1['status']}) "
                f"vs 4C={r4['ok']} ok / {r4['err']} fail ({r4['status']})"
            )
            for t in reg4[:20]:
                print(f"    - [4C REGRESSION] passed on 1C, failed on 4C: {t}")
            if len(reg4) > 20:
                print(f"    - ... and {len(reg4) - 20} more 4C regressions")
            for t in reg1[:20]:
                print(f"    - [1C ONLY FAIL]  passed on 4C, failed on 1C: {t}")
            if len(reg1) > 20:
                print(f"    - ... and {len(reg1) - 20} more 1C-only failures")
    print("")

exit_code = 0
reasons: List[str] = []

for c in cores:
    ok, err, ign, bad = totals[c]
    if bad > 0:
        exit_code = 1
        reasons.append(f"{c}C had {bad} suite timeout/crash(es)")
    if err > 0:
        exit_code = 1
        reasons.append(f"{c}C had {err} failing test(s)")
    if min_pass > 0 and ok < min_pass:
        exit_code = 1
        reasons.append(f"{c}C pass count {ok} dropped below --min-pass {min_pass}")

if "1" in cores and "4" in cores:
    ok1 = totals["1"][0]
    ok4 = totals["4"][0]
    if ok4 < ok1:
        exit_code = 1
        reasons.append(f"4C pass count ({ok4}) dropped below 1C ({ok1})")
    elif strict and divergent_suites:
        exit_code = 1
        reasons.append(f"strict mode: {len(divergent_suites)} suite(s) diverged between 1C and 4C")

if reasons:
    print("FAIL: " + "; ".join(reasons), file=sys.stderr)
else:
    print("PASS: all suites green with full parity.")

sys.exit(exit_code)
PY
