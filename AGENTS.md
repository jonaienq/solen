# aorta — agent & contributor guide

`CLAUDE.md` points to this file.

`aorta` is a drop-in Redis/Valkey/DragonflyDB KV store written in Blood (`0.0.25+`), built on `vsr` (`jonaienq/vsr-blood`) for active-active multi-core HA clustering, segmented CRC32C disk WAL durability, and live elastic `3 <-> 6+` pod scaling.

## Architecture

See [docs/adr/0001-aorta-architecture.md](docs/adr/0001-aorta-architecture.md).

Core modules under `src/`:
- `types.blood` — config types, value tags (including `ValueType.Stream`), eviction/durability policies (`quorum-ram`, `quorum-ram-wal`, `quorum-durable`), errors, key hashing, and Never-OOM limits.
- `config.blood` — CLI/env parsing (`--cores`, `--durability`, `--data-dir`, `--join`, `--proxy-redirects`, `--peers`, `--requirepass`, `--metrics-port`, `--version`) and fail-closed validation (`peers.len() >= rf`).
- `wal.blood` & `wal_tests.blood` — pure `std.sys.Fs` CRC32C-framed segmented WAL (`AWAL` records: `Entry`, `View`, `Commit`, `Config`, 64 MiB rotation), group-committed `SyncMode.Ordered` (`fdatasync`), atomic `SyncMode.Stable` snapshots + `meta.bin` tracking strictly disk-synced checkpoint anchors (`disk_cp_*`), durable received-snapshot persistence (`persist_received_snapshot`), view-change-safe entry canonicalization, and torn-tail truncation on cold recovery.
- `dash.blood` — per-group SIMD `DashTable` (64+4×16 buckets, `std.simd.u8x16` fingerprints, extendible segment splitting, per-bucket monotonic MVCC version stamp, 1-bit SIEVE eviction).
- `ttl_wheel.blood` — coarse hierarchical TTL timing wheel for proactive expiry in standalone mode.
- `compact.blood` — `CompactVal` (inline `i64`, 23B SSO `str`, `HeapStr`, T1 packed byte-blob tier ≤ 128 elems / ≤ 8 KiB, O(1) byte-tracked T2 Hash with `HEXPIRE`/`HPTTL`/`HSCAN`, T2 Set with intset fast path and set algebra, T2 `VecDeque` List with `LMOVE`/`LPOS`, T2 `StreamVal`).
- `btree_zset.blood` — cache-aligned B+Tree sorted set (T2 ZSET) paired with a flat member→score map (`ZRANGEBYSCORE`, `ZPOPMIN`/`ZPOPMAX`, `ZSCAN`).
- `stream.blood`, `hll_bitmap.blood`, & `stream_hll_tests.blood` — Redis Streams (`XADD`/`XLEN`/`XRANGE`/`XREVRANGE`/`XREAD`/`XDEL`/`XTRIM`/`XGROUP`/`XREADGROUP`/`XACK`/`XPENDING`), Bitmaps (`SETBIT`/`GETBIT`/`BITCOUNT`/`BITPOS`/`BITOP`), and HyperLogLog (`PFADD`/`PFCOUNT`/`PFMERGE`, 16,384 6-bit registers).
- `pubsub.blood`, `blocking.blood`, `auth_tls.blood`, `metrics.blood`, & `subsystems_tests.blood` — Pub/Sub + Sharded Pub/Sub hub, FIFO blocking waiter queue (`BLPOP`/`BRPOP`/`BLMOVE`/`BZPOPMIN`/`BZPOPMAX`), constant-time `AUTH`/`ACL` authentication, zero-overhead flat hot-command counters + `SLOWLOG` + Prometheus `/metrics` exposition.
- `lua_vm.blood` & `lua_vm_tests.blood` — pure-Blood bounded Lua 5.1 bytecode compiler, stack VM, SHA-1 script cache, and `redis.call`/`redis.pcall` bridge (`EVAL`/`EVALSHA`/`SCRIPT LOAD|EXISTS|FLUSH`).
- `cluster_batch.blood` & `cluster_batch_tests.blood` — pipelined multi-op `ENG_OP_BATCH` write coalescing encoder/decoder (up to 64 single-key writes per VSR `Prepare`).
- `resp.blood` & `resp_tests.blood` — zero-copy SIMD RESP2 + RESP3 streaming span parser (`parse_command_spans`), `resp_encode_span_cmd_raw`, and `std.bytes.Bytes` encoder with hard frame/arg caps.
- `placement.blood` — placement table, Valkey Cluster `SLOTS`/`SHARDS`/`NODES`/`INFO` formatters, and RF-preserving learner/drain planner.
- `engine.blood`, `engine_ext.blood`, & `engine_tests.blood` — `AortaNode` command executor wired to `vsr.MultiVsr`: RF=1 zero-alloc fast paths, RF=3 replicated writes + `ENG_OP_BATCH` coalescing with deterministic `leader_ts_ms`, parked linearizable reads (`PendingReadWaiter`), `WATCH`/`UNWATCH` optimistic transactions, Lua scripting, full 163-command `COMMAND`/`INFO`/`GETKEYS`/`COUNT` table, shadow-table verified checkpoint install, replicated `FLUSHDB`/`FLUSHALL`, and `CLUSTER READY`/`DRAIN`.
- `reactor.blood` & `cluster_bus.blood` — standalone shared-nothing thread-per-core reactor (`std.sys.Uring` / `std.sys.Poll`, `SO_REUSEPORT`, batched cross-core routing, cross-core `WATCH`/`EXEC` + `PUBLISH`/`SCRIPT LOAD` fan-out, global `SCAN`, lossless cross-core `RENAME`, Prometheus `/metrics` listener), fused single-core and multi-core cluster reactors (zero-alloc `parse_command_spans`, pipelined `ENG_OP_BATCH` coalescing, proxied `MULTI`/`EXEC` batch forwarding, piggybacked `Prepare`+`Commit` on `ProxyResp`, durable received-checkpoint persistence, WAL group-commit + 1024-op snapshot compaction, and live `CLUSTER SCALEUP`/`DRAINNODE`/`SAFETOEXIT`/`SWAP`/`REMOVEVOTER`).
- `main.blood` — server entry point plus built-in `--check-ready`, `--send-drain`, and `--version` commands.

Packaging & verification:
- `deploy/Dockerfile`, `deploy/k8s-cluster-rf3.yaml`, `deploy/k8s-autoscaler.yaml`, `deploy/autoscaler/aorta_autoscaler.py`, `deploy/charts/aorta/` — multi-arch container image, Helm v3 chart, and zero-data-loss StatefulSet autoscaler.
- `tests/compat/` — 80-test Python compatibility harness (`test_redis_compat.py`), Docker multi-SDK suite (`test_clients_docker.sh`: `redis-py`, `ioredis`, `go-redis/v9`), and Jepsen-style linearizability + nemesis soak harness (`jepsen_nemesis.py`).
- `.github/workflows/ci.yml` & `.github/workflows/release.yml` — check/lint/guarded tests/E2E compat CI and multi-arch GHCR release pipeline.

## Non-negotiable invariants

1. **HA survivability and elastic scaling with zero data loss.** Any 1 pod crash (`kill -9` at 20ms/1s/5s), rolling restart, live `3 <-> 6+` scaling (`CLUSTER SCALEUP` / `CLUSTER DRAINNODE`), or simultaneous all-pod crash in `quorum-durable` preserves 100% of acked keys.
2. **Never OOM — bounded by design.** Hard caps on connection buffers, RESP bulk/array sizes, in-flight pipelines, cross-core channels, VSR rings, WAL segments, and per-core memory budgets.
3. **Deterministic replication & epoch fencing.** Primary converts relative TTLs into absolute `expire_at_ms = leader_ts_ms + ttl_ms`, replicates `FLUSHDB`/`FLUSHALL`, disables local backup eviction (`noeviction` default in cluster mode), disables local wall-clock TTL purges in cluster mode, and fences every inter-pod VSR message with `config_epoch` (`VSRE`).
4. **Fail-closed boot, reconfig & checkpoints.** Malformed cluster config, `peers.len() < rf`, multi-server VSR membership jumps, and blank/stale/corrupted checkpoints or torn WAL tails fail closed without corrupting live state.
5. **One shared routing authority.** `vsr.ClusterRouter` + `placement.blood` resolve `key -> slot -> group -> core -> replicas`.

## Workflow (Blood 0.0.25+)

- Run heavy builds, tests, chaos suites, and benchmarks on `jon@m1.local` (`~/aorta` inside `aorta-blood-dev:latest` with `-v "$HOME/.blood:/root/.blood"`).
- Finish gate: `blood check --all-errors && blood lint && blood test --guard && blood build aorta.main -o target/aorta --opt 3 --lto thin`.
- Commits: Conventional Commits, no emoji, no AI co-author trailers.
