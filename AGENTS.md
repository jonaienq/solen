# aorta — agent & contributor guide

`CLAUDE.md` points to this file.

`aorta` is a drop-in Redis/Valkey/DragonflyDB KV store written in Blood (`0.0.25+`), built on `vsr` (`jonaienq/vsr-blood`) for active-active multi-core HA clustering, segmented CRC32C disk WAL durability, and live elastic `3 <-> 6+` pod scaling.

## Architecture

See [docs/adr/0001-aorta-architecture.md](docs/adr/0001-aorta-architecture.md).

Core modules under `src/`:
- `types.blood` — config types, value tags, eviction/durability policies (`quorum-ram`, `quorum-ram-wal`, `quorum-durable`), errors, key hashing, and Never-OOM limits.
- `config.blood` — CLI/env parsing (`--cores`, `--durability`, `--data-dir`, `--join`, `--proxy-redirects`, `--peers`) and fail-closed validation (`peers.len() >= rf`).
- `wal.blood` & `wal_tests.blood` — pure `std.sys.Fs` CRC32C-framed segmented WAL (`AWAL` records: `Entry`, `View`, `Commit`, `Config`, 64 MiB rotation), group-committed `SyncMode.Ordered` (`fdatasync`), atomic `SyncMode.Stable` snapshots + `meta.bin`, and torn-tail truncation on cold recovery.
- `dash.blood` — per-group SIMD `DashTable` (64+4×16 buckets, `std.simd.u8x16` fingerprints, extendible segment splitting, per-bucket monotonic MVCC version stamp, 1-bit SIEVE eviction).
- `ttl_wheel.blood` — coarse hierarchical TTL timing wheel for proactive expiry in standalone mode.
- `compact.blood` — `CompactVal` (inline `i64`, 23B SSO `str`, `HeapStr`, T1 packed byte-blob tier ≤ 128 elems / ≤ 8 KiB, O(1) byte-tracked T2 Hash with `HEXPIRE`/`HPTTL`, T2 Set with intset fast path, T2 `VecDeque` List).
- `btree_zset.blood` — cache-aligned B+Tree sorted set (T2 ZSET) paired with a flat member→score map.
- `resp.blood` — zero-copy SIMD RESP2 + RESP3 streaming span parser (`parse_command_spans`) and `std.bytes.Bytes` encoder with hard frame/arg caps.
- `placement.blood` — placement table, Valkey Cluster `SLOTS`/`SHARDS`/`NODES`/`INFO` formatters, and RF-preserving learner/drain planner.
- `engine.blood` — `AortaNode` command executor wired to `vsr.MultiVsr` (`new_with_memberships`, `on_envelope`, `on_wal_written`, `restore_from_disk`, per-core `owns_group` filtering): RF=1 zero-alloc fast paths, RF=3 replicated writes with deterministic `leader_ts_ms`, parked linearizable reads (`PendingReadWaiter`), automatic 256-op VSR checkpoints, shadow-table verified checkpoint install, replicated `FLUSHDB`/`FLUSHALL`, and `CLUSTER READY`/`DRAIN`.
- `reactor.blood` & `cluster_bus.blood` — standalone shared-nothing thread-per-core reactor (`std.sys.Uring` / `std.sys.Poll`, `SO_REUSEPORT`, batched cross-core routing, global `SCAN`, lossless cross-core `RENAME`, home-core `MULTI`/`EXEC`, broadcast `CONFIG SET`), fused single-core and multi-core cluster reactors (`SO_REUSEPORT` `:6379` + per-core binary bus `cluster_port + core_id` with epoch-fenced `VsrEnv`, `GroupConfig`, `LearnerReady`, `PeerAdd`, pipelined `RxReplySlot` ordering, WAL group-commit + 1024-op snapshot compaction, and live `CLUSTER SCALEUP`/`DRAINNODE`/`SAFETOEXIT`/`SWAP`/`REMOVEVOTER`).
- `main.blood` — server entry point plus built-in `--check-ready host:port` and `--send-drain host:port` TCP probes.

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
