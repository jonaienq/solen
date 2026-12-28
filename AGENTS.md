# aorta — agent & contributor guide

`CLAUDE.md` points to this file.

`aorta` is a drop-in Redis/Valkey/DragonflyDB KV store written in Blood (`0.0.25+`), built on `vsr` (`jonaienq/vsr-blood`) for active-active 3-pod HA sharding and shared-nothing multi-core standalone execution.

## Architecture

See [docs/adr/0001-aorta-architecture.md](docs/adr/0001-aorta-architecture.md).

Core modules under `src/`:
- `types.blood` — config types, value tags, eviction/durability policies, errors, key hashing, and Never-OOM limits.
- `config.blood` — CLI/env parsing and fail-closed validation (rejects malformed cluster specs, `peers.len() != rf`, and unwired disk-WAL durability modes).
- `dash.blood` — per-group SIMD `DashTable` (64+4×16 buckets, `std.simd.u8x16` fingerprints, extendible segment splitting, per-bucket monotonic MVCC version stamp, 1-bit SIEVE eviction).
- `ttl_wheel.blood` — coarse hierarchical TTL timing wheel for proactive expiry in standalone mode.
- `compact.blood` — `CompactVal` (inline `i64`, 23B SSO `str`, `HeapStr`, T1 packed byte-blob tier ≤ 128 elems / ≤ 8 KiB, O(1) byte-tracked T2 Hash with `HEXPIRE`/`HPTTL`, T2 Set with intset fast path, T2 `VecDeque` List).
- `btree_zset.blood` — cache-aligned B+Tree sorted set (T2 ZSET) paired with a flat member→score map.
- `resp.blood` — zero-copy SIMD RESP2 + RESP3 streaming span parser (`parse_command_spans`) and `std.bytes.Bytes` encoder with hard frame/arg caps.
- `placement.blood` — placement table, Valkey Cluster `SLOTS`/`SHARDS`/`NODES`/`INFO` formatters, and RF-preserving learner/drain state machine for future dynamic membership.
- `engine.blood` — `AortaNode` command executor wired to `vsr.MultiVsr`: RF=1 zero-alloc fast paths, RF=3 replicated writes with deterministic `leader_ts_ms`, parked linearizable reads (`PendingReadWaiter`), automatic 256-op VSR checkpoints, shadow-table verified checkpoint install, replicated `FLUSHDB`/`FLUSHALL`, and `CLUSTER READY`/`DRAIN`.
- `reactor.blood` & `cluster_bus.blood` — standalone shared-nothing thread-per-core reactor (`std.sys.Uring` on Linux / `std.sys.Poll` on macOS, `SO_REUSEPORT`, batched cross-core routing, global `SCAN`, lossless cross-core `RENAME`, home-core `MULTI`/`EXEC`, broadcast `CONFIG SET`) and fused cluster reactor (`:6379` + `:16379` binary bus with pipelined `RxReplySlot` ordering, coalesced peer TCP flushes + `TCP_NODELAY`, checkpoint retry/fallback, and ground-truth `CLUSTER READY`).
- `main.blood` — server entry point plus built-in `--check-ready host:port` and `--send-drain host:port` TCP probes.

## Non-negotiable invariants

1. **HA 3-pod survivability first, RF=1 zero-overhead fast path.** Any 1 pod crash (`kill -9` at 20ms/1s/5s) or rolling restart of all 3 pods preserves 100% of acked keys and recovers from blank RAM via periodic checkpoints.
2. **Never OOM — bounded by design.** Hard caps on connection buffers, RESP bulk/array sizes, in-flight pipelines, cross-core channels, VSR rings, and per-core memory budgets.
3. **Deterministic replication.** Primary converts relative TTLs into absolute `expire_at_ms = leader_ts_ms + ttl_ms`, replicates `FLUSHDB`/`FLUSHALL`, disables local backup eviction (`noeviction` default in cluster mode), and disables local wall-clock TTL purges in cluster mode.
4. **Fail-closed boot & checkpoints.** Malformed cluster config, `peers.len() != rf`, unwired WAL modes, and blank/stale/corrupted checkpoints fail closed without mutating live state.
5. **One shared routing authority.** `vsr.ClusterRouter` + `placement.blood` resolve `key -> slot -> group -> replicas`.

## Workflow (Blood 0.0.25+)

- Run heavy builds, tests, chaos suites, and benchmarks on `jon@m1.local` (`~/aorta` inside the `aorta-blood-dev` container with `aorta-blood-cache`).
- Finish gate: `blood check --all-errors && blood lint && blood test --guard && blood build aorta.main -o target/aorta --opt 3 --lto thin`.
- Commits: Conventional Commits, no emoji, no AI co-author trailers.
