# solen — agent & contributor guide

`CLAUDE.md` points to this file.

`solen` is a drop-in Redis/Valkey/DragonflyDB KV store written in Blood (`0.0.26+`), built on `vsr` (`jonaienq/vsr-blood`) for active-active multi-core HA clustering, segmented CRC32C disk WAL durability, pure-Blood SigV4 S3 backup/auto-recovery, and live elastic `3 <-> 6+` pod scaling with a native Blood Kubernetes operator (`solen-operator`).

## Architecture

See [docs/adr/0001-solen-architecture.md](docs/adr/0001-solen-architecture.md).

Core modules under `src/`:
- `types.blood`, `config.blood` — config/CLI/env parsing, headroom-aware cgroup v2 `memory.max` auto-sizing + live working-set RSS pressure guard, all 10 Redis eviction policies (`noeviction`, `sieve`, `s3fifo`, `volatile-ttl`, `allkeys-lru|lfu|random`, `volatile-lru|lfu|random`), durability modes (`quorum-ram`, `quorum-ram-wal`, `quorum-durable`), and Never-OOM limits.
- `wal.blood` — pure `std.sys.Fs` CRC32C-framed segmented WAL (`AWAL`), per-group WAL GC (`WAL_GROUP_RETIRED_CP`), open-before-close rotation, `.solen-ballast` + `ftruncate` + sticky `io_failed` `ENOSPC` protection, dual ping-pong `meta-a.bin`/`meta-b.bin`, streaming `ASNP` v3 snapshots, `.solen-layout` core-count guard, and corrupt WAL/snapshot quarantine into non-voting VSR §4.3 `Recovering`.
- `dash.blood` — per-group SIMD `DashTable` (64+4×16 buckets, `std.simd.u8x16` fingerprints, extendible segment splitting, COW snapshot barriers, SIEVE + truthful `volatile-sieve` + non-destructive cluster eviction peekers, full `for_each_live` including `overflow_buckets`).
- `compact.blood`, `btree_zset.blood`, `stream.blood`, `hll_bitmap.blood` — `CompactVal`, T1/T2 collections, per-field/per-member TTLs across Hashes/Sets/ZSets, B+Tree ZSets, bounded Streams with consumer groups/PEL, Bitmaps, and CVE-hardened HyperLogLog; symmetric encode/decode with zero artificial decoder caps.
- `geo.blood`, `json_type.blood`, `prob_filter.blood`, `vector_hnsw.blood` — native Geo, JSON (post-merge depth/node enforcement + wildcard `$.*` byte estimation), Scalable Bloom & Cuckoo filters (exact pre-admission reserve byte estimators), and HNSW Vector Sets (`VADD`/`VSIM`/Q8/NoQuant).
- `tracking.blood`, `keyspace_events.blood`, `hotkey.blood`, `pubsub.blood`, `blocking.blood`, `auth_tls.blood`, `metrics.blood`, `lua_vm.blood` — bounded `CLIENT TRACKING`, `notify-keyspace-events` + reactive `OBSERVE`/`UNOBSERVE`, zero-store HeavyKeeper `HOTKEYS` + `MEMORY PREFIXES`/`BIGKEYS`, Pub/Sub & Sharded Pub/Sub, blocking queues, TLS 1.3/mTLS + ACLs, Prometheus `/metrics`, and bounded Lua 5.1 VM (`EVAL`/`EVALSHA`/`EVAL_RO`/`FUNCTION`/`FCALL`/`FCALL_RO`).
- `rdb.blood`, `s3_backup.blood` — RDB v11 (`DUMP`/`RESTORE`/`BGSAVE RDB`/`RDBLOAD` with `RDB_TYPE_MODULE_2` `SOLENVAL1` preserving extended types & member TTLs) and pure-Blood SigV4 S3/GCS/MinIO streaming snapshots + non-regressing manifests + 5-layer `StatusProbe`-fenced fail-closed cold-start auto-recovery.
- `placement.blood`, `cluster_batch.blood`, `cluster_bus.blood`, `resp.blood`, `engine.blood`, `engine_ext.blood`, `reactor.blood`, `main.blood` — zero-copy SIMD RESP2/RESP3 span parser, Multi-VSR+ active-active multi-core engine, replicated cluster eviction (`ENG_OP_EVICT_DEL`), replicated cluster active expiry (`ENG_OP_EXPIRE_DEL`/`ENG_OP_PRUNE_FIELD_TTL`), durable group-0 admin state + cluster-wide `BusFrame.AdminSync`, windowed flow-controlled `CheckpointChunk`/`CheckpointChunkAck` transfers (>64 MiB), cross-slot `MGET`/`MSET`/`DEL`/`UNLINK`/`EXISTS`, `CLUSTERSCAN` / proxy `SCAN`, and multi-shard Lua.

Kubernetes Operator & packaging:
- `operator/` (`solen-operator`) — native Blood K8s operator (OpenSSL 3 TLS/mTLS, SSA, chunked watch, Lease HA, primary-based `SolenBackup` verification, emergency `wal_io_failed` PVC auto-expansion, `startupProbe`-aware quorum-safe healer, zero-restart TLS/ACL rotation) + CRDs (`operator/crds/` must remain byte-identical to `deploy/charts/solen/crds/`).
- `deploy/charts/solen/`, `deploy/Dockerfile`, `operator/tests/chainsaw/` — Helm v3 chart, multi-arch Dockerfiles, and 6-scenario Kyverno Chainsaw K8s E2E matrix (`v1.27.16 -> v1.37.0`).

## Non-negotiable invariants

1. **HA survivability, elastic scaling, and fail-closed disaster recovery with zero data loss.** Any 1-pod crash, rolling restart, live `3 <-> 6+` scaling, large (>64 MiB) checkpoint catch-up, or 3-pod parallel total PVC wipe with S3 auto-recovery preserves 100% of acked keys. S3 peer fencing requires committed peer state (`StatusProbe` `max_commit_op > 0`, never bare TCP connect); failed S3 restores fail closed (`NoManifest` 404 vs `Failed` 5xx/timeout/corrupt); canonical S3 manifests never regress `(view, op)`; core-count mismatches over existing `data_dir` fail closed via `.solen-layout`.
2. **Never OOM — real post-expansion admission and bounded metadata.** Hard caps on buffers, frames, pipelines, tracking, observers, `WATCH` `key_versions` (`<= watched_keys`), and collections. Admission checks (`BF.RESERVE`, `CF.RESERVE`, `JSON.SET $.*`, `RESTORE`, `MSETEX`) estimate real allocated/expanded bytes before allocating.
3. **Deterministic replication across all topologies and restarts.** Primary converts relative TTLs using `leader_ts_ms`, replicates cluster evictions (`ENG_OP_EVICT_DEL`), replicates cluster active expiry (`ENG_OP_EXPIRE_DEL`, re-checking expiry at apply time so concurrent `PERSIST` wins), replicates `RDBLOAD` via `ENG_OP_PUT_RAW`, preserves expired snapshot entries until after WAL replay, and persists/propagates `ACL`/`requirepass`/`CONFIG`/`FUNCTION` via group-0 checkpoints + `BusFrame.AdminSync` to every pod (including non-group-0 pods).
4. **Encode/decode & policy truthfulness.** Any value accepted by write paths round-trips symmetrically across WAL, ASNP v3 snapshots, checkpoints, RDB v11, and S3 without losing types or member TTLs. Every eviction alias behaves truthfully (`volatile-*` never evicts persistent keys).
5. **Zero hot-path performance regression.** Every durability, telemetry, and feature hook must stay out of the RF=1 `--maxmemory 0` hot path (`@inline(never)` cold paths, zero extra per-op stores). Verify with Blood `0.0.26` LTO+PGO 56-command benchmarks (`scripts/build_pgo.sh` + `scripts/bench_all_cmds.py`).

## Verification & Pre-Handover Gate (Blood 0.0.26+)

- **Server & operator checks:**
  - `blood check --all-errors && blood lint && blood test --guard` (0 lint findings)
  - `(cd operator && blood check --all-errors && blood lint && blood test --guard)` + `helm lint deploy/charts/solen` + `diff -u` byte-identical CRDs
- **Never stop at smoke tests:** run the full multi-topology compatibility, peer-regression, killer-feature (1-pod 1C/4C + 3-pod/5-pod shard placement + failover/rebalance), memory/eviction torture, and disaster-recovery E2E suites (`tests/compat/`).
- **Proactive independent review:** before declaring any non-trivial feature, storage/durability, security, or cluster change done, run the read-only `code-critic` role on a fresh context and resolve all P0/P1 findings with reproducing tests.
- **Shared `m1.local` discipline:** always acquire `/tmp/phare-m1.lock` via `flock`, truncate `: > /tmp/phare-m1.lock` on exit (never delete it), never touch `run2-*`/`run3-*`/`run2_*`/`phare_*`, and never run `docker system prune` or `docker volume prune`.
- **Commits:** Conventional Commits, no emoji, no AI co-author trailers, explicit path staging (never `git add -A`).
