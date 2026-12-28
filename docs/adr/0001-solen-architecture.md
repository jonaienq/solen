# ADR 0001 — solen: High-Performance Cloud-Native KV Engine in Blood

Status: Accepted

## Context

`solen` is a clean-room, drop-in Redis/Valkey/DragonflyDB replacement written in Blood (`0.0.25+`), built directly on `vsr` (`jonaienq/vsr-blood`). It satisfies two simultaneous goals:

1. **Single-node and multi-core throughput exceeding Valkey 8.1 and DragonflyDB** via a fused thread-per-core shared-nothing reactor (`io_uring` / `Poll`), zero-alloc RESP span parsing, SIMD DashTable storage, compact value cells, B+Tree sorted sets, and 1-bit SIEVE eviction.
2. **Cloud-native zero-data-loss HA across 3 to 6+ pods** where losing any 1 pod never brings down the cluster, pods scale elastically (`3 <-> 6+`) online without quorum drops, optional group-committed disk WAL survives simultaneous all-pod crashes, and reads remain linearizable under contention.

## Key Architectural Decisions

### 1. Fused shared-nothing reactors (standalone & multi-core cluster)
- **Standalone (`--cores N`):** each CPU core runs one event loop owning its `SO_REUSEPORT` listener, client connections, and shard `DashTable`s (`std.sys.Uring` with provided buffer rings and multishot accept/recv on Linux; `std.sys.Poll` on macOS/seccomp). Cross-core requests and replies coalesce into one channel push + wake per target core per event batch. Global `SCAN` encodes `(core_id << 56) | local_cur`, cross-core `RENAME` moves values + TTL atomically in two hops, `MULTI`/`EXEC` queues on the home core, and `CONFIG SET maxmemory` broadcasts per-core slices across all cores.
- **Cluster (`--cluster-mode cluster --cores N`):** each core `c` binds `SO_REUSEPORT` client `:6379` and its own inter-pod binary bus port `cluster_port + c` (connecting to `peer.cluster_port + c` with `TCP_NODELAY`, up to 256 pipelined in-flight ops ordered via `RxReplySlot`, coalesced peer TCP flushes, and 64 MiB frame buffers). Inbound client pipelines use zero-alloc `parse_command_spans` for inline local hot reads (`GET`/`HGET`/`PING`) and coalesce up to 64 contiguous single-key writes per primary group into one Multi-VSR+ `ENG_OP_BATCH` `Prepare`. Proxied writes piggyback `Prepare` + `Commit` ahead of `ProxyResp` on the same FIFO bus socket for immediate backup convergence, and proxied `MULTI`/`EXEC` batches forward atomically to the slot owner. Core `c` exclusively owns Multi-VSR+ groups `{g : g % N == c}` with zero cross-core locks on consensus paths; cross-core client commands (`SET`, `GET`, `MGET`, `MSET`, `DEL`, `DBSIZE`, `PUBLISH`, `SCRIPT LOAD`, `FLUSHALL`, `CLUSTER READY/SCALEUP/DRAINNODE/SAFETOEXIT`) route via batched lock-free channels.

### 2. Per-group SIMD DashTable + forkless MVCC checkpoints
Each consensus group stores keys in an extendible `DashTable` (64 regular + 4 stash buckets per segment, 16 slots per bucket). Bucket headers pack 16 one-byte hash fingerprints scanned in one `std.simd.u8x16` compare + `boolx16.bitmask()`, a 16-bit SIEVE visited bitmask, and a monotonic `u64` bucket version stamp for forkless serialize-before-modify checkpoints (zero `fork()` 2× memory spikes).

### 3. CompactVal + T1/T2 collections + B+Tree ZSET
- `CompactVal` stores `i64` integers inline, strings ≤ 23B inline (Blood SSO), large strings in contiguous buffers (reused in place on RF=1 overwrites), and small collections (≤ 128 elements and ≤ 8 KiB) as T1 length-framed packed blobs.
- Large collections upgrade atomically to T2 with O(1) tracked payload byte accounting: flat Hash (with `HEXPIRE`/`HPTTL`/`HSCAN`), Set (with `i64` intset fast path and multi-key set algebra), `std.VecDeque` List (with `LMOVE`/`LPOS`), cache-aligned B+Tree ZSET + member→score map (`ZSCAN`, `ZPOPMIN`/`ZPOPMAX`), and `StreamVal` (Redis Streams + consumer groups). Bitmaps and 16,384-register 6-bit HyperLogLog store directly in `CompactVal` string payloads for drop-in Redis semantics.
- Extended subsystems include a bounded Pub/Sub + Sharded Pub/Sub hub, FIFO blocking waiter queue (`BLPOP`/`BRPOP`/`BLMOVE`/`BZPOPMIN`/`BZPOPMAX`), `WATCH`/`UNWATCH` optimistic locking (with zero-overhead atomic-guarded cross-core version tracking in standalone multi-core), a pure-Blood bounded Lua 5.1 bytecode compiler & stack VM (`EVAL`/`EVALSHA`/`SCRIPT`), constant-time `AUTH`/`ACL`, `SLOWLOG`, zero-allocation flat hot-command counters, and a Prometheus `/metrics` HTTP endpoint (`--metrics-port`).

### 4. SIEVE eviction & deterministic replication
- Standalone mode defaults to **SIEVE** (NSDI '24) with 1 visited bit in the bucket header and a coarse hierarchical TTL wheel.
- Cluster mode defaults to `noeviction` and disables local backup eviction and local wall-clock TTL purges so replicas never diverge. Relative TTLs convert on the primary to deterministic `expire_at_ms = leader_ts_ms + ttl_ms` before VSR replication, and `FLUSHDB`/`FLUSHALL` replicates across all owned primary groups with immediate `Commit` broadcast to backups.

### 5. Active-active RF=3 HA & blank-RAM pod recovery
- All 16,384 Redis CRC16 `{hashtag}` slots (256-entry `CRC16_LUT`) partition across `G = 12` Multi-VSR+ groups (`RF = 3`). Every pod leads an equal share of groups and backs up the rest (100% active-active).
- Liveness timers anchor to the reactor's startup clock via `MultiVsr.reset_liveness(init_ms)` to prevent boot election storms.
- Each group advances its VSR checkpoint anchor every 256 commits (ahead of the 1,024-slot prepare ring). When a pod restarts with blank RAM, peers detect lag or blank heartbeats immediately, transfer CRC32C-verified group checkpoints labeled with exact `(commit_op, view, checksum)`, install into a shadow `GroupStore` before atomic swap, and replay post-checkpoint deltas.
- Hot-key linearizable reads encountering an uncommitted dirty key (`ReadGate.FenceOnOp`) park in `PendingReadWaiter` and execute immediately on commit rather than returning `-TRYAGAIN`.
- Built-in probes (`solen --check-ready` -> `CLUSTER READY`, `solen --send-drain` -> `CLUSTER DRAIN`) gate Kubernetes rolling restarts until every owned group is `Normal`, view-aligned, has no pending checkpoints, and is caught up to peer-observed `commit_op`.
- Client compatibility includes Valkey Cluster commands (`CLUSTER SLOTS/SHARDS/NODES/INFO/KEYSLOT/READY/DRAIN/SCALEUP/DRAINNODE/SAFETOEXIT`, `-MOVED`, `-ASK`) and opt-in `--proxy-redirects`.

### 6. Segmented CRC32C Disk WAL (`quorum-durable` & `quorum-ram-wal`)
- Pure `std.sys.Fs` WAL (`src/wal.blood`) stores 64 MiB rotated segments of CRC32C-framed `AWAL` records (`Entry`, `View`, `Commit`, `Config`) under `<data_dir>/node-<id>` (or `<data_dir>/core-<c>/node-<id>` in multi-core cluster mode).
- `quorum-durable` group-commits all VSR `Persist`/`PersistView`/`ConfigChanged` effects (including internal `VSRC` reconfig entries resolved via ring `(op, checksum)` matching) per event batch with a single `Fs.sync(..., SyncMode.Ordered)` (`fdatasync`) before acknowledging quorum via `on_wal_written`. `quorum-ram-wal` appends asynchronously and flushes on reactor ticks and graceful shutdown.
- Periodic atomic `SyncMode.Stable` per-group snapshots (`snap-g<gid>.bin` every 1,024 commits) and durable received-checkpoint persistence (`persist_received_snapshot` on learner joins and backup catchup) keep `meta.bin`'s per-group `disk_cp_*` anchors strictly locked to fsynced disk snapshots. On cold startup, `WalStore.recover_into_node` truncates power-loss torn tails, restores verified snapshots, canonicalizes WAL entries by retaining the highest-view hash-chained sequence per `op`, replays post-snapshot deltas via `Replica.restore_from_disk`, and preserves persisted `disk_view` floors.

### 7. Epoch-fenced live elastic scaling (`3 <-> 6+` pods)
- Every inter-pod VSR message travels inside a `VSRE` epoch-fenced envelope (`config_epoch: u64`). Stale-epoch messages are dropped; higher-epoch messages trigger `GroupConfig` sync.
- Joining pods boot non-voting (`--join`) and register dynamically across the mesh via `PeerAdd` + `CLUSTER SCALEUP`.
- Each group voter swap runs Ongaro §4.1 single-server transitions (`|new Δ old| == 1`): stream and durably persist verified checkpoint to the learner (`CheckpointData` -> `LearnerReady`), expand `3 → 4` voters (quorum `2 → 3`), push post-reconfig snapshot before broadcasting `GroupConfig` (which never advances `commit_op` ahead of local applied state), wait for new-voter liveness, execute 1-RTT voluntary leadership transfer (`transfer_leadership_to_node`) when removing the primary, and shrink `4 → 3` voters (quorum `3 → 2`).
- `CLUSTER DRAINNODE <csv>` evacuates every departing pod's groups while maintaining RF=3 throughout, and `CLUSTER SAFETOEXIT <id>` returns `:1` only once the pod holds zero voter seats and zero in-flight swaps across all cores. The zero-dependency Kubernetes StatefulSet autoscaler (`deploy/autoscaler/solen_autoscaler.py`) automates this lifecycle fail-closed (`replicas >= RF`).
