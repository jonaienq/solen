# ADR 0001 — aorta: High-Performance Cloud-Native KV Engine in Blood

Status: Accepted

## Context

`aorta` is a clean-room, drop-in Redis/Valkey/DragonflyDB replacement written in Blood (`0.0.25+`), built directly on `vsr` (`jonaienq/vsr-blood`). It targets two simultaneous goals:

1. **Single-node and multi-core throughput exceeding Valkey 8.1 and DragonflyDB** via a fused thread-per-core shared-nothing reactor (`io_uring` / `Poll`), zero-alloc RESP span parsing, SIMD DashTable storage, compact value cells, B+Tree sorted sets, and 1-bit SIEVE eviction.
2. **Cloud-native zero-data-loss HA across 3 pods** where losing any 1 pod never brings down the cluster, frequent pod restarts and `kill -9` crashes recover automatically from blank ephemeral RAM, and reads remain linearizable under contention.

## Key Architectural Decisions

### 1. Fused shared-nothing reactor & pipelined cluster bus
- **Standalone (`--cores N`):** each CPU core runs one event loop owning its `SO_REUSEPORT` listener, client connections, and shard `DashTable`s (`std.sys.Uring` with provided buffer rings and multishot accept/recv on Linux; `std.sys.Poll` on macOS/seccomp). Cross-core requests and replies coalesce into one channel push + wake per target core per event batch. Global `SCAN` encodes `(core_id << 56) | local_cur`, cross-core `RENAME` moves values + TTL atomically in two hops, `MULTI`/`EXEC` queues on the home core, and `CONFIG SET maxmemory` broadcasts per-core slices across all cores.
- **Cluster (`--cluster-mode cluster`):** one fused poll reactor per pod serves client `:6379` and inter-pod `:16379` `BusFrame` traffic with `TCP_NODELAY`, up to 256 pipelined in-flight ops per client connection ordered via `RxReplySlot`, coalesced per-peer TCP flushes, and 64 MiB peer frame buffers.

### 2. Per-group SIMD DashTable + forkless MVCC checkpoints
Each consensus group stores keys in an extendible `DashTable` (64 regular + 4 stash buckets per segment, 16 slots per bucket). Bucket headers pack 16 one-byte hash fingerprints scanned in one `std.simd.u8x16` compare + `boolx16.bitmask()`, a 16-bit SIEVE visited bitmask, and a monotonic `u64` bucket version stamp for forkless serialize-before-modify checkpoints (zero `fork()` 2× memory spikes).

### 3. CompactVal + T1/T2 collections + B+Tree ZSET
- `CompactVal` stores `i64` integers inline, strings ≤ 23B inline (Blood SSO), large strings in contiguous buffers (reused in place on RF=1 overwrites), and small collections (≤ 128 elements and ≤ 8 KiB) as T1 length-framed packed blobs.
- Large collections upgrade atomically to T2 with O(1) tracked payload byte accounting: flat Hash (with `HEXPIRE`/`HPTTL`), Set (with `i64` intset fast path), `std.VecDeque` List, and a cache-aligned B+Tree ZSET + member→score map.

### 4. SIEVE eviction & deterministic replication
- Standalone mode defaults to **SIEVE** (NSDI '24) with 1 visited bit in the bucket header and a coarse hierarchical TTL wheel.
- Cluster mode defaults to `noeviction` and disables local backup eviction and local wall-clock TTL purges so replicas never diverge. Relative TTLs convert on the primary to deterministic `expire_at_ms = leader_ts_ms + ttl_ms` before VSR replication, and `FLUSHDB`/`FLUSHALL` replicates across all primary groups with immediate `Commit` broadcast to backups.

### 5. Active-active 3-pod HA & blank-RAM pod recovery
- All 16,384 Redis CRC16 `{hashtag}` slots partition across `G = 12` Multi-VSR+ groups (`RF = 3`). Every pod leads 4 groups and backs up 8 (100% active-active).
- Each group advances its VSR checkpoint anchor every 256 commits (well ahead of the 1,024-slot prepare ring). When a pod restarts with blank RAM (including <250ms `kill -9` restarts), peers detect lag or blank heartbeats immediately, transfer CRC32C-verified group checkpoints labeled with exact `(commit_op, view, checksum)`, install into a shadow `GroupStore` before atomic swap, and replay post-checkpoint deltas.
- Hot-key linearizable reads encountering an uncommitted dirty key (`ReadGate.FenceOnOp`) park in `PendingReadWaiter` and execute immediately on commit rather than returning `-TRYAGAIN`.
- Built-in probes (`aorta --check-ready` -> `CLUSTER READY`, `aorta --send-drain` -> `CLUSTER DRAIN`) gate Kubernetes rolling restarts until every group is `Normal`, view-aligned, has no pending checkpoints, and is caught up to peer-observed `commit_op`.
- Client compatibility includes Valkey Cluster commands (`CLUSTER SLOTS/SHARDS/NODES/INFO/KEYSLOT/READY/DRAIN`, `-MOVED`, `-ASK`) and opt-in `--proxy-redirects`.

## Open Roadmap To-Dos

1. **Dynamic epoch-fenced cluster membership (`3 <-> 6+` pods):** add per-group `{config_epoch, voters[RF]}` fencing in `vsr-blood`, commit swaps through a replicated metadata group, and remove the startup `peers.len() == rf` guard once live migration is end-to-end verified.
2. **Disk WAL durability (`quorum-durable` / `quorum-ram-wal`):** wire `vsr.Effect.Persist` / `PersistView` and `on_wal_written` to fsynced disk segments; keep both modes fail-closed at startup until complete.
3. **Multi-core cluster mode:** shard cluster groups across `--cores N` reactors with per-core `io_uring` and peer bus connections.
