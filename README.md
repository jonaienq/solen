<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/solen-logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/solen-logo-light.svg">
    <img alt="solen" src="docs/assets/solen-logo-dark.svg" width="300">
  </picture>
</p>

<p align="center">
  <strong>Cloud-native, Kubernetes-first, Redis-compatible active-active KV store written in <a href="https://blood-lang.org/">Blood</a>.</strong><br>
  Unkillable in Kubernetes · Live elastic scaling · Up to <strong>5.90M rps</strong> standalone
</p>

<p align="center">
  <a href="https://solen.bloodpkgs.org/"><img src="https://img.shields.io/badge/docs-solen.bloodpkgs.org-e5484d?style=for-the-badge" alt="Docs"></a>
  <img src="https://img.shields.io/badge/Kubernetes-Native%20Operator-326ce5?style=for-the-badge&logo=kubernetes&logoColor=white" alt="Kubernetes">
  <img src="https://img.shields.io/badge/Consensus-Multi--VSR%2B-10b981?style=for-the-badge" alt="Multi-VSR+">
  <img src="https://img.shields.io/badge/Throughput-5.90M%20rps-f59e0b?style=for-the-badge" alt="Throughput">
  <img src="https://img.shields.io/badge/Lost%20Writes-0-06b6d4?style=for-the-badge" alt="Zero Lost Writes">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-64748b?style=for-the-badge" alt="MIT"></a>
</p>

<p align="center">
  <a href="#-unkillable-in-kubernetes">☸️ Kubernetes</a> ·
  <a href="#-performance">⚡ Benchmarks</a> ·
  <a href="#-built-in-features">🧰 Features</a> ·
  <a href="#-solen-operator">🤖 Operator</a> ·
  <a href="#-quick-start">🚀 Quick Start</a>
</p>

> 🧪 **Early beta:** Build from source or deploy with the included Dockerfiles & Helm chart (prebuilt GHCR releases coming soon).

---

## ✨ Why Solen?

| | Capability | What you get |
|---|---|---|
| 🛡️ | **Unkillable HA** | Active-active **Multi-VSR+** across 12 groups — force-kill pods or scale `3 ↔ 5+` live with **0 lost acked writes** & **0 stale reads** |
| ☸️ | **Kubernetes-Native** | 1.5 MB native Blood [`solen-operator`](operator/) — HPA/KEDA `/scale`, quorum-safe upgrades, zero-restart TLS/ACL reload, online PVC auto-expand |
| ⚡ | **Blazing Fast** | **#1 or tied #1 on 52 / 56 commands** standalone (**5.90M PUBLISH · 5.88M PING · 4.72M GET · 4.02M SET**) on shared-nothing `io_uring` cores + SIMD DashTable |
| 🧰 | **Batteries Included** | Atomic compound ops, per-member TTL (`HEXPIRE`/`SEXPIRE`/`ZEXPIRE`), cross-slot `MGET`/`MSET`/`DEL`, JSON, Bloom, Cuckoo, HNSW Vectors, Geo, Lua — **zero C-module CVEs** |
| 💾 | **Disaster-Proof Storage** | CRC32C disk WAL, `.solen-ballast` ENOSPC guard, disk-stall watchdog, corrupt-WAL quarantine, & 5-layer fenced S3 cold-start auto-recovery |

---

## ☸️ Unkillable in Kubernetes

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/solen-k8s-chaos-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/solen-k8s-chaos-light.svg">
    <img alt="Solen Kubernetes Live Chaos and Elastic Scaling Timeline" src="docs/assets/solen-k8s-chaos-dark.svg" width="880">
  </picture>
</p>

Measured across **5 full trials (~13.0M live ops, 253,469 unique never-overwritten acked keys audited 100%)** on **Kind `v1.37.0`** managed by `solen-operator` (`RF=3`, 12 groups, 2 cores/pod, 24 dedicated per-group writers/readers):

| Event | Affected Write Gap (Med / Worst) | Unaffected Groups Gap | Full Heal (Med / Worst) | Lost Writes | Stale Reads |
|---|---:|---:|---:|---:|---:|
| ☠️ **True `kill -9` (`SIGKILL`)** (at 3 pods) | **268.8 ms** / 278.5 ms | **13.3 ms** | **6.22 s** / 7.08 s | **0** | **0** |
| 💥 **Force-delete pod** (at 3 pods) | **23.6 ms** / 26.5 ms | **22.4 ms** | **6.09 s** / 6.67 s | **0** | **0** |
| 📈 **Live scale-up** (`3 → 5` pods) | **95.5 ms** / 105.2 ms | — | **9.33 s** / 10.35 s | **0** | **0** |
| ☠️ **True `kill -9` (`SIGKILL`)** (at 5 pods) | **262.7 ms** / 264.5 ms | **14.2 ms** | **5.52 s** / 5.67 s | **0** | **0** |
| 📉 **Live scale-down** (`5 → 3` pods) | **125.0 ms** / 147.5 ms | — | **6.07 s** / 7.03 s | **0** | **0** |

<details>
<summary>🆚 <strong>Same-cluster Kubernetes <code>SIGKILL</code> HA comparison</strong> (Solen vs. DragonflyDB Operator, Redis Sentinel &amp; Valkey Sentinel)</summary>

Measured on the same Kind `v1.37.0` cluster (3 trials per competitor, killing the active primary container process with `kill -9` / exit `137` under continuous traffic with unique-key durability auditing):

| Engine (K8s HA Deployment) | Write Gap (Med / Worst) | Recovery (Med) | Lost Acked Writes | Stale Reads |
|---|---:|---:|---:|---:|
| **Solen** (`solen-operator`, Multi-VSR+ RF=3) | **268.8 ms** / 278.5 ms *(unaffected: 13.3 ms)* | **6.22 s** | **0** / 253,469 | **0** |
| **DragonflyDB 2.2.1** (`dragonfly-operator v1.9.0`, 3 pods) | 1,865.3 ms / 1,908.3 ms | 14.33 s | **13** / 73,336 | **69** |
| **Redis 8** Sentinel (default 30s / tuned 2s)\* | 687 ms / 473 ms\* | 66.2 s / 45.8 s | **14,510** / **14,430** | **307** / **160** |
| **Valkey 8.1** Sentinel (default 30s / tuned 2s)\* | 707 ms / 669 ms\* | 66.2 s / 46.1 s | **14,441** / **14,512** | **202** / **269** |

\* *Why Sentinel shows a short ~500–700 ms write gap while losing ~4,800 acked keys per trial:* in Kubernetes without AOF/RDB persistence, kubelet restarts the `SIGKILL`ed primary container in ~650 ms — faster than Sentinel's `down-after-ms` threshold — so the pod returns empty as master, accepts writes immediately, and wipes replicas on resync.

</details>

<details>
<summary>🧪 <strong>500 MiB Cgroup Memory-Saturation + Live <code>3 → 5 → 3</code> Stress Proof</strong> (0 OOMKills, 99.5% hot-key retention)</summary>

Under a strict Kubernetes `limits.memory: 500Mi` cgroup (`cgroup-auto` `maxmemory: 260.4 MiB`, `allkeys-lru`, 2 cores/pod, continuous ClusterIP `Service` traffic + 16 KiB fill flood):

| Phase | Service ops/s | Write p50/p99 | Read p50/p99 | Hot-Key Hit% | Max Cgroup RSS | Evicted Keys | OOMKills |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1. Baseline (3 pods) | 6,687 /s | 0.16 / 0.36 ms | 0.10 / 0.27 ms | **100.0%** | 58.4 MiB | 0 | **0** |
| 2. Saturate 3 pods (1.08 GiB written) | 6,633 /s | 0.15 / 0.57 ms | 0.10 / 0.46 ms | **100.0%** | 350.3 MiB | 234,497 | **0** |
| 3. Live scale `3 → 5` while full (`10.66 s`) | 5,417 /s | 0.16 / 0.96 ms | 0.11 / 0.93 ms | **100.0%** | 361.0 MiB | 316,244 | **0** |
| 4. Saturate 5 pods | 6,498 /s | 0.17 / 0.54 ms | 0.11 / 0.39 ms | **100.0%** | 363.6 MiB | 550,240 | **0** |
| 5. Live drain `5 → 3` while full (`9.95 s`) | 5,184 /s | 0.17 / 0.85 ms | 0.11 / 0.67 ms | **99.5%** | 365.3 MiB | 632,592 | **0** |
| 6. Final steady 3 pods (`35,041` keys/pod) | 6,384 /s | 0.16 / 0.38 ms | 0.10 / 0.28 ms | **99.5%** | 359.4 MiB | 533,141 | **0** |

Peak container working set across all 6 phases: **425.8 MiB / 500 MiB** (`0` OOMKills, `0` restarts, `0` steady-state errors).

</details>

<details>
<summary>🔍 <strong>How Solen stays unkillable</strong> (consensus, storage hardening, disk-stall watchdog &amp; S3 auto-recovery)</summary>

- **Active-active Multi-VSR+ ([`vsr-blood`](https://vsr.bloodpkgs.org/)):** Omni-Paxos quorum-connected view selection, proactive primary abdication on quorum loss, monotonic leader leases (`election_timeout > lease`), and PreVote-style disruption guards prevent split-brain and stale reads.
- **RF-preserving elastic scaling:** Every scale-up and drain uses Ongaro §4.1 two-step (`3 → 4 → 3`) voter swaps with `CLUSTER SAFETOEXIT` verification — never dropping a group below quorum.
- **Corruption, ENOSPC &amp; disk-stall immunity:** CRC32C hash-chained WAL, dir-fsync, ping-pong `meta-a`/`meta-b`, benign torn-tail truncation, interior-corruption quarantine into non-voting VSR §4.3 `Recovering`, pre-allocated `.solen-ballast` reserve, and a background `DiskStallDetector` watchdog for hung EBS `fdatasync()` calls.
- **2-tier peer queues:** VSR heartbeats and elections always drain ahead of 1 MiB `CheckpointChunk` transfers so slow followers never trigger view-change storms.
- **5-layer fenced S3 recovery:** Pure-Blood SigV4 streaming backups (fresh wall-clock signing) with `StatusProbe` quorum fencing, SHA-256 verification, and non-regressing manifests recover automatically from total PVC loss.

</details>

---

## ⚡ Performance

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/solen-bench-bars-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/solen-bench-bars-light.svg">
    <img alt="Solen vs Redis, Valkey and DragonflyDB Throughput Chart" src="docs/assets/solen-bench-bars-dark.svg" width="880">
  </picture>
</p>

> 📌 **Standalone vs. HA are strictly separated.** Chart bars show **same-session 5× interleaved 1-node standalone** (4 pinned P-cores, `io_uring`, no replication, persistence off, `-P 16`). **3-Pod RF=3 HA cluster** numbers are in the bottom strip and collapsible table below.

| Standalone 5-Run Interleaved Spread | Median | Min – Max | Median p50 |
|---|---:|---:|---:|
| ✍️ **SET** | **4,024,803 rps** | 3.93M – 4.06M | **0.30 ms** |
| 📖 **GET** | **4,720,854 rps** | 4.25M – 4.98M | **0.28 ms** |
| 🏆 **ZADD** | **2,610,191 rps** | 2.51M – 2.63M | **0.58 ms** |

<details>
<summary>📊 <strong>Full 56-command 5× interleaved standalone table</strong> (39 clear #1, 13 tied #1, 4 behind · transparent losses included)</summary>

*Rigorous win rule: a clear win requires `median(A) > median(B)`, median gap `> IQR(A) + IQR(B)`, AND non-overlapping `[p25, p75]`.*

- **vs. Valkey 8.1.13:** **53 clear wins, 2 ties, 0 losses** *(undefeated across all 55 supported commands; `HEXPIRE` N/A)*
- **vs. DragonflyDB 2.2.1:** **52 clear wins, 3 ties, 1 loss** *(Dragonfly leads: `HGETALL (10f)` -19.8%)*
- **vs. Redis 8.12.2:** **39 clear wins, 14 ties, 3 losses** *(Redis leads: `GETRANGE` -2.7%, `LRANGE (10)` -6.9%, `LRANGE (100)` -2.5%)*

| Command | `solen` | Redis 8.12.2 | Valkey 8.1.13 | DragonflyDB 2.2.1 |
|---|---:|---:|---:|---:|
| PING | **5,882,352** | 5,498,478 | 4,255,801 | 5,820,268 |
| SET | **4,024,803** | 3,726,175 | 1,958,393 | 3,193,853 |
| GET | **4,720,854** | 4,482,456 | 2,560,020 | 3,628,909 |
| INCR | **4,400,527** | 4,251,225 | 2,640,408 | 3,636,514 |
| DECR | **4,376,895** | 4,245,559 | 2,644,765 | 3,645,009 |
| INCRBY | **4,384,722** | 4,129,702 | 2,395,210 | 3,463,268 |
| APPEND | **4,260,020** | 4,081,845 | 2,272,727 | 3,065,270 |
| STRLEN | 5,001,954 | **5,050,265** | 2,631,579 | 3,981,381 |
| GETRANGE | 4,475,757 | **4,602,212** | 2,144,818 | 3,368,466 |
| MSET (4 keys) | **1,593,853** | 1,086,956 | 704,230 | 980,392 |
| MGET (4 keys) | **2,162,731** | 1,810,140 | 1,194,041 | 1,322,325 |
| EXISTS | **5,280,702** | 4,525,119 | 2,862,282 | 3,942,513 |
| TYPE | **4,910,029** | 3,884,039 | 2,644,650 | 3,894,117 |
| EXPIRE | **4,562,954** | 2,689,221 | 1,911,597 | 3,305,898 |
| TTL | **5,146,136** | 4,753,459 | 2,469,136 | 3,875,054 |
| DEL | 4,499,348 | **4,551,334** | 2,454,080 | 3,555,764 |
| HSET | **4,014,970** | 3,722,945 | 2,165,100 | 3,137,303 |
| HGET | **4,749,540** | 4,446,640 | 2,519,754 | 3,285,463 |
| HMGET (4f) | **3,101,052** | 2,536,591 | 1,538,473 | 2,051,552 |
| HINCRBY | **4,585,562** | 3,326,446 | 2,020,202 | 3,119,325 |
| HLEN | **5,315,789** | 4,986,898 | 2,914,419 | 3,951,466 |
| HGETALL (10f) | 612,924 | 642,063 | 642,069 | **764,042** |
| HDEL | **4,598,308** | 4,169,440 | 2,373,950 | 3,149,801 |
| HEXPIRE | **4,188,830** | 2,133,379 | N/A | 2,702,703 |
| LPUSH | **4,011,484** | 640,001 | 559,441 | 2,726,068 |
| RPUSH | **4,376,421** | 3,721,333 | 2,059,212 | 3,082,977 |
| LPOP | **4,249,404** | 552,296 | 495,971 | 2,585,214 |
| RPOP | **4,153,992** | 3,082,977 | 2,000,000 | 3,082,886 |
| LLEN | **5,369,369** | 5,051,124 | 2,898,551 | 4,116,704 |
| LRANGE (10) | 1,785,714 | **1,918,498** | 1,625,774 | 1,818,332 |
| LRANGE (100) | 337,098 | **345,848** | 343,172 | 298,020 |
| SADD | **4,093,660** | 1,941,793 | 1,423,488 | 2,914,496 |
| SISMEMBER | **5,182,392** | 4,638,112 | 2,511,792 | 3,801,384 |
| SCARD | **4,969,136** | 4,725,773 | 2,862,282 | 4,157,278 |
| SMEMBERS (20) | 1,447,003 | **1,578,073** | 897,907 | 1,396,744 |
| SPOP | **3,059,307** | 1,442,773 | 548,887 | 2,644,708 |
| SINTER (2×20) | **1,762,395** | 646,731 | 514,470 | 847,100 |
| ZADD | **2,610,191** | 920,600 | 705,158 | 2,038,253 |
| ZSCORE | **4,790,591** | 4,001,383 | 2,263,097 | 3,572,437 |
| ZCARD | **5,405,406** | 4,878,048 | 2,787,490 | 4,189,975 |
| ZRANK | **5,081,143** | 3,089,033 | 2,051,282 | 3,493,651 |
| ZRANGE (10) | **2,380,952** | 2,083,786 | 1,482,173 | 2,137,834 |
| ZINCRBY | **3,065,359** | 1,118,905 | 864,398 | 2,113,736 |
| ZPOPMIN | **2,773,121** | 2,234,637 | 1,641,031 | 2,699,637 |
| XADD | **4,331,713** | 1,818,257 | 1,322,325 | 2,556,832 |
| XLEN | **5,065,666** | 4,926,861 | 2,919,708 | 4,157,752 |
| XRANGE (10) | **703,616** | 485,455 | 411,324 | 657,437 |
| XREAD (5) | **1,133,226** | 590,905 | 497,204 | 549,078 |
| SETBIT | **4,551,806** | 4,375,970 | 2,366,864 | 3,333,334 |
| GETBIT | **5,315,789** | 4,639,674 | 2,614,379 | 3,846,510 |
| BITCOUNT | **5,298,246** | 4,679,826 | 2,623,035 | 3,800,880 |
| PFADD | **4,423,917** | 1,603,213 | 1,197,605 | 2,450,986 |
| PFCOUNT | **4,776,586** | 4,560,288 | 2,744,450 | 105,842 |
| PUBLISH | **5,904,302** | 4,925,462 | 2,680,089 | 2,614,435 |
| EVAL (INCR) | **1,451,920** | 736,651 | 618,242 | 1,151,086 |
| EVALSHA (INCR) | **1,596,877** | 886,922 | 704,852 | 1,318,026 |

```sh
python3 scripts/bench_all_cmds.py --solen-bin ./target/solen --server-cpus 2-5 --client-cpus 6-9 --out bench_results.json
```

</details>

<details>
<summary>🔄 <strong>3-Pod RF=3 HA Cluster throughput matrix</strong> (12 Multi-VSR+ groups, 3× repeats, non-oversubscribed 10-CPU host)</summary>

| Configuration | Durability | SET (p50) | GET (p50) |
|---|---|---:|---:|
| 3 pods × 1c, `MOVED`, HMAC bus auth | `quorum-durable` (`fdatasync`) | **359,043 rps** (2.21 ms) | **3,590,438 rps** (0.18 ms) |
| 3 pods × 1c, `MOVED`, no HMAC | `quorum-durable` (`fdatasync`) | **358,804 rps** (2.24 ms) | **3,590,438 rps** (0.17 ms) |
| 3 pods × 1c, `MOVED`, HMAC bus auth | `quorum-ram` | **597,610 rps** (2.14 ms) | **3,590,438 rps** (0.21 ms) |
| 3 pods × 1c, `MOVED`, no HMAC | `quorum-ram` | **597,874 rps** (2.20 ms) | **3,590,438 rps** (0.20 ms) |
| 3 pods × 2c, `MOVED`, HMAC bus auth | `quorum-ram` | **598,670 rps** (1.69 ms) | **1,796,412 rps** (0.33 ms) |
| 3 pods × 2c, `MOVED`, no HMAC | `quorum-ram` | **598,936 rps** (1.83 ms) | **1,796,407 rps** (0.32 ms) |

</details>

---

## 🧰 Built-In Features

- ⚛️ **Atomic Compound Ops** — Native CAS & rate-limiter primitives without Lua boilerplate.
- ⏱️ **Per-Member TTL** — Individual field/member expiry across Hashes, Sets, and Sorted Sets.
- 📡 **Client-Side Caching & Reactive Push** — Bounded `CLIENT TRACKING`, keyspace notifications & `OBSERVE`.
- 📊 **Zero-Sidecar Telemetry** — Built-in `HOTKEYS`, `BIGKEYS`, `MEMORY PREFIXES` & Prometheus `/metrics`.
- 🔀 **Cross-Slot Cluster Ops** — Transparent multi-key `MGET`/`MSET`/`DEL`, `CLUSTERSCAN` & multi-shard Lua.
- 🧩 **Native Data Structures** — JSON, Scalable Bloom, Cuckoo, HNSW Vector Sets, Geo, Streams, HLL, Lua & `FUNCTION`.
- 🧹 **Full Eviction & RDB/S3** — 10 eviction policies (LRU/LFU/SIEVE/S3-FIFO/TTL), RDB v11 & streaming S3/GCS/MinIO backups.

<details>
<summary>📖 <strong>Expand full command &amp; capability reference</strong></summary>

| Category | Commands &amp; Details |
|---|---|
| ⚛️ **Atomic Compounds** | `SET IFEQ\|IFNE\|IFDEQ\|IFDNE`, `INCR`/`INCRBY` + `EX\|PX\|EXAT\|PXAT`, `MSETEX`, `HSETEX`, `DELEX` |
| ⏱️ **Per-Member TTL** | `HEXPIRE*`/`HTTL`/`HPTTL`/`HPERSIST`, `SEXPIRE*`/`STTL`/`SPTTL`/`SPERSIST`, `ZEXPIRE*`/`ZTTL`/`ZPTTL`/`ZPERSIST` |
| 📡 **Caching &amp; Events** | Bounded `CLIENT TRACKING` (FIFO cap + eviction invalidation + O(1) disconnect cleanup), `notify-keyspace-events`, `OBSERVE`/`UNOBSERVE` |
| 📊 **Telemetry** | Constant-memory HeavyKeeper `HOTKEYS`, `MEMORY PREFIXES`, `MEMORY BIGKEYS`, Prometheus `/metrics` |
| 🔀 **Cluster Ergonomics** | Cross-slot `MGET`/`MSET`/`DEL`/`UNLINK`/`EXISTS`, `CLUSTERSCAN`, transparent `SCAN` in proxy mode, multi-shard Lua, VSR-replicated `ACL`/`CONFIG`/`FUNCTION` |
| 🧩 **Data Structures** | `GEO*`, `JSON.*`, `BF.*`, `CF.*`, `VADD`/`VSIM`/… (HNSW), Streams, Bitmaps, HyperLogLog, Lua + `FUNCTION` |
| 🧹 **Eviction &amp; RDB/S3** | `noeviction`, `allkeys-lru`/`sieve`, `volatile-lru`, `volatile-ttl`, `allkeys-lfu`/`s3fifo`, `allkeys-random`, `volatile-random`; `DUMP`/`RESTORE`/`BGSAVE RDB`/`RDBLOAD`, `BGSAVE S3` |

</details>

---

## 🤖 `solen-operator`

A **1.5 MB native Blood Kubernetes operator** ([`operator/`](operator/)) with zero GC pauses, Server-Side Apply, OpenSSL 3 TLS/mTLS, and Lease leader election.

- 🔄 **Quorum-safe rolling upgrades** — 1 pod at a time, gated on healthy voters &amp; zero active swaps, with auto-rollback.
- 📈 **Elastic `/scale` for HPA &amp; KEDA** — Automates `--join`, `CLUSTER SCALEUP`, `CLUSTER DRAINNODE` &amp; `SAFETOEXIT`.
- 🔐 **Zero-restart security** — `0400` file-mounted TLS/ACL Secrets, live cert/ACL hot-reload, auto HMAC cluster-bus secret.
- 💾 **Self-healing storage &amp; backups** — Online PVC auto-expansion (with cooldown + ENOSPC emergency bypass), `Multi-Attach` deadlock guard, &amp; cron/on-demand `SolenBackup` CRDs to local disk or S3.

<details>
<summary>📄 <strong>Example <code>SolenCluster</code> manifest &amp; operator deep-dive</strong></summary>

```yaml
apiVersion: solen.io/v1alpha1
kind: SolenCluster
metadata:
  name: prod-cache
spec:
  replicas: 3
  replicationFactor: 3
  groups: 12
  cores: 4
  durability: quorum-durable
  scheduling:
    strictZoneSpread: true
  storage:
    enabled: true
    size: 50Gi
    autoExpand:
      enabled: true
      maxSize: 500Gi
  metrics:
    enabled: true
```

- **CRDs:** [`SolenCluster`](operator/crds/solenclusters.solen.io.yaml) &amp; [`SolenBackup`](operator/crds/solenbackups.solen.io.yaml) with CEL validation.
- **Probes &amp; healing:** 5-minute `startupProbe` restore window, non-aggressive 90s `livenessProbe`, fast `readinessProbe`, 300s `NotReady` grace (fast 30s for `Evicted`/`OOMKilled`), quorum-floor healing.
- **Multi-AZ &amp; hardening:** `automountServiceAccountToken: false`, hostname `podAntiAffinity`, strict zone `topologySpreadConstraints` (`DoNotSchedule` + `minDomains: 3`), `/healthz`, `/readyz`, `/metrics`, `ServiceMonitor`.

</details>

---

## 🚀 Quick Start

### ☸️ Kubernetes (Helm + `solen-operator`)

```sh
helm install solen ./deploy/charts/solen \
  --set replicas=3 \
  --set cores=4 \
  --set durability=quorum-durable \
  --set metrics.enabled=true \
  --set operator.enabled=true \
  --set auth.autoGenerateClusterSecret=true
```

<details>
<summary>🔨 <strong>Build from source &amp; run locally (standalone + 3-pod HA + live <code>3 ↔ 6</code> scaling)</strong></summary>

Requires [Blood `0.0.26+`](https://blood-lang.org/).

```sh
blood pkg fetch && blood check --all-errors && blood lint && blood test --guard
blood build solen.main -o target/solen --opt 3 --lto full
# Optional two-stage PGO build:
./scripts/build_pgo.sh target/solen

# Standalone (4 cores, Prometheus metrics)
./target/solen --host 0.0.0.0 --port 6379 --cores 4 --metrics-port 9121
```

**Local 3-pod RF=3 HA cluster + live scaling (`3 ↔ 6` pods):**

```sh
PEERS="0=127.0.0.1:17000:17100,1=127.0.0.1:17001:17110,2=127.0.0.1:17002:17120"
./target/solen --cluster-mode cluster --node-id 0 --cores 4 --rf 3 --cluster-secret dev --peers "$PEERS"
./target/solen --cluster-mode cluster --node-id 1 --cores 4 --rf 3 --cluster-secret dev --peers "$PEERS"
./target/solen --cluster-mode cluster --node-id 2 --cores 4 --rf 3 --cluster-secret dev --peers "$PEERS"

# Scale 3 -> 6 online (start pods 3..5 with --join, then rebalance)
valkey-cli -p 17000 CLUSTER SCALEUP "3=127.0.0.1:17003:17130,4=127.0.0.1:17004:17140,5=127.0.0.1:17150"

# Drain & scale back safely
valkey-cli -p 17000 CLUSTER DRAINNODE "5,4,3"
valkey-cli -p 17000 CLUSTER SAFETOEXIT 5   # wait for :1 before stopping pod 5
```

</details>

<details>
<summary>✅ <strong>Verification, compatibility &amp; chaos test suites</strong></summary>

- **Unit &amp; lint:** `261` guarded server tests + `70` guarded operator tests + `57` `vsr-blood` tests (`0` lint findings).
- **Drop-in parity:** `80/80` compat checks ([test_redis_compat.py](tests/compat/test_redis_compat.py)), `117/117` peer regressions ([test_peer_consolidated.py](tests/compat/test_peer_consolidated.py)), plus **`redis-py`**, **`ioredis`**, and **`go-redis/v9`** SDK suites.
- **Torture &amp; DR:** `16/16` killer-feature E2E, `6/6` extensive multi-pod placement, `13/13` eviction torture, `7/7` DR/corruption/S3 wipe suites.
- **Kubernetes &amp; Jepsen:** `36/36` Kyverno Chainsaw passes across K8s `v1.27 → v1.37` + linearizability soak (`781k ops`, 26 faults including simultaneous all-pod `kill -9` → `0` violations, `0` lost keys).

</details>

---

📚 **Docs:** [solen.bloodpkgs.org](https://solen.bloodpkgs.org/) · 🏗️ **Architecture:** [ADR 0001](docs/adr/0001-solen-architecture.md) · ☸️ **Chart:** [deploy/charts/solen/](deploy/charts/solen/) · 📄 **License:** [MIT](LICENSE)
