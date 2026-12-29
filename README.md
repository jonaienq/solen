<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/solen-logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/solen-logo-light.svg">
    <img alt="solen" src="docs/assets/solen-logo-dark.svg" width="300">
  </picture>
</p>

<p align="center">
  <strong>Cloud-native, Kubernetes-first, Redis-compatible active-active KV store written in <a href="https://blood-lang.org/">Blood</a>.</strong><br>
  Unkillable in Kubernetes · Live elastic scaling · Up to <strong>5.95M rps</strong> standalone
</p>

<p align="center">
  <a href="https://solen.bloodpkgs.org/"><img src="https://img.shields.io/badge/docs-solen.bloodpkgs.org-e5484d?style=for-the-badge" alt="Docs"></a>
  <img src="https://img.shields.io/badge/Kubernetes-Native%20Operator-326ce5?style=for-the-badge&logo=kubernetes&logoColor=white" alt="Kubernetes">
  <img src="https://img.shields.io/badge/Consensus-Multi--VSR%2B-10b981?style=for-the-badge" alt="Multi-VSR+">
  <img src="https://img.shields.io/badge/Throughput-5.95M%20rps-f59e0b?style=for-the-badge" alt="Throughput">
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
| ⚡ | **Blazing Fast** | **#1 overall on 50 / 56 commands** standalone (**4.26M SET · 4.91M GET · 5.95M PING**) on shared-nothing `io_uring` cores + SIMD DashTable |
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

Measured across **5 full trials (~10.0M live ops)** on **Kind `v1.37.0`** managed by `solen-operator` (`RF=3`, 12 groups, 2 cores/pod):

| Event | Recovery (Med / Worst) | Lost Acked Writes | Stale Reads |
|---|---:|---:|---:|
| 💥 **Force-delete pod** (at 3 pods) | **6.46 s** / 6.57 s | **0** | **0** |
| 📈 **Live scale-up** (`3 → 5` pods) | **10.55 s** / 10.62 s | **0** | **0** |
| 💥 **Force-delete pod** (at 5 pods) | **6.47 s** / 6.49 s | **0** | **0** |
| 📉 **Live scale-down** (`5 → 3` pods) | **6.06 s** / 7.08 s | **0** | **0** |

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

> 📌 **Standalone vs. HA are strictly separated.** Chart bars show **1-node standalone** (4 pinned P-cores, `io_uring`, no replication, persistence off, `-P 16`). **3-Pod RF=3 HA cluster** numbers are in the bottom strip and collapsible table below.

| Standalone 5-Run Spread | Median | Min – Max | Median p50 |
|---|---:|---:|---:|
| ✍️ **SET** | **4,256,282 rps** | 4.08M – 4.31M | **0.26 ms** |
| 📖 **GET** | **4,913,179 rps** | 4.49M – 5.06M | **0.25 ms** |
| 🏆 **ZADD** | **2,649,065 rps** | 2.60M – 2.65M | **0.58 ms** |

<details>
<summary>📊 <strong>Full 56-command standalone table</strong> (50/56 #1 overall · transparent losses included)</summary>

- **Beats Redis 8.12.2:** 51 / 56 *(Redis leads: `GETRANGE` -5%, `HGETALL (10f)` -3%, `LLEN` -29%, `LRANGE (10)` -22%, `LRANGE (100)` -6%)*
- **Beats Valkey 8.1.13:** 52 / 55 *(Valkey leads: `HGETALL (10f)` -1%, `LRANGE (10)` -9%, `LRANGE (100)` -9%; `HEXPIRE` N/A)*
- **Beats DragonflyDB 2.2.1:** 52 / 56 *(Dragonfly leads: `HGETALL (10f)` -25%, `LLEN` -12%, `LRANGE (10)` -17%, `SMEMBERS (20)` -3%)*

| Command | `solen` | Redis 8.12.2 | Valkey 8.1.13 | DragonflyDB 2.2.1 |
|---|---:|---:|---:|---:|
| PING | **5,948,200** | 5,656,160 | 4,288,007 | 5,906,183 |
| SET | **4,021,027** | 3,792,889 | 1,939,403 | 3,219,355 |
| GET | **4,878,049** | 4,568,378 | 2,572,427 | 3,611,794 |
| INCR | **4,223,297** | 4,150,095 | 2,631,636 | 3,644,704 |
| DECR | **4,317,353** | 4,255,320 | 2,627,279 | 3,644,704 |
| INCRBY | **4,114,960** | 4,082,058 | 2,402,424 | 3,426,172 |
| APPEND | **4,113,071** | 4,041,029 | 2,253,575 | 3,089,218 |
| STRLEN | **5,051,483** | 5,051,124 | 2,649,007 | 4,010,707 |
| GETRANGE | 4,305,991 | **4,533,557** | 2,197,802 | 3,368,825 |
| MSET (4 keys) | **1,639,511** | 1,076,722 | 701,754 | 986,441 |
| MGET (4 keys) | **2,174,555** | 1,785,785 | 1,152,766 | 1,298,729 |
| EXISTS | **5,180,280** | 4,880,631 | 2,812,047 | 3,934,512 |
| TYPE | **5,111,977** | 4,402,724 | 2,662,252 | 3,878,970 |
| EXPIRE | **4,495,224** | 2,662,252 | 1,907,062 | 3,265,471 |
| TTL | **5,212,332** | 4,735,884 | 2,480,638 | 3,836,996 |
| DEL | **4,494,950** | 3,864,734 | 2,439,024 | 3,540,100 |
| HSET | **4,044,022** | 2,898,703 | 2,162,162 | 3,131,638 |
| HGET | **4,821,327** | 4,424,888 | 2,519,704 | 3,194,573 |
| HMGET (4f) | **2,867,420** | 2,500,635 | 1,542,928 | 2,025,381 |
| HINCRBY | **4,446,339** | 3,333,449 | 2,020,228 | 3,041,869 |
| HLEN | **5,333,333** | 5,018,516 | 2,893,642 | 3,639,161 |
| HGETALL (10f) | 624,124 | 643,605 | 629,439 | **827,577** |
| HDEL | **4,651,163** | 4,380,953 | 2,388,124 | 3,114,144 |
| HEXPIRE | **4,235,024** | 2,110,862 | N/A | 2,581,182 |
| LPUSH | **4,036,399** | 639,749 | 560,224 | 2,735,324 |
| RPUSH | **4,377,020** | 3,712,838 | 2,059,212 | 3,102,163 |
| LPOP | **4,167,798** | 543,478 | 495,510 | 2,527,816 |
| RPOP | **3,959,602** | 3,018,998 | 2,002,513 | 3,107,109 |
| LLEN | 3,578,872 | **5,032,442** | 2,904,446 | 4,071,326 |
| LRANGE (10) | 1,482,151 | **1,909,341** | 1,625,605 | 1,794,769 |
| LRANGE (100) | 325,213 | 347,348 | **356,651** | 292,477 |
| SADD | **3,983,748** | 1,944,185 | 1,422,226 | 2,877,923 |
| SISMEMBER | **5,351,351** | 4,709,889 | 2,543,739 | 3,739,316 |
| SCARD | **5,423,917** | 4,640,337 | 2,872,559 | 4,201,663 |
| SMEMBERS (20) | 1,593,701 | 1,571,923 | 896,870 | **1,649,897** |
| SPOP | **3,096,291** | 1,445,351 | 547,009 | 2,614,546 |
| SINTER (2×20) | **1,702,282** | 654,155 | 517,476 | 854,917 |
| ZADD | **2,568,345** | 919,018 | 704,536 | 2,054,444 |
| ZSCORE | **4,984,959** | 4,020,202 | 2,216,084 | 3,571,852 |
| ZCARD | **5,351,351** | 4,955,977 | 2,758,816 | 3,810,215 |
| ZRANK | **4,893,104** | 3,131,344 | 2,051,309 | 3,534,130 |
| ZRANGE (10) | **2,299,610** | 2,063,281 | 1,476,115 | 2,016,748 |
| ZINCRBY | **2,991,453** | 1,127,561 | 863,931 | 2,097,025 |
| ZPOPMIN | **2,786,058** | 2,247,191 | 1,629,335 | 2,680,684 |
| XADD | **4,469,697** | 1,822,575 | 1,315,790 | 2,540,376 |
| XLEN | **5,265,437** | 4,552,721 | 2,898,551 | 4,092,152 |
| XRANGE (10) | **697,482** | 485,334 | 412,170 | 654,712 |
| XREAD (5) | **1,133,263** | 583,095 | 497,824 | 553,256 |
| SETBIT | **4,754,509** | 4,409,435 | 2,366,864 | 3,305,898 |
| GETBIT | **5,369,369** | 4,741,206 | 2,605,891 | 3,864,825 |
| BITCOUNT | **5,405,406** | 4,660,309 | 2,635,936 | 3,820,588 |
| PFADD | **4,486,129** | 1,616,181 | 1,203,926 | 2,456,882 |
| PFCOUNT | **4,747,899** | 4,597,228 | 2,758,621 | 106,918 |
| PUBLISH | **5,882,353** | 4,838,252 | 2,618,792 | 2,610,191 |
| EVAL (INCR) | **1,423,578** | 748,449 | 621,121 | 1,152,747 |
| EVALSHA (INCR) | **1,612,956** | 882,040 | 701,754 | 1,311,490 |

```sh
python3 scripts/bench_all_cmds.py --solen-bin ./target/solen --server-cpus 2-5 --client-cpus 6-9 --out bench_results.json
```

</details>

<details>
<summary>🔄 <strong>3-Pod RF=3 HA Cluster throughput matrix</strong> (12 Multi-VSR+ groups, MOVED vs proxy, RAM vs fdatasync)</summary>

| Configuration | Durability | SET (p50) | GET (p50) |
|---|---|---:|---:|
| 3 pods × 1c, `MOVED`, HMAC bus auth | `quorum-durable` (`fdatasync`) | **358,804 rps** (2.22 ms) | **3,585,657 rps** (0.19 ms) |
| 3 pods × 1c, `MOVED` | `quorum-durable` (`fdatasync`) | **512,918 rps** (2.08 ms) | **3,595,219 rps** (0.22 ms) |
| 3 pods × 1c, `MOVED` | `quorum-ram` | **664,599 rps** (2.00 ms) | **2,994,012 rps** (0.20 ms) |
| 3 pods × 4c, `MOVED` | `quorum-ram` | **855,676 rps** (1.27 ms) | **2,992,024 rps** (0.31 ms) |
| 3 pods × 1c, transparent proxy | `quorum-ram` | **522,424 rps** (2.26 ms) | **1,792,586 rps** (0.57 ms) |
| 3 pods × 1c, `MOVED` | `quorum-ram-wal` | **478,596 rps** (2.07 ms) | **2,390,438 rps** (0.20 ms) |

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

- **Unit &amp; lint:** `241` guarded server tests + `66` guarded operator tests + `57` `vsr-blood` tests (`0` lint findings).
- **Drop-in parity:** `80/80` compat checks ([test_redis_compat.py](tests/compat/test_redis_compat.py)), `117/117` peer regressions ([test_peer_consolidated.py](tests/compat/test_peer_consolidated.py)), plus **`redis-py`**, **`ioredis`**, and **`go-redis/v9`** SDK suites.
- **Torture &amp; DR:** `16/16` killer-feature E2E, `6/6` extensive multi-pod placement, `13/13` eviction torture, `7/7` DR/corruption/S3 wipe suites.
- **Kubernetes &amp; Jepsen:** `36/36` Kyverno Chainsaw passes across K8s `v1.27 → v1.37` + linearizability soak (`781k ops`, 26 faults including simultaneous all-pod `kill -9` → `0` violations, `0` lost keys).

</details>

---

📚 **Docs:** [solen.bloodpkgs.org](https://solen.bloodpkgs.org/) · 🏗️ **Architecture:** [ADR 0001](docs/adr/0001-solen-architecture.md) · ☸️ **Chart:** [deploy/charts/solen/](deploy/charts/solen/) · 📄 **License:** [MIT](LICENSE)
