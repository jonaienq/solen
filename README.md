<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/solen-logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/solen-logo-light.svg">
    <img alt="solen" src="docs/assets/solen-logo-dark.svg" width="300">
  </picture>
</p>

<p align="center">
  <strong>Cloud-native, Kubernetes-first, Redis-compatible active-active KV store written in <a href="https://blood-lang.org/">Blood</a>.</strong><br>
  Disruption-resistant HA in Kubernetes · Live elastic scaling · Up to <strong>6.35M rps</strong> standalone (<strong>54/56</strong> first or tied)
</p>

<p align="center">
  <a href="https://solen.bloodpkgs.org/"><img src="https://img.shields.io/badge/docs-solen.bloodpkgs.org-e5484d?style=for-the-badge" alt="Docs"></a>
  <img src="https://img.shields.io/badge/Kubernetes-Native%20Operator-326ce5?style=for-the-badge&logo=kubernetes&logoColor=white" alt="Kubernetes">
  <img src="https://img.shields.io/badge/Consensus-Multi--VSR%2B-10b981?style=for-the-badge" alt="Multi-VSR+">
  <img src="https://img.shields.io/badge/Throughput-6.35M%20rps-f59e0b?style=for-the-badge" alt="Throughput">
  <img src="https://img.shields.io/badge/Lost%20Writes-0-06b6d4?style=for-the-badge" alt="Zero Lost Writes">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-64748b?style=for-the-badge" alt="MIT"></a>
</p>

<p align="center">
  <a href="#-kubernetes-fault-tolerance--elastic-scaling">☸️ Kubernetes</a> ·
  <a href="#-performance">⚡ Benchmarks</a> ·
  <a href="#-built-in-features">🧰 Features</a> ·
  <a href="#-solen-operator">🤖 Operator</a> ·
  <a href="#-quick-start">🚀 Quick Start</a>
</p>

> 🧪 **Early beta ([`v0.1.0-beta.2`](https://github.com/jonaienq/solen/releases/tag/v0.1.0-beta.2)):** Prebuilt multi-arch (`amd64` + `arm64`) GHCR images, OCI Helm chart, and native Linux binaries are live.

---

## ✨ Why Solen?

| | Capability | What you get |
|---|---|---|
| 🛡️ | **Disruption-Resistant HA** | Active-active **Multi-VSR+** across 12 groups — survives pod `SIGKILL` and live `3 ↔ 5+` scaling with measured sub-300 ms failover pauses, **0 lost acked writes**, &amp; **0 stale reads** |
| ☸️ | **Kubernetes-Native** | 1.5 MB native Blood [`solen-operator`](operator/) — HPA/KEDA `/scale`, quorum-safe upgrades, zero-restart TLS/ACL reload, online PVC auto-expand |
| ⚡ | **Blazing Fast** | **54 / 56 first or tied** standalone 4c (**6.35M SETBIT · 5.93M GET · 4.97M SET · 5.88M HGET**; behind on `PING` &amp; `LRANGE (100)`) &amp; **21 / 21 unbeaten** on 1 core |
| 🧰 | **Batteries Included** | Atomic compound ops, per-member TTL (`HEXPIRE`/`SEXPIRE`/`ZEXPIRE`), cross-slot `MGET`/`MSET`/`DEL`, JSON, Bloom, Cuckoo, HNSW Vectors, Geo, Lua — **zero C-module CVEs** |
| 💾 | **Disaster-Proof Storage** | CRC32C disk WAL, `.solen-ballast` ENOSPC guard, disk-stall watchdog, corrupt-WAL quarantine, & 5-layer fenced S3 cold-start auto-recovery |

---

## ☸️ Kubernetes Fault Tolerance &amp; Elastic Scaling

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/solen-k8s-chaos-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/solen-k8s-chaos-light.svg">
    <img alt="Solen Kubernetes Live Chaos and Elastic Scaling Timeline" src="docs/assets/solen-k8s-chaos-dark.svg" width="880">
  </picture>
</p>

Measured across **3 full trials (~6.86M live ops, `3,330,458` unique never-overwritten acked keys audited 100%)** on **Kind `v1.37.0`** managed by `solen-operator` (`RF=3`, 12 groups, 1 core/pod zero-oversubscription, 24 dedicated per-group writers/readers, commit `ade3f3e`):

| Event | Max Write Gap (Med / Worst) | Unaffected Groups Gap | Full Heal (Med / Worst) | Lost Writes | Stale Reads |
|---|---:|---:|---:|---:|---:|
| ☠️ **True `kill -9` (`SIGKILL`)** (at 3 pods) | **271.3 ms** / 280.5 ms | **13.1 ms** | **8.29 s** / 8.86 s | **0** | **0** |
| 💥 **Force-delete pod** (at 3 pods) | **19.0 ms** / 255.1 ms\* | **18.5 ms** | **7.79 s** / 10.13 s | **0** | **0** |
| 📈 **Live scale-up** (`3 → 5` pods) | **27.3 ms** / 52.1 ms | — | **10.40 s** / 10.40 s | **0** | **0** |
| ☠️ **True `kill -9` (`SIGKILL`)** (at 5 pods) | **263.8 ms** / 264.7 ms | **41.4 ms** *(min 22.8 ms)* | **4.60 s** / 4.65 s | **0** | **0** |
| 📉 **Live scale-down** (`5 → 3` pods) | **144.0 ms** / 153.7 ms | — | **6.22 s** / 6.25 s | **0** | **0** |

*\*Affected groups had a `15.3 ms` median write gap (`19.0 ms` worst); in 1 of 3 trials, post-restart automatic leader rebalancing briefly handed off a shard back to the rejoined pod (`255.1 ms` single-group handoff).*

<details>
<summary>🆚 <strong>Matched-fault Kubernetes failover comparison</strong> (3 faults × Solen, DragonflyDB Operator, Redis &amp; Valkey Cluster/Sentinel)</summary>

Every row within each table uses the **exact same fault injection** and the **exact same client probe** (`probe_timeline.py` v2: 12 per-group writers + 12 linearizable readers, `1.2 s` socket timeout, `--unique-every 1` auditing 100% of acknowledged writes) on **Kind `v1.37.0`** backed by real LUKS+`btrfs` NVMe (`APPLE SSD AP2048R 1.8T`, `local-path` PVCs — zero `tmpfs`, 3 trials each; Solen rows measured on `ade3f3e`).

#### 1. Crash + Pod Network Isolation (`kill -9` + 50 ms TCP EOF + `ip link set eth0 down`)
Forces a **true primary-to-replica failover** (`3/3` confirmed on every engine) by preventing kubelet's in-place container restart from reclaiming the primary role:

| Engine (K8s HA Deployment) | Confirmed Failovers | Affected Write Gap (Med / Worst) | Unaffected Shards Gap (W / R Med) | Lost Acked Writes | Stale Reads |
|---|---:|---:|---:|---:|---:|
| **Solen** (`solen-operator`, RF=3, 3 pods, 1c, `quorum-ram`) | **3 / 3** | **1,260.7 ms** / 1,275.3 ms | **4.6 ms** / **4.8 ms** | **0** / 605,500 | **0** |
| **Solen** (`solen-operator`, RF=3, 3 pods, 1c, `quorum-ram-wal` PVC) | **3 / 3** | **1,266.7 ms** / 2,462.6 ms | **7.7 ms** / **6.3 ms** | **0** / 586,375 | **0** |
| **Solen** (`solen-operator`, RF=3, 3 pods, 1c, `quorum-durable` PVC) | **3 / 3** | **1,313.0 ms** / 1,324.6 ms | **76.6 ms** / **5.1 ms** | **0** / 13,360 | **0** |
| **DragonflyDB `v2.2.1`** (`dragonfly-operator v1.9.0`, 3 pods) | 3 / 3 | 2,307.9 ms / 2,326.9 ms | — | **29** / 644,364 | **39** |
| **Redis `8.12.2`** Sentinel (tuned `2s`, AOF everysec, 3 pods) | 3 / 3 | 3,926.7 ms / 3,929.4 ms | — | 0 / 503,318 | 0 |
| **Valkey `8.1.13`** Sentinel (tuned `2s`, AOF everysec, 3 pods) | 3 / 3 | 3,927.2 ms / 3,928.6 ms | — | 0 / 499,912 | 0 |
| **Redis `8.12.2`** Cluster (6 pods 3M+3R, tuned `2s`, AOF) | 3 / 3 | 4,887.1 ms / 6,100.7 ms | **944.5 ms** (`CLUSTERDOWN`) | 0 / 625,613 | 0 |
| **Valkey `8.1.13`** Cluster (6 pods 3M+3R, tuned `2s`, AOF) | 3 / 3 | 4,892.4 ms / 6,099.2 ms | **971.2 ms** (`CLUSTERDOWN`) | 0 / 617,702 | 0 |
| **Redis `8.12.2`** Cluster (6 pods 3M+3R, default `15s`, AOF) | 3 / 3 | 20,579.6 ms / 22,991.5 ms | **815.5 ms** (`CLUSTERDOWN`) | 0 / 1,439,883 | 0 |
| **Valkey `8.1.13`** Cluster (6 pods 3M+3R, default `15s`, AOF) | 3 / 3 | 20,591.3 ms / 23,005.7 ms | **860.2 ms** (`CLUSTERDOWN`) | 0 / 1,365,504 | 0 |

*Why Solen's affected gap is ~1.26–1.31 s here vs 271 ms under plain `kill -9`:* once `eth0` is blackholed, any client retry routed to the isolated pod waits on the probe's `1.2 s` TCP connect timeout (`1× 1.2 s`; 1 of 3 `quorum-ram-wal` trials hit `2× 1.2 s` = `2,462.6 ms` when a second retry attempted the blackholed pod before endpoint removal). That same `1.2 s` client timeout applies equally to every engine in the table. Because all WAL `fdatasync()`, snapshot, RDB, and metadata I/O run on a dedicated background worker thread with per-tick cross-socket group commit, even zero-RPO `quorum-durable` on real LUKS+`btrfs` NVMe keeps unaffected reads at **5.1 ms** (`76.6 ms` unaffected writes = one hardware `fdatasync`) while Redis/Valkey Cluster stall **all unaffected shards for 816–971 ms** (`CLUSTERDOWN` under default `cluster-require-full-coverage yes`).

#### 2. Isolated Pod (`ip link set eth0 down` ONLY — no `kill -9`, no TCP FIN/RST)
Cuts one primary pod's network interface while its Kubernetes node stays healthy and the primary process stays alive with no TCP close, so peers and clients must detect the unreachable pod via heartbeats, leases, and timeouts:

| Engine (K8s HA Deployment) | Confirmed Failovers | Affected Write Gap (Med / Worst) | Unaffected Shards Gap (W / R Med) | Lost Acked Writes | Stale Reads |
|---|---:|---:|---:|---:|---:|
| **Solen** (`solen-operator`, RF=3, 3 pods, 1c, `quorum-ram-wal` PVC) | **3 / 3** | **1,207.0 ms** / 1,458.8 ms | **7.2 ms** / **6.4 ms** | **0** / 604,128 | **0** |
| **Solen** (`solen-operator`, RF=3, 3 pods, 1c, `quorum-durable` PVC) | **3 / 3** | **1,237.1 ms** / 1,246.3 ms | **52.5 ms** / **2.3 ms** | **0** / 12,912 | **0** |
| **Solen** (`solen-operator`, RF=3, 3 pods, 1c, `quorum-ram`) | **3 / 3** | **1,459.9 ms** / 1,460.0 ms | **3.9 ms** / **4.0 ms** | **0** / 495,086 | **0** |
| **Valkey `8.1.13`** Cluster (6 pods 3M+3R, tuned `2s`, AOF) | 3 / 3 | 3,876.4 ms / 3,878.7 ms | **949.9 ms** (`CLUSTERDOWN`) | 0 / 621,627 | 0 |
| **Redis `8.12.2`** Cluster (6 pods 3M+3R, tuned `2s`, AOF) | 3 / 3 | 3,877.7 ms / 5,082.2 ms | **1,129.8 ms** (`CLUSTERDOWN`) | 0 / 623,636 | 0 |
| **Redis `8.12.2`** Sentinel (tuned `2s`, AOF everysec, 3 pods) | 3 / 3 | 5,077.4 ms / 5,079.1 ms | — | 0 / 493,331 | 0 |
| **Valkey `8.1.13`** Sentinel (tuned `2s`, AOF everysec, 3 pods) | 3 / 3 | 5,078.2 ms / 5,078.4 ms | — | 0 / 495,330 | 0 |
| **Redis `8.12.2`** Cluster (6 pods 3M+3R, default `15s`, AOF) | 3 / 3 | 18,364.5 ms / 19,574.4 ms | **900.3 ms** (`CLUSTERDOWN`) | 0 / 1,292,492 | 0 |
| **Valkey `8.1.13`** Cluster (6 pods 3M+3R, default `15s`, AOF) | 3 / 3 | 20,781.6 ms / 23,192.3 ms | **813.9 ms** (`CLUSTERDOWN`) | 0 / 1,442,025 | 0 |
| **DragonflyDB `v2.2.1`** (`dragonfly-operator v1.9.0`, 3 pods) | **0 / 3** | **>75,000 ms** *(isolated pod only; no failover in 75 s)*\* | — | *(total outage)* | — |

*\*Solen finishes Multi-VSR+ consensus failover in **~654–1,161 ms** on an isolated pod, so the measured `1.21–1.46 s` client write gap is dominated by the probe's `1.2 s` TCP read timeout (+ `0.25 s` dead-seed timeout when the isolated pod is `seeds[0]`). `dragonfly-operator v1.9.0` checks pod health via an in-container `localhost:9999` `exec` probe; because `lo` and the Kind node remain healthy while `eth0` is down, `df-ha-0` stayed `1/1 Ready` (`role=master`) for the entire 75 s window. This demonstrates an isolated-pod failure mode, not a full Kubernetes node loss (where Kubernetes eventually marks the node and its pods `NotReady`, allowing the operator to react).*

#### 3. Plain `kill -9` (`SIGKILL`, no network isolation)
Process crash inside the running pod (`exit 137`) with pod networking intact:

| Engine (K8s HA Deployment) | Affected Write Gap (Med / Worst) | Unaffected Shards Gap | Behavior on Plain `kill -9` | Lost Acked Writes | Stale Reads |
|---|---:|---:|---|---:|---:|
| **Solen** (`solen-operator`, Multi-VSR+ RF=3, 3 pods) | **271.3 ms** / 280.5 ms | **13.1 ms** | Cross-pod VSR primary failover | **0** / 3,330,458 | **0** |
| **Valkey `8.1.13`** Sentinel (tuned `2s`, AOF everysec, 3 pods) | 852.7 ms / 910.5 ms | — | Old primary restarts in-place on `emptyDir` (no promotion)\* | 0 / 2,834,686 | 0 |
| **Redis `8.12.2`** Sentinel (tuned `2s`, AOF everysec, 3 pods) | 968.1 ms / 972.7 ms | — | Old primary restarts in-place on `emptyDir` (no promotion)\* | 0 / 2,816,657 | 0 |
| **DragonflyDB `v2.2.1`** (`dragonfly-operator v1.9.0`, 3 pods) | 1,865.3 ms / 1,908.3 ms | — | Replica promoted by operator | **13** / 73,336 | **69** |
| **Redis `8.12.2`** Cluster (6 pods 3M+3R, default `15s` / tuned `2s`, AOF) | 2,696.8 ms / 2,791.1 ms *(worst 3.23 s)* | 6 – 14 ms | Old primary restarts in-place on `emptyDir` (no promotion)\* | 0 / 2.86M · 2.63M | 0 |
| **Valkey `8.1.13`** Cluster (6 pods 3M+3R, default `15s` / tuned `2s`, AOF) | 2,740.2 ms / 3,246.4 ms *(worst 3.36 s)* | 11 – 14 ms | Old primary restarts in-place on `emptyDir` (no promotion)\* | 0 / 2.85M · 2.63M | 0 |

*\*On plain `kill -9` with AOF on `emptyDir`, kubelet restarts the killed Redis/Valkey container in-place faster than Sentinel (`2s`) or Cluster (`2s`/`15s`) timeouts, so the old primary reloads AOF without promoting a replica. (Without AOF/RDB persistence, that same fast in-place restart revives an empty master and wipes ~4,800 acked keys/trial on resync.)*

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
<summary>🔍 <strong>How Solen handles faults &amp; live scaling</strong> (consensus, storage hardening, disk-stall watchdog &amp; S3 auto-recovery)</summary>

- **Active-active Multi-VSR+ ([`vsr-blood`](https://vsr.bloodpkgs.org/)):** Omni-Paxos quorum-connected view selection, proactive primary abdication on quorum loss, monotonic leader leases (`election_timeout > lease`), and PreVote-style disruption guards prevent split-brain and stale reads.
- **RF-preserving elastic scaling:** Every scale-up and drain uses Ongaro §4.1 two-step (`3 → 4 → 3`) voter swaps with `CLUSTER SAFETOEXIT` verification — never dropping a group below quorum.
- **Offloaded async disk I/O &amp; storage hardening:** All WAL `fdatasync()` (with per-tick cross-socket group commit), incremental CoW snapshots, received checkpoints, `BGSAVE RDB`, `admin-state.bin`, `statvfs`, and DNS lookups run off the reactor event loop so VSR heartbeats, leases, and reads never stall on slow disks. Paired with CRC32C hash-chained WAL, dir-fsync, ping-pong `meta-a`/`meta-b`, benign torn-tail truncation, interior-corruption quarantine into non-voting VSR §4.3 `Recovering`, pre-allocated `.solen-ballast` reserve, and a background `DiskStallDetector` watchdog.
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

> 📌 **Standalone vs. HA are strictly separated.** Chart bars show **same-session 5× interleaved 1-node standalone** (4 pinned P-cores, `io_uring`, no replication, persistence off, `-P 16`). **1-core apples-to-apples** and **10-topology Cluster/HA** matrices are in the collapsible tables below.

| Standalone 5-Run Interleaved Spread (4c, `-P 16`, `ade3f3e`) | Median | Min – Max | Median p50 |
|---|---:|---:|---:|
| ✍️ **SET** | **4,969,903 rps** | 4.71M – 5.02M | **0.34 ms** |
| 📖 **GET** | **5,926,251 rps** | 5.64M – 5.97M | **0.23 ms** |
| 🏆 **ZADD** | **2,807,052 rps** | 2.75M – 2.95M | **0.65 ms** |

<details>
<summary>📊 <strong>Full 56-command 5× interleaved standalone table (4c)</strong> (49 clear #1, 5 tied #1, 2 behind — 54/56 first or tied · highest median on 51/56)</summary>

*Rigorous win rule: a clear win requires `median(A) > median(B)`, median gap `> IQR(A) + IQR(B)`, AND non-overlapping `[p25, p75]`. Losses: `PING` (-2.2% vs Redis, -1.5% vs DragonflyDB) and `LRANGE (100)` (-5.1% vs Valkey).*

- **vs. Valkey 8.1.13:** **53 clear wins, 1 tie, 1 loss** *(54/55 first or tied · 2.47× geomean · Valkey leads: `LRANGE (100)` -5.1% · `HEXPIRE` N/A)*
- **vs. DragonflyDB 2.2.1:** **51 clear wins, 4 ties, 1 loss** *(55/56 first or tied · 1.66× geomean · Dragonfly leads: `PING` -1.5%)*
- **vs. Redis 8.12.2:** **50 clear wins, 5 ties, 1 loss** *(55/56 first or tied · 1.60× geomean · Redis leads: `PING` -2.2%)*

| Command | `solen` | Redis 8.12.2 | Valkey 8.1.13 | DragonflyDB 2.2.1 |
|---|---:|---:|---:|---:|
| PING | 5,882,352 | **6,015,378** | 4,280,156 | 5,972,116 |
| SET | **4,969,903** | 3,713,483 | 1,980,198 | 3,232,363 |
| GET | **5,926,251** | 4,558,810 | 2,580,699 | 3,670,343 |
| INCR | **5,696,499** | 4,232,923 | 2,653,539 | 3,653,044 |
| DECR | **5,704,153** | 4,232,923 | 2,640,873 | 3,605,483 |
| INCRBY | **5,525,136** | 4,125,465 | 2,395,339 | 3,448,664 |
| APPEND | **5,318,581** | 4,081,845 | 2,285,752 | 3,077,287 |
| STRLEN | **5,995,426** | 4,957,326 | 2,618,679 | 3,980,198 |
| GETRANGE | **5,861,040** | 4,534,438 | 2,179,853 | 3,361,344 |
| MSET (4 keys) | **1,498,316** | 1,081,097 | 704,852 | 974,426 |
| MGET (4 keys) | **2,051,336** | 1,822,427 | 1,197,648 | 1,326,711 |
| EXISTS | **6,201,923** | 4,706,534 | 2,852,077 | 3,912,610 |
| TYPE | **5,948,200** | 4,336,395 | 2,666,666 | 3,893,385 |
| EXPIRE | **5,929,550** | 2,693,633 | 1,916,176 | 3,292,237 |
| TTL | **6,177,885** | 4,819,627 | 2,484,712 | 3,921,946 |
| DEL | **5,674,603** | 4,637,092 | 2,439,024 | 3,540,100 |
| HSET | **4,932,694** | 3,828,540 | 2,150,538 | 3,143,552 |
| HGET | **5,882,352** | 4,487,806 | 2,519,903 | 3,285,686 |
| HMGET (4f) | **3,455,772** | 2,545,910 | 1,556,420 | 2,043,513 |
| HINCRBY | **5,545,130** | 3,333,334 | 2,030,457 | 3,082,977 |
| HLEN | **6,274,801** | 5,056,366 | 2,898,551 | 4,002,451 |
| HGETALL (10f) | 642,591 | 641,544 | 646,232 | **661,227** |
| HDEL | **5,317,460** | 4,223,023 | 2,409,639 | 3,150,201 |
| HEXPIRE | **5,298,720** | 2,168,069 | N/A | 2,721,214 |
| LPUSH | **4,806,634** | 641,799 | 560,813 | 2,730,407 |
| RPUSH | **5,361,442** | 3,687,341 | 2,072,539 | 3,101,148 |
| LPOP | **5,232,667** | 549,830 | 495,817 | 2,572,374 |
| RPOP | **4,986,465** | 3,053,791 | 2,000,000 | 3,131,533 |
| LLEN | **6,066,176** | 5,047,874 | 2,882,986 | 4,179,915 |
| LRANGE (10) | 1,913,919 | **1,918,498** | 1,620,147 | 1,736,912 |
| LRANGE (100) | 333,464 | 347,348 | **351,338** | 295,626 |
| SADD | **5,017,386** | 1,951,220 | 1,429,851 | 2,893,488 |
| SISMEMBER | **6,274,801** | 4,762,242 | 2,519,704 | 3,774,094 |
| SCARD | **6,250,000** | 4,895,296 | 2,847,011 | 4,145,189 |
| SMEMBERS (20) | 1,533,208 | 1,600,000 | 896,888 | **1,613,267** |
| SPOP | **3,620,134** | 1,446,697 | 550,586 | 2,653,539 |
| SINTER (2×20) | **2,292,618** | 650,408 | 515,464 | 843,957 |
| ZADD | **2,807,052** | 921,659 | 709,220 | 2,033,100 |
| ZSCORE | **5,617,573** | 4,053,825 | 2,247,191 | 3,622,061 |
| ZCARD | **6,131,264** | 4,863,719 | 2,787,490 | 4,159,551 |
| ZRANK | **6,250,000** | 3,094,812 | 2,069,868 | 3,501,144 |
| ZRANGE (10) | **2,531,646** | 2,078,416 | 1,476,115 | 2,253,864 |
| ZINCRBY | **3,688,299** | 1,118,883 | 865,801 | 2,110,862 |
| ZPOPMIN | **3,265,471** | 2,247,191 | 1,637,685 | 2,693,937 |
| XADD | **5,263,158** | 1,822,427 | 1,333,333 | 2,573,929 |
| XLEN | **6,250,000** | 4,876,485 | 2,919,708 | 4,156,154 |
| XRANGE (10) | **700,115** | 485,144 | 411,532 | 666,293 |
| XREAD (5) | **1,181,858** | 589,537 | 497,204 | 554,795 |
| SETBIT | **6,349,206** | 4,433,332 | 2,366,864 | 3,326,675 |
| GETBIT | **6,225,961** | 4,612,282 | 2,610,246 | 3,855,369 |
| BITCOUNT | **5,298,246** | 4,560,846 | 2,627,336 | 3,713,169 |
| PFADD | **5,471,567** | 1,593,638 | 1,201,207 | 2,428,116 |
| PFCOUNT | **5,498,478** | 4,447,384 | 2,749,173 | 108,715 |
| PUBLISH | **5,840,336** | 5,101,361 | 2,657,837 | 2,597,727 |
| EVAL (INCR) | **1,451,920** | 738,706 | 620,637 | 1,156,069 |
| EVALSHA (INCR) | **1,626,070** | 881,074 | 701,754 | 1,326,711 |

```sh
python3 scripts/bench_all_cmds.py --solen-bin ./target/solen --server-cpus 2-5 --client-cpus 6-9 --out bench_results.json
```

</details>

<details>
<summary>⚖️ <strong>1-Core Standalone vs. 4-Core Standalone vs. 10-Topology Cluster / HA Matrix</strong> (apples-to-apples, 3× repeats)</summary>

**Single-Core Standalone (1 pinned CPU, zero multi-core advantage, `-P 16`, measured on `ade3f3e`):** Solen is **21 / 21 unbeaten** (`18` clear wins, `3` ties, `0` losses; highest median on `19/21`) — e.g. `GET 1.73M` (+20%), `HGET 1.96M` (+40%), `LRANGE (10) 1.91M` (+78%), `LRANGE (100) 338K` (+14%), `SMEMBERS (20) 1.66M` (+73%), `SINTER (2×20) 945K` (+101%), `ZRANGE (10) 1.94M` (+95%), `HGETALL (10f) 642K` (tie #1).

**12-Tag Core 6 Standalone (`1c` on `ade3f3e`; `4c`† from `c654733`, `-P 16`):**

| Setup | `SET` | `GET` | `INCR` | `HSET` | `LPUSH` | `ZADD` |
|---|---:|---:|---:|---:|---:|---:|
| **Solen 1c** | **1.83M** | **2.09M** | **2.05M** | **1.45M** | **1.37M** | **1.22M** |
| Redis 1c / Valkey 1c / Dragonfly 1c | 1.25M / 1.15M / 873K | 1.44M / 1.38M / 1.03M | 1.41M / 1.41M / 1.03M | 1.21M / 1.21M / 858K | 865K / 849K / 811K | 863K / 824K / 689K |
| **Solen 4c**† | **5.82M** | **6.04M** | **6.56M** | **5.05M** | **4.36M** | **4.26M** |
| Redis 4c / Valkey 4c / Dragonfly 4c† | 3.63M / 1.95M / 2.97M | 4.54M / 2.65M / 3.55M | 4.19M / 2.70M / 3.55M | 3.43M / 2.08M / 3.05M | 1.34M / 1.01M / 2.68M | 1.40M / 1.04M / 2.38M |

**Cluster &amp; HA Topologies (12 deterministic slot-tag workers, 3× repeats, `-P 16` &amp; `-P 1`):**

*All disk-backed rows below were freshly measured on `ade3f3e` over real physical NVMe (`APPLE SSD AP2048R 1.8T`, LUKS `/dev/mapper/root`, `btrfs` `compress=zstd:3,ssd`, `--data-root /home/jon/.cache/solen-bench`, zero `tmpfs`). Rows marked `†` are non-disk / 2c baselines from `c654733`.*

| Topology | Durability Semantics | `GET` P=16 | `SET` P=16 | `INCR` P=16 | `HSET` P=16 | `GET` P=1 | `SET` P=1 |
|---|---|---:|---:|---:|---:|---:|---:|
| **Solen 3-pod RF=3 (`quorum-ram`, 1c, direct)** | Sync Multi-VSR+ quorum RAM + HMAC | **5.72M** | 1.04M | 1.36M | 1.04M | **433K** | 183K |
| **Solen 3-pod RF=3 (`quorum-ram`, 2c, direct)**† | Sync Multi-VSR+ quorum RAM + HMAC | **5.43M** | 1.26M | 1.54M | 1.21M | 414K | 213K |
| **Solen 3-pod RF=3 (`quorum-ram`, 2c, proxy)**† | Sync Multi-VSR+ quorum RAM + HMAC | **5.17M** | 1.21M | 1.58M | 1.19M | **425K** | 217K |
| **Solen 3-pod RF=3 (`quorum-ram-wal`, 1c, NVMe `btrfs`)** | Sync quorum RAM + async WAL (`1s fdatasync`) | **5.60M** | 806K | 1.02M | 818K | 396K | 93K |
| **Solen 3-pod RF=3 (`quorum-durable`, 1c, NVMe `btrfs`)** | **Zero-RPO quorum `fdatasync` per batch** | **5.54M** | 42.9K | 33.3K | 46.0K | 384K | 1.64K\* |
| Redis Cluster 6-pod (3M+3R, 1c, no AOF)† | Async replication, RAM only | 4.04M | **3.16M** | 3.59M | **3.03M** | 418K | **414K** |
| Redis Cluster 6-pod (3M+3R, 1c, AOF everysec, NVMe `btrfs`) | Async replication + AOF everysec (non-zero RPO) | 4.04M | **2.24M** | **2.72M** | **1.75M** | 401K | **369K** |
| Valkey Cluster 6-pod (3M+3R, 1c, no AOF)† | Async replication, RAM only | 3.96M | 3.03M | **3.74M** | 2.91M | 412K | 406K |
| Valkey Cluster 6-pod (3M+3R, 1c, AOF everysec, NVMe `btrfs`) | Async replication + AOF everysec (non-zero RPO) | 3.99M | 1.99M | **2.73M** | **1.98M** | 412K | **352K** |
| DragonflyDB 1-pod 4c (`--cluster_mode=emulated`)† | Single-node RAM (no replication) | 3.92M | 3.48M | 3.90M | 3.30M | 459K | 440K |

*Honest trade-off:* With `-P 16` pipelining, Solen 3-pod RF=3 leads cluster reads across **all three durability modes** (**5.54M–5.72M GET/s** at 1c/pod, +37–43% over 6-pod Redis/Valkey Cluster), proving reads stay completely decoupled from WAL `fdatasync()`. Without pipelining (`-P 1`), `GET` matches or leads across all three modes (`384K–433K` vs `401K–412K`), including zero-RPO `quorum-durable`. On writes, Redis/Valkey 6-pod Cluster are **2–3× faster** than `quorum-ram`/`quorum-ram-wal` because they acknowledge locally on one master *before* replicating asynchronously (non-zero RPO on master loss), whereas Solen pays one synchronous Multi-VSR+ quorum round-trip on every write. *\*In `quorum-durable` on this LUKS+`btrfs` NVMe, hardware `fdatasync()` takes ~18–38 ms per batch (p50 `38.1 ms` at `-P 1`), capping `-P 1` at `1.64K/s` while per-tick cross-socket group commit batches `-P 16` up to `42.9K/s` SET / `46.0K/s` HSET with zero-RPO quorum durability on disk.* DragonflyDB 3-pod replicated HA is omitted pending an isolated CPU-placement re-measure.

```sh
python3 scripts/bench_standalone_vs_cluster.py --solen-bin ./target/solen --data-root ~/.cache/solen-bench --rounds 3 --cluster-repeats 3 --out standalone_vs_cluster.json
```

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
  durability: quorum-ram-wal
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

### ☸️ Kubernetes (Helm OCI + `solen-operator`)

```sh
helm install solen oci://ghcr.io/jonaienq/charts/solen \
  --version 0.1.0-beta.2 \
  --set replicas=3 \
  --set cores=4 \
  --set durability=quorum-ram-wal \
  --set persistence.enabled=true \
  --set metrics.enabled=true \
  --set operator.enabled=true \
  --set auth.autoGenerateClusterSecret=true
```

### 🐳 Docker (Standalone)

```sh
docker run --rm -p 6379:6379 -p 9121:9121 \
  ghcr.io/jonaienq/solen:v0.1.0-beta.2 \
  --host 0.0.0.0 --port 6379 --cores 4 --metrics-port 9121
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

- **Unit &amp; lint:** `326` guarded server tests + `87` guarded operator tests + `57` `vsr-blood` tests (`0` lint findings).
- **Drop-in parity:** `80/80` compat checks ([test_redis_compat.py](tests/compat/test_redis_compat.py)), `117/117` peer regressions ([test_peer_consolidated.py](tests/compat/test_peer_consolidated.py)), native **`Bun.RedisClient`** RESP3 suite (`34/34` tests / `1,405` assertions across 1-pod 4c &amp; 3-pod RF=3 proxy/MOVED, 100% method coverage — [solen.test.ts](tests/compat/bun/solen.test.ts)), plus **`redis-py`**, **`ioredis`**, and **`go-redis/v9`** SDK suites.
- **Torture, security &amp; DR:** `16/16` killer-feature E2E, `6/6` extensive multi-pod placement, `13/13` eviction torture, `7/7` DR/corruption/S3 wipe suites, `7/7` quorum-durable E2E, and live adversarial security/codec/ACL E2E ([test_deep_testing_adversarial.py](tests/e2e/test_deep_testing_adversarial.py)).
- **Kubernetes &amp; Jepsen:** `36/36` Kyverno Chainsaw passes across K8s `v1.27 → v1.37` + linearizability soak (`781k ops`, 26 faults including simultaneous all-pod `kill -9` → `0` violations, `0` lost keys).

</details>

---

📚 **Docs:** [solen.bloodpkgs.org](https://solen.bloodpkgs.org/) · 🏗️ **Architecture:** [ADR 0001](docs/adr/0001-solen-architecture.md) · ☸️ **Chart:** [deploy/charts/solen/](deploy/charts/solen/) · 📄 **License:** [MIT](LICENSE)
