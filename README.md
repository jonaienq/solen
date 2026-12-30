<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/solen-logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/solen-logo-light.svg">
    <img alt="solen" src="docs/assets/solen-logo-dark.svg" width="300">
  </picture>
</p>

<p align="center">
  <strong>Cloud-native, Kubernetes-first, Redis-compatible active-active KV store written in <a href="https://blood-lang.org/">Blood</a>.</strong><br>
  Disruption-resistant HA in Kubernetes · Live elastic scaling · Up to <strong>5.88M rps</strong> standalone (<strong>55/56</strong> #1 or tied #1)
</p>

<p align="center">
  <a href="https://solen.bloodpkgs.org/"><img src="https://img.shields.io/badge/docs-solen.bloodpkgs.org-e5484d?style=for-the-badge" alt="Docs"></a>
  <img src="https://img.shields.io/badge/Kubernetes-Native%20Operator-326ce5?style=for-the-badge&logo=kubernetes&logoColor=white" alt="Kubernetes">
  <img src="https://img.shields.io/badge/Consensus-Multi--VSR%2B-10b981?style=for-the-badge" alt="Multi-VSR+">
  <img src="https://img.shields.io/badge/Throughput-5.88M%20rps-f59e0b?style=for-the-badge" alt="Throughput">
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

> 🧪 **Early beta:** Build from source or deploy with the included Dockerfiles & Helm chart (prebuilt GHCR releases coming soon).

---

## ✨ Why Solen?

| | Capability | What you get |
|---|---|---|
| 🛡️ | **Disruption-Resistant HA** | Active-active **Multi-VSR+** across 12 groups — survives pod `SIGKILL` and live `3 ↔ 5+` scaling with measured sub-300 ms failover pauses, **0 lost acked writes**, &amp; **0 stale reads** |
| ☸️ | **Kubernetes-Native** | 1.5 MB native Blood [`solen-operator`](operator/) — HPA/KEDA `/scale`, quorum-safe upgrades, zero-restart TLS/ACL reload, online PVC auto-expand |
| ⚡ | **Blazing Fast** | **#1 or tied #1 on 55 / 56 commands** standalone 4c (**5.88M PING · 5.86M PUBLISH · 5.00M GET · 4.03M SET**) &amp; **21 / 21 unbeaten** on 1 core |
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

Measured across **3 full trials (~7.16M live ops, `3,483,808` unique never-overwritten acked keys audited 100%)** on **Kind `v1.37.0`** managed by `solen-operator` (`RF=3`, 12 groups, 1 core/pod zero-oversubscription, 24 dedicated per-group writers/readers):

| Event | Max Write Gap (Med / Worst) | Unaffected Groups Gap | Full Heal (Med / Worst) | Lost Writes | Stale Reads |
|---|---:|---:|---:|---:|---:|
| ☠️ **True `kill -9` (`SIGKILL`)** (at 3 pods) | **274.2 ms** / 274.6 ms | **16.9 ms** | **8.28 s** / 8.35 s | **0** | **0** |
| 💥 **Force-delete pod** (at 3 pods) | **253.2 ms** / 260.6 ms\* | — | **10.11 s** / 10.16 s | **0** | **0** |
| 📈 **Live scale-up** (`3 → 5` pods) | **68.2 ms** / 97.1 ms | — | **10.41 s** / 12.38 s | **0** | **0** |
| ☠️ **True `kill -9` (`SIGKILL`)** (at 5 pods) | **267.2 ms** / 272.0 ms | **257.0 ms**\* *(min 41.5 ms)* | **4.64 s** / 6.68 s | **0** | **0** |
| 📉 **Live scale-down** (`5 → 3` pods) | **105.5 ms** / 116.1 ms | — | **5.27 s** / 9.13 s | **0** | **0** |

*\*Post-restart automatic leader rebalancing briefly hands off a shard back to the rejoined pod (~250 ms single-group handoff).*

<details>
<summary>🆚 <strong>Matched-fault Kubernetes failover comparison</strong> (3 faults × Solen, DragonflyDB Operator, Redis &amp; Valkey Cluster/Sentinel)</summary>

Every row within each table uses the **exact same fault injection** and the **exact same client probe** (`probe_timeline.py` v2: 12 per-group writers + 12 linearizable readers, `1.2 s` socket timeout, `--unique-every 1` auditing 100% of acknowledged writes) on **Kind `v1.37.0`** backed by real LUKS+`btrfs` NVMe (`APPLE SSD AP2048R 1.8T`, `local-path` PVCs — zero `tmpfs`, 3 trials each).

#### 1. Crash + Pod Network Isolation (`kill -9` + 50 ms TCP EOF + `ip link set eth0 down`)
Forces a **true primary-to-replica failover** (`3/3` confirmed on every engine) by preventing kubelet's in-place container restart from reclaiming the primary role:

| Engine (K8s HA Deployment) | Confirmed Failovers | Affected Write Gap (Med / Worst) | Unaffected Shards Gap (W / R Med) | Lost Acked Writes | Stale Reads |
|---|---:|---:|---:|---:|---:|
| **Solen** (`solen-operator`, RF=3, 3 pods, 1c, `quorum-ram`) | **3 / 3** | **1,266.5 ms** / 1,266.8 ms | **4.9 ms** / **4.6 ms** | **0** / 564,945 | **0** |
| **Solen** (`solen-operator`, RF=3, 3 pods, 1c, `quorum-ram-wal` PVC) | **3 / 3** | **1,269.4 ms** / 1,270.7 ms | **7.6 ms** / **6.0 ms** | **0** / 604,527 | **0** |
| **Solen** (`solen-operator`, RF=3, 3 pods, 1c, `quorum-durable` PVC) | **3 / 3** | **1,308.8 ms** / 1,326.2 ms | **72.6 ms** / **3.5 ms** | **0** / 13,874 | **0** |
| **DragonflyDB `v2.2.1`** (`dragonfly-operator v1.9.0`, 3 pods) | 3 / 3 | 2,307.9 ms / 2,326.9 ms | — | **29** / 644,364 | **39** |
| **Redis `8.12.2`** Sentinel (tuned `2s`, AOF everysec, 3 pods) | 3 / 3 | 3,926.7 ms / 3,929.4 ms | — | 0 / 503,318 | 0 |
| **Valkey `8.1.13`** Sentinel (tuned `2s`, AOF everysec, 3 pods) | 3 / 3 | 3,927.2 ms / 3,928.6 ms | — | 0 / 499,912 | 0 |
| **Redis `8.12.2`** Cluster (6 pods 3M+3R, tuned `2s`, AOF) | 3 / 3 | 4,887.1 ms / 6,100.7 ms | **944.5 ms** (`CLUSTERDOWN`) | 0 / 625,613 | 0 |
| **Valkey `8.1.13`** Cluster (6 pods 3M+3R, tuned `2s`, AOF) | 3 / 3 | 4,892.4 ms / 6,099.2 ms | **971.2 ms** (`CLUSTERDOWN`) | 0 / 617,702 | 0 |
| **Redis `8.12.2`** Cluster (6 pods 3M+3R, default `15s`, AOF) | 3 / 3 | 20,579.6 ms / 22,991.5 ms | **815.5 ms** (`CLUSTERDOWN`) | 0 / 1,439,883 | 0 |
| **Valkey `8.1.13`** Cluster (6 pods 3M+3R, default `15s`, AOF) | 3 / 3 | 20,591.3 ms / 23,005.7 ms | **860.2 ms** (`CLUSTERDOWN`) | 0 / 1,365,504 | 0 |

*Why Solen's affected gap is ~1.27–1.31 s here vs 274 ms under plain `kill -9`:* once `eth0` is blackholed, any client retry routed to the isolated pod waits on the probe's `1.2 s` TCP connect timeout (`1× 1.2 s`; note 1 of 3 `quorum-ram` trials hit a `2× 1.2 s` = `2,462.2 ms` affected read gap). That same `1.2 s` client timeout applies equally to every engine in the table. Because all WAL `fdatasync()`, snapshot, RDB, and metadata I/O run on a dedicated background worker thread with per-tick cross-socket group commit, even zero-RPO `quorum-durable` on real LUKS+`btrfs` NVMe keeps unaffected reads at **3.5 ms** (`72.6 ms` unaffected writes = one hardware `fdatasync`) while Redis/Valkey Cluster stall **all unaffected shards for 816–971 ms** (`CLUSTERDOWN` under default `cluster-require-full-coverage yes`).

#### 2. Isolated Pod (`ip link set eth0 down` ONLY — no `kill -9`, no TCP FIN/RST)
Cuts one primary pod's network interface while its Kubernetes node stays healthy and the primary process stays alive with no TCP close, so peers and clients must detect the unreachable pod via heartbeats, leases, and timeouts:

| Engine (K8s HA Deployment) | Confirmed Failovers | Affected Write Gap (Med / Worst) | Unaffected Shards Gap (W / R Med) | Lost Acked Writes | Stale Reads |
|---|---:|---:|---:|---:|---:|
| **Solen** (`solen-operator`, RF=3, 3 pods, 1c, `quorum-ram-wal` PVC) | **3 / 3** | **1,208.1 ms** / 1,209.8 ms | **6.8 ms** / **6.0 ms** | **0** / 549,959 | **0** |
| **Solen** (`solen-operator`, RF=3, 3 pods, 1c, `quorum-ram`) | **3 / 3** | **1,459.4 ms** / 1,459.8 ms | **4.7 ms** / **3.8 ms** | **0** / 544,113 | **0** |
| **Solen** (`solen-operator`, RF=3, 3 pods, 1c, `quorum-durable` PVC) | **3 / 3** | **1,483.9 ms** / 1,491.8 ms | **43.9 ms** / **2.4 ms** | **0** / 16,133 | **0** |
| **Valkey `8.1.13`** Cluster (6 pods 3M+3R, tuned `2s`, AOF) | 3 / 3 | 3,876.4 ms / 3,878.7 ms | **949.9 ms** (`CLUSTERDOWN`) | 0 / 621,627 | 0 |
| **Redis `8.12.2`** Cluster (6 pods 3M+3R, tuned `2s`, AOF) | 3 / 3 | 3,877.7 ms / 5,082.2 ms | **1,129.8 ms** (`CLUSTERDOWN`) | 0 / 623,636 | 0 |
| **Redis `8.12.2`** Sentinel (tuned `2s`, AOF everysec, 3 pods) | 3 / 3 | 5,077.4 ms / 5,079.1 ms | — | 0 / 493,331 | 0 |
| **Valkey `8.1.13`** Sentinel (tuned `2s`, AOF everysec, 3 pods) | 3 / 3 | 5,078.2 ms / 5,078.4 ms | — | 0 / 495,330 | 0 |
| **Redis `8.12.2`** Cluster (6 pods 3M+3R, default `15s`, AOF) | 3 / 3 | 18,364.5 ms / 19,574.4 ms | **900.3 ms** (`CLUSTERDOWN`) | 0 / 1,292,492 | 0 |
| **Valkey `8.1.13`** Cluster (6 pods 3M+3R, default `15s`, AOF) | 3 / 3 | 20,781.6 ms / 23,192.3 ms | **813.9 ms** (`CLUSTERDOWN`) | 0 / 1,442,025 | 0 |
| **DragonflyDB `v2.2.1`** (`dragonfly-operator v1.9.0`, 3 pods) | **0 / 3** | **>75,000 ms** *(isolated pod only; no failover in 75 s)*\* | — | *(total outage)* | — |

*\*Solen finishes Multi-VSR+ consensus failover in **~652–1,163 ms** on an isolated pod, so the measured `1.21–1.48 s` client write gap is dominated by the probe's `1.2 s` TCP read timeout (+ `0.25 s` dead-seed timeout when the isolated pod is `seeds[0]`). `dragonfly-operator v1.9.0` checks pod health via an in-container `localhost:9999` `exec` probe; because `lo` and the Kind node remain healthy while `eth0` is down, `df-ha-0` stayed `1/1 Ready` (`role=master`) for the entire 75 s window. This demonstrates an isolated-pod failure mode, not a full Kubernetes node loss (where Kubernetes eventually marks the node and its pods `NotReady`, allowing the operator to react).*

#### 3. Plain `kill -9` (`SIGKILL`, no network isolation)
Process crash inside the running pod (`exit 137`) with pod networking intact:

| Engine (K8s HA Deployment) | Affected Write Gap (Med / Worst) | Unaffected Shards Gap | Behavior on Plain `kill -9` | Lost Acked Writes | Stale Reads |
|---|---:|---:|---|---:|---:|
| **Solen** (`solen-operator`, Multi-VSR+ RF=3, 3 pods) | **274.2 ms** / 274.6 ms | **16.9 ms** | Cross-pod VSR primary failover | **0** / 3,483,808 | **0** |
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

| Standalone 5-Run Interleaved Spread (4c, `-P 16`) | Median | Min – Max | Median p50 |
|---|---:|---:|---:|
| ✍️ **SET** | **4,030,709 rps** | 3.41M – 4.14M | **0.32 ms** |
| 📖 **GET** | **5,000,391 rps** | 4.88M – 5.05M | **0.26 ms** |
| 🏆 **ZADD** | **2,610,584 rps** | 2.58M – 2.69M | **0.56 ms** |

<details>
<summary>📊 <strong>Full 56-command 5× interleaved standalone table (4c)</strong> (44 clear #1, 11 tied #1, 1 behind · transparent losses included)</summary>

*Rigorous win rule: a clear win requires `median(A) > median(B)`, median gap `> IQR(A) + IQR(B)`, AND non-overlapping `[p25, p75]`.*

- **vs. Valkey 8.1.13:** **53 clear wins, 2 ties, 0 losses** *(undefeated across all 55 supported commands; `HEXPIRE` N/A)*
- **vs. DragonflyDB 2.2.1:** **50 clear wins, 6 ties, 0 losses** *(undefeated across all 56 commands; `HGETALL (10f)` ties due to Dragonfly's 595k–1.06M run spread)*
- **vs. Redis 8.12.2:** **45 clear wins, 10 ties, 1 loss** *(Redis leads: `LRANGE (10)` -5.8%)*

| Command | `solen` | Redis 8.12.2 | Valkey 8.1.13 | DragonflyDB 2.2.1 |
|---|---:|---:|---:|---:|
| PING | 5,882,352 | **5,904,302** | 4,260,939 | 5,885,536 |
| SET | **4,030,709** | 3,773,585 | 1,965,614 | 3,213,318 |
| GET | **5,000,391** | 4,507,434 | 2,584,835 | 3,620,874 |
| INCR | **4,589,510** | 4,250,699 | 2,653,422 | 3,661,689 |
| DECR | **4,680,141** | 4,241,480 | 2,649,007 | 3,644,854 |
| INCRBY | **4,422,762** | 4,113,192 | 2,395,210 | 3,470,765 |
| APPEND | **4,261,597** | 4,081,845 | 2,279,257 | 3,065,543 |
| STRLEN | **5,263,158** | 5,013,089 | 2,635,936 | 3,990,899 |
| GETRANGE | **4,848,663** | 4,576,261 | 2,159,256 | 3,382,709 |
| MSET (4 keys) | **1,459,893** | 1,088,489 | 711,126 | 981,600 |
| MGET (4 keys) | **1,976,591** | 1,818,182 | 1,203,016 | 1,315,987 |
| EXISTS | **5,370,337** | 4,510,284 | 2,862,282 | 3,883,678 |
| TYPE | **5,032,442** | 4,235,024 | 2,653,480 | 3,932,612 |
| EXPIRE | **4,699,016** | 2,627,279 | 1,911,597 | 3,285,573 |
| TTL | **5,263,614** | 4,762,930 | 2,480,638 | 3,884,411 |
| DEL | **4,763,255** | 4,608,923 | 2,439,024 | 3,556,334 |
| HSET | **4,172,548** | 3,867,935 | 2,162,162 | 3,119,039 |
| HGET | **4,908,536** | 4,429,247 | 2,523,684 | 3,292,347 |
| HMGET (4f) | **3,090,642** | 2,512,832 | 1,553,416 | 2,046,076 |
| HINCRBY | **4,635,733** | 3,340,452 | 2,027,893 | 3,089,313 |
| HLEN | **5,387,387** | 5,005,797 | 2,877,772 | 3,921,757 |
| HGETALL (10f) | 632,914 | 640,530 | 634,962 | **820,226** |
| HDEL | **4,671,167** | 4,214,729 | 2,409,639 | 3,149,801 |
| HEXPIRE | **4,494,950** | 2,110,862 | N/A | 2,702,703 |
| LPUSH | **4,016,829** | 641,283 | 559,441 | 2,739,920 |
| RPUSH | **4,326,948** | 3,653,349 | 2,061,856 | 3,065,179 |
| LPOP | **4,366,683** | 551,534 | 495,663 | 2,589,079 |
| RPOP | **4,313,168** | 3,059,396 | 1,997,512 | 3,100,868 |
| LLEN | **5,370,337** | 5,032,036 | 2,877,698 | 4,104,399 |
| LRANGE (10) | 1,789,736 | **1,900,270** | 1,628,774 | 1,787,028 |
| LRANGE (100) | 337,669 | **347,657** | **347,657** | 300,336 |
| SADD | **4,167,798** | 1,932,412 | 1,423,488 | 2,914,419 |
| SISMEMBER | **5,387,881** | 4,680,107 | 2,527,816 | 3,773,921 |
| SCARD | **5,333,807** | 4,777,598 | 2,847,011 | 4,135,115 |
| SMEMBERS (20) | 1,529,832 | 1,600,000 | 892,866 | **1,666,667** |
| SPOP | **3,100,868** | 1,433,701 | 548,888 | 2,640,293 |
| SINTER (2×20) | **1,860,505** | 641,026 | 517,132 | 834,431 |
| ZADD | **2,610,584** | 921,659 | 708,906 | 2,030,483 |
| ZSCORE | **5,032,036** | 4,023,505 | 2,256,713 | 3,579,472 |
| ZCARD | **5,405,406** | 4,794,717 | 2,792,347 | 4,113,192 |
| ZRANK | **5,246,964** | 3,100,775 | 2,056,596 | 3,493,648 |
| ZRANGE (10) | 2,163,345 | 2,077,964 | 1,476,035 | **2,255,849** |
| ZINCRBY | **3,138,278** | 1,122,022 | 867,211 | 2,108,196 |
| ZPOPMIN | **2,848,493** | 2,194,800 | 1,646,090 | 2,698,168 |
| XADD | **4,431,078** | 1,826,522 | 1,326,711 | 2,557,489 |
| XLEN | **5,281,157** | 4,808,397 | 2,903,916 | 4,135,327 |
| XRANGE (10) | **696,359** | 485,144 | 410,889 | 675,157 |
| XREAD (5) | **1,146,141** | 589,542 | 497,824 | 548,698 |
| SETBIT | **5,096,154** | 4,290,631 | 2,370,386 | 3,312,672 |
| GETBIT | **5,333,807** | 4,678,522 | 2,576,510 | 3,856,201 |
| BITCOUNT | **5,301,859** | 4,624,432 | 2,627,449 | 3,819,566 |
| PFADD | **4,466,149** | 1,595,257 | 1,203,016 | 2,409,682 |
| PFCOUNT | **4,638,416** | 4,558,516 | 2,749,238 | 107,041 |
| PUBLISH | **5,861,676** | 4,855,724 | 2,689,159 | 2,601,976 |
| EVAL (INCR) | **1,473,351** | 735,972 | 621,118 | 1,157,769 |
| EVALSHA (INCR) | **1,663,398** | 889,881 | 701,141 | 1,322,325 |

```sh
python3 scripts/bench_all_cmds.py --solen-bin ./target/solen --server-cpus 2-5 --client-cpus 6-9 --out bench_results.json
```

</details>

<details>
<summary>⚖️ <strong>1-Core Standalone vs. 4-Core Standalone vs. 10-Topology Cluster / HA Matrix</strong> (apples-to-apples, 3× repeats)</summary>

**Single-Core Standalone (1 pinned CPU, zero multi-core advantage, `-P 16`):** Solen is **21 / 21 unbeaten** (`18` clear wins, `3` ties within ±0.4%, `0` losses) — e.g. `GET 1.71M` (+19%), `HGET 1.98M` (+42%), `LRANGE (10) 1.83M` (+71%), `LRANGE (100) 341K` (+14%), `HGETALL (10f) 646K` (tied #1), `LPUSH 1.41M` (+84%), `ZRANGE (10) 1.87M` (+89%).

**12-Tag Core 6 Standalone (`1c` vs. `4c`, `-P 16`):**

| Setup | `SET` | `GET` | `INCR` | `HSET` | `LPUSH` | `ZADD` |
|---|---:|---:|---:|---:|---:|---:|
| **Solen 1c** | **1.81M** | **2.07M** | **2.04M** | **1.43M** | **1.40M** | **1.33M** |
| Redis 1c / Valkey 1c / Dragonfly 1c | 1.24M / 1.22M / 872K | 1.44M / 1.37M / 1.03M | 1.39M / 1.40M / 1.01M | 1.22M / 1.21M / 867K | 861K / 839K / 806K | 865K / 825K / 690K |
| **Solen 4c** | **5.82M** | **6.04M** | **6.56M** | **5.05M** | **4.36M** | **4.26M** |
| Redis 4c / Valkey 4c / Dragonfly 4c | 3.63M / 1.95M / 2.97M | 4.54M / 2.65M / 3.55M | 4.19M / 2.70M / 3.55M | 3.43M / 2.08M / 3.05M | 1.34M / 1.01M / 2.68M | 1.40M / 1.04M / 2.38M |

**Cluster &amp; HA Topologies (12 deterministic slot-tag workers, 3× repeats, `-P 16` &amp; `-P 1`):**

*All disk-backed rows below were measured on real physical NVMe (`APPLE SSD AP2048R 1.8T`, LUKS `/dev/mapper/root`, `btrfs` `compress=zstd:3,ssd`, `--data-root /home/jon/.cache/solen-bench`, zero `tmpfs`).*

| Topology | Durability Semantics | `GET` P=16 | `SET` P=16 | `INCR` P=16 | `HSET` P=16 | `GET` P=1 | `SET` P=1 |
|---|---|---:|---:|---:|---:|---:|---:|
| **Solen 3-pod RF=3 (`quorum-ram`, 1c, direct)** | Sync Multi-VSR+ quorum RAM + HMAC | **5.73M** | 1.02M | 1.41M | 1.06M | **433K** | 180K |
| **Solen 3-pod RF=3 (`quorum-ram`, 2c, direct)** | Sync Multi-VSR+ quorum RAM + HMAC | **5.43M** | 1.26M | 1.54M | 1.21M | 414K | 213K |
| **Solen 3-pod RF=3 (`quorum-ram`, 2c, proxy)** | Sync Multi-VSR+ quorum RAM + HMAC | **5.17M** | 1.21M | 1.58M | 1.19M | **425K** | 217K |
| **Solen 3-pod RF=3 (`quorum-ram-wal`, 1c, NVMe `btrfs`)** | Sync quorum RAM + async WAL (`1s fdatasync`) | **5.71M** | 820K | 1.06M | 810K | **421K** | 96K |
| **Solen 3-pod RF=3 (`quorum-durable`, 1c, NVMe `btrfs`)** | **Zero-RPO quorum `fdatasync` per batch** | **5.72M** | 41.9K | 33.8K | 43.7K | 296K | 1.6K\* |
| Redis Cluster 6-pod (3M+3R, 1c, no AOF) | Async replication, RAM only | 4.04M | **3.16M** | 3.59M | **3.03M** | 418K | **414K** |
| Redis Cluster 6-pod (3M+3R, 1c, AOF everysec, NVMe `btrfs`) | Async replication + AOF everysec (non-zero RPO) | 4.03M | **1.99M** | 2.65M | **2.09M** | 416K | **366K** |
| Valkey Cluster 6-pod (3M+3R, 1c, no AOF) | Async replication, RAM only | 3.96M | 3.03M | **3.74M** | 2.91M | 412K | 406K |
| Valkey Cluster 6-pod (3M+3R, 1c, AOF everysec, NVMe `btrfs`) | Async replication + AOF everysec (non-zero RPO) | 3.95M | 1.91M | **2.77M** | 1.91M | 382K | 333K |
| DragonflyDB 1-pod 4c (`--cluster_mode=emulated`) | Single-node RAM (no replication) | 3.92M | 3.48M | 3.90M | 3.30M | 459K | 440K |

*Honest trade-off:* With `-P 16` pipelining, Solen 3-pod RF=3 leads cluster reads across **all three durability modes** (**5.71M–5.73M GET/s** at 1c/pod, +42–45% over 6-pod Redis/Valkey Cluster), proving reads stay completely decoupled from WAL `fdatasync()`. Without pipelining (`-P 1`), `GET` ties (`421K–433K` vs `382K–418K`; `296K` under `quorum-durable`). On writes, Redis/Valkey 6-pod Cluster are **2–3× faster** than `quorum-ram`/`quorum-ram-wal` because they acknowledge locally on one master *before* replicating asynchronously (non-zero RPO on master loss), whereas Solen pays one synchronous Multi-VSR+ quorum round-trip on every write. *\*In `quorum-durable` on this LUKS+`btrfs` NVMe, hardware `fdatasync()` takes ~18–39 ms per batch (p50 `39.2 ms` at `-P 1`), capping `-P 1` at `1.6K/s` while per-tick cross-socket group commit batches `-P 16` up to `41.9K/s` with zero-RPO quorum durability on disk.* DragonflyDB 3-pod replicated HA is omitted pending an isolated CPU-placement re-measure.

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

### ☸️ Kubernetes (Helm + `solen-operator`)

```sh
helm install solen ./deploy/charts/solen \
  --set replicas=3 \
  --set cores=4 \
  --set durability=quorum-ram-wal \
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

- **Unit &amp; lint:** `272` guarded server tests + `70` guarded operator tests + `57` `vsr-blood` tests (`0` lint findings).
- **Drop-in parity:** `80/80` compat checks ([test_redis_compat.py](tests/compat/test_redis_compat.py)), `117/117` peer regressions ([test_peer_consolidated.py](tests/compat/test_peer_consolidated.py)), native **`Bun.RedisClient`** RESP3 suite (`34/34` tests / `1,405` assertions across 1-pod 4c &amp; 3-pod RF=3 proxy/MOVED, 100% method coverage — [solen.test.ts](tests/compat/bun/solen.test.ts)), plus **`redis-py`**, **`ioredis`**, and **`go-redis/v9`** SDK suites.
- **Torture &amp; DR:** `16/16` killer-feature E2E, `6/6` extensive multi-pod placement, `13/13` eviction torture, `7/7` DR/corruption/S3 wipe suites.
- **Kubernetes &amp; Jepsen:** `36/36` Kyverno Chainsaw passes across K8s `v1.27 → v1.37` + linearizability soak (`781k ops`, 26 faults including simultaneous all-pod `kill -9` → `0` violations, `0` lost keys).

</details>

---

📚 **Docs:** [solen.bloodpkgs.org](https://solen.bloodpkgs.org/) · 🏗️ **Architecture:** [ADR 0001](docs/adr/0001-solen-architecture.md) · ☸️ **Chart:** [deploy/charts/solen/](deploy/charts/solen/) · 📄 **License:** [MIT](LICENSE)
