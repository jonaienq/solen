# solen

High-performance, drop-in Redis/Valkey/DragonflyDB KV store written in [Blood](https://blood-lang.org/) (`0.0.26+`), powered by [`vsr-blood`](https://vsr.bloodpkgs.org/) for active-active multi-core HA clustering, disk WAL durability, and live elastic `3 <-> 6+` pod scaling.

## Benchmarks

### 56-Command Benchmark vs Redis 8.12, Valkey 8.1, and DragonflyDB 2.2

Apple M1 Max (Arch Linux ARM64), identical Docker `--network host` containers with pinned P-cores (`--server-cpus 2-5`, `--client-cpus 6-9`), 4 cores/threads per server, 4 parallel workers × 32 pipelined clients (`-P 16`), `solen` built with Blood `0.0.26` (`--opt 3 --lto full --pgo` via [scripts/build_pgo.sh](scripts/build_pgo.sh)), measured via [scripts/bench_all_cmds.py](scripts/bench_all_cmds.py):

- **Beats Valkey 8.1.13 on 53 / 55 commands** (`2.14×` geometric mean; `HEXPIRE` is unsupported on Valkey 8.1)
- **Beats DragonflyDB df-v2.2.1 on 53 / 56 commands** (`1.43×` geometric mean)
- **Beats Redis 8.12.2 on 49 / 56 commands** (`1.39×` geometric mean; **#1 overall on 48 / 56 commands**)

| Command | `solen` (4c, Blood + `io_uring`) | Redis 8.12.2 (4 io-threads) | Valkey 8.1.13 (4 io-threads) | DragonflyDB 2.2.1 (4 proactors) | vs Redis | vs Valkey | vs DragonflyDB |
|---|---:|---:|---:|---:|---:|---:|---:|
| **PING** | 5,882,352 | 5,656,160 | 4,288,007 | **5,906,183** | **+4%** | **+37%** | -0% |
| **SET** | **4,101,410** | 3,792,889 | 1,939,402 | 3,219,355 | **+8%** | **2.11×** | **+27%** |
| **GET** | **4,953,704** | 4,568,378 | 2,572,427 | 3,611,794 | **+8%** | **+93%** | **+37%** |
| **INCR** | **4,275,462** | 4,150,095 | 2,631,636 | 3,644,704 | **+3%** | **+62%** | **+17%** |
| **MSET (4 keys)** | **1,590,476** | 1,076,722 | 701,754 | 986,441 | **+48%** | **2.27×** | **+61%** |
| **MGET (4 keys)** | **2,199,818** | 1,785,785 | 1,152,766 | 1,298,729 | **+23%** | **+91%** | **+69%** |
| **EXISTS** | **5,196,137** | 4,880,630 | 2,812,047 | 3,934,512 | **+6%** | **+85%** | **+32%** |
| **TYPE** | **5,064,493** | 4,402,724 | 2,662,252 | 3,878,970 | **+15%** | **+90%** | **+31%** |
| **EXPIRE** | **4,025,986** | 2,662,252 | 1,907,062 | 3,265,471 | **+51%** | **2.11×** | **+23%** |
| **DEL** | **4,651,162** | 3,864,734 | 2,439,024 | 3,540,100 | **+20%** | **+91%** | **+31%** |
| **HSET** | **4,041,016** | 2,898,703 | 2,162,162 | 3,131,638 | **+39%** | **+87%** | **+29%** |
| **HGET** | **5,000,000** | 4,424,888 | 2,519,704 | 3,194,573 | **+13%** | **+98%** | **+57%** |
| **HMGET (4f)** | **3,168,354** | 2,500,635 | 1,542,928 | 2,025,381 | **+27%** | **2.05×** | **+56%** |
| **HINCRBY** | **4,696,374** | 3,333,449 | 2,020,228 | 3,041,869 | **+41%** | **2.32×** | **+54%** |
| **HLEN** | **5,370,337** | 5,018,516 | 2,893,642 | 3,639,161 | **+7%** | **+86%** | **+48%** |
| **HEXPIRE** | **3,362,069** | 2,110,862 | N/A | 2,581,182 | **+59%** | — | **+30%** |
| **LPUSH** | **4,021,227** | 639,748 | 560,224 | 2,735,324 | **6.29×** | **7.18×** | **+47%** |
| **RPUSH** | **4,376,998** | 3,712,838 | 2,059,212 | 3,102,163 | **+18%** | **2.13×** | **+41%** |
| **LPOP** | **4,325,703** | 543,478 | 495,510 | 2,527,816 | **7.96×** | **8.73×** | **+71%** |
| **RPOP** | **4,290,126** | 3,018,998 | 2,002,513 | 3,107,109 | **+42%** | **2.14×** | **+38%** |
| **LLEN** | **5,316,264** | 5,032,442 | 2,904,446 | 4,071,326 | **+6%** | **+83%** | **+31%** |
| **SADD** | **4,125,699** | 1,944,184 | 1,422,226 | 2,877,923 | **2.12×** | **2.90×** | **+43%** |
| **SISMEMBER** | **5,179,015** | 4,709,889 | 2,543,739 | 3,739,316 | **+10%** | **2.04×** | **+39%** |
| **SCARD** | **5,351,351** | 4,640,337 | 2,872,559 | 4,201,663 | **+15%** | **+86%** | **+27%** |
| **SPOP** | **3,077,105** | 1,445,351 | 547,009 | 2,614,546 | **2.13×** | **5.63×** | **+18%** |
| **SINTER (2x20)** | **1,696,865** | 654,155 | 517,476 | 854,917 | **2.59×** | **3.28×** | **+98%** |
| **ZADD** | **2,631,636** | 919,018 | 704,536 | 2,054,444 | **2.86×** | **3.74×** | **+28%** |
| **ZSCORE** | **5,063,697** | 4,020,202 | 2,216,084 | 3,571,852 | **+26%** | **2.28×** | **+42%** |
| **ZCARD** | **5,387,881** | 4,955,977 | 2,758,816 | 3,810,215 | **+9%** | **+95%** | **+41%** |
| **ZRANK** | **5,194,805** | 3,131,344 | 2,051,309 | 3,534,130 | **+66%** | **2.53×** | **+47%** |
| **ZRANGE (10)** | **2,287,015** | 2,063,281 | 1,476,115 | 2,016,748 | **+11%** | **+55%** | **+13%** |
| **ZINCRBY** | **3,119,712** | 1,127,561 | 863,931 | 2,097,025 | **2.77×** | **3.61×** | **+49%** |
| **ZPOPMIN** | **2,822,107** | 2,247,191 | 1,629,335 | 2,680,684 | **+26%** | **+73%** | **+5%** |
| **XADD** | **4,068,396** | 1,822,575 | 1,315,790 | 2,540,376 | **2.23×** | **3.09×** | **+60%** |
| **XLEN** | **5,196,137** | 4,552,721 | 2,898,551 | 4,092,152 | **+14%** | **+79%** | **+27%** |
| **XRANGE (10)** | **692,671** | 485,334 | 412,170 | 654,712 | **+43%** | **+68%** | **+6%** |
| **XREAD (5)** | **1,190,476** | 583,095 | 497,824 | 553,256 | **2.04×** | **2.39×** | **2.15×** |
| **SETBIT** | **4,869,090** | 4,409,435 | 2,366,864 | 3,305,898 | **+10%** | **2.06×** | **+47%** |
| **GETBIT** | **5,388,849** | 4,741,206 | 2,605,891 | 3,864,824 | **+14%** | **2.07×** | **+39%** |
| **BITCOUNT** | **5,333,807** | 4,660,309 | 2,635,936 | 3,820,588 | **+14%** | **2.02×** | **+40%** |
| **PFADD** | **4,537,392** | 1,616,181 | 1,203,926 | 2,456,882 | **2.81×** | **3.77×** | **+85%** |
| **PFCOUNT** | **4,804,934** | 4,597,228 | 2,758,621 | 106,918 | **+5%** | **+74%** | **44.94×** |
| **PUBLISH** | **5,926,251** | 4,838,252 | 2,618,792 | 2,610,191 | **+22%** | **2.26×** | **2.27×** |
| **EVAL (INCR)** | **1,418,440** | 748,449 | 621,121 | 1,152,747 | **+90%** | **2.28×** | **+23%** |
| **EVALSHA (INCR)** | **1,629,402** | 882,040 | 701,754 | 1,311,490 | **+85%** | **2.32×** | **+24%** |

Reproduce the full 56-command suite on any Linux host with Docker:

```sh
python3 scripts/bench_all_cmds.py --solen-bin ./target/solen --server-cpus 2-5 --client-cpus 6-9 --out bench_results.json
```

### 3-Pod RF=3 Active-Active Multi-VSR+ Cluster (12 Consensus Groups)

Measured on `m1.local` (all 3 pods + 3 parallel `valkey-benchmark` clients on one host, `-c 32 -P 16 -d 64 -r 10000`, pipelined `ENG_OP_BATCH` VSR write coalescing + zero-alloc span parsing):

| Configuration | Durability | SET throughput (p50) | GET throughput (p50) |
|---|---|---:|---:|
| 3 pods × 1 core, cluster-aware (`MOVED`) | `quorum-ram` | **664,599 rps** (2.00ms) | **2,994,012 rps** (0.20ms) |
| 3 pods × 4 cores, cluster-aware (`MOVED`) | `quorum-ram` | **855,676 rps** (1.27ms) | **2,992,024 rps** (0.31ms) |
| 3 pods × 1 core, transparent proxy | `quorum-ram` | **522,424 rps** (2.26ms) | **1,792,586 rps** (0.57ms) |
| 3 pods × 4 cores, transparent proxy | `quorum-ram` | **531,398 rps** (1.23ms) | **1,228,995 rps** (0.52ms) |
| 3 pods × 1 core, cluster-aware (`MOVED`) | `quorum-ram-wal` | **478,596 rps** (2.07ms) | **2,390,438 rps** (0.20ms) |
| 3 pods × 1 core, cluster-aware (`MOVED`, `fdatasync`) | `quorum-durable` | **512,918 rps** (2.08ms) | **3,595,219 rps** (0.22ms) |
| 3 pods × 4 cores, cluster-aware (`MOVED`, `fdatasync`) | `quorum-durable` | **326,323 rps** (2.02ms) | **1,794,026 rps** (0.33ms) |

### Verified Drop-In Compatibility, Killer Features, Storage Durability & Chaos Resilience

- **Full Redis/Valkey parity + built-in native modules (zero C-module CVEs):**
  - **Atomic compound ops:** `SET IFEQ|IFNE|IFDEQ|IFDNE`, `INCR`/`INCRBY` + `EX|PX|EXAT|PXAT`, `MSETEX`, `HSETEX`, `DELEX`.
  - **Per-member TTL across Hashes, Sets, and Sorted Sets:** `HEXPIRE*`/`HTTL`/`HPTTL`/`HPERSIST`, `SEXPIRE*`/`STTL`/`SPTTL`/`SPERSIST`, `ZEXPIRE*`/`ZTTL`/`ZPTTL`/`ZPERSIST` with zero-overhead `has_ttl` gates and bounded periodic field-expiry sweeps.
  - **Bounded Client-Side Caching & Reactive Events:** `CLIENT TRACKING` (hard FIFO cap, invalidation on eviction, O(1) disconnect cleanup), `notify-keyspace-events`, and reactive `OBSERVE`/`UNOBSERVE` push subscriptions.
  - **Zero-Sidecar Telemetry:** constant-memory HeavyKeeper `HOTKEYS`, `MEMORY PREFIXES`, `MEMORY BIGKEYS`, and extended Prometheus `/metrics` (`solen_wal_io_failed`, `solen_prefix_memory_bytes`, `solen_disk_free_bytes`, etc.).
  - **Cross-Slot Cluster Ergonomics:** transparent cross-slot `MGET`/`MSET`/`DEL`/`UNLINK`/`EXISTS`, cluster-wide `CLUSTERSCAN` (and transparent cluster-wide `SCAN` in proxy mode), multi-shard Lua across cores and pods, plus VSR-replicated cluster-wide `ACL`/`CONFIG`/`FUNCTION`.
  - **RDB v11 & Pure-Blood SigV4 S3 Auto-Recovery:** `DUMP`/`RESTORE`, `BGSAVE RDB`, `RDBLOAD` (CRC64-Jones + LZF), streaming `BGSAVE S3` / periodic drive & S3/GCS/MinIO snapshots, and 5-layer fenced S3 cold-start auto-recovery on total PVC loss.
  - **Native Built-in Data Structures:** Geo (`GEO*`), JSON (`JSON.*`), Scalable Bloom (`BF.*`), Cuckoo (`CF.*`), and HNSW Vector Sets (`VADD`/`VSIM`/...) — all VSR-replicated and RDB/snapshot-serializable.
  - **Storage & Corruption Hardening (0% hot-path cost):** per-group WAL GC with `WAL_GROUP_RETIRED_CP`, open-before-close rotation, `ENOSPC` pre-allocated `.solen-ballast` + `ftruncate` + sticky `io_failed`, dual ping-pong `meta-a.bin`/`meta-b.bin`, streaming `ASNP` v3 with DashTable COW barriers, `<= 1 MiB` chunked bus checkpoints, and corrupt-WAL/snapshot quarantine into non-voting VSR §4.3 `Recovering`.
- **Consolidated verification suites:** **196 / 196** guarded server tests + **49 / 49** guarded `solen-operator` tests + **56 / 56** `vsr-blood` tests (`0` lint findings across all packages), **80 / 80** compatibility checks across `standalone-1c`, `standalone-4c`, `cluster-moved`, and `cluster-proxy` (`tests/compat/test_redis_compat.py`), **117 / 117** consolidated peer regression checks ported from Valkey, DragonflyDB, Microsoft Garnet, and Apache Kvrocks (`tests/compat/test_peer_consolidated.py`), **16 / 16** live killer-feature + S3 total-wipe auto-recovery + 3-pod 2-core cluster E2E tests (`tests/compat/test_killer_features_e2e.py`), **36 / 36** Kyverno Chainsaw Kubernetes E2E matrix passes across `v1.27.16 → v1.37.0` (plus fresh `6 / 6` on `v1.37.0`), operator E2E binary verification (`operator/tests/test_operator_e2e.py`), and official **`redis-py`**, **`ioredis`**, and **`go-redis/v9`** SDK suites (`tests/compat/test_clients_docker.sh`).
- **Jepsen-style linearizability & nemesis soak (`tests/compat/jepsen_nemesis.py`):**
  - `quorum-durable` (1-core, 30.5s): **781,521 ops** across 26 faults (rolling `kill -9`, live `3 -> 6 -> 4 -> 3` scaling to `{0:6, 1:6, 2:6, 3:6, 4:6, 5:6}`, and simultaneous all-pod `kill -9` + cold WAL restart) -> **0 linearizability violations**, **500/500 seeded keys intact**, **`[532, 532, 532]` exact convergence**.
  - `quorum-ram` (2-core, 19.0s, Blood `0.0.26` LTO+PGO): **575,465 ops** (`30.3k ops/s`) across 15 faults (rolling `kill -9` + live `3 -> 6 -> 4 -> 3`) -> **0 linearizability violations**, **0 indeterminate writes**, **500/500 seeded keys intact**, **`[532, 532, 532]` exact convergence**.
  - `quorum-ram` (4-core, 25.9s): **708,057 ops** across 23 faults (rolling `kill -9` + live `3 -> 6 -> 4 -> 3`) -> **0 linearizability violations**, **500/500 seeded keys intact**, **`[532, 532, 532]` exact convergence**.
- **Live elastic `3 -> 6 -> 3` scaling under active writes:** 10,000 seeded keys + 49,081 live-written keys during 36 Ongaro §4.1 two-step (`3 → 4 → 3`) VSR swaps (`2.01s` scale-up, `0.80s` drain to `SAFETOEXIT=1`) -> **59,081 / 59,081 keys intact (0 lost keys)**.

## Architecture

See [docs/adr/0001-solen-architecture.md](docs/adr/0001-solen-architecture.md).

## Quick start

Requires Blood `0.0.26+` (`https://blood-lang.org`).

```sh
blood pkg fetch
blood check --all-errors
blood lint
blood test --guard
blood build solen.main -o target/solen --opt 3 --lto full
# Optional two-stage PGO release build (requires llvm-profdata + compiler-rt profile):
./scripts/build_pgo.sh target/solen
```

### Standalone (multi-core)

```sh
./target/solen --host 0.0.0.0 --port 6379 --cores 4 --metrics-port 9121
# With authentication and group-committed disk WAL durability:
./target/solen --host 0.0.0.0 --port 6379 --requirepass secret --durability quorum-durable --data-dir ./solen-data
```

### 3-Pod Multi-Core HA Cluster (RF=3)

Space base cluster ports by at least `--cores` when running multiple pods on localhost (core `c` listens on `cluster_port + c`):

```sh
PEERS="0=127.0.0.1:17000:17100,1=127.0.0.1:17001:17110,2=127.0.0.1:17002:17120"
./target/solen --cluster-mode cluster --node-id 0 --cores 4 --rf 3 --peers "$PEERS"
./target/solen --cluster-mode cluster --node-id 1 --cores 4 --rf 3 --peers "$PEERS"
./target/solen --cluster-mode cluster --node-id 2 --cores 4 --rf 3 --peers "$PEERS"

# Built-in Kubernetes readiness and preStop drain probes (zero external dependencies)
./target/solen --check-ready 127.0.0.1:17000
./target/solen --send-drain 127.0.0.1:17000
```

### Live Elastic Scaling (`3 <-> 6` Pods, Zero Data Loss)

```sh
# 1. Start joining blank pods (3, 4, 5) with --join and full peer list
PEERS6="$PEERS,3=127.0.0.1:17003:17130,4=127.0.0.1:17004:17140,5=127.0.0.1:17005:17150"
./target/solen --cluster-mode cluster --node-id 3 --cores 4 --rf 3 --join --peers "$PEERS6"
./target/solen --cluster-mode cluster --node-id 4 --cores 4 --rf 3 --join --peers "$PEERS6"
./target/solen --cluster-mode cluster --node-id 5 --cores 4 --rf 3 --join --peers "$PEERS6"

# 2. Rebalance RF=3 groups online via Ongaro §4.1 two-step (3 -> 4 -> 3) swaps
valkey-cli -p 17000 CLUSTER SCALEUP "3=127.0.0.1:17003:17130,4=127.0.0.1:17004:17140,5=127.0.0.1:17005:17150"

# 3. Scale back down safely without losing RF or data
valkey-cli -p 17000 CLUSTER DRAINNODE "5,4,3"
valkey-cli -p 17000 CLUSTER SAFETOEXIT 5   # wait for :1 before terminating each pod
```

### Kubernetes Operator (`solen-operator`), Helm & Zero-Data-Loss Scaling

`solen-operator` ([operator/](operator/)) is a native 1.5 MB Blood `0.0.26+` Kubernetes operator using OpenSSL 3 FFI (`http.Tls`, TLS 1.2/1.3, custom CA, mTLS, dual-stack IPv4/IPv6), Server-Side Apply, chunked NDJSON watch streams, and `coordination.k8s.io/v1` Lease leader election:

- **CRDs with CEL validation & HPA/KEDA `/scale`:** `SolenCluster` ([operator/crds/solenclusters.solen.io.yaml](operator/crds/solenclusters.solen.io.yaml)) and `SolenBackup` ([operator/crds/solenbackups.solen.io.yaml](operator/crds/solenbackups.solen.io.yaml)).
- **Quorum-safe lifecycle automation:** `OnDelete` StatefulSet topology with hostname-first peers, 5-minute `startupProbe` restore grace window, automatic `--join` on ordinals `>= rf`, `0400` file-mounted TLS/ACL Secrets (zero env-var passwords), RF-preserving elastic `3 <-> 6+` scaling (`CLUSTER SCALEUP` / `CLUSTER DRAINNODE` / `CLUSTER SAFETOEXIT`), strict 1-pod-at-a-time rolling upgrades, quorum-safe `NotReady` healing, online PVC auto-expansion (`spec.storage.autoExpand`), zero-restart TLS/ACL hot-reload, cron/on-demand local & S3 SigV4 backups (`spec.backup.s3`, `SolenBackup.spec.s3`) with retention pruning, and `/healthz`, `/readyz`, `/metrics`.

```sh
helm install solen ./deploy/charts/solen \
  --set replicas=3 \
  --set cores=4 \
  --set durability=quorum-durable \
  --set metrics.enabled=true \
  --set operator.enabled=true \
  --set auth.autoGenerateClusterSecret=true
```

- Native Blood Kubernetes Operator + CRDs + Dockerfile: [operator/](operator/)
- Raw StatefulSet manifest: [deploy/k8s-cluster-rf3.yaml](deploy/k8s-cluster-rf3.yaml)
- Lightweight standalone autoscaler (`CLUSTER SCALEUP` / `CLUSTER DRAINNODE` / `CLUSTER SAFETOEXIT`): [deploy/k8s-autoscaler.yaml](deploy/k8s-autoscaler.yaml) & [deploy/autoscaler/solen_autoscaler.py](deploy/autoscaler/solen_autoscaler.py)
- Production Helm v3 chart (CRDs, `solen-operator` Deployment/RBAC, StatefulSet, PDB, headless/client Services, ServiceMonitor): [deploy/charts/solen/](deploy/charts/solen/)
- Docs site: [solen.bloodpkgs.org](https://solen.bloodpkgs.org/)

## License

[MIT](LICENSE)
