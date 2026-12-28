# solen

High-performance, drop-in Redis/Valkey/DragonflyDB KV store written in [Blood](https://blood-lang.org/) (`0.0.26+`), powered by [`vsr-blood`](https://vsr.bloodpkgs.org/) for active-active multi-core HA clustering, disk WAL durability, and live elastic `3 <-> 6+` pod scaling.

## Benchmarks

### 56-Command Benchmark vs Redis 8.12, Valkey 8.1, and DragonflyDB 2.2

Apple M1 Max (Arch Linux ARM64), identical Docker `--network host` containers with pinned P-cores (`--server-cpus 2-5`, `--client-cpus 6-9`), 4 cores/threads per server, 4 parallel workers × 32 pipelined clients (`-P 16`), `solen` built with Blood `0.0.26` (`--opt 3 --lto full --pgo` via [scripts/build_pgo.sh](scripts/build_pgo.sh)), measured via [scripts/bench_all_cmds.py](scripts/bench_all_cmds.py):

- **Beats Valkey 8.1.13 on 53 / 55 commands** (`2.08×` geometric mean; `HEXPIRE` is unsupported on Valkey 8.1)
- **Beats DragonflyDB df-v2.2.1 on 55 / 56 commands** (`1.41×` geometric mean)
- **Beats Redis 8.12.2 on 45 / 56 commands** (`1.33×` geometric mean; **#1 overall on 44 / 56 commands**)

| Command | `solen` (4c, Blood + `io_uring`) | Redis 8.12.2 (4 io-threads) | Valkey 8.1.13 (4 io-threads) | DragonflyDB 2.2.1 (4 proactors) | vs Redis | vs Valkey | vs DragonflyDB |
|---|---:|---:|---:|---:|---:|---:|---:|
| **PING** | **5,970,149** | 5,797,102 | 4,284,352 | 5,842,800 | **+3%** | **+39%** | **+2%** |
| **SET** | **4,055,271** | 3,783,760 | 1,963,199 | 3,193,651 | **+7%** | **2.07×** | **+27%** |
| **GET** | **4,406,056** | 4,056,296 | 2,556,563 | 3,685,937 | **+9%** | **+72%** | **+20%** |
| **INCR** | **4,409,178** | 4,164,012 | 2,614,548 | 3,655,996 | **+6%** | **+69%** | **+21%** |
| **MSET (4 keys)** | **1,782,634** | 1,084,035 | 709,855 | 984,014 | **+64%** | **2.51×** | **+81%** |
| **MGET (4 keys)** | **2,212,461** | 1,789,807 | 1,208,470 | 1,120,685 | **+24%** | **+83%** | **+97%** |
| **EXPIRE** | **4,519,836** | 2,707,299 | 1,914,095 | 3,252,140 | **+67%** | **2.36×** | **+39%** |
| **TTL** | **5,111,976** | 4,721,192 | 2,469,136 | 3,902,903 | **+8%** | **2.07×** | **+31%** |
| **HSET** | **4,025,490** | 3,795,407 | 2,150,538 | 3,078,300 | **+6%** | **+87%** | **+31%** |
| **HGET** | **4,575,643** | 4,259,877 | 2,535,677 | 3,279,570 | **+7%** | **+80%** | **+40%** |
| **HMGET (4f)** | **3,027,392** | 2,541,198 | 1,513,733 | 2,040,896 | **+19%** | **2.00×** | **+48%** |
| **HINCRBY** | **4,510,926** | 3,299,347 | 1,944,275 | 3,089,313 | **+37%** | **2.32×** | **+46%** |
| **HEXPIRE** | **4,124,150** | 2,156,381 | N/A | 2,721,214 | **+91%** | — | **+52%** |
| **LPUSH** | **4,129,592** | 638,470 | 559,832 | 2,684,991 | **6.47×** | **7.38×** | **+54%** |
| **LPOP** | **4,212,183** | 554,790 | 495,663 | 2,589,570 | **7.59×** | **8.50×** | **+63%** |
| **LLEN** | **5,298,246** | 4,866,287 | 2,867,493 | 4,071,538 | **+9%** | **+85%** | **+30%** |
| **SADD** | **3,814,003** | 1,860,485 | 1,423,497 | 2,904,525 | **2.05×** | **2.68×** | **+31%** |
| **SCARD** | **5,194,805** | 4,795,263 | 2,857,143 | 4,160,338 | **+8%** | **+82%** | **+25%** |
| **SPOP** | **3,030,566** | 1,429,879 | 488,848 | 2,407,867 | **2.12×** | **6.20×** | **+26%** |
| **ZADD** | **2,684,744** | 896,863 | 656,007 | 2,010,076 | **2.99×** | **4.09×** | **+34%** |
| **ZCARD** | **5,178,155** | 4,860,708 | 2,768,467 | 4,103,535 | **+7%** | **+87%** | **+26%** |
| **ZRANK** | **4,821,027** | 3,076,923 | 1,977,759 | 3,485,889 | **+57%** | **2.44×** | **+38%** |
| **ZINCRBY** | **2,857,658** | 1,117,318 | 861,146 | 2,099,781 | **2.56×** | **3.32×** | **+36%** |
| **ZPOPMIN** | **2,873,299** | 2,188,893 | 1,627,689 | 2,645,338 | **+31%** | **+77%** | **+9%** |
| **XADD** | **4,021,209** | 1,801,802 | 1,265,823 | 2,475,444 | **2.23×** | **3.18×** | **+62%** |
| **XLEN** | **5,281,157** | 4,909,612 | 2,812,047 | 3,851,784 | **+8%** | **+88%** | **+37%** |
| **XREAD (5)** | **1,156,089** | 583,536 | 474,781 | 540,562 | **+98%** | **2.43×** | **2.14×** |
| **SETBIT** | **4,697,570** | 4,479,000 | 2,194,932 | 3,307,237 | **+5%** | **2.14×** | **+42%** |
| **BITCOUNT** | **5,047,874** | 4,680,141 | 2,427,938 | 3,661,689 | **+8%** | **2.08×** | **+38%** |
| **PFADD** | **3,720,722** | 1,584,177 | 1,162,796 | 2,388,336 | **2.35×** | **3.20×** | **+56%** |
| **PUBLISH** | **4,887,040** | 4,693,506 | 2,689,098 | 2,597,566 | **+4%** | **+82%** | **+88%** |
| **EVAL (INCR)** | **1,526,850** | 747,797 | 622,578 | 1,144,499 | **2.04×** | **2.45×** | **+33%** |
| **EVALSHA (INCR)** | **1,735,581** | 887,949 | 705,470 | 1,307,218 | **+95%** | **2.46×** | **+33%** |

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

### Verified Drop-In Compatibility, Security & Chaos Resilience

- **203 Redis/Valkey commands + official SDK compatibility (zero phantom commands):** Full `COMMAND`/`INFO`/`COUNT`/`GETKEYS`, Strings (`GETRANGE`/`SETRANGE`/`MSETEX`/`DELEX`/`LCS`/`COPY`), Hashes (`HEXPIRE`/`HSETEX`/`HGETEX`/`HGETDEL`/`HTTL`/`HPTTL`/`HPERSIST`/`HRANDFIELD`/`HSCAN`), Lists (`LPOS`/`LMPOP`/`BLMPOP`/`BLPOP`/`BRPOP`/`LMOVE`/`BLMOVE`/`RPOPLPUSH`/`BRPOPLPUSH`), Sets (`SMISMEMBER`/`SINTER`/`SUNION`/`SDIFF`/`SINTERCARD`/`*STORE`/`SSCAN`), Sorted Sets (`ZRANGE BYSCORE|BYLEX|REV|LIMIT`/`ZREVRANK`/`ZMSCORE`/`ZLEXCOUNT`/`ZUNION*`/`ZINTER*`/`ZDIFF*`/`ZMPOP`/`BZMPOP`/`BZPOPMIN`/`BZPOPMAX`/`ZSCAN`), Streams (`XADD <ms>-*`/`XLEN`/`XRANGE`/`XREVRANGE`/`XREAD BLOCK`/`XDEL`/`XTRIM MINID|MAXLEN`/`XSETID`/`XINFO`/`XGROUP`/`XREADGROUP NOACK`/`XCLAIM`/`XAUTOCLAIM`/`XACK`/`XPENDING`), Bitmaps (`SETBIT`/`GETBIT`/`BITCOUNT`/`BITPOS`/`BITOP`), HyperLogLog (`PFADD`/`PFCOUNT`/`PFMERGE` with strict CVE-2025-32023 sparse/dense validation), Pub/Sub & Sharded Pub/Sub, `WATCH`/`UNWATCH`/`MULTI`/`EXEC` (`EXECABORT`), bounded pure-Blood Lua 5.1 VM (`EVAL`/`EVALSHA`/`EVAL_RO`/`EVALSHA_RO`/`SCRIPT SHOW` with `pcall`/`xpcall`, `cjson`, `bit`, `table.sort`, metatables, heap/DAG caps, cross-core routing), TLS 1.3 + mTLS with zero-downtime cert hot-reload (`--tls-cert-file`/`--tls-key-file`/`--tls-ca-cert-file`/`--cluster-tls`), HMAC-SHA256 cluster-bus auth (`--cluster-secret`), multi-user `ACL` (`SETUSER`/`DELUSER`/`GETUSER`/`LIST`/`LOAD` + `--acl-file` + live epoch revocation), `SLOWLOG`, and non-blocking Prometheus `/metrics` (`--metrics-port`).
- **Consolidated verification suites:** **132 / 132** guarded server tests + **29 / 29** guarded `solen-operator` tests (`0` lint findings across both packages), **80 / 80** compatibility checks across `standalone-1c`, `standalone-4c`, `cluster-moved`, and `cluster-proxy` (`tests/compat/test_redis_compat.py`), **117 / 117** consolidated peer regression checks ported from Valkey, DragonflyDB, Microsoft Garnet, and Apache Kvrocks (`tests/compat/test_peer_consolidated.py`), Valkey 8.1 TCL parity runner (`tests/compat/run_valkey_tcl.sh`), operator E2E binary verification (`operator/tests/test_operator_e2e.py`), and official **`redis-py`**, **`ioredis`**, and **`go-redis/v9`** SDK suites (`tests/compat/test_clients_docker.sh`).
- **Jepsen-style linearizability & nemesis soak (`tests/compat/jepsen_nemesis.py`):**
  - `quorum-durable` (1-core, 30.5s): **781,521 ops** across 26 faults (rolling `kill -9`, live `3 -> 6 -> 4 -> 3` scaling to `{0:6, 1:6, 2:6, 3:6, 4:6, 5:6}`, and simultaneous all-pod `kill -9` + cold WAL restart) -> **0 linearizability violations**, **500/500 seeded keys intact**, **`[532, 532, 532]` exact convergence**.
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
- **Quorum-safe lifecycle automation:** `OnDelete` StatefulSet topology with hostname-first peers, automatic `--join` on ordinals `>= rf`, `0400` file-mounted TLS/ACL Secrets (zero env-var passwords), RF-preserving elastic `3 <-> 6+` scaling (`CLUSTER SCALEUP` / `CLUSTER DRAINNODE` / `CLUSTER SAFETOEXIT`), strict 1-pod-at-a-time rolling upgrades, `NotReady` grace-period healing, zero-restart TLS/ACL hot-reload, cron/on-demand backups with retention pruning, and `/healthz`, `/readyz`, `/metrics`.

```sh
helm install solen ./deploy/charts/solen \
  --set replicas=3 \
  --set cores=4 \
  --set durability=quorum-durable \
  --set metrics.enabled=true \
  --set operator.enabled=true
```

- Native Blood Kubernetes Operator + CRDs + Dockerfile: [operator/](operator/)
- Raw StatefulSet manifest: [deploy/k8s-cluster-rf3.yaml](deploy/k8s-cluster-rf3.yaml)
- Lightweight standalone autoscaler (`CLUSTER SCALEUP` / `CLUSTER DRAINNODE` / `CLUSTER SAFETOEXIT`): [deploy/k8s-autoscaler.yaml](deploy/k8s-autoscaler.yaml) & [deploy/autoscaler/solen_autoscaler.py](deploy/autoscaler/solen_autoscaler.py)
- Production Helm v3 chart (CRDs, `solen-operator` Deployment/RBAC, StatefulSet, PDB, headless/client Services, ServiceMonitor): [deploy/charts/solen/](deploy/charts/solen/)
- Docs site: [solen.bloodpkgs.org](https://solen.bloodpkgs.org/)

## License

[MIT](LICENSE)
