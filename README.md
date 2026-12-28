# solen

High-performance, drop-in Redis/Valkey/DragonflyDB KV store written in [Blood](https://blood-lang.org/) (`0.0.25+`), powered by [`vsr-blood`](https://vsr.bloodpkgs.org/) for active-active multi-core HA clustering, disk WAL durability, and live elastic `3 <-> 6+` pod scaling.

## Benchmarks

### 56-Command Benchmark vs Redis 8.12, Valkey 8.1, and DragonflyDB 2.2

Apple M1 Max (Arch Linux ARM64), identical Docker `--network host` containers with pinned P-cores (`--server-cpus 2-5`, `--client-cpus 6-9`), 4 cores/threads per server, 4 parallel workers × 8 pipelined clients (`-P 16`), measured via [scripts/bench_all_cmds.py](scripts/bench_all_cmds.py):

- **Beats Valkey 8.1.13 on 54 / 55 commands** (`HEXPIRE` is unsupported on Valkey 8.1)
- **Beats DragonflyDB df-v2.2.1 on 35 / 56 commands**
- **Beats Redis 8.12.2 on 24 / 56 commands** (**#1 overall on 15 / 56 commands**)

| Command | `solen` (4c, Blood + `io_uring`) | Redis 8.12.2 (4 io-threads) | Valkey 8.1.13 (4 io-threads) | DragonflyDB 2.2.1 (4 proactors) | vs Redis | vs Valkey | vs DragonflyDB |
|---|---:|---:|---:|---:|---:|---:|---:|
| **PING** | **5,948,200** | 5,634,362 | 4,306,654 | 1,939,436 | **+6%** | **+38%** | **3.07×** |
| **SET** | **2,802,266** | 3,695,844 | 1,951,220 | 613,032 | -24% | **+44%** | **4.57×** |
| **GET** | **3,240,707** | 4,523,698 | 2,572,374 | 1,007,957 | -28% | **+26%** | **3.22×** |
| **INCR** | **3,423,296** | 4,221,958 | 2,605,891 | 1,785,494 | -19% | **+31%** | **+92%** |
| **EXPIRE** | **3,452,326** | 2,576,510 | 1,867,189 | 3,341,860 | **+34%** | **+85%** | **+3%** |
| **HGET** | **3,743,010** | 4,473,792 | 2,500,146 | 3,213,921 | -16% | **+50%** | **+16%** |
| **HMGET (4f)** | **2,624,108** | 2,517,092 | 1,550,411 | 2,046,906 | **+4%** | **+69%** | **+28%** |
| **HEXPIRE** | **2,817,181** | 2,139,343 | N/A | 2,760,328 | **+32%** | — | **+2%** |
| **LPUSH** | **2,862,797** | 638,469 | 473,388 | 2,749,173 | **4.48×** | **6.05×** | **+4%** |
| **LPOP** | **3,239,344** | 552,679 | 394,817 | 2,580,914 | **5.86×** | **8.20×** | **+26%** |
| **SADD** | **3,025,667** | 1,960,784 | 689,985 | 2,993,271 | **+54%** | **4.39×** | **+1%** |
| **SPOP** | **2,247,297** | 1,428,571 | 550,592 | 2,681,258 | **+57%** | **4.08×** | -16% |
| **ZRANK** | **3,831,140** | 3,047,652 | 2,061,993 | 3,548,279 | **+26%** | **+86%** | **+8%** |
| **ZINCRBY** | **2,305,687** | 1,114,206 | 346,472 | 2,130,624 | **2.07×** | **6.65×** | **+8%** |
| **XADD** | **2,858,006** | 1,810,065 | 269,121 | 2,598,052 | **+58%** | **10.62×** | **+10%** |
| **XLEN** | **4,041,829** | 4,763,593 | 475,230 | 4,375,598 | -15% | **8.51×** | -8% |
| **XREAD (5)** | **1,081,144** | 568,380 | 177,050 | 597,761 | **+90%** | **6.11×** | **+81%** |
| **PFADD** | **3,292,683** | 1,509,629 | 1,207,588 | 2,424,688 | **2.18×** | **2.73×** | **+36%** |
| **PFCOUNT** | **3,463,632** | 2,042,774 | 2,745,343 | 107,871 | **+70%** | **+26%** | **32.11×** |
| **PUBLISH** | **6,015,378** | 1,773,023 | 2,703,498 | 2,676,334 | **3.39×** | **2.23×** | **2.25×** |
| **EVALSHA (INCR)** | **972,058** | 862,069 | 705,478 | 1,324,532 | **+13%** | **+38%** | -27% |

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

Requires Blood `0.0.25+` (`https://blood-lang.org`).

```sh
blood pkg fetch
blood check --all-errors
blood lint
blood test --guard
blood build solen.main -o target/solen --opt 3 --lto thin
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

`solen-operator` ([operator/](operator/)) is a native 1.5 MB Blood `0.0.25+` Kubernetes operator using OpenSSL 3 FFI (`http.Tls`, TLS 1.2/1.3, custom CA, mTLS, dual-stack IPv4/IPv6), Server-Side Apply, chunked NDJSON watch streams, and `coordination.k8s.io/v1` Lease leader election:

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
