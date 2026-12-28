# aorta

High-performance, drop-in Redis/Valkey/DragonflyDB KV store written in [Blood](https://blood-lang.org/) (`0.0.25+`), powered by [`vsr-blood`](https://vsr.bloodpkgs.org/) for active-active multi-core HA clustering, disk WAL durability, and live elastic `3 <-> 6+` pod scaling.

## Benchmarks

### Standalone 4-core vs Valkey 8.1 and DragonflyDB

Apple M1 (Arch Linux ARM64), identical Docker `--network host` containers, 4 parallel `valkey-benchmark` processes (`-c 50 -P 16 -n 500000 -d 64 -r 10000` = 2,000,000 ops/command):

| Command | `aorta` (4 cores, Blood + `io_uring`) | Valkey 8.1 (4 io-threads) | DragonflyDB (4 threads) | vs Valkey | vs DragonflyDB |
|---|---:|---:|---:|---:|---:|
| **SET** | **1,458,670 rps** (p50 1.26ms, p99 4.19ms) | 1,001,757 rps (2.78ms / 10.01ms) | 1,217,914 rps (1.56ms / 11.16ms) | **+46%** | **+20%** |
| **GET** | **1,599,367 rps** (p50 1.18ms, p99 3.52ms) | 1,261,296 rps (1.98ms / 7.58ms) | 1,267,081 rps (1.61ms / 9.58ms) | **+27%** | **+26%** |
| **INCR** | **1,626,493 rps** (p50 1.12ms, p99 3.84ms) | 1,392,875 rps (1.94ms / 6.35ms) | 1,166,590 rps (1.68ms / 11.33ms) | **+17%** | **+39%** |
| **LPUSH** | **2,049,303 rps** (p50 1.31ms, p99 4.31ms) | 458,799 rps (6.75ms / 15.38ms) | 1,044,280 rps (2.31ms / 13.83ms) | **4.47×** | **1.96×** |
| **HSET** | **1,373,422 rps** (p50 1.98ms, p99 6.66ms) | 1,135,013 rps (2.55ms / 8.14ms) | 561,285 rps (4.60ms / 17.34ms) | **+21%** | **2.45×** |
| **ZADD** | **902,769 rps** (p50 3.40ms, p99 6.79ms) | 673,063 rps (4.52ms / 10.22ms) | 415,436 rps (6.34ms / 18.33ms) | **+34%** | **2.17×** |

Native host 4-core `aorta` (`-O3 --lto thin`, 256-entry CRC16 LUT, same 2M ops/verb workload): **`SET 2,657,863 rps`** (p50 `0.67ms`) | **`GET 3,179,350 rps`** (p50 `0.58ms`).

### 3-Pod RF=3 Active-Active Multi-VSR+ Cluster (12 Consensus Groups)

Measured on `m1.local` (all 3 pods + `valkey-benchmark` on one host, `-c 32 -P 16 -d 64 -r 10000`):

| Configuration | SET throughput (p50) | GET throughput (p50) |
|---|---:|---:|
| 3 pods × 1 core, `quorum-ram`, cluster-aware (`MOVED`, 3 clients) | **518,508 rps** (2.52ms) | **2,390,464 rps** (0.21ms) |
| 3 pods × 4 cores, `quorum-ram`, cluster-aware (`MOVED`, 3 clients) | **798,581 rps** (1.17ms) | **2,393,626 rps** (0.25ms) |
| 3 pods × 1 core, `quorum-ram`, transparent proxy (3 clients) | **613,471 rps** (1.88ms) | **1,960,980 rps** (0.55ms) |
| 3 pods × 4 cores, `quorum-ram`, transparent proxy (3 clients) | **669,542 rps** (1.05ms) | **1,251,330 rps** (0.50ms) |
| 3 pods × 1 core, `quorum-ram`, cluster-aware (1 client) | **398,406 rps** (0.75ms) | **398,406 rps** (0.13ms) |
| 3 pods × 1 core, `quorum-ram-wal`, cluster-aware (1 client) | **199,203 rps** (1.18ms) | **398,406 rps** (0.14ms) |
| 3 pods × 1 core, `quorum-durable` (`fdatasync`), cluster-aware (1 client) | **119,522 rps** (1.21ms) | p50 **0.13ms** |

### Verified Chaos & Zero-Data-Loss Resilience

- **Live elastic `3 -> 6 -> 3` scaling under active writes:** 10,000 seeded keys + 49,081 live-written keys during 36 Ongaro §4.1 two-step (`3 → 4 → 3`) VSR swaps (`2.01s` scale-up, `0.80s` drain to `SAFETOEXIT=1`, pods `3..5` terminated) -> **59,081 / 59,081 keys intact (0 lost keys)**.
- **Simultaneous all-pod `kill -9` cold disk recovery (`quorum-durable`):** 3-pod RF=3 cluster with 3,000 keys hard-killed simultaneously and cold-restarted from CRC32C segmented WAL -> **`[3000, 3000, 3000]` intact** + 500/500 post-recovery writes committed; standalone `kill -9` recovers 2,004/2,004 keys across strings, counters, hashes, lists, and zsets.
- **3-pod × 4-core RF=3 `kill -9` failover & blank-RAM recovery:** 10,000 keys + cross-core `MSET`/`MGET`/`EXISTS`/`DEL`, pod 1 killed -> 0 lost keys, 500/500 writes committed during outage, blank-RAM reboot catches up to **`[10500, 10500, 10500]` in `0.40s`**, replicated 4-core `FLUSHALL` converges to `[0, 0, 0]`.
- **30,000-key rolling restart & hot-key contention:** all 3 pods rolled + 20ms / 1s / 5s `kill -9` = 0 lost keys (`0.36s` blank-RAM recovery), 0 / 3,000 hot-key `GET` errors under 4 concurrent `INCR` writers.

## Architecture

See [docs/adr/0001-aorta-architecture.md](docs/adr/0001-aorta-architecture.md).

## Quick start

Requires Blood `0.0.25+` (`https://blood-lang.org`).

```sh
blood pkg fetch
blood check --all-errors
blood lint
blood test --guard
blood build aorta.main -o target/aorta --opt 3 --lto thin
```

### Standalone (multi-core)

```sh
./target/aorta --host 0.0.0.0 --port 6379 --cores 4
# With group-committed disk WAL durability:
./target/aorta --host 0.0.0.0 --port 6379 --durability quorum-durable --data-dir ./aorta-data
```

### 3-Pod Multi-Core HA Cluster (RF=3)

Space base cluster ports by at least `--cores` when running multiple pods on localhost (core `c` listens on `cluster_port + c`):

```sh
PEERS="0=127.0.0.1:17000:17100,1=127.0.0.1:17001:17110,2=127.0.0.1:17002:17120"
./target/aorta --cluster-mode cluster --node-id 0 --cores 4 --rf 3 --peers "$PEERS"
./target/aorta --cluster-mode cluster --node-id 1 --cores 4 --rf 3 --peers "$PEERS"
./target/aorta --cluster-mode cluster --node-id 2 --cores 4 --rf 3 --peers "$PEERS"

# Built-in Kubernetes readiness and preStop drain probes (zero external dependencies)
./target/aorta --check-ready 127.0.0.1:17000
./target/aorta --send-drain 127.0.0.1:17000
```

### Live Elastic Scaling (`3 <-> 6` Pods, Zero Data Loss)

```sh
# 1. Start joining blank pods (3, 4, 5) with --join and full peer list
PEERS6="$PEERS,3=127.0.0.1:17003:17130,4=127.0.0.1:17004:17140,5=127.0.0.1:17005:17150"
./target/aorta --cluster-mode cluster --node-id 3 --cores 4 --rf 3 --join --peers "$PEERS6"
./target/aorta --cluster-mode cluster --node-id 4 --cores 4 --rf 3 --join --peers "$PEERS6"
./target/aorta --cluster-mode cluster --node-id 5 --cores 4 --rf 3 --join --peers "$PEERS6"

# 2. Rebalance RF=3 groups online via Ongaro §4.1 two-step (3 -> 4 -> 3) swaps
valkey-cli -p 17000 CLUSTER SCALEUP "3=127.0.0.1:17003:17130,4=127.0.0.1:17004:17140,5=127.0.0.1:17005:17150"

# 3. Scale back down safely without losing RF or data
valkey-cli -p 17000 CLUSTER DRAINNODE "5,4,3"
valkey-cli -p 17000 CLUSTER SAFETOEXIT 5   # wait for :1 before terminating each pod
```

See [deploy/k8s-cluster-rf3.yaml](deploy/k8s-cluster-rf3.yaml) for the Kubernetes StatefulSet manifest.

## License

[MIT](LICENSE)
