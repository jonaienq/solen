# aorta

High-performance, drop-in Redis/Valkey/DragonflyDB KV store written in [Blood](https://blood-lang.org/) (`0.0.25+`), powered by [`vsr-blood`](https://github.com/jonaienq/vsr-blood) for active-active 3-pod HA clustering and shared-nothing multi-core `io_uring` standalone execution.

## Benchmarks

Apple M1 (10-core Arch Linux ARM64), identical Docker `--network host` containers, 4 parallel `valkey-benchmark` processes (`-c 50 -P 16 -n 500000 -d 64 -r 10000` = 2,000,000 ops/command):

| Command | `aorta` (4 cores, Blood + `io_uring`) | Valkey 8.1 (4 io-threads) | DragonflyDB (4 threads) | vs Valkey | vs DragonflyDB |
|---|---:|---:|---:|---:|---:|
| **SET** | **1,458,670 rps** (p50 1.26ms, p99 4.19ms) | 1,001,757 rps (2.78ms / 10.01ms) | 1,217,914 rps (1.56ms / 11.16ms) | **+46%** | **+20%** |
| **GET** | **1,599,367 rps** (p50 1.18ms, p99 3.52ms) | 1,261,296 rps (1.98ms / 7.58ms) | 1,267,081 rps (1.61ms / 9.58ms) | **+27%** | **+26%** |
| **INCR** | **1,626,493 rps** (p50 1.12ms, p99 3.84ms) | 1,392,875 rps (1.94ms / 6.35ms) | 1,166,590 rps (1.68ms / 11.33ms) | **+17%** | **+39%** |
| **LPUSH** | **2,049,303 rps** (p50 1.31ms, p99 4.31ms) | 458,799 rps (6.75ms / 15.38ms) | 1,044,280 rps (2.31ms / 13.83ms) | **4.47×** | **1.96×** |
| **HSET** | **1,373,422 rps** (p50 1.98ms, p99 6.66ms) | 1,135,013 rps (2.55ms / 8.14ms) | 561,285 rps (4.60ms / 17.34ms) | **+21%** | **2.45×** |
| **ZADD** | **902,769 rps** (p50 3.40ms, p99 6.79ms) | 673,063 rps (4.52ms / 10.22ms) | 415,436 rps (6.34ms / 18.33ms) | **+34%** | **2.17×** |

3-pod RF=3 Multi-VSR+ cluster (`quorum-ram`, 1 client connection, `m1.local`):
- **RF=3 `SET`:** `25,207 rps` (P=1), `232,870 rps` (P=16), `408,993 rps` (P=128).
- **Hot-key `GET` under 4 concurrent `INCR` writers:** `0 / 3,000` errors (linearizable read fencing parks until commit).
- **30,000-key rolling restart (all 3 pods) and 20ms / 1s / 5s `kill -9`:** `0` lost keys (`600/600` sampled intact, `[30000, 30000, 30000]` across all pods), `0.36s` blank-RAM recovery to `aorta --check-ready`, surviving 2 pods serve `600/600` while 1 pod is dead.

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
```

### 3-pod HA cluster (RF=3)

```sh
PEERS="0=127.0.0.1:17000:17100,1=127.0.0.1:17001:17101,2=127.0.0.1:17002:17102"
./target/aorta --cluster-mode cluster --node-id 0 --rf 3 --peers "$PEERS"
./target/aorta --cluster-mode cluster --node-id 1 --rf 3 --peers "$PEERS"
./target/aorta --cluster-mode cluster --node-id 2 --rf 3 --peers "$PEERS"

# Built-in Kubernetes readiness and preStop drain probes (no external nc/redis-cli required)
./target/aorta --check-ready 127.0.0.1:17000
./target/aorta --send-drain 127.0.0.1:17000
```

See [deploy/k8s-cluster-rf3.yaml](deploy/k8s-cluster-rf3.yaml) for the 3-pod Kubernetes StatefulSet manifest.

## Current scope & roadmap

- **Cluster membership:** fixed-size RF=3 clusters (`peers.len() == rf` enforced fail-closed at startup). Live elastic `3 <-> 6+` scaling requires wiring epoch-fenced dynamic per-group membership (`voters[RF]`, `config_epoch`) in `vsr-blood` and a replicated metadata group over `src/placement.blood`.
- **Durability:** `quorum-ram` replicates across pod RAM quorums with periodic 256-op forkless checkpoints for blank-RAM pod recovery. `quorum-durable` and `quorum-ram-wal` fail closed at startup until disk WAL persistence is wired.
- **Cluster reactor threading:** standalone mode shards across `--cores N` via `io_uring`/`Poll`; cluster mode runs one fused poll reactor per pod (per-core cluster group sharding is planned).

## License

[MIT](LICENSE)
