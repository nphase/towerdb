# TowerDB

TowerDB is an experimental, [source-available](#license) key-value store for latency-sensitive adtech workloads. The goal is a Redis-compatible network service competing with Aerospike on **cost per billion live records at a fixed client P99**.

**Status: Release candidate (`v1.0.0-rc1`).** TowerDB serves a binary-safe subset of RESP2/RESP3 (including TOML `--config` namespace policies, adtech primitives `INCRLIMIT`, `GETMETA`, `TOUCHTTL`, `CAS`, and `SET KEEPTTL`, and stock Redis Cluster commands including `ASKING`/`-ASK` in `--cluster-mode`) over Linux TCP or native OpenSSL TLS 1.3 mutual TLS + Redis `AUTH`. It supports checksummed files (`O_DIRECT` + Linux `io_uring` async reads up to depth 64 with batched SQEs and turn-level group commits), optional [SPDK](docs/storage.md) NVMe/TCP & PCIe kernel bypass, TTL expiration, circular-log reclamation, read-only recovery verification (`--read-only`), and unified Group-0 Primary-Backup clustering inside `towerd --cluster-mode` (hardened `cowsql/raft v0.22.1`, decoupled `partition_id -> local_owner` routing, multi-threaded TLS 1.3 mTLS `ReplTransport`, PacificA/Kafka full-ISR quorum, online `G0.SPLIT_PARTITION` + `towerctl cluster migrate-slots`, O(1)-RAM cursor-based ACK-paced `TWRLIVE1` catchup, frozen v1.0 binary formats, autonomous failover, $N$-node scaling, 24h/72h endurance soak harness, and single-host + multi-host Jepsen-style linearizability testing). **Physical bare-metal PLP NVMe + 72h wear qualification remains open before use as the sole copy of production data.**

---

## Measured Status Summary

| Gate | Objective | Strongest Evidence | Current Gap |
|---|---|---|---|
| **Remote Latency** | <250 µs scheduled GET p99 (85/15, 0 refusals) | **91.3 µs** GET p99 across 240/240 s (3.84M mTLS ops, 99.56% cache hit) on compact GCE C3 Titanium Local NVMe ([m12-qualification](docs/m12-qualification.md)); **111.6–112.9 µs** cached GET p99 (60/60 s) on compact GCE N2 Local NVMe. | Uncached virtual NVMe reaches **467–538 µs** p99 (12.0% of raw N2 reads and 0.67% of raw C3 Titanium reads exceed 250 µs inside the device). Needs physical NVMe or partial-cache sizing. |
| **Live Capacity** | 100B live keys on one node (≤16 B/key index) | **100B synthetic index + expiry** fit in **841.58 GiB** (`--word-index`, 8 B/slot, [word-index](docs/word-index.md)). Live NVMe `--word-index` recovery verified at **12M mixed keys** (`143.8 MiB` total RSS = **12.57 B/key**, `8.60 s` cold replay, [m12-qualification](docs/m12-qualification.md)). | Multi-controller physical NVMe array scaling and high-fill write amplification remain open. |
| **Durability & Recovery** | Survive power loss; 72 h wear qualification | Two-barrier commits, 3 TLA+ models in CI, 8,000+ simulated crash traces, **200+ guarded virtual PCIe restarts** with UIO reset + `--read-only` verification (0 recovery writes), monotonic TTL clock, live-index integrity validation, and turnkey bare-metal PLP/72h harness ([baremetal-runbook](docs/baremetal-runbook.md)). | Physical AC power-cut verification against an out-of-band ledger and 72-hour physical NAND wear require dedicated enterprise PLP hardware. |
| **Replication** | Partitioned HA & horizontal scaling | **Unified Group 0 Raft (`raft_thread_`) + 1× Circular-Log Primary-Backup in `towerd --cluster-mode`** ([replication.md](docs/replication.md), [server.md](docs/server.md#cluster-mode---cluster-mode)): stock `redis-py` `RedisCluster` protocol (`COMMAND`, `CLUSTER SLOTS\|NODES\|INFO\|KEYSLOT\|MYID`, `READONLY`/`READWRITE`, `-MOVED`/`-TRYAGAIN`), decoupled Group 0 voters + $N$ data-only nodes (`G0.ADD_REPLICA`/`REMOVE_REPLICA`, dynamic `ReplTransport::add_peer()`), autonomous failover (`G0.SWEEP_DEAD` + lease expiry + `G0.FAILOVER`), graceful `SIGTERM` primary handoff (`drain_primary_roles` + `consensus_close`), `TWRLIVE1` live-record streaming, A/B `WatermarkFile` auto-catchup, per-namespace ACLs (`[acl.<username>]` + 2-arg `AUTH`), zero-downtime TLS cert hot-reload (`SIGHUP` + `TOWER.TLS.RELOAD`), online `towerctl backup`/`restore`, `towerctl cluster` admin CLI, Prometheus `/metrics` (`tools/metrics_exporter.py`), `Dockerfile` + `deploy/` kit (Docker Compose, Grafana, `systemd`, Kubernetes `StatefulSet`), CI + `libFuzzer`/`fuzz_smoke`, and Jepsen-style linearizability testing (`tests/chaos_linearizability.py`). On 4-host GCE C3 Titanium NVMe (`84e39fc`, `O_DIRECT`, 3-voter `libraft 0.22` + inter-VM mTLS): 300/300 durable writes with **`tryagain=0`** (**1.60 ms p50 / 3.01 ms p99**), `towerctl cluster rebalance 0 4` in **5 ms**, `towerctl backup` in **9 ms**, live `SIGKILL` autonomous failover in **2.15 s** (`147/147` 100% survival), and `WatermarkFile` restart auto-catchup in **2.94 s** (`keys=370` exact parity; [m12-qualification](docs/m12-qualification.md)). On 3-host GCE C3 SPDK NVMe (`tower_pb`): `durable` **371.2 µs p50 / 431.6 µs p99**, leader-lease `GET` **82.1 µs p99**. | Physical enterprise PLP NVMe + 72 h wear qualification remains open for dedicated hardware. |

In [1003 local SPDK trials](docs/validation.md#recent-latency-and-capacity-checks), 129 met the 250 µs GET p99 target with every write accepted. See the [project status](docs/status.md) and [validation register](docs/validation.md#project-status) for the full chronological experiment record.

---

## Cluster Benchmarks

Measured on **8 GCE VMs** (`us-central1-a`, commit `ea9dbfd`): **6× `c3-standard-4-lssd`** server VMs (**24 server vCPUs**, 6× 375 GB Titanium Local NVMe SSDs, 6 symmetric RF=3 partitions, 3-voter `libraft 0.22` Group 0 + 3 data-only nodes, inter-VM **TLS 1.3 mTLS**, `O_DIRECT` circular log) driven by **2× `n2-standard-4`** client VMs running [tools/cluster_bench.cpp](tools/cluster_bench.cpp) with 512 B `profiles` (`periodic`), 256 B `audiences` (`async`), and `frequency_caps` (`durable` `INCRLIMIT`).

| Workload (24 Server vCPUs, RF=3 TLS 1.3 mTLS) | Aggregate Throughput | Per-vCPU | Total Ops (0 Errors) | Notes |
|---|---:|---:|---:|---|
| **Pure Leader-Lease `GET` (512 B)** | **3,755,712 QPS** | **156.5k/vCPU** | 56,368,320 (15 s) | `328–549 µs` per 64-op batch (~5–9 µs/op amortized) |
| **Mixed AdTech (Decoupled)** | **2,148,153 QPS** | **89.5k/vCPU** | 32,241,840 (15 s) | **21,704 RF=3 writes/s** (`11,972/s` periodic + `4,332/s` async + `5,410/s` durable `INCRLIMIT`) |
| **Heavy-Write Mixed AdTech (82/18)** | **620,340 QPS** | **25.8k/vCPU** | 12,427,369 (20 s) | **110,419 RF=3 writes/s** (`60,750/s` periodic + `22,085/s` async + **`27,585/s` durable `fdatasync` `INCRLIMIT`**) |
| **Bulk Preload (`periodic`+`async`)** | **245,450 writes/s** | **10.2k/vCPU** | 40,000 (0.163 s) | Full RF=3 replication over inter-VM TLS 1.3 mTLS |
| **Unpipelined Mixed AdTech (`pipeline=1`)** | **22,709 QPS** | — | 340,676 (15 s) | `GET` p50 **102.8–160.6 µs**, `async SET` p50 **123.9–176.9 µs**, `periodic SET` p50 **615.5–645.5 µs** |
| **`>RAM` Titanium NVMe `GET` (`io_uring` depth=64, batched SQEs)** | **908,502 QPS** | **37.9k/vCPU** | 13,635,395 (15 s) | **12.0M replica keys** (4M unique, ~5.4 GB RF=3 vs 384 MiB primary cache; **51.6% live NVMe misses**, 8.26M real `O_DIRECT` page reads, `586–693 µs` p50/batch, `0` errors) |
| **`>RAM` Titanium NVMe Mixed AdTech (`io_uring` group commit)** | **35,961 QPS** | **1.50k/vCPU** | 541,610 (15 s) | Live NVMe misses + turn-level `io_uring` group commit + 2-thread TLS 1.3 mTLS RF=3 (**7,540 RF=3 writes/s**, **1,865 durable `fdatasync` `INCRLIMIT`/s**, `0` errors, `fwd0=0`) |

**Live 6-Host GCE Jepsen Chaos Qualification** ([tools/multihost_chaos.py](tools/multihost_chaos.py), commit `e1a55bb`, decoupled `--shards 4 --g0-partitions 6 --g0-rf 3 --repl-io-threads 2` + `io_uring` `--async-writes` + full-ISR quorum): **90,509 ops, 100% PASS (0 violations)** across real kernel `iptables` partition + `LeaderLease` fencing (**35,949 ops**, `INCRLIMIT` `200/200`), live `SIGKILL` primary crash + `WatermarkFile` auto-catchup (**54,142 ops**, `INCRLIMIT` `300/300`, Wing & Gong register + `CAS` linearizable), and `tc netem` `25ms ± 15ms` jitter (**418 ops**, `INCRLIMIT` `250/250`).

### Reference Comparison (Normalized to 24 Server vCPUs, 512 B Values)

*TowerDB numbers are directly measured on GCE (`ea9dbfd` / M13); other stores reflect typical published reference ranges.*

| Store | Typical 24-vCPU Throughput | Sustained Durable RF=3 Writes | Typical Read Latency | RAM per 512 B Key | Consistency |
|---|---:|---:|---:|---:|---|
| **TowerDB** *(NVMe + Group 0 Primary-Backup)* | **3.76M QPS** `GET` (**156k/vCPU**)<br>**2.15M QPS** mixed (**89.5k/vCPU**) | **110.4k RF=3 writes/s** (**27.6k** `fdatasync` `INCRLIMIT`/s, TLS 1.3 mTLS) | **78–170 µs** p50/p99 | **~12.6 B/key** | **Linearizable** (Jepsen-checked) |
| **Aerospike** *(DRAM index + raw NVMe)* | ~1.2M–2.0M QPS (~50k–85k/vCPU) | ~50k–150k/s | 300–1,000 µs | 64 B/key (~5× more RAM) | AP default; SC Enterprise |
| **ScyllaDB** *(C++ Seastar LSM on NVMe)* | ~480k–960k QPS (~20k–40k/vCPU) | ~50k–150k/s | 1–3 ms (QUORUM) | Low (LSM) | Tunable QUORUM / LWT |
| **Dragonfly** *(100% DRAM)* | ~1.2M–1.6M QPS (~50k–65k/vCPU) | Async in-memory | 200–500 µs | ~550–650 B/key (~45× more RAM) | Async replication |
| **Redis Cluster / Valkey** *(100% DRAM)* | ~2.0M–4.0M QPS async in-memory | ~12k–60k/s (`fsync always` + `WAIT`) | 150–400 µs | ~600–700 B/key (~50× more RAM) | Async replication |
| **TiKV / FoundationDB** *(Multi-Raft NVMe)* | ~120k–360k QPS (~5k–15k/vCPU) | ~10k–40k/s | 2–10 ms | Low | Strictly serializable |

---

## Quick Start

Requires CMake 3.20+, a C++23 compiler, and Python 3 (optional: OpenSSL, SPDK v25.05, libraft 0.22 + libuv).

```sh
# Fast build & live C++/runtime test suite (skipping static docs/results replay)
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DTOWER_ARCHIVE_TESTS=OFF
cmake --build build --parallel
ctest --test-dir build --output-on-failure

# Start a local durable server
mkdir -p build/demo
./build/towerd --file build/demo/db --port 6380 --durability durable --ring
```

In a second shell (with `redis-cli`):

```sh
redis-cli -p 6380 SET profile:42 active EX 60
redis-cli -p 6380 GET profile:42
redis-cli -p 6380 INFO
```

Run the sanitizer suite (AddressSanitizer + UndefinedBehaviorSanitizer):

```sh
cmake -S . -B build-san -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer" -DTOWER_ARCHIVE_TESTS=OFF
cmake --build build-san --parallel
ctest --test-dir build-san --output-on-failure
```

---

## Architecture & Source Layout

| Path | Responsibility |
|---|---|
| [src/engine.hpp](src/engine.hpp), [src/engine.cpp](src/engine.cpp) | Storage engine: dual-bank & circular-log formats, two-barrier publication, CRC32C, live-index validation, checkpointing, reclamation, bounded read-ahead replay |
| [src/index.hpp](src/index.hpp), [src/record_location.hpp](src/record_location.hpp) | Compact open-addressed indexes (12 B, 10 B, 9 B, 8 B word-packed slots with crossing-count probe chains) |
| [src/reactor.hpp](src/reactor.hpp), [src/reactor_repl.hpp](src/reactor_repl.hpp), [src/repl_transport.hpp](src/repl_transport.hpp), [src/repl_watermark.hpp](src/repl_watermark.hpp), [src/async_mget.hpp](src/async_mget.hpp) | Per-core async storage reactor (`ReactorOptions`), embedded zero-hop `PartitionReplica` adapter (`ReactorReplConfig`), dynamic N-node TCP / TLS 1.3 mTLS peer-replication transport (`TWRLIVE1` streaming), crash-safe A/B `WatermarkFile`, read overlap, overwrite verification, async MGET & maintenance scheduling |
| [src/server.cpp](src/server.cpp), [src/server_config.hpp](src/server_config.hpp), [src/server_worker.hpp](src/server_worker.hpp), [src/server_info.hpp](src/server_info.hpp), [src/namespace_config.hpp](src/namespace_config.hpp) | Multi-owner Redis server event loop, CLI & TOML `--config` namespace policies, adtech RESP commands (`INCRLIMIT`, `GETMETA`, `TOUCHTTL`, `CAS`), stock Redis Cluster commands, worker pools, and `INFO` telemetry |
| [src/native_tls.hpp](src/native_tls.hpp), [src/handshake_worker.hpp](src/handshake_worker.hpp) | Native OpenSSL TLS 1.3 mutual TLS with bounded admission and optional dedicated handshake CPU |
| [src/nvme.cpp](src/nvme.cpp), [src/io.cpp](src/io.cpp), [src/page_cache.hpp](src/page_cache.hpp) | SPDK NVMe/TCP & PCIe driver, `O_DIRECT` + Linux `io_uring` async file backend (`AsyncReader`/`AsyncCommit`), 8-way set-associative page cache |
| [src/cluster_coord.hpp](src/cluster_coord.hpp), [src/cluster_admin.hpp](src/cluster_admin.hpp), [src/cluster_topology.hpp](src/cluster_topology.hpp), [src/group0.hpp](src/group0.hpp), [src/primary_backup.hpp](src/primary_backup.hpp), [src/consensus.c](src/consensus.c) | Embedded `towerd --cluster-mode` Group 0 coordinator (`libraft 0.22` on dedicated `raft_thread_`), graceful `SIGTERM` handoff & autonomous failover, `towerctl cluster` admin CLI, selectable 65,536 / CRC16-16384 Redis Cluster slots, Raft Group 0 metadata control plane (`G0.*`, `TWRG0_1`), and 1× write-amp Primary-Backup engine (`TWRPB01`, `ReplTailLog`, `TWRLIVE1`, full-ISR `QuorumTracker`) |
| [tools/chaos_qual.py](tools/chaos_qual.py), [tools/multihost_chaos.py](tools/multihost_chaos.py), [tools/soak_cluster.py](tools/soak_cluster.py), [tools/install_raft.sh](tools/install_raft.sh), [tools/metrics_exporter.py](tools/metrics_exporter.py), [docs/format-freeze.md](docs/format-freeze.md), [Dockerfile](Dockerfile), [deploy/](deploy/README.md), [tests/fuzz/](tests/fuzz/README.md), [.github/workflows/ci.yml](.github/workflows/ci.yml) | Single-host & live multi-host Jepsen linearizability harnesses, 24h/72h endurance soak runner, `cowsql/raft v0.22.1` installer, frozen v1.0 wire/disk format spec & golden tests, Prometheus `/metrics` exporter, multi-stage Docker image & `deploy/` kit (Compose, Grafana, `systemd`, Kubernetes `StatefulSet`), `libFuzzer` + `fuzz_smoke` harnesses, and GitHub Actions CI |
| [model/](model/) | TLA+ formal specifications (`Publication.tla`, `Checkpoint.tla`, `CopyMirror.tla`) verified via TLC in CI |

---

## Project Guide

- **Status & Planning:** [Project update](docs/status.md) · [M9–M21 cloud NVMe qualification](docs/m12-qualification.md) · [Bare-metal PLP & 72h runbook](docs/baremetal-runbook.md) · [Validation register](docs/validation.md) · [Roadmap (M0–M21)](docs/roadmap.md) · [Engineering task list](TODO.md) · [CLI flag & macro audit](docs/flags.md)
- **Operations & Storage:** [Server, namespaces & Redis/adtech commands](docs/server.md) · [Disk format & commits](docs/storage.md) · [Native mTLS](docs/native-tls.md) · [Verification & recovery](docs/operations.md) · [NVMe paths](docs/nvme.md)
- **Design & Benchmarks:** [Architecture](docs/architecture.md) · [Capacity & performance model](docs/performance.md) · [Cluster prototype](docs/cluster.md) · [Replication & Group-0 Primary-Backup](docs/replication.md) · [Archive policy](docs/results/README.md) · [Contributing](CONTRIBUTING.md)

---

## Target Workload

| Property | Target |
|---|---|
| Population | 100 billion live keys (single node first) |
| Mix | 85% reads, 15% writes |
| Sizes | Binary keys 0–256 B, values 0–8 KiB |
| Latency | <250 µs client GET P99 on a local datacenter network |
| Index budget | ≤16 bytes per live key including slack |
| Durability | Configurable acknowledgment boundary (`durable`, `periodic`, `buffered`) |

---

## License

Wilfried Schobeiri licenses TowerDB under the [Business Source License 1.1](LICENSE) (SPDX `BUSL-1.1`). You may use TowerDB in production, including behind your own application; the additional grant excludes offering TowerDB or a modified version as a third-party managed database service.

Each version converts to the [Apache License 2.0](LICENSES/Apache-2.0.txt) four years after its first public distribution under BUSL-1.1. Third-party dependencies retain their own licenses.
