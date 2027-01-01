<p align="center">
  <img src="docs/assets/banner.svg" alt="TowerDB — High-density, NVMe-native key-value store" width="100%">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/status-v1.0.0--rc1-38BDF8?style=flat-square" alt="Status: v1.0.0-rc1">
  <img src="https://img.shields.io/badge/C%2B%2B-23-60A5FA?style=flat-square" alt="C++23">
  <img src="https://img.shields.io/badge/protocol-RESP2%20%2F%20RESP3-818CF8?style=flat-square" alt="Protocol: RESP2/RESP3">
  <img src="https://img.shields.io/badge/storage-io__uring%20%26%20SPDK%20NVMe-34D399?style=flat-square" alt="Storage: io_uring and SPDK NVMe">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-BUSL--1.1-slate?style=flat-square" alt="License: BUSL-1.1"></a>
</p>

<p align="center">
  <strong>High-density, NVMe-native key-value store for sub-millisecond adtech workloads.</strong><br>
  Redis-compatible over RESP2/RESP3, built to compete with Aerospike on <strong>cost per billion live records at a fixed client P99</strong>.
</p>

<p align="center">
  <a href="docs/getting-started.md">Getting Started</a> ·
  <a href="docs/architecture-guide.md">Architecture</a> ·
  <a href="docs/clustering-guide.md">Clustering</a> ·
  <a href="docs/benchmarks.md">Benchmarks</a> ·
  <a href="docs/operations-guide.md">Operations</a> ·
  <a href="docs/README.md">All Docs</a>
</p>

---

## Headline Numbers

| **3.76M QPS** (`156k/vCPU`) | **~12.6 B/key** DRAM | **91.3 µs** GET P99 | **0 Violations** (90.5k ops) |
|---|---|---|---|
| Pure leader-lease `GET` on 6× GCE C3 nodes (24 vCPUs, RF=3, TLS 1.3 mTLS) | 8-byte word-packed index (`--word-index`); ~5× less RAM than Aerospike | 240/240s sustained mTLS soak on C3 Titanium Local NVMe (99.56% cache hit) | Live 6-host Jepsen chaos pass (`iptables`, `SIGKILL`, `tc netem`) |

---

## Why TowerDB?

- **NVMe-Native, Ultra-Compact Storage:** Circular-log `O_DIRECT` + Linux `io_uring` (depth 64, batched SQEs, turn-level group commits) and optional SPDK PCIe/NVMe-oF kernel bypass. Stores 8-byte word-packed index slots in DRAM (~12.6 B/key RSS) instead of full keys and values.
- **Redis-Compatible + AdTech Primitives:** Drop-in binary-safe RESP2/RESP3 and stock Redis Cluster routing (`CLUSTER SLOTS`, `-MOVED`, `-ASK`, `ASKING`), plus `INCRLIMIT`, `GETMETA`, `TOUCHTTL`, `CAS`, `SET KEEPTTL`, and TOML per-namespace durability/TTL policies.
- **Linearizable Clustering (`--cluster-mode`):** Unified Group-0 Raft (`libraft`) control plane paired with a 1× write-amplification Primary-Backup data plane, per-namespace durability tiers (`durable`, `periodic`, `async`), autonomous failover, online slot migration, and native TLS 1.3 mTLS.
- **Formally Modeled Durability:** Two-barrier CRC32C commits, 3 TLA+ formal models verified in CI, 8,000+ simulated crash traces, and zero-write `--read-only` recovery verification.

---

## At a Glance

*Normalized to 24 server vCPUs, 512 B values. TowerDB numbers are directly measured on GCE C3 Titanium NVMe; other stores reflect typical published ranges. See [Benchmarks & Qualification](docs/benchmarks.md) for the full 8-VM dataset.*

| Store | 24-vCPU Throughput | Sustained Durable RF=3 Writes | Read Latency | RAM / 512 B Key | Consistency |
|---|---:|---:|---:|---:|---|
| **TowerDB** *(NVMe + Group-0 PB)* | **3.76M QPS** `GET`<br>**2.15M QPS** mixed | **110.4k writes/s**<br>(**27.6k** `fdatasync` `INCRLIMIT`/s) | **78–170 µs** | **~12.6 B/key** | **Linearizable** (Jepsen-checked) |
| **Aerospike** *(DRAM index + NVMe)* | ~1.2M–2.0M QPS | ~50k–150k/s | 300–1,000 µs | 64 B/key (~5×) | AP default; SC Enterprise |
| **ScyllaDB** *(Seastar LSM)* | ~480k–960k QPS | ~50k–150k/s | 1–3 ms | Low (LSM) | Tunable QUORUM / LWT |
| **Dragonfly** *(100% DRAM)* | ~1.2M–1.6M QPS | Async in-memory | 200–500 µs | ~550–650 B/key (~45×) | Async replication |
| **Redis / Valkey** *(100% DRAM)* | ~2.0M–4.0M QPS | ~12k–60k/s (`fsync` + `WAIT`) | 150–400 µs | ~600–700 B/key (~50×) | Async replication |
| **TiKV / FoundationDB** *(Multi-Raft)* | ~120k–360k QPS | ~10k–40k/s | 2–10 ms | Low | Strictly serializable |

---

## Quick Start

Requires CMake 3.20+, a C++23 compiler, and Python 3 (optional: OpenSSL, `liburing`, `libraft 0.22`, SPDK v25.05).

```sh
# Build and run the live C++/runtime test suite
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DTOWER_ARCHIVE_TESTS=OFF
cmake --build build --parallel
ctest --test-dir build --output-on-failure

# Start a local durable circular-log server
mkdir -p build/demo
./build/towerd --file build/demo/db --port 6380 --durability durable --ring
```

Connect with `redis-cli`, any Redis client, or the unified `tower` CLI:

```sh
redis-cli -p 6380 SET profile:42 active EX 60
redis-cli -p 6380 GET profile:42
redis-cli -p 6380 INCRLIMIT cap:user42 1 5 EX 86400
```

Want a full 4-node cluster with TowerDB Studio, Prometheus, and Grafana? Run `docker compose -f deploy/docker-compose.cluster.yml up --build -d` (see [Getting Started](docs/getting-started.md) and [deploy/README.md](deploy/README.md)).

### Unified CLI & Studio Web UI (`tower`)

Build the single self-contained Go binary (with the React/Vite Studio Web UI embedded via `go:embed`):

```sh
make -C cli build   # builds React SPA into cli/ui/dist and compiles build/tower
```

Run the interactive REPL, direct KV/AdTech commands, TowerQL queries, namespace inspection, or the embedded Web UI:

```sh
# Interactive REPL (with -MOVED/-ASK routing, TLS 1.3 mTLS, ACL AUTH, and dot-commands)
./build/tower -p 6380 repl

# Direct KV, AdTech, telemetry, and cluster commands (add --json for JSON, -c for cluster routing)
./build/tower -p 6380 set profiles:42 '{"tier":"gold"}' EX 3600
./build/tower -p 6380 getmeta profiles:42
./build/tower -p 6380 incrlimit caps:user42 1 5 EX 86400
./build/tower -p 6380 info --watch 2
./build/tower -p 6380 cluster status

# SQL-like TowerQL queries & namespace catalog inspection (standalone or cluster-wide fan-out)
./build/tower -p 6380 namespaces
./build/tower -p 6380 describe profiles
./build/tower -p 6380 query "SELECT namespace, COUNT(*) AS keys, SUM(bytes) AS bytes, P95(bytes) AS p95 FROM * GROUP BY namespace ORDER BY keys DESC"

# Launch the embedded Studio Web UI (Live Telemetry, Cluster Topology, Catalog & Schemas, Query & Visualize, RESP Console, Maintenance & Security)
./build/tower -p 6380 -c ui --listen 127.0.0.1:8080 --open
```

`towerctl` remains available for low-level and offline NVMe/file verification and recovery operations.

---

## Documentation

| Page | Description |
|---|---|
| **[Getting Started](docs/getting-started.md)** | Build presets (Release, Sanitizers, Raft, SPDK), local setup, TOML namespaces, AdTech commands, and Docker Compose. |
| **[Architecture](docs/architecture-guide.md)** | Shared-nothing reactors, compact 8 B indexes, circular-log NVMe storage, TLA+ models, and source code map. |
| **[Clustering & Replication](docs/clustering-guide.md)** | `towerd --cluster-mode`, Group-0 Raft + 1× write-amp Primary-Backup, Redis Cluster compatibility, failover, and `towerctl`. |
| **[Benchmarks & Qualification](docs/benchmarks.md)** | Readiness gates, 8-VM GCE C3 cluster benchmarks, `>RAM` NVMe results, Jepsen chaos qualification, and target workload. |
| **[Operations & Recovery](docs/operations-guide.md)** | Native TLS 1.3 mTLS + `SIGHUP` hot-reload, ACLs, Prometheus/Grafana, backups, `--read-only` recovery, and bare-metal runbooks. |
| **[Documentation Index](docs/README.md)** | Complete directory of reference specs (`server.md`, `storage.md`, `replication.md`, `format-freeze.md`), roadmaps, and experiment logs. |

---

## Status

**Release Candidate (`v1.0.0-rc1`).** Cloud NVMe qualification, multi-million-key recovery, 6-host Jepsen linearizability, and 8-VM cluster benchmarks are complete. **Physical bare-metal PLP NVMe power-cut verification and 72-hour physical NAND wear qualification remain open before use as the sole copy of production data.**

---

## License

Wilfried Schobeiri licenses TowerDB under the [Business Source License 1.1](LICENSE) (SPDX `BUSL-1.1`). You may use TowerDB in production, including behind your own application; the additional grant excludes offering TowerDB or a modified version as a third-party managed database service.

Each version converts to the [Apache License 2.0](LICENSES/Apache-2.0.txt) four years after its first public distribution under BUSL-1.1. Third-party dependencies retain their own licenses.
