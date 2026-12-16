# TowerDB

TowerDB is an experimental Apache-2.0 key-value store for latency-sensitive adtech workloads. The goal is a Redis-compatible network service that competes with Aerospike on **cost per billion live records at a fixed client P99**.

**Current status — in-memory research prototype.** You can exercise a compact index, simulate crashes and run a repeatable mixed workload. All bytes disappear when the process exits. There is no network listener, real persistence, SPDK backend, TTL or clustering yet.

## Run locally

Use CMake 3.20+ and a C++23 compiler. No external libraries or devices are required.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure
./build/tower_bench 1000000 1000000 128
```

Arguments are live keys, measured operations and value bytes. Start small. Both the entire log and all overwritten versions live in RAM.

## Latest experiment

[Compare the two index layouts and reproduce the fault tests](docs/experiments.md). The partitioned benchmark processed one billion distinct keys per layout with up to 62.5 million resident at once. [Raw CSV](docs/results/partitioned-1b.csv)

## Project guide

- [Prototype and recovery model](docs/prototype.md) covers the API, binary layout, invariants, tests and a reproducible measurement.
- [Architecture](docs/architecture.md) covers NVMe bypass, partitions, indexing alternatives, durability, expiry, scheduling and recovery.
- [Capacity and performance](docs/performance.md) sizes 100 billion records and defines the benchmark against Aerospike.
- [Protocol and roadmap](docs/roadmap.md) describes the Redis subset, deployment, future clustering, engineering estimates and open decisions.
- [Contributing](CONTRIBUTING.md) explains how to test changes.

## Target workload

| Property | Design input or proposed objective |
|---|---|
| Population | 100 billion live keys, single node first |
| Operations | 85% reads, 15% writes |
| Binary keys and values | 0–256 bytes and 0–8 KiB |
| Priority | Minimum client-observed P99 at sustained load |
| Durability | Configurable acknowledgement boundary |
| Proposed index budget | ≤16 bytes per live key including slack |
| Proposed client GET P99 | <250 µs on a local datacenter network |

These are goals. Measurements so far cover only local in-memory experiments.

[Apache License 2.0](LICENSE)
