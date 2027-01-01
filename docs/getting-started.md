[← Back to README](../README.md) · [Docs Home](README.md)

# Getting Started

This guide walks through building TowerDB, running a local durable server, configuring AdTech namespaces, and launching a local multi-node cluster.

---

## Prerequisites

- **Required:** CMake 3.20+, a C++23 compiler (Clang or GCC), and Python 3 (for integration tests).
- **Optional:**
  - **OpenSSL 3** — native TLS 1.3 mutual TLS (`--mtls-bind` and peer replication mTLS).
  - **`liburing`** (Linux) — asynchronous `O_DIRECT` reads (depth 64) and turn-level group commits.
  - **`cowsql/raft v0.22.1` + `libuv`** — embedded 3-voter Group-0 Raft consensus in `--cluster-mode` (install via `./tools/install_raft.sh`).
  - **SPDK v25.05** (Linux) — userspace NVMe PCIe and NVMe/TCP kernel bypass.

---

## Build & Test

### Standard Release Build

Build `towerd`, `towerctl`, and the live C++/runtime test suite (skipping static `docs/results/` archive replay tests):

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DTOWER_ARCHIVE_TESTS=OFF
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

### Build with Group-0 Raft (`libraft`)

For multi-voter `--cluster-mode` consensus on Linux:

```sh
./tools/install_raft.sh
PKG_CONFIG_PATH=/usr/local/lib/pkgconfig cmake -S . -B build-raft \
  -DCMAKE_BUILD_TYPE=Release \
  -DTOWER_RAFT=ON \
  -DTOWER_ARCHIVE_TESTS=OFF
cmake --build build-raft --parallel
```

### Sanitizer Build (ASan + UBSan)

```sh
cmake -S . -B build-san \
  -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer" \
  -DTOWER_ARCHIVE_TESTS=OFF
cmake --build build-san --parallel
ctest --test-dir build-san --output-on-failure
```

For SPDK NVMe builds (`-DTOWER_SPDK=ON`), see [storage.md](storage.md#reproduce-the-linux-integration-test) and [nvme.md](nvme.md).

---

## Run a Local Durable Server

Start a single-node circular-log server on port `6380`:

```sh
mkdir -p build/demo
./build/towerd --file build/demo/db --port 6380 --durability durable --ring
```

In a second terminal, interact with it using standard `redis-cli` or any RESP2/RESP3 client:

```sh
redis-cli -p 6380 SET profile:42 active EX 60
redis-cli -p 6380 GET profile:42
redis-cli -p 6380 INFO
```

### Multicore Pinned Reactors (Linux)

For production-style shared-nothing execution with `O_DIRECT` + `io_uring`, an 8-byte word-packed index, and a per-shard page cache:

```sh
mkdir -p build/prod
./build/towerd \
  --file build/prod/db \
  --port 6380 \
  --reactor \
  --shards 4 \
  --ring \
  --direct \
  --word-index \
  --cache-mib 256 \
  --durability durable
```

---

## AdTech Namespaces & Primitives

TowerDB supports per-prefix durability tiers and default TTLs via a TOML `--config` file:

```toml
[namespace.profiles]
durability = "periodic"
flush_interval_ms = 10
default_ttl = "30d"

[namespace.frequency_caps]
durability = "durable"
default_ttl = "24h"

[namespace.audiences]
durability = "async"
default_ttl = "7d"
```

Pass `--config namespaces.toml` to `towerd`, then use standard Redis commands alongside TowerDB's AdTech primitives:

```sh
# Atomic frequency cap increment with ceiling and expiry
redis-cli -p 6380 INCRLIMIT frequency_caps:user42:camp9 1 5 EX 86400

# Read value alongside its remaining TTL and metadata in one round trip
redis-cli -p 6380 GETMETA profiles:user42

# Sliding-window TTL refresh without rewriting the value
redis-cli -p 6380 TOUCHTTL profiles:user42 EX 2592000

# Atomic compare-and-swap
redis-cli -p 6380 CAS profiles:user42 old_payload new_payload

# Overwrite value while preserving existing TTL
redis-cli -p 6380 SET profiles:user42 updated_payload KEEPTTL
```

See [server.md](server.md) for the complete command matrix, ACL syntax (`[acl.<username>]`), and flag reference.

---

## Launch a 4-Node Cluster with Docker Compose

To spin up a full 4-node `towerd --cluster-mode` deployment (3 `libraft` Group-0 voters + 1 data-only node) with Prometheus (`:9090`) and Grafana (`:3000`):

```sh
docker compose -f deploy/docker-compose.cluster.yml up --build -d
docker exec towerdb-1 /usr/local/bin/towerctl --host 127.0.0.1 --port 6380 cluster info
```

See [deploy/README.md](../deploy/README.md) for `systemd` and Kubernetes `StatefulSet` manifests, and [Clustering & Replication](clustering-guide.md) to learn how cluster routing and failover work.
