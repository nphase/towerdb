[← Back to README](../README.md) · [Docs Home](README.md)

# Architecture Overview

TowerDB is engineered from the ground up to minimize **cost per billion live records at a fixed client P99** by pairing a compact in-DRAM index (`~12.6 B/key` RSS) with an NVMe-native circular log and shared-nothing per-core reactors.

---

## Request Path

```text
Redis / RESP2+RESP3 Clients (TCP or Native TLS 1.3 mTLS)
                         │
                         ▼
       Accepting Reactor (nonblocking poll / optional dedicated TLS handshake CPU)
                         │
            ┌────────────┼────────────┐
            ▼            ▼            ▼
        Reactor 0    Reactor 1    Reactor N     (pinned 1:1 to physical cores)
        ├─ Compact open-addressed index (8–12 B/slot)
        ├─ 8-way set-associative page cache
        ├─ Circular-log append buffers & TTL expiry sweep
        └─ Embedded PartitionReplica (Group-0 Primary-Backup in --cluster-mode)
            │            │            │
            ▼            ▼            ▼
    Linux O_DIRECT + io_uring (depth 64, batched SQEs)   OR   SPDK NVMe PCIe / NVMe-oF
                         │
                         ▼
                Dedicated NVMe SSDs
```

---

## Core Design Pillars

### 1. Shared-Nothing Per-Core Reactors
Each storage shard is owned exclusively by a single pinned reactor thread (`--reactor --shards N`). There are no global locks on the hot path:
- Keys route deterministically to an owner via the partition router (65,536 hash partitions in standalone mode, or 16,384 CRC16-CCITT Redis Cluster slots in `--cluster-mode`).
- Local commands execute directly on the accepting reactor; cross-owner commands transfer via a bounded lock-free/pipe-woken inbox with explicit `BUSY` backpressure.
- Optional `--handshake-cpu` isolates expensive TLS 1.3 handshakes onto a dedicated core so new connections do not disturb GET P99.

### 2. Ultra-Compact In-Memory Indexes (`~12.6 B/key`)
Traditional in-memory stores (Redis, Valkey, Dragonfly) store full keys and values in DRAM (`~550–700 B/key`), while Aerospike's primary index uses `64 B/key`. TowerDB stores only compact hash fingerprints and packed NVMe locators in RAM:
- **Standard / Compact / Dense / Word-Packed (`--word-index`):** 12 B, 10 B, 9 B, and **8 B per slot** open-addressed tables with crossing-count probe chains.
- **Full-key verification on NVMe:** Every candidate hit verifies its CRC32C checksum and full binary key before returning or overwriting—fingerprint collisions never corrupt data.
- **Proven scale:** 100 billion synthetic index + expiry entries fit in **841.58 GiB** ([word-index.md](word-index.md)); live NVMe recovery at 12M mixed keys measured **143.8 MiB total RSS (12.57 B/key)** ([m12-qualification.md](m12-qualification.md)).

### 3. Circular-Log NVMe Storage & Two-Barrier Durability
TowerDB writes records sequentially into a fixed-size circular log (`Engine::Format::ring`, `--ring`) or dual-bank layout (`Engine::Format::bank`):
- **Zero separate data-path WAL:** The append log *is* the recovery log, giving **1× storage write amplification** on foreground writes.
- **Two-barrier publication:** Data pages are written and flushed first, then an alternating CRC32C-checksummed commit descriptor (`TOWERR02` / `TOWER001`) is written and flushed. Recovery selects the highest valid generation and replays bounded 128 KiB read-ahead chunks.
- **Two I/O backends:**
  - **Portable / Linux `O_DIRECT` + `io_uring`:** Async reads up to depth 64 with batched SQEs and turn-level group commits.
  - **SPDK NVMe (optional):** Direct userspace PCIe or NVMe/TCP queue pairs per reactor with preallocated DMA pools.
- **8-way set-associative page cache (`--cache-mib`):** Caches hot 4 KiB data pages per shard with optional log-order placement (`--ring-cache`) and reuse protection (`--protect-cache`).
- **Monotonic TTL & circular reclamation:** Absolute expiration is enforced on every read; background sweeps reclaim expired and superseded space with bounded per-tick work budgets.

### 4. Formal Verification & Fault Testing
- **3 TLA+ specifications** in [model/](../model/) (`Publication.tla`, `Checkpoint.tla`, `CopyMirror.tla`) verified with TLC in CI.
- **8,000+ simulated crash traces** exercising interruptions before every write and flush barrier.
- **Frozen v1.0 wire and disk formats** ([format-freeze.md](format-freeze.md)) guarded by golden compatibility tests and `libFuzzer` / `fuzz_smoke` harnesses ([tests/fuzz/](../tests/fuzz/README.md)).

---

## Source Layout

| Path | Responsibility |
|---|---|
| [src/engine.hpp](../src/engine.hpp), [src/engine.cpp](../src/engine.cpp) | Storage engine: dual-bank & circular-log formats, two-barrier publication, CRC32C, live-index validation, checkpointing, reclamation, bounded read-ahead replay |
| [src/index.hpp](../src/index.hpp), [src/record_location.hpp](../src/record_location.hpp) | Compact open-addressed indexes (12 B, 10 B, 9 B, 8 B word-packed slots with crossing-count probe chains) |
| [src/reactor.hpp](../src/reactor.hpp), [src/reactor_repl.hpp](../src/reactor_repl.hpp), [src/repl_transport.hpp](../src/repl_transport.hpp), [src/repl_watermark.hpp](../src/repl_watermark.hpp), [src/async_mget.hpp](../src/async_mget.hpp) | Per-core async storage reactor, embedded zero-hop `PartitionReplica` adapter, dynamic N-node TCP / TLS 1.3 mTLS peer-replication transport (`TWRLIVE1` streaming), crash-safe A/B `WatermarkFile`, read overlap, async MGET & maintenance scheduling |
| [src/server.cpp](../src/server.cpp), [src/server_config.hpp](../src/server_config.hpp), [src/server_worker.hpp](../src/server_worker.hpp), [src/server_info.hpp](../src/server_info.hpp), [src/namespace_config.hpp](../src/namespace_config.hpp) | Multi-owner Redis server event loop, CLI & TOML `--config` namespace policies, AdTech RESP commands, stock Redis Cluster commands, worker pools, and `INFO` telemetry |
| [src/native_tls.hpp](../src/native_tls.hpp), [src/handshake_worker.hpp](../src/handshake_worker.hpp) | Native OpenSSL TLS 1.3 mutual TLS with bounded admission, `SIGHUP` hot-reload, and optional dedicated handshake CPU |
| [src/nvme.cpp](../src/nvme.cpp), [src/io.cpp](../src/io.cpp), [src/page_cache.hpp](../src/page_cache.hpp) | SPDK NVMe/TCP & PCIe driver, `O_DIRECT` + Linux `io_uring` async file backend, 8-way set-associative page cache |
| [src/cluster_coord.hpp](../src/cluster_coord.hpp), [src/cluster_admin.hpp](../src/cluster_admin.hpp), [src/cluster_topology.hpp](../src/cluster_topology.hpp), [src/group0.hpp](../src/group0.hpp), [src/primary_backup.hpp](../src/primary_backup.hpp), [src/consensus.c](../src/consensus.c) | Embedded `towerd --cluster-mode` Group-0 coordinator (`libraft 0.22`), graceful `SIGTERM` handoff & autonomous failover, `towerctl cluster` admin CLI, CRC16-16384 / 65,536 slot codecs, Raft Group-0 metadata state machine (`G0.*`), and 1× write-amp Primary-Backup engine (`TWRPB01`, `TWRLIVE1`, full-ISR `QuorumTracker`) |
| [tools/](../tools/) | Benchmarks (`cluster_bench.cpp`, `bench.cpp`), admin CLI (`ctl.cpp`), chaos & soak harnesses (`chaos_qual.py`, `multihost_chaos.py`, `soak_cluster.py`), Prometheus exporter (`metrics_exporter.py`), and `cowsql/raft` installer (`install_raft.sh`) |
| [model/](../model/) | TLA+ formal specifications (`Publication.tla`, `Checkpoint.tla`, `CopyMirror.tla`) |

---

## Further Reading

- [Disk format & commits](storage.md) — Detailed byte-level layout and publication state machine.
- [8-byte word-packed index](word-index.md) — Memory budget math for 100B keys.
- [Frozen v1.0 formats](format-freeze.md) — Wire and on-disk compatibility contract.
- [Original design notes](architecture.md) — Early architectural rationale and prior art references.
