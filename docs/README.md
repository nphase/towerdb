[← Back to README](../README.md)

# TowerDB Documentation

Welcome to the TowerDB documentation hub. Start with the curated guides below, or jump directly to the deep-dive engineering references and qualification reports.

---

## Core Guides

| Guide | What it covers |
|---|---|
| **[Getting Started](getting-started.md)** | Prerequisites, CMake build presets (Release, Sanitizers, Raft, SPDK), running `towerd`, TOML namespaces, AdTech commands, and Docker Compose. |
| **[Architecture](architecture-guide.md)** | Shared-nothing reactors, compact word-packed indexes (`~12.6 B/key`), circular-log NVMe storage (`io_uring` / SPDK), durability model, and source layout. |
| **[Clustering & Replication](clustering-guide.md)** | `towerd --cluster-mode`, Group-0 Raft + 1× write-amp Primary-Backup, per-namespace durability tiers, stock Redis Cluster routing, failover, and `towerctl`. |
| **[Benchmarks & Qualification](benchmarks.md)** | Measured readiness gates, 8-VM GCE C3 Titanium cluster benchmarks, competitor comparison, Jepsen chaos qualification, and hardware boundaries. |
| **[Operations & Recovery](operations-guide.md)** | Native TLS 1.3 mTLS + `SIGHUP` hot-reload, per-namespace ACLs, Prometheus/Grafana monitoring, backups, `--read-only` recovery verification, and bare-metal runbooks. |

---

## Deep-Dive Reference Docs

### Server, Protocol & Storage
- [Server, namespaces & Redis/AdTech commands](server.md) — Complete `towerd` CLI reference, TOML `--config`, `INCRLIMIT`/`GETMETA`/`TOUCHTTL`/`CAS`, and `--cluster-mode` details.
- [Disk format & commits](storage.md) — Two-bank and circular-log layouts, CRC32C, two-barrier publication, page cache, and bounded recovery reads.
- [Frozen v1.0 wire & disk formats](format-freeze.md) — Frozen binary codecs (`TOWERR02`, `TWRPB01`, `TWRACK1`, `TWRG0_1`, `TWRLIVE1`, `TWRWM01`) and golden compatibility rules.
- [8-byte word-packed index](word-index.md) — Compact open-addressed slot layout enabling 100B synthetic keys in 841.58 GiB and 12.57 B/key live RSS.
- [NVMe & SPDK paths](nvme.md) — SPDK NVMe/TCP, PCIe, and multi-controller `--nvme-set` configuration.
- [CLI flag & macro audit](flags.md) — Complete inventory of runtime flags and compile-time macros.

### Clustering, Security & Deployment
- [Replication & Group-0 Primary-Backup](replication.md) — Full protocol and state-machine reference for `Group0State`, `PartitionReplica`, `ReplTransport`, and `WatermarkFile`.
- [Cluster prototype notes](cluster.md) — Multi-group Raft baseline and slot routing details.
- [Native mutual TLS](native-tls.md) — OpenSSL TLS 1.3 mTLS listener, pending connection bounds, and dedicated `--handshake-cpu`.
- [Verification, backups & recovery drills](operations.md) — `towerctl verify`/`copy`, `--read-only` recovery scans, scan journals, and offline snapshots.
- [Deployment kit](../deploy/README.md) — Docker Compose (4-node cluster + Prometheus + Grafana), `systemd`, and Kubernetes `StatefulSet`.
- [Bare-metal PLP & 72h runbook](baremetal-runbook.md) — Turnkey qualification harness for physical enterprise PLP NVMe hardware.

### Qualification, Planning & Formal Models
- [M9–M21 cloud NVMe qualification](m12-qualification.md) — GCE N2 and C3 Titanium Local NVMe latency, partial-cache sweep, 12M-key scale, and cluster soak records.
- [Project status & experiment narrative](status.md) — Chronological engineering update across latency, capacity, and durability experiments.
- [Validation register](validation.md) — Full record of local SPDK trials and automated verification runs.
- [Roadmap (M0–M21)](roadmap.md) — Product scope, command matrix, and milestone history.
- [Archive policy](results/README.md) — Raw benchmark and trial result logs stored in `docs/results/`.
- [TLA+ formal models](../model/) — `Publication.tla`, `Checkpoint.tla`, and `CopyMirror.tla` checked via TLC in CI.
- [Fuzzing harnesses](../tests/fuzz/README.md) — `libFuzzer` and `fuzz_smoke` targets for RESP, storage, and replication codecs.
- [Engineering task list](../TODO.md) · [Contributing](../CONTRIBUTING.md)
