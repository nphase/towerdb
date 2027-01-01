[← Back to README](../README.md) · [Docs Home](README.md)

# Benchmarks & Qualification

This page summarizes TowerDB's measured cluster throughput, tail latency, memory efficiency, Jepsen chaos qualification, and remaining production hardware gates.

> **Status (`v1.0.0-rc1`):** Cloud NVMe latency, multi-million-key recovery, 6-host Jepsen linearizability, and 8-VM cluster benchmarks are verified. **Physical bare-metal PLP NVMe power-cut verification and 72-hour physical NAND wear qualification remain open before using TowerDB as the sole copy of production data.**

---

## Target Workload

| Property | Target |
|---|---|
| Population | 100 billion live keys (single node first) |
| Mix | 85% reads, 15% writes |
| Sizes | Binary keys 0–256 B, values 0–8 KiB |
| Latency | <250 µs client GET P99 on a local datacenter network |
| Index budget | ≤16 bytes per live key including slack |
| Durability | Configurable acknowledgment boundary (`durable`, `periodic`, `async`) |

---

## Measured Status Summary

| Gate | Objective | Strongest Evidence | Current Gap |
|---|---|---|---|
| **Remote Latency** | <250 µs scheduled GET P99 (85/15, 0 refusals) | **91.3 µs** GET P99 across 240/240 s (3.84M mTLS ops, 99.56% cache hit) on compact GCE C3 Titanium Local NVMe ([m12-qualification](m12-qualification.md)); **111.6–112.9 µs** cached GET P99 (60/60 s) on compact GCE N2 Local NVMe. | Uncached virtual NVMe reaches **467–538 µs** P99 (12.0% of raw N2 reads and 0.67% of raw C3 Titanium reads exceed 250 µs inside the device). Needs physical NVMe or partial-cache sizing. |
| **Live Capacity** | 100B live keys on one node (≤16 B/key index) | **100B synthetic index + expiry** fit in **841.58 GiB** (`--word-index`, 8 B/slot, [word-index](word-index.md)). Live NVMe `--word-index` recovery verified at **12M mixed keys** (`143.8 MiB` total RSS = **12.57 B/key**, `8.60 s` cold replay, [m12-qualification](m12-qualification.md)). | Multi-controller physical NVMe array scaling and high-fill write amplification remain open. |
| **Durability & Recovery** | Survive power loss; 72 h wear qualification | Two-barrier commits, 3 TLA+ models in CI, 8,000+ simulated crash traces, **200+ guarded virtual PCIe restarts** with UIO reset + `--read-only` verification (0 recovery writes), monotonic TTL clock, live-index integrity validation, and turnkey bare-metal PLP/72h harness ([baremetal-runbook](baremetal-runbook.md)). | Physical AC power-cut verification against an out-of-band ledger and 72-hour physical NAND wear require dedicated enterprise PLP hardware. |
| **Replication & HA** | Partitioned HA & horizontal scaling | Unified Group-0 Raft (`libraft 0.22`) + 1× Circular-Log Primary-Backup in `towerd --cluster-mode` ([replication.md](replication.md)). On 4-host GCE C3 Titanium NVMe (`84e39fc`, `O_DIRECT`, inter-VM mTLS): 300/300 durable writes with **`tryagain=0`** (**1.60 ms P50 / 3.01 ms P99**), `towerctl cluster rebalance 0 4` in **5 ms**, `towerctl backup` in **9 ms**, live `SIGKILL` autonomous failover in **2.15 s** (`147/147` 100% survival), and `WatermarkFile` restart auto-catchup in **2.94 s** (`keys=370` exact parity; [m12-qualification](m12-qualification.md)). On 3-host GCE C3 SPDK NVMe (`tower_pb`): `durable` **371.2 µs P50 / 431.6 µs P99**, leader-lease `GET` **82.1 µs P99**. | Physical enterprise PLP NVMe + 72 h wear qualification remains open for dedicated hardware. |

In [1003 local SPDK trials](validation.md#recent-latency-and-capacity-checks), 129 met the 250 µs GET p99 target with every write accepted. See the [project status](status.md) and [validation register](validation.md#project-status) for the full chronological experiment record.

---

## Cluster Benchmarks (8 GCE VMs)

Measured on **8 GCE VMs** (`us-central1-a`, commit `ea9dbfd`):
- **Servers:** 6× `c3-standard-4-lssd` (**24 server vCPUs**, 6× 375 GB Titanium Local NVMe SSDs, 6 symmetric RF=3 partitions, 3-voter `libraft 0.22` Group-0 + 3 data-only nodes, inter-VM **TLS 1.3 mTLS**, `O_DIRECT` circular log).
- **Clients:** 2× `n2-standard-4` running [tools/cluster_bench.cpp](../tools/cluster_bench.cpp) with 512 B `profiles` (`periodic`), 256 B `audiences` (`async`), and `frequency_caps` (`durable` `INCRLIMIT`).

| Workload (24 Server vCPUs, RF=3 TLS 1.3 mTLS) | Aggregate Throughput | Per-vCPU | Total Ops (0 Errors) | Notes |
|---|---:|---:|---:|---|
| **Pure Leader-Lease `GET` (512 B)** | **3,755,712 QPS** | **156.5k/vCPU** | 56,368,320 (15 s) | `328–549 µs` per 64-op batch (~5–9 µs/op amortized) |
| **Mixed AdTech (Decoupled)** | **2,148,153 QPS** | **89.5k/vCPU** | 32,241,840 (15 s) | **21,704 RF=3 writes/s** (`11,972/s` periodic + `4,332/s` async + `5,410/s` durable `INCRLIMIT`) |
| **Heavy-Write Mixed AdTech (82/18)** | **620,340 QPS** | **25.8k/vCPU** | 12,427,369 (20 s) | **110,419 RF=3 writes/s** (`60,750/s` periodic + `22,085/s` async + **`27,585/s` durable `fdatasync` `INCRLIMIT`**) |
| **Bulk Preload (`periodic`+`async`)** | **245,450 writes/s** | **10.2k/vCPU** | 40,000 (0.163 s) | Full RF=3 replication over inter-VM TLS 1.3 mTLS |
| **Unpipelined Mixed AdTech (`pipeline=1`)** | **22,709 QPS** | — | 340,676 (15 s) | `GET` P50 **102.8–160.6 µs**, `async SET` P50 **123.9–176.9 µs**, `periodic SET` P50 **615.5–645.5 µs** |
| **`>RAM` Titanium NVMe `GET` (`io_uring` depth=64, batched SQEs)** | **908,502 QPS** | **37.9k/vCPU** | 13,635,395 (15 s) | **12.0M replica keys** (4M unique, ~5.4 GB RF=3 vs 384 MiB primary cache; **51.6% live NVMe misses**, 8.26M real `O_DIRECT` page reads, `586–693 µs` P50/batch, `0` errors) |
| **`>RAM` Titanium NVMe Mixed AdTech (`io_uring` group commit)** | **35,961 QPS** | **1.50k/vCPU** | 541,610 (15 s) | Live NVMe misses + turn-level `io_uring` group commit + 2-thread TLS 1.3 mTLS RF=3 (**7,540 RF=3 writes/s**, **1,865 durable `fdatasync` `INCRLIMIT`/s**, `0` errors, `fwd0=0`) |

---

## Reference Comparison (Normalized to 24 Server vCPUs, 512 B Values)

*TowerDB numbers are directly measured on GCE (`ea9dbfd` / M13); other stores reflect typical published reference ranges.*

| Store | Typical 24-vCPU Throughput | Sustained Durable RF=3 Writes | Typical Read Latency | RAM per 512 B Key | Consistency |
|---|---:|---:|---:|---:|---|
| **TowerDB** *(NVMe + Group-0 Primary-Backup)* | **3.76M QPS** `GET` (**156k/vCPU**)<br>**2.15M QPS** mixed (**89.5k/vCPU**) | **110.4k RF=3 writes/s** (**27.6k** `fdatasync` `INCRLIMIT`/s, TLS 1.3 mTLS) | **78–170 µs** P50/P99 | **~12.6 B/key** | **Linearizable** (Jepsen-checked) |
| **Aerospike** *(DRAM index + raw NVMe)* | ~1.2M–2.0M QPS (~50k–85k/vCPU) | ~50k–150k/s | 300–1,000 µs | 64 B/key (~5× more RAM) | AP default; SC Enterprise |
| **ScyllaDB** *(C++ Seastar LSM on NVMe)* | ~480k–960k QPS (~20k–40k/vCPU) | ~50k–150k/s | 1–3 ms (QUORUM) | Low (LSM) | Tunable QUORUM / LWT |
| **Dragonfly** *(100% DRAM)* | ~1.2M–1.6M QPS (~50k–65k/vCPU) | Async in-memory | 200–500 µs | ~550–650 B/key (~45× more RAM) | Async replication |
| **Redis Cluster / Valkey** *(100% DRAM)* | ~2.0M–4.0M QPS async in-memory | ~12k–60k/s (`fsync always` + `WAIT`) | 150–400 µs | ~600–700 B/key (~50× more RAM) | Async replication |
| **TiKV / FoundationDB** *(Multi-Raft NVMe)* | ~120k–360k QPS (~5k–15k/vCPU) | ~10k–40k/s | 2–10 ms | Low | Strictly serializable |

---

## Live 6-Host Jepsen Chaos Qualification

Executed with [tools/multihost_chaos.py](../tools/multihost_chaos.py) (commit `e1a55bb`, decoupled `--shards 4 --g0-partitions 6 --g0-rf 3 --repl-io-threads 2`, `io_uring` `--async-writes`, full-ISR quorum):

- **Result:** **90,509 ops, 100% PASS (0 linearizability violations)**
- **Scenario 1 — Kernel `iptables` Partition & `LeaderLease` Fencing:** `35,949` ops, `INCRLIMIT 200/200`, isolated primary fenced cleanly once lease expired, autonomous failover promoted ISR backup, healed node rejoined cleanly.
- **Scenario 2 — Live `SIGKILL` Primary Crash & `WatermarkFile` Auto-Catchup:** `54,142` ops, `INCRLIMIT 300/300`, Wing & Gong register + `CAS` strictly linearizable.
- **Scenario 3 — `tc netem` (`25 ms ± 15 ms`) Network Jitter:** `418` ops, `INCRLIMIT 250/250`, zero lost acknowledged writes or split-brain over-allocations.

---

## Detailed Reports

- [M9–M21 Cloud NVMe Qualification & Scale Summary](m12-qualification.md)
- [Project Status & Experiment Narrative](status.md)
- [Validation Register](validation.md)
- [Bare-Metal PLP & 72-Hour Wear Runbook](baremetal-runbook.md)
