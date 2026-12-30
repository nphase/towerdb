# M9–M13 Cloud NVMe Qualification & Scale Summary

This note records the live two-host Google Cloud SPDK PCIe qualification runs completed across **N2 Local NVMe** (`n2-standard-16` + `n2-standard-8`, compact placement, `us-central1-a`) and **C3 Titanium Local NVMe** (`c3-standard-8-lssd` + `c3-standard-8`, compact placement, `us-central1-a`), alongside the M9–M13 core integrity, modularization, and Raft cluster verification runs.

> **Hardware boundary:** GCE Local SSDs expose virtualized PCIe NVMe namespaces. These runs validate TowerDB's guest SPDK data path, mutual TLS networking, monotonic TTL expiration, partial-cache scaling, crash recovery across forced `SIGKILL` + PCIe UIO resets, and multi-million-key `--word-index` startup replay. They do **not** certify physical AC power-loss protection (PLP) or 72-hour physical enterprise NAND endurance; those gates remain open for dedicated physical NVMe hardware.

## 1. Paired `--nvme-poll-stats` Validation (GCE N2, 4 Shards, 512 MiB Ring Slice)

Host pair: `n2-standard-16` (4 pinned owners, `0000:00:04.0`, SPDK v25.05, 512-page rotated descriptors, active 93% circular-log reclamation) + `n2-standard-8` client over private VPC mTLS (`16,000 ops/s`, 85/15 GET/SET, `58,000` mixed 1/4/8 KiB keys, `100 ms` TTL churn).

| Trial | `--nvme-poll-stats` | Cache/Owner | GET p50 | GET p99 | GET p99.9 | SET p99 | Late GETs | Windows <250 µs | Refused | Cold Recovery (`--read-only`) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `uncached-off-1` | off | 0 MiB | 217.9 µs | 478.2 µs | 974.8 µs | 1468.4 µs | 228,461 | 0/60 | 0 | 58,000/58,000 keys + PTTLs, 0 writes |
| `uncached-on-1` | on | 0 MiB | 224.3 µs | 510.5 µs | 1065.0 µs | 1556.5 µs | 258,823 | 0/60 | 0 | 58,000/58,000 keys + PTTLs, 0 writes |
| `uncached-on-2` | on | 0 MiB | 219.9 µs | 485.4 µs | 982.0 µs | 1507.3 µs | 235,241 | 0/60 | 0 | 58,000/58,000 keys + PTTLs, 0 writes |
| `uncached-off-2` | off | 0 MiB | 215.6 µs | 467.5 µs | 943.1 µs | 1443.8 µs | 220,316 | 0/60 | 0 | 58,000/58,000 keys + PTTLs, 0 writes |
| `cached-off-1` | off | 128 MiB | 73.5 µs | **111.6 µs** | 142.6 µs | 393.2 µs | 95 | **60/60** | 0 | 58,000/58,000 keys + PTTLs, 0 writes |
| `cached-on-1` | on | 128 MiB | 73.9 µs | **112.9 µs** | 146.2 µs | 396.8 µs | 226 | **60/60** | 0 | 58,000/58,000 keys + PTTLs, 0 writes |

`tools/nvme_poll.py` audited every `on` trial cleanly with **0 slow (≥5 ms) commands** and **0 late callback handoffs**. On N2 Local NVMe, raw `nvme_read` averaged **176.8–179.2 µs**, with **12.0%** (`161,218–162,028` / `1.345M`) of raw device reads exceeding `250 µs` before TCP/mTLS overhead — quantitatively explaining why uncached N2 GET p99 sits at `468–510 µs` while cached GET p99 drops to **`111.6–112.9 µs`** (`60/60` seconds passing).

## 2. C3 Titanium Local NVMe Partial-Cache Sweep & 240 s Sustained Soak (Stock `towerd`, 2 Shards)

Host pair: `c3-standard-8-lssd` (Sapphire Rapids, 2× 375 GiB Titanium Local NVMe SSDs, stock `towerd`, 2 shards pinned to physical cores `4,5` matching the 2 I/O queues exposed per controller on 8-vCPU C3 instances) + `c3-standard-8` client under collocated compact placement (`us-central1-a`).

| Trial | Duration | `--nvme-poll-stats` | Total Cache (`--ring-cache`) | Page Hit Rate | GET p50 | GET p99 | GET p99.9 | SET p99 | Windows <250 µs | Refused | Cold Recovery |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `c3-uncached-off` | 60 s | off | 0 MiB | — | 203.3 µs | 520.2 µs | 1886.2 µs | 2236.4 µs | 0/60 | 0 | 58,000/58,000, 0 writes |
| `c3-uncached-on` | 60 s | on | 0 MiB | — | 206.1 µs | 537.6 µs | 1927.2 µs | 2248.7 µs | 0/60 | 0 | 58,000/58,000, 0 writes |
| `c3-cache128tot` | 60 s | off | 128 MiB (`--protect-cache`) | 23.6% | 192.0 µs | 378.9 µs | 1445.9 µs | 1953.8 µs | 0/60 | 0 | 58,000/58,000, 0 writes |
| `c3-cache256tot` | 60 s | off | 256 MiB (`--protect-cache`) | 46.7% | 114.2 µs | 330.2 µs | 1425.4 µs | 1988.6 µs | 0/60 | 0 | 58,000/58,000, 0 writes |
| `c3-cache384tot` | 60 s | off | 384 MiB (`--protect-cache`) | 69.5% | 67.2 µs | 291.8 µs | 1212.4 µs | 1851.4 µs | 0/60 | 0 | 58,000/58,000, 0 writes |
| `c3-cache512tot` | 60 s | off | 512 MiB | 80.7% | 63.9 µs | 290.8 µs | 1163.3 µs | 1777.7 µs | 4/60 | 0 | 58,000/58,000, 0 writes |
| **`c3-soak-240s`** | **240 s** | **on** | **1,024 MiB** | **99.56%** | **65.7 µs** | **91.3 µs** | **966.7 µs** | **1693.7 µs** | **240/240** | **0** | **58,000/58,000, 0 writes** |

### Raw NVMe Device Comparison (`tools/nvme_poll.py`)

| Raw NVMe Counter | GCE N2 (`n2-standard-16`) | GCE C3 Titanium (`c3-standard-8-lssd`) | Observation |
|---|---:|---:|---|
| `nvme_read` mean | 176.8–179.2 µs | **145.1 µs** | 18.5% faster raw read |
| `nvme_read` ≥250 µs (`late`) | **12.0%** | **0.67%** (`6,272 / 932,156`) | **18× cleaner raw read tail** |
| `nvme_data` mean | 76.7–80.5 µs | **64.6–66.4 µs** | 0 late handoffs |
| `nvme_descriptor` mean | 55.0–61.2 µs | **69.6–71.4 µs** | 0 late handoffs |
| `nvme_flush` mean | 9.4–10.7 µs | **10.8–12.4 µs** | 0 late handoffs |

### Key Operational Findings on C3 Titanium NVMe
- **Sustained 240 s soak (`3,840,000` live mTLS ops):** Passed **240/240 consecutive 1-second windows** with **GET p99 = 91.3 µs** (worst 1-second window p99 = `209.9 µs`), **576,000 durable SETs**, **36,000 timed `100 ms` TTL writes**, **0 premature expiry errors** (confirming the M9.2 `monotonic_wall_ms()` fix), **0 mTLS write-retry stalls** (confirming the M9.3 `NativeTls` fix), and full 58,000-key + PTTL cold recovery after `SIGKILL`.
- **Queue scaling on 8-vCPU C3 instances:** `c3-standard-8-lssd` exposes `queue_count = 3` (1 admin + **2 I/O queues**) per Titanium NVMe controller. Four-shard deployments on C3 either stripe across both Local SSDs via `--nvme-set` (2 shards/controller) or use `c3-standard-22-lssd` and larger instances.
- **Virtual NVMe 5-second stall attribution:** During an unpaced write-only load when both Titanium SSDs were bound to `uio_pci_generic` simultaneously, SPDK observed a `5.000 s` controller I/O stall and a 256-entry CQ phase wrap (`cpl does not map to outstanding cmd`). `--nvme-poll-stats` proved the stall was 94%+ inside the virtual NVMe controller (`slow_submit_ns = 2.8 µs`, `slow_final_poll_ns = 0.6 µs`, `slow_outside_ns = 4.69 s` across `7.03M` polls), and cold `--read-only` recovery verified **100% of committed keys with zero corruption**.

## 3. M13 Live Multi-Million-Record `--word-index` Scale & Cold Recovery

Measured on stock `towerd --reactor --ring --word-index` over a full 375 GiB C3 Titanium Local NVMe SSD (`0000:00:04.0`, 2 shards, mixed `96 B` / `512 B` / `4 KiB` values, 16-key same-shard `MSET` load + `50,000` live overwrites + abrupt `SIGKILL` + UIO controller reset + `--read-only --word-index` cold recovery):

| Live Keys | Load Throughput | Live `pages_written` | Process `VmRSS` | `--replay-depth 1` Ready | `--replay-depth 8` Ready | Cold Pages Read | Cold Writes | Verified Sample |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **500,000** | 112,989 keys/s (4.43 s) | 92,569 (~379 MiB) | **20.1 MiB** | 3.351 s | **3.292 s** | 113,215 | **0** | 28,000/28,000 |
| **2,000,000** | 102,650 keys/s (19.48 s) | 316,175 (~1.29 GiB) | **36.4 MiB** | 4.316 s | **4.221 s** | 248,131 | **0** | 28,000/28,000 |

Scaling from 500,000 to 2,000,000 live keys added only **16.3 MiB of total RSS** (**11.4 bytes/key** incremental memory including 25% hash-table headroom), confirming the 8-byte `--word-index` scaling path on live NVMe.

## 4. Linux Raft Cluster & Security Verification

Built and verified on Ubuntu 24.04 (`GCC 13.3`, `-DTOWER_SPDK=ON -DTOWER_RAFT=ON -DTOWER_ARCHIVE_TESTS=OFF`):
- `engine_tests`, `async_mget_tests`, `read_path_tests`, `reactor_tests`, `crash_tests`, `ring_churn` — all passed.
- `tests/cluster.py ./build/tower_cluster` — passed (quorum commit, partition migration, leader replacement, snapshot catch-up, second failover, minority write refusal, full restart, `TOWER.SLOT`, and replicated `TOWER.SWEEP` expiry cleanup on circular-log shards).
- `TOWER_PASSWORD` constant-time `AUTH` on `tower_cluster` — verified (`-NOAUTH` before auth, `-WRONGPASS` on bad password, `+OK` + `ROLE` on valid password).
- `tests/native_tls.py` (including `--sparse-verifier`) and `tests/ops.py` — all passed.
