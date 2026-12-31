# M9–M21 Cloud NVMe Qualification & Scale Summary

This note records the live two-host and three-host Google Cloud SPDK PCIe qualification runs completed across **N2 Local NVMe** (`n2-standard-16` + `n2-standard-8`, compact placement, `us-central1-a`) and **C3 Titanium Local NVMe** (`c3-standard-8-lssd`, `c3-standard-22-lssd`, and 3× `c3-standard-4-lssd` SPDK Raft voters, compact placement, `us-central1-a`), alongside the M9–M14 core integrity, modularization, and Raft cluster verification runs.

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

| Live Keys | Machine / Shards | Load Throughput | Process `VmRSS` (Total B/key) | `--replay-depth 1` Ready | `--replay-depth 8` Ready | Cold Pages Read | Cold Writes | Verified Sample |
|---:|---|---:|---:|---:|---:|---:|---:|---|
| **500,000** | `c3-standard-8-lssd` (2) | 112,989 keys/s (4.43 s) | **20.1 MiB** (42.2 B/key) | 3.351 s | **3.292 s** | 113,215 | **0** | 28,000/28,000 |
| **2,000,000** | `c3-standard-8-lssd` (2) | 102,650 keys/s (19.48 s) | **36.4 MiB** (19.1 B/key) | 4.316 s | **4.221 s** | 248,131 | **0** | 28,000/28,000 |
| **12,000,000** | `c3-standard-22-lssd` (2) | 97,053 keys/s (123.64 s) | **143.8 MiB (12.57 B/key)** | 9.246 s | **8.595 s** | 985,379 (~4.04 GB) | **0** | 40,000/40,000 |

At **12,000,000 live keys**, total process `VmRSS` (including `towerd`, SPDK, OpenSSL, and 25% hash-table headroom) sits at **12.57 bytes/key** — comfortably under the ≤16 B/key memory budget — and `--replay-depth 8` recovers all 12M keys (~4.04 GB) from cold Titanium NVMe in **8.595 s** (~470 MB/s) with **0 cold writes**. (Note: `c3-standard-22-lssd` also exposes `queue_count = 3` — 1 admin + 2 I/O queues — on each of its four Titanium Local NVMe controllers.)

## 4. Three-Host Multi-Group Raft + Client & Peer TLS 1.3 mTLS Benchmark

Measured across **4 compact-collocated `n2-standard-4` GCE VMs** (`10.79.0.11..13` voters + `10.79.0.14` client, `us-central1-a`) running `tower_cluster --groups 4 --lease-ms 300 --word-index --cache-mib 16` with **both client TLS 1.3 mTLS (`TOWER_SERVER_PEM` / `TOWER_CLIENT_CA`) and inter-voter peer TLS 1.3 mTLS (`TOWER_PEER_PEM` / `TOWER_PEER_CA`)** plus persistent `<group_dir>/shard_*.db` storage:

| Metric | Measured (3 Separate GCE Hosts, End-to-End TLS 1.3 mTLS) |
|---|---|
| Leader-lease `GET` latency (4,000 cross-host reads, 4 groups) | **p50 = 53.7 µs**, **p99 = 70.4 µs**, **p99.9 = 92.3 µs** (`4,933` lease hits) |
| Replicated 3-voter fsync'd `SET` latency (1,000 writes, `pd-balanced`) | **p50 = 2.36 ms**, **p99 = 18.12 ms** (`1,000` `-MOVED` redirects followed) |
| Online 3-phase cross-group slot rebalance (`FENCE` → `IMPORT` → `COMMIT_MOVE`) | **280.0 ms** across 3 live hosts |
| Live leader `SIGKILL` failover (`towerdb-ha-2` killed; 4 groups re-elected + write verified) | **893.9 ms** |
| Inter-voter Peer TLS 1.3 mTLS enforcement | Active (`in=4`, `out=5`), plaintext probe to Raft port rejected (`peer_tls_rejected=4`) |

## 5. M14 Three-Host SPDK Titanium NVMe Multi-Group Raft + `towerctl rebalance` Benchmark

Measured across **4 compact-collocated GCE C3 VMs** (`10.80.0.11..13` voters as `c3-standard-4-lssd`, each with 1× 375 GiB Google Titanium Local NVMe SSD at `0000:00:04.0` bound to `uio_pci_generic` + `4 GiB` 2 MiB hugepages; `10.80.0.14` client as `c3-standard-4`, `us-central1-a`) running `tower_cluster --groups 2 --shards-per-group 1 --nvme-pcie "trtype:PCIe traddr:0000:00:04.0" --lease-ms 300 --word-index --cache-mib 64` with **both client TLS 1.3 mTLS + `AUTH` and inter-voter peer TLS 1.3 mTLS**:

| Metric | Measured (3 Separate GCE C3 Hosts, SPDK Titanium NVMe + End-to-End TLS 1.3 mTLS) |
|---|---|
| Storage backend verified across all 3 voters | `storage_backend:nvme`, `shards_per_group:1`, `word_index:1`, **`76` 4 KiB pages written identically** to each Titanium NVMe SSD (`0` cache misses after warm load) |
| Leader-lease `GET` latency (4,000 cross-host mTLS reads, 2 groups) | **p50 = 63.6 µs**, **p95 = 74.1 µs**, **p99 = 78.5 µs**, **p99.9 = 101.8 µs** (**15,195 ops/s** single-threaded) |
| Replicated 3-host SPDK NVMe `SET` latency (1,000 writes, 128 B values) | **p50 = 2.26 ms**, **p95 = 3.32 ms**, **p99 = 15.80 ms** (`377.2 ops/s` single-threaded sync) |
| Automated `towerctl rebalance` over TLS 1.3 mTLS + `AUTH` (slot `24047`, `g0 → g1`) | **213.9 ms** (`217.5 ms` process wall; all `1,000/1,000` keys verified intact post-rebalance) |
| Live dual-group leader `SIGKILL` failover (`towerdb-m14-2` killed, leader of both `g0` & `g1`) | Both groups re-elected across survivors (`{0: 1, 1: 3}`) + post-failover replicated NVMe `SET`/`GET` on both groups + pre-crash rebalanced key verified intact (`130.1 ms` post-connect) |

**Real-hardware bug caught & fixed during M14 live failover:** The initial live `SIGKILL` failover of `towerdb-m14-2` exposed a `pollfd` index-shift and out-of-bounds bug in `PeerTlsBridge::run()` (`src/peer_tls.hpp`) where erasing a dead peer's tunnel shifted subsequent healthy tunnels onto the dead peer's `POLLERR` `revents`, stalling Group 1's election. Separating the polled `pfds` cursor from the mutable `tunnels` cursor resolved the stall immediately, and a peer-mTLS `SIGKILL` failover regression test was added to `tests/cluster_multigroup.py`.

## 6. M15 Three-Host SPDK Titanium NVMe `tower_pb` Benchmark (Group 0 + Unified Primary-Backup vs M14 Multi-Raft)

Measured on the exact same 4-VM collocated GCE C3 Titanium NVMe topology (3× `c3-standard-4-lssd` with 375 GiB Titanium Local NVMe SSDs at `0000:00:04.0` bound to `uio_pci_generic` + `4 GiB` hugepages; 1× `c3-standard-4` client, `us-central1-a`) running `tower_pb --partitions 2 --slot-scheme crc16 --nvme-pcie "trtype:PCIe traddr:0000:00:04.0" --lease-ms 300 --word-index --cache-mib 64 --config namespaces.toml` with **end-to-end client + peer TLS 1.3 mTLS + `AUTH`**:

| Metric | M14 `tower_cluster` (Multi-Raft) | M15 `tower_pb` (Group 0 + Primary-Backup) | Gain |
|---|---:|---:|---|
| `durable` `SET` p50 / p99 (`1,000 × 128 B`, `frequency_caps`) | 2,259.2 µs / 15,802.3 µs | **371.2 µs / 431.6 µs** | **6.1× faster p50, 36.6× tighter p99** |
| `durable` `SET` throughput (single-threaded sync) | 377.2 ops/s | **2,492.6 ops/s** | **6.6× higher** |
| `periodic` `SET` p50 / p99 (`profiles`, replica-RAM ack) | N/A | **119.3 µs / 264.9 µs** (**8,010.5 ops/s**) | **84 pages / 14–16 barriers** |
| `async` `SET` p50 / p99 (`audiences`, 0-wait ack) | N/A | **71.5 µs / 153.1 µs** (**13,179.5 ops/s**) | **85–88 pages / 10–12 barriers** |
| Leader-lease `GET` p50 / p99 / p99.9 (`4,000` mTLS reads) | 63.6 µs / 78.5 µs / 101.8 µs | **69.9 µs / 82.1 µs / 89.6 µs** | Comparable (`14,311 ops/s`) |
| Online rebalance (live streaming + `-MOVED` + integrity) | 213.9 ms (1 key) | **17.9 ms** (**500 keys**) | **11.9× faster** (`live_exports=1`, `live_imports=1`) |
| `SIGKILL` failover + post-failover NVMe write | 130.1 ms post-connect | **289.0 ms** (incl. lease expiry + `G0.FAILOVER`) | Both partitions + M16 ops verified |

Exact 1× circular-log write amplification on real Titanium NVMe was confirmed via `INFO`: `frequency_caps` produced **exactly `2,000` 4 KiB pages and `2,000` sync barriers identically on all 3 SSDs** (1 data + 1 descriptor page per durable commit, zero separate Raft WAL), while `profiles` (`84` pages / `14–16` barriers) and `audiences` (`85–88` pages / `10–12` barriers) batched ~12× fewer pages and >125× fewer flushes. M16 primitives (`INCRLIMIT`, `GETMETA`, `CAS`, `TOUCHTTL`) were verified live on the same 3-host cluster.

## 7. M20 Four-Host GCE C3 Titanium NVMe Qualification (Unified `towerd --cluster-mode`)

Measured across **4 compact-collocated GCE C3 VMs** (`project=towerdb-517911`, `towerdb-m20-compact`, `us-central1-a`: 3× `c3-standard-4-lssd` Titanium Local NVMe hosts `n1..n3` at `10.128.0.31..33` + 1× `c3-standard-4` data-only host `n4`) running unified `towerd --cluster-mode --direct --durability durable` with **3-voter `libraft 0.22.0` Group 0** and **inter-VM TLS 1.3 mTLS** (`repl_transport_tls=1`), built on Ubuntu 24.04 (`GCC 13.3.0`, `libuv 1.48.0`, `-DCMAKE_BUILD_TYPE=Release -DTOWER_RAFT=ON`, 0 warnings / 0 errors; `consensus_close()` compiles cleanly against `libraft 0.22.0`).

### Single-Host Linux CTest Suite (`n1`, `c3-standard-4-lssd`)
- **11/11 passed** (10/11 on first run; `chaos_linearizability` hit a 12 s startup timeout flake once and passed in `17.60 s` on immediate re-run): `cluster_topology` (0.01 s), `primary_backup` (0.47 s), `pb_cluster` (7.01 s), `reactor_repl` (0.01 s), `repl_transport_test` (0.05 s), `fuzz_smoke` (0.37 s), `towerd_repl` (1.74 s), `towerd_cluster` with `redis-py` (5.94 s), `graceful_handoff` (2.24 s), `ops_ctl` (1.87 s), and `chaos_linearizability` (17.60 s).

### Live Four-Host C3 Titanium NVMe Measurements

| Check | Measured Result |
|---|---|
| 1,000 durable `SET`s (stock `redis-py` `RedisCluster` from `n4`) | **p50 = 1.543 ms**, **p95 = 1.667 ms**, **p99 = 2.594 ms** (min `1.123 ms`, max `3.576 ms`) |
| 2,000 leader-lease `GET`s (stock `redis-py` `RedisCluster` from `n4`) | **p50 = 0.243 ms**, **p95 = 0.285 ms**, **p99 = 0.304 ms** (min `0.120 ms`, max `0.353 ms`) |
| Cross-host AdTech primitives (`INCRLIMIT`, `GETMETA`, `CAS`, `TOUCHTTL`) | **PASS** across all 3 NVMe hosts (`10.128.0.31`, `10.128.0.32`, `10.128.0.33`) |
| 4th data-only node (`n4`, `--repl-node-id 4`) auto-join & `TWRLIVE1` bootstrap | Auto-joined mTLS mesh (`4/4 alive`); `towerctl cluster add-replica 0 4` → `OK`; automatic `TWRLIVE1` streamed **`376` keys** (`towerdb_repl_lsn=393` matching `n1`/`n2`) + `G0.JOIN_ISR` (`isr=[4,1,3,2]`); `towerctl cluster status` confirmed `4/4 alive`, `crc16_16384` |
| Prometheus exporter (`tools/metrics_exporter.py --once`) | **PASS** across all 4 hosts (`towerdb_up=1` on `n1,n2,n4`, `0` on `n3`; `towerdb_cluster_state=1`; `towerdb_repl_lsn=393`; `towerdb_keys_total=1137` on `n1,n2`, `376` on `n4`) |
| Graceful `SIGTERM` primary handoff & `libraft` teardown (`n2`) | Clean exit in **54 ms** with empty stderr (`consensus_close()` clean on `libraft 0.22`) |

### Multi-Host Findings & Open Follow-Up
- **Fixed during qualification (`ce3c6b3`):** `towerd`'s client RESP listener was hardcoded to `INADDR_LOOPBACK` (`127.0.0.1`), blocking remote hosts and clients on `:6380`. Added `--bind` and bound `--repl-host` in multi-host `--cluster-mode`.
- **Fixed during qualification (`e3dfb1c`):** `ClusterCoordinator::run()` deadlocked `libraft` startup by blocking all 3 voters' worker threads in 1.2 s `forward_to_voter()` RPCs before a leader existed, starving `consensus_poll()`.
- **Open follow-up (`consensus_poll()` dedicated thread):** Under 4-node `libraft` load (`topology_epoch` `82 → 124`), synchronous `forward_to_voter()` RPCs on the `consensus_poll()` thread still caused periodic `TRYAGAIN Group 0 leader election in progress`, and `n3` exited silently (empty stderr). Consequently, `towerctl cluster rebalance 0 4` (`-MOVED` to `n4`) and `SIGKILL` autonomous failover + restart auto-catchup on `n3` were blocked/skipped before spend-cap teardown (~21 m total VM runtime). Moving `consensus_poll()` onto a dedicated thread off the blocking RPC thread is the tracked follow-up.
- **GCP teardown audit (`project=towerdb-517911`):** Deleted `towerdb-m20-n1..n4` and `towerdb-m20-compact`; `gcloud compute instances list`, `disks list`, and `resource-policies list` all returned `Listed 0 items.`.

## 8. M21 Four-Host GCE C3 Titanium NVMe Re-Verification (`84e39fc`, Dedicated `raft_thread_`)

Re-verified at `HEAD` = `84e39fc` after moving `libraft` Group 0 `consensus_poll()` onto a dedicated `raft_thread_` (`07f0494`) and landing M21 security, online backup/restore, and deployment features. Passed **100%** with 0 bugs/commits needed across ~8 m total VM runtime (`project=towerdb-517911`, `us-central1-a`, `towerdb-m21-compact` collocated placement: `n1..n3` as `c3-standard-4-lssd` with `/dev/nvme1n1` mounted at `/mnt/nvme` + `n4` as `c3-standard-4`, Ubuntu 24.04 LTS, GCC 13.3.0, `libraft 0.22.0`, `libuv 1.48.0`).

- **Build (`-DCMAKE_BUILD_TYPE=Release -DTOWER_RAFT=ON`):** Confirmed `TOWER_LEGACY_PROTOTYPES:BOOL=OFF`, `TOWER_RAFT:BOOL=ON`, **0 compiler warnings** for `towerd` and `towerctl` across all 4 VMs (~1 m 25 s–1 m 45 s).
- **M21 Linux CTest (`n4`, Ubuntu 24.04 / OpenSSL 3):** **4/4 passed (0 failed)** in `4.98 s` — `graceful_handoff` (`2.25 s`), `ops_ctl` (`1.87 s`), `security_backup` (`0.78 s`), and `deploy_validate` (`0.07 s`).

### Live Four-Host C3 Titanium NVMe Measurements (`O_DIRECT` + Inter-VM TLS 1.3 mTLS)

All 4 hosts verified `repl_transport_tls=1` and `repl_connected_peers=3`.

| Check | Measured Result |
|---|---|
| 300 durable writes via stock `redis.cluster.RedisCluster` (`n4` → `n1..n3`) | `ok=300/300`, **`tryagain=0`**, `errors=0`, `elapsed=0.475 s`, **p50 = `1.60 ms`**, **p99 = `3.01 ms`**, `READBACK=300/300` |
| 4th data-only node (`n4`, `node=4`) `add-replica` + `rebalance` | `towerctl cluster add-replica 10.128.0.35 6380 0 4` → `OK`, automatic `TWRLIVE1` bootstrap + `G0.JOIN_ISR` → `part 0 isr=[1,2,3,4]`; `towerctl cluster rebalance 10.128.0.35 6380 0 4` → `rebalance part=0 primary=4:0 epoch=6` in **`5 ms`**; `n1` returned `-MOVED 3077 10.128.0.38:6380`; `redis-py` `RedisCluster` read `101/101` existing p0 keys and direct `n4` read `101/101` existing + `20/20` newly written p0 keys |
| Online backup across GCE hosts (`n4` → `n1`) | `towerctl backup 10.128.0.35 6380 /tmp/n1.bak` → `backup ok frames=3 bytes=13447` in **`9 ms`** |
| Live multi-host `SIGKILL` autonomous failover (`part 2`, primary `n3`) | `pkill -9 -x towerd` on `n3` (no manual `G0.FAILOVER`) → `part 2` autonomously promoted `primary=1:1 epoch=6 isr=[1,2]` in **`2,148 ms` (`2.15 s`)**; wrote 50 post-kill durable keys to `part 2`; verified **`PRE_KILL_P2=97/97`** + **`POST_KILL_P2=50/50`** (**`147/147`**, 100% key survival) |
| `WatermarkFile` restart auto-catchup + ISR re-admission (`n3`) | Restarted `towerd` on `n3` → auto-caught up and re-admitted to `part 2 isr=[1,2,3]` in **`2,937 ms` (`2.94 s`)**; final `INFO replication` parity: `n1`, `n2`, `n3` all at exact **`keys=370`** (`reactor_0=121, reactor_1=102, reactor_2=147`; `n1` p2 `repl_last_lsn=147, repl_durable_lsn=147, repl_committed_lsn=147`), `n4` at `keys=121` (`reactor_0=121`) |

- **GCP teardown audit (`project=towerdb-517911`):** Deleted `towerdb-m21-n1..n4` and placement policy `towerdb-m21-compact` (`us-central1`); `gcloud compute instances list`, `disks list`, and `resource-policies list` all returned `Listed 0 items.`.

## 9. Linux Raft Cluster & Security Verification

Built and verified on Ubuntu 24.04 (`GCC 13.3`, `-DTOWER_SPDK=ON -DTOWER_RAFT=ON -DTOWER_ARCHIVE_TESTS=OFF`):
- `engine_tests`, `async_mget_tests`, `read_path_tests`, `reactor_tests`, `crash_tests`, `ring_churn`, `cluster_topology_tests` — all passed.
- `tests/cluster.py ./build/tower_cluster` — passed (quorum commit, partition migration, leader replacement, snapshot catch-up, second failover, minority write refusal, full restart, `TOWER.SLOT`, and replicated `TOWER.SWEEP` expiry cleanup on circular-log shards).
- `tests/cluster_multigroup.py ./build/tower_cluster ./build/towerctl` — passed (4-group plain TCP + `towerctl rebalance`, and 2-group `--shards-per-group 1` client + peer TLS 1.3 mTLS + `AUTH` + `towerctl rebalance --tls` + live peer-mTLS `SIGKILL` failover).
- `TOWER_PASSWORD` constant-time `AUTH` on `tower_cluster` — verified (`-NOAUTH` before auth, `-WRONGPASS` on bad password, `+OK` + `ROLE` on valid password).
- `tests/native_tls.py` (including `--sparse-verifier`) and `tests/ops.py` — all passed.
