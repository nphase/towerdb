# Partitioned Multi-Group Replication (M13–M14)

## Overview

`tower_cluster` ([src/cluster.cpp](../src/cluster.cpp), [src/consensus.c](../src/consensus.c), [src/cluster_topology.hpp](../src/cluster_topology.hpp)) supports **multi-group partitioned Raft replication** hosting up to 64 independent 3-voter `libraft 0.22` consensus groups per node over a shared `libuv` loop, with a single client listener port per node (`base + 10 + id`).

Default `--groups 1 --lease-ms 0` preserves backward compatibility with the original single-group fault harness ([tests/cluster.py](../tests/cluster.py)).

## Implemented Capabilities

### 1. Multi-Group Partitioning & Redis `-MOVED` Routing
- All 65,536 virtual partitions (`slot = hash_key(key) >> 48`, inspected via `TOWER.SLOT <key>`) are assigned in contiguous ranges across `--groups G` independent Raft consensus groups (`TOWER_CLUSTER_GROUPS`).
- Each consensus group owns its own `struct ConsensusGroup` handle (`src/consensus.c`), persistent Raft directory (`<dir>/g<g>`), Raft peer port block (`base + g * 16 + 1..3`), and two circular-log `Engine::Format::ring` shards (`TOWER_CLUSTER_KEYS`, `TOWER_CLUSTER_PAGES`).
- Multi-group nodes emit standard Redis Cluster **`-MOVED <slot> <leader_ip>:<leader_client_port>`** redirects when a client contacts a non-leader voter (falling back to `-TRYAGAIN` during an active election), and serve `CLUSTER SLOTS`, `TOWER.TOPOLOGY`, `TOWER.ROLES`, `TOWER.GROUP <key>`, and `INFO`.

### 2. Zero-Log-Growth Leader-Lease & `ReadIndex` (`raft_barrier`) Reads
- Enable via `--lease-ms MS` (or `TOWER_CLUSTER_LEASE_MS`), bounded strictly below `libraft`'s `1000 ms` election timeout (e.g., `250–400 ms`).
- Read-only keyed commands (`GET`, `MGET`, `EXISTS`, `PTTL`, `TTL`, `TOWER.SLOT`, `TOWER.OWNER`, `TOWER.GROUP`) on the group leader check the monotonic `LeaderLease` anchored on `monotonic_wall_ms()`:
  - **Active lease:** served directly from the local leader `Engine` with **0 Raft log appends** (`lease_reads`).
  - **Expired/cold lease:** invokes `consensus_barrier()` (`raft_barrier`, linearizable quorum confirmation) once, renews the lease on the current term, and executes the read (`barrier_reads`).
- Leadership loss, failed quorum proposals, or term changes immediately revoke the lease.

### 3. Online 3-Phase Cross-Group Slot Rebalancing & `towerctl rebalance`
- **Phase 1 (`TOWER.FENCE <slot> <dst_group> <new_epoch>`):** Replicated on the source group; fences new mutations to `<slot>` (`-TRYAGAIN slot migrating`) and returns a checksummed `SlotTransfer` (`TWRXFER1`) bulk payload containing all live, non-expired records in `<slot>`.
- **Phase 2 (`TOWER.IMPORT <payload>`):** Replicated on `<dst_group>`; verifies the `hash_key` checksum and slot membership, batch-inserts live records, updates `slot_group[slot] = dst_group`, and advances `topology_epoch`.
- **Phase 3 (`TOWER.COMMIT_MOVE <slot> <src_group> <dst_group> <new_epoch>`):** Explicitly routed to `<src_group>`; tombstones migrated records on `<src_group>`, clears the fence, and advances `topology_epoch` so stale clients immediately receive `-MOVED` to `<dst_group>`'s leader. Remaining groups synchronize via `TOWER.TOPOLOGY_SYNC`.
- **Automated CLI orchestrator (`towerctl rebalance`, [src/rebalance.hpp](../src/rebalance.hpp), [tools/ctl.cpp](../tools/ctl.cpp)):** Discovers live topology and per-group leaders via `TOWER.TOPOLOGY` + `CLUSTER SLOTS`, validates `SlotTransfer::decode` checksums client-side, follows `-MOVED` redirects and retries `-TRYAGAIN`, and executes all four phases (`FENCE` → `IMPORT` → `COMMIT_MOVE` → `TOPOLOGY_SYNC`) over plain TCP or TLS 1.3 mTLS + `AUTH`:
  ```sh
  ./build/towerctl rebalance [--tls CA CERT KEY] [--password PASS] (--key KEY | --slot SLOT) HOST PORT DST_GROUP
  ```
- `TWRRAFT2` snapshots persist the full 65,536-slot topology map, epoch, and fenced slot set across restarts and lagging-follower catch-up.

### 4. Storage (File & SPDK NVMe), Security & Membership Lifecycle
- **First-class SPDK NVMe backend (M14):** Built with `-DTOWER_SPDK=ON -DTOWER_RAFT=ON`, `tower_cluster` accepts `--nvme-pcie TR`, `--nvme-tcp TR`, or `--nvme-set MAP` alongside `--shards-per-group 1|2` (default `1` for NVMe targets to fit constrained controller I/O queue budgets such as GCE C3 Titanium's 2 I/O queues/SSD; default `2` for file targets). Each shard retains its dedicated SPDK `Device` slice (`Shard::external_device`) across `Shard::reset()` and Raft snapshot restores, servicing `nvme_admin->service()` inside the event loop and reporting `storage_backend:nvme|file`, `shards_per_group`, `storage_pages_read`, `storage_pages_written`, `cache_page_hits`, and `cache_page_misses` in `INFO`.
- **Persistent file storage:** Without an NVMe flag, each group stores its circular-log shards in `<group_dir>/shard_0.db` (and `shard_1.db` when `--shards-per-group 2`), supporting `--direct` (`O_DIRECT`), `--word-index` (8-byte word-packed index), and `--cache-mib` per-shard page caching.
- **Client & inter-voter TLS 1.3 mTLS:** Client connections reuse [src/native_tls.hpp](../src/native_tls.hpp) (`TOWER_SERVER_PEM` / `TOWER_CLIENT_CA` + `TOWER_PASSWORD`). Inter-voter Raft RPCs are wrapped in TLS 1.3 mutual TLS via [src/peer_tls.hpp](../src/peer_tls.hpp) (`TOWER_PEER_PEM` / `TOWER_PEER_CA`) using a transparent `raft_uv_transport` address-override bridge in [src/consensus.c](../src/consensus.c), keeping canonical public voter addresses in the Raft configuration while rejecting plaintext or untrusted peers (`peer_tls_rejected`).
- **Membership:** Exposes `TOWER.CLUSTER VOTERS [group_id]`, `TOWER.CLUSTER ADD-VOTER <group_id> <voter_id> <ip:port>`, and `TOWER.CLUSTER REMOVE-VOTER <group_id> <voter_id>` backed by `raft_add` / `raft_assign` / `raft_remove`.

## Verification

- **Platform-independent unit test:** [tests/cluster_topology.cpp](../tests/cluster_topology.cpp) (`cluster_topology_tests`, covering slot/topology codecs and `rebalance.hpp` RESP/`-MOVED`/`CLUSTER SLOTS` parsers; verified on macOS and Linux under Release and ASan+UBSan).
- **Linux single-group compatibility:** [tests/cluster.py](../tests/cluster.py) (`raft`).
- **Linux multi-group + client/peer mTLS + `towerctl rebalance` integration:** [tests/cluster_multigroup.py](../tests/cluster_multigroup.py) (`raft_multigroup`) — verified under Release, ASan+UBSan, and SPDK+Raft builds across 4-group plain TCP and 2-group `--shards-per-group 1` TLS 1.3 mTLS: leader election, `-MOVED` redirects, zero-log-growth lease + `raft_barrier` reads, plain and peer-mTLS `SIGKILL` failover + catch-up, manual and `towerctl rebalance` online cross-group slot migrations (plain TCP and TLS 1.3 mTLS + `AUTH`), persistent `<group_dir>/shard_*.db` + `--word-index` + `--cache-mib`, and plaintext peer rejection.
- **Three-host GCE N2 file benchmark ([m12-qualification.md](m12-qualification.md)):** Across 3 compact-collocated `n2-standard-4` voters + 1 client with 4 Raft groups and client + peer TLS 1.3 mTLS: leader-lease `GET` **p99 = 70.4 µs** (`p50 = 53.7 µs`), 3-voter fsync'd `SET` **p50 = 2.36 ms**, online cross-group rebalance **280.0 ms**, and live leader `SIGKILL` failover **893.9 ms**.
- **Three-host GCE C3 Titanium SPDK NVMe benchmark (M14, [m12-qualification.md](m12-qualification.md)):** Across 3 compact-collocated `c3-standard-4-lssd` voters (375 GiB Titanium Local NVMe SSDs bound to `uio_pci_generic`, `--groups 2 --shards-per-group 1 --nvme-pcie "trtype:PCIe traddr:0000:00:04.0" --word-index --cache-mib 64`) + 1 `c3-standard-4` client over end-to-end client + peer TLS 1.3 mTLS + `AUTH`: leader-lease `GET` **p50 = 63.6 µs**, **p99 = 78.5 µs**, **p99.9 = 101.8 µs** (`15,195 ops/s`), 3-host replicated SPDK NVMe `SET` **p50 = 2.26 ms** (`76` 4 KiB pages written identically on all 3 Titanium SSDs), live `towerctl rebalance` over mTLS + `AUTH` **213.9 ms** (1,000/1,000 keys verified intact), and clean dual-group leader `SIGKILL` failover (`{0: 1, 1: 3}`) with post-failover replicated NVMe writes and rebalanced key durability verified.

## Remaining Future Work
- Evolve from data-path Multi-Raft (which now runs natively over SPDK NVMe slices) to the recommended **Raft Group 0 + Unified Circular-Log Primary-Backup** production architecture below to eliminate `libraft` WAL double-write amplification and monolithic Raft snapshots at 100B-key scale.

---

## Production Clustering Architecture Recommendation

The M13 `tower_cluster` Multi-Raft prototype proves that **single-hop leader routing with monotonic leader leases** meets TowerDB's sub-250 µs read target (**70.4 µs** GET p99 across 3 hosts over mTLS) while delivering linearizable failover and atomic mutations. However, scaling to **100 billion live keys per node** on raw SPDK NVMe with mixed adtech durability tiers (`profiles`, `audiences`, `frequency_caps` in [roadmap.md](roadmap.md)) requires separating the **control plane** from the **data plane**.

### Architecture Evaluation

| Dimension | Aerospike (SC / AP) | Classic Dynamo Ring | Modern ScyllaDB (Tablets) | Multi-Raft (stock `libraft`) | Group-0 Raft + Unified Primary-Backup (Recommended) | Redis Cluster |
|---|---|---|---|---|---|---|
| **Control Plane** | Paxos membership | Gossip (eventual) | Raft Group 0 | Per-group Raft (+ optional Group 0) | **Raft Group 0** | Gossip |
| **Partitioning** | 4,096 fixed partitions | Vnodes on token ring | Dynamic Tablets → `(node, core)` | Hash slots → Raft groups | **Fixed slots/tablets → `(node, core)`** | 16,384 CRC16 slots |
| **Read Hops (Strong)** | 0 extra (Master + regime/lease) | 1 extra (Quorum $R=2$ + digests) | 1 extra (Quorum) or 0 (Raft-tablet lease) | 0 extra (Leader lease) | **0 extra (Primary lease)** | N/A (async/eventual) |
| **Write Hops (Strong)** | 1 extra (Master → Proles) | 1 extra (Coord → $W$ replicas) | 1 extra | 1 extra (Leader → Followers) | **1 extra (Primary → Replicas)** | 0 extra (async) |
| **NVMe Write Amp** | Low (1×) — direct engine log | High — LSM + hints + repair | Medium-High — LSM + repair | High (2×+) — Raft WAL + Engine log + snapshots | **Low (1×)** — circular log *is* the repl log | Low (1×) |
| **Atomic `INCR` / `SET NX`** | 1 write RTT (Master serializes) | 4 RTTs (Paxos LWT) | 4 RTTs (LWT) / 1 RTT (Raft table) | 1 write RTT | **1 write RTT** | Fast, unsafe on failover |
| **Per-Namespace AP / SC** | Native (AP vs SC) | Native (`CL=ONE` vs `QUORUM`) | Native | Awkward (Raft forces quorum) | **Native** (sync-disk, sync-mem, async per NS) | Async only |
| **Leader Failover Stall** | ~1–2 s | ~0 ms (leaderless) | ~0 ms (Dynamo) / ~1 s (Raft) | ~300–1000 ms (894 ms measured) | **~300–1000 ms** (Group-0 epoch bump) | Seconds |
| **Rebuild / Rebalance** | Parallel partition migrations | Heavy ring streaming + Merkle repair | Surgical per-shard tablet streaming | Raft snapshot + log catchup (wall at 100B keys) | **Log-tail delta (short) + live stream (long)** | Key-by-key `MIGRATE` |
| **Redis Client Fit** | Custom smart client | Custom token-aware driver | Custom shard-aware driver | Good (`-MOVED` / `CLUSTER SLOTS`) | **Native (`-MOVED` / `CLUSTER SLOTS`)** | Native |

### Why Alternative Designs Fall Short for TowerDB

1. **Classic Dynamo Ring (Cassandra / Riak / legacy ScyllaDB):**
   - Quorum reads ($R=2$) add a cross-node RTT and slow-replica tail amplification, violating the `<250 µs` GET p99 budget unless degraded to `CL=ONE` (losing consistency).
   - Atomic frequency caps (`INCR`, `INCRLIMIT`, `SET NX`) require multi-RTT Paxos LWTs.
   - Anti-entropy Merkle repairs, distributed tombstones, and vnode range streaming are designed for sorted LSM trees, not an unsorted hash-indexed circular NVMe log.
2. **Pure Async Primary-Replica (Redis Cluster):**
   - Acceptable for `audiences`, but loses acknowledged writes on failover and permits split-brain—unacceptable for `frequency_caps`, attribution, and Aerospike SC parity.
3. **Data-Path Multi-Raft (`libraft` WAL per group) at 100B Keys:**
   - **Double-write NVMe wear:** Every mutation writes/fsyncs to `libraft`'s WAL and again to TowerDB's circular-log `Engine`, doubling NAND wear and write latency (contributing to the `2.36 ms` replicated `SET` p50).
   - **Snapshot wall:** Raft log truncation depends on full state-machine snapshots (`TWRRAFT2`), which cannot scale to 10–50 TB per node (100B live keys).
   - **Uniform quorum overhead:** Forces full fsync'd consensus on async/periodic namespaces (`audiences`, `profiles`).
   - **Runtime friction:** `libraft` runs on `libuv` TCP + filesystem I/O rather than pinned SPDK polling reactors.

### Recommended Target Design: Raft Group 0 + Unified Circular-Log Primary-Backup

Keep `libraft` as the correctness baseline and **demote Raft to the control plane (Group 0)**, pairing it with **epoch-fenced Primary-Backup replication built directly onto TowerDB's SPDK circular-log reactors** (the ScyllaDB Tablets + Aerospike SC / PacificA pattern):

1. **Control Plane — Single Raft Group 0 (`libraft`):**
   - Authoritative store for cluster membership, monotonic **topology epoch**, and partition placement: `partition_id → (epoch, primary (node, owner_core), replicas, isr_set)`.
   - Metadata is kilobytes with low mutation rate—zero hot-path I/O overhead and zero gossip split-brain.
2. **Partitioning — Declustered, Core-Affine Slots with Redis Cluster Compatibility:**
   - Map fixed fine-grained partitions directly to `(node, spdk_owner_core)` (like ScyllaDB Tablets), eliminating cross-core server forwarding on routed requests.
   - **Declustered placement:** Spread each 100B-key node's partitions across all peers in the cluster so node loss triggers parallel many-to-many rebuilds instead of saturating two replicas.
   - **Redis Cluster client compatibility:** Support standard **16,384 CRC16 slots** (in addition to or selectable alongside the current 65,536-slot `hash_key(key) >> 48` mapping in [src/cluster_topology.hpp](../src/cluster_topology.hpp)) so stock Redis Cluster SDKs route in 1 hop via `CLUSTER SLOTS` / `-MOVED` without a proxy.
3. **Data Plane — Unified SPDK Circular-Log Replication (1× NVMe Write):**
   - Eliminate the separate data-path Raft WAL: each partition Primary assigns a monotonic `(epoch, lsn)` directly in its circular-log publication batch and replicates packed mutation frames over native mTLS reactor sockets ([src/native_tls.hpp](../src/native_tls.hpp)) into replica SPDK engines.
   - **Per-namespace durability tiers:**
     - `durable` / SC (e.g., `frequency_caps`): Primary replicates to quorum/ISR replicas and waits for durable FUA/flush ack (or replica memory-ack + quorum durability policy) before replying. Single-RTT linearizable `SET NX` / `INCR` / `INCRLIMIT` with 1× NVMe wear.
     - `periodic` (e.g., `profiles`): Primary replicates synchronously to replica RAM (~100–200 µs write latency) while primary and replicas flush circular logs periodically.
     - `async` (e.g., `audiences`): Primary acks locally and streams asynchronously to replicas.
   - **Reads (`<100 µs` p99):** Retain the monotonic `LeaderLease` model anchored on Group 0's epoch/lease so Primary GETs execute locally with 0 inter-node hops. Group 0 fences isolated primaries by refusing lease renewal and waiting out the lease bound before advancing `epoch + 1`.
4. **Snapshot-Free Recovery & Online Rebalancing:**
   - **Short outage / rolling restart:** Reconnecting replicas present their last durable `(epoch, lsn)` per partition; the Primary streams only the recent tail from its circular log without a full scan.
   - **Long outage / new node / rebalance:** The Primary streams live, non-expired records for the partition directly from its index/circular log (generalizing `SlotTransfer`) while forwarding concurrent writes, then flips ownership atomically via a single Group 0 epoch update.

### Transition Path from the M13 Prototype
1. Keep the existing `tower_cluster` Multi-Raft harness (`tests/cluster.py`, `tests/cluster_multigroup.py`) as the linearizability & fault-injection reference.
2. Repurpose `libraft` ([src/consensus.c](../src/consensus.c)) into **Group 0** managing membership, epoch leases, and `(slot → node, owner_core, isr)` placement.
3. Add selectable 16,384 CRC16 Redis Cluster slot hashing to [src/cluster_topology.hpp](../src/cluster_topology.hpp).
4. Implement epoch-fenced `(epoch, lsn)` Primary-Backup batch replication directly inside the native SPDK reactor (`src/reactor.hpp` + `src/peer_tls.hpp`) with per-namespace `durable` / `periodic` / `async` ack boundaries and log-tail / live-stream catchup.
