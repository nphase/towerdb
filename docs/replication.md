# Partitioned Multi-Group Replication Architecture (M13)

## Motivation

The existing `tower_cluster` prototype ([src/cluster.cpp](../src/cluster.cpp)) runs a single 3-voter `libraft` group replicating all 65,536 virtual partitions across every voter. While useful for election, snapshot, and network-isolation fault tests, it cannot scale storage capacity horizontally or deliver <250 µs reads (every `GET` currently appends to the Raft log).

M13 upgrades `tower_cluster` incrementally and defines the target multi-group architecture required for production HA and >100B-key horizontal scaling.

## Incremental Upgrades Completed in `src/cluster.cpp`

1. **Circular-log shards & configurable capacity:** Replaced hardcoded two-bank 8,192-key shards with `Engine::Format::ring`, `enable_expiry_budget(8)`, and runtime sizing via `TOWER_CLUSTER_KEYS` and `TOWER_CLUSTER_PAGES`.
2. **Deterministic replicated expiry:** Switched leader timestamps to `monotonic_wall_ms()` (immune to NTP wall jumps), added `TOWER.SWEEP [budget]` so expiry sweeps execute identically across all voters using the replicated leader timestamp, and pruned expired keys during `TOWER.MOVE`.
3. **Optional client authentication:** Added constant-time `AUTH` enforcement when `TOWER_PASSWORD` is configured, plus `TOWER.SLOT key` inspection.

## Target Multi-Group Architecture

### 1. Partition-to-Group Mapping
- Keep the existing 65,536 virtual partitions (`hash_key(key) >> 48`, compatible with `TOWER.SLOT`).
- Assign disjoint partition sets to $G$ independent 3-voter Raft consensus groups (e.g., 64–256 groups across a cluster of NVMe nodes).
- Each consensus group binds exclusively to one SPDK reactor owner and its dedicated circular-log slice, preserving single-owner lock-free execution on the hot path.
- Maintain a versioned, quorum-replicated **cluster topology epoch** (`epoch`, `slot -> group_id`, `group_id -> [voter endpoints]`). Clients receiving a stale-route request get `-MOVED <slot> <ip>:<port>` (standard Redis Cluster semantics).

### 2. Sub-250 µs Read Path (Leader Leases & ReadIndex)
- **Writes (`SET`, `DEL`, `MSETNX`, `INCR`, `TOWER.SWEEP`):** Replicate through the partition's Raft group; acknowledge after quorum commit + local NVMe durable barrier (or configurable `quorum-memory` for lowest write latency across independent failure domains).
- **Reads (`GET`, `MGET`, `PTTL`):** Eliminate Raft log appends on reads via **monotonic leader leases** (bounded by election timeout minus max clock-drift margin) with `ReadIndex` fallback on lease expiry. Combined with per-owner page caching, local leader reads match standalone `towerd` latency (~110 µs remote mTLS p99).

### 3. Online Partition Rebalancing
- Replace synchronous `TOWER.MOVE` (which stalls the group during large copies) with a three-phase background transfer:
  1. **Stream snapshot:** Source group streams committed circular-log records for partition $P$ to destination group at bounded I/O rate.
  2. **Delta catch-up:** Forward concurrent writes for $P$ until lag drops below threshold.
  3. **Atomic cutover:** Fence $P$ for one Raft round, bump topology epoch, emit `-MOVED` to stale clients, and asynchronously tombstone $P$ on the source group.

### 4. Security & Membership Lifecycle
- **Transport:** Reuse [src/native_tls.hpp](../src/native_tls.hpp) TLS 1.3 mutual TLS for both client listeners and inter-voter Raft channels (`TOWER_PEER_PEM`, `TOWER_PEER_CA`).
- **Membership:** Expose `TOWER.CLUSTER ADD-VOTER` / `REMOVE-VOTER` backed by joint-consensus configuration changes, replacing the fixed 3-node `tower.identity` file.
