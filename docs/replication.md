# Partitioned Multi-Group Replication (M13)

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

### 3. Online 3-Phase Cross-Group Slot Rebalancing
- **Phase 1 (`TOWER.FENCE <slot> <dst_group> <new_epoch>`):** Replicated on the source group; fences new mutations to `<slot>` (`-TRYAGAIN slot migrating`) and returns a checksummed `SlotTransfer` (`TWRXFER1`) bulk payload containing all live, non-expired records in `<slot>`.
- **Phase 2 (`TOWER.IMPORT <payload>`):** Replicated on `<dst_group>`; verifies the `hash_key` checksum and slot membership, batch-inserts live records, updates `slot_group[slot] = dst_group`, and advances `topology_epoch`.
- **Phase 3 (`TOWER.COMMIT_MOVE <slot> <src_group> <dst_group> <new_epoch>`):** Explicitly routed to `<src_group>`; tombstones migrated records on `<src_group>`, clears the fence, and advances `topology_epoch` so stale clients immediately receive `-MOVED` to `<dst_group>`'s leader. Remaining groups synchronize via `TOWER.TOPOLOGY_SYNC`.
- `TWRRAFT2` snapshots persist the full 65,536-slot topology map, epoch, and fenced slot set across restarts and lagging-follower catch-up.

### 4. Storage, Security & Membership Lifecycle
- **Persistent group storage:** Each group stores its circular-log shards in `<group_dir>/shard_0.db` and `<group_dir>/shard_1.db`, supporting `--direct` (`O_DIRECT`), `--word-index` (8-byte word-packed index), and `--cache-mib` per-shard page caching.
- **Client & inter-voter TLS 1.3 mTLS:** Client connections reuse [src/native_tls.hpp](../src/native_tls.hpp) (`TOWER_SERVER_PEM` / `TOWER_CLIENT_CA` + `TOWER_PASSWORD`). Inter-voter Raft RPCs are wrapped in TLS 1.3 mutual TLS via [src/peer_tls.hpp](../src/peer_tls.hpp) (`TOWER_PEER_PEM` / `TOWER_PEER_CA`) using a transparent `raft_uv_transport` address-override bridge in [src/consensus.c](../src/consensus.c), keeping canonical public voter addresses in the Raft configuration while rejecting plaintext or untrusted peers (`peer_tls_rejected`).
- **Membership:** Exposes `TOWER.CLUSTER VOTERS [group_id]`, `TOWER.CLUSTER ADD-VOTER <group_id> <voter_id> <ip:port>`, and `TOWER.CLUSTER REMOVE-VOTER <group_id> <voter_id>` backed by `raft_add` / `raft_assign` / `raft_remove`.

## Verification

- **Platform-independent unit test:** [tests/cluster_topology.cpp](../tests/cluster_topology.cpp) (`cluster_topology_tests`, verified on macOS and Linux under Release and ASan+UBSan).
- **Linux single-group compatibility:** [tests/cluster.py](../tests/cluster.py) (`raft`).
- **Linux multi-group + client/peer mTLS integration:** [tests/cluster_multigroup.py](../tests/cluster_multigroup.py) (`raft_multigroup`) — verified under both Release and Linux ASan+UBSan across 4 independent groups: leader election, `-MOVED` redirect following, zero-log-growth lease + `raft_barrier` reads, failover + catch-up, 3-phase online cross-group slot rebalancing + restart, persistent `<group_dir>/shard_*.db` + `--word-index` + `--cache-mib`, and end-to-end client + inter-voter TLS 1.3 mTLS (including plaintext peer rejection).
- **Three-host GCE live benchmark ([m12-qualification.md](m12-qualification.md)):** Across 3 compact-collocated `n2-standard-4` voters + 1 client with 4 Raft groups and end-to-end client + peer TLS 1.3 mTLS: leader-lease `GET` **p99 = 70.4 µs** (`p50 = 53.7 µs`), 3-voter fsync'd `SET` **p50 = 2.36 ms**, online cross-group rebalance **280.0 ms**, and live leader `SIGKILL` failover **893.9 ms**.

## Remaining Future Work
- Bind each consensus group directly to an SPDK reactor owner / NVMe slice for raw PCIe Raft log + Engine colocation.
