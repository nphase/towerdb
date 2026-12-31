# Partitioned Multi-Group Replication & Group-0 Primary-Backup (M13–M15)

## Overview

TowerDB includes two complementary replication services sharing the same slot/topology codecs ([src/cluster_topology.hpp](../src/cluster_topology.hpp)), `libraft 0.22` consensus core ([src/consensus.c](../src/consensus.c)), native TLS 1.3 mTLS ([src/native_tls.hpp](../src/native_tls.hpp), [src/peer_tls.hpp](../src/peer_tls.hpp)), TOML namespace configuration ([src/namespace_config.hpp](../src/namespace_config.hpp)), and circular-log `Engine::Format::ring` storage:

1. **`tower_cluster` (M13–M14, [src/cluster.cpp](../src/cluster.cpp)):** Multi-group partitioned Raft hosting up to 64 independent 3-voter consensus groups per node over a shared `libuv` loop (`base + 10 + id`), serving as the linearizability & fault-injection baseline. Default `--groups 1 --lease-ms 0 --slot-scheme hash65536` preserves backward compatibility with [tests/cluster.py](../tests/cluster.py).
2. **`tower_pb` (M15, [src/pb_node.cpp](../src/pb_node.cpp), [src/group0.hpp](../src/group0.hpp), [src/primary_backup.hpp](../src/primary_backup.hpp)):** Control/data-plane separation pairing a single **Raft Group 0** metadata cluster with the **Unified Circular-Log Primary-Backup** replication engine (`tower::repl`, 1× storage write amplification, per-namespace `durable`/`periodic`/`async` tiers, bounded log-tail delta catchup, and snapshot-free `TWRLIVE1` live-record streaming).

## Implemented Capabilities

### 1. Multi-Group Partitioning, Selectable CRC16-16384 Slots & Redis `-MOVED` Routing
- **Selectable slot schemes ([src/cluster_topology.hpp](../src/cluster_topology.hpp)):** Both `tower_cluster` and `tower_pb` support `--slot-scheme hash65536|crc16`:
  - `SlotScheme::hash65536` (default in `tower_cluster`): 65,536 virtual partitions via `hash_key(key) >> 48`.
  - `SlotScheme::crc16_16384` (default in `Group0State`): standard Redis Cluster **16,384 CRC16-CCITT (XMODEM)** slots (poly `0x1021`, init `0x0000`, `crc16_xmodem(hash_tag(key)) & 16383`) with standard `{hash_tag}` extraction (first `{` and first `}` after it with a non-empty interior; empty `{}` hashes the full key) so stock Redis Cluster SDKs route in 1 hop.
- In `tower_cluster`, slots are assigned in contiguous ranges across `--groups G` independent Raft consensus groups (`TOWER_CLUSTER_GROUPS`), each owning its own `struct ConsensusGroup` handle (`src/consensus.c`), persistent Raft directory (`<dir>/g<g>`), Raft peer port block (`base + g * 16 + 1..3`), and circular-log `Engine::Format::ring` shards (`TOWER_CLUSTER_KEYS`, `TOWER_CLUSTER_PAGES`).
- Nodes emit standard Redis Cluster **`-MOVED <slot> <leader_ip>:<leader_client_port>`** redirects when a client contacts a non-leader/non-primary node (falling back to `-TRYAGAIN` during an active election), and serve `CLUSTER SLOTS`, `TOWER.TOPOLOGY`, `TOWER.ROLES`, `TOWER.SLOT <key>`, `TOWER.GROUP <key>`, and `INFO`. Both `tower_cluster` and `tower_pb` also accept `--config PATH` to load TOML namespace policies ([server.md](server.md#namespace-configuration---config)) and route M16 adtech commands (`INCRLIMIT`, `GETMETA`, `TOUCHTTL`, `CAS`).

### 2. Zero-Log-Growth Leader-Lease & `ReadIndex` (`raft_barrier`) Reads
- Enable via `--lease-ms MS` (or `TOWER_CLUSTER_LEASE_MS`), bounded strictly below `libraft`'s `1000 ms` election timeout (e.g., `250–400 ms`).
- Read-only keyed commands (`GET`, `MGET`, `EXISTS`, `PTTL`, `TTL`, `TOWER.SLOT`, `TOWER.OWNER`, `TOWER.GROUP`) on the group leader check the monotonic `LeaderLease` anchored on `monotonic_wall_ms()`:
  - **Active lease:** served directly from the local leader `Engine` with **0 Raft log appends** (`lease_reads`).
  - **Expired/cold lease:** invokes `consensus_barrier()` (`raft_barrier`, linearizable quorum confirmation) once, renews the lease on the current term, and executes the read (`barrier_reads`).
- Leadership loss, failed quorum proposals, or term changes immediately revoke the lease.

### 3. Online 3-Phase Cross-Group Slot Rebalancing & `towerctl rebalance`
- **Phase 1 (`TOWER.FENCE <slot> <dst_group> <new_epoch>`):** Replicated on the source group; fences new mutations to `<slot>` (`-TRYAGAIN slot migrating`) and returns a checksummed `SlotTransfer` bulk payload (`TWRXFER1` for `hash65536`; `TWRXFER2` with scheme tag for `crc16_16384`) containing all live, non-expired records in `<slot>`.
- **Phase 2 (`TOWER.IMPORT <payload>`):** Replicated on `<dst_group>`; verifies the `hash_key` checksum and slot membership, batch-inserts live records, updates `slot_group[slot] = dst_group`, and advances `topology_epoch`.
- **Phase 3 (`TOWER.COMMIT_MOVE <slot> <src_group> <dst_group> <new_epoch>`):** Explicitly routed to `<src_group>`; tombstones migrated records on `<src_group>`, clears the fence, and advances `topology_epoch` so stale clients immediately receive `-MOVED` to `<dst_group>`'s leader. Remaining groups synchronize via `TOWER.TOPOLOGY_SYNC`.
- **Automated CLI orchestrator (`towerctl rebalance`, [src/rebalance.hpp](../src/rebalance.hpp), [tools/ctl.cpp](../tools/ctl.cpp)):** Discovers live topology and per-group leaders via `TOWER.TOPOLOGY` + `CLUSTER SLOTS`, validates `SlotTransfer::decode` checksums client-side, follows `-MOVED` redirects and retries `-TRYAGAIN`, and executes all four phases (`FENCE` → `IMPORT` → `COMMIT_MOVE` → `TOPOLOGY_SYNC`) over plain TCP or TLS 1.3 mTLS + `AUTH`:
  ```sh
  ./build/towerctl rebalance [--tls CA CERT KEY] [--password PASS] (--key KEY | --slot SLOT) HOST PORT DST_GROUP
  ```
- `TWRRAFT2` snapshots persist the full topology map (`65,536` or `16,384` slots per `--slot-scheme`), epoch, and fenced slot set across restarts and lagging-follower catch-up.

### 4. Storage (File & SPDK NVMe), Security & Membership Lifecycle
- **First-class SPDK NVMe backend (M14):** Built with `-DTOWER_SPDK=ON -DTOWER_RAFT=ON`, `tower_cluster` accepts `--nvme-pcie TR`, `--nvme-tcp TR`, or `--nvme-set MAP` alongside `--shards-per-group 1|2` (default `1` for NVMe targets to fit constrained controller I/O queue budgets such as GCE C3 Titanium's 2 I/O queues/SSD; default `2` for file targets). Each shard retains its dedicated SPDK `Device` slice (`Shard::external_device`) across `Shard::reset()` and Raft snapshot restores, servicing `nvme_admin->service()` inside the event loop and reporting `storage_backend:nvme|file`, `shards_per_group`, `storage_pages_read`, `storage_pages_written`, `cache_page_hits`, and `cache_page_misses` in `INFO`.
- **Persistent file storage:** Without an NVMe flag, each group stores its circular-log shards in `<group_dir>/shard_0.db` (and `shard_1.db` when `--shards-per-group 2`), supporting `--direct` (`O_DIRECT`), `--word-index` (8-byte word-packed index), and `--cache-mib` per-shard page caching.
- **Client & inter-voter TLS 1.3 mTLS:** Client connections reuse [src/native_tls.hpp](../src/native_tls.hpp) (`TOWER_SERVER_PEM` / `TOWER_CLIENT_CA` + `TOWER_PASSWORD`). Inter-voter Raft RPCs are wrapped in TLS 1.3 mutual TLS via [src/peer_tls.hpp](../src/peer_tls.hpp) (`TOWER_PEER_PEM` / `TOWER_PEER_CA`) using a transparent `raft_uv_transport` address-override bridge in [src/consensus.c](../src/consensus.c), keeping canonical public voter addresses in the Raft configuration while rejecting plaintext or untrusted peers (`peer_tls_rejected`).
- **Membership:** Exposes `TOWER.CLUSTER VOTERS [group_id]`, `TOWER.CLUSTER ADD-VOTER <group_id> <voter_id> <ip:port>`, and `TOWER.CLUSTER REMOVE-VOTER <group_id> <voter_id>` backed by `raft_add` / `raft_assign` / `raft_remove`.

### 5. Raft Group 0 Control Plane (M15, [src/group0.hpp](../src/group0.hpp))
- `tower::cluster::Group0State` is a deterministic, platform-independent metadata state machine replicated by a single `libraft` Group 0 cluster, tracking:
  - **Membership (`NodeInfo`):** `node_id`, `host`, `client_port`, `repl_port`, `owner_cores`, `alive`, and `last_heartbeat_ms`.
  - **Namespace policies (`NamespacePolicyMeta`):** `name`, `DurabilityTier` (`durable` / `SC`, `periodic`, `async` / `AP`), `flush_interval_ms`, and `default_ttl_ms`.
  - **Partition placement (`PartitionPlacement`):** `partition_id`, monotonic per-partition `epoch`, `primary_node`, `owner_core`, `replicas` (primary first), `isr` (In-Sync Replicas subset), and `lease_until_ms`, with an exact slot↔partition bijection across `crc16_16384` or `hash65536`.
- **Declustered core-affine placement (`G0.INIT_PARTITIONS`):** Spreads primaries evenly across all alive nodes and each node's `owner_cores`, and spreads each primary's backups uniformly across all `(N - 1)` peers by minimizing `(pair_count[primary][peer], total_replicas[peer], cyclic_distance)` so single-node loss distributes rebuild traffic across the entire cluster.
- **Replicated `G0.*` commands (`Group0State::apply`):**
  - `G0.REGISTER <node_id> <host> <client_port> <repl_port> <owner_cores>`
  - `G0.HEARTBEAT <node_id>` (updates liveness and marks silent peers dead after `heartbeat_timeout_ms`)
  - `G0.CONFIGURE_NS <name> <durability> <flush_interval_ms> <default_ttl_ms>`
  - `G0.INIT_PARTITIONS <partition_count> <replication_factor> [CRC16_16384|HASH65536]`
  - `G0.SET_ISR <partition_id> <node_id_1> [node_id_2 ...]`
  - `G0.RENEW_LEASE <partition_id> <node_id> <expected_epoch> [lease_ms]` (returns new `lease_until_ms`)
  - `G0.PROMOTE` / `G0.FAILOVER <partition_id> [target_node_id] [FORCE]` (rejects failover while `now_ms < lease_until_ms` unless `FORCE`, requires target in `isr`, fences old primary out of `isr`, bumps `topology_epoch` and partition `epoch`)
  - `G0.REBALANCE <partition_id> <target_node> <target_owner_core> [FORCE]` (atomically hands off placement and bumps `epoch`)
  - `G0.TOPOLOGY` and `G0.CLUSTER_SLOTS` (standard RESP2 `CLUSTER SLOTS` array with `n<id>-c<core>` primary IDs)
- **Snapshots (`TWRG0_1`):** `snapshot()` / `restore(View)` emit deterministic binary snapshots sealed with `TWRG0_1` magic and a trailing 64-bit `hash_key` checksum; `restore()` is strongly exception-safe and validates all bounds and invariants before mutating state.

### 6. Unified Circular-Log Primary-Backup Engine & `tower_pb` Service (M15)
- **Core engine ([src/primary_backup.hpp](../src/primary_backup.hpp), `tower::repl`):** Built directly over TowerDB's circular-log `Engine::Format::ring` with **zero separate data-path WAL** (**1× storage write amplification** on primary and backups):
  - **`ReplBatch` wire codec (`TWRPB01`):** Deterministic binary frames carrying `ReplTier` (`durable`, `periodic`, `async`), `partition_id`, `(epoch, lsn)`, and `ReplMutation` (`set` / `del` with binary key/value and expiry), sealed with a 12-byte trailer (`CRC32C` + 64-bit `hash_key`). `decode()` / `try_decode()` reject truncated, corrupted, or out-of-bounds frames.
  - **Epoch fencing & monotonic leases (`PartitionReplica`):** `propose_batch(mutations, tier, now_ms)` assigns `(current_epoch, ++last_lsn)`, applies directly to the primary's `Engine` (calling `db.commit()` for `durable`, RAM-only for `periodic`/`async` until `flush_periodic()`), and appends to `ReplTailLog`. `apply_batch()` / `apply_backup()` reject `batch.epoch < current_epoch` (`ApplyStatus::stale_epoch`), step down stale primaries on `batch.epoch > current_epoch`, and enforce sequential `lsn == last_lsn + 1`. `local_get(key, now_ms)` serves linearizable reads locally with 0 network hops only while `LeaderLease` is active.
  - **Per-namespace quorum tracking (`QuorumTracker`):**
    - `ReplTier::durable`: commits once primary + ISR quorum acknowledge `durable == true` (`db.commit()`).
    - `ReplTier::periodic`: commits once primary + ISR quorum acknowledge in RAM (`flush_periodic()` advances `durable_lsn`).
    - `ReplTier::async`: commits immediately on primary (`0` replica wait) while queuing frames in `async_outbox_` for background delivery.
  - **Bounded log-tail delta catchup (`ReplTailLog`):** Circular in-memory ring buffer (`max_entries`, `max_bytes`) retaining recent `(epoch, lsn, encoded_frame)` batches; `tail_since(epoch, after_lsn)` and `PartitionReplica::catchup_delta()` replay only missed frames in $O(\text{missed})$ with zero full scans, returning `TailStatus::truncated` if a lagging replica fell behind the retained window.
  - **Snapshot-free live-record partition streaming (`TWRLIVE1`):** For long outages, new replicas, or online rebalances, `export_live_partition()` streams live non-expired records via `Engine::visit_committed` into checksummed `LivePartitionChunk` (`TWRLIVE1` + `CRC32C` + `hash_key`) frames, and `import_live_partition()` tombstones stale zombie keys before installing the `(epoch, base_lsn)` watermark for subsequent `catchup_delta()` tail replay of concurrent writes.
- **Runnable `tower_pb` service ([src/pb_node.cpp](../src/pb_node.cpp)):** Combines one `libraft` Group 0 instance (`Group0State`) with per-partition `PartitionReplica` instances over file (`<dir>/p<pid>.db`) or SPDK NVMe (`--nvme-pcie` / `--nvme-tcp` / `--nvme-set`), TOML `--config`, `--slot-scheme`, and optional client/peer TLS 1.3 mTLS:
  ```sh
  ./build/tower_pb [--partitions N] [--slot-scheme hash65536|crc16] [--lease-ms MS] \
    [--cache-mib N] [--direct] [--word-index] [--config TOML] \
    [--nvme-pcie TR | --nvme-tcp TR | --nvme-set MAP] [--bind IP] \
    ID BASE_PORT DATA_DIR [IP1 IP2 IP3]
  ```
  - **Port layout:** Group 0 Raft `base + 1..3`, client RESP listener `base + 10 + id`, inter-node primary-backup replication TCP/mTLS channel `base + 20 + id`.
  - **Telemetry (`INFO`):** Reports `architecture:group0_primary_backup`, `topology_epoch`, `partitions`, `slot_scheme`, `storage_backend:nvme|file`, `storage_pages_written`, `repl_batches_sent`, `repl_batches_applied`, `delta_catchups`, `live_streams`, and the loaded TOML namespace summary.

### 7. Embedded Zero-Hop Reactor Replication (M17, [src/reactor_repl.hpp](../src/reactor_repl.hpp))
- **Adapter & opt-in wiring:** Embeds `tower::repl::PartitionReplica` and `QuorumTracker` directly inside `BasicReactor` ([src/reactor.hpp](../src/reactor.hpp)) via `ReactorOptions::repl` (`std::optional<repl::ReactorReplConfig>`) and `enable_replication(cfg, send)` / `set_repl_send(send)`. When disabled (`repl_state_ == nullptr`), there are zero extra allocations, threads, or mutexes, and the 19-argument `BasicReactor` constructor stays backward compatible.
- **Exact 1× circular-log write amplification:** Mutating commands are translated from the staged engine state by `mutations_from_command()` (filtering read-only commands, errors, and no-op writes such as failed `SET NX`, `CAS :0`, `INCRLIMIT :0`, `DEL :0`, and `TOUCHTTL :0`) and recorded via `PartitionReplica::record_staged_batch()` alongside the existing `db.begin_publication()` / `db.commit()` path—never re-applying to `Engine` and adding no separate WAL. When an asynchronous local publication finishes, `BasicReactor` calls `note_local_durable(epoch, lsn)` and records the primary's durable `Ack` in `QuorumTracker`.
- **Durability-tier reply gating:** `strongest_repl_tier()` resolves per-key `NamespaceDurability` from `NamespaceTable`:
  - `ReplTier::durable`: holds client replies in `ReactorReplState::pending_replies` until **both** the local async `writer` completes and ISR quorum durable acks arrive (`flush_repl_replies()`).
  - `ReplTier::periodic`: releases client replies once primary + ISR quorum acknowledge in RAM (`durable == false`).
  - `ReplTier::async`: replies immediately on the primary while invoking the zero-hop `ReplSendFn` (`on_send`) callback for background delivery (re-entrant `on_send` calling `on_repl_ack()` is safe).
- **`LeaderLease` gating & bypass commands:** When enabled, `BasicReactor` rejects reads (including async DMA reads and `is_repl_read_command()`: `GET`, `GETMETA`, `TTL`, `PTTL`, `EXISTS`, `MGET`, `mget_pttl`) and mutating writes with `-TRYAGAIN leader lease expired` whenever the role is not `primary` or the lease is expired. `is_repl_bypass_command()` (`PING`, `SELECT`, `DBSIZE`, `TOWER.COMMIT`, `TOWER.CHECKPOINT`) bypasses the fence.
- **Ack epoch fencing & lifecycle transitions:**
  - `on_repl_ack(ack)` requires matching `partition_id` and `ack.epoch == replica.current_epoch()` (`ack.epoch == 0` is rejected; `0 < ack.epoch < cur_epoch` increments `stale_epoch_rejects`), preventing future-epoch acks from advancing `QuorumTracker` past `replica.current_epoch()` and blocking stale-epoch acks after epoch transitions.
  - `promote_repl_primary(new_epoch, isr)` fails pending replies on `new_epoch > prev_epoch`, or calls `flush_repl_replies()` when `new_epoch == prev_epoch` (e.g., if shrinking `isr` satisfies waiting writes).
  - `step_down_repl(new_epoch)` and higher-epoch `apply_repl_batch(frame)` fail pending replies with `-TRYAGAIN`. `catchup_repl_tail(after_lsn)` serves `ReplTailLog::Slice` deltas on the owning reactor thread.
- **Fast-path namespace `default_ttl_ms` preservation:** `has_default_ttl(key, namespaces)` bypasses `execute_ready()`'s verified `put_checked` 3-arg `SET` fast path, `join_waiting_sets()`, and `offer_cleanup_set()` when the key's namespace configures a positive `default_ttl_ms`, ensuring the default TTL is applied both locally and in the replicated `ReplMutation`.
- **Unit & integration coverage:** [tests/reactor_repl.cpp](../tests/reactor_repl.cpp) (`reactor_repl_tests` / CTest `reactor_repl`) exercises backward compatibility, exact 1× write amplification, all three durability tiers, 3-replica zero-hop convergence, epoch/ack fencing, lease enforcement, no-op filtering, `default_ttl_ms` fast paths, tail catchup, re-entrant `on_send`, disconnect, and shutdown safety.
- **`towerd` opt-in CLI, networked peer transport & control surface (M17–M18):** Opt-in flags `--repl-node-id ID` (default `0` = disabled; requires `--reactor` and `--ring`), `--repl-epoch N`, `--repl-lease-ms MS`, `--repl-role primary|backup`, `--repl-isr ID1,ID2,...`, `--repl-listen IP:PORT`, and `--repl-peers ID=IP:PORT,...` embed one partition per pinned reactor owner (`partition_id = owner`), backed by the non-blocking TCP / optional TLS 1.3 mTLS (`TOWER_PEER_PEM` / `TOWER_PEER_CA`) `ReplTransport` ([src/repl_transport.hpp](../src/repl_transport.hpp)) and checksummed `Ack` wire codec (`TWRACK1`, [src/primary_backup.hpp](../src/primary_backup.hpp)), paired with `TOWER.REPL.STATS`, `TOWER.REPL.RENEW`, `TOWER.REPL.PROMOTE`, `TOWER.REPL.STEPDOWN`, and `TOWER.REPL.CATCHUP` control commands and conditional `INFO` telemetry. End-to-end 3-node single-shard and 2-node `--shards 2` networked replication (plain TCP and TLS 1.3 mTLS) is verified in [tests/towerd_repl.py](../tests/towerd_repl.py) (`towerd_repl`) under Release and ASan+UBSan on both macOS and Linux.

## Verification

- **Platform-independent unit tests (verified on macOS and Linux under Release and ASan+UBSan):**
  - [tests/cluster_topology.cpp](../tests/cluster_topology.cpp) (`cluster_topology_tests`): 65,536-slot and Redis Cluster CRC16-16384 (`"123456789" -> 0x31C3 & 16383 = 12739`, `{hash_tag}`, empty `{}` fallback) codecs, `TWRXFER1`/`TWRXFER2` transfers, `rebalance.hpp` parsers, and full `Group0State` lifecycle (5×4 declustered placement balance, namespace policies, lease-fenced failover, ISR enforcement, rebalance epoch bump, `G0.TOPOLOGY`/`G0.CLUSTER_SLOTS`, deterministic `TWRG0_1` snapshot/restore + corrupt snapshot rejection).
  - [tests/primary_backup.cpp](../tests/primary_backup.cpp) (`primary_backup_tests`): 7 suites over real `Engine::Format::ring` instances (both `standard` and `--word-index`) covering `TWRPB01` codec + corruption/truncation rejection, exact **1× write amplification** proof (`pages_written` and `barriers` matching direct `Engine` on primary + backups), all 3 durability tiers + `QuorumTracker` + simulated power loss, epoch fencing + split-brain rejection + `LeaderLease` reads, short-outage `ReplTailLog` delta catchup (0 full scans), and long-outage multi-chunk `TWRLIVE1` live-record streaming + concurrent tail replay + atomic epoch handoff + cold `Engine` reopen on all 3 replicas.
- **Linux single-group compatibility:** [tests/cluster.py](../tests/cluster.py) (`raft`).
- **Linux multi-group + client/peer mTLS + `towerctl rebalance` integration:** [tests/cluster_multigroup.py](../tests/cluster_multigroup.py) (`raft_multigroup`) — verified under Release, ASan+UBSan, and SPDK+Raft builds across 4-group plain TCP and 2-group `--shards-per-group 1` TLS 1.3 mTLS: leader election, `-MOVED` redirects, zero-log-growth lease + `raft_barrier` reads, plain and peer-mTLS `SIGKILL` failover + catch-up, manual and `towerctl rebalance` online cross-group slot migrations (plain TCP and TLS 1.3 mTLS + `AUTH`), persistent `<group_dir>/shard_*.db` + `--word-index` + `--cache-mib`, and plaintext peer rejection.
- **Linux 3-node Group-0 + Primary-Backup integration:** [tests/pb_cluster.py](../tests/pb_cluster.py) (`pb_cluster`, built under `-DTOWER_RAFT=ON`) — verified on Ubuntu 24.04 (`GCC 13.3`, `libraft 0.22.0`) under both Release (2/2) and ASan+UBSan (2/2) with 0 warnings: Group 0 election + declustered partition init, CRC16-16384 `-MOVED` / `CLUSTER SLOTS` / `{hash_tag}`, TOML `--config` with `durable`/`periodic`/`async` namespaces, `INCRLIMIT`/`GETMETA`/`TOUCHTTL`/`CAS`, lease-fenced `GET`, follower kill + short-outage delta catchup, online `G0.REBALANCE` with live-record streaming, and primary `SIGKILL` failover.
- **Three-host GCE N2 file benchmark ([m12-qualification.md](m12-qualification.md)):** Across 3 compact-collocated `n2-standard-4` voters + 1 client with 4 Raft groups (`tower_cluster`) and client + peer TLS 1.3 mTLS: leader-lease `GET` **p99 = 70.4 µs** (`p50 = 53.7 µs`), 3-voter fsync'd `SET` **p50 = 2.36 ms**, online cross-group rebalance **280.0 ms**, and live leader `SIGKILL` failover **893.9 ms**.
- **Three-host GCE C3 Titanium SPDK NVMe benchmark (M14, [m12-qualification.md](m12-qualification.md)):** Across 3 compact-collocated `c3-standard-4-lssd` voters (`tower_cluster`, 375 GiB Titanium Local NVMe SSDs bound to `uio_pci_generic`, `--groups 2 --shards-per-group 1 --nvme-pcie "trtype:PCIe traddr:0000:00:04.0" --word-index --cache-mib 64`) + 1 `c3-standard-4` client over end-to-end client + peer TLS 1.3 mTLS + `AUTH`: leader-lease `GET` **p50 = 63.6 µs**, **p99 = 78.5 µs**, **p99.9 = 101.8 µs** (`15,195 ops/s`), 3-host replicated SPDK NVMe `SET` **p50 = 2.26 ms** (`76` 4 KiB pages written identically on all 3 Titanium SSDs), live `towerctl rebalance` over mTLS + `AUTH` **213.9 ms** (1,000/1,000 keys verified intact), and clean dual-group leader `SIGKILL` failover (`{0: 1, 1: 3}`) with post-failover replicated NVMe writes and rebalanced key durability verified.

- **Three-host GCE C3 Titanium SPDK NVMe benchmark — M15 `tower_pb` Group 0 + Unified Circular-Log Primary-Backup ([m12-qualification.md](m12-qualification.md)):** Across 3 compact-collocated `c3-standard-4-lssd` voters (375 GiB Titanium Local NVMe SSDs bound to `uio_pci_generic`, `--partitions 2 --slot-scheme crc16 --nvme-pcie "trtype:PCIe traddr:0000:00:04.0" --word-index --cache-mib 64 --config namespaces.toml`) + 1 `c3-standard-4` client over end-to-end client + peer TLS 1.3 mTLS + `AUTH`:
  - **`durable` (`frequency_caps`):** **371.2 µs** p50 / **431.6 µs** p99 (**6.1× faster p50** and **36.6× tighter p99** than M14 Multi-Raft's `2,259 µs` / `15,802 µs`, **2,493 ops/s** single-threaded sync; exact **2,000 pages / 2,000 barriers** identically on all 3 Titanium SSDs, zero extra WAL).
  - **`periodic` (`profiles`, replica-RAM ack):** **119.3 µs** p50 / **264.9 µs** p99 (**8,011 ops/s**; **84 pages** / **14–16 barriers**).
  - **`async` (`audiences`, 0-wait ack):** **71.5 µs** p50 / **153.1 µs** p99 (**13,180 ops/s**; **85–88 pages** / **10–12 barriers**).
  - **Leader-lease `GET` (4,000 cross-host mTLS reads):** **69.9 µs** p50 / **82.1 µs** p99 / **89.6 µs** p99.9 (**14,311 ops/s**).
  - **Online `G0.REBALANCE` (`p0`: node 1 → node 2, 500 keys):** **17.9 ms** (**12× faster** than M14's `213.9 ms`, `live_exports=1`, `live_imports=1`, zero catchup storm).
  - **Live `SIGKILL` failover (`m15-2` killed, Group 0 leader + primary of both `p0` & `p1`):** **289.0 ms** total recovery + non-forced `G0.FAILOVER` promotion (`epoch=9`) + post-failover NVMe write/read.

## Remaining Future Work
- Repeat the multi-node `towerd --repl-listen --repl-peers` qualification on physical enterprise PLP NVMe + switched PDU hardware (alongside `tools/baremetal_qual.py` 72-hour wear testing).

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

### Implementation Status of the Transition Path (M15)
1. **Kept reference baseline:** `tower_cluster` Multi-Raft (`tests/cluster.py`, `tests/cluster_multigroup.py`) remains intact as the linearizability & fault-injection reference.
2. **Implemented Group 0 control plane:** [src/group0.hpp](../src/group0.hpp) (`Group0State`, `G0.*`, `TWRG0_1` snapshots, declustered core-affine placement) wired over `libraft` ([src/consensus.c](../src/consensus.c)) inside `tower_pb` ([src/pb_node.cpp](../src/pb_node.cpp)).
3. **Implemented selectable 16,384 CRC16 Redis Cluster slots:** `SlotScheme::crc16_16384` + `{hash_tag}` in [src/cluster_topology.hpp](../src/cluster_topology.hpp), selectable via `--slot-scheme hash65536|crc16` in both `tower_cluster` and `tower_pb`.
4. **Implemented Unified Circular-Log Primary-Backup engine:** [src/primary_backup.hpp](../src/primary_backup.hpp) (`TWRPB01`, `ReplTailLog`, `QuorumTracker`, `PartitionReplica`, `TWRLIVE1` live streaming) verified in [tests/primary_backup.cpp](../tests/primary_backup.cpp) and wired into `tower_pb` ([src/pb_node.cpp](../src/pb_node.cpp), [tests/pb_cluster.py](../tests/pb_cluster.py)).
5. **Embedded into `BasicReactor` (M17):** [src/reactor_repl.hpp](../src/reactor_repl.hpp) embeds `PartitionReplica` and `QuorumTracker` directly inside `BasicReactor` ([src/reactor.hpp](../src/reactor.hpp)) with exact 1× write amplification (`record_staged_batch()`), ack epoch fencing, fast-path `default_ttl_ms` preservation, and opt-in `towerd --repl-*` / `TOWER.REPL.*` controls.
6. **Next:** Wire live multi-core SPDK NVMe networked peer-replication transport on top of `BasicReactor`'s zero-hop hooks (keeping `tower_pb` as the runnable 3-node networked service in the meantime).
