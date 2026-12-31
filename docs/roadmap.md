# Product scope and engineering roadmap

TowerDB aims to compete with Aerospike for adtech profile lookups, audience membership, attribution and frequency caps. The engine and clustering code share the [Business Source License 1.1](../LICENSE). The [license summary](../README.md#license) describes production use and the four-year conversion to Apache 2.0. [Aerospike Community Edition](https://github.com/aerospike/aerospike-server/blob/master/LICENSE) is available under AGPLv3. Compare operational cost and latency at equivalent guarantees.

See the [engineering task list](../TODO.md) for the Seastar runtime comparison and the criteria for evaluating DPDK networking.

## Redis interface

The [single-node server](server.md) implements a binary-safe subset of [RESP2/RESP3](https://redis.io/docs/latest/develop/reference/protocol-spec/) over nonblocking Linux TCP (and native OpenSSL TLS 1.3 mTLS). Support pipelining, connection-level command dependencies and ordered replies. Use RSS affinity, SO_REUSEPORT, bounded input and output buffers, batched socket operations and incremental parsing. Validate lengths before allocation and test fragmented frames, slow consumers and disconnects. Include authentication, authorization and transport protection before external deployment.

| Scope | Implemented commands |
|---|---|
| Connection | HELLO, AUTH, PING, QUIT, SELECT |
| Read | GET, GETMETA, MGET, TOWER.MGETPTTL, EXISTS |
| Write | SET with NX, XX, EX, PX and KEEPTTL, CAS, [owner-local MSETNX](server.md#atomic-conditional-inserts), MSET, GETDEL, DEL, UNLINK |
| Expiry | EXPIRE, PEXPIRE, TOUCHTTL, TTL, PTTL, PERSIST |
| Counter | INCR, INCRBY, DECR, DECRBY, INCRLIMIT |
| Operations | INFO, DBSIZE, CONFIG GET, COMMAND (COUNT, DOCS), TOWER.COMMIT, TOWER.CHECKPOINT, TOWER.TLS.RELOAD, TOWER.BACKUP.EXPORT, TOWER.BACKUP.IMPORT |
| Cluster / Group 0 | `CLUSTER SLOTS\|NODES\|INFO\|KEYSLOT\|MYID`, `READONLY`/`READWRITE`, `-MOVED`/`-TRYAGAIN`, `TOWER.SLOT`/`GROUP`/`TOPOLOGY`/`ROLES`, `TOWER.FENCE`/`IMPORT`/`COMMIT_MOVE`, `G0.*` ([replication.md](replication.md), [server.md](server.md#cluster-mode---cluster-mode)) |

Test actual client libraries and differential command behavior against Redis. Document errors, TTL transitions, conditional outcomes and integer overflow. Preserve atomicity for commands that promise it. Reject unsupported operations explicitly. Defer collections, streams, Lua, general transactions and range scans.

The four adtech workload extensions—versioned `CAS`, `GETMETA`, `TOUCHTTL`, and atomic `INCRLIMIT` with expiry (plus `SET KEEPTTL`)—are now implemented in [src/resp.cpp](../src/resp.cpp) and documented in [server.md](server.md#adtech-workload-primitives-set-keepttl-incrlimit-getmeta-touchttl-cas). Define retries and idempotence before using counters for billing. Measure TCP first. Consider DPDK with a userspace TCP stack or RDMA for specialized native clients only if measurements justify the operational cost.

### Namespace configuration (implemented in M16)

`towerd`, `tower_cluster`, and `tower_pb` accept `--config PATH` via the zero-dependency strict TOML parser in [src/namespace_config.hpp](../src/namespace_config.hpp) (`NamespaceTable`, matching `<name>:` key prefixes and reporting loaded policies in `INFO`; see [server.md](server.md#namespace-configuration---config)):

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

## Milestones

Rough engineering effort, subject to overlap, hardware access and changing scope. The table below preserves the initial estimates. See the [validation register](validation.md) for what has actually been exercised.

| Stage | Exit criteria | Estimate |
|---|---|---|
| M0 | Versioned record specification, asynchronous simulator, reproducible fault traces | 2 weeks |
| M1 | Compare compact indexes at 1B keys with misses, skew, deletion churn and collision tests | 2–3 weeks |
| M2 | Linux SPDK GET/SET with DMA pools and direct I/O baseline | 3–4 weeks |
| M3 | Pinned multicore reactors, TCP/RESP and client compatibility suite | 3–4 weeks |
| M4 | TTL, safe reclamation and steady-state wear measurements | 4–6 weeks |
| M5 | Durable groups, incremental checkpoints and power-cut recovery | 4–6 weeks |
| M6 | Bounded scheduling, metrics and client tail-latency validation | 4–8 weeks |
| M7 | Fault injection, fuzzing, endurance, upgrades and operational tooling | 8–12 weeks |
| M8 | Partition migration, replication, quorum, failover and split-brain tests | 6–12 additional months |

### Consolidation, hardware qualification & clustering milestones (M9–M21)

Following the initial M0–M8 alpha exploration, the next engineering milestones focus on tightening core integrity, paying down experimental sprawl, moving qualification onto dedicated bare-metal hardware, and separating the replication control and data planes.

| Stage | Exit criteria | Dependency |
|---|---|---|
| M9 | Enforce live-index record integrity (reject tombstones, changed expiry flags and changed size classes across GET, MGET, checkpoint copy and ring cleanup before publication) and close intermittent expiry/timeout anomalies | Local |
| M10 | Modularize `src/server.cpp` and `src/reactor.hpp`; prune no-win experimental CLI flags and one-off `TOWER_*` compile-time probe macros; converge on one forward storage format | M9 |
| M11 | Separate live tests from static archive-replay tests in CMake; move `docs/results/` raw dumps out of the main Git tree; condense `README.md` | Local |
| M12 | Dedicated-host physical NVMe qualification: repeatable <250 µs scheduled GET p99, physical power-loss verification against an independent ledger, and 72-hour NAND wear measurements | Dedicated hardware |
| M13 | Multi-controller live capacity scaling toward 100B keys and partitioned production replication (evolving the multi-group `libraft` prototype to **Raft Group 0 control plane + unified SPDK circular-log Primary-Backup data plane**; see [replication.md](replication.md#production-clustering-architecture-recommendation)) | M12 |
| M14 | Unify SPDK NVMe backend (`--nvme-pcie` / `--nvme-tcp` / `--nvme-set`, `--shards-per-group 1|2`) directly into multi-group `tower_cluster` and ship automated 4-phase online slot rebalancing via `towerctl rebalance` (plain TCP + TLS 1.3 mTLS + `AUTH`), validated on a live 3-host GCE C3 Titanium NVMe cluster | M13 |
| M15 | Implement selectable **16,384 CRC16 Redis Cluster slots** (`{hash_tag}` in `src/cluster_topology.hpp`), **Raft Group 0** metadata control plane (`src/group0.hpp`, `G0.*`, `TWRG0_1` snapshots, declustered core-affine placement), **Unified Circular-Log Primary-Backup** engine (`src/primary_backup.hpp`, `TWRPB01`, 1× write amp, `durable`/`periodic`/`async` tiers, `ReplTailLog` delta catchup, `TWRLIVE1` live-record streaming), and runnable `tower_pb` service (`src/pb_node.cpp`, `tests/pb_cluster.py`) | M14 |
| M16 | Implement strict zero-dependency **TOML namespace configuration** (`--config PATH`, `src/namespace_config.hpp`, `<ns>:` prefix policies, `INFO`/`CONFIG GET` reporting) and binary-safe **adtech primitives** (`INCRLIMIT`, `GETMETA`, `TOUCHTTL`, relocation/reopen-stable versioned `CAS`, and `SET KEEPTTL`) across `towerd`, `tower_cluster`, and `tower_pb` | Local |
| M17 | Embed zero-hop `PartitionReplica` + `QuorumTracker` directly inside `BasicReactor` (`src/reactor_repl.hpp`, `src/reactor.hpp`, `tests/reactor_repl.cpp`) with exact 1× circular-log write amplification, ack epoch fencing, `LeaderLease` read/write gating, and fast-path `default_ttl_ms` preservation | M15–M16 |
| M18 | Add `TWRACK1` wire codec (`src/primary_backup.hpp`), non-blocking TCP / TLS 1.3 mTLS `ReplTransport` (`src/repl_transport.hpp`), `towerd --repl-listen --repl-peers` / `TOWER.REPL.*` control surface, and multi-node integration suite (`tests/towerd_repl.py`) | M17 |
| M19 | Unify Group 0 control plane into `towerd --cluster-mode` (`src/cluster_coord.hpp`), add autonomous failover (`G0.SWEEP_DEAD` + lease expiry + `G0.FAILOVER`), decoupled $N$-node scaling (`G0.ADD_REPLICA`/`REMOVE_REPLICA`, dynamic `ReplTransport::add_peer()`, `TWRLIVE1` live streaming, double-buffered A/B `WatermarkFile` in `src/repl_watermark.hpp`), stock Redis Cluster compatibility (`CLUSTER SLOTS\|NODES\|INFO\|KEYSLOT\|MYID`, `READONLY`/`READWRITE`, `-MOVED`/`-TRYAGAIN`), and Jepsen-style chaos & linearizability qualification (`tools/chaos_qual.py`, `tests/chaos_linearizability.py`, `tests/towerd_cluster.py`) | M18 |
| M20 | Add stock `redis-py` `COMMAND` / `COMMAND COUNT` / `COMMAND DOCS` table (`af47245`), multi-host `--bind` (`ce3c6b3`), graceful `SIGTERM` primary handoff (`drain_primary_roles`) + clean `libraft` teardown (`consensus_close`, `tests/graceful_handoff.py`), `towerctl cluster` admin CLI (`status\|add-replica\|remove-replica\|rebalance\|failover\|drain`), zero-dependency Prometheus `/metrics` exporter (`tools/metrics_exporter.py`, `tests/ops_ctl.py`), GitHub Actions CI (`.github/workflows/ci.yml`), `tests/fuzz/` (`fuzz_smoke` + `libFuzzer`), `TOWER_LEGACY_PROTOTYPES` CMake gating, and 4-host GCE C3 Titanium NVMe qualification (`docs/m12-qualification.md`) | M19 |
| M21 | Move `libraft` Group 0 `consensus_poll()` onto dedicated `raft_thread_` (`07f0494`), add per-namespace ACLs (`[acl.<username>]`, 2-arg `AUTH`, `-NOAUTH`/`-NOPERM`), zero-downtime TLS cert hot-reload (`SIGHUP` + `TOWER.TLS.RELOAD`), online `TOWER.BACKUP.EXPORT`/`IMPORT` + `towerctl backup`/`restore`, default `TOWER_LEGACY_PROTOTYPES=OFF` (`84e39fc`), ship `Dockerfile` + `deploy/` kit (`docker-compose.cluster.yml`, `grafana-dashboard.json`, `towerd.service`, `k8s-statefulset.yaml`, `tests/deploy_validate.py`, `tests/security_backup.py`), and pass 100% 4-host GCE C3 Titanium NVMe re-verification (`tryagain=0`, `5 ms` rebalance, `9 ms` backup, `2.15 s` autonomous `SIGKILL` failover, `2.94 s` `WatermarkFile` auto-catchup; `docs/m12-qualification.md`) | M20 |

A first benchmarkable alpha in roughly three months and a single-node production candidate in 9–12 months assume 2–3 experienced engineers and parallel work. Distributed production readiness could take 12–24 months or longer. These estimates are planning ranges.

## Code organization

Keep the current C++23/CMake project small. As mechanisms become real, separate core reactors and allocators, index, block devices, segment management, engine semantics, network, cluster and telemetry. Add benchmark, inspect, format and CLI tools separately. Evaluate GoogleTest, libFuzzer, Prometheus and HDR Histogram when needed. Keep CI runnable without raw hardware.

## Open workload questions

- Measure median, mean and tail key/value lengths, binary versus fixed-width IDs and compressibility.
- Determine the fraction expiring, TTL distribution, synchronized bursts and refresh rules.
- Collect hot-key skew, negative lookups, geographic locality and cache reuse.
- Separate inserts, replacements, counters, partial updates and deletes in the 15% mutation mix.
- Measure lookups per bid, pipeline depth, batch size and the deadline for the entire bid.
- Choose acceptance thresholds for write latency, tolerated loss, availability, overload and restarts.

The highest-risk remaining work includes real PCIe and power-loss validation, extended stress testing, online resource control and safe distribution of independent partitions across multiple replication groups.
