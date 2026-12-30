# Product scope and engineering roadmap

TowerDB aims to compete with Aerospike for adtech profile lookups, audience membership, attribution and frequency caps. The engine and clustering code share the [Business Source License 1.1](../LICENSE). The [license summary](../README.md#license) describes production use and the four-year conversion to Apache 2.0. [Aerospike Community Edition](https://github.com/aerospike/aerospike-server/blob/master/LICENSE) is available under AGPLv3. Compare operational cost and latency at equivalent guarantees.

See the [engineering task list](../TODO.md) for the Seastar runtime comparison and the criteria for evaluating DPDK networking.

## Proposed Redis interface

The [single-node server](server.md) implements a binary-safe subset of [RESP2/RESP3](https://redis.io/docs/latest/develop/reference/protocol-spec/) over nonblocking Linux TCP. Support pipelining, connection-level command dependencies and ordered replies. Use RSS affinity, SO_REUSEPORT, bounded input and output buffers, batched socket operations and incremental parsing. Validate lengths before allocation and test fragmented frames, slow consumers and disconnects. Include authentication, authorization and transport protection before external deployment.

| Scope | Candidate commands |
|---|---|
| Connection | HELLO, AUTH, PING, QUIT, SELECT |
| Read | GET, MGET, EXISTS |
| Write | SET with NX, XX, EX and PX, [owner-local MSETNX](server.md#atomic-conditional-inserts), GETDEL, DEL, UNLINK |
| Expiry | EXPIRE, PEXPIRE, TTL, PTTL, PERSIST |
| Counter | INCR, INCRBY, DECR, DECRBY |
| Operations | INFO, DBSIZE, CONFIG GET |
| Coordinated operations | MSET and cross-owner multi-key commands after atomicity tests |

Test actual client libraries and differential command behavior against Redis. Document errors, TTL transitions, conditional outcomes and integer overflow. Preserve atomicity for commands that promise it. Reject unsupported operations explicitly. Defer collections, streams, Lua, general transactions and range scans.

Potential extensions include versioned CAS, GETMETA, TOUCHTTL and an atomic INCRLIMIT with expiry for frequency caps. Define retries and idempotence before using counters for billing. Measure TCP first. Consider DPDK with a userspace TCP stack or RDMA for specialized native clients only if measurements justify the operational cost.

### Illustrative future configuration

This is a proposal. There is no configuration parser today.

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

### Consolidation and hardware qualification milestones (M9–M14)

Following the initial M0–M8 alpha exploration, the next engineering milestones focus on tightening core integrity, paying down experimental sprawl, and moving qualification onto dedicated bare-metal hardware.

| Stage | Exit criteria | Dependency |
|---|---|---|
| M9 | Enforce live-index record integrity (reject tombstones, changed expiry flags and changed size classes across GET, MGET, checkpoint copy and ring cleanup before publication) and close intermittent expiry/timeout anomalies | Local |
| M10 | Modularize `src/server.cpp` and `src/reactor.hpp`; prune no-win experimental CLI flags and one-off `TOWER_*` compile-time probe macros; converge on one forward storage format | M9 |
| M11 | Separate live tests from static archive-replay tests in CMake; move `docs/results/` raw dumps out of the main Git tree; condense `README.md` | Local |
| M12 | Dedicated-host physical NVMe qualification: repeatable <250 µs scheduled GET p99, physical power-loss verification against an independent ledger, and 72-hour NAND wear measurements | Dedicated hardware |
| M13 | Multi-controller live capacity scaling toward 100B keys and partitioned production replication (evolving the multi-group `libraft` prototype to **Raft Group 0 control plane + unified SPDK circular-log Primary-Backup data plane**; see [replication.md](replication.md#production-clustering-architecture-recommendation)) | M12 |
| M14 | Unify SPDK NVMe backend (`--nvme-pcie` / `--nvme-tcp` / `--nvme-set`, `--shards-per-group 1|2`) directly into multi-group `tower_cluster` and ship automated 4-phase online slot rebalancing via `towerctl rebalance` (plain TCP + TLS 1.3 mTLS + `AUTH`), validated on a live 3-host GCE C3 Titanium NVMe cluster | M13 |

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
