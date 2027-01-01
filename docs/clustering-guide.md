[← Back to README](../README.md) · [Docs Home](README.md)

# Clustering & Replication

TowerDB provides linearizable, horizontally scalable clustering directly inside `towerd --cluster-mode`—separating lightweight metadata consensus from high-throughput, 1× write-amplification data replication.

---

## Control Plane vs. Data Plane

```text
                    ┌──────────────────────────────────────────┐
                    │     Group-0 Control Plane (libraft)      │
                    │  3 or 5 Voters · Topology · ISR · Leases │
                    └────────────────────┬─────────────────────┘
                                         │ G0.* metadata & leases
        ┌────────────────────────────────┼────────────────────────────────┐
        ▼                                ▼                                ▼
┌────────────────┐              ┌────────────────┐              ┌────────────────┐
│  Node 1 (Data) │◄─── mTLS ───►│  Node 2 (Data) │◄─── mTLS ───►│  Node N (Data) │
│  Primary P0    │   TWRPB01 /  │  Backup P0     │   TWRPB01 /  │  Backup P0     │
│  Backup  P1    │   TWRLIVE1   │  Primary P1    │   TWRLIVE1   │  Primary P2    │
└────────────────┘              └────────────────┘              └────────────────┘
```

- **Group-0 Control Plane (`libraft 0.22`):** A single 3- or 5-voter Raft group manages node membership, namespace policies, declustered partition placement, In-Sync Replica (ISR) sets, and monotonic primary leases. Arbitrary data-only nodes (`N` nodes) join the cluster without expanding the Raft voter quorum.
- **1× Write-Amp Primary-Backup Data Plane:** Partition primaries replicate mutations directly out of the circular-log staging path (`TWRPB01` frames over multi-threaded TCP / TLS 1.3 mTLS `ReplTransport`) with **no separate data-path WAL**.
- **Linearizable Local Reads:** While a primary holds a valid monotonic `LeaderLease`, reads (`GET`, `MGET`, `GETMETA`, `EXISTS`, `TTL`/`PTTL`) execute locally with **zero network hops** and **zero Raft log appends**. Once a lease expires or leadership is lost, stale primaries immediately fence requests with `-TRYAGAIN`.

---

## Per-Namespace Durability Tiers

A single cluster can serve mixed AdTech workloads simultaneously by configuring per-prefix tiers in `--config`:

| Tier | Acknowledgment Boundary | Typical Use Case |
|---|---|---|
| **`durable`** | Primary local `fdatasync` + full-ISR durable `fdatasync` acks | Frequency caps (`INCRLIMIT`), billing/attribution counters, `CAS` state |
| **`periodic`** | Primary + full-ISR RAM acks; periodic background flush to NVMe | User profiles, session state |
| **`async`** | Immediate primary ack; asynchronous background replication | Audience segments, ephemeral signals |

---

## Stock Redis Cluster Compatibility

`towerd --cluster-mode` implements the standard Redis Cluster protocol (defaulting to **16,384 CRC16-CCITT slots** with `{hash_tag}` support) so stock clients like `redis-py` `RedisCluster` work out of the box:

- **Discovery & Metadata:** `COMMAND` / `COMMAND COUNT` / `COMMAND DOCS`, `CLUSTER SLOTS`, `CLUSTER NODES`, `CLUSTER INFO`, `CLUSTER KEYSLOT`, `CLUSTER MYID`.
- **Routing & Migration:** `-MOVED <slot> <ip>:<port>`, `-ASK <slot> <ip>:<port>`, `ASKING`, `-TRYAGAIN`, `READONLY` / `READWRITE`.

---

## Failover, Catchup & Online Rebalancing

- **Autonomous Failover (`--auto-failover`):** The Group-0 leader periodically sweeps silent nodes (`G0.SWEEP_DEAD`). Once a dead primary's `LeaderLease` expires, the leader deterministically promotes the lowest-ID alive ISR backup (`G0.FAILOVER`), fencing the old primary out of ISR and advancing `epoch`.
- **Graceful `SIGTERM` Handoff:** On `SIGTERM`/`SIGINT`, `towerd` stops renewing local leases, proactively transfers primary partitions to alive ISR backups via `G0.REBALANCE`, drains in-flight requests, and shuts down `libraft` cleanly.
- **Fast Delta & Live-Record Catchup:**
  - Short outages replay missed frames from the primary's bounded in-memory `ReplTailLog`.
  - Long outages or newly added replicas stream live non-expired records via O(1)-RAM cursor-based, ACK-paced `TWRLIVE1` chunks, then transition seamlessly to tail replay and rejoin ISR (`G0.JOIN_ISR`).
  - Double-buffered CRC32C-protected A/B `WatermarkFile`s (`<file>.wm.<owner_id>`) allow restarted nodes to auto-catchup without operator intervention.
- **Online Scaling & Slot Migration:** Add/remove replicas (`G0.ADD_REPLICA` / `G0.REMOVE_REPLICA`), split partitions (`G0.SPLIT_PARTITION`), or migrate slots live with `towerctl cluster migrate-slots` and `towerctl cluster rebalance`.

---

## Cluster Operations with `towerctl`

```sh
# Inspect cluster health, voters, and partition placement
./build/towerctl --host 127.0.0.1 --port 6380 cluster info

# Move partition 0 primary to node 4
./build/towerctl --host 127.0.0.1 --port 6380 cluster rebalance 0 4

# Trigger an online slot migration
./build/towerctl --host 127.0.0.1 --port 6380 cluster migrate-slots ...
```

---

## Further Reading

- [Full Replication & Group-0 Reference](replication.md) — Complete `G0.*` command grammar, wire codecs, and state-machine invariants.
- [Server `--cluster-mode` Flags](server.md#cluster-mode---cluster-mode) — Every cluster CLI flag and `INFO` telemetry counter.
- [Deployment Kit](../deploy/README.md) — Ready-to-run Docker Compose, `systemd`, and Kubernetes `StatefulSet` cluster manifests.
- [Benchmarks & Chaos Qualification](benchmarks.md) — Live 6-host GCE Jepsen linearizability results and 8-VM cluster throughput.
