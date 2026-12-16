# Proposed architecture

This document describes the intended Linux server. See [the prototype](prototype.md) for what runs today. The initial contract is per-key linearizability on one node. Replication, failover and general transactions are deferred.

## Request path

```text
Redis clients → NIC receive queues → TCP / RESP connection owners
                                         ↓
                                  partition router
                             ↙           ↓           ↘
                         reactor 0   reactor 1    reactor N
                            ↓            ↓             ↓
                     partition-local index, cache and append buffers
                            ↓            ↓             ↓
                     SPDK queue pairs and DMA buffer pools
                                         ↓
                               dedicated NVMe SSDs
```

Pin one reactor to each participating physical core. Give it exclusive ownership of mutable partition state, allocators, write buffers, expiry queues and cleaning state. Place NIC queues, memory and NVMe on the same NUMA node where possible. Cross-core requests and completions use bounded rings with explicit backpressure. Record queueing time before dispatch. A hot key still has a single owner and needs skew tests.

For standalone mode use the high 16 bits of a stable keyed 64-bit hash for 65,536 virtual partitions, about 1.53 million keys each at target scale. Use independent remaining hash bits or a second hash for local probes. Persist hash identity and routing version. Each partition needs an owner, epoch, sequence, index, segment inventory and recovery metadata. Decouple partitions from core count and physical devices. Future Redis Cluster routing needs a compatible slot mapping or a migration plan before enabling cluster redirects.

### Why SPDK

A conventional file path crosses the kernel, filesystem, block stack and driver. [SPDK](https://spdk.io/doc/userspace.html) lets userspace submit commands and poll completions directly through mapped queues. Linux still handles setup, isolation and initially TCP. Polling dedicates CPU even when idle. Use [VFIO with IOMMU isolation](https://spdk.io/doc/system_configuration.html), hugepages, preallocated DMA buffers and dedicated controllers. Isolate the boot disk. No setup script in this project binds or writes raw devices.

Give each issuing reactor its own [NVMe queue pair](https://spdk.io/doc/nvme.html) per active device. Poll bounded batches of requests and completions, issue ready writes, then spend remaining maintenance budget. Avoid blocking calls, heap allocation, global locks, stop-the-world resizing and unlimited queues. Preallocate operation contexts. Measure against Linux io_uring with O_DIRECT on identical hardware before attributing gains to bypass.

Use a common asynchronous interface for read, write, flush and poll. Separate buffer lifetime from request lifetime. The future simulator should inject timeouts, reordered completions, torn sectors, dropped writes, failed flushes and resets. The current model is synchronous.

## Locating records

| Candidate | Encoding | Effective slot cost at 80% occupancy |
|---|---|---:|
| Conservative | 64-bit fingerprint + 64-bit location | 20 B |
| Initial | 32-bit fingerprint + 64-bit location | 15 B |
| Experimental | 20-bit fingerprint + 40-bit address + 4-bit size class | 10 B |

A possible 64-bit SSD location uses 8 device bits, 24 segment bits, 24 offset bits in 16-byte units and 6 length-class bits plus 2 state bits. That covers 256 MiB segments. The smaller variant needs partition-relative addressing and explicit range checks. It trades more false candidate reads for less DRAM. Measure misses and skew as well as successful lookups. Include overflow, expiry metadata and partition slack when evaluating the budget.

Compare linear probing against bucketized SIMD tag matching. Always validate full binary keys on matches. A collision must never overwrite a different key. On the device path an update may itself need a read to resolve identity. Evaluate optional fixed-width modes for UUIDs, hashed identifiers and cookie IDs. A flash index is an alternative for lower-memory servers with a possible extra I/O.

## Append-only data and concurrency

Reserve redundant, checksummed superblocks, checkpoint space and 64–256 MiB segments. A segment has a generation, header, packed records and a sealed summary. A candidate 24-byte record header holds a 64-bit sequence, 32-bit checksum, 32-bit value length, 16-bit key length, 16-bit flags and 32-bit expiry. Define epoch, TTL range, byte order, version migration and alignment before freezing the format. Use CRC32C for accidental corruption detection. The append log acts as the recovery log, avoiding a separate WAL for simple single-key operations.

1. GET checks the current visible version, expiration, write buffers and hot cache. Pin the segment generation during asynchronous reads. Verify record integrity and key before returning. Aim for one device command for a cold hit. A command may span multiple logical blocks.
2. PUT serializes conflicting updates at the partition owner, reserves a sequence, appends the full key and value and batches aligned writes with a deadline. Publish at the chosen visibility boundary. Stale completions cannot roll back newer versions. Preserve read-after-write across pipelined commands.
3. DELETE appends a tombstone. Retain proof of deletion until older versions can no longer reappear from a segment, checkpoint or replica.
4. A cleaner copies live records with their logical sequence, persists the replacements, then replaces a pointer only if the old location and version still match. Persist the new segment inventory before recycling old storage. Wait for pinned readers and use generations to detect reuse.

Packing small records saves write bandwidth. With 4 KiB reads a 64, 128, 512 or 1024 byte payload alone costs 64×, 32×, 8× or 4× its size in transferred bytes. Headers and boundary crossings can add more. Evaluate bucket locality and admission-controlled caching. Use a hash log for point lookups. Revisit an ordered engine if range scans become central.

## Expiry and reclamation

Group by expiry horizon (5 min, 1 h, 24 h, 7 d, 30 d, longer or permanent) and separate hot updates from cold records where buffer cost permits. Enforce absolute expiration on reads regardless of cleanup lag. Define clock rollback handling. A fully expired segment can be retired after safe index invalidation and reader drain. Avoid resurrecting earlier values.

Reserve 20–30% free capacity initially. Prefer victims with low live fractions. At live fraction f, an idealized cleaner writes 1/(1−f) bytes per new byte, or 5× at 80% live. Measure host writes separately from SSD internal NAND writes. Maintain a free-space floor and throttle writers early enough to guarantee cleaner progress.

## Persistence and recovery

| Proposed mode | Reply boundary | Consequence |
|---|---|---|
| memory | Process-owned copy | Process loss can lose acknowledged data |
| async | Queued for background write | Recent acknowledgements can be lost |
| periodic | Buffered with scheduled flush | Flush delays and failures extend the loss window |
| durable | Confirmed persistent group | Survives power loss subject to device guarantees |
| quorum | Future replica persistence policy | Requires defined membership and failover semantics |

Start with buffered and durable. Separate memory and async only if their observable behavior warrants it. Support namespace defaults and future explicit overrides. A 10 ms periodic timer alone cannot guarantee a 10 ms loss bound. Measure both acknowledgement and persistence latency.

On real devices wait for the required writes before issuing a namespace flush, or use appropriate FUA semantics for all dependencies. Check every completion. Fence failed partitions and never report a failed flush as durable. Validate power-loss protection on the selected hardware. A durable local copy cannot survive device loss. See [SPDK NVMe API](https://spdk.io/doc/nvme_8h.html).

Write incremental index checkpoints in the background with per-partition replay positions. Publish a new superblock only after its referenced data is stable. Recover the newest valid generation, validate segment summaries, replay newer records in sequence and reject unexplained corruption. A full 8 TB scan at 7 GB/s takes about 19 minutes before parsing. Measure recovery against a seconds-to-tens-of-seconds aspiration, including index loading and degraded paths.

## Prior art

Study [Bitcask](https://riak.com/assets/bitcask-intro.pdf) for key directories, [FASTER](https://github.com/microsoft/FASTER) for hybrid logs, [RocksDB](https://github.com/facebook/rocksdb) for recovery, [Seastar](https://github.com/scylladb/seastar) for reactors, [CacheLib](https://github.com/facebook/CacheLib) for cache admission and [FoundationDB](https://github.com/apple/foundationdb) for simulation. Additional research directions include WiscKey, SILT, MICA and KVell.
