# Validation register

The [roadmap](roadmap.md) numbers the initial model M0 and eight engineering phases M1–M8. This register distinguishes implemented paths from hardware or production qualification. All executables are experimental.

| Stage | Implemented and exercised | Remaining validation or limits |
|---|---|---|
| M0 | [Versioned records](storage.md), checksums, commit pages, deterministic [device faults](experiments.md#device-fault-model) | The simulator abstracts controller-specific ordering |
| M1 | [Fully resident billion-key comparison](experiments.md#fully-resident-linux-run), skew, misses, churn, identical hashes | Full payloads and 100B-key capacity remain untested |
| M2 | [SPDK NVMe/TCP](storage.md), [idle and sustained keep-alive checks](nvme.md#nvmetcp-keep-alives), DMA pool, up to 32 concurrent MGET page reads, [independent asynchronous GETs](server.md#single-shard-reactor), server restart and [virtual PCIe compared with O_DIRECT on one raw namespace](nvme.md#google-cloud-virtual-pcie-results) | Single shard, virtualized controller and small working set. Bare-metal testing remains open |
| M3 | [TCP server](server.md), pinned Linux storage workers, Redis differential tests, pipelining, contention, malformed frames and [two-container mutual TLS](network.md) | Native loopback with optional HAProxy. No per-user ACLs, multi-host latency results or full Redis parity |
| M4 | TTL on read, [expiry scheduling and cached 10M-operation sweeps](operations.md#cache-and-expiration-regression-tests), two-bank cleaning | Engine amplification only. Physical NAND wear, high-fill endurance and 72-hour tests remain unmeasured |
| M5 | Incremental checkpoints, grouped durable replies, [read overlap and concurrent crash recovery](operations.md#durable-publication-and-concurrent-recovery), [asynchronous SPDK commits and torn-write tests](operations.md#asynchronous-commit-tests), periodic publication and simulated cuts | Physical host power interruption and drive-cache behavior require hardware testing |
| M6 | Bounded admission, storage counters, scheduled-arrival [client latency](performance.md#initial-client-measurements), three modes, [8 KiB cache comparison](performance.md#hardware-checksums-and-the-page-cache), [uncached durable traffic](performance.md#uncached-durable-reads-and-writes), [GET timing by stage](performance.md#uncached-get-latency-breakdown), [reactor comparison](performance.md#single-shard-spdk-reactor-comparison), [hot and cold reads at three cache sizes](performance.md#virtual-pcie-cache-comparison) and [GETs during durable SPDK commits](performance.md#durable-spdk-publication-comparison) | Small hot set on one host. No demonstrated multi-million operation SLO |
| M7 | Offline checks and copy, fuzzing, sanitizers, upgrade and rollback, restart comparisons | Further soak, independent disaster recovery and production security review remain |
| M8 | [Raft group](cluster.md), quorum, same-group partition moves, snapshot transfer, loss of a running leader's network and rejoin | Three fixed voters, one replication group. Cross-group resharding, secure membership changes and multi-zone operations are deferred |

For initial deployment experiments, use a fresh isolated fixture. Keep physical devices, service data and sensitive workloads separate from the benchmark tools.
