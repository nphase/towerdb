# What TowerDB can learn from Redpanda

**Measure how long the reactor goes without servicing sockets first.** A fast storage completion can still leave an adtech client waiting. In TowerDB's [delayed completion test](operations.md#delayed-write-completion-and-socket-ordering), a read reply was ready in memory while the reactor waited on maintenance. The client saw the reply only after the writer finished.

[Redpanda's performance study](https://www.redpanda.com/blog/what-makes-redpanda-fast) measures replicated log traffic and describes pinned threads, application-managed caching and a development check for blocking work. TowerDB needs random key lookups with a **250 µs scheduled client GET P99**. Even the 500 µs stall threshold in that article exceeds our entire budget. The useful lesson is to detect stalls and identify their cause. The broker benchmark offers no prediction for TowerDB latency.

## What we already have

[Redpanda uses pinned threads and asynchronous messages between cores](https://docs.redpanda.com/streaming/current/get-started/architecture/). TowerDB's [single-shard reactor](server.md#single-shard-reactor) already keeps sockets, index, [page cache](../src/page_cache.hpp) and [NVMe queue pair and DMA buffers](../src/nvme.cpp) under one owner. The [file workers](../src/server.cpp) can distribute keys across cores. The SPDK reactor still serves one shard. Keep the existing implementation for these tests. A Seastar port or a network stack replacement would change several variables at once.

## Experiments in order

### 1. Find time spent away from sockets

[Redpanda's buffer design notes](https://www.redpanda.com/blog/tpc-buffers) explain how blocking a pinned thread delays its network poller. In [TowerDB's reactor](../src/reactor.hpp), a full read queue can poll for a free slot, mutations drain earlier reads and maintenance can perform synchronous I/O.

Add opt-in timing around those three waits and around active passes of the [socket loop](../src/server.cpp). Exclude idle sleep in `poll`. Count passes exceeding 25, 50, 100 and 250 µs and record the longest wait by cause. In the [load generator](../tools/latency.cpp), retain paired dispatch delay and round-trip time for the same late GETs. Separate P99s cannot be added or subtracted to attribute delay.

If slot waits dominate, compare the current loop with deferring the blocked GET until a slot frees. Keep the queue bounded, preserve the order of conflicting operations and check that later writers and cleaning still progress. Use the delayed device to test reply order and an uninstrumented run to measure latency.

### 2. Calibrate read concurrency and cache size together

[Redpanda measures device IOPS and bandwidth](https://docs.redpanda.com/streaming/current/manage/io-optimization/) before choosing I/O settings. For TowerDB, sweep read depths 2, 4, 8, 16 and 32 at a fixed offered load on the same disposable PCIe device. Repeat with the cache disabled, a 4 MiB cache and a 64 MiB cache. Hold durable acknowledgment and read overlap settings fixed. Record slot waits, device reads per GET, hot and cold P99, SET P99 and CPU time per completed request.

Choose the smallest depth that meets the tail target at the required rate. If none meets it, publish the tradeoff. The [earlier virtual PCIe test](performance.md#what-the-repeat-showed) saw opposite effects from overlap with and without caching. Recheck on the current build before changing defaults. Avoid applying filesystem tunings to the raw SPDK namespace.

### 3. Remove intermediate copies on GET

[Redpanda's iobuf](https://www.redpanda.com/blog/tpc-buffers) shares views of owned buffer fragments. TowerDB now borrows [NVMe completions](../src/nvme.cpp) and cache pages during [record validation](../src/engine.cpp). The reactor copies each value fragment directly into the [connection’s RESP output](../src/resp.cpp). The slot is free before the socket send. [Boundary and reuse tests](../tests/reactor.cpp) overwrite released buffers and check split keys, split CRCs, empty values, collisions, disconnects and cache eviction. [Socket tests](../tests/nvme.py) stall a reader while other clients reuse the slots. The [comparison](get.md) found lower allocation counts and encoding latency. Client P99 varied across trials, including when the build order changed.

### 4. Batch only if writers actually queue

[Redpanda's producer batching study](https://www.redpanda.com/blog/batch-tuning-redpanda-performance-part-1) shows how queue pressure affects useful batch sizes. At 4,500 requests/s and 15% writes, the mean write interval is about 1.48 ms. Adding a timer to collect writes risks spending the latency budget waiting for an empty batch.

First count consecutive queued SETs. If common, test groups of up to four already waiting independent SETs sharing one commit. Stop at any intervening read or dependency. Compare barriers per SET and both read and write tails. Keep both durability barriers, fence every changed key and run [interruption and replay tests](operations.md#asynchronous-commit-tests) before enabling any grouping.

## Decision rule

Use the [85/15 workload](performance.md#hot-and-cold-get-workload) with 8 KiB values, durable writes and verified responses. Reverse trial order, repeat with uniform traffic and a working set larger than cache, and include checkpoint activity. Report scheduled GET P99 and P99.9, SET P99, achieved rate, rejections and CPU cost together. Keep changes experimental if a gain disappears on reversal, drops requests, delays maintenance indefinitely or weakens acknowledged-write recovery. RAM-backed tests establish ordering. Physical NVMe latency and power-loss behavior require separate validation.
