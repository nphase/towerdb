# Index and device experiments

## Repeat the comparison

Use the [Release build](../README.md#run-locally). Run a small test before increasing the population.

```sh
./build/index_bench 1000000 4 100000 1
./build/index_bench 1000000000 64 500000 4 > partitioned-1b.csv
```

Arguments give total distinct preload keys per layout, equal partitions, operations per phase per partition and worker threads. Keys must divide evenly among partitions. Each worker holds one partition at a time. Operations per phase cannot exceed partition size. For one resident billion-key table use 1000000000 1 32000000 1 on a host with ample free memory for the roughly 15 GB slot array plus system overhead. That configuration changes locality and concurrency.

[The driver](../tools/index_bench.cpp) compares the same [Index](../src/index.hpp) used by Store. Select the alternative with `tower::Store db(1000, tower::hash_key, tower::Layout::bucket4);`. Linear probing advances one slot. Bucket4 visits groups of four slots, using a secondary stride coprime to the group count for full coverage. It computes the stride only after the first group fills. Both validate candidate identities and retain deleted slots to preserve search chains. No SIMD is used.

Each partition preloads disjoint integer IDs to about 80% occupancy. A deterministic 64-bit mixer hashes the ID. An address of ID + 2 allows exact identity checks without a separate log. This measures index work, excluding actual key comparisons against storage. Seed 42 + partition number reproduces the same trace for each layout.

| Phase | Traffic |
|---|---|
| uniform | Uniform successful lookups and in-place pointer rewrites |
| miss | Half the reads target a disjoint absent range |
| hot | 90% of operations sample every hundredth inserted key, the remainder sample uniformly |
| churn | Each mutation replaces the next original key with a distinct ID. Verify all changed mappings after timing. |

Each phase samples 85% reads and 15% mutations. Phases run in order on the same table. Churn counts a delete plus insert as one operation. At 500k operations per 15.625M-key partition, about 0.48% of live keys turn over. This is a short churn test. Long-running deletion workloads still need tombstone reclamation tests.

[Histograms](../src/histogram.hpp) count nanoseconds and slots examined. Merge counts across workers before computing nearest-rank percentiles. Values through 1023 are exact. Larger bins have 512 subdivisions per power of two and report their upper bound capped at the observed maximum. Timings include clock overhead, hashing, probes and mutations, excluding ID selection, preload and final verification. The separate tower_bench executable reports GET and PUT latency including value copies and read verification. The original throughput sample predates instrumentation.

## Device fault model

[SimDevice](../src/sim_device.hpp) queues single-block reads, writes and flushes. The caller chooses completion order by request ID. Each successful completion applies its effects at that instant. A normal write updates the volatile image, FUA also persists that block, and flush copies the visible image. Finish dependent writes before completing a flush. Failed and timed-out commands have no effects in this model. Real timeouts can have ambiguous outcomes.

Explicit persistence copies any prefix of any visible block to stable storage. Power loss cancels pending requests and restores the stable image. IDs survive reset to reject stale completions. [Tests](../tests/device.cpp) exercise queue bounds, invalid geometry accesses, reordered operations, FUA, flush errors, timeouts, out-of-order block persistence and torn data.

Store::image copies the current logical log, including buffered records. Store::recover requires the caller to supply an exact committed extent. It rejects incomplete tails, bad checksums and capacity overflow. The integration test places two equal-length versions on separate simulated blocks, recovers the first after a torn second write, rejects the damaged two-block image and recovers the new value after a successful flush. The test supplies the boundary. The database still needs persistent commit metadata and asynchronous request scheduling. Normal Store operations remain synchronous and in memory.

## Partitioned billion-key run

[Raw CSV](results/partitioned-1b.csv) from ARM64 macOS, AppleClang 21, CMake Release. Each layout processed 1 billion distinct preload IDs across 64 partitions. Four workers held at most 62.5 million live keys concurrently, about 938 MB of active slots. CSV slot_bytes sums partition allocations over time. Each row aggregates 32 million timed samples.

| Phase | Linear P99 | Bucket4 P99 | Linear P99 slots | Bucket4 P99 slots |
|---|---:|---:|---:|---:|
| Uniform | 292 ns | 375 ns | 29 | 16 |
| Miss-heavy | 417 ns | 375 ns | 72 | 28 |
| Hot | 333 ns | 375 ns | 29 | 16 |
| Churn | 375 ns | 417 ns | 52 | 23 |

Keep linear as the default for now. Bucket4 reduced P99 slots in every phase and won miss-heavy P99. Fewer probes did not reliably lower time. Investigate stride cost and cache behavior before selecting a production layout. This was one shared-host run with linear first, no CPU isolation, other build activity during the run, timer quantization and large outliers. Repeat with randomized layout order on isolated Linux hardware before drawing conclusions about small differences. The P99.99 results favor Bucket4 here and deserve repeat testing.

Separately, one local run of tower_bench with 1M keys, 1M operations and 128-byte values reported GET P99 of 1,251 ns and PUT P99 of 1,959 ns. The longest PUT took 23,917,958 ns. Profile allocation and scheduling before attributing the stall. Neither test includes real storage or network traffic.

## Fully resident Linux run

[Raw resident results](results/resident-1b.csv) and [higher-turnover run](results/churn-10m.csv). GCC 13.3, Ubuntu 24.04, x86-64 n2-standard-8, one thread and one partition. Built index_bench at 9fdbe16 with -O3 -DNDEBUG. Run arguments were 1000000000 1 8000000 1 and 10000000 1 10000000 1. Both completed and verified replacement IDs. The billion-key process peaked at 14,653,876 KiB RSS. Each layout held 15,000,000,000 bytes of slots. Integer IDs stand in for storage offsets. No payloads were resident.

| Billion-key P99 | Linear | Bucket4 |
|---|---:|---:|
| Uniform | 650 ns | 1,101 ns |
| Miss-heavy | 807 ns | 1,315 ns |
| Hot | 643 ns | 1,121 ns |
| Churn | 752 ns | 1,281 ns |

Linear probing won each P99 measurement on this VM, including misses. Bucket4 still visited fewer slots. The smaller second run turned over about 15% of its population. Neither trial characterizes unlimited tombstone accumulation or establishes full database capacity.
