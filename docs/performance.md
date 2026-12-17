# Capacity model and benchmark protocol

The sizing tables use planning assumptions and arithmetic. The benchmark sections report measured results for specific configurations. Use decimal GB/TB for hardware capacity and binary KiB for payloads. See [local measurements](prototype.md#first-measurement) separately.

## Cost per billion records

[Aerospike documents 64 bytes per primary index entry](https://aerospike.com/docs/database/learn/architecture/data-storage/primary-index/), including metadata TowerDB has yet to implement. Its [flash index option](https://aerospike.com/docs/database/manage/planning/capacity/) changes the RAM comparison. A 16-byte effective index would reduce primary index bytes by 75% versus the 64-byte in-memory reference. That is neither feature parity nor a total server cost estimate.

| Effective B/key | 1B | 10B | 100B |
|---:|---:|---:|---:|
| 64 | 64 GB | 640 GB | 6.4 TB |
| 32 | 32 GB | 320 GB | 3.2 TB |
| 20 | 20 GB | 200 GB | 2 TB |
| 16 | 16 GB | 160 GB | 1.6 TB |
| 15 | 15 GB | 150 GB | 1.5 TB |
| 12 | 12 GB | 120 GB | 1.2 TB |
| 8 | 8 GB | 80 GB | 800 GB |

The [100-billion-entry run](experiments.md#concurrent-100-billion-entry-index-check) measured the 15-byte row across two hosts. During a checkpoint [the engine](../src/engine.cpp) allocates a second bank with the same index capacity. Simultaneous checkpoints across all partitions would need about 3 TB for slots alone. Each extra byte costs 100 GB at full scale. Account for all per-key side structures, memory fragmentation, checkpoint buffers, cache and DMA pools. The index-only benchmark measures allocated slots at maximum population. The server additionally reserves [expiry metadata](storage.md#expiration-and-foreground-requests) and can allocate a bounded page cache.

## SSD sizing

100B × (32-byte mean key + 24-byte proposed metadata + mean value), divided by 0.75 to reserve 25% of provisioned capacity. Round up to whole 15.36 TB drives. Excludes alignment, checkpoints, replication and extra devices needed for bandwidth or endurance.

| Mean value | Raw TB | Provisioned TB | Drives |
|---:|---:|---:|---:|
| 64 B | 12 | 16 | 2 |
| 128 B | 18.4 | 24.53 | 2 |
| 256 B | 31.2 | 41.6 | 3 |
| 512 B | 56.8 | 75.73 | 5 |
| 1 KiB | 108 | 144 | 10 |
| 2 KiB | 210.4 | 280.53 | 19 |
| 4 KiB | 415.2 | 553.6 | 37 |
| 8 KiB | 824.8 | 1099.73 | 72 |

Single-node feasibility depends heavily on average size. The maximum key and value together would require 1129.6 TB provisioned before alignment. Start development with 16–32 physical cores, 128–256 GB ECC, 2–4 enterprise drives with power-loss protection, separate boot storage and 100 GbE. Evaluate a dual-socket EPYC system with 2–3 TB RAM, 12–24 drives and dual 100/200 GbE for scale tests. Verify PCIe topology, lanes and NUMA placement first.

### Capacity with one durable SET per commit

The [current engine](../src/engine.cpp) uses a 20-byte record overhead and seals the last 4 KiB page of each commit. In the [SPDK publication experiment](#durable-spdk-publication-comparison) each SET has its own commit. For a first load of unique keys, each SET consumes `ceil((20 + key_bytes + value_bytes) / 4096)` data pages. The [cleaner](../src/engine.hpp) starts copying at 75% bank utilization. To estimate capacity through that threshold, multiply live data by two for the banks and divide by 0.75.

For **100 billion 256-byte keys**, assuming every value falls in the indicated range, this gives the following storage estimates.

| Value size | Pages per SET | Active data TB | Both banks TB with headroom | 15.36 TB drive equivalents |
|---:|---:|---:|---:|---:|
| 0–3,820 B | 1 | 409.6 | 1,092.27 | 72 |
| 3,821–7,916 B | 2 | 819.2 | 2,184.53 | 143 |
| 7,917–8,192 B | 3 | 1,228.8 | 3,276.80 | 214 |

An 8 KiB value takes three pages even with a short key. That puts the initial load at **3.28 PB** including both banks and headroom. The two fixed commit pages per shard are reused. The [engine test](../tests/engine.cpp) checks both endpoints of each range, reopens after each commit and verifies the 75% cleaning threshold on a small simulated disk. The estimates exclude replication, stale versions, tombstones and writes arriving during cleaning. Smaller records can share pages when grouped or copied during a checkpoint. These are capacity equivalents only. The current SPDK reactor serves one namespace and has not been tested with a 100-billion-key population.

### Headroom at maximum record size

The [maximum-record test](fill.md) measured how foreground traffic competed with copying on a 64 MiB NVMe/TCP fixture. Scaling the same live occupancy to 100 billion records gives the following **capacity equivalents**. Each row uses `2 × 100 billion × 12,288 bytes / live fraction` before the two commit pages per owner and rounding for shard imbalance.

| Live fraction of one bank | Two banks at 100B | 15.36 TB drive equivalents | Refused SETs in eight local passes |
|---|---:|---:|---:|
| 4,608 / 8,191 (56.3%) | 4.369 PB | 285 | 43 of 231,024 |
| 6,912 / 8,191 (84.4%) | 2.912 PB | 190 | 66,368 of 231,024 |

These trials used 1,536 and 2,304 keys, respectively. Neither fill level established uninterrupted write admission. The 75% trigger in the first-load calculation specifies when copying can begin. It does not guarantee enough time to finish a copy. [Changing the delay between copies](step.md) changes write load and available headroom. There is no measured safe occupancy for a production device yet.

The one-owner limit is 2⁴⁰ pages, about 4.504 decimal PB including both banks. A 100-billion-key layout at maximum record size and 50% live occupancy alone requires 4.9152 PB across both banks. It exceeds the current per-owner address range. Multiple owners can use separate slices, each subject to that limit. The current SPDK group still requires a single namespace. An array with the same aggregate capacity has not been demonstrated. A standalone full node would also have to host the [active and checkpoint indexes](#cost-per-billion-records) and sustain recovery and cleaning while serving the scheduled mix.

### Minimum cleaning rate at 84.4% live fill

The [destination write trials](appends.md) used 2,304 three-page records in each 8,191-page bank. A newly published bank must contain at least 6,912 live pages. After reserving one page for deletion, at most **426 additional SETs** fit. The measured schedule has 28,878 SETs in 12 seconds, or 2,406.5/s. To accept all of them indefinitely, an owner would need at least 5.65 bank switches per second on average, one every 177 ms. With a perfectly compact destination and a 50% step, the next copy begins after 213 SETs, leaving another 213 or about 88.5 ms at that average rate. Real bursts and mirrored updates shorten that margin.

A useful lower bound follows directly. Each accepted SET writes three data pages and one descriptor. Each bank switch requires at least 6,912 pages of new live data and one additional descriptor. Over many switches the minimum mean engine bytes per encoded byte are `(4 + 6913 / 426) × 4096 / 8468 = 9.78×`. At the offered SET rate that is at least 199 MB/s in engine writes alone. The bound assumes constant population, maximum records, no expiry or deletes, two whole banks and one durable publication per write. It excludes read traffic, internal NAND amplification and all additional copies from mirroring or aborts. Increasing the bank size at a fixed live fraction changes the time budget but retains much of the copying cost.

### Circular log sizing at 100 billion keys

The [per-owner sizing report](route-capacity.md) uses the actual hash distribution of the 100 billion test IDs. It includes equal namespace slices, reserve pages, rounded index slots and expiry metadata. At four owners the busiest owner needs 25,000,083,032 key positions to hold those IDs. This is the minimum for that specific first load.

The [circular log experiment](ring.md) used 6,912 live pages out of 16,382 physical data pages. The two-bank control used the same live bytes and the same physical capacity. Scaling that physical ratio gives 2.912 PB at 100 billion maximum-sized records. The measured gain was lower write amplification and more successful requests on the same hardware. An [engine-only density sweep](ring.md#physical-occupancy) reached 90% initial fill without refusing writes on one schedule, with 10.92× engine amplification. At 95% the owner still refused 30.5% of SETs. Neither experiment establishes a safe production density.

For one ungrouped maximum-sized SET per live key, 100 billion records occupy 300 billion 4 KiB pages or 1.2288 PB before free space. A circular log would reach its 75% cleaning trigger at that population on about 1.6384 PB. This is a threshold calculation with no allowance for work in progress. One owner can address at most 2³⁹ − 1 data pages (about 2.252 PB). The tested physical ratio at full scale would therefore need multiple owners. Each would need its own allowance for skew, relocation, wrap padding and deletes. Even the combined capacity of 190 drives of 15.36 TB each would require an appropriate namespace or a new multi-device path.

The [large-address reactor test](../tests/reactor.cpp) uses a sparse device to check data spans of 300 billion, 400 billion and 2³⁹ − 1 pages. It seeds a valid empty log head near the end, appends five records and wraps with zero, one or two skipped pages. Each of the nine cases exercises the last of 64 logical slices, export to a standalone image, asynchronous relocation through a five-read window, high and low GETs and replay. It also checks that a span one page above the limit fails before initialization writes. This exercises the address arithmetic with only 256 physical pages per simulated device. It leaves full population, real namespace addressing and throughput untested.

The circular path retains a single index. At 125 billion 12-byte slots it needs 1.5 TB plus about 3.91 GB of expiry bounds before caches, DMA, allocator, network and OS overheads. The [two-host index exercise](experiments.md#concurrent-100-billion-entry-index-check) did not populate this circular layout. A complete capacity demonstration still requires writing and reading real payloads, restarting and sustaining the service on one node.

## Throughput and wear

At 10M ops/s and 85/15, expect 8.5M reads/s and 1.5M writes/s, or 129.6B writes/day. With one returned value per read, 1 KiB consumes 69.6 Gbit/s of response payload and 4 KiB consumes 278.5 Gbit/s. Allow additional protocol overhead. At 4 KiB even dual 100 GbE cannot sustain this target.

| Mean value | Logical TB written/day |
|---:|---:|
| 128 B | 16.59 |
| 256 B | 33.18 |
| 512 B | 66.36 |
| 1 KiB | 132.71 |
| 2 KiB | 265.42 |
| 4 KiB | 530.84 |

At 1 KiB and 1.5× engine write amplification, values alone imply about 199 TB/day of host writes, 1.08 drive writes/day across 12 × 15.36 TB. Add key, framing, metadata and padding costs. Monitor per-device wear and uneven traffic.

Little's law gives 120 outstanding requests at 1.5M IOPS and 80 µs mean service time. A single serial stream at that latency reaches 12,500 IOPS. Four such drives offer a hypothetical aggregate 6M IOPS before mixed workloads and tail constraints. Measure raw SPDK perf and fio baselines. Explore 80–95% of device read IOPS and 70–90% sequential write bandwidth in separate saturation tests. Keep those distinct from latency-qualified throughput.

## Client latency contract to test

Target 5–10M ops/s per server subject to workload and hardware. Sweep offered load to find the highest sustained rate meeting GET P50 <100 µs, P99 <250 µs, P99.9 <500 µs and P99.99 <1 ms. Optimize P99 first. Exploratory local targets include a cached GET below 1 µs and CPU cost below 2 µs per operation.

| Illustrative GET budget | µs |
|---|---:|
| Network round trip | 35 |
| Parse | 3 |
| Routing and waiting | 12 |
| Index | 2 |
| Submission | 3 |
| Device | 165 |
| Completion and reply | 10 |
| Margin | 20 |
| Total | 250 |

Component percentiles do not add. Measure scheduled arrival through complete reply on the client. Start at 50–65% of measured sustainable mixed device throughput. Test an initial 70/20/10 split of outstanding I/O for foreground reads, writes and maintenance. Adjust dynamically using queue delay, free segments, cleaner debt and device latency. Guarantee maintenance progress and explicitly count admission failures.

## Reproducible comparison

1. Record commit, toolchain, kernel, firmware, drive fill, CPU pinning, power settings, memory, topology, client hardware, network, replication, restart state and durability. Compare equivalent guarantees and features. Report unmatched configurations separately.
2. Use a common open-loop generator with RESP and Aerospike adapters. Cross-check with [asbench](https://github.com/aerospike/aerospike-benchmark). Use independent clients with spare capacity. Time from intended arrivals to avoid coordinated omission.
3. Precondition drives, preload the population, warm caches and sustain overwrites until cleaning is active. Include cold reads, misses and simultaneous expiry. Publish seeds, raw HDR histograms and time series.
4. Sweep 100M, 1B, 10B and 100B keys, 64 B–8 KiB values, uniform, Zipfian and hotspot traffic, 100/0, 95/5, 85/15 and 50/50 mixes, 25/50/75/90% fill, async/periodic/durable writes, absent/uniform/bursty TTL and 10 min/6 h/72 h durations. Run representative cases first.
5. Report GET and mutation percentiles separately through P99.99, batch latency, errors, rejections, timeouts, achieved versus offered load, CPU, RSS, bytes/key, amplification, SSD wear and recovery time. Reject runs with growing backlogs or hidden drops. Publish hardware cost per billion live records at the same qualified load.

### Reading the client load counters

See the [GET comparison](get.md#client-measurements) for examples with uniform and hot-set traffic. The [two-host SPDK trials](network.md#two-host-spdk-comparison) split GET dispatch delay into time occupied by a preceding request on the same connection and all other delays before sending.

The [latency client](../tools/latency.cpp) prints a `LOAD` row after the last verified response. Divide `in_window` by the requested duration in seconds for achieved operations/s within the schedule. Subtract it from `completed` to count operations still outstanding or undispatched at the deadline. The `drain_ns` field measures the delay from that deadline until the last reply, or zero when every reply arrived in time. Preloading, startup lead time and thread teardown are excluded. All verified operations count toward the latency distributions, including late completions. A run can catch up by the end and still have poor P99. Check dispatch delay alongside round-trip time.

## Initial client measurements

[Raw cloud results](results/gce-local-ssd.txt) from a disposable us-central1-a n2-standard-8 with one local NVMe SSD, Ubuntu 24.04 and ext4. The client and server shared a host, with separate CPU sets. The four-shard server used ordinary file I/O and the OS page cache. Each mode used 1,000 preloaded 128-byte values, four TCP connections, 5,000 scheduled operations/sec and ten seconds of traffic. Each mode completed 42,547 reads and 7,453 updates with zero rejected commands. No checkpoint ran. The separate O_DIRECT storage benchmark had a 667 µs GET P99.

| Mode | GET P50 | GET P99 | SET P99 | GET dispatch lag P99 | GET RTT P99 |
|---|---:|---:|---:|---:|---:|
| Buffered | 82 µs | 166 µs | 167 µs | 41 µs | 140 µs |
| Periodic, synchronous flush | 83 µs | 2,318 µs | 2,265 µs | 1,505 µs | 1,303 µs |
| Durable | 100 µs | 4,071 µs | 5,038 µs | 3,625 µs | 2,540 µs |

Only buffered mode met the proposed 250 µs GET P99 in this run. The data set fits in cache, so these numbers do not estimate random NVMe access latency. Docker on macOS showed substantial scheduling outliers, including 77 ms GET P99 in one Python periodic run. The native client measures intended arrivals separately from socket RTT. Both dispatch lag and RTT warrant tracking. The client has one outstanding request per connection. It catches up after stalls, which can create bursts.

## Background periodic publication

[Raw follow-up results](results/gce-async-periodic.txt) from a second storage VM with the same machine class, Linux filesystem, CPU allocation, client schedule and workload. The file-backed periodic mode now seals an extent and publishes it using a separate handle. Measurements used the code in commit 13573aa, before subsequent pressure and startup safeguards.

| Mode and duration | GET P50 | GET P99 | GET P99.9 | SET P99 |
|---|---:|---:|---:|---:|
| Buffered, 10 seconds | 67.7 µs | 124.9 µs | 201.5 µs | 129.3 µs |
| Periodic, 10 seconds | 63.7 µs | 126.6 µs | 174.8 µs | 128.9 µs |
| Durable, 10 seconds | 75.3 µs | 3,129.3 µs | 6,668.3 µs | 4,292.6 µs |
| Periodic, 10 minutes | 68.0 µs | 142.8 µs | 210.2 µs | 145.2 µs |

The 10-minute periodic run used 16,384 pages per shard to trigger reclamation. It completed 2,550,753 GETs and 449,247 SETs at 5,000 scheduled operations/second with 32 completed bank copies and no rejected commands. The server counted 406,077 pages written and 70,639,253 logical mutation bytes, approximately 23.55× engine write amplification. The counters include preload and exclude shutdown. A periodic flush generally seals a sparsely populated 4 KiB page and writes a separate commit page, which is costly at low per-shard rates.

The short periodic result improved over the synchronous run. Variation in the control modes shows that host and scheduling differences also matter. The long run uses the same 1,000-key working set. These cache-friendly loopback measurements use the Linux file backend. PCIe and remote-client performance require separate benchmarks. Periodic acknowledgements may be lost before publication. Durable acknowledgements retain both barriers.

## Small writes and flush intervals

[Raw interval comparison](results/docker-flush-interval.txt) from a separate ARM64 Linux Docker experiment. Reproduce with `docker run --rm -v "$PWD:/src:ro" towerdb-linux bash /src/ci/interval.sh` after building the Linux image. Each run used 4 shards, 4 clients, 1,000 preloaded keys and 50,000 scheduled operations at 5,000/sec. The client verified every reply. Counters include the preload and a 500 ms drain period. No checkpoint ran.

| Periodic interval | 4 KiB pages written | Engine amplification | GET P99 |
|---|---:|---:|---:|
| 10 ms | 6,783 | 20.95× | 511 µs |
| 100 ms | 880 | 2.72× | 463 µs |

For 1,326,124 logical bytes in each run, the longer interval saved about 87% of host page writes. It also exposes more acknowledged data to loss. These are separate short runs on Docker. Use them to evaluate packing efficiency. The scheduler and backing device differ from the cloud test.

## Direct I/O with 8 KiB values

[Client percentiles and INFO counters](results/gce-readpath.txt) from eight short trials on one Google Compute Engine N2-standard-8 with a fresh ext4 Local SSD, Ubuntu 24.04 and Linux O_DIRECT. Both server builds used the same client from 1b8bc66. Each mode ran d2e988d, 1b8bc66, 1b8bc66, d2e988d in that order. Each trial used fresh files, four shards on CPUs 0–5, four loopback clients on CPUs 6–7, 4,096 preloaded keys and 8,192-byte values. A seeded 85/15 mix scheduled 1,000 requests/s for 12 seconds per trial. Each trial completed 10,245 GETs and 1,755 SETs. No commands were rejected and no checkpoints ran.

| Mode | Server | GET P99, runs 1 / 2 (µs) | SET P99, runs 1 / 2 (µs) | Pages read during 2 s idle, runs 1 / 2 |
|---|---|---:|---:|---:|
| Periodic 10 ms | d2e988d | 2,081 / 1,987 | 2,257 / 2,220 | 7,776 / 7,776 |
| Periodic 10 ms | 1b8bc66 | 675 / 426 | 1,067 / 577 | 0 / 0 |
| Durable | d2e988d | 65,470 / 1,788 | 76,677 / 3,228 | 7,752 / 7,587 |
| Durable | 1b8bc66 | 414 / 411 | 3,301 / 3,232 | 0 / 0 |

P99 includes client scheduling delay. The first baseline durable run had a GET dispatch P99 of 61.67 ms and an RTT P99 of 4.86 ms. The second had 24 µs and 1.78 ms respectively. The high variability makes a single speedup ratio misleading. The 250 µs GET P99 target remains open in both modes. These trials exclude TLS, remote networking, physical PCIe bypass and sustained reclamation.

The updated server counted 36,008 pages read in each trial through the first INFO, including preload. Eight startup pages plus three pages per operation account for the total. An overwrite reads its previous record to check the full key. Subsequent INFO after two idle seconds showed zero extra reads for this TTL-free workload. The [locator changes](storage.md#in-memory-read-hints) combine the three pages in a single GET transfer and skip persistent keys in expiry sweeps. Engine counters measure pages requested by TowerDB, independently of physical drive traffic.

### Reproduce

On an isolated eight-vCPU Linux host with CMake, g++, Python 3, redis-cli and a fresh empty scratch directory on an O_DIRECT-capable filesystem, run from a clean checkout of 1b8bc66. Use a new directory for every run. The server binds to loopback port 6380.

```sh
mkdir previous
git archive d2e988d -- src tools CMakeLists.txt tests | tar -xf - -C previous
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 4
cd build
bash ../ci/readpath.sh /path/to/empty/scratch
```

The [comparison script](../ci/readpath.sh) also runs a separate direct I/O durable restart test. All 768 acknowledged mutations were verified across three SIGKILLs on this VM. The OS and SSD remained powered throughout. The GCE wrapper accepts `TOWER_COMPARE=1` on a disposable VM and formats its blank local scratch device with explicit opt-in. The manual steps above use an existing mounted filesystem.

## Hardware checksums and the page cache

**Only the fully warm cache reached the 250 µs GET P99 target in these trials.** Direct I/O remained enabled in every case. The largest cache served all 36,000 requested data pages per run from RAM, including overwrite checks. The eight backend reads were the two startup pages on each of four shards. With the smaller cache, 9,012 pages hit RAM (25.03%) and the rest required storage. The server still wrote all mutations and waited for both flushes in durable mode.

[Client percentiles, CPU timings and page counters](results/gce-cache.txt) cover 16 trials on a fresh n2-standard-8 with one Google Cloud Local SSD. The [8 KiB direct I/O protocol](#direct-io-with-8-kib-values) was repeated with the same four-client, four-shard setup, 4,096 preloaded keys and 1,000 scheduled operations per second. Each trial used fresh files and ran for 12 seconds. In each mode the order was baseline, new without cache, 4 MiB, 24 MiB, then the reverse. All 192,000 measured requests completed with zero rejections and zero checkpoints. The baseline was 0df7e00. All other cases and the client used 9b568b9. The subsequent TTL scheduling change in bb00d95 was tested separately with [expiring records](operations.md#cache-and-expiration-regression-tests).

| Mode | Build and cache per shard | GET P99 in µs, runs 1 / 2 | SET P99 in µs, runs 1 / 2 | Backend pages read per run |
|---|---|---:|---:|---:|
| Periodic | Baseline, off | 642.0 / 425.5 | 859.1 / 597.0 | 36,008 |
| Periodic | New, off | 452.6 / 398.3 | 704.5 / 538.6 | 36,008 |
| Periodic | New, 4 MiB | 422.9 / 409.6 | 589.8 / 571.4 | 26,996 |
| Periodic | New, 24 MiB | 170.2 / 173.3 | 421.9 / 368.6 | 8 |
| Durable | Baseline, off | 446.5 / 425.0 | 3,346.4 / 3,334.1 | 36,008 |
| Durable | New, off | 430.6 / 409.1 | 3,239.9 / 3,285.0 | 36,008 |
| Durable | New, 4 MiB | 400.9 / 421.9 | 2,969.6 / 3,117.1 | 26,996 |
| Durable | New, 24 MiB | 193.3 / 175.6 | 3,244.0 / 2,998.3 | 8 |

The checksum microbenchmark applied a varying XOR to one input byte per iteration for 20,000 iterations. CRC32C over 8,192 bytes took a mean of 19.829 µs using the portable table and 0.903 µs using the accelerated implementation. Both produced the same digest. Client P99 varied across repeat trials, so the checksum microbenchmark alone cannot predict client latency.

The 24 MiB configuration uses 96 MiB of cache data across the server for a 32 MiB logical value set. Preload writes populated that cache. The trials used unencrypted loopback traffic, a small working set, low offered load and no physical PCIe bypass. Test misses, remote clients, sustained cleaning, higher offered rates and a realistic popularity distribution before extrapolating. The [durability tradeoffs](server.md#options-and-semantics) still apply.

To reproduce, use the [direct I/O setup](#reproduce) from a checkout of 9b568b9 with 0df7e00 as the archived baseline and run `TOWER_COMPARE=cache bash ../ci/readpath.sh /path/to/empty/scratch` from the build directory. This variant also checks cached durable recovery over three process kills.

## Uncached durable reads and writes

[Google Cloud trial data](results/gce-durable.txt) cover ten 12-second trials on one Ubuntu 24.04 n2-standard-8 VM with an ext4 Local SSD. Each trial used four file-backed shards, O_DIRECT, durable acknowledgments, a fresh database and no TowerDB cache. The server ran on CPUs 0–5 and four loopback clients ran on CPUs 6–7. The client preloaded 4,096 keys with 8 KiB values and scheduled 3,000 operations/s. A seeded 85/15 mix produced 30,630 GETs and 5,370 SETs per trial. Each trial counted 108,008 backend page reads, zero rejections and zero checkpoints. These measurements bypass the OS file page cache but use the Linux storage stack. They exclude TLS and remote networking.

Previous is 087f08f. Default is 7686862 with both new options off. Overlap enables [independent GETs during commit](storage.md#durable-read-overlap), Prefill writes the new files in full before serving requests, and Both enables both options. The client used 7686862 throughout. The first run followed table order and the second reversed it. P99 includes dispatch lag. Each cell gives runs 1 / 2.

| Server | GET P99 (µs) | SET P99 (µs) | GETs during commit | Startup (ms) |
|---|---:|---:|---:|---:|
| Previous | 1,710.1 / 874.5 | 2,920.4 / 1,964.0 | 0 / 0 | 67 / 67 |
| Default | 1,695.7 / 888.8 | 2,875.4 / 2,064.4 | 0 / 0 | 66 / 67 |
| Overlap | 579.6 / 431.1 | 2,334.7 / 1,851.4 | 2,182 / 2,056 | 66 / 68 |
| Prefill | 466.9 / 459.8 | 778.2 / 771.1 | 0 / 0 | 1,357 / 1,355 |
| Both | 419.8 / 407.6 | 790.5 / 768.0 | 1,133 / 1,146 | 1,362 / 1,356 |

The combination kept GET P99 between 408 and 420 µs and SET P99 between 768 and 791 µs. It had the lowest GET P99 of the five configurations in both rounds. Prefill alone produced similar SET P99s of 778 and 771 µs and GET P99s of 467 and 460 µs. It is the simpler option if the startup write is affordable. With both options, 1,133 and 1,146 reads started during publication, about 3.7% of GETs. Even with both options, GET P99 missed the 250 µs target. GET P99.9 measured 647 and 507 µs. The two short trials per configuration cannot establish sustained throughput.

Startup measures the time from just before launching the server until two successive PING checks succeeded, with approximately 50 ms polling granularity. Prefill writes an extra 512 MiB per database here (four 32,768-page files). This initialization traffic is outside the foreground write counters and the timed load. The cost scales with provisioned capacity. Evaluate startup time, filesystem free space and drive endurance before enabling prefill on large volumes. GETs during commit count queued reads admitted while the helper was active.

### Linux container comparison

[ARM64 Linux Docker trial data](results/docker-durable.txt) use the same commands and revisions on temporary container files. The second Previous run reached 273.2 ms scheduled GET P99 with 272.1 ms dispatch P99 and 5.3 ms RTT P99. The load generator fell far behind schedule. The large variation across trials makes this environment unsuitable for ranking configurations by a single P99. The results are included to show that variability.

| Server | GET P99 (µs) | SET P99 (µs) | GETs during commit | Startup (ms) |
|---|---:|---:|---:|---:|
| Previous | 2,375.7 / 273,154.0 | 3,629.1 / 273,154.0 | 0 / 0 | 68 / 60 |
| Default | 13,582.3 / 2,871.3 | 15,073.3 / 4,538.4 | 0 / 0 | 61 / 65 |
| Overlap | 2,814.0 / 5,775.4 | 4,456.4 / 5,414.9 | 2,808 / 2,777 | 60 / 66 |
| Prefill | 460.3 / 11,305.0 | 999.4 / 15,073.3 | 0 / 0 | 635 / 822 |
| Both | 528.4 / 1,349.6 | 1,468.4 / 6,053.9 | 596 / 927 | 633 / 809 |

### Reproduce the durable comparison

Use an isolated Linux test host with at least eight available CPUs numbered 0–7, CMake, g++, Python 3, redis-cli, taskset and an empty disposable filesystem with O_DIRECT support. Run from a clean checkout of the reporting revision, which includes the 7686862 server and client. The script creates ten separate databases under the supplied directory, leaves the files available for inspection and needs port 6380 on loopback.

```sh
mkdir previous
git archive 087f08f -- src tools CMakeLists.txt tests | tar -xf - -C previous
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 4
cd build
set -o pipefail
bash ../ci/durable.sh /path/to/empty/scratch | tee durable.log
python3 ../ci/durable_report.py durable.log
```

[The report tool](../ci/durable_report.py) checks case order, workload, cache settings, page counts, sample counts, rejections and checkpoints. The [GCE wrapper](../ci/gce-test.sh) supports `TOWER_COMPARE=durable` on a disposable VM with a new blank local scratch disk. It requires a separate explicit opt-in to format the disk. The manual steps above use a mounted filesystem.

## Uncached GET latency breakdown

[Raw trial measurements](results/gce-profile.txt) cover 16 runs on one Google Cloud N2-standard-8 VM with one NVMe Local SSD, ext4 and Linux O_DIRECT. This was the file backend. The client used TCP loopback. The server had CPUs 0–5, four shards, durable acknowledgment, prefill and read overlap. Each trial started with a fresh database and the TowerDB cache disabled. No checkpoint ran and the server rejected no commands.

The same [client](../tools/latency.cpp) preloaded 4,096 keys then scheduled 3,000 requests/s over 12 seconds on four connections. Each trial verified 30,630 GETs and 5,370 SETs from the seeded 85/15 workload. The large value occupies three pages including the record header and key. The 128-byte value fits in one page. GETs and overwrites fetch the old record. Expected backend page reads are 108,008 and 36,008 respectively, including eight startup reads per trial.

The first pass used the order shown below. The second reversed it. Each pair shows pass one then pass two. P99 includes dispatch lag. Average server vCPUs use the process user and system ticks divided by elapsed time over the full client invocation, including preload and the 300 ms start delay. CPU excludes prefill. The figures describe short trials on one machine.

| Label | Build and options added to the shared settings |
|---|---|
| previous | `7aef733` |
| default | `46c3db6` with revised RESP reply buffering, profiling and polling disabled |
| profile | `46c3db6 --profile-get` |
| short | `46c3db6 --profile-get --poll-us 500` |
| long | `46c3db6 --profile-get --poll-us 5000` |
| poll | `46c3db6 --poll-us 5000` |

Polling also pins the network thread. The measurements combine those effects. Comparing previous and default tests the complete build change. The profile and long rows isolate the combined polling and pinning change while keeping instrumentation on. The default and poll pair checks that change with instrumentation off.

| Value (B) | Server | GET P99 (µs) | SET P99 (µs) | Server vCPU |
|---:|---|---:|---:|---:|
| 8192 | previous | 986.1 / 691.2 | 2347.0 / 1722.4 | 0.26 / 0.28 |
| 8192 | default | 830.5 / 511.5 | 2334.7 / 1509.4 | 0.26 / 0.28 |
| 8192 | profile | 395.3 / 703.5 | 754.7 / 1738.8 | 0.25 / 0.28 |
| 8192 | short | 388.1 / 531.5 | 823.3 / 1355.8 | 2.21 / 2.19 |
| 8192 | long | 355.3 / 523.3 | 813.1 / 1759.2 | 3.92 / 3.87 |
| 8192 | poll | 324.1 / 668.7 | 686.1 / 1990.7 | 3.95 / 3.85 |
| 128 | profile | 369.2 / 494.6 | 707.6 / 1196.0 | 0.25 / 0.25 |
| 128 | long | 359.4 / 363.0 | 902.1 / 787.5 | 4.03 / 4.03 |

**Keep polling off by default.** With profiling off and 8 KiB values, the 5 ms window lowered GET P99 from 830.5 to 324.1 µs on pass one and raised it from 511.5 to 668.7 µs on pass two. The server consumed about 14–15 times as much CPU. The updated server without polling beat the previous build in both passes, but the variation between passes was larger than the improvement. The data do not establish a repeatable speedup from reply buffering alone.

### Where slow GETs spent time

In **every** profiled 8 KiB run, over 1% of GETs spent at least 250 µs in the backend transfer alone. Across all six runs that was 13,039 of 183,780 GETs (7.1%). Transfer time includes the direct read, the copy into the caller's buffer and scheduling delays during that interval. This limits what further socket tuning can achieve on this setup. A [follow-up comparison](nvme.md#google-cloud-virtual-pcie-results) tested SPDK and Linux direct I/O on the same virtual NVMe namespace. A physical NVMe drive and a separate client host remain to be tested.

The following percentiles show each pass separately. Counts, shares and means pool both passes per row (61,260 GETs). A slow GET here means at least 250 µs from submission to reply pickup on the server. The final column includes both client and server work outside that span plus TCP over loopback, averaged across **all** GETs. See [timing definitions](server.md#get-timing-and-polling).

| Value (B) | Server | Transfer P99 (µs) | Server P99 (µs) | Transfers ≥250 µs | Slow GETs | Transfer share of slow time | Mean RTT outside span (µs) |
|---:|---|---:|---:|---:|---:|---:|---:|
| 8192 | profile | 259.1 / 452.1 | 320.0 / 575.5 | 4546 | 23219 | 80.5% | 54.2 |
| 8192 | short | 269.3 / 380.4 | 317.4 / 447.5 | 4420 | 14999 | 85.4% | 41.9 |
| 8192 | long | 263.7 / 385.0 | 293.4 / 438.3 | 4073 | 9295 | 89.3% | 38.9 |
| 128 | profile | 201.2 / 344.1 | 270.3 / 413.7 | 863 | 3179 | 77.1% | 48.9 |
| 128 | long | 266.8 / 288.8 | 297.5 / 309.2 | 793 | 1059 | 88.0% | 33.8 |

For slow GETs only, these are **mean microseconds per request** in each stage. The stages add to the total before rounding. Each configuration has its own set of slow requests, so a change in the mean also reflects which requests remained over budget.

| Value (B) | Server | Queue | Transfer | Execution | Batch | Pickup | Total |
|---:|---|---:|---:|---:|---:|---:|---:|
| 8192 | profile | 29.6 | 240.1 | 5.7 | 0.8 | 22.2 | 298.4 |
| 8192 | short | 29.3 | 246.8 | 6.2 | 0.7 | 6.2 | 289.2 |
| 8192 | long | 18.2 | 261.6 | 5.6 | 1.1 | 6.5 | 293.0 |
| 128 | profile | 40.5 | 240.4 | 4.4 | 1.8 | 24.8 | 311.8 |
| 128 | long | 31.4 | 319.6 | 3.2 | 2.3 | 6.5 | 363.0 |

### Reproduce the GET breakdown

On an isolated Linux test host with CPUs 0–7 available, extract the two binary revisions into a new directory as shown below. Install the same tools as for the [durable comparison](#reproduce-the-durable-comparison). Supply an empty scratch filesystem supporting O_DIRECT with more than 8 GiB free. Each case leaves four 128 MiB files for inspection. Reserve TCP loopback port 6380.

```sh
# Start in this reporting checkout
mkdir -p build-profile/previous
git archive 46c3db6 -- src tools CMakeLists.txt tests ci | tar -xf - -C build-profile
git archive 7aef733 -- src tools CMakeLists.txt tests | tar -xf - -C build-profile/previous
cmake -S build-profile -B build-profile/build -DCMAKE_BUILD_TYPE=Release
cmake --build build-profile/build --parallel 4
cd build-profile/build
set -o pipefail
bash ../ci/profile.sh /path/to/empty/scratch | tee profile.log
python3 ../../ci/profile_report.py profile.log
```

[The validator](../ci/profile_report.py) checks run order, options, sample counts, reads, full-size writes, CPU accounting presence, client time sums and both sets of stage totals. Use `python3 ci/profile_report.py docs/results/gce-profile.txt` from the repository root to regenerate the three tables without any storage workload. The optional GCE wrapper accepts `TOWER_COMPARE=profile` with its separate scratch disk formatting opt-in.

## Single-shard SPDK reactor comparison

TowerDB `ceeb0a8` ran on a Google Cloud N2-standard-8 VM with Ubuntu 24.04, SPDK 25.05, and a single [virtual PCIe NVMe controller](nvme.md#google-cloud-virtual-pcie-results) for a new 375 GiB Local SSD. The controller stayed bound to `uio_pci_generic` throughout the trials. The Linux client used TCP loopback on CPUs 6–7. The server could use CPUs 0–3. Each reactor used CPU 0. The worker mode pinned the shard to CPU 0 and ran a separate socket thread.

All runs used durable writes, one shard, 4,096 numbered keys, 8 KiB values, a seeded 85/15 workload and `--profile-get`. The TowerDB page cache was off. No checkpoint ran and no command was rejected. The client verified every reply. Each timed load lasted eight scheduled seconds. Each connection kept at most one command outstanding, so a client falling behind waited for earlier requests before it could send later ones. The actual elapsed time can exceed the schedule.

| Mode | Additional server arguments | Behavior |
|---|---|---|
| worker | None | Original socket thread and storage worker, synchronous reads and grouped durable commits |
| inline | `--reactor` | Socket thread executes commands synchronously and commits each durable command |
| async | `--reactor --read-depth 8` | Up to eight independent SPDK GETs in flight |
| poll | `--reactor --read-depth 8 --poll-us 1500` | Same concurrent reads, plus a 1.5 ms socket polling window after activity |

Each pair shows the first pass in table order and the second pass in reverse order. Each server process ran the lower load first (four connections, 6,830 GETs, 1,170 SETs), then the higher load (16 connections, 30,639 GETs, 5,361 SETs). The database remained on the same namespace across restarts. Replay ran before each server became ready. Each client invocation preloaded every key before timing began. Average vCPUs use server process ticks divided by time over the full client invocation, including the preload and 300 ms start delay. The figures exclude replay.

GET and SET P99 measure **scheduled arrival through verified response**. GET RTT measures send through receipt. Dispatch lag measures scheduled arrival through send. Separate percentiles cannot be added or subtracted. These short trials do not establish sustainable throughput.

### 1,000 scheduled requests per second

| Mode | GET P99 (µs) | GET RTT P99 (µs) | Dispatch P99 (µs, GET) | SET P99 (µs) | Server vCPU |
|---|---:|---:|---:|---:|---:|
| worker | 532.5 / 4,173,332.5 | 505.9 / 24,838.1 | 51.4 / 4,169,138.2 | 1,923.1 / 4,169,138.2 | 0.32 / 0.84 |
| inline | 410.6 / 560.1 | 373.8 / 529.4 | 48.4 / 47.0 | 1,091.6 / 2,441.2 | 0.32 / 0.41 |
| async | 394.8 / 355.3 | 356.9 / 325.6 | 49.4 / 47.7 | 1,837.1 / 537.6 | 0.31 / 0.30 |
| poll | 318.5 / 335.4 | 285.2 / 298.5 | 47.1 / 53.4 | 511.0 / 1,041.4 | 0.97 / 0.97 |

### 4,500 scheduled requests per second

| Mode | GET P99 (µs) | GET RTT P99 (µs) | Dispatch P99 (µs, GET) | SET P99 (µs) | Server vCPU |
|---|---:|---:|---:|---:|---:|
| worker | 4,157.4 / 781,189.1 | 3,948.5 / 7,282.7 | 609.3 / 774,897.7 | 4,149.2 / 778,043.4 | 0.96 / 1.00 |
| inline | 7,045.1 / 2,027.5 | 3,297.3 / 1,871.9 | 3,493.9 / 45.8 | 9,076.7 / 2,465.8 | 0.84 / 0.82 |
| async | 805.9 / 731.1 | 764.9 / 703.5 | 48.3 / 40.6 | 1,474.6 / 969.7 | 0.82 / 0.81 |
| poll | 674.8 / 1,323.0 | 656.4 / 1,089.5 | 43.4 / 54.7 | 1,099.8 / 2,029.6 | 0.96 / 0.97 |

### Reading the results

**The second worker pass stalled.** At the lower load, its client GET P99 reached 4.17 seconds. Dispatch lag P99 was 4.17 seconds and RTT P99 was 24.84 ms. A client with a single outstanding request accumulated a backlog. There was also delay inside the server. Of 24.91 seconds summed over 6,830 GETs, 17.64 seconds were spent waiting for the worker and 5.67 seconds waiting for the rest of the batch and publication. Transfer P99 was 293 µs. The measurements cannot establish what triggered this stall. The higher load also accumulated substantial dispatch lag. Both trials are included. A speedup ratio against these outliers would be misleading.

At 4,500 scheduled requests/s the synchronous reactor showed substantial variability, including a pass with 3.49 ms dispatch P99. The concurrent version without extra polling kept GET dispatch P99 below 50 µs and scheduled GET P99 below 810 µs in both passes. It used all eight read slots, with 11 and 19 admissions finding the pool full. The 1.5 ms polling window used nearly a full vCPU even at the lower load and produced slower GET P99 on the second high-load pass than the concurrent mode without polling.

At 1,000 scheduled requests/s, the [single-shard reactor](server.md#single-shard-reactor) reached a peak of only two or three occupied read slots with concurrent I/O. Enabling polling produced the best scheduled GET P99 in each pass on this VM, but both measurements exceeded the 250 µs target. An async transfer interval includes time until the reactor observes the completion. This can overlap other work. The server histograms cannot be interpreted as physical device service times.

These are comparisons of complete server modes. The worker can group writes, while the reactor publishes each durable command separately. The short tests omit remote networking, TLS, large working sets, checkpointing and host power interruption.

### Independent repeat

A fresh N2-standard-8 VM with a new Local SSD ran a shorter [paired comparison](results/gce-reactor-pair.txt) after the first VM's worker stall. The repetition used binaries rebuilt from the same C++ sources, the same SPDK release, and identical load settings. The order was async, worker, worker, async. This places the worker in the middle so it never starts with an empty database or with the longest replay. Each pair below still lists pass one then pass two. The repeat added 176,000 timed requests.

#### 1,000 scheduled requests per second

| Mode | GET P99 (µs) | GET RTT P99 (µs) | Dispatch P99 (µs, GET) | SET P99 (µs) | Server vCPU |
|---|---:|---:|---:|---:|---:|
| async | 302.6 / 309.2 | 281.6 / 287.2 | 34.8 / 34.8 | 467.5 / 470.5 | 0.24 / 0.29 |
| worker | 377.9 / 371.2 | 358.9 / 347.6 | 32.8 / 34.7 | 536.6 / 534.5 | 0.33 / 0.33 |

#### 4,500 scheduled requests per second

| Mode | GET P99 (µs) | GET RTT P99 (µs) | Dispatch P99 (µs, GET) | SET P99 (µs) | Server vCPU |
|---|---:|---:|---:|---:|---:|
| async | 601.1 / 592.9 | 594.9 / 584.7 | 31.9 / 30.5 | 618.5 / 559.1 | 0.80 / 0.80 |
| worker | 1,583.1 / 1,495.0 | 1,531.9 / 1,437.7 | 30.7 / 30.9 | 1,914.9 / 2,187.3 | 0.92 / 0.92 |

At the higher load, async GET P99 fell by **62.0% and 60.3%** relative to the worker in the corresponding passes. It used all eight read slots in both passes. Client GET dispatch P99 stayed below 32 µs in all four high-load runs here. Average server CPU over each invocation was about 0.80 vCPU for async and 0.92 for the worker. The lower-load GET P99 reductions were 19.9% and 16.7%.

Across both VMs, async GET P99 ranged from 303 to 395 µs at 1,000 scheduled requests/s and from 593 to 806 µs at 4,500. The first VM's large stall did not recur. Its cause is still unknown. The repeat supports trying `--reactor --read-depth 8` on an isolated uncached SPDK shard under load. It gives no evidence that one depth is optimal for every workload. The worker remains the default. The 250 µs client target is still open.

### Reproduce the reactor comparison

[Raw measurements](results/gce-reactor.txt) include the client histograms and cumulative server INFO counters. Each process produces two snapshots. The higher-load server percentiles include both workloads. The tables above use the client results for each individual load. [The validator](../ci/reactor_report.py) checks run order, the fixture, commit progression, concurrency limits, counter differences, request counts and timing sums.

```sh
python3 ci/reactor_report.py docs/results/gce-reactor.txt
```

For a new experiment use an isolated eight-vCPU Linux host and the [SPDK setup](nvme.md#same-device-comparison). Build `towerd` and `latency` in Release mode with `TOWER_SPDK=ON`. Start with a freshly initialized **disposable** TowerDB namespace on its own controller, then stop the server. Keep the port and CPUs above available. The [script](../ci/reactor.sh) reopens that raw namespace, overwrites all benchmark keys and retains the data between runs. It does not initialize or rebind devices.

```sh
cd build
set -o pipefail
bash ../ci/reactor.sh "$transport" | tee reactor.log
python3 ../ci/reactor_report.py reactor.log
```

The narrower two-mode repeat uses the same requirements on a new scratch fixture. Use the script from `e9466f0` or later and run the following commands in the build directory.

```sh
bash ../ci/reactor.sh "$transport" pair | tee repeat.log
python3 ../ci/reactor_report.py --pair repeat.log
```

To regenerate the independent repeat tables without accessing any storage device, run `python3 ci/reactor_report.py --pair docs/results/gce-reactor-pair.txt` from the checkout root.

## Hot and cold GET workload

The [latency client](../tools/latency.cpp) accepts two optional trailing integers for a synthetic skewed distribution. For example, on an isolated local test server with capacity for the fixture, run the following command. This replaces all 4,096 numbered benchmark keys.

```sh
./build/latency 6380 16 4500 8 4096 8192 128 90
```

Here 16 connections schedule 4,500 requests/s in aggregate for eight seconds. Values are 8 KiB. For both GET and SET, 90% of requests target the first 128 keys and 10% target the other 3,968. Selection within each group is uniform up to random integer rounding. Both groups must be nonempty and the hot percentage must be between 1 and 99. Omit both trailing arguments for the original uniform workload. Independent seeded draws preserve the original sequence of reads and writes for each client. The distribution is a synthetic example of concentration on popular keys. It does not model an observed adtech trace.

`GET_HOT` and `GET_COLD` group requests by key range. A cold key can be cached and a hot key can miss. Each client verifies the reply for its numbered key. SETs rewrite the same value, so the [separate versioned checks](operations.md#single-shard-reactor-recovery) test stale reads. Client latency runs from scheduled arrival through verified response, including time queued behind a previous request on the same connection. The client also reports dispatch lag, round-trip latency and additive time sums for each group.

The [comparison script](../ci/reactor.sh) restarts the server with caching off, 4 MiB and 64 MiB, then repeats in reverse order. Each server receives a 1,000 requests/s load from four clients followed by 4,500 requests/s from 16 clients. Each load preloads every key before timing. The 128 frequently accessed records occupy 1.5 MiB of three-page extents. All 4,096 live extents occupy 48 MiB. Overwrites allocate new pages, old versions can remain resident, and a cache set can fill before the whole pool does. Even the larger cache can miss.

For each pass the low load has 6,197 hot GETs, 633 cold GETs and 1,170 SETs. The high load has 27,630 hot GETs, 3,009 cold GETs and 5,361 SETs. Across six starts that gives 264,000 timed requests and 49,152 additional preload writes. The [validator](../ci/reactor_report.py) checks the workload, group counts and timing sums, server counters, commit progression and run order. It differences the cumulative `async_gets` counter for each load and divides by timed GETs. In this fully populated fixture every primary candidate is a three-page record. Cache page counters also include reads performed by overwrites.

To reproduce on a blank, initialized **disposable** PCIe fixture, follow the [same setup and precautions](#reproduce-the-reactor-comparison). From the Release build directory run the following commands. The comparison requires enough capacity to avoid cleaning during both passes.

```sh
set -o pipefail
bash ../ci/reactor.sh "$transport" skew | tee skew.log
python3 ../ci/reactor_report.py --skew skew.log
```

A [local RAM-backed NVMe/TCP alternative](nvme.md#nvmetcp-keep-alives) exercises the same protocol without a physical controller.

## Virtual PCIe cache comparison

[Raw measurements](results/gce-reactor-skew.txt) cover two passes of the [hot and cold workload](#hot-and-cold-get-workload). The server and client sources match [f29a540](https://github.com/nphase/towerdb/commit/f29a5403aa5b424b06c02e437a8475b04809569e). One Google Cloud N2-standard-8 VM ran Ubuntu 24.04 and SPDK 25.05 on a fresh 375 GiB NVMe Local SSD through the guest's virtual PCIe controller. Each server used a single shard, eight asynchronous slots, durable acknowledgments, GET profiling and no extra socket polling. Server CPUs were restricted to 0–3 and the TCP loopback clients to 6–7.

The two numbers in each cell are pass one and pass two. The second pass reversed cache-size order. All P99 latencies include client dispatch lag. Each process began with an empty TowerDB page cache after replay. Preloading writes populated the cache before timed traffic. No commands were rejected and no checkpoints ran. The run completed 88,338 individual durable SETs including preloads. These short trials exclude physical power cuts, remote networking, TLS and large working sets.

### 1,000 scheduled requests per second

| Cache | GET P99 (µs) | Hot GET P99 (µs) | Cold GET P99 (µs) | SET P99 (µs) | GETs sent to NVMe |
|---|---:|---:|---:|---:|---:|
| Off | 353.3 / 328.7 | 347.6 / 323.6 | 403.5 / 345.1 | 544.8 / 485.4 | 100.00% / 100.00% |
| 4 MiB | 319.0 / 329.2 | 270.3 / 294.9 | 372.2 / 391.7 | 491.0 / 499.7 | 12.06% / 12.06% |
| 64 MiB | 305.2 / 311.8 | 265.7 / 270.3 | 388.1 / 403.5 | 485.4 / 480.8 | 5.53% / 5.53% |

### 4,500 scheduled requests per second

| Cache | GET P99 (µs) | Hot GET P99 (µs) | Cold GET P99 (µs) | SET P99 (µs) | GETs sent to NVMe |
|---|---:|---:|---:|---:|---:|
| Off | 546.8 / 537.6 | 524.3 / 516.1 | 606.2 / 627.7 | 757.8 / 1,118.2 | 100.00% / 100.00% |
| 4 MiB | 316.4 / 315.9 | 249.9 / 254.0 | 497.7 / 521.2 | 1,077.2 / 964.6 | 11.81% / 11.81% |
| 64 MiB | 287.7 / 277.5 | 235.0 / 201.0 | 457.7 / 424.4 | 1,126.4 / 487.4 | 5.43% / 5.43% |

At 4,500 scheduled requests/s the 4 MiB cache reduced GET P99 by **42.1% and 41.2%** from the corresponding uncached passes. The 64 MiB cache reduced it by **47.4% and 48.4%**. The larger cache sent 1,664 of 30,639 GETs to NVMe in each pass. It brought the hot group under 250 µs in both passes. Cold GET P99 remained above 420 µs. **Overall client GET P99 still exceeded 250 µs in every trial.**

At 1,000 requests/s the 4 MiB cache brought median GET latency down from 182 µs to 78–81 µs, while GET P99 improved in only one pass. Across the two rates, GET dispatch lag P99 ranged from 55–62 µs at the lower load and 31–35 µs at the higher load. These measurements do not establish why some percentiles were lower at the higher rate.

SET P99 at the higher load was inconsistent. Both cache sizes were slower than the uncached run in the first pass and faster in the second. The 64 MiB runs ranged from 487 to 1,126 µs. Writes still wait for outstanding reads and both durability barriers. The tests do not isolate the cause of the variation. The cache and concurrent reactor remain opt-in.

To regenerate both tables from the repository root, run `python3 ci/reactor_report.py --skew docs/results/gce-reactor-skew.txt`. The [report test](../tests/skew_report.py) also checks the independent [NVMe/TCP fixture](nvme.md#nvmetcp-keep-alives) and rejects intentionally altered counts, timing data, settings and case order.

## Durable SPDK publication comparison

The [reactor](server.md#overlapping-durable-spdk-commits) can serve independent GETs during a durable commit. To measure this, [the comparison script](../ci/reactor.sh) holds the read depth at eight and tests four conditions on the same namespace. The first pass uses synchronous commits without a cache, overlapping commits without a cache, synchronous commits with a 64 MiB cache, then overlapping commits with a 64 MiB cache. The second pass reverses the order.

The [hot and cold workload](#hot-and-cold-get-workload) keeps the 85/15 mix and directs 90% of operations to 128 of 4,096 keys. Each process runs the lower load first. Four clients schedule 1,000 requests/s and 16 clients schedule 4,500 requests/s. Each load lasts eight scheduled seconds. The load generator preloads all 4,096 keys once per invocation. The timed requests total 352,000 per device across 16 trials. With 65,536 preload writes and 52,248 timed SETs, the expected final generation is 117,785 including initialization. Each overlapping process must report exactly 5,266 asynchronous commits after the lower load and 14,723 cumulatively after both loads.

GET and SET P99 include client scheduling and response verification. The last two columns count GETs admitted and replies prepared during publication. These counts come from differences between cumulative INFO counters, so the higher rate excludes the preceding lower load. A prepared reply may reach a client later. Each pair of values lists the first and second pass. The [validator](../ci/reactor_report.py) checks that the counts are ordered, bounded by total GETs and zero with overlap disabled. It verifies the commit counts separately from the reply counts.

To repeat on a new **disposable** PCIe fixture, follow the [initialization precautions](#reproduce-the-reactor-comparison) and use the same eight-CPU layout. From the Release build directory run the following.

```sh
set -o pipefail
bash ../ci/reactor.sh "$transport" publication | tee publication.log
python3 ../ci/reactor_report.py --publication publication.log
```

For the isolated [NVMe/TCP alternative](nvme.md#nvmetcp-keep-alives) replace `--skew` with `--publication` in both commands. This uses a fresh 4 GiB RAM namespace and a 5 GiB target memory allocation. The container needs additional memory for the server, clients and OS.

### Local transport check

The [local RAM target results](results/docker-reactor-publication.txt) validate the protocol and all 352,000 verified replies. They also show large scheduling variation. At 4,500 requests/s with the cache and overlap enabled, GET P99 was 48.37 ms and 1.05 ms. In the first of those runs GET dispatch P99 was 45.29 ms and round-trip P99 was 3.50 ms. The two percentiles need not describe the same request. Keep these results separate from the PCIe measurements. To print the tables run `python3 ci/reactor_report.py --publication docs/results/docker-reactor-publication.txt`.

### First virtual PCIe run

A single Google Cloud N2-standard-8 VM used Ubuntu 24.04, SPDK 25.05 and a new 375 GiB NVMe Local SSD through a virtual PCIe controller. A single-shard reactor ran on CPU 0 with GET profiling, durable writes, a read depth of eight and no extra socket polling. Loopback clients ran on CPUs 6–7. The [first run](results/gce-reactor-publication-before.txt) used [1dc26db](https://github.com/nphase/towerdb/commit/1dc26db54edb9b354928a0486d7ad0cd12ed24b6), starting with an empty database at generation 1.

Without a cache at 4,500 requests/s, overlap brought GET P99 from 1,841 and 3,195 µs to 529 and 1,264 µs. With 64 MiB the two passes moved in opposite directions. The first fell from 1,395 to 375 µs and the second rose from 1,266 to 1,681 µs. The second cached overlap pass had GET round-trip P99 of 639 µs, a scheduled GET maximum of 34.18 ms and SET P99 of 3,367 µs. Both passes are included. Run `python3 ci/reactor_report.py --publication docs/results/gce-reactor-publication-before.txt` for the tables.

The [delayed completion test](operations.md#delayed-write-completion-and-socket-ordering) exposed a maintenance wait between preparing a reply and sending it. This test isolated a scheduling problem. The cloud measurements alone cannot attribute a specific outlier to that wait.

### Repeat after the maintenance fix

We rebuilt the [corrected server](https://github.com/nphase/towerdb/commit/c3d85fd5237b1af7fb8ceb8956f261c8e2c77723) on the same VM and reused the same NVMe namespace. The server recovered all 4,096 keys at generation 117,785. One checkpoint outside the timed workloads advanced it to 117,786. Compare overlap on and off within this repeat. The two builds began with different database contents and active banks, so changes between experiments cannot be attributed to the fix alone.

To reproduce the tables from the [recorded measurements](results/gce-reactor-publication.txt), run the following from the repository root.

```sh
python3 ci/reactor_report.py --publication --initial-generation 117786 docs/results/gce-reactor-publication.txt
```

### 1,000 scheduled requests per second

| Cache | Overlap | GET P99 (µs) | Hot GET P99 (µs) | Cold GET P99 (µs) | SET P99 (µs) | GETs started during commits | GETs completed during commits |
|---|---|---:|---:|---:|---:|---:|---:|
| Off | Off | 359.9 / 368.1 | 356.4 / 368.1 | 384.0 / 363.5 | 1,945.6 / 1,452.0 | 0 / 0 | 0 / 0 |
| Off | On | 370.2 / 361.0 | 366.1 / 356.9 | 395.8 / 381.4 | 1,433.6 / 1,861.6 | 17 / 23 | 14 / 18 |
| 64 MiB | Off | 338.9 / 354.3 | 284.7 / 298.0 | 366.6 / 409.1 | 1,740.8 / 2,408.4 | 0 / 0 | 0 / 0 |
| 64 MiB | On | 314.9 / 314.9 | 268.3 / 268.3 | 393.2 / 371.2 | 976.9 / 1,349.6 | 19 / 16 | 19 / 16 |

### 4,500 scheduled requests per second

| Cache | Overlap | GET P99 (µs) | Hot GET P99 (µs) | Cold GET P99 (µs) | SET P99 (µs) | GETs started during commits | GETs completed during commits |
|---|---|---:|---:|---:|---:|---:|---:|
| Off | Off | 1,873.9 / 2,146.3 | 1,888.3 / 2,170.9 | 1,730.6 / 1,839.1 | 2,613.2 / 2,908.2 | 0 / 0 | 0 / 0 |
| Off | On | 2,601.0 / 2,392.1 | 2,564.1 / 2,289.7 | 3,444.7 / 4,104.2 | 3,973.1 / 3,694.6 | 4,640 / 4,726 | 1,557 / 1,577 |
| 64 MiB | Off | 1,249.3 / 2,215.9 | 1,108.0 / 2,179.1 | 2,461.7 / 2,519.0 | 2,523.1 / 3,235.8 | 0 / 0 | 0 / 0 |
| 64 MiB | On | 289.8 / 314.4 | 227.1 / 240.4 | 379.4 / 413.2 | 2,154.5 / 2,621.4 | 939 / 1,141 | 899 / 1,095 |

### What the repeat showed

The clients verified 352,000 timed responses. The server recorded 117,784 durable SETs including preloads and finished at generation 235,570. The counters showed no rejected commands or checkpoints during these workloads.

At 4,500 requests/s **with the 64 MiB cache**, overlap reduced scheduled GET P99 by **76.8% and 85.8%** and SET P99 by **14.6% and 19.0%** against the corresponding passes. Hot GETs reached 227 and 240 µs. Cold GETs remained at 379 and 413 µs. The reactor prepared 899 of 939 and 1,095 of 1,141 admitted GET replies during commits. A dependent command stalled socket processing 151 and 200 times. At 1,000 requests/s the corresponding improvements in overall GET P99 were smaller, 7.1% and 11.1%.

At 4,500 requests/s **without a cache**, overlap increased GET P99 by **38.8% and 11.5%** and SET P99 by **52.0% and 27.0%**. The reactor prepared about a third of admitted GET replies during commits, with 780 and 812 waits for dependent commands. GET round-trip P99 fell in both passes even as scheduled GET P99 rose. The maximum scheduled GET latency reached 36 ms in both overlap passes. Separate P99s cannot identify which requests experienced both dispatch lag and a long round trip.

**Overall GET P99 exceeded 250 µs in all 16 trials.** These short loopback trials on one virtual controller do not establish a general advantage for overlap. It remains disabled by default. A longer test should record the joint distribution of scheduling delay and round-trip time and measure socket delays when commands wait for publication. The [subsequent queue change](operations.md#queued-commands-and-socket-progress) addresses this wait. The virtual PCIe results above predate that change.

## Local NVMe/TCP run with queued commands

The [updated reactor](https://github.com/nphase/towerdb/commit/834c650cde4961c3124ad2c9c5606122f143a5e8) queues dependent commands and lets unrelated GETs pass them. We repeated the [durable publication comparison](#durable-spdk-publication-comparison) on a fresh 4 GiB SPDK RAM namespace inside a local Linux container. The driver, target and loopback clients shared the same host. Local build and sanitizer work overlapped some of the first pass. The [eight-connection regression test](operations.md#queued-commands-and-socket-progress) isolates the change in socket ordering.

The [measurements](results/docker-reactor-queue.txt) include both passes in full. Each pair below gives the forward and reverse pass. Only the overlap runs use the queue. Deferred commands include multiple requests that arrive during the same commit. A publication counts once if at least one new waiter arrived during it. Peak depth is cumulative over the process lifetime, including the preceding lower load.

| Requests/s | Cache | Deferred commands | Publications with new waiters | Peak queue since startup |
|---:|---|---:|---:|---:|
| 1,000 | Off | 3 / 5 | 3 / 5 | 1 / 1 |
| 1,000 | 64 MiB | 3 / 0 | 3 / 0 | 1 / 0 |
| 4,500 | Off | 113 / 166 | 111 / 124 | 2 / 5 |
| 4,500 | 64 MiB | 56 / 80 | 55 / 72 | 2 / 5 |

All 352,000 timed requests passed response checks. Including preloads, 117,784 SETs advanced the generation to 117,785. No requests were rejected, no checkpoints ran and all 16 end-of-load snapshots showed an empty queue. At 4,500 requests/s with the cache, GET P99 was 241.9 and 250.4 µs with overlap versus 249.3 and 233.5 µs without it. SET P99 increased in both cached passes, from 397.3 to 398.8 µs and from 369.7 to 461.8 µs.

The first uncached control had a scheduled GET P99 of 70.91 ms, dispatch P99 of 67.24 ms and round-trip P99 of 2.49 ms. The same control in reverse order had a scheduled GET P99 of 2.25 ms. The three percentiles can describe different requests. The variation and the use of a software target limit this run to checking behavior under load. It gives no reliable estimate for physical NVMe or the effect of queueing alone.

Regenerate the latency and queue tables with `python3 ci/reactor_report.py --publication docs/results/docker-reactor-queue.txt`. The [report test](../tests/skew_report.py) checks for missing counters, impossible queue peaks, outstanding work at the end of a trial and deferred commands with overlap disabled.

## Asynchronous data writes and reactor stalls

We tested whether letting GETs run during the initial data write helps clients meet the 250 µs deadline. Both paths use the same [queue for dependent commands](server.md#overlapping-durable-spdk-commits) and the same two durability barriers. Sync waits for the data write before overlapping the flushes and commit record write with unrelated reads. Async also overlaps the data write. The [delayed completion test](operations.md#asynchronous-data-writes) checks ordering separately.

Each comparison uses the [two-pass publication workload](#durable-spdk-publication-comparison) inside one local Linux container with a RAM-backed SPDK NVMe/TCP target. Each pass uses four configurations and two request rates. Each configuration runs 8 KiB values on 4,096 preloaded keys with 90% of operations directed to 128 keys. The first pass alternates Sync and Async without a cache, then with 64 MiB. The reverse pass starts with cached Async. The client verifies every response. Client P99 includes dispatch lag.

### Initial comparison

The [initial run](results/docker-reactor-data.txt) used [101b673](https://github.com/nphase/towerdb/commit/101b67393614a046a60848865db511c725d7ecf4) as the Sync server and [c55c1f0](https://github.com/nphase/towerdb/commit/c55c1f0cd989d06163f3085c25e2506773efa9a6) as Async. At 4,500 requests/s without a cache, scheduled GET P99 rose from 433 and 352 µs to 284 and 461 ms. Dispatch P99 reached 283 and 460 ms and RTT P99 reached 5 and 10 ms. With a 64 MiB cache the two passes moved in opposite directions. We kept Sync as the default for read overlap and introduced `--async-writes` as a separate experiment.

### Comparing the same binary

The [Redpanda review](redpanda.md) suggested measuring reactor stalls and associating client delays with the same requests. With the new instrumentation the same server binary runs both modes. The [first instrumented measurements](results/docker-reactor-stalls.txt) contain all 16 validated trials. A license header edit to the mounted shell script during execution caused a shell error after the last sample. We kept that run for transparency and repeated the experiment on a fresh target with the completed scripts.

The [clean repeat](results/docker-reactor-stalls-repeat.txt) completed with exit status zero. The server and client code matches [34bb607](https://github.com/nphase/towerdb/commit/34bb607fa137a75cd0f583fb4bb61dbe764fda70). All three comparisons verified 352,000 timed requests each. Each finished at generation 117,785, with no rejected commands, no checkpoints during the trials and no backlog at any end-of-load snapshot. The table shows both passes of the clean repeat. A dash indicates a synchronous data write, during which the reactor cannot prepare GET replies.

| Requests/s | Cache | Data writes | GET P99 (µs) | GET dispatch P99 (µs) | GET RTT P99 (µs) | SET P99 (µs) | GET replies during data writes |
|---:|---|---|---:|---:|---:|---:|---:|
| 1,000 | Off | Sync | 924.7 / 209,453.1 | 773.1 / 205,783.0 | 412.7 / 5,193.7 | 1,052.7 / 224,919.6 | — |
| 1,000 | Off | Async | 980.0 / 1,255.4 | 844.8 / 708.6 | 333.3 / 610.3 | 1,165.3 / 1,689.6 | 10 / 13 |
| 1,000 | 64 MiB | Sync | 14,221.3 / 3,543.0 | 10,289.2 / 1,800.2 | 604.2 / 1,037.3 | 16,433.2 / 8,650.8 | — |
| 1,000 | 64 MiB | Async | 871.4 / 102,629.4 | 668.7 / 100,270.1 | 398.3 / 1,331.2 | 1,224.7 / 93,454.3 | 1 / 188 |
| 4,500 | Off | Sync | 2,322.4 / 1,007.6 | 366.6 / 217.6 | 804.9 / 709.6 | 4,317.2 / 2,666.5 | — |
| 4,500 | Off | Async | 366.1 / 806.9 | 157.7 / 237.6 | 255.2 / 535.6 | 584.7 / 1,943.6 | 218 / 455 |
| 4,500 | 64 MiB | Sync | 42,139.6 / 355.3 | 40,173.6 / 176.4 | 1,529.9 / 217.1 | 51,839.0 / 710.7 | — |
| 4,500 | 64 MiB | Async | 7,749.6 / 460.8 | 5,939.2 / 227.1 | 907.3 / 256.5 | 17,662.0 / 1,101.8 | 1,707 / 561 |

**No configuration met the 250 µs scheduled GET P99 target in the repeat.** Without a cache at 4,500 requests/s, the clean repeat favored Async on both passes, reversing the initial outcome. The first instrumented run favored Sync at this rate without a cache. With the cache, each instrumented run favored a different mode on each pass. The local software target shows substantial scheduling variation. This evidence supports leaving asynchronous data writes disabled by default until we repeat the comparison on dedicated hardware.

### Where late GETs spent time

The [client](../tools/latency.cpp) classifies each GET taking at least 250 µs from scheduled time to verified reply. Dispatch only means dispatch delay reached the threshold but round-trip time did not. RTT only means the reverse. Both means each component reached 250 µs. Combined means neither alone reached it, but their sum did. At 4,500 requests/s each pass had 30,639 GETs. The final column counts [active reactor passes](server.md#reactor-stall-timing) that took at least 250 µs. These are intervals on the server and have no one-to-one mapping to client requests. The counters exclude the preceding lower load and include the higher load’s serial preload.

| Cache | Data writes | Late GETs | Dispatch only | RTT only | Both | Combined | Active passes ≥250 µs |
|---|---|---:|---:|---:|---:|---:|---:|
| Off | Sync | 1,951 / 2,263 | 60 / 34 | 735 / 911 | 287 / 240 | 869 / 1,078 | 395 / 288 |
| Off | Async | 1,138 / 2,510 | 21 / 90 | 269 / 727 | 46 / 202 | 802 / 1,491 | 89 / 281 |
| 64 MiB | Sync | 3,595 / 907 | 552 / 46 | 1,163 / 165 | 744 / 61 | 1,136 / 635 | 659 / 119 |
| 64 MiB | Async | 3,434 / 1,152 | 407 / 100 | 928 / 149 | 636 / 172 | 1,463 / 731 | 339 / 69 |

For example, the second cached Async trial had 1,152 late GETs. Of those, 731 missed the deadline through the combination of two individually shorter intervals. Looking only at large round trips or large dispatch delays would miss that group. Over the same load, 18 non-GET engine commands, two read drains, one slot wait and no maintenance calls reached 250 µs. The 69 long active passes include socket work and time when the host may have descheduled the process. Do not infer the cause of an individual slow GET from these counts alone.

### Reproduce the data write comparison

From the repository root, use the [local SPDK image](nvme.md#nvmetcp-keep-alives). The 4 GiB namespace is disposable. Reserve memory for a 5 GiB target allocation plus the server, clients and OS. Use eight or more virtual CPUs and avoid concurrent test runs.

```sh
set -o pipefail
docker run --rm --network none -v "$PWD:/src:ro" towerdb-spdk bash -ec '
  export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
  cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
  cmake --build . -j5 --target towerd latency
  bash /src/ci/nvme.sh --data' | tee data.log
python3 ci/reactor_report.py --data data.log
```

For the recorded runs, pass the desired file under `docs/results` in place of `data.log`. The [validator](../ci/reactor_report.py) checks response counts, timing budgets, queue activity, publication generations and data write accounting. Each asynchronous SET in this workload writes a single three-page data extent before the commit record. A process completes 5,266 SETs including preload at the lower rate and 14,723 cumulatively after both rates.
