# Capacity model and benchmark protocol

All numbers below are planning assumptions or arithmetic, except where linked to vendor documentation. Use decimal GB/TB for hardware capacity and binary KiB for payloads. See [local measurements](prototype.md#first-measurement) separately.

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

Each extra byte costs 100 GB at full scale. Account for all per-key side structures, memory fragmentation, checkpoint buffers, cache and DMA pools. The index-only benchmark measures allocated slots at maximum population. The server additionally reserves [expiry metadata](storage.md#expiration-and-foreground-requests) and can allocate a bounded page cache.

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
