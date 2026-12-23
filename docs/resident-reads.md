# Resident reads and response delivery

The [descriptor experiment](descriptor-rotation.md) reduced severe stalls on a virtual SSD. Most GETs still exceeded 250 µs. This trial separates two questions. What changes if the owner never has to read from the SSD? How fast can these same connections deliver comparable replies without involving a database?

[A repeat on another host pair](delivery-cache.md) missed 250 µs in all four cached minutes. Seven of eight response-only trials on that pair also missed it. The results below describe the original machines.

## Virtual SSD results

**All four full-cache minutes met the 250 µs scheduled GET p99 goal.** On [these eight trials](results/gce-cache.jsonl), the full-cache runs reached 224–241 µs. The uncached results ranged from 743 µs to 1.29 ms. Keeping all 512 MiB in RAM improved both GET and durable SET latency in all four comparisons. The two sides of each pair had the same tracing settings. The second pass reversed the order within each pair.

The server and client were separate N2 VMs in us-central1-a using Ubuntu 24.04, kernel 7.0.0-1021-gcp and [3cf4433](https://github.com/nphase/towerdb/commit/3cf44330f18c28c0ab03c25878c59e86022fce56). The server used SPDK 25.05 on a virtual Local SSD controller. All 7,680,000 scheduled operations completed, with **zero refusals on 1,152,000 durable SETs**. All eight controlled restarts passed 464,000 key checks. The final ledger digest matched across runs. Only the scratch binaries used the experimental metadata layout.

- The resident runs passed **237 of 240 seconds**, with 10,287 late GETs out of 3,264,000 (0.32%). Trial 8 missed seconds 13, 28 and 47. Its 8 KiB p99 was 251.9 µs even though its aggregate p99 was 241.2 µs.
- Without the cache, 3,101,177 of 3,264,000 GETs missed the deadline (95.0%). All 240 seconds missed. The server fetched 12,387,727 data pages after startup.
- With the cache, the server fetched **zero backend pages after startup**. The owners served 3,137,696 GETs from cached extents. Another 126,304 completed without a read plan. The 12,495,612 page hits include overwrite and maintenance lookups. Each cache had 32,768 slots per owner. The 512 MiB figure excludes bookkeeping and other process memory.
- The [47 ms tail](remote-ssd.md#what-caused-the-47-ms-tail) did not recur. No GET took more than 11.15 ms. Trial 7, the slowest uncached minute, accumulated 16.95 seconds of waiting for earlier replies across connections. Seconds 28–45 accounted for 8.64 seconds of that total. The six worst seconds accounted for 37% of the minute's blocked time. Its peak backlog was 18, versus at least 827 unfinished requests in the original incident. Trial 7 ran without per-request recording, so we cannot assign its extra delay to a specific server stage.

### Paired results

The first table reports one minute per row. The second uses each pair's uncached run as the denominator. The third uses only the response probe that preceded each run. These [tables](../ci/cache_report.py) use scheduled arrival unless marked RTT. A probe that misses the target would leave little room for a lookup on that path. The probe and the database operate at different times and have different traffic.

| Trial | MiB | Trace | Pages read | GET p99 µs | RTT p99 µs | 8 KiB p99 µs | SET p99 µs | Worst second µs | Late GETs | Missed seconds |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0 | yes | 3,096,805 | 775.2 | 673.8 | 801.8 | 1,861.6 | 1,118.2 | 776,450 | 60 |
| 2 | 512 | yes | 0 | 235.8 | 234.5 | 246.5 | 514.6 | 246.5 | 2,923 | 0 |
| 3 | 512 | no | 0 | 223.7 | 222.5 | 234.2 | 667.6 | 226.6 | 1,235 | 0 |
| 4 | 0 | no | 3,099,034 | 753.7 | 660.5 | 784.4 | 1,849.3 | 2,150.4 | 768,324 | 60 |
| 5 | 512 | yes | 0 | 227.1 | 226.0 | 237.3 | 510.5 | 237.1 | 1,599 | 0 |
| 6 | 0 | yes | 3,097,710 | 743.4 | 662.5 | 776.2 | 1,814.5 | 1,028.1 | 777,658 | 60 |
| 7 | 0 | no | 3,094,178 | 1,286.1 | 739.3 | 1,314.8 | 2,781.2 | 4,165.6 | 778,745 | 60 |
| 8 | 512 | no | 0 | 241.2 | 238.6 | 251.9 | 707.6 | 258.8 | 4,530 | 3 |

| Uncached | Resident | GET p99 change | RTT p99 change | SET p99 change | GET wait behind earlier replies, s |
|---:|---:|---:|---:|---:|---:|
| 1 | 2 | -69.6% | -65.2% | -72.4% | 4.50 → 0.03 |
| 4 | 3 | -70.3% | -66.3% | -63.9% | 4.37 → 0.08 |
| 6 | 5 | -69.5% | -65.9% | -71.9% | 3.86 → 0.02 |
| 7 | 8 | -81.3% | -67.7% | -74.6% | 16.95 → 0.17 |

| Trial | SIZ p99 µs | RTT p99 µs | 1 KiB p99 µs | 4 KiB p99 µs | 8 KiB p99 µs | Late SIZ |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 236.8 | 235.3 | 216.3 | 229.9 | 247.6 | 595 |
| 2 | 239.1 | 236.0 | 216.1 | 231.4 | 249.9 | 587 |
| 3 | 225.3 | 224.0 | 201.5 | 217.1 | 235.5 | 223 |
| 4 | 233.7 | 231.9 | 210.2 | 227.1 | 247.0 | 526 |
| 5 | 226.8 | 226.0 | 203.8 | 218.9 | 237.6 | 271 |
| 6 | 243.7 | 241.9 | 220.7 | 236.3 | 255.2 | 856 |
| 7 | 249.1 | 248.1 | 226.3 | 239.9 | 267.3 | 1,297 |
| 8 | 238.3 | 237.1 | 214.0 | 230.7 | 249.6 | 647 |

### Recovery time and write volume

The controller reset took 264–270 ms. A cold reopen through the first authenticated INFO took another 1.13–1.24 seconds on the 512 MiB regions. Checking the contents came afterward. Each run verified the same 14,422, 14,703, 14,439 and 14,436 key IDs on the four owners, including expected expirations. These timings cannot be extrapolated to a 100-billion-key restart.

The full cache improved latency and slightly increased engine writes. Each run wrote the same 918,923,480 bytes of client key and value payload, including preload. The [write-volume check](../ci/cycle_ledger.py) counted 5.87–5.90 bytes of engine writes per payload byte without cache and 6.02 with the full cache. In the uncached runs, 10,255–12,288 SETs joined a preceding commit. With the full cache, just 3–168 did. The faster path had fewer chances to share a descriptor, and it relocated more pages. The INFO sample precedes process termination, so it excludes any final work after that sample. Physical NAND wear still needs an independent measurement.

### Why the resident path is faster

The [reconstructed GET timings](results/gce-cache-read-path.jsonl) cover 3,264,000 reads in trials 1, 2, 5 and 6. The owner queue, data transfer and reply all improved. Each observation below refers to p99 in microseconds. The owner can be the connection's core (local) or a different core on the server (forwarded). The client is always remote.

- **Read I/O and queueing.** In trials 1 and 6, GET I/O alone reached 272–276 µs and the wait for the owner reached 280–292 µs. Both exceeded the end-to-end budget. On resident trials, reads needed no I/O and owner wait fell below 1 µs. Of 19.53 seconds of cumulative uncached GET queue time, 16.65 seconds overlapped active foreground requests. Overlap identifies competing work, without proving which request prevented admission.
- **Write cost.** With the full cache, SET overwrite probes no longer needed reads. SET owner wait fell from 1.15–1.18 ms to 163–164 µs. Among the slowest 1% of GETs, the share of total elapsed time waiting behind SETs dropped from 23–25% to about 0.3%. In the [client replay](lane-replay.md#cached-and-uncached-reads), removing only GET I/O and updating the backlog left p99 at 564–593 µs. The real cache also accelerated the work around those reads.
- **Response delivery.** Send starts when the reply is ready locally or has returned to the connection core, and ends when the server finishes sending. Outside is the client's round trip less the entire measured server interval on each GET. It includes client work, transport, TLS and server work outside the timestamps. With everything resident, it still reached 204–212 µs overall and 214–221 µs on forwarded 8 KiB replies. One cannot attribute that residual entirely to the network. The pre-run SIZ control itself exceeded 250 µs at 8 KiB in two of eight trials.

The table reports each distribution independently. Subtracting these percentiles would give incorrect stage costs. Both recording digests and the locally reconstructed schedule and timing summaries matched the server. All GET submissions reconciled to the owner counters.

| Trial | Bytes | Owner | GETs | GET p99 | Queue | Handoff | Read I/O | Send | Outside |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 8192 | local | 69,209 | 799.7 | 284.7 | 0.0 | 302.6 | 54.7 | 254.2 |
| 1 | 8192 | forwarded | 202,981 | 801.8 | 288.3 | 150.8 | 304.6 | 26.0 | 253.7 |
| 1 | all | all | 816,000 | 775.2 | 291.8 | 121.1 | 276.5 | 39.8 | 241.9 |
| 2 | 8192 | local | 69,209 | 240.4 | 0.7 | 0.0 | 0.0 | 21.8 | 220.9 |
| 2 | 8192 | forwarded | 202,981 | 248.1 | 1.1 | 22.9 | 0.0 | 23.2 | 221.4 |
| 2 | all | all | 816,000 | 235.8 | 0.9 | 21.4 | 0.0 | 20.4 | 212.2 |
| 5 | 8192 | local | 69,209 | 231.9 | 0.7 | 0.0 | 0.0 | 21.4 | 213.5 |
| 5 | 8192 | forwarded | 202,981 | 239.1 | 1.0 | 21.6 | 0.0 | 22.3 | 213.8 |
| 5 | all | all | 816,000 | 227.1 | 0.8 | 20.0 | 0.0 | 19.7 | 204.3 |
| 6 | 8192 | local | 69,209 | 764.9 | 271.4 | 0.0 | 299.5 | 53.1 | 244.7 |
| 6 | 8192 | forwarded | 202,981 | 779.3 | 277.0 | 144.6 | 300.0 | 24.9 | 248.6 |
| 6 | all | all | 816,000 | 743.4 | 280.1 | 116.9 | 272.4 | 38.8 | 236.8 |

### When the cache is smaller than the log

**Follow-up.** In [local tests of log-order cache placement](ring-cache.md) at 496 MiB, the server eliminated storage reads after startup in both repeats. Both had worse scheduled GET p99 than their paired controls. The measurements below used the default physical placement.

The [four follow-up trials](results/gce-partial.jsonl) used the same two hosts after the eight above. The client used the same binary. A [scratch build update](https://github.com/nphase/towerdb/commit/cce8a35c8a26dd81753a70deb04f8ffa49f5b775) reserved fresh regions and enabled the probe there. The cache budgets were 64 and 124 MiB per owner, or 256 and 496 MiB across four owners. Each ran twice in reverse order. These comparisons ran later than the full-cache controls, so timing drift between schedules is possible.

**A 496 MiB cache still missed the goal in 118 of 120 seconds.** In both minutes about 3.2% of scheduled GETs needed an SSD read. The response probe stayed under 240 µs, while GET p99 reached 365–369 µs. Of 1,632,000 GETs across the two minutes, 58,451 were late. Even if every one of the 52,460 storage GETs was late, at least 5,991 other GETs missed too. The partial trials did not record individual commands, so they cannot identify exactly which GETs missed.

The columns count different things. Cache GETs use cached data pages. SSD GETs submit an asynchronous read. No plan covers missing keys and records already available in memory outside the page cache. These three sum to 816,000 per run. Page hits and misses cover all work after startup, including preload, overwrites and maintenance. One GET may touch multiple pages. All p99 columns are scheduled times in microseconds.

| Trial | MiB | Cache GETs | SSD GETs | No plan | Page hits | Page misses | GET p99 µs | 8 KiB p99 µs | SET p99 µs | SIZ p99 µs | Late GETs | Missed seconds |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 9 | 256 | 375,358 | 409,058 | 31,584 | 1,216,887 | 1,892,265 | 573.4 | 614.4 | 1,695.7 | 275.5 | 423,437 | 60 |
| 10 | 496 | 758,121 | 26,303 | 31,576 | 2,904,949 | 218,598 | 365.1 | 400.4 | 712.7 | 238.3 | 29,239 | 59 |
| 11 | 496 | 758,274 | 26,157 | 31,569 | 2,906,878 | 217,696 | 368.6 | 401.9 | 700.4 | 235.3 | 29,212 | 59 |
| 12 | 256 | 375,083 | 409,348 | 31,569 | 1,216,029 | 1,893,658 | 492.0 | 524.3 | 1,298.4 | 239.4 | 412,564 | 60 |

At 256 MiB, roughly half the GETs used the SSD. GET p99 was 492–573 µs. The 8 KiB class reached 524–614 µs. Both minutes missed all 60 seconds. The first 256 MiB trial's response probe alone reached 275.5 µs. The probe in the repeat measured 239.4 µs. Both smaller budgets passed all four recovery checks, totaling 232,000 states and 576,000 successful scheduled SETs.

### Implications for the target workload

**Keep the native reactor, SPDK and Linux TCP for the next measurement.** The response-only control shows little margin, especially for 8 KiB replies. Test physical NVMe and lower-latency host placement separately, using the same response control. Measure a working set larger than RAM at the observed access skew. A Seastar comparison should keep those paths, owner count and durability settings fixed. The measurements do not establish that a runtime change or DPDK networking would make cold reads meet the target.

A whole-log cache is impractical for the [100 billion record goal](route-capacity.md#initial-load-sizing). For a real sizing decision measure how often a requested key needs a storage read, and record separate scheduled latency distributions for cache hits, SSD reads and missing keys. Keep time spent waiting for previous replies. The number of late reads a minute can tolerate here is 8,160. Even if the service never missed on any other path, a slow read on every SSD access would require at most 1% of all GETs to use that path.

## Controls

Each database minute uses four owners with 128 MiB of log space each and [512 rotating descriptors](descriptor-rotation.md) per owner. The cache treatment changes one setting, from zero to 128 MiB per owner. Every slot has room for all its data pages. The log still wraps and cleaning still runs. SETs still wait for both flushes. We record backend page reads after startup, including preload, overwrites, expiration and cleaning. In the resident treatment the verifier requires zero backend reads, zero cache misses and a per-owner reconciliation of all scheduled GETs. Missing keys and records staged for publication can be served without requesting a page.

For each trial we use 58,000 keys, 20 persistent mutual TLS sockets, two client pollers and a 60-second open-loop schedule at 16,000 commands per second. There are 816,000 GETs and 144,000 durable SETs, including PX 100 expirations. The ledger checks the actual replies. We kill the process, discard all cache state and check the values and expiries of all 58,000 keys with the cache disabled on restart. The PCIe version requires the same [guarded controller reset](remote-ssd.md#procedure) as earlier SSD trials.

### Response control

Before each measured minute the scratch client replays just the first ten seconds of GET slots on the same established connections. For these 136,000 slots it sends `SIZ`, a test-only request with the same encoded length and key as GET. For the other 24,000 slots it sends nothing. The scratch server returns a deterministic RESP bulk string from the connection's core. The client checks every byte, including the key ID, using the usual polling and TLS path. There are 45,329 replies of 1 KiB, 45,235 of 4 KiB and 45,436 of 8 KiB. These are all full-sized responses, including for keys that might later expire.

This is a delivery control. It includes client scheduling, TLS, sockets, server event processing, parsing and response construction. It omits lookup, owner handoff, concurrent writes and cleaning. Its results are separate from database performance and recovery totals. It runs before the mixed workload, so a change in network conditions within a trial could affect the comparison. Never subtract the two p99 values to estimate a stage duration.

The probe exists only on scratch slots 62–73 after authentication. Production servers have no SIZ command. No GET or SET changes semantics. A full cache for a small test log is a diagnostic control. At 100 billion records, keeping all data resident would defeat the intended storage design.

### Smaller caches

A second schedule uses 64, 124, 124 and 64 MiB per owner in that order. Both budgets allow eviction. It uses no timing recorders. Every owner must serve some GETs from the SSD and some from cache. The three counts for GETs submitted to storage, served by a planned cache lookup and handled without a plan must sum to the owner's scheduled reads. Page hits also include maintenance and overwrite lookups. Report the two populations separately.

## Local check

Both [Docker controls](results/docker-cache.jsonl) used SPDK over NVMe/TCP with a temporary memory filesystem and loopback TLS. The cache eliminated backend reads. The cached run was slower on this host. Each missed the target in five one-second windows. Both verified all replies, accepted all 144,000 durable SETs, then checked 58,000 states on cold restart. Use these two runs to check the fixture. The target itself was in RAM, both ends shared a kernel, and the two controls ran only once.

| Cache MiB | Hits in pages | Backend pages read | SIZ p99 µs | GET p99 µs | SET p99 µs | Late GETs |
|---:|---:|---:|---:|---:|---:|---:|
| 512 | 3,123,438 | 0 | 79.5 | 215.0 | 410.6 | 7,096 |
| 0 | 0 | 3,123,980 | 96.6 | 189.4 | 337.9 | 5,575 |

The two later [partial cache checks](results/docker-partial.jsonl) also recovered all 58,000 states each without a refusal. At 256 MiB total, GET p99 was 30.11 ms and round-trip p99 was 520 µs. At 496 MiB those numbers were 22.84 ms and 400 µs. The second response probe alone had a scheduled p99 of 205.26 ms, before mixed traffic started. The largest GET took 311 ms in the first run, which had 2,151 outstanding requests at the end of second 24. These local runs illustrate how a short pause can affect many subsequent requests. They cannot establish what triggered the [original remote incident](remote-ssd.md#what-caused-the-47-ms-tail).

An initial harness run used a validator loaded before the cache fields were added. A subsequent run found six more successful GETs than planned cache lookups. The [engine](../src/engine.cpp) can read staged records directly. The revised [reactor counters](server.md) separate those reads and absent keys from planned cache hits. The table includes only reruns that reconciled the entire workload.

The [tagged local runs](stall-chains.md#which-gets-missed-the-deadline) split cached, storage and unplanned GETs, including how long each path waited behind earlier replies. On the [remote traces](stall-chains.md#where-round-trips-stalled) we can also match each second's longest round trip with its server interval and largest client polling gap.

## Reproduction

In an isolated SPDK test container with CPUs 0–11, no external networking and a 2 GiB temporary memory filesystem for sparse targets, run from the build directory.

```sh
cmake --build . --target towerd_scratch towerctl_scratch latency_scratch rotation_tests
./rotation_tests
python3 -B /src/ci/maintenance_trial.py resident --cache 5
python3 -B /src/ci/maintenance_trial.py uncached --cache 6
python3 -B /src/ci/maintenance_report.py --collect resident uncached > local.jsonl
python3 -B /src/ci/maintenance_report.py --results local.jsonl
```

For two hosts follow the [disposable PCIe procedure](remote-ssd.md#procedure) with `--pcie-cache` in place of `--pcie`. Use `latency_scratch` on the client and a fresh namespace of at least 129 GiB. Keep the controller and serial checks. The eight trials occupy separate 2 GiB reservations beginning at 114 GiB. The per-owner cache sizes are 0, 128, 128, 0, 128, 0, 0 and 128 MiB. Trials 1, 2, 5 and 6 have recording enabled. The harness balances order within each pair of traced and untraced treatments.

```sh
python3 -B ci/wire_report.py --pcie-cache --separate-kernels --collect /out > schedule.jsonl
python3 -B ci/wire_report.py --pcie-cache --separate-kernels --results schedule.jsonl
python3 -B ci/maintenance_report.py --cache /out > intervals.jsonl
python3 -B ci/maintenance_report.py --results intervals.jsonl
python3 -B ci/cache_report.py intervals.jsonl
# With the matching eight-run summary in docs/results/gce-cache.jsonl
python3 -B ci/read_path_budget.py --cache --collect /out > reads.jsonl
python3 -B ci/read_path_budget.py --cache --results reads.jsonl
```

For the four smaller-cache trials use `--pcie-partial` in place of `--pcie-cache`, and `--partial` in place of `--cache` for the maintenance report. These reservations use slots 70–73 starting at 130 GiB and need at least 137 GiB. Keep the two schedules separate. For isolated local controls, use `maintenance_trial.py` with `--cache 9` and `--cache 10`.

Use `python3 -B ci/cache_report.py --partial partial.jsonl` on the four-row wire report to reproduce the smaller-cache table.
