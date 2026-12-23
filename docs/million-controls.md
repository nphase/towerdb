# One million full values with and without cleanup

**Eight of ten minutes and 500 of 600 seconds met the 250 µs GET p99 goal.** All ten restarts passed, with ten million key states verified in total. This was a single VM with a RAM-backed SPDK target and 3,000 requests per second.

In the first comparison, five of six minutes passed. The slowest minute had no cleanup at all. When cleanup ran, controller writes reached 28.8–30.1 GB for 221.4 MB of incoming SET data. A second [four-minute comparison](#pacing-cleanup) reduced controller writes during traffic with page-based pacing. The paced runs left more cleanup outstanding and had worse GET p99. Keep the current defaults pending a longer run at comparable occupancy and a separate physical client and SSD.

The first six runs cover 918,000 GETs, 162,000 durable SETs and six million checks after process loss. All 360 seconds completed and 338 met the one-second GET target. There was no physical power cut. The [pilot and interrupted comparison](owner-watch.md#larger-event-recordings) are reported separately. The repeat used a 64 MiB recorder per owner. The largest recorded count was 220,001 events, above the previous 87,380 limit.

[A new six-minute comparison](idle-drain.md#one-million-keys) waited for confirmed idle before termination. Total writes fell 69–70% with pacing versus ordinary cleaning in that series. It used a different VM without per-request recording.

## What was held constant

One 16-vCPU N2 VM ran Ubuntu 24.04, the two client workers on guest CPUs 10 and 11, native TowerDB owners on 2, 4, 6 and 8 and the SPDK v25.05 target on 1. The target exposed four file-backed AIO namespaces over NVMe/TCP. All four files lived on tmpfs and shared that poller. TowerDB had zero value cache. This measures software on one kernel with RAM backing. The VM remained powered throughout. The [remote virtual SSD trials](remote-ssd.md) remain a separate population.

The [runner](../ci/live_churn_trial.py) loaded IDs 99,999,000,000 through 99,999,999,999 as eight-byte keys with 8 KiB values. It restored four identical files by SHA-256 before each arm and checked the starting values and TTLs. Every minute used 20 persistent mutual TLS connections, 153,000 scheduled GETs and 27,000 durable SETs. Of the writes, 1,689 specified a 100 ms TTL. Grouping allowed up to eight SETs and used both publication barriers. No timed write was refused.

After the final replies and INFO, the test killed TowerDB and the SPDK target. Each restart used a 95% cleaning trigger. The client checked 998,311 surviving values and 1,689 expected absences against the workload ledger. Open time measures server startup with the target already running. Scan time covers client verification. The full population was 0.001% of the 100 billion live-key goal.

## Separate and combined source reads

**C** uses the [calculated 78% trigger](reclaim-reads.md#predicting-when-cleaning-could-start). **A** uses separate cleanup reads at 75%. **B** uses the same 75% threshold with `--coalesce-reclaim-reads`. All three use the same packed, combined cleanup writes. The order was C, B, A followed by A, B, C. C had zero cleaner commands. A longer write stream can eventually cross 78%.

The GET clock starts at scheduled arrival. RTT starts when the client dispatches the GET. Both end at verification. These columns are exact nearest ranks. The SET column gives the client histogram upper edge. Late means at least 250 µs. Each second contains 2,550 GETs, so 26 misses fail that second. Peak backlog is sampled at second boundaries.

| Run | Trigger | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Failing seconds | Peak backlog |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-C | 78% | 203.6 | 203.3 | 347.1 | 137 | 0 | 0 |
| 2-B | 75% | 204.8 | 203.1 | 729.1 | 174 | 0 | 0 |
| 3-A | 75% | 219.9 | 218.3 | 773.1 | 310 | 0 | 1 |
| 4-A | 75% | 217.8 | 215.8 | 792.6 | 342 | 2 | 1 |
| 5-B | 75% | 209.4 | 207.9 | 740.4 | 267 | 0 | 1 |
| 6-C | 78% | 255.0 | 253.6 | 457.7 | 1,704 | 20 | 0 |

The following p99s use each interval's own population. Prior is the wait behind the preceding reply on the same connection. Queue starts when the storage owner dequeues the request, or at admission if local. Read includes zeros for GETs without a storage submission. Outside is the portion of the RTT before admission and after reply readiness. SET data and descriptor timings count each publication once. They include time until completion was observed. The target column counts poll intervals of at least 250 µs. Percentiles cannot be added.

| Run | Prior µs | Owner queue µs | Read µs | Outside µs | SET data µs | Descriptor µs | Target gaps |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-C | 0.0 | 1.8 | 48.3 | 124.4 | 59.4 | 32.5 | 2 |
| 2-B | 0.0 | 1.7 | 95.6 | 123.2 | 132.0 | 81.5 | 4 |
| 3-A | 0.0 | 1.7 | 108.8 | 125.6 | 143.9 | 87.1 | 10 |
| 4-A | 0.0 | 1.6 | 104.8 | 124.0 | 144.4 | 88.2 | 5 |
| 5-B | 0.0 | 1.7 | 97.6 | 122.8 | 134.8 | 84.0 | 12 |
| 6-C | 0.0 | 2.1 | 58.6 | 149.3 | 75.8 | 42.7 | 2 |

The [controller counters](../ci/reclaim_reads_report.py) count bytes from server open through process termination. The write ratio divides those bytes by 221,400,000 incoming key and value bytes. Each SET occupies three 4 KiB pages before metadata. Cleanups count completed publications, reads count source commands and saved reads count extra sources covered by a command. The INFO snapshot can include a pending read. The controller can also receive more writes before the kill. These ratios exclude initial load and recovery and do not measure flash wear or a fully drained cleaner.

| Run | Cleanups | Source reads | Reads saved | Bytes written | Write ratio | Open s | Scan s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-C | 0 | 0 | 0 | 456,187,904 | 2.060 | 5.64 | 91.05 |
| 2-B | 562,011 | 562,017 | 1,686,038 | 30,098,747,392 | 135.947 | 5.24 | 91.33 |
| 3-A | 542,501 | 2,170,009 | 0 | 29,061,898,240 | 131.264 | 5.28 | 90.84 |
| 4-A | 537,961 | 2,151,851 | 0 | 28,818,710,528 | 130.166 | 5.34 | 95.91 |
| 5-B | 558,949 | 558,953 | 1,676,847 | 29,937,573,888 | 135.219 | 5.34 | 92.07 |
| 6-C | 0 | 0 | 0 | 456,187,904 | 2.060 | 6.05 | 94.85 |

### Which interval was longest on late GETs?

The [replay](../ci/live_misses.py) counts each late GET once. It checks the longest request and miss count in each affected second against the client stream. Other server covers the remainder of admission through readiness after queue and read time. Admission measures dispatch to admission. Release, return, send and client divide the time from reply readiness through client verification, with the [send interval clipped](owner-watch.md#larger-event-recordings) at the verified reply. The largest interval can be shorter than 250 µs.

| Run | Prior reply | Other dispatch | Owner queue | Read | Other server | Admission | Release | Return | Send | Client | Tie |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-C | 0 | 5 | 0 | 17 | 27 | 80 | 0 | 2 | 0 | 6 | 0 |
| 2-B | 0 | 16 | 1 | 77 | 16 | 45 | 1 | 4 | 3 | 11 | 0 |
| 3-A | 0 | 5 | 3 | 182 | 26 | 71 | 0 | 9 | 9 | 5 | 0 |
| 4-A | 0 | 6 | 0 | 223 | 23 | 69 | 0 | 8 | 7 | 6 | 0 |
| 5-B | 0 | 13 | 0 | 143 | 31 | 71 | 0 | 2 | 5 | 2 | 0 |
| 6-C | 0 | 14 | 0 | 167 | 366 | 1,095 | 1 | 1 | 30 | 30 | 0 |

Across all 918,000 GETs the total prior-reply wait was zero. The longest scheduled GET took 2.76 ms. The [earlier 47 ms queue](ssd-waits.md) did not recur here. In the final control 1,663 of 1,704 late GETs would still have missed using the round trip alone. Dispatch to admission was the longest single interval on 1,095. All 20 connections saw misses and 731 misses occurred in seconds 21–30. The two controls used the same images and wrote exactly the same bytes. The cause of the difference between them remains open.

Combining source reads improved scheduled GET p99 in both orders. The number of late GETs fell from 652 to 441 across the two minutes per policy. The observed read interval was the largest component on 405 of 652 late GETs with separate reads and on 220 of 441 with combined reads. Run 4 missed seconds 50 and 53. The read was longest for 46 of their 70 late GETs. The two combined runs passed every second.

During the combined runs 1,120,970 source submissions covered 4,483,855 logical sources. Nearly three quarters of the submissions for that work were avoided. The corresponding runs with separate reads covered 4,321,860 sources. The faster traversal did more work before the kill. The target received 3.6% more bytes in the first pair and 3.9% more in the second. Keep combined reads optional given the [mixed results on virtual PCIe](reclaim-reads.md#paired-results).

### Why did cleanup write so much?

Owner 3 began with 753,090 data pages, just 193 pages short of the 75% trigger. About 65 full overwrites on this owner can start a scan. Even after the full minute only 27,000 of the original million values have been replaced. As the cleaner walks from the head of the log it has to write most records again to retire their old pages. The [engine](../src/engine.cpp) checks occupancy after each committed slice. A change during a pass can prompt another scan if occupancy is still high. This makes it possible to read more than two million sources in a minute while receiving just 27,000 SETs. Coalescing changes how the cleaner submits these reads. It cannot eliminate the relocation writes.

### Did multiple delays affect the same GET?

In run 6-C there were 1,704 late GETs. Only 20 spent the full 250 µs getting to admission, and just five spent that much time in the read itself. Several shorter intervals can exhaust the budget together.

The [calculation](../ci/live_alignment.py) keeps every measured duration. Group GETs by connection, storage owner and whether the GET submitted a read. Reassign **one** interval uniformly within each group while keeping every other interval on its original request. Each cell gives the expected late count when the group covers **the minute / one scheduled second**. The second case sums over all seconds. This preserves each group’s total time and distribution for that interval. It changes which intervals occur together. Delivery runs from readiness through verification. All server includes both read and other server time. The columns are separate calculations.

| Run | Actual late | Admission | Read | Other server | Delivery | All server |
|---|---:|---:|---:|---:|---:|---:|
| 1-C | 137 | 78.8 / 80.2 | 92.0 / 93.5 | 78.8 / 80.9 | 106.7 / 108.5 | 86.1 / 87.7 |
| 2-B | 174 | 179.0 / 160.3 | 149.6 / 128.6 | 180.3 / 165.2 | 129.8 / 130.1 | 143.9 / 137.9 |
| 3-A | 310 | 358.5 / 316.7 | 307.5 / 243.6 | 372.9 / 309.9 | 271.5 / 265.7 | 284.6 / 274.0 |
| 4-A | 342 | 365.1 / 323.0 | 267.6 / 233.6 | 357.4 / 327.9 | 238.6 / 248.9 | 243.2 / 244.5 |
| 5-B | 267 | 270.6 / 258.4 | 238.8 / 219.3 | 268.5 / 254.5 | 225.3 / 232.6 | 242.1 / 241.9 |
| 6-C | 1,704 | 1,044.0 / 1,213.1 | 1,305.7 / 1,409.8 | 1,198.2 / 1,336.8 | 1,238.9 / 1,343.9 | 1,184.8 / 1,339.1 |

For 6-C, reassigning admission time even within the same second gave 1,213.1 expected misses. Reassigning only read time gave 1,409.8. The observed clustering mattered. The other four runs with cleaning behaved differently. Reassigning admission across the full minute increased the expected count in each. These are comparisons of recorded intervals. They cannot predict how the queues would react to a code change or identify a common cause.

For a group of size *n*, each eligible donor has probability 1/*n* of supplying the chosen interval. Subtract the original interval from each GET and count donor durations that bring it back to at least 250 µs. Sum those counts and divide by *n*. This gives the exact expectation without sampling. The [tests](../tests/live_tail_results.py) compare it with all permutations of small groups. Each `alignment.json` retains the two raw trace digests and counts grouped by size, with the number of groups, number of observed misses and five ordered-pair counts in column order.

## Pacing cleanup

The next four minutes used a fresh million-key load on the same VM. All four restored that load and used separate source reads at 75%. Compare 1-A against 2-P and 4-A against 3-P **within this series**. P adds [page-based pacing](reclaim-pacing.md). It waits for new data to accumulate before issuing the next slice. A 10 ms timer and a low-space override also allow progress. The server binary, durable publication path, request rate and client schedule were unchanged. The driver retained the per-owner counters from the last INFO before killing the server. Both processes restarted after each arm and every scan verified all one million states.

The table definitions above apply to this series as well.

| Run | Trigger | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Failing seconds | Peak backlog |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 75% | 229.8 | 227.2 | 856.1 | 806 | 7 | 1 |
| 2-P | 75% | 249.1 | 248.6 | 568.3 | 1,480 | 20 | 1 |
| 3-P | 75% | 286.1 | 285.4 | 623.6 | 3,792 | 51 | 1 |
| 4-A | 75% | 215.8 | 213.9 | 768.0 | 219 | 0 | 1 |

**Keep pacing off by default.** In these two pairs pacing improved SET p99 and the observed read interval but worsened scheduled GET p99. The two paced runs missed 71 of 120 one-second windows. The unpaced controls missed seven. For each policy the sample includes just two minutes on a shared VM.

| Run | Prior µs | Owner queue µs | Read µs | Outside µs | SET data µs | Descriptor µs | Target gaps |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 0.0 | 1.9 | 113.2 | 137.2 | 153.8 | 95.2 | 21 |
| 2-P | 0.0 | 1.9 | 84.4 | 143.2 | 66.6 | 42.7 | 1 |
| 3-P | 0.0 | 2.1 | 89.9 | 168.8 | 70.8 | 45.1 | 2 |
| 4-A | 0.0 | 1.6 | 112.3 | 119.7 | 143.0 | 85.6 | 5 |

| Run | Cleanups | Source reads | Reads saved | Bytes written | Write ratio | Open s | Scan s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 520,364 | 2,081,463 | 0 | 27,884,085,248 | 125.944 | 5.34 | 95.61 |
| 2-P | 24,451 | 97,804 | 0 | 1,723,047,936 | 7.783 | 5.75 | 107.28 |
| 3-P | 24,403 | 97,616 | 0 | 1,720,475,648 | 7.771 | 6.15 | 93.54 |
| 4-A | 543,168 | 2,172,674 | 0 | 29,097,230,336 | 131.424 | 5.24 | 95.63 |

### How much work was left?

The [stop sample](reclaim-pacing.md#matched-trials) shows the last published occupancy as seen by INFO. Pages to release sums the net pages each owner would have to shed to get below 753,283 pages. Retired pages can include records the cleaner has to copy to the tail. Relocated pages measure that copying. The difference estimates net space recovered. Pending includes an active publication. Counters can advance during sampling. Growth, timer and pressure count reasons for subsequent paced slices.

| Run | Pending owners | Data pages | Pages to release | Retired pages | Relocated pages | Growth | Timer | Pressure |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 4 | 3,015,994 | 2,866 | 6,242,489 | 6,175,794 | — | — | — |
| 2-P | 4 | 3,074,116 | 60,988 | 293,412 | 284,841 | 11,758 | 12,688 | 0 |
| 3-P | 4 | 3,074,096 | 60,968 | 292,836 | 284,244 | 11,787 | 12,612 | 0 |
| 4-A | 3 | 3,015,782 | 2,656 | 6,516,106 | 6,449,199 | — | — | — |

Controller bytes through the kill fell by 93.8% and 94.1% in the paced arms. Yet each paced trial left about 61,000 pages to release, versus 2,656–2,866 pages without pacing. The unpaced trials copied back 98.9–99.0% of retired pages. Even the paced runs copied about 97% of retired pages. Pacing mainly reduced the amount of cleanup completed by the end of the run. We need a [comparison that includes later writes](settled-cleaning.md) on this population before estimating total savings.

### The paced GET distribution

In 2-P and 3-P the longest interval on 1,013 and 1,631 late GETs respectively was the observed read. Only one read in 2-P and two reads in 3-P consumed the entire budget on their own. Reassigning read durations within the same second, connection, owner and submission class gave 644.5 and 2,168.5 expected late GETs, compared with 1,480 and 3,792 measured. Reassigning delivery time had a similar effect. These separate calculations measure sensitivity to which intervals occur together. They do not isolate a hardware or scheduling cause.

| Run | Prior reply | Other dispatch | Owner queue | Read | Other server | Admission | Release | Return | Send | Client | Tie |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 0 | 27 | 1 | 387 | 51 | 276 | 4 | 10 | 20 | 30 | 0 |
| 2-P | 0 | 9 | 0 | 1,013 | 69 | 346 | 1 | 30 | 4 | 8 | 0 |
| 3-P | 0 | 11 | 0 | 1,631 | 310 | 1,317 | 0 | 487 | 23 | 13 | 0 |
| 4-A | 0 | 13 | 0 | 143 | 17 | 38 | 0 | 3 | 1 | 4 | 0 |

| Run | Actual late | Admission | Read | Other server | Delivery | All server |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 806 | 736.0 / 702.2 | 761.1 / 668.2 | 864.6 / 799.9 | 588.7 / 620.6 | 706.1 / 688.7 |
| 2-P | 1,480 | 1,315.2 / 1,355.3 | 584.3 / 644.5 | 1,307.2 / 1,339.1 | 590.5 / 656.7 | 575.8 / 667.0 |
| 3-P | 3,792 | 3,246.9 / 3,314.9 | 2,066.8 / 2,168.5 | 3,379.6 / 3,426.1 | 2,056.3 / 2,172.3 | 2,053.4 / 2,183.2 |
| 4-A | 219 | 284.9 / 246.5 | 251.8 / 187.6 | 274.2 / 235.7 | 182.1 / 181.7 | 222.0 / 210.4 |

## Reproduce

Use the [SPDK setup with the target recorder](live-stages.md#reproduce). Configure the Release build with `-DTOWER_SPDK=ON -DTOWER_LARGE_OWNER_WATCH=ON` and build `towerd`, `latency`, `route_counts` and `towerctl`. Keep temporary files on an empty RAM filesystem with room for two sets of images and working files. This run used a 42 GiB tmpfs. Run in the build directory with the temporary mount at `/out/ram`. Use fresh output paths each time.

```sh
export TOWER_LARGE_OWNER_WATCH=1 TMPDIR=/out/ram
python3 -B /src/ci/live_churn_trial.py /out/large --count 1000000 --seconds 60 --rate 3000 --compare-cleaning CBAABC --reopen-pct 95 --trace-stages
python3 -B /src/ci/reclaim_reads_report.py /out/large CBAABC
for arm in /out/large/[1-6]-?; do
    python3 -B /src/ci/live_tail.py --misses "$arm" > "$arm/timing.json"
    python3 -B /src/ci/live_alignment.py "$arm" "$arm" > "$arm/alignment.json"
done
python3 -B /src/ci/live_tail.py --results /out/large CBAABC
```

From the repository root, rebuild the tables from the [retained records](results/reclaim-reads/gce-controls/million).

```sh
python3 -B ci/live_tail.py --results docs/results/reclaim-reads/gce-controls/million CBAABC
python3 -B ci/live_alignment.py --results docs/results/reclaim-reads/gce-controls/million/*
python3 -B tests/live_tail_results.py
```

For the [paced comparison](results/reclaim-reads/gce-controls/pacing), use `/out/pace` in place of `/out/large`, `APPA` in place of `CBAABC` and `[1-4]-?` for the loop. To check the saved results, run both `--results` commands with the `pacing` directory in place of `million` and `APPA` as the order for `live_tail.py`.

Each folder contains the original client stream, load and recovery receipt, aggregate timings, raw client and request SHA-256 digests, and durations for every late GET. Full binary traces are excluded from Git. Recomputing the exact ranks from individual on-time requests requires those raw traces. The [tests](../tests/live_tail_results.py) replay smaller raw recordings, reconcile each saved rank with the client histograms where available and check the published tables against the saved evidence.
