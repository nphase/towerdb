# Spacing the idle drain when GETs overlap

The [continuous-read experiment](read-interval.md#at-16000-operations-per-second) found that pacing by page count reduced writes but made GETs slower when only reads arrived. At 16,000 operations/s, the median one-second GET p99 rose by 86 and 124 µs in the seconds with evidence of paced cleanup. This follow-up tests whether readers benefit from leaving gaps between cleanup steps.

## What changes

Both policies start cleanup at 76% and pace it by foreground page growth. After 100 ms without a logical append, each owner can work through deferred cleanup. The control, E, drains continuously. J adds [`--reclaim-read-duty-pct 50`](reclaim-pacing.md#spacing-idle-cleanup-during-reads). During the drain, if an automatic slice overlaps at least one issued GET, the owner requests a delay equal to the elapsed time of that slice, capped at 10 ms. The delay starts only after the final flush and retirement. A slice with no competing GETs requests no delay.

The previous work used a different guest. Compare E and J within each new pair. They start from byte-identical sealed images, follow the same arrival and mutation sequence, use the same 20 mutual TLS connections and retain both durable barriers. Reopen at a 95% trigger after killing the server and target, check every value or expected absence and require zero writes during recovery.

## Reading the tables

The [workload and verification rules](read-interval.md#workload) apply unchanged. GET latency includes time waiting on a previous reply. Every one-second window has an exact allowance of 1% late GETs. The clock starts at scheduled arrival and a GET reaching 250 µs is late. First and resumed bytes each include the subsequent drain. The last SET reply starts the timer for the mid-run idle check. Final idle is measured from driver exit.

The matched seconds use J as the reference. Two complete INFO samples within the same second must show new cleanup commits. Use the same seconds in E. The final table splits these seconds further.

- Both cleaning includes only seconds with observed commits in both runs.
- Extra cleaning includes only seconds with observed J commits when E had already confirmed idle for the whole second.
- Quiet requires both runs to be confirmed idle throughout the second. Incomplete transition windows can fall outside all three subsets. The phase p99 and deadline counts always include them.

The subset GET and RTT columns are medians of one-second p99s, in microseconds. The phase tables use pooled histograms. Requested seconds sum the four owners' requested pauses from the first INFO observation to confirmed settlement. That total can exceed the time on the clock. The later counter extends from there through resumption and final settlement. The [report checks](../ci/read_interval.py) bound each owner's counters against its completed cleaner publications and the 10 ms cap.

The table of [latency bounds](read-interval.md#separating-a-queue-from-a-slow-round-trip) gives minimum counts of failing seconds. The 10 ms column counts individual GETs with a direct prior-reply wait that long. The peak is the failed second with the highest scheduled GET p99. Component p99s can refer to different requests.

## Short comparison

A fresh N2 guest with 16 vCPUs ran the [native four-owner build](https://github.com/nphase/towerdb/commit/07786c22ee15ebaba61e1baeeffc84593d28c6bc), the client and the SPDK v25.05 NVMe/TCP target on one kernel. Four files on tmpfs held the namespaces. This tests process loss on a powered target. It cannot qualify physical NVMe wear, power loss or remote latency.

The [16,000-key pilot](results/reclaim-reads/read-duty/pilot) used six seconds of 85/15 mixed traffic, four seconds of reads, then six mixed seconds at 3,000 operations/s. Both runs verified all 15,661 surviving values and 339 absent keys. J requested 389 pauses during the read interval. Both arms completed the same number of cleanup publications during the pause, wrote the same number of bytes and settled within the same observation interval.

**Only one of 32 seconds passed.** No GET waited for a previous reply. Of the 4,083 late GETs, 3,978 spent at least 250 µs between dispatch and verification. The short control was much slower than the [earlier pilot](read-interval.md#short-pilot) on another guest. The client could run on guest CPUs 10 and 11. The guest reported CPUs 2 and 10 as siblings on one core. This establishes potential contention with owner 0. It does not establish why this VM was slower.

| Run | First GET p99 µs | Read-only GET p99 µs | Resumed GET p99 µs | First SET p99 µs | Resumed SET p99 µs |
|---|---:|---:|---:|---:|---:|
| 1-E | 321.5 | 315.4 | 330.2 | 562.2 | 597.0 |
| 2-J | 300.0 | 308.7 | 308.2 | 538.6 | 542.7 |

| Run | First late | Read-only late | Resumed late | Failing seconds | Peak backlog | Matched seconds | Late in matched seconds | Worst matched p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 811 | 616 | 1,235 | 16 | 0 | 1 | 132 | 311.3 |
| 2-J | 506 | 406 | 509 | 15 | 0 | 1 | 139 | 324.1 |

| Run | Cleaning commits during reads | Idle confirmed s | Stale at pause | First bytes | Resumed bytes | Final stale | Final idle s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 1,889 | 1.00 | 2,693 | 206,761,984 | 221,880,320 | 3,198 | 0.52 |
| 2-J | 1,889 | 1.00 | 2,693 | 206,761,984 | 221,880,320 | 3,198 | 0.52 |

| Run | Cleaning GET µs | Cleaning RTT µs | Quiet seconds | Quiet GET µs | Quiet RTT µs | Quiet late | Quiet failing seconds | Resumed write ratio | Of which copies |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 311.3 | 307.7 | 1 | 321.5 | 320.5 | 174 | 1 | 10.02 | 7.23 |
| 2-J | 324.1 | 319.5 | 1 | 301.1 | 300.5 | 86 | 1 | 10.02 | 7.23 |

| Run | GETs ≥250 µs | RTT only | Dispatch only | Both | Sum only | Waited on GET | Waited on SET | Late with prior wait | Slowest GET µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 2,662 | 2,602 | 3 | 1 | 56 | 0 | 0 | 0 | 1,142.5 |
| 2-J | 1,421 | 1,374 | 3 | 1 | 43 | 0 | 0 | 0 | 3,291.7 |

| Run | Failed s | RTT alone ≥ | Dispatch alone ≥ | After removing prior waits ≥ | GETs waiting ≥10 ms, at least | Peak second | GET p99 µs | Dispatch p99 µs | RTT p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 16 | 16 | 0 | 16 | 0 | 6 | 355.8 | 9.1 | 355.3 |
| 2-J | 15 | 15 | 0 | 15 | 0 | 2 | 334.8 | 8.5 | 332.8 |

| Run | Duty % | Pauses during reads | Requested s across owners | Later pauses | Both cleaning s | Both GET µs | Both RTT µs | Extra cleaning s | Extra GET µs | Extra RTT µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | off | 0 | 0.000 | 0 | 1 | 311.3 | 307.7 | 0 | — | — |
| 2-J | 50 | 389 | 0.108 | 0 | 1 | 324.1 | 319.5 | 0 | — | — |

To inspect [all failed seconds](results/reclaim-reads/read-duty/pilot), run the report below. The tables here omit individual failures when there are many of them.

## One million keys at 16000 operations per second

**The comparison failed the mid-run idle check.** In the [four client streams and restart receipts](results/reclaim-reads/read-duty/fast), E and J each ran twice from identical images in reverse pair order. Each run scheduled 60 seconds of 85/15 traffic, 30 seconds of GETs, then a second mixed minute. No per-request trace ran. Every SET used durable acknowledgment. Owner 0 was still publishing at the last INFO sample in both J runs. Its data pages exceeded the largest count below the trigger by 740 and 4,774 pages respectively. The observer cannot tell whether cleanup finished in the roughly half a second remaining before writes resumed.

The [strict report](../ci/read_interval_report.py) rejects these inputs. A [separate diagnostic](../ci/read_backlog_report.py) keeps the actual failure and checks the final scan, final settlement, arrival windows and observed work. Each owner has its own log. Pages to release are summed across owners without applying another owner's spare space. The receipt field `settled_pauses` identifies the final sample in the read interval. It does not prove settlement. Total bytes cover the entire workload and subsequent cleanup. Neither pair qualifies for separate write amplification before and after the pause.

All 1,152,000 SETs succeeded. After final settlement the four process-loss scans each verified 982,000 current values and 18,000 expected absences, with no recovery writes. The same one million IDs were reused. Foreground SETs did not turn over each owner's log.

| Run | Last sample s | Pending owners | Pages to release | Idle confirmed s | Final stale pages | Total controller bytes |
|---|---:|---|---:|---:|---:|---:|
| 1-E | 29.501 | none | 0 | 22.00 | 107,295 | 29,583,376,384 |
| 2-J | 29.502 | 0 | 740 | unconfirmed | 107,295 | 29,583,814,656 |
| 3-J | 29.501 | 0 | 4,774 | unconfirmed | 107,294 | 29,581,684,736 |
| 4-E | 29.502 | none | 0 | 23.00 | 107,299 | 29,580,820,480 |

| Run | First GET p99 µs | Read-only GET p99 µs | Resumed GET p99 µs | First SET p99 µs | Resumed SET p99 µs |
|---|---:|---:|---:|---:|---:|
| 1-E | 355.8 | 410.6 | 318.0 | 837.6 | 732.2 |
| 2-J | 339.5 | 348.7 | 339.5 | 764.9 | 826.4 |
| 3-J | 354.3 | 407.0 | 382.5 | 855.0 | 971.8 |
| 4-E | 422.9 | 486.9 | 375.8 | 1,017.9 | 934.9 |

**The time saved depended on the interval.** In the first 22 and 23 read-only seconds respectively, both policies were observed cleaning. J reduced the median one-second GET p99 by 73 and 91 µs. In the five or six additional seconds where J was still active and E was confirmed idle, the direction changed between pairs. Resumed GET and SET p99 were higher with J in both pairs. Total controller traffic differed by less than 0.01% within each pair. The controls differed by 76 µs in pooled read-only GET p99, so two pairs on this guest give little precision.

| Run | Duty % | Pauses during reads | Requested s across owners | Later pauses | Both cleaning s | Both GET µs | Both RTT µs | Extra cleaning s | Extra GET µs | Extra RTT µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | off | 0 | 0.000 | 0 | 22 | 434.2 | 359.2 | 6 | 286.2 | 219.1 |
| 2-J | 50 | 131,476 | 46.277 | 325 | 22 | 361.0 | 298.0 | 6 | 306.4 | 245.0 |
| 3-J | 50 | 131,209 | 48.097 | 661 | 23 | 400.9 | 337.4 | 5 | 372.2 | 319.5 |
| 4-E | off | 0 | 0.000 | 0 | 23 | 491.5 | 410.6 | 5 | 435.7 | 332.3 |

### What delayed the GETs

In [second 107 of 1-E](results/reclaim-reads/read-duty/fast/1-E/stream.txt), the scheduled GET p99 reached 15.60 ms. Dispatch p99 was 15.02 ms and round-trip p99 was 0.86 ms. The 13,600 scheduled GETs accumulated 5.953 seconds waiting for previous replies across the 20 connections. At least 21 individual waits reached 10 ms. A separate failure was already present in that second because round trips alone exceeded the target. The counters cannot identify the first delayed operation. This is a different test from the [47 ms remote PCIe observation](remote-ssd.md#what-caused-the-47-ms-tail).

Across the four runs, **8 of 600 seconds passed**. The earlier guest passed [592 of 600](read-interval.md#at-16000-operations-per-second) under a different policy comparison. There were 423,405 late GETs in 8,448,000 on this guest. At least 466 seconds failed on round-trip time alone. After subtracting prior-reply waits, at least 563 seconds would still fail on these recorded times. The recorded queueing accounts for only part of the delay. Leave read duty off by default.

| Run | GETs ≥250 µs | RTT only | Dispatch only | Both | Sum only | Waited on GET | Waited on SET | Late with prior wait | Slowest GET µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 85,297 | 38,207 | 1,318 | 1,370 | 44,402 | 683 | 401 | 1,055 | 22,337.0 |
| 2-J | 73,067 | 30,386 | 1,266 | 554 | 40,861 | 124 | 285 | 366 | 3,344.4 |
| 3-J | 104,058 | 49,250 | 1,748 | 868 | 52,192 | 43 | 605 | 567 | 1,874.3 |
| 4-E | 160,983 | 76,891 | 2,433 | 1,421 | 80,238 | 24 | 785 | 709 | 1,664.5 |

| Run | Failed s | RTT alone ≥ | Dispatch alone ≥ | After removing prior waits ≥ | GETs waiting ≥10 ms, at least | Peak second | GET p99 µs | Dispatch p99 µs | RTT p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 146 | 96 | 1 | 134 | 21 | 107 | 15,597.6 | 15,024.1 | 860.2 |
| 2-J | 148 | 103 | 1 | 144 | 0 | 58 | 1,122.3 | 841.7 | 288.3 |
| 3-J | 150 | 129 | 0 | 143 | 0 | 84 | 504.8 | 202.2 | 419.8 |
| 4-E | 148 | 138 | 0 | 142 | 0 | 71 | 551.9 | 199.7 | 449.5 |

## Checking client CPU placement

For these runs only, E selects CPUs 10 and 11 for the timed workload process and K keeps the same server settings but moves the client away from the core shared with an owner. The [driver](../ci/client_placement.py) requires one reported sibling of an owner in the original pair, selects a spare core and records the guest topology, the owners' actual CPUs and the affinity mask inherited by the latency process. There is no per-thread pinning inside that mask. The guest topology does not establish isolation on the underlying host. The observer, target, loading and post-restart scan retain their original settings.

The short run uses the same schedule as the 16,000-key pilot. The second comparison uses 30 seconds of mixed 85/15 traffic, 10 seconds of reads and another 30 mixed seconds, all at 16,000/s. Each of the four runs starts with the same 16,000 keys. The previous reply still has to finish before the next request on the same socket. The [turnover calculation](idle-drain.md#foreground-turnover) charges the full outstanding backlog against every owner. Later window counts begin with the first complete second after every owner's acknowledged SET data has spanned its own log. The client p99 still includes all earlier requests.

### At 3000 operations per second

The [four 16-second runs](results/reclaim-reads/read-duty/mask) used the [placement driver](https://github.com/nphase/towerdb/commit/f5bbde5adbd000989eb0aea730243104c6dd177e) and the same server and client binaries as the preceding million-key test. All four started from one sealed image. Controller bytes were identical at 427,696,128 per run. All 64,000 post-restart checks passed. Each scan found 15,661 values and 339 absences.

Moving from CPUs 10 and 11 to 11 and 13 lowered pooled GET p99 by 7.7 µs in one pair and raised it by 4.1 µs in the other. **All 64 seconds failed on round trips alone.** No GET waited behind an earlier reply. Of 170,400 GETs, 16,146 were late. The controller ratio is total controller bytes through final idle divided by the incoming key and value bytes for SETs.

| Run | Client CPUs | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Failed seconds | First span by s | Failures after span | Controller ratio |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 10, 11 | 331.3 | 328.7 | 601.1 | 3,325 | 16 | — | — | 9.66 |
| 2-K | 11, 13 | 323.6 | 321.5 | 577.5 | 2,955 | 16 | — | — | 9.66 |
| 3-K | 11, 13 | 350.7 | 348.2 | 650.2 | 5,796 | 16 | — | — | 9.66 |
| 4-E | 10, 11 | 346.6 | 340.0 | 634.9 | 4,070 | 16 | — | — | 9.66 |

| Run | Failed s | RTT alone ≥ | Dispatch alone ≥ | After removing prior waits ≥ | GETs waiting ≥10 ms, at least | Peak second | GET p99 µs | Dispatch p99 µs | RTT p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 16 | 16 | 0 | 16 | 0 | 3 | 368.1 | 13.4 | 367.1 |
| 2-K | 16 | 16 | 0 | 16 | 0 | 6 | 393.7 | 8.4 | 387.6 |
| 3-K | 16 | 16 | 0 | 16 | 0 | 2 | 864.3 | 8.3 | 864.3 |
| 4-E | 16 | 16 | 0 | 16 | 0 | 13 | 391.7 | 14.1 | 389.6 |

### Through repeated log turnover

The [70-second runs](results/reclaim-reads/read-duty/span) used the same CPU masks at 16,000 operations/s. The minimum SET count is the lowest number of verified acknowledgments on any single owner by the end of the schedule. An [independent replay](../ci/reclaim_reads_report.py) visits SETs in scheduled order and checks each socket's completion count against every owner's counts from the [key-by-key restart scan](../tools/live_churn.py). It subtracts the GET-only interval from the completed rounds, counts a key as changed on its first visit and checks expiry on the last visit. This uses a fixed number of counters per lane and owner.

Each log has 16,514 data pages. The foreground data from 5,505 full SETs fills one span. The count of whole spans uses the actual three pages per acknowledged SET without charging expiry, descriptors or copies. The timing of the first span uses the more conservative second-boundary calculation above. The later windows include the read-only interval. Covering a log with foreground writes does not establish steady-state wear.

Each run changed every key and made 128,000 repeat SETs. The four restarts checked 15,001 current values and 999 absences apiece with zero recovery writes. Each owner acknowledged at least 35,199 SETs by the deadline. The first complete span was established by the end of second 10, leaving 60 complete seconds per run for the later comparison.

**The client on separate guest cores was faster in both pairs.** Moving to CPUs 11 and 13 reduced pooled GET p99 from 373.8 to 278.0 µs and from 458.2 to 314.9 µs. Both mixed intervals and the read-only interval improved in both pairs. All 576,000 durable SETs eventually succeeded. The 27 passing seconds of 280 all used the separate mask. After the first span, that mask passed 26 of 120 seconds. The original passed zero of 120.

| Run | Client CPUs | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Failed seconds | First span by s | Failures after span | Controller ratio |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 10, 11 | 373.8 | 298.5 | 872.4 | 45,775 | 70 | 10 | 60/60 | 5.29 |
| 2-K | 11, 13 | 278.0 | 253.7 | 797.7 | 14,880 | 49 | 10 | 40/60 | 5.29 |
| 3-K | 11, 13 | 314.9 | 288.3 | 916.5 | 26,040 | 64 | 10 | 54/60 | 5.29 |
| 4-E | 10, 11 | 458.2 | 352.8 | 1,069.1 | 89,435 | 70 | 10 | 60/60 | 5.29 |

| Run | Minimum SETs by deadline | Full spans per owner, at least | GETs after first span | Late after first span | Worst GET p99 after first span µs |
|---|---:|---:|---:|---:|---:|
| 1-E | 35,199 | 6 | 840,000 | 38,331 | 475.6 |
| 2-K | 35,199 | 6 | 840,000 | 12,640 | 335.4 |
| 3-K | 35,199 | 6 | 840,000 | 22,023 | 366.6 |
| 4-E | 35,199 | 6 | 840,000 | 77,957 | 544.8 |

| Run | First GET p99 µs | Read-only GET p99 µs | Resumed GET p99 µs | First SET p99 µs | Resumed SET p99 µs |
|---|---:|---:|---:|---:|---:|
| 1-E | 392.2 | 356.4 | 361.5 | 919.6 | 825.3 |
| 2-K | 273.9 | 213.2 | 294.4 | 748.5 | 826.4 |
| 3-K | 315.4 | 255.7 | 328.2 | 899.1 | 933.9 |
| 4-E | 444.9 | 461.3 | 469.5 | 984.1 | 1,130.5 |

| Run | Failed s | RTT alone ≥ | Dispatch alone ≥ | After removing prior waits ≥ | GETs waiting ≥10 ms, at least | Peak second | GET p99 µs | Dispatch p99 µs | RTT p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 70 | 55 | 0 | 69 | 0 | 16 | 475.6 | 201.2 | 369.2 |
| 2-K | 49 | 35 | 0 | 47 | 0 | 62 | 335.4 | 95.5 | 306.7 |
| 3-K | 64 | 57 | 0 | 61 | 0 | 47 | 366.6 | 101.2 | 337.4 |
| 4-E | 70 | 70 | 0 | 70 | 0 | 52 | 544.8 | 220.9 | 413.2 |

At least 217 seconds failed on round-trip time alone. Removing direct prior-reply waits from this recording leaves at least 247 failures. Even the better mask had round-trip p99 over 250 µs in both pooled runs.

## Decision

A [follow-up on a new guest](live-payloads.md#through-six-log-spans-per-owner) held the poller CPUs fixed and compared inline and queued value generation. All 560 seconds passed. The change helped dispatch in all four pairs. GET p99 moved by less than 1 µs in each pair. Different guest placement prevents a direct attribution of the earlier misses.

Use separate guest cores as a control in the next high-rate test. Keep the existing client mask available to repeat these runs. The first and last controls were much slower than the middle trials. This order does not rule out changing host load. Interleave more pairs, record CPU residency and repeat with a client on a separate host. Keep the arrival schedule, full-size replies and durable write barriers fixed.

Leave the cleanup pause disabled. Repeat at one million keys with separate client cores and continue sampling beyond 30 seconds while retaining the original deadline. The smaller CPU test used E's cleanup policy in every run and cannot answer whether moving the client would let J finish on time.

## Reproduce

Use [the Linux SPDK build](idle-drain.md#reproduce) with empty output directories. Run from the build directory with four disposable file targets and a separate temporary filesystem for their copies.

```sh
python3 -B /src/ci/live_churn_trial.py /out/pilot --count 16000 --seconds 16 --read-seconds 4 --rate 3000 --compare-cleaning EJ --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/fast --count 1000000 --seconds 150 --read-seconds 30 --rate 16000 --compare-cleaning EJJE --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/mask --count 16000 --seconds 16 --read-seconds 4 --rate 3000 --compare-cleaning EKKE --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/span --count 16000 --seconds 70 --read-seconds 10 --rate 16000 --compare-cleaning EKKE --settle-cleaning --reopen-pct 95
python3 -B /src/ci/read_interval_report.py /out/mask EKKE
python3 -B /src/ci/read_interval_report.py /out/span EKKE
python3 -B /src/ci/read_interval_report.py /out/pilot EJ
python3 -B /src/ci/read_interval_report.py /out/fast EJJE
```

On the archived million-key inputs the last command must fail with `cleanup still pending before resumption`. For those runs, [the diagnostic](../ci/read_backlog_report.py) requires a pending owner, reconciles the complete workload, final controller writes and restart checks, and omits the contested byte split. Run it with `python3 -B ci/read_backlog_report.py docs/results/reclaim-reads/read-duty/fast EJJE` from the repository root.
