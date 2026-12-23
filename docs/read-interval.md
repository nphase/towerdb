# Continuous reads while writes pause and resume

This experiment asks how much scheduled GET latency changes while [automatic cleanup drains](reclaim-pacing.md#draining-after-writes-stop) and when SETs resume. The normal mixed workload remains unchanged unless `--read-seconds` is set.

## Workload

The [latency client](../tools/latency.cpp) uses 20 persistent mutual TLS connections throughout. The small fixture runs for 6, 4 and 6 seconds. The million-key fixture runs for 60, 30 and 60 seconds.

1. At 3,000 operations/s, each mixed second schedules 2,550 GETs and 450 durable SETs. The 16,000/s option uses 13,600 GETs and 2,400 SETs per mixed second. Every value is 8 KiB. Some updates have a 100 ms TTL.
2. The middle interval schedules only GETs at the same total arrival rate. There are 450 or 2,400 more GETs per second than during mixed traffic. Expiry and cleanup can still write to the target.
3. The second mixed interval continues the same key, version and TTL sequence as if the middle period had taken no mixed slots. Expiry uses elapsed wall time. One complete scan after killing the server and target checks the result of both mixed intervals.

In live format 4, `seconds` and the top-level command count include the read-only interval. The live version plan counts only mixed commands and separately records the rate and read-only duration. The [client](../tools/live_schedule.hpp) looks up each key's last version on its original connection. Read-only lookups draw from new schedule positions beyond the two mixed halves and see their own lane's history up to the pause. The [independent verifier](../tools/live_churn.py) uses the inverse permutation and a count of mixed rounds per lane. The [stream checker](../tools/stream_check.py) verifies the phase counts and latencies against every one-second window. A GET taking at least 250 µs is late. The scheduled clock includes waiting for earlier replies.

## Establishing when cleaning finished

The [observer](../ci/read_interval.py) shares the client guest's Linux monotonic clock. It samples INFO after 25 ms, 180 ms and every half-second of the read-only interval. These probes add management work in all arms. The first sample must follow completion of the first mixed period and precede 100 ms after the last SET reply. This is a client timing reference. The server's timer starts from observed logical growth, including expiry, on each owner.

Every owner must have published the expected first set of writes. Once the last possible TTL has elapsed, require unchanged counters for at least 250 ms with no pending cleaning or publication. GETs may remain in flight. The stable state must persist through the final observation. Before writes resume, confirm the expected live population, compare the owners' written pages with the four target counters and check space released. After the second mixed period use the [ordinary settlement procedure](settled-cleaning.md) and recheck target writes before restarting. Open with a 95% trigger and require zero recovery writes. A failed separation check cannot establish the cost of the second mixed period.

## Interpreting the measurements

The read-only interval starts immediately after the first mixed schedule. GET p99 starts at scheduled arrival and ends after the client verifies the reply. Each phase uses its own histogram. Its percentile is the histogram bin's upper edge capped at the largest observation. Window pass counts use exact late counts before rounding.

Matched seconds are the read-only seconds during which two INFO observations entirely inside the second recorded an increase in automatic cleanup commits in the paced arm. Compare those same seconds in the ordinary arm, including seconds where the ordinary cleaner is already done. Counter sampling can miss activity between windows. These counts cannot attribute any individual late GET to cleaning.

Cleaning commits during reads span the first INFO sample through the final stable observation. Idle confirmed measures from the last SET acknowledgment until the second unchanged observation, including the sampling delay. Stale space counts data pages beyond the three pages per surviving full value. First bytes include writes through the settled read-only period. Resumed bytes include all writes after that until the final settlement. Times in the final idle column start when the driver exits.

The table with cleaning and quiet columns shows **medians of one-second p99s**, so each complete second counts once. These differ from the pooled phase p99s above them. The cleaning columns compare the matched seconds defined above. The quiet columns include only seconds that began after both runs confirmed idle and ended by the start of both final observations. Transition seconds and the end of the interval can fall into neither group. The full phase and the deadline counts still include them. RTT is the time from dispatch through reply verification.

The resumed write ratio divides all controller bytes written after resumption through the final settlement by incoming SET bytes, using 8 bytes per key plus 8,192 per value. The last column is the relocated data portion of that same ratio. Descriptors, new data and expiry remain in the total.

The last table splits late GETs into four disjoint groups across the entire run. RTT alone, dispatch alone, or each separately reached 250 µs, or only the sum reached 250 µs. Dispatch includes waiting for the prior reply on that connection. The two wait columns count **all** GETs that arrived while the previous GET or SET was unfinished. The late subset can overlap any of the four groups. Even a brief wait counts. This cannot tell us which replies would have met the deadline if issued on a different connection.

## Short pilot

The [two pilot runs](results/reclaim-reads/continuous/pilot) started from the same four images. Each verified 15,661 surviving values and 339 absences after a forced restart. The client received every reply on schedule by each second boundary. There were still 54 individual GETs taking at least 250 µs. The read-only GET p99 was 114.7 µs for both arms.

| Run | First GET p99 µs | Read-only GET p99 µs | Resumed GET p99 µs | First SET p99 µs | Resumed SET p99 µs |
|---|---:|---:|---:|---:|---:|
| 1-H | 113.7 | 114.7 | 114.0 | 205.1 | 196.4 |
| 2-E | 108.8 | 114.7 | 115.7 | 191.2 | 195.1 |

| Run | First late | Read-only late | Resumed late | Failing seconds | Peak backlog | Matched seconds | Late in matched seconds | Worst matched p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-H | 13 | 8 | 10 | 0 | 0 | 1 | 4 | 108.4 |
| 2-E | 1 | 9 | 13 | 0 | 0 | 1 | 1 | 111.7 |

| Run | Cleaning commits during reads | Idle confirmed s | Stale at pause | First bytes | Resumed bytes | Final stale | Final idle s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-H | 4 | 0.50 | 2,689 | 372,002,816 | 374,312,960 | 3,195 | 0.48 |
| 2-E | 1,884 | 1.00 | 2,690 | 206,483,456 | 221,478,912 | 3,201 | 0.48 |

| Run | Cleaning GET µs | Cleaning RTT µs | Quiet seconds | Quiet GET µs | Quiet RTT µs | Quiet late | Quiet failing seconds | Resumed write ratio | Of which copies |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-H | 108.4 | 107.4 | 1 | 119.2 | 119.2 | 2 | 0 | 16.91 | 13.58 |
| 2-E | 111.7 | 110.8 | 1 | 124.8 | 124.8 | 7 | 0 | 10.00 | 7.21 |

| Run | GETs ≥250 µs | RTT only | Dispatch only | Both | Sum only | Waited on GET | Waited on SET | Late with prior wait | Slowest GET µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-H | 31 | 24 | 5 | 0 | 2 | 0 | 0 | 0 | 828.2 |
| 2-E | 23 | 18 | 1 | 0 | 4 | 0 | 0 | 0 | 1,030.0 |

## Million-key setup

A new Ubuntu 24.04 N2 guest with 16 vCPUs ran the client, the native server and SPDK v25.05 on the same kernel. Four owners ran on guest CPUs 2, 4, 6 and 8. The two load workers ran on 10 and 11. The NVMe/TCP target ran on CPU 1 with four AIO files on tmpfs. These are guest CPU numbers. They do not guarantee physical isolation. The server had no value cache. The [server and client build](https://github.com/nphase/towerdb/commit/57291fde0f7c4f8cca36113abcc76a229ead1acc) used release settings.

Each series loads a million full values and restores the same starting images before every run within the series. Compare runs 1 and 2, then 4 and 3 to reverse the order. The letters A and H denote ordinary cleaning at 75% and 76% respectively. D and E use the corresponding trigger with page pacing and a 100 ms idle drain. The percentage controls when cleaning starts. It does not describe the fraction of keys occupied.

Each 3,000/s run schedules 396,000 GETs and 54,000 durable SETs. After killing both processes each scan must find the latest values for 996,625 keys and verify 3,375 absences with no recovery writes. These checks cover process loss on a powered RAM target. They give no evidence of power-loss survival or flash wear. The live population is 0.001% of 100 billion keys.

## One million keys at 75%

In [four runs](results/reclaim-reads/continuous/early) at 3,000/s, pacing and idle drain lowered mixed GET p99 in both orders. While only reads arrived, GET p99 **rose by 26.9 and 16.1 µs**. Both paced runs kept cleaning for much longer. The first 14 seconds of the pause in each pair had direct evidence of paced cleaning. All 56 matched one-second windows met the 250 µs target.

| Run | First GET p99 µs | Read-only GET p99 µs | Resumed GET p99 µs | First SET p99 µs | Resumed SET p99 µs |
|---|---:|---:|---:|---:|---:|
| 1-A | 131.1 | 107.3 | 130.3 | 450.6 | 392.2 |
| 2-D | 110.6 | 134.1 | 118.4 | 188.7 | 203.0 |
| 3-D | 108.3 | 126.8 | 113.5 | 202.8 | 211.2 |
| 4-A | 127.6 | 110.7 | 126.3 | 454.7 | 411.6 |

| Run | First late | Read-only late | Resumed late | Failing seconds | Peak backlog | Matched seconds | Late in matched seconds | Worst matched p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 18 | 135 | 14 | 1 | 0 | 14 | 29 | 115.8 |
| 2-D | 46 | 16 | 30 | 0 | 0 | 14 | 3 | 144.9 |
| 3-D | 38 | 18 | 40 | 0 | 0 | 14 | 8 | 160.3 |
| 4-A | 33 | 13 | 47 | 0 | 0 | 14 | 9 | 119.0 |

| Run | Cleaning commits during reads | Idle confirmed s | Stale at pause | First bytes | Resumed bytes | Final stale | Final idle s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 8,551 | 2.00 | 18,193 | 39,796,658,176 | 34,605,764,608 | 23,250 | 0.48 |
| 2-D | 201,904 | 14.00 | 18,190 | 11,846,492,160 | 11,435,384,832 | 23,250 | 12.60 |
| 3-D | 201,904 | 14.00 | 18,190 | 11,846,492,160 | 11,435,384,832 | 23,250 | 12.56 |
| 4-A | 7,077 | 1.50 | 18,191 | 39,389,147,136 | 34,581,315,584 | 23,249 | 0.49 |

| Run | Cleaning GET µs | Cleaning RTT µs | Quiet seconds | Quiet GET µs | Quiet RTT µs | Quiet late | Quiet failing seconds | Resumed write ratio | Of which copies |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 106.6 | 103.7 | 14 | 100.9 | 100.7 | 103 | 1 | 156.30 | 142.26 |
| 2-D | 140.4 | 140.2 | 14 | 108.2 | 107.8 | 10 | 0 | 51.65 | 45.65 |
| 3-D | 132.1 | 131.5 | 14 | 106.8 | 106.4 | 9 | 0 | 51.65 | 45.65 |
| 4-A | 109.8 | 109.6 | 14 | 110.4 | 110.2 | 2 | 0 | 156.19 | 142.16 |

| Run | GETs ≥250 µs | RTT only | Dispatch only | Both | Sum only | Waited on GET | Waited on SET | Late with prior wait | Slowest GET µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 167 | 155 | 7 | 0 | 5 | 0 | 0 | 0 | 1,064.0 |
| 2-D | 92 | 78 | 4 | 0 | 10 | 0 | 0 | 0 | 1,153.5 |
| 3-D | 96 | 73 | 9 | 0 | 14 | 0 | 0 | 0 | 837.8 |
| 4-A | 93 | 72 | 8 | 0 | 13 | 0 | 0 | 0 | 988.3 |

The median one-second p99 during paced cleanup exceeded the ordinary run by 33.8 and 22.3 µs. The round-trip measurements moved in the same direction. During the 14 complete seconds after both arms had settled, the difference shrank to +7.4 and −3.6 µs. Separating storage time from the rest of the round trip would require per-request traces.

After reintroducing writes, pacing saved 66.9–67.0% of controller bytes at nearly identical final occupancy. The comparison includes the final cleanup after the last SET. Across both mixed minutes and both cleanups the savings were 68.5–68.7%. Even the paced runs wrote 51.65 bytes per incoming SET byte after resumption. Copies of live data accounted for 45.65 of those bytes. It took about 14 seconds to confirm idle during continuous reads with pacing, compared with 1.5–2.0 seconds in the controls.

Of 1,584,000 GETs, 448 took at least 250 µs. In 378 cases the round trip alone reached the deadline. No GET waited behind a previous reply. The one failing second out of 600 came in [run 1-A](results/reclaim-reads/continuous/early/1-A/stream.txt) at second 77, well after the ordinary cleaner was idle. There were 78 late GETs out of 3,000. Scheduled p99 reached 383.5 µs, dispatch delay p99 reached 2.3 µs and round-trip p99 reached 373.2 µs. There was no backlog at the second boundary. Those percentiles describe separate distributions. The stream cannot establish what delayed the replies. All 216,000 SETs succeeded and all four million key checks passed.

## One million keys at 76%

In [four runs at 3,000/s](results/reclaim-reads/continuous/later), both paced runs wrote **30.0% less after resumption** and 25.6% less across the whole test. All four runs had the same stale page count at the pause and differed by just three pages after final settlement. Each pair started at the same occupancy, so the resumed savings cannot be explained by leaving substantial cleanup unfinished. Resumed SET p99 fell 28–42 µs. Resumed GET p99 fell 3–12 µs. The read-only interval cost 9–13 µs more at GET p99.

| Run | First GET p99 µs | Read-only GET p99 µs | Resumed GET p99 µs | First SET p99 µs | Resumed SET p99 µs |
|---|---:|---:|---:|---:|---:|
| 1-H | 116.9 | 110.1 | 118.0 | 235.5 | 238.1 |
| 2-E | 108.4 | 119.4 | 106.1 | 201.2 | 196.6 |
| 3-E | 105.7 | 116.5 | 108.0 | 197.6 | 198.7 |
| 4-H | 111.2 | 103.0 | 111.1 | 227.8 | 226.3 |

| Run | First late | Read-only late | Resumed late | Failing seconds | Peak backlog | Matched seconds | Late in matched seconds | Worst matched p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-H | 34 | 22 | 38 | 0 | 0 | 6 | 11 | 116.0 |
| 2-E | 36 | 35 | 31 | 0 | 0 | 6 | 2 | 138.2 |
| 3-E | 32 | 26 | 36 | 0 | 0 | 6 | 3 | 135.4 |
| 4-H | 42 | 14 | 53 | 0 | 0 | 6 | 2 | 102.4 |

| Run | Cleaning commits during reads | Idle confirmed s | Stale at pause | First bytes | Resumed bytes | Final stale | Final idle s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-H | 4 | 0.50 | 58,368 | 6,017,179,648 | 10,422,611,968 | 63,423 | 0.49 |
| 2-E | 78,791 | 6.50 | 58,368 | 4,944,125,952 | 7,294,713,856 | 63,426 | 7.12 |
| 3-E | 78,791 | 6.50 | 58,368 | 4,944,125,952 | 7,294,713,856 | 63,426 | 7.07 |
| 4-H | 4 | 0.50 | 58,368 | 6,017,179,648 | 10,422,611,968 | 63,423 | 0.48 |

| Run | Cleaning GET µs | Cleaning RTT µs | Quiet seconds | Quiet GET µs | Quiet RTT µs | Quiet late | Quiet failing seconds | Resumed write ratio | Of which copies |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-H | 108.9 | 107.6 | 22 | 109.7 | 108.7 | 10 | 0 | 47.08 | 41.43 |
| 2-E | 131.7 | 130.3 | 22 | 103.8 | 103.5 | 26 | 0 | 32.95 | 28.39 |
| 3-E | 130.0 | 130.0 | 22 | 102.1 | 101.9 | 16 | 0 | 32.95 | 28.39 |
| 4-H | 99.7 | 99.5 | 22 | 102.7 | 102.4 | 10 | 0 | 47.08 | 41.43 |

| Run | GETs ≥250 µs | RTT only | Dispatch only | Both | Sum only | Waited on GET | Waited on SET | Late with prior wait | Slowest GET µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-H | 94 | 66 | 6 | 0 | 22 | 0 | 0 | 0 | 981.8 |
| 2-E | 102 | 86 | 9 | 0 | 7 | 0 | 0 | 0 | 1,527.2 |
| 3-E | 94 | 83 | 6 | 0 | 5 | 0 | 0 | 0 | 1,398.2 |
| 4-H | 109 | 82 | 15 | 0 | 12 | 0 | 0 | 0 | 1,211.1 |

All 600 one-second GET p99s passed. There were 399 late GETs in 1,584,000, with 317 reaching 250 µs on the round trip alone. No GET waited for a previous reply. All 216,000 durable SETs succeeded and all four million key checks passed.

The first six seconds had observed cleanup in both paced runs. The median one-second GET p99 was 23 and 30 µs higher than in the matched controls. The difference went away during seconds 8 through 29 when all runs were quiet. The paced runs still had 42 individual late replies in those quiet periods compared with 20 in the controls. A lower median does not rule out occasional long replies.

The [earlier uninterrupted experiment](cleanup-room.md#adding-idle-drain-at-76) found a 37.8% reduction over two mixed minutes. The current comparison allows deferred work to finish twice. The fixtures used different VMs, so the change in savings cannot be attributed solely to the pause.

## Decision

Keep page pacing and the idle drain optional. The cost of copying live data still dominates resumed writes. Both triggers improved mixed GET p99 with pacing at 3,000/s, while read-only p99 increased. Repeat across full log turnover with independent client and storage hosts before changing defaults. Reconcile drive wear separately from controller traffic.

## Reproduce

Use the [Linux SPDK fixture](idle-drain.md#reproduce) and a fresh output path per command. The scripts use four temporary files, separate source reads, durable publication and zero TowerDB value cache. Every arm of one series starts from identical sealed images. At 75% compare A with D. At 76% compare H with E. A and H use ordinary automatic cleanup. D and E add page pacing and a 100 ms idle drain.

```sh
python3 -B /src/ci/live_churn_trial.py /out/pilot --count 16000 --seconds 16 --read-seconds 4 --rate 3000 --compare-cleaning HE --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/early --count 1000000 --seconds 150 --read-seconds 30 --rate 3000 --compare-cleaning ADDA --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/later --count 1000000 --seconds 150 --read-seconds 30 --rate 3000 --compare-cleaning HEEH --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/fast --count 1000000 --seconds 150 --read-seconds 30 --rate 16000 --compare-cleaning HEEH --settle-cleaning --reopen-pct 95
python3 -B /src/ci/read_interval_report.py /out/pilot HE
python3 -B /src/ci/read_interval_report.py /out/early ADDA
python3 -B /src/ci/read_interval_report.py /out/later HEEH
python3 -B /src/ci/read_interval_report.py /out/fast HEEH
```
