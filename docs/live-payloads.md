# Preparing live values outside the client socket loop

[Moving the client off an owner's guest core](read-duty.md#through-repeated-log-turnover) reduced GET p99 at 16,000 operations/s. Even with separate cores the better placement failed 94 of 120 seconds after turnover. The client performs substantial work between socket checks. It generates the exact 8 KiB value of every SET and the expected 8 KiB reply of every GET, even a potential miss. One worker handles several sockets. Preparing a value for one can postpone checking another.

## What changes

The [timed client](../tools/latency.cpp) normally generates each value on the socket worker after verifying the previous reply. With `--prepare-values`, one additional thread creates the same RESP bulk values off the polling path. It walks the [live schedule](../tools/live_schedule.hpp) and uses the same seed, key permutation, version and byte generator. The schedule determines the expected bytes before the workload starts. Only the poller can decide whether an expired value may be absent, using the actual SET send and acknowledgment times. A refusal, unexpected miss, value mismatch or wrong order still fails the run.

Each socket has a [bounded queue](../tools/live_payloads.hpp) with 16 positions. At 20 sockets the queued payloads hold at most 2.5 MiB of value bytes, excluding framing, string capacity and in-flight buffers. A full queue leaves the producer free to work on other sockets. If none has room, it sleeps for 25 µs. An empty queue leaves the poller free to service other sockets. The slot number must match before ownership of the buffer transfers to the poller. The command still waits until its scheduled arrival. Each connection still permits only one outstanding request.

The stream counts requests that found an empty queue on their first check, and the subset with an empty check recorded at or after their scheduled arrival. A request can be dispatched late without such a check. The two counters cannot measure CPU cost or explain every dispatch delay. All queueing and verification remain in scheduled latency. The [stream checker](../tools/stream_check.py) requires one generated and consumed value per timed request and keeps execution settings outside the digest of the logical workload.

## Matched comparison

F prepares values on the pollers. G uses the producer. On Linux, both run with `--pin-workers` under the same three-CPU mask. Two pollers use the first two allowed CPUs in numeric order. The reporter uses the third CPU and shares it with the producer in G. Each thread checks its single-CPU affinity and current CPU on entry and exit. The harness selects three separate guest cores outside the target and the four owners. These checks cannot establish physical isolation on the hypervisor. The producer can fill queues before the first arrival. The test measures client-visible latency at fixed resources, including a potentially different distribution of work before and during the schedule.

The archived runs used [commit ab70df5](https://github.com/nphase/towerdb/commit/ab70df5d917811b37777204506ff2c9fb7e5d846) on an N2-standard-16 VM with SPDK 25.05. The target used CPU 1 and the four storage owners used CPUs 2, 4, 6 and 8. CPUs 11 and 13 ran the client pollers. CPU 15 ran the reporter and, for G, the producer.

The [continuous-read protocol](read-interval.md#workload) uses 20 mutual TLS connections, 8 KiB values, a 100 ms TTL on selected writes, two mixed 85/15 phases and a GET-only interval between them. Both policies use the native four-owner server, 76% cleanup trigger, page pacing, 100 ms idle drain and no read-duty pauses. Each run starts with a fresh copy of the same sealed image for that comparison. After final settlement the harness kills the server and target, reopens at 95%, checks every value and expiry and requires no recovery writes. These runs use file-backed SPDK NVMe/TCP on tmpfs. They cannot establish physical power-loss survival, wear or separate-host performance.

## Through six log spans per owner

**Preparing values in advance reduced GET dispatch p99 by 87.5–90.6% in all four pairs. Scheduled GET p99 stayed within 0.9 µs of the corresponding inline control.** Round-trip p99 increased in all four comparisons by 0.38–2.05 µs. Dispatch p99 and round-trip p99 can come from different requests. Neither their sum nor the difference between their changes predicts the overall effect.

The [eight runs](results/reclaim-reads/live-payloads/span) used 16,000 live IDs and 16,000 commands/s on one Linux guest. We alternated which policy ran first across two groups of four. The 70-second schedule included two 30-second mixed phases around ten seconds of reads. The four G runs produced all 4,480,000 payloads without a single observed empty queue.

| Run | Client CPUs | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Failed seconds | First span by s | Failures after span | Controller ratio |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-F | 11, 13, 15 | 105.3 | 103.8 | 229.4 | 21 | 0 | 10 | 0/60 | 5.29 |
| 2-G | 11, 13, 15 | 105.6 | 105.1 | 229.6 | 36 | 0 | 10 | 0/60 | 5.29 |
| 3-G | 11, 13, 15 | 105.6 | 105.1 | 224.5 | 19 | 0 | 10 | 0/60 | 5.29 |
| 4-F | 11, 13, 15 | 105.0 | 103.4 | 231.2 | 24 | 0 | 10 | 0/60 | 5.29 |
| 5-G | 11, 13, 15 | 105.3 | 105.0 | 219.9 | 5 | 0 | 10 | 0/60 | 5.29 |
| 6-F | 11, 13, 15 | 106.2 | 104.6 | 234.0 | 37 | 0 | 10 | 0/60 | 5.29 |
| 7-F | 11, 13, 15 | 104.3 | 102.7 | 231.4 | 23 | 0 | 10 | 0/60 | 5.29 |
| 8-G | 11, 13, 15 | 105.2 | 104.7 | 219.4 | 7 | 0 | 10 | 0/60 | 5.29 |

| Run | Values generated in advance | Empty on first check | Empty at or after due time | GET dispatch p99 µs | SET p99 µs | Late GETs with prior wait |
|---|---:|---:|---:|---:|---:|---:|
| 1-F | — | — | — | 10.7 | 229.4 | 0 |
| 2-G | 1,120,000 | 0 | 0 | 1.1 | 229.6 | 0 |
| 3-G | 1,120,000 | 0 | 0 | 1.0 | 224.5 | 0 |
| 4-F | — | — | — | 9.8 | 231.2 | 0 |
| 5-G | 1,120,000 | 0 | 0 | 1.1 | 219.9 | 0 |
| 6-F | — | — | — | 11.2 | 234.0 | 0 |
| 7-F | — | — | — | 10.6 | 231.4 | 0 |
| 8-G | 1,120,000 | 0 | 0 | 1.3 | 219.4 | 0 |

Each run issued 976,000 GETs and accepted 144,000 durable SETs. All 560 one-second windows passed, including all 480 after every owner had acknowledged a full log span of foreground value pages. The controller ratio divides measured controller bytes written by the bytes in accepted SET payloads. It excludes flash translation and physical wear.

| Run | Minimum SETs by deadline | Full spans per owner, at least | GETs after first span | Late after first span | Worst GET p99 after first span µs |
|---|---:|---:|---:|---:|---:|
| 1-F | 35,199 | 6 | 840,000 | 17 | 111.6 |
| 2-G | 35,199 | 6 | 840,000 | 29 | 121.7 |
| 3-G | 35,199 | 6 | 840,000 | 18 | 120.4 |
| 4-F | 35,199 | 6 | 840,000 | 22 | 112.3 |
| 5-G | 35,199 | 6 | 840,000 | 3 | 113.7 |
| 6-F | 35,199 | 6 | 840,000 | 21 | 126.1 |
| 7-F | 35,199 | 6 | 840,000 | 21 | 112.0 |
| 8-G | 35,199 | 6 | 840,000 | 5 | 113.0 |

Of 3,904,000 GETs per policy, 105 arrived late inline and 67 with preparation. The prepared policy had fewer late reads in three of four pairs. No late read waited behind an earlier reply on its socket. Round trip alone crossed 250 µs for 75 inline and 53 prepared GETs. The small totals and variation between runs limit what these counts say about rare delays.

All eight restarts verified 15,001 persistent values and 999 absences each. Each run replaced all 16,000 initial versions and revisited keys on 128,000 more SETs. The comparison keeps the client CPU assignment fixed across policies. The [earlier test on another VM](read-duty.md#through-repeated-log-turnover) used a different CPU mask and worker placement. Its higher latency cannot be attributed to payload generation from this comparison.

## One million keys

**Keep preparation optional.** In the [four million-key runs](results/reclaim-reads/live-payloads/fast), preparing values reduced scheduled GET p99 by 2.3 and 10.0 µs in the two adjacent pairs. Yet 331 GETs crossed 250 µs with preparation versus 157 inline, out of 4,224,000 GETs per policy. The largest individual delays were 5.21 and 2.65 ms with preparation, compared with 0.69 and 0.59 ms inline. All 600 seconds passed the GET p99 target. A p99 pass alone can hide a short burst.

These runs used two mixed minutes separated by 30 seconds of continuous reads. Each ran at 16,000 operations/s on the same N2 guest as the smaller comparison. The prepared client lowered dispatch p99 by 89.2% and 95.6%. Across 4.8 million prepared values the pollers never observed an empty queue. Round-trip p99 rose in one pair and fell in the other.

| Run | Client CPUs | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Failed seconds | First span by s | Failures after span | Controller ratio |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-F | 11, 13, 15 | 141.1 | 131.3 | 229.9 | 72 | 0 | — | — | 12.53 |
| 2-G | 11, 13, 15 | 138.8 | 135.4 | 217.1 | 171 | 0 | — | — | 12.53 |
| 3-G | 11, 13, 15 | 133.6 | 133.1 | 241.4 | 160 | 0 | — | — | 12.53 |
| 4-F | 11, 13, 15 | 143.6 | 136.2 | 250.6 | 85 | 0 | — | — | 12.53 |

| Run | Values generated in advance | Empty on first check | Empty at or after due time | GET dispatch p99 µs | SET p99 µs | Late GETs with prior wait |
|---|---:|---:|---:|---:|---:|---:|
| 1-F | — | — | — | 26.0 | 229.9 | 0 |
| 2-G | 2,400,000 | 0 | 0 | 2.8 | 217.1 | 62 |
| 3-G | 2,400,000 | 0 | 0 | 1.2 | 241.4 | 43 |
| 4-F | — | — | — | 26.6 | 250.6 | 0 |

The clearest difference was during read-only traffic. Before the pause, preparing values left GET p99 within 2.1 µs of inline. After the pause the difference was at most 1.1 µs. During the pause GET p99 fell by 6.7 and 12.3 µs.

| Run | First GET p99 µs | Read-only GET p99 µs | Resumed GET p99 µs | First SET p99 µs | Resumed SET p99 µs |
|---|---:|---:|---:|---:|---:|
| 1-F | 108.2 | 162.8 | 110.0 | 229.1 | 230.7 |
| 2-G | 108.2 | 156.2 | 109.6 | 215.6 | 218.1 |
| 3-G | 108.4 | 154.9 | 110.7 | 239.6 | 243.2 |
| 4-F | 106.4 | 167.2 | 109.7 | 247.0 | 254.0 |

The first 18 read-only seconds had sampled cleanup publications in each run. Every run confirmed idle 17.5–18.0 seconds after the last SET. Both arms of each pair shared ten full quiet seconds with sufficient sampling. The next table reports the median of one-second GET and round-trip p99s over each period, using the [matching rule](read-interval.md). The resumed write ratio includes the final drain. Copies count pages written to relocate records.

| Run | Cleaning GET µs | Cleaning RTT µs | Quiet seconds | Quiet GET µs | Quiet RTT µs | Quiet late | Quiet failing seconds | Resumed write ratio | Of which copies |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-F | 172.8 | 160.0 | 10 | 68.2 | 68.0 | 0 | 0 | 11.90 | 8.96 |
| 2-G | 165.1 | 164.5 | 10 | 67.8 | 67.5 | 0 | 0 | 11.90 | 8.96 |
| 3-G | 163.6 | 163.1 | 10 | 68.1 | 68.0 | 0 | 0 | 11.90 | 8.96 |
| 4-F | 175.4 | 162.6 | 10 | 70.1 | 68.8 | 12 | 0 | 11.89 | 8.96 |

All 1,152,000 durable SETs succeeded. Each run updated 288,000 distinct IDs. A cold reopen took 5.34–5.49 seconds and the subsequent scan took 86.1–86.9 seconds. Each scan found 982,000 persistent values and 18,000 expected absences with no recovery writes. This population exercises 0.001% of the 100 billion ID target. The million-key workload never filled a complete log span per owner with new SET data.

### The burst in second 67

The [report](../ci/read_interval_report.py) selects the read-only second with the most late GETs summed across all four trials. This is a retrospective check that uses the same second for each policy. The seventh second of the pause accounted for 167 late GETs with preparation and four inline. That difference of 163 accounts for most of the 174 extra late GETs in the prepared runs. All other seconds combined had 164 late GETs with preparation and 153 inline.

| Run | Peak read-only second of run | Late GETs | Prior waits among late GETs, lower bound | Upper bound | GET p99 µs | Slowest GET µs | Observed cleanup commits, at least |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-F | 67 | 2 | 0 | 0 | 174.1 | 325.7 | 5,428 |
| 2-G | 67 | 97 | 62 | 62 | 180.0 | 5,205.6 | 5,332 |
| 3-G | 67 | 70 | 29 | 41 | 179.2 | 2,653.4 | 5,290 |
| 4-F | 67 | 2 | 0 | 0 | 177.2 | 264.3 | 5,268 |

A prior wait means an earlier reply on the same connection was outstanding at the scheduled arrival. Only seconds with a positive total wait can contain those requests. The checker limits each second by its late count and total nanoseconds waited. It assigns as many late waits and as much wait time as possible to other seconds. Any time left in this second requires at least that many nanoseconds divided by its maximum GET latency, rounded up. The bounds apply to overlap with a previous reply. They cannot determine which GETs would have met the deadline without that wait.

All 62 late GETs with prior waits in 2-G were in second 67. In 3-G at least 29 and at most 41 of the 43 were in that second. At least 35 and 29 late GETs, respectively, had **no** prior wait in the burst. The counts in the next table separate dispatch and round trip crossing the threshold. The two “Waited on” columns cover all GETs, including timely ones.

| Run | GETs ≥250 µs | RTT only | Dispatch only | Both | Sum only | Waited on GET | Waited on SET | Late with prior wait | Slowest GET µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-F | 72 | 48 | 2 | 0 | 22 | 0 | 0 | 0 | 689.0 |
| 2-G | 171 | 105 | 41 | 21 | 4 | 66 | 0 | 62 | 5,205.6 |
| 3-G | 160 | 84 | 37 | 27 | 12 | 41 | 3 | 43 | 2,653.4 |
| 4-F | 85 | 58 | 0 | 0 | 27 | 0 | 0 | 0 | 586.3 |

### Decision

Use inline generation for the comparison baseline. Keep the bounded producer for isolating client work. The results support a repeatable reduction in dispatch p99. The two prepared runs were adjacent in time on one shared guest, so the repeated burst could also reflect a change in host scheduling or storage service. These data do not establish the original [47 ms SSD tail's cause](remote-reply-slots.md#checking-the-original-47-ms-tail).

The [bounded client recorder](live-capture.md) now covers the selected seconds of a full-length trial. Repeat with separated client and storage hosts and alternate which policy occupies the middle trials. Capture the first slow GET before reply waits accumulate, the guest CPU progress on the pollers and producer, the owner and target service times and the cleaning publications around seconds 66–68. Include controls without tracing. Keep original arrival times and both durable barriers. The comparison used the native server throughout. The [Seastar recovery checks](live-interruption.md#cross-runtime-spdk-recovery) establish single-owner format compatibility under process loss and leave the production runtime decision open.

## Reproduce

Use the [Linux SPDK fixture](idle-drain.md#reproduce) with empty output directories. Run the first two commands from the build directory. The remaining commands recheck the streams and restart receipts.

```sh
python3 -B /src/ci/live_churn_trial.py /out/span --count 16000 --seconds 70 --read-seconds 10 --rate 16000 --compare-cleaning FGGFGFFG --reopen-pct 95 --settle-cleaning
python3 -B /src/ci/live_churn_trial.py /out/fast --count 1000000 --seconds 150 --read-seconds 30 --rate 16000 --compare-cleaning FGGF --reopen-pct 95 --settle-cleaning
python3 -B /src/ci/read_interval_report.py /out/span FGGFGFFG
python3 -B /src/ci/read_interval_report.py /out/fast FGGF
```

The [queue test](../tests/churn.cpp) checks empty, full and mismatched slots, producer failure, wraparound with an outstanding buffer and concurrent reuse. The encrypted [file tests](../tests/native_tls.py) exercise generation across the read-only interval and on 60 sockets after splitting lanes by key. Both verify the complete population after killing the server. The [report tests](../tests/interval_results.py) reject missing counters, incorrect CPU assignments and inconsistent totals.
