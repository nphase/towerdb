# Preparing live values outside the client socket loop

[Moving the client off an owner's guest core](read-duty.md#through-repeated-log-turnover) reduced GET p99 at 16,000 operations/s. Even with separate cores the better placement failed 94 of 120 seconds after turnover. The client performs substantial work between socket checks. It generates the exact 8 KiB value of every SET and the expected 8 KiB reply of every GET, even a potential miss. One worker handles several sockets. Preparing a value for one can postpone checking another.

## What changes

The [timed client](../tools/latency.cpp) normally generates each value on the socket worker after verifying the previous reply. With `--prepare-values`, one additional thread creates the same RESP bulk values off the polling path. It walks the [live schedule](../tools/live_schedule.hpp) and uses the same seed, key permutation, version and byte generator. The schedule determines the expected bytes before the workload starts. Only the poller can decide whether an expired value may be absent, using the actual SET send and acknowledgment times. A refusal, unexpected miss, value mismatch or wrong order still fails the run.

Each socket has a [bounded queue](../tools/live_payloads.hpp) with 16 positions. At 20 sockets the queued payloads hold at most 2.5 MiB of value bytes, excluding framing, string capacity and in-flight buffers. A full queue leaves the producer free to work on other sockets. If none has room, it sleeps for 25 µs. An empty queue leaves the poller free to service other sockets. The slot number must match before ownership of the buffer transfers to the poller. The command still waits until its scheduled arrival. Each connection still permits only one outstanding request.

The stream counts requests that found an empty queue on their first check, and the subset with an empty check recorded at or after their scheduled arrival. A request can be dispatched late without such a check. The two counters cannot measure CPU cost or explain every dispatch delay. All queueing and verification remain in scheduled latency. The [stream checker](../tools/stream_check.py) requires one generated and consumed value per timed request and keeps execution settings outside the digest of the logical workload.

## Matched comparison

F prepares values on the pollers. G uses the producer. On Linux, both run with `--pin-workers` under the same three-CPU mask. Two pollers use the first two allowed CPUs in numeric order. The reporter uses the third CPU and shares it with the producer in G. Each thread checks its single-CPU affinity and current CPU on entry and exit. The harness selects three separate guest cores outside the target and the four owners. These checks cannot establish physical isolation on the hypervisor. The producer can fill queues before the first arrival. The test measures client-visible latency at fixed resources, including a potentially different distribution of work before and during the schedule.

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

## Reproduce

Use the [Linux SPDK fixture](idle-drain.md#reproduce) with empty output directories. Run the first two commands from the build directory. The remaining commands recheck the streams and restart receipts.

```sh
python3 -B /src/ci/live_churn_trial.py /out/span --count 16000 --seconds 70 --read-seconds 10 --rate 16000 --compare-cleaning FGGFGFFG --reopen-pct 95 --settle-cleaning
python3 -B /src/ci/live_churn_trial.py /out/fast --count 1000000 --seconds 150 --read-seconds 30 --rate 16000 --compare-cleaning FGGF --reopen-pct 95 --settle-cleaning
python3 -B /src/ci/read_interval_report.py /out/span FGGFGFFG
python3 -B /src/ci/read_interval_report.py /out/fast FGGF
```

The [queue test](../tests/churn.cpp) checks empty, full and mismatched slots, producer failure, wraparound with an outstanding buffer and concurrent reuse. The encrypted [file tests](../tests/native_tls.py) exercise generation across the read-only interval and on 60 sockets after splitting lanes by key. Both verify the complete population after killing the server. The [report tests](../tests/interval_results.py) reject missing counters, incorrect CPU assignments and inconsistent totals.
