# Connection turnover during reclamation

**Reuse authenticated connections for the current alpha.** In the first four runs, adding 100 fresh mutual TLS sessions per second coincided with four times the scheduled GET p99 on the existing sockets in both pairs. All four trials missed the 250 µs goal. The shared [pending connection limit](native-tls.md#pending-connections) protects slots when clients are slow to authenticate. It did not trigger during this experiment.

## Workload

The [runner](../ci/cycle_wire.sh) used the small [native TLS fixture](native-tls.md#benchmark-protocol) with four storage owners on CPUs 2, 4, 6 and 8. Two client workers on CPUs 10 and 11 scheduled 13,600 reads and 2,400 durable writes per second across 20 persistent connections. The 7,820 records span 8 to 256 byte keys and 1 to 8 KiB values. One in 16 updates expired after 100 ms. All four owners reclaimed space on a single RAM-backed 64 MiB NVMe/TCP device with packing enabled and the cleaning trigger at 93%. Server and client containers shared one Linux ARM64 VM. Each minute used a fresh database and the same workload.

In order, we ran a control, two trials with new connections, then another control. All used `--mtls-pending 32 --profile-handshakes`. The [companion client](../ci/admission_trial.py) on CPU 3 received the workload's start time over a local pipe. In the middle two trials it scheduled a new connection every 10 ms. Each connected over TCP, negotiated a fresh TLS 1.3 session with a verified certificate on each end, authenticated and checked PING and QUIT. One probe ran at a time. If one ran long, the following probes kept their original due times. The probe commands are separate from the 85/15 workload.

## Results

The [retained runs](results/docker-cycle-admission.jsonl) cover 3,264,000 GETs and 576,000 durable SETs. After each schedule drained, the runner killed the server with SIGKILL and left storage powered. On each restart 7,334 values matched byte for byte and 486 keys had expired as expected. All four version digests matched an independent reconstruction.

Each latency starts at the planned time. The median of 60 one-second GET p99 values shows how a typical second compared with the full run. Each second at or above 250 µs counts as over budget.

| New sessions/s | Pass | GET p99 µs | GET p99.9 ms | Median second GET p99 µs | SET p99 µs | Late GETs | Seconds over budget | Refused writes | Recovered |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 1 | 421.4 | 9.54 | 152.6 | 762.9 | 10,261 | 26 | 0 | 7,820 |
| 100 | 1 | 1,720.3 | 101.06 | 248.1 | 2,142.2 | 19,288 | 30 | 0 | 7,820 |
| 100 | 2 | 1,249.3 | 105.91 | 247.7 | 1,589.2 | 18,110 | 30 | 0 | 7,820 |
| 0 | 2 | 299.5 | 4.19 | 115.2 | 596.0 | 9,060 | 28 | 0 | 7,820 |

| New sessions/s | Pass | TLS completions | Calls | Server TLS CPU µs/session | Server accept to AUTH mean ms | Server cores |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 1 | 21 | 42 | 496.3 | 0.968 | 3.94 |
| 100 | 1 | 6,021 | 12,042 | 500.4 | 1.080 | 3.94 |
| 100 | 2 | 6,021 | 12,042 | 501.7 | 1.096 | 3.94 |
| 0 | 2 | 21 | 42 | 476.6 | 0.943 | 3.94 |

| Pass | Sessions | Dispatch p99 ms | TCP p99 ms | TLS p99 ms | AUTH p99 ms | Scheduled to AUTH p99 ms | Worst ms | Over 10 ms | AUTH in window |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 6,000 | 4.308 | 0.213 | 2.583 | 1.050 | 7.904 | 92.187 | 39 | 6,000 |
| 2 | 6,000 | 4.215 | 0.218 | 2.369 | 1.017 | 7.116 | 119.665 | 36 | 6,000 |

TLS completions include the preload and the 20 persistent connections. Server counters exclude readiness and control traffic. Server cores include polling during setup and load and exclude the storage target. The last table covers only the additional 12,000 connections. Dispatch includes time waiting for the previous probe. TCP ends at connect, TLS ends at the client handshake return and AUTH ends at the verified reply. Each column has its own percentile. The worst and over-10-ms columns measure scheduled time to AUTH. Every AUTH finished inside the scheduled minute.

Handshake work took about 500 µs of server CPU per session across two nonblocking calls. That averages roughly 5% of one core at 100 sessions per second. The accepting owner also handles other clients and storage, so this average hides interference on individual requests. The client also dispatched some probes several milliseconds late. The timing cannot isolate the cause of the longest stalls. The two middle runs include both client and server overhead, and the shared guest has [recurring pauses](target-watch.md).

## Comparing TLS placement

The [eight follow-up runs](results/docker-cycle-turnover.jsonl) used the same schedule with two changes. We disabled native handshake profiling and tested a second route through a dedicated HAProxy polling thread pinned to CPU 5. On the proxy route, TLS ends at the proxy and a loopback connection carries Redis AUTH and commands to the server. All clients used the same TLS verification, including the serial probe on CPU 3. The four settings ran once in the order shown and once in reverse.

The device, version sequence, 20 persistent connections and 16,000 commands per second stayed fixed. The four trials with turnover each added 6,000 verified sessions. The acceptance column includes one preload connection. Proxy queue depth measures waiting to connect to the backend. A zero there leaves open the possibility of time waiting for the proxy to process traffic on already connected sockets.

The server and proxy CPU figures include connection setup, preload, timed traffic and the control exchange. The polling client figure includes the two load workers and their process. Probe CPU is the companion thread's total CPU time in seconds. The client records scheduled-to-AUTH times and the interval beginning at actual dispatch independently. The difference between two p99 figures does not measure dispatch time.

| TLS | New/s | Pass | GET p99 µs | GET p99.9 ms | Median second p99 µs | SET p99 µs | Late GETs | Seconds over | Refused | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 0 | 1 | 367.6 | 12.08 | 151.0 | 642.0 | 9,672 | 27 | 0 | 7,820 |
| Proxy | 0 | 1 | 1,472.5 | 16.11 | 291.6 | 1,708.0 | 17,611 | 31 | 0 | 7,820 |
| Proxy | 100 | 1 | 6,725.6 | 137.63 | 771.6 | 6,807.6 | 85,042 | 60 | 0 | 7,820 |
| Native | 100 | 1 | 474.6 | 13.57 | 298.8 | 873.5 | 15,689 | 34 | 0 | 7,820 |
| Native | 100 | 2 | 805.9 | 41.88 | 252.4 | 1,148.9 | 16,194 | 30 | 0 | 7,820 |
| Proxy | 100 | 2 | 6,414.3 | 157.55 | 800.8 | 6,684.7 | 84,232 | 60 | 0 | 7,820 |
| Proxy | 0 | 2 | 2,355.2 | 40.24 | 206.0 | 2,560.0 | 18,484 | 29 | 0 | 7,820 |
| Native | 0 | 2 | 625.7 | 22.54 | 192.4 | 1,032.2 | 12,228 | 27 | 0 | 7,820 |

| TLS | New/s | Pass | DB cores | Proxy cores | Polling client cores | Probe CPU s | Accepted | Peak proxy queue |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 0 | 1 | 3.94 | 0.00 | 1.96 | 0.00 | 21 | — |
| Proxy | 0 | 1 | 3.92 | 1.00 | 1.96 | 0.00 | 21 | 0 |
| Proxy | 100 | 1 | 3.70 | 1.00 | 1.96 | 6.08 | 6,021 | 0 |
| Native | 100 | 1 | 3.93 | 0.00 | 1.96 | 4.92 | 6,021 | — |
| Native | 100 | 2 | 3.94 | 0.00 | 1.96 | 4.82 | 6,021 | — |
| Proxy | 100 | 2 | 3.70 | 1.00 | 1.96 | 5.91 | 6,021 | 0 |
| Proxy | 0 | 2 | 3.92 | 1.00 | 1.96 | 0.00 | 21 | 0 |
| Native | 0 | 2 | 3.94 | 0.00 | 1.96 | 0.00 | 21 | — |

| TLS | Pass | New sessions | Dispatch p99 ms | Start to AUTH p99 ms | Scheduled to AUTH p99 ms | Worst ms | Over 10 ms | AUTH in window |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Proxy | 1 | 6,000 | 3.987 | 5.049 | 8.462 | 109.863 | 47 | 6,000 |
| Native | 1 | 6,000 | 4.316 | 3.501 | 6.018 | 32.978 | 17 | 6,000 |
| Native | 2 | 6,000 | 4.069 | 3.759 | 6.637 | 47.478 | 32 | 6,000 |
| Proxy | 2 | 6,000 | 4.005 | 5.317 | 9.226 | 133.945 | 53 | 6,000 |

All 7,680,000 commands succeeded. The 1,152,000 durable SETs included 72,000 expiring writes. The eight restarts each matched the same 7,334 values and 486 expired keys. Every probe authenticated before the end of its minute. Each proxy worker used a full CPU core.

With 100 new sessions per second, native TLS had **31,883 late reads out of 1,632,000** across two runs (1.95%). With a dedicated polling proxy, **169,274** were late (10.37%). All 120 seconds with turnover through the proxy missed the 250 µs target. Even with persistent connections alone, the proxy's whole-run GET p99 exceeded 1 ms in both passes. The previously observed [fast polling runs](proxy.md) did not repeat here.

Keep the native path as the first candidate for dedicated-host measurements. Moving TLS onto one polling thread put every established session behind the same thread that handled new handshakes. The test changes the proxy hop and TLS placement together. It cannot establish the cause of the longest stalls. The two native runs without profiling were faster than the earlier profiled pair during turnover, but the controls also moved. A profiling cost estimate needs interleaved controls. The [saturation test](#saturating-the-pending-limit) below fills the pending slots while existing clients are active.

## Saturating the pending limit

The [two saturation runs](results/docker-cycle-burst.jsonl) intentionally filled all 32 pending slots **24 times** while the 20 established connections ran the same 85/15 workload and the server reclaimed storage. In each pass 384 additional TLS attempts were closed at the limit. The database refused zero SETs. Both passes verified all 7,820 values or expected expiries after server loss. Both met the whole-run GET p99 goal. Seven individual seconds across the two runs exceeded it.

The [probe client](../ci/burst_trial.py) used a separate authenticated observer. Starting two seconds into each minute, it applied pressure every five seconds. The first run alternated these two patterns. The second reversed them.

- **partial** sent two bytes of a TLS record on each of 32 connections. After the hold it closed those sockets.
- **auth** sent all 32 TLS ClientHellos before completing handshakes. It withheld AUTH on those connections. After the hold each had to authenticate and return the correct PING and QUIT replies.

For each burst the observer confirmed a full limit, tried 32 further TLS connections and waited at least 200 ms. It confirmed the limit was still full, then released the held connections. A fresh client had to authenticate, ping and quit after all slots cleared. Each run counted 226 successful authentications including preload, 20 workload connections, the observer, 192 withheld AUTH sessions and 12 reuse probes. The readiness check and server control socket are excluded.

| Pass | GET p99 µs | SET p99 µs | Seconds over | Dropped at limit | Abandoned | Authenticated | Refused writes | Checked |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 103.4 | 240.6 | 4 | 384 | 192 | 226 | 0 | 7,820 |
| 2 | 101.6 | 230.1 | 3 | 384 | 192 | 226 | 0 | 7,820 |

| Pass | Pressure | Seconds | Median second GET p99 µs | Late GETs | Min reads | Min commits | Min cleaner commits |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | partial | 6 | 76.2 | 1,215 | 632 | 108 | 88 |
| 1 | auth | 6 | 90.3 | 367 | 625 | 105 | 85 |
| 1 | Outside | 48 | 71.7 | 2,960 | — | — | — |
| 2 | partial | 6 | 71.2 | 66 | 630 | 105 | 79 |
| 2 | auth | 6 | 127.9 | 481 | 638 | 100 | 81 |
| 2 | Outside | 48 | 73.0 | 3,667 | — | — | — |

The second table labels each one-second scheduled window touched by a burst, including setup and the reuse check. Outside includes all other windows. A request can finish after its scheduled window. The minimum read submissions, foreground commit groups and cleaner commits are the smallest **per-owner** counter advances between the two full-limit INFO replies across all bursts of that kind. Every owner advanced in every hold. Those counters cannot establish a latency bound for an individual request.

These bursts authenticate fewer clients per minute than the sustained 100/s comparison and the guest experienced different stalls. Neither trial changes the overhead of a single handshake. Use the limit to bound occupancy, reuse connections and repeat under sustained demand on independent hosts.

## Isolating native handshakes

The [eight runs](results/docker-cycle-handoff.jsonl) used direct mutual TLS on the original owners. The [worker option](native-tls.md#dedicated-handshake-cpu) moved negotiation to CPU 5 and handed each successful connection back to the accepting owner before AUTH. No proxy sat on either path. Both used the same 32 pending slots, disabled handshake profiling, and kept the 20 persistent connections and four storage owners on their original CPUs. The second pass reversed the order.

| TLS | New/s | Pass | GET p99 µs | GET p99.9 ms | Median second p99 µs | SET p99 µs | Late GETs | Seconds over | Refused | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 0 | 1 | 443.9 | 15.56 | 104.8 | 767.0 | 10,109 | 27 | 0 | 7,820 |
| Worker | 0 | 1 | 568.3 | 11.50 | 102.8 | 928.8 | 11,002 | 26 | 0 | 7,820 |
| Worker | 100 | 1 | 2,078.7 | 70.91 | 184.8 | 2,363.4 | 15,110 | 28 | 0 | 7,820 |
| Inline | 100 | 1 | 1,071.1 | 27.92 | 271.1 | 1,419.3 | 16,837 | 31 | 0 | 7,820 |
| Inline | 100 | 2 | 684.0 | 11.96 | 254.0 | 1,089.5 | 16,192 | 30 | 0 | 7,820 |
| Worker | 100 | 2 | 554.0 | 5.79 | 294.3 | 895.0 | 11,328 | 30 | 0 | 7,820 |
| Worker | 0 | 2 | 422.9 | 5.52 | 171.8 | 787.5 | 10,302 | 28 | 0 | 7,820 |
| Inline | 0 | 2 | 3,751.9 | 198.97 | 146.9 | 4,128.8 | 15,166 | 26 | 0 | 7,820 |

| TLS | New/s | Pass | DB cores | Accepted | Handed back | Most late GETs in one second | Second | GET p99 then (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 0 | 1 | 3.94 | 21 | 0 | 2,472 | 7 | 36.83 |
| Worker | 0 | 1 | 3.94 | 21 | 21 | 1,727 | 3 | 10.31 |
| Worker | 100 | 1 | 3.99 | 6,021 | 6,021 | 4,070 | 58 | 84.93 |
| Inline | 100 | 1 | 3.94 | 6,021 | 0 | 3,200 | 54 | 40.17 |
| Inline | 100 | 2 | 3.94 | 6,021 | 0 | 2,961 | 50 | 33.06 |
| Worker | 100 | 2 | 4.00 | 6,021 | 6,021 | 1,529 | 45 | 16.04 |
| Worker | 0 | 2 | 3.94 | 21 | 21 | 2,075 | 41 | 17.33 |
| Inline | 0 | 2 | 3.94 | 21 | 0 | 5,577 | 37 | 222.82 |

| TLS | Pass | New sessions | Dispatch p99 ms | Start to AUTH p99 ms | Scheduled to AUTH p99 ms | Worst ms | Over 10 ms | AUTH in window |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Worker | 1 | 6,000 | 4.245 | 4.932 | 8.617 | 92.740 | 48 | 6,000 |
| Inline | 1 | 6,000 | 4.244 | 3.341 | 6.871 | 42.105 | 23 | 6,000 |
| Inline | 2 | 6,000 | 4.104 | 3.223 | 5.821 | 32.806 | 17 | 5,999 |
| Worker | 2 | 6,000 | 4.054 | 4.101 | 6.735 | 25.352 | 19 | 6,000 |

All 7,680,000 workload commands completed, including 1,152,000 durable SETs. All 24,000 additional probes authenticated, read PONG and received a QUIT reply. Each restart matched 7,334 values and 486 expected expiries. The DB core count includes the handshake worker when enabled and also covers setup and preload. Handoffs include the preload and persistent connections. Start to AUTH measures from the actual connect attempt and excludes time waiting to dispatch. One probe in the second inline trial completed AUTH after the end of the minute.

With 100 new sessions per second, moving handshakes to the worker reduced late reads in both comparisons. Across 1,632,000 reads per setting the count fell from 33,029 (2.02%) to 26,438 (1.62%). Yet the full-minute GET p99 rose from 1,071 to 2,079 µs in the first pair and fell from 684 to 554 µs in the second. In the first worker run with turnover, 4,070 late GETs clustered in second 58. Its GET p99 reached 84.93 ms in that second.

The driver recorded all eight verified results. A live edit to the benchmark shell script during the series caused a parsing error after the last result. The separate collection and report checks passed on all eight saved files. The last inline control had the highest GET p99 of all eight runs, 3,751.9 µs without turnover.

**Keep handshakes inline by default.** Each placement missed the target during turnover. An extra CPU reduced the number of late reads in these pairs but did not reliably reduce tail latency. These measurements do not identify the cause of the longest pauses. The client, storage target and database still shared one guest.

### Timing the repeat

The [eight-run repeat](results/docker-cycle-handoff-repeat.jsonl) used a fixed archive of [b7873ca](https://github.com/nphase/towerdb/commit/b7873ca184132f6b84cc47d110a98d6aa11f6fa3). The runner completed through collection and validation. It recorded the position of the workload start within the client wall-clock minute. Before and after the timed workload the probe thread brackets a wall-clock sample with two monotonic samples. It uses their midpoint and the original scheduled start to estimate that position. The report shows the wider bracket and the shortest distance between the two estimates around the minute boundary. The first estimate assigns scheduled windows to the [previously observed interval](target-watch.md) from 13 seconds inclusive to 14 seconds exclusive. The calculation counts an entire window if any part overlaps. The last column of the timing table gives late GETs outside those windows as a fraction of all scheduled GETs. Every latency remains in the full-run results.

The last table counts only the trials with 100 new sessions per second. It separates late GETs according to whether the time to dispatch, the time from dispatch to verified reply (RTT), or both reached 250 µs. Combined means neither alone reached the deadline but their sum did. The last column overlaps these four categories. It counts late GETs that spent some time behind an earlier reply on the same connection.

| TLS | New/s | Pass | GET p99 µs | GET p99.9 ms | Median second p99 µs | SET p99 µs | Late GETs | Seconds over | Refused | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 0 | 1 | 389.1 | 6.60 | 117.8 | 719.9 | 10,145 | 26 | 0 | 7,820 |
| Worker | 0 | 1 | 419.3 | 13.30 | 111.6 | 755.7 | 10,167 | 27 | 0 | 7,820 |
| Worker | 100 | 1 | 1,251.3 | 52.43 | 118.1 | 1,601.5 | 13,004 | 26 | 0 | 7,820 |
| Inline | 100 | 1 | 817.2 | 9.96 | 277.5 | 1,194.0 | 17,536 | 35 | 0 | 7,820 |
| Inline | 100 | 2 | 400.4 | 5.54 | 256.9 | 724.0 | 14,065 | 31 | 0 | 7,820 |
| Worker | 100 | 2 | 7,028.7 | 134.74 | 125.2 | 7,422.0 | 20,908 | 26 | 0 | 7,820 |
| Worker | 0 | 2 | 394.8 | 6.53 | 109.2 | 701.4 | 10,229 | 27 | 0 | 7,820 |
| Inline | 0 | 2 | 390.1 | 29.46 | 106.7 | 754.7 | 10,110 | 25 | 0 | 7,820 |

| TLS | New/s | Pass | DB cores | Accepted | Handed back | Most late GETs in one second | Second | GET p99 then (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 0 | 1 | 3.94 | 21 | 0 | 1,734 | 26 | 7.41 |
| Worker | 0 | 1 | 3.94 | 21 | 21 | 2,101 | 21 | 39.58 |
| Worker | 100 | 1 | 4.00 | 6,021 | 6,021 | 5,091 | 17 | 66.78 |
| Inline | 100 | 1 | 3.93 | 6,021 | 0 | 3,187 | 13 | 21.56 |
| Inline | 100 | 2 | 3.94 | 6,021 | 0 | 1,190 | 8 | 5.91 |
| Worker | 100 | 2 | 3.98 | 6,021 | 6,021 | 5,073 | 4 | 159.91 |
| Worker | 0 | 2 | 3.93 | 21 | 21 | 2,118 | 59 | 20.55 |
| Inline | 0 | 2 | 3.94 | 21 | 0 | 3,024 | 55 | 42.40 |

| TLS | Pass | New sessions | Dispatch p99 ms | Start to AUTH p99 ms | Scheduled to AUTH p99 ms | Worst ms | Over 10 ms | AUTH in window |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Worker | 1 | 6,000 | 3.975 | 4.448 | 7.854 | 79.486 | 38 | 6,000 |
| Inline | 1 | 6,000 | 4.303 | 3.691 | 6.148 | 28.479 | 24 | 6,000 |
| Inline | 2 | 6,000 | 3.975 | 3.250 | 5.674 | 15.235 | 13 | 6,000 |
| Worker | 2 | 6,000 | 8.529 | 5.130 | 14.434 | 150.115 | 83 | 6,000 |

| TLS | New/s | Pass | Start s | Widest sample µs | Clock change µs | Worst window overlaps | Late inside | Late outside | Outside as % of all GETs |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|
| Inline | 0 | 1 | 48.235 | 1.54 | 419.70 | Yes | 1,934 | 8,211 | 1.01% |
| Worker | 0 | 1 | 52.594 | 1.12 | 180.93 | Yes | 2,625 | 7,542 | 0.92% |
| Worker | 100 | 1 | 56.943 | 1.12 | 335.06 | Yes | 5,262 | 7,742 | 0.95% |
| Inline | 100 | 1 | 1.331 | 0.92 | 238.28 | Yes | 3,269 | 14,267 | 1.75% |
| Inline | 100 | 2 | 5.762 | 0.79 | 52.04 | Yes | 1,271 | 12,794 | 1.57% |
| Worker | 100 | 2 | 10.168 | 0.83 | 385.83 | Yes | 5,088 | 15,820 | 1.94% |
| Worker | 0 | 2 | 14.721 | 1.00 | 281.04 | Yes | 2,565 | 7,664 | 0.94% |
| Inline | 0 | 2 | 19.086 | 0.96 | 243.89 | Yes | 3,231 | 6,879 | 0.84% |

| Series | TLS | GETs | Dispatch only | RTT only | Both | Combined | Total late | Waited for prior reply |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Original | Inline | 1,632,000 | 9,761 | 17,343 | 5,068 | 857 | 33,029 | 14,140 |
| Original | Worker | 1,632,000 | 10,865 | 9,408 | 5,249 | 916 | 26,438 | 15,247 |
| Repeat | Inline | 1,632,000 | 8,325 | 18,137 | 4,230 | 909 | 31,601 | 11,646 |
| Repeat | Worker | 1,632,000 | 15,513 | 10,278 | 6,989 | 1,132 | 33,912 | 21,377 |

All 7,680,000 commands succeeded, including 1,152,000 durable SETs. Every additional probe authenticated within its scheduled minute. After each restart, 7,334 values and 486 expected expiries matched. None of the eight trials met the latency goal.

In all eight trials, the window with the most late reads overlapped wall-clock second 13. The 16 overlapping windows contained 25,245 of 106,164 late reads. The other 464 windows contained 80,919. Even if every read in those 16 windows had met the deadline, the late reads elsewhere would still exceed 1% of all scheduled GETs in four trials. The observed association does not establish a cause.

The worker reduced the number of late reads in the RTT-only category in both series. During the repeat that category dropped from 18,137 to 10,278. The worker runs also had 21,377 late reads that waited for a prior reply compared with 11,646 inline. Total late reads during turnover rose from 31,601 to 33,912. Each setting covered 1,632,000 reads in each series.

In the second worker run with turnover, the p99 measured from dispatch to reply reached 299.5 µs. The p99 from scheduled arrival reached **7.03 ms**. At least some time behind a previous reply affected 13,296 of 20,908 late reads. The difference between the two percentiles cannot be assigned to any individual request.

## Separate Linux hosts

The [runner](../ci/cycle_wire.py) can compare native inline handshakes with the dedicated worker (`handoff`), or native inline handshakes with polling HAProxy (`turnover`). Run each schedule on the same pair of private Linux test hosts. Each host needs the same revision and the [benchmark image](allocator.md#reproduce). The server uses CPUs 1, 2, 4, 5, 6, 8 and 9. On the separate client the two load workers share CPUs 0 and 1 and the serial connection probe uses CPU 3. Use an isolated private network, restrict server ingress to this client on TCP 6502 and 6590, and leave the plaintext port 6380 unreachable from the client. The target stays on server loopback and uses disposable RAM.

Set `SERVER` to the server's private IPv4 address and `SUITE` to `handoff` or `turnover` on both hosts. Supply `TOWER_PASSWORD` to both processes through their environments. On the server, mount the private test credentials directory at `/tmp/pki` with `server.pem`, `client-ca.crt`, `server-ca.crt` and a control client's `client.crt` and `client.key`. The server certificate must include the private IP. The load host needs only `server-ca.crt`, `client.crt` and `client.key` in its own directory. Keep CA signing keys elsewhere. Use dedicated test namespaces with private host networking, no device mounts and exclusive use of the target ports and RPC socket.

From the repository root on the server, set `PKI` to the absolute path of its credentials directory. Use a fresh output directory for each schedule.

```sh
out=$(mktemp -d)
mkdir "$out/build"
docker run --rm --network host -e TOWER_PASSWORD \
  -v "$PWD:/src:ro" -v "$PKI:/tmp/pki:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash /src/ci/stall.sh "cycle-$SUITE" "$SERVER"
```

Start the client from its own repository root, with `PKI` pointing to the client directory. Build the client locally on that host.

```sh
docker run --rm --network host -e TOWER_PASSWORD \
  -v "$PWD:/src:ro" -v "$PKI:/tmp/pki:ro" -w /tmp/build \
  towerdb-allocator bash -ec '
    cmake -S /src -B . -G Ninja -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j2 --target latency
    python3 -B /src/ci/cycle_wire.py client "$1" /tmp/pki "--$2" --separate-kernels
  ' client "$SERVER" "$SUITE"
```

After both endpoints finish, collect and check the evidence on the server.

```sh
python3 -B ci/wire_report.py "--$SUITE" --separate-kernels --collect "$out" > "$out/remote.jsonl"
python3 -B ci/wire_report.py "--$SUITE" --separate-kernels --results "$out/remote.jsonl"
```

Before each workload the [control exchange](../ci/wire_hosts.py) compares Linux boot identifiers hashed with one fresh random salt per schedule. Only the two hashes enter the result. The driver requires different kernels before issuing the preload. Collection checks that the pair stayed constant throughout all eight trials. This catches accidental same-kernel tests and mixed result sets. It cannot certify physical isolation or placement. The client computes latency from its own scheduled arrivals. Server intervals use the server clock. Keep all runs, including missed deadlines. A control with a private IP certificate and two containers on the same VM stopped at this check before the workload began. The [independent-host results](remote-tls.md) include all trials, width classes and missed windows.

## Reproduce

To replay the worker repeat with its original baseline, run the following from the repository root.

```sh
python3 -B ci/wire_report.py --handoff \
  --results docs/results/docker-cycle-handoff-repeat.jsonl \
  --baseline docs/results/docker-cycle-handoff.jsonl
```

Use the [allocator image](allocator.md#reproduce) with at least twelve allowed CPUs. The runner creates a private Docker bridge and temporary credentials. No host port or physical device is required.

```sh
out=$(mktemp -d)
bash ci/cycle_wire.sh "$out" cycle-admission
python3 -B ci/wire_report.py --admission --results "$out/cycle-admission.jsonl"
```

Run `bash ci/cycle_wire.sh "$out" cycle-handoff` for the worker experiment. Replay the eight committed trials with `python3 -B ci/wire_report.py --handoff`.

Run `bash ci/cycle_wire.sh "$out" cycle-turnover` for the eight-run comparison. Run `bash ci/cycle_wire.sh "$out" cycle-burst` for the saturation test and `python3 -B ci/wire_report.py --burst` to replay its committed results. Use `python3 -B ci/wire_report.py --admission` or `python3 -B ci/wire_report.py --turnover` to reconstruct the tables from the committed results. [Regression tests](../tests/cycle_results.py) check schedule order, counts, versions, elapsed times and rejection of altered samples.
