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

## Reproduce

Use the [allocator image](allocator.md#reproduce) with at least twelve allowed CPUs. The runner creates a private Docker bridge and temporary credentials. No host port or physical device is required.

```sh
out=$(mktemp -d)
bash ci/cycle_wire.sh "$out" cycle-admission
python3 -B ci/wire_report.py --admission --results "$out/cycle-admission.jsonl"
```

Run `bash ci/cycle_wire.sh "$out" cycle-turnover` for the eight-run comparison. Run `bash ci/cycle_wire.sh "$out" cycle-burst` for the saturation test and `python3 -B ci/wire_report.py --burst` to replay its committed results. Use `python3 -B ci/wire_report.py --admission` or `python3 -B ci/wire_report.py --turnover` to reconstruct the tables from the committed results. [Regression tests](../tests/cycle_results.py) check schedule order, counts, versions, elapsed times and rejection of altered samples.
