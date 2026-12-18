# Connection turnover during reclamation

**Reuse authenticated connections for the current alpha.** Adding 100 fresh mutual TLS sessions per second coincided with four times the scheduled GET p99 on the existing sockets in both pairs. All four trials missed the 250 µs goal. The shared [pending connection limit](native-tls.md#pending-connections) protects slots when clients are slow to authenticate. It did not trigger during this experiment.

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

Repeat with a polling proxy on its own CPU, matching certificate checks, AUTH, client placement, new connection rate and durability. Keep a persistent control for each route. Repeat on separate hosts before recommending where to terminate TLS. Use a separate burst test to evaluate the concurrency cap under saturation.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with at least twelve allowed CPUs. The runner creates a private Docker bridge and temporary credentials. No host port or physical device is required.

```sh
out=$(mktemp -d)
bash ci/cycle_wire.sh "$out" cycle-admission
python3 -B ci/wire_report.py --admission --results "$out/cycle-admission.jsonl"
```

Run `python3 -B ci/wire_report.py --admission` to reconstruct the tables from the committed results. [Regression tests](../tests/cycle_results.py) check schedule order, counts, versions, elapsed times and rejection of altered samples.
