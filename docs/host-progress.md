# Which threads kept running during the stalls?

**During a 45.491 ms slowdown on both client threads and all four database owners, the Mac running the Linux VM continued to make progress.** The server recorded no request admission, issue, reply readiness or send completion during this interval. A separate echo process on another Linux CPU recorded no timestamp either. Allowing 5% clock-rate variation, the Mac recorded at least 20 events spanning 33.476 ms strictly inside that interval. A continuous freeze of the entire physical host cannot account for this episode under that clock assumption.

There were 28 joint intervals in the two monitored minutes. In 14, the server recorded no milestone and the spare Linux CPU returned no timestamp inside the interval, yet there was evidence of progress on the Mac. In three others the spare CPU produced a timestamp while all six benchmark threads were in long steps. For the longest interval, 67.705 ms in run 1, the time bounds were too wide to establish any host progress. Silence from the separate echo process can reflect scheduling or Docker's own transport. These data cannot distinguish a pause across all virtual CPUs from several threads slowing independently.

Across the four minutes, 56,613 of 56,853 GETs that reached the original 47.185920 ms threshold spent at least 80% of their time waiting for earlier replies. The slowdowns occurred in both controls without the echo process. This supports investigating scheduling on each side of the connection before changing the network stack. The [original virtual SSD incident](ssd-staging.md) used two hosts and an uncached dataset. These local runs do not establish its trigger.

[Subsequent CPU-only controls](phase-controls.md) found shared gaps on four guest CPUs in three predicted windows, including one run with the host echo disabled.

## Results

All four one-minute runs completed the same 85% GET and 15% SET schedule at 16,000 commands per second, with four native owners and 20 persistent mutual TLS connections. Each fresh SPDK NVMe/TCP fixture used the experimental descriptor rotation and 512 MiB of cache. The server recorded zero storage reads after startup. Every trial accepted all 144,000 durable SETs. After the replies drained, each forced process restart with caching disabled verified the same 58,000 live values or expected absences, for 232,000 checks across four runs.

The two middle runs kept endpoint and thread recording enabled with the outside probe off. The second pair reversed the order. The probe changed the workload on the VM. These timings cannot quantify its overhead. The first table measures GET p99 from scheduled arrival and RTT from dispatch. The longest interval is the longest continuous intersection of slow steps across six threads. Server milestones count admission, issue, reply readiness and send completion. Columns counting progress use the same set of joint intervals. An interval can have both host and guest progress.

| Run | Host probe | GET p99 ms | RTT p99 µs | Joint intervals | No server milestone | Spare CPU active | Host active at 5% | Longest joint ms |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | On | 298.84 | 690.2 | 12 | 9 | 0 | 4 | 67.705 |
| 2 | Off | 139.20 | 659.5 | 12 | 12 | — | — | 23.901 |
| 3 | Off | 445.64 | 665.6 | 16 | 10 | — | — | 63.230 |
| 4 | On | 274.20 | 968.7 | 16 | 14 | 3 | 14 | 45.491 |

| Run | Exchanges | At least two guest marks | No guest mark but host active | Quiet server and active guest | Longest joint interval without a guest mark ms | Host activity span there ms |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 38,421 | 0 | 4 | 0 | 67.705 | 0.000 |
| 4 | 36,910 | 0 | 12 | 2 | 45.491 | 33.476 |

| Run | Reads ≥47.186 ms | At least 80% waiting | No guest mark, quiet server, host active | Host events in longest joint interval |
|---:|---:|---:|---:|---:|
| 1 | 14,452 | 14,384 | 3 | 0 |
| 2 | 10,013 | 9,979 | — | — |
| 3 | 15,644 | 15,576 | — | — |
| 4 | 16,744 | 16,674 | 11 | 20 |

## How the test separates the clocks

The workload and echo process ran inside a Linux VM in Docker on macOS. The [launcher](../ci/host_probe.py) placed the echo process on Linux CPU 3, separate from the NVMe/TCP poller, four database owners and two client polling threads. The Mac sent one byte through Docker's standard input. The Linux process read it and returned a timestamp on the same monotonic clock as the client and database. The Mac recorded the send and receipt times, then waited about one millisecond before sending again. While waiting for the reply, it also recorded wakeups from one-millisecond timeouts. At most one request was outstanding. This path includes the host scheduler, Docker transport and guest scheduler. The container used no external network.

The [analyzer](../ci/host_progress.py) joins the [client steps and server phases](worker-gaps.md) and keeps only intersections lasting at least 5 ms. It counts Linux timestamps strictly inside each intersection. One timestamp proves that at least one Linux CPU made progress. Two timestamps also prove the Mac received a reply and sent another request inside that interval. Neither observation needs synchronized clocks. A delayed or absent echo cannot prove that the entire VM stopped.

For the host columns, the analyzer allows the Mac clock to run between 95% and 105% of the Linux monotonic clock rate and assumes no clock steps. Each Linux timestamp lies between a corresponding send and receive on the Mac clock. Propagating these intervals forward across all samples checks that the rate assumption is feasible. For each joint interval the analyzer uses nearby round trips to find the latest possible start and earliest possible end on the Mac clock. It counts host sends, receives and timer wakeups strictly inside that smaller interval. The host activity span is the time between the first and last such event. It can be zero when there is insufficient evidence.

The [saved summaries](results/docker-host-progress.jsonl) include the join results, adjacent timing samples, raw recording digests and client and server evidence. The [regression test](../tests/host_progress.py) checks overlapping samples, inconsistent echoes and simulated clocks at the limits of the rate assumption. Rebuilding the joins requires the raw recordings.

## Reproduction

From the repository root run `python3 -B ci/host_progress.py --results docs/results/docker-host-progress.jsonl`. For the live experiment, use the [local SPDK fixture](socket-endpoints.md#reproduction) and its Linux scratch build on a directory shared with the host. Use fresh output names. Run one minute at a time. Both environments must use the same source and scratch binaries.

Run the first command on the Mac with the Linux build directory in `BUILD` and the local SPDK image tag in `IMAGE`.

```sh
python3 -B ci/host_probe.py host2 --build "$BUILD" --image "$IMAGE" --cache 2
```

Run the next two from the same build directory inside the isolated Linux container with the source at `/src`.

```sh
python3 -B /src/ci/maintenance_trial.py control2 --cache 2 --sockets tls --worker-gaps
python3 -B /src/ci/maintenance_trial.py control5 --cache 5 --sockets tls --worker-gaps
```

Run the final trial from the Mac, then process all four recordings.

```sh
python3 -B ci/host_probe.py host5 --build "$BUILD" --image "$IMAGE" --cache 5
python3 -B ci/host_progress.py --collect "$BUILD"/{host2,control2,control5,host5} > host.jsonl
python3 -B ci/host_progress.py --results host.jsonl
```
