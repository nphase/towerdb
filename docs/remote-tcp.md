# What put remote GETs above 47 ms?

**The long tails came from queues of earlier requests on the same connections.** The server traces show different storage behavior in the two bursts. The cached minute had more than four seconds with slow writes outstanding on all four owners at once. The uncached minute reached 76.7 ms scheduled GET p99 even though every recorded write completed in under 2.42 ms.

The [original 47.25 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) had seven bursts. Its surviving data locates the backlog but lacks these per-request timings. This experiment reproduces long tails on a new host pair. We cannot assign the historical event or the earlier [206.9 ms SET](remote-reply-slots.md#checking-the-original-47-ms-tail) to a particular device or packet.

## The comparison

On December 23, 2026, [fca3fbd](https://github.com/nphase/towerdb/commit/fca3fbd56967d4e6cb57c6b0348bbb1783186ee6) ran on two distinct Linux kernels in us-central1-a. A 16-vCPU N2 server used four native owners and SPDK 25.05 on one disposable virtual NVMe controller. An 8-vCPU N2 client used two polling workers and 20 persistent mutual TLS connections over private TCP. Physical placement was unknown.

Each minute scheduled 816,000 GETs and 144,000 durable SETs over 58,000 keys, including expiry churn, cleaning and records up to 256-byte keys and 8 KiB values. All 1,152,000 writes succeeded. We killed the server after each run, reset the dedicated controller, reopened with the cache off and checked the expected values, absences, PTTLs and population. All **464,000 key checks** passed. The VMs stayed powered through these restarts. The [earlier direct reattachment failure](remote-ssd.md#failed-recovery-on-direct-reattachment) still requires an operator reset.

Each case used 512 descriptor pages per owner. A 512 MiB cache holds this entire test log. The [response probe](resident-reads.md#response-control) checked another 136,000 synthetic replies per run before starting the workload. Runs 1, 2, 5 and 6 recorded individual socket and storage events. The controls kept aggregate counters. The second half reversed the order within each pair.

| Run | MiB | Trace | GET p99 µs | RTT p99 µs | 8 KiB GET p99 µs | Probe p99 µs | Late GETs | Passing seconds |
|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | 0 | yes | 76,677.1 | 840.7 | 76,677.1 | 225.8 | 779,570 | 0 |
| 2 | 512 | yes | 3,477,078.0 | 275.5 | 3,481,272.3 | 253.7 | 91,978 | 25 |
| 3 | 512 | no | 210.9 | 208.9 | 220.9 | 211.2 | 1,358 | 60 |
| 4 | 0 | no | 62,062.6 | 694.3 | 62,324.7 | 224.8 | 774,709 | 0 |
| 5 | 512 | yes | 239.9 | 237.3 | 250.1 | 246.0 | 4,968 | 58 |
| 6 | 0 | yes | 642.0 | 589.8 | 673.8 | 233.7 | 777,653 | 0 |
| 7 | 0 | no | 193,200.1 | 1,916.9 | 192,675.8 | 238.6 | 776,617 | 0 |
| 8 | 512 | no | 255.5 | 247.8 | 267.8 | 262.1 | 9,696 | 32 |

Two cached minutes passed. Only run 3 passed every second. For run 5 the 8 KiB p99 histogram bin straddled 250 µs. Ranking the original 272,190 GETs in that class gave **250,006 ns**, with 2,723 misses against an allowance of 2,721. In run 8, 7,406 GETs missed from dispatch alone, below the 8,160 allowed. Another 1,647 missed on dispatch delay alone and 643 crossed the deadline only when dispatch and RTT were combined. This was the [first of 109 full guarded minutes](remote-ssd.md#did-tcp-retransmit-during-the-seven-bursts) to miss scheduled p99 while meeting RTT p99.

The two untraced uncached controls reached 62 and 193 ms. Tracing can add work. The controls establish that the slowdowns also occurred without the extra probes. They lack the per-request data needed for the breakdown below.

## What the slow reads were waiting for

The cutoff is 47,185,920 ns, the lower edge of the original p99 histogram bin. We count the GETs reaching it on each socket, then split their elapsed time into disjoint components. Prior wait runs through the preceding verified reply. Other dispatch covers the remaining gap before the GET starts. Own RTT ends when its reply is verified. The time totals include concurrent waits across GETs.

| Run | GETs ≥47.186 ms | Lanes | Prior ≥47.186 ms | RTT ≥47.186 ms | ≥80% prior | Prior wait s | Other dispatch s | Own RTT s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 11,757 | 20 | 11,668 | 0 | 11,756 | 1,159.694 | 0.137 | 11.265 |
| 2 | 79,319 | 20 | 79,308 | 82 | 79,308 | 155,187.899 | 1.624 | 34.607 |
| 5 | 0 | 0 | 0 | 0 | 0 | 0.000 | 0.000 | 0.000 |
| 6 | 0 | 0 | 0 | 0 | 0 | 0.000 | 0.000 | 0.000 |

Run 1 crossed the cutoff in scheduled seconds 59 and 60. No individual GET round trip reached the cutoff. In run 2 the affected GETs fell due in seconds 13 through 19. Just 82 had an RTT that long. All 20 connections were affected in both bursts.

| Run | Slowest scheduled GET ms | Prior wait ms | Own RTT ms | Queue head | Head RTT ms | Max GET RTT ms | Max SET RTT ms |
|---:|---:|---:|---:|---|---:|---:|---:|
| 1 | 215.957 | 212.750 | 3.197 | GET 938,786 | 7.627 | 13.394 | 15.945 |
| 2 | 3955.417 | 3955.065 | 0.318 | SET 202,180 | 33.587 | 87.491 | 123.096 |
| 5 | 8.499 | 8.278 | 0.214 | SET 955,196 | 9.528 | 5.321 | 9.528 |
| 6 | 7.938 | 6.448 | 1.482 | SET 535,837 | 3.858 | 6.232 | 6.319 |

The queue head is the first request after an idle point in the same stream as the slowest GET. It can be much faster than the backlog that follows. In run 2, SET 202,180 started the queue and completed in 33.587 ms. The slowest scheduled GET later waited 3,955.065 ms for earlier replies, then needed 318 µs for its own round trip.

## The storage path during the bursts

| Run | Data ≥250 µs | Descriptor ≥250 µs | Longest ms | ≥5 ms | ≥5 ms with gaps <50 µs | All four owners s |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,974 | 1,184 | 2.419 | 0 | 0 | 0.000 |
| 2 | 4,780 | 1,726 | 12.742 | 1,503 | 1,323 | 4.352 |
| 5 | 690 | 291 | 2.599 | 0 | 0 | 0.000 |
| 6 | 143 | 58 | 1.965 | 0 | 0 | 0.000 |

[Matching completions to their publications](set-runs.md) showed the first slow write on each owner belonged to an individual SET. The four commands overlapped for 9.782 ms. Cleanup accounted for 791 of the 1,503 slow writes over the whole burst.

**Run 2 had a common slowdown across the four owners.** The first long write started 12.632 seconds after the first server admission and the last completed at 17.367 seconds. The 1,503 writes taking at least 5 ms included 847 data writes and 656 descriptor writes. Counts per owner were 376, 376, 376 and 375.

The [recorded intervals](results/gce-reply-tcp.jsonl) put a slow write in flight on all four owners for **4.352 of 4.734 seconds**, or 91.9% of that span. Even after keeping only commands whose maximum gap between completion checks was under 50 µs, the four owners overlapped for 2.681 seconds. During those intervals, a single long pause in an owner's completion loop cannot explain the write latency. The measurements include virtualized I/O and guest software. They cannot distinguish a controller limit, hypervisor scheduling or backend storage behavior.

The [queue analysis](reply-tcp.md#reconstructing-the-47-ms-backlog) charges each earlier exchange to every delayed GET behind it. It clips each charge at the arrival of the waiting GET. The first column of times below sums earlier RTTs. The next three show overlapping diagnostics for RTTs of at least 5 ms, exchanges with a TCP counter change and the largest client polling gap per exchange. The remaining columns give lower bounds on selected stages, allowing 5% relative clock-rate error. Before and after refer to admission and result readiness. Some stages and uncertain time are omitted.

| Run | Earlier op | RTT cost s | RTT ≥5 ms s | Counter changes s | Largest gap s | Before s | Queue s | Data s | Descriptor s | After s |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | GET | 673.298 | 125.069 | 0.000 | 16.993 | 16.235 | 287.556 | 209.589 | 0.000 | 23.038 |
| 1 | SET | 476.970 | 245.426 | 0.000 | 4.170 | 4.974 | 293.726 | 45.242 | 21.020 | 4.634 |
| 2 | GET | 45,997.741 | 25,466.896 | 0.000 | 3,706.236 | 2,384.286 | 24,176.125 | 0.000 | 0.000 | 2,980.946 |
| 2 | SET | 106,607.706 | 95,421.429 | 0.000 | 870.953 | 728.111 | 65,809.920 | 22,017.531 | 8,638.343 | 612.326 |

In run 1 the owning queue accounted for at least 581.28 cumulative seconds across earlier GETs and SETs. At least 450.77 seconds of that coincided with foreground work and 121.30 with cleaning. GET data reads added at least 209.58 seconds. In run 2 earlier SET round trips alone accounted for 106,607.71 seconds of prior wait. The largest individual SET contribution was 270.89 seconds, less than 0.18% of the total prior wait. Repeated delays compounded.

We also measured how much of each earlier request’s time on its owner overlapped any outstanding write on that owner. The [calculation](../ci/queue_floor.py) merges overlapping commands before charging a waiting GET. It uses the earliest feasible start and 95% of the recorded duration for each intersection. These lower bounds overlap the stage breakdown above.

- **Run 2** had at least 109,631 cumulative seconds of prior wait overlapping writes that lasted at least 5 ms. That covers **70.64%** of its 155,188 seconds of prior wait. Restricting the calculation to writes with polling gaps below 50 µs still covered 62.68%.
- **Run 1** had no writes that long. The lower bound for writes at or above 250 µs was 203.61 seconds, or 17.55% of its 1,159.69 seconds of prior wait. This smaller bound does not cap the total effect of writes. Many shorter requests can still sustain a queue.

## Checking both TCP endpoints

| Run | GET RTT misses | Both deltas zero | Changed | Open | Client during | Client between | Before send | Through next read |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 777,320 | 777,304 | 1 | 15 | 0 | 0 | 0 | 1 |
| 2 | 17,693 | 17,693 | 0 | 0 | 0 | 0 | 0 | 0 |
| 5 | 4,065 | 4,065 | 0 | 0 | 0 | 0 | 0 | 0 |
| 6 | 776,256 | 776,240 | 0 | 16 | 0 | 0 | 0 | 0 |

The first three count columns after GET RTT misses split those misses by measured changes and missing final server samples. The last four columns count increments across all commands. The [interval definitions](reply-tcp.md#what-we-measure) matter because a response interval extends through the next request's first positive read. The only measured change came after the send probe for slot 717,101 in run 1. That GET took 4.552 ms from dispatch and the interval was outside the late burst. No earlier exchange with a measured change contributed to the prior wait in either burst.

| Run | RTT misses | Outside service | Outside admission to send | Outside poll to send | Unchanged | Tight | Minus one gap |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 777,320 | 13,702 | 5,170 | 4,169 | 4,168 | 4,083 | 3,024 |
| 2 | 17,693 | 11,207 | 5,516 | 3,811 | 3,811 | 3,605 | 2,434 |
| 5 | 4,065 | 2,667 | 1,480 | 1,060 | 1,060 | 1,025 | 673 |
| 6 | 776,256 | 12,717 | 4,931 | 3,994 | 3,994 | 3,774 | 2,521 |

Each column narrows the previous one using [conservative time exclusions](reply-tcp.md#counting-misses-outside-server-work). Even after removing the initial client probe and up to 105% of admission-to-ready time, runs 1, 2 and 6 still had more than 8,160 GETs with at least 250 µs remaining. Excluding the whole server interval from poll return through send completion brought all four below that count. These are bounds on recorded time. A rescheduled workload could change the queues.

## Engineering decision

Keep the reset guard, the durable write ordering and the current native SPDK default. The most informative next test is an independent physical controller comparison with a separate client. Match the 85/15 schedule and both cache settings. Record outstanding data and descriptor writes per owner and the size of the queue when a slow write begins. Check whether separating the storage controllers reduces the shared stalls. Preserve untraced controls and both flushes. These observations alone do not justify changing to DPDK networking or a Seastar runtime.

## Reproduction

Use the [paired capture procedure](reply-tcp.md#reproduction). Preserve the server's `observers.bin` alongside the request and socket files. The [collector](../ci/remote_tcp.py) replays the original client ledgers and compares them with all eight recovery reports. The callback check reconciles each tagged write at or above 5 ms with the separate write event in the owner log. Merge intersecting intervals on each owner before counting simultaneous owners. The saved rows contain relative command times and maximum polling gaps. The first two commands below use private recordings and the committed summary respectively.

```sh
python3 -B ci/remote_tcp.py --collect "$SERVER" "$CLIENT_GAPS" >paired.jsonl
python3 -B ci/remote_tcp.py --results docs/results/gce-reply-tcp.jsonl
python3 -B tests/remote_tcp_results.py
python3 -B tests/queue_floor_results.py
```

To resolve the histogram boundary in run 5, use the original verified client file. This also checks that it belongs to the archived trial.

```sh
PYTHONPATH=ci python3 -B - "$SERVER" <<'PY'
import hashlib, json, sys
from pathlib import Path
from cycle_ledger import key_id, width

trial = json.loads(Path("docs/results/gce-reply-tcp.jsonl").read_text().splitlines()[4])
raw = (Path(sys.argv[1])/trial["row"]["case"]/"client").read_bytes()
assert hashlib.sha256(raw).hexdigest() == trial["client_sha256"]
events = (s.split() for s in raw.splitlines() if s.startswith(b"CLIENT "))
times = sorted(int(end)-int(due) for j, (_, _, _, op, due, _, end) in enumerate(events)
               if op == b"GET" and width(key_id(j, 58000)) == 2)
n = len(times)
assert n == trial["row"]["GET_8192"]["samples"] == 272190
print(times[n-n//100-1], sum(t >= 250000 for t in times), n//100)
PY
```
