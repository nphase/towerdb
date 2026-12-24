# Checking GET completions before socket service

**Leave `--poll-gets-before-service` off by default.** The extra check finished 61.06% of asynchronous GETs in the enabled runs. Scheduled GET p99 improved in three of eight matched pairs. Even the best run took 822 µs against the 250 µs target. The four untraced comparisons yielded one improvement. In that pair, more GETs missed their deadlines and GET round-trip p99 increased.

The strongest result here concerns **where the delay accumulated**. Of 123,783 traced GETs taking at least 47.186 ms, 123,223 had already waited that long for an earlier reply on the same connection. Reducing time to notice completed reads addresses only part of that backlog.

## What changes

One ordinary storage turn can complete pending writes, service probes, reclaim pages and start queued work. Running the entire turn twice would give those activities a second budget. Instead, [the new option](server.md) checks once for GET completions when the owner still has at least one asynchronous GET in flight. It allocates no per-key state.

* The [native server](../src/server.cpp) checks after the socket poll returns, before servicing the sockets. In a group it refreshes the owner counters when a GET completes and can immediately forward newly ready replies and wake their originating owners. It takes no second batch from the inbox.
* [Seastar](../src/seastar_runtime.hpp) checks after storage progress and before waking suspended connections. Its timing differs because there is no intervening native socket poll.
* Both paths use the [same completion code](../src/reactor.hpp). The shared SPDK queue pair can signal any outstanding I/O. This step consumes only GET slots. Publication, maintenance, MGET and deferred work still advance on ordinary turns. A key mismatch can initiate another asynchronous read after the old buffer is released. Each GET keeps its original expiry decision time.

The [reactor tests](../tests/reactor.cpp) hold a read, share one completion across several connections, force key collisions, reject a truncated retry, disconnect clients and hold cleanup open. During a durable group the check must leave the publication step, epoch, barrier count, pending writer and dependent GET unchanged. Tests repeat this with failures injected at submission and completion of each write and flush.

## Matched comparison

The [driver](../ci/get_poll_trial.py) ran four native storage owners with 20 persistent mutual TLS connections. Each connection allowed one request in flight. The [workload](arrival-clocks.md#workload-and-controls) scheduled 16,000 commands/s for 12 seconds per run. It mixed keys of 8, 64 and 256 bytes with 1, 4 and 8 KiB values. Selected writes expired after 100 ms. All owners used a read depth of eight, a group limit of eight writes, both durable barriers, a 93% cleanup threshold, a 250 µs active poll window and no value cache.

Each run used a fresh 64 MiB SPDK RAM namespace served over NVMe/TCP in one ARM64 Docker Desktop guest. CPU 1 served the target. CPUs 2, 4, 6 and 8 ran the owners, CPUs 10 and 11 ran the clients and CPU 12 recorded gaps in its own progress. The trial alternated between a [predicted guest slowdown](guest-period.md) and a point 30 seconds later. These are scheduled positions. The observed pauses can move. RX uses [receive timestamps and per-command tracing](receive-clock.md). Plain uses the ordinary client and server. The binaries were identical across loop settings within each build.

| Run | Build | Phase | Loop | Spare gaps ms | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Backlog | CPU cores | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | RX | Center | Default | 54.903 | 2.163 | 1.180 | 2.830 | 13,383 | 3 | 3.55 | 7,820 |
| 2 | RX | Offset | Extra | 1849.105 | 1413.480 | 7.119 | 1415.578 | 104,454 | 1 | 3.39 | 7,820 |
| 3 | RX | Center | Extra | 299.860 | 203.162 | 1.532 | 203.162 | 19,179 | 1 | 3.60 | 7,820 |
| 4 | RX | Offset | Default | 985.787 | 944.767 | 3.011 | 945.816 | 44,859 | 2 | 3.56 | 7,820 |
| 5 | RX | Center | Extra | 89.817 | 5.808 | 1.266 | 6.250 | 12,187 | 1 | 3.54 | 7,820 |
| 6 | RX | Offset | Default | 783.125 | 875.561 | 2.224 | 876.610 | 31,527 | 0 | 3.61 | 7,820 |
| 7 | RX | Center | Default | 165.133 | 39.453 | 1.950 | 39.584 | 18,510 | 1 | 3.57 | 7,820 |
| 8 | RX | Offset | Extra | 714.811 | 643.826 | 1.761 | 644.874 | 27,788 | 1 | 3.58 | 7,820 |
| 9 | Plain | Center | Extra | 85.185 | 11.158 | 0.974 | 11.665 | 9,675 | 0 | 3.69 | 7,820 |
| 10 | Plain | Offset | Default | 835.183 | 864.027 | 2.154 | 865.075 | 29,131 | 0 | 3.70 | 7,820 |
| 11 | Plain | Center | Default | 130.402 | 9.208 | 1.642 | 9.748 | 16,092 | 33 | 3.65 | 7,820 |
| 12 | Plain | Offset | Extra | 1014.476 | 960.496 | 2.793 | 961.544 | 40,091 | 1 | 3.68 | 7,820 |
| 13 | Plain | Center | Default | 28.354 | 0.822 | 0.519 | 1.245 | 5,511 | 1 | 3.73 | 7,820 |
| 14 | Plain | Offset | Extra | 982.281 | 810.549 | 3.297 | 811.598 | 39,356 | 1 | 3.62 | 7,820 |
| 15 | Plain | Center | Extra | 27.918 | 1.251 | 0.581 | 1.747 | 5,545 | 0 | 3.74 | 7,820 |
| 16 | Plain | Offset | Default | 895.961 | 847.249 | 2.691 | 848.298 | 36,469 | 32 | 3.61 | 7,820 |

GET and SET start at scheduled arrival and end at client verification. RTT starts at GET dispatch. Late GETs took at least 250 µs. Backlog counts commands still unfinished at 12 seconds. Spare gaps sum intervals of at least 1 ms with no observed progress on CPU 12. CPU cores measure server process CPU time divided by elapsed time across setup, preload, traffic and drain. They exclude the client and storage target.

Each pair compares consecutive visits to the **same** scheduled position in the same build. The order reverses for the repeat. A negative delta means the extra check reduced that measurement.

| Default | Extra | Δ spare ms | Δ GET p99 ms | Δ GET RTT p99 µs | Δ SET p99 ms | Δ late GETs | Δ CPU cores |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 3 | 244.957 | 200.999 | 352.3 | 200.331 | 5,796 | 0.05 |
| 4 | 2 | 863.319 | 468.713 | 4108.3 | 469.762 | 59,595 | -0.17 |
| 7 | 5 | -75.316 | -33.645 | -684.0 | -33.333 | -6,323 | -0.03 |
| 6 | 8 | -68.315 | -231.735 | -462.8 | -231.735 | -3,739 | -0.02 |
| 11 | 9 | -45.217 | 1.950 | -668.7 | 1.917 | -6,417 | 0.04 |
| 10 | 12 | 179.293 | 96.469 | 639.0 | 96.469 | 10,960 | -0.02 |
| 13 | 15 | -0.437 | 0.429 | 62.0 | 0.502 | 34 | 0.01 |
| 16 | 14 | 86.320 | -36.700 | 606.2 | -36.700 | 2,887 | 0.01 |

All 3,072,000 operations completed, including 460,800 accepted durable SETs. The client finished 78 commands after the scheduled windows. It measured 195,482 late GETs with the default loop and 258,275 with the extra check. Run 2 alone had 104,454 late GETs and 1.85 seconds of gaps on the spare CPU. Treat the totals as observations on this guest. They cannot isolate a scheduling policy effect.

In the earlier [receive timestamp comparison](receive-clock.md) the largest pauses occurred in the center runs. Here **all eight offset runs** had over 700 ms of gaps on the spare CPU. No center run reached 300 ms. The guest's behavior changed relative to the prediction. The pairs retain their original order and labels.

## How much work did the check do?

| Run | Async GETs | Extra checks | Useful | Useful % | Completed | Share % |
|---|---:|---:|---:|---:|---:|---:|
| 2 | 155,920 | 1,618,647 | 66,166 | 4.09 | 78,055 | 50.06 |
| 3 | 155,884 | 837,976 | 95,066 | 11.34 | 97,600 | 62.61 |
| 5 | 155,872 | 732,872 | 99,250 | 13.54 | 101,211 | 64.93 |
| 8 | 155,900 | 821,602 | 93,606 | 11.39 | 96,866 | 62.13 |
| 9 | 155,869 | 849,486 | 98,703 | 11.62 | 100,293 | 64.34 |
| 12 | 155,917 | 1,172,114 | 88,217 | 7.53 | 93,123 | 59.73 |
| 14 | 155,932 | 1,125,161 | 87,741 | 7.80 | 92,768 | 59.49 |
| 15 | 155,875 | 798,107 | 100,484 | 12.59 | 101,644 | 65.21 |

Of 7,955,965 extra checks, 729,233 finished at least one GET (9.17%). They completed 761,560 of 1,247,169 asynchronous GETs. Finishing a read at the extra check tells us very little about how long the next ordinary turn would have taken. Read sharing was off and the full index was in use. The [report](../ci/get_poll_report.py) reconciles each traced owner's submission counter with the requests that actually issued a read. The checks add no storage commands for a matching key.

## What took time?

| Run | Operation | Admission µs | Owner µs | Reply µs | Queue µs | I/O µs | I/O ≥250 µs |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | GET | 351.2 | 659.5 | 263.2 | 16.6 | 313.9 | 2,170 |
| 1 | SET | 363.5 | 1472.5 | 342.5 | 718.8 | 548.9 | 1,417 |
| 2 | GET | 1462.3 | 4677.6 | 2457.6 | 1384.4 | 2514.9 | 13,480 |
| 2 | SET | 1499.1 | 13123.6 | 3420.2 | 7708.7 | 4644.9 | 10,061 |
| 3 | GET | 343.6 | 896.0 | 323.1 | 44.5 | 369.2 | 2,542 |
| 3 | SET | 383.0 | 3252.2 | 452.1 | 1929.2 | 912.4 | 1,947 |
| 4 | GET | 531.5 | 1810.4 | 632.8 | 434.7 | 672.8 | 5,136 |
| 4 | SET | 567.3 | 5693.4 | 977.9 | 3924.0 | 1404.9 | 4,535 |
| 5 | GET | 309.2 | 673.8 | 267.3 | 6.6 | 291.3 | 1,900 |
| 5 | SET | 352.3 | 1849.3 | 350.2 | 894.0 | 530.4 | 1,150 |
| 6 | GET | 285.7 | 1347.6 | 426.0 | 190.7 | 534.5 | 3,410 |
| 6 | SET | 293.4 | 5382.1 | 613.4 | 3592.2 | 1220.6 | 3,209 |
| 7 | GET | 396.3 | 1148.9 | 444.4 | 51.4 | 422.4 | 2,724 |
| 7 | SET | 410.6 | 2498.6 | 598.0 | 1376.3 | 693.2 | 1,702 |
| 8 | GET | 358.9 | 1110.0 | 385.0 | 125.7 | 401.9 | 2,661 |
| 8 | SET | 428.5 | 3743.7 | 580.6 | 2539.5 | 942.1 | 2,640 |

The first five duration columns are individual p99s. Admission runs from client dispatch to server admission. Owner runs from admission until the reply is ready, including any forwarding to the key owner. Reply ends at client verification. Their sums across requests reconcile to the measured RTT total for each operation type. The percentiles cannot be added.

Queue and I/O are parts of owner time. Queue starts at local admission or remote dequeue and ends at issue. GET I/O ends when the owner consumes the data, with zero for inline replies. SET I/O covers submission through durable publication. Each includes time waiting for the guest to run. In two of the four traced pairs, GET I/O p99 fell with the extra check. In those same two pairs SET queue p99 and gaps on the spare CPU also fell. The comparison cannot attribute the entire change to polling.

## Rechecking the 47 ms delay

| Run | GETs ≥47.186 ms | Prior ≥47.186 ms | Waiting behind prior replies | GET read share | SET queue share | Spare overlap |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 0 | 0 | — | — | — | — |
| 2 | 47,354 | 47,037 | 99.87% | 17.11% | 15.46% | 41.63% |
| 3 | 7,223 | 7,170 | 99.30% | 14.31% | 12.27% | 48.74% |
| 4 | 27,742 | 27,720 | 99.85% | 18.35% | 18.26% | 42.74% |
| 5 | 0 | 0 | — | — | — | — |
| 6 | 23,449 | 23,384 | 99.82% | 18.70% | 17.83% | 46.27% |
| 7 | 1,325 | 1,284 | 98.40% | 20.46% | 13.20% | 33.53% |
| 8 | 16,690 | 16,628 | 99.76% | 16.84% | 14.28% | 50.00% |

All 1,536,000 traced commands matched their receive records. The threshold is 47,185,920 ns, the lower edge of the [original virtual SSD p99 bucket](remote-ssd.md#what-caused-the-47-ms-tail). These new runs use RAM. They cannot identify what stopped the original SSD host.

The prior column counts GETs whose **scheduled time plus the entire threshold** passed before the connection was available. Waiting behind earlier replies accounted for 99.84% of cumulative elapsed time for all GETs in this tail. Of that wait, 17.62% overlapped earlier GET reads and 16.38% overlapped SET queue time. Pauses on the spare CPU overlapped 43.57% of the wait. That last measure can overlap both storage stages. The [accounting method](receive-clock.md) charges each waiting GET separately, so several GETs can accumulate delay during a single stall.

### Could fixing one earlier exchange clear the delay?

**99,971 of 123,783 GETs (80.8%) would still take at least 47.186 ms** even if each GET could choose the single most helpful earlier exchange on its connection and make it instantaneous. With a choice of sixteen, 34,538 remained. Run 2 accounted for 25,568 of those. Several slow exchanges can share one cause, including a pause that affects the entire guest.

| Run | Threshold | Observed | 1 prior | 2 prior | 4 prior | 8 prior | 16 prior | All prior |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 47.186 ms | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 2 | 47.186 ms | 47,354 | 41,483 | 38,708 | 35,637 | 31,303 | 25,568 | 52 |
| 3 | 47.186 ms | 7,223 | 5,150 | 4,071 | 2,687 | 415 | 9 | 9 |
| 4 | 47.186 ms | 27,742 | 21,206 | 18,969 | 16,370 | 13,003 | 2,580 | 71 |
| 5 | 47.186 ms | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 6 | 47.186 ms | 23,449 | 18,987 | 16,573 | 13,206 | 9,912 | 6,334 | 57 |
| 7 | 47.186 ms | 1,325 | 575 | 164 | 5 | 0 | 0 | 0 |
| 8 | 47.186 ms | 16,690 | 12,570 | 10,191 | 7,243 | 3,008 | 47 | 47 |
| Total | 47.186 ms | 123,783 | 99,971 | 88,676 | 75,148 | 57,641 | 34,538 | 236 |
| Total | 250 µs | 271,887 | 237,251 | 221,236 | 204,213 | 189,345 | 175,868 | 154,585 |

Each cell counts GETs still at or above the threshold after shortening up to the specified number of preceding exchanges. The [calculation](../ci/earlier_replies.py) keeps every arrival, the order on each connection and each GET's own service time. Service starts when the connection is free and the request is due. It includes delay before dispatch and the round trip. Each GET gets its own best choice, so the columns are optimistic bounds under fixed service times. They do not describe a single execution.

For a prefix of the connection's requests, keep the earliest possible finish with each budget from zero through sixteen. Either pay for the next exchange at the current budget or give it zero duration and take the previous finish with one fewer change. Neither choice can start before the scheduled time. Take the earlier finish. Score each GET before allowing its service to change for later arrivals.

With all previous waiting removed, just 236 GETs would still reach 47.186 ms. At the 250 µs target, 154,585 of 271,887 late GETs would still miss. A connection backlog explains much of the extreme tail. Meeting the tighter deadline also requires faster individual exchanges.

### How far could earlier completion get us?

| Run | Observed ms | Zero GET read ms | Zero SET queue ms | Zero both ms | Zero owner ms | Zero admission and owner ms |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 2.163 | 1.696 | 2.003 | 1.567 | 0.916 | 0.450 |
| 2 | 1413.480 | 1023.410 | 1096.810 | 734.003 | 150.995 | 59.703 |
| 3 | 203.162 | 123.208 | 130.286 | 72.221 | 6.275 | 1.395 |
| 4 | 944.767 | 759.169 | 812.646 | 583.008 | 154.665 | 54.526 |
| 5 | 5.808 | 3.678 | 4.399 | 2.830 | 1.233 | 0.515 |
| 6 | 875.561 | 689.963 | 682.623 | 468.189 | 128.057 | 39.125 |
| 7 | 39.453 | 15.598 | 24.150 | 9.372 | 2.200 | 1.151 |
| 8 | 643.826 | 489.161 | 585.105 | 394.789 | 204.734 | 115.737 |

The [replay](../ci/queue_clock.py) keeps the schedule and connection order fixed. It subtracts a duration from each recorded exchange, starts the next request once both its arrival time and the previous reply allow it, then recomputes scheduled GET p99. Removing the entire GET read interval is a more generous assumption than detecting a completed read sooner. The best such replay still took **1.696 ms**. Even removing all time from client dispatch to reply readiness for every GET and SET left at least **450 µs** at p99. The client still had to dispatch requests and receive and verify replies. Replaying fixed durations cannot predict changes in contention, scheduling or group size.

The next comparison needs independently scheduled client and storage hosts. Keep the offered rate and connection count fixed. Trace the first delayed exchange per connection, the target and owner progress during that exchange, and the time each later request spends waiting to start. Preserve an ordinary build in each pair.

## Recovery and Seastar

After each native latency run the driver killed the server, kept the RAM target alive and verified all 7,820 key states against the client ledger after reopening. All 125,120 checks passed.

The [separate restart test](../ci/get_poll_runtime.py) used a single owner on temporary file-backed NVMe/TCP storage, a dense index, 256-byte keys and 8 KiB values. Eight lanes updated 120 disjointly assigned keys ten times. Each group of three writes had seventeen pipelined reads, with the first GET immediately behind its SET. Each read had to return the exact version. After killing the writer and restarting the target, the other runtime reopened with the default loop and verified every value and absence of expiry.

| Writer | Loop | Checks | Useful | Completed | Wraps | Cleanups | Reopened | Verified |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | Default | — | — | — | 16 | 654 | Seastar | 120 |
| Native | Extra | 15,680 | 2,178 | 3,272 | 15 | 609 | Seastar | 120 |
| Seastar | Default | — | — | — | 15 | 618 | Native | 120 |
| Seastar | Extra | 16,826 | 1,619 | 2,471 | 14 | 608 | Native | 120 |

All 27,200 reads, 4,800 writes and 480 cold value checks passed. These four runs establish interoperability for this workload. They provide no comparison of runtime speed. The operating system and temporary files remained available throughout. Physical power loss, SSD wear and 100 billion live keys require separate tests.

## Reproduce

Read the [run summaries](results/get-poll/runs.jsonl) and [runtime checks](results/get-poll/runtime.jsonl) with the [report generator](../ci/get_poll_report.py). It verifies the run order, builds, traffic, ledger, request timing, counters and recovery. The [archive test](../tests/get_poll.py) compares every generated table with this page and rejects changed counters and missing checks.

```sh
python3 -B ci/get_poll_report.py
python3 -B tests/get_poll.py
```

To collect a fresh comparison, use the [allocator image](allocator.md#reproduce) with at least 13 guest CPUs. The output directory retains the raw traces. Only aggregate measurements and file digests are archived here.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/get_poll.sh
```
