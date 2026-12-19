# Where slow replies held up later reads

**11,625 of 11,749 GETs that reached 47.186 ms spent at least 80% of their time waiting for earlier replies.** The four local runs with both endpoints recorded confirm how a delay spreads through a connection. None reproduced the original [47.25 ms p99 on a remote virtual SSD](remote-ssd.md#what-caused-the-47-ms-tail). In this experiment a fully cached database, both ends of each TLS connection and the file-backed NVMe/TCP target shared one Linux VM.

All eight minutes completed 960,000 requests each. All 1,152,000 timed durable SETs succeeded. After each minute, the driver killed the server with the replies drained, reopened the log without a cache, and verified 58,000 live values or expected expirations. These 464,000 checks repeat the same key population. Keep them separate from the [57 guarded virtual PCIe restarts](remote-ssd.md#recovery-coverage). Neither fixture loses power.

## What held up the replies

In **poll2**, GET p99 was 5.17 ms from scheduled arrival and 194 µs from dispatch. For the slowest 8,160 GETs, 594.663 of 602.394 cumulative seconds went to waiting for earlier replies. There were three particularly useful observations.

- **Waiting to run and crossing cores.** Of that 594.663 s, 149.070 s accumulated while an earlier command was queued on its storage owner. Another 149.764 s accumulated while the command or result was transferring between cores. Combined, these accounted for 50.3% of the wait. The corresponding share ranged from 29.1% to 55.6% across the four recordings. Earlier GETs accounted for 309.649 s of waiting, SETs for 221.363 s, and gaps between them for 63.651 s.
- **Write service.** Earlier SETs spent 55.316 cumulative seconds of that waiting time between data submission and the end of the second durability barrier. This is 9.3% of the wait. A slow write can also hold up other requests in the queue. These numbers measure where time elapsed. They cannot establish how much time a faster device would save.
- **Simultaneous delays.** All four owners had overlapping phases of at least 5 ms on 17 occasions. The longest overlap lasted 31.95 ms. In total 4,937 of the slowest reads were waiting on a prior reply during one or more overlaps. Only 23.8% of their cohort's cumulative blocked time fell directly inside those intervals. A phase may include polling or intentional waiting, so simultaneous long phases alone do not prove the VM paused.

The longest GET **round trip** in poll2 lasted 71.587 ms. After the client's write returned, 28.923 ms passed before the server began its final readiness poll. Only 0.662 ms elapsed between admission and reply readiness. After the server write returned, another 41.935 ms passed before the client got plaintext. The longest gap between client checks on this request was 43.159 ms. The gap's duration alone cannot place its start and end. Treat it as a clue about client progress, never as an additional 43 ms.

The two uninstrumented controls had GET p99 of 330 and 148 µs and maxima of 236.768 and 25.220 ms. A response-only probe with no database access reached 6.734 ms p99 before the first timed minute. Across the two repeats the added readiness probe had very different costs. Long delays can occur without tracing or a lookup, and these trials do not isolate the cost of the probe.

**Follow-up.** The [client worker recordings](worker-gaps.md) locate the longest gap for every request and match earlier replies to work on each polling thread. They retain per-connection ordering and both durability barriers. Both client threads and all four owners had simultaneous long intervals. Repeat on dedicated hosts with independent clock domains before drawing conclusions about the two-host incident. Keep the current runtime and transport for this test.

## Results

The [eight summaries](results/docker-socket-endpoints.jsonl) include the control measurements and the failed deadline windows. A missed second is one whose scheduled GET p99 failed the 250 µs target. GET blocked time sums waits for earlier replies over all GETs. RTT starts at dispatch. SIZ returns the same response widths without a database lookup.

The second table gives **GET p99 in µs** for each separate measurement. Client read includes retries. Readable to plaintext includes only observed positive probes. A positive probe occurred on 189,863 of 816,000 GETs in poll2 and 178,751 in poll5. The other reads still attempted TLS. The columns overlap and their percentiles must not be added.

In the third table the first two counts use the original bin floor. The rest of the table partitions elapsed time for the slowest 1% in each individual run. Prior gaps, before admission, owner and after ready refer to earlier commands on that connection. Other dispatch and own RTT refer to the delayed GET itself.

The last table expands the earlier commands' owner and return intervals. The first four columns after the run sum to owner time, subject to rounding. Handoff back and until write are part of after ready. Shared intervals, affected reads and overlap measure a separate intersection with the entire wait, including gaps. Counting that overlap again would double count time.

| Run | GET p99 µs | RTT p99 µs | 8 KiB p99 µs | GET p99.9 ms | SET p99 µs | SIZ p99 µs | Missed seconds | GET blocked s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| tls2 | 153.6 | 108.9 | 169.2 | 18.645 | 345.6 | 6,733.8 | 6 | 40.151 |
| poll2 | 5,169.2 | 193.8 | 4,022.3 | 135.528 | 6,209.5 | 108.8 | 11 | 597.764 |
| trace2 | 194.6 | 139.8 | 200.7 | 18.219 | 397.8 | 108.7 | 6 | 34.877 |
| plain2 | 329.7 | 134.4 | 325.1 | 193.987 | 695.3 | 79.0 | 5 | 673.598 |
| plain5 | 148.0 | 106.1 | 158.5 | 6.996 | 323.6 | 556.0 | 5 | 13.212 |
| trace5 | 215.3 | 118.5 | 219.1 | 86.114 | 396.8 | 78.1 | 5 | 207.373 |
| poll5 | 278.5 | 137.7 | 278.0 | 129.368 | 487.9 | 116.4 | 6 | 339.706 |
| tls5 | 265.2 | 147.7 | 265.7 | 127.140 | 547.8 | 113.0 | 6 | 307.349 |

| Run | Before admission | Client write | Server read | Owner | After ready | Server write | Client read | Client gap | Probe | Readable to plaintext |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| tls2 | 45.63 | 12.96 | 6.79 | 20.19 | 31.17 | 11.01 | 42.24 | 26.72 | — | — |
| poll2 | 72.06 | 14.26 | 8.13 | 34.43 | 58.05 | 14.26 | 44.35 | 60.86 | 20.54 | 12.67 |
| poll5 | 51.97 | 12.75 | 7.01 | 21.86 | 40.26 | 11.71 | 35.01 | 38.34 | 16.00 | 9.05 |
| tls5 | 54.14 | 12.72 | 6.80 | 22.72 | 39.68 | 12.72 | 47.94 | 36.93 | — | — |

| Run | Reads ≥47.186 ms | ≥80% blocked | Slowest 1% elapsed s | Prior gaps s | Before admission s | Owner s | After ready s | Other dispatch s | Own RTT s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| tls2 | 333 | 317 | 44.251 | 3.279 | 5.579 | 15.045 | 16.246 | 0.506 | 3.595 |
| poll2 | 5,594 | 5,537 | 602.394 | 63.651 | 78.891 | 314.297 | 137.825 | 1.219 | 6.511 |
| poll5 | 3,099 | 3,074 | 346.029 | 19.830 | 51.802 | 176.528 | 91.535 | 0.863 | 5.471 |
| tls5 | 2,723 | 2,697 | 313.593 | 49.202 | 59.165 | 101.281 | 97.691 | 1.307 | 4.947 |

| Run | Handoff in s | Owner queue s | Prepare s | Durable SET s | Handoff back s | Until write s | Shared intervals | Reads affected | Overlap s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| tls2 | 8.131 | 3.346 | 0.591 | 2.977 | 10.300 | 0.044 | 3 | 570 | 8.769 |
| poll2 | 105.050 | 149.070 | 4.861 | 55.316 | 44.714 | 1.188 | 17 | 4,937 | 141.612 |
| poll5 | 62.222 | 74.970 | 2.274 | 37.061 | 51.582 | 0.739 | 6 | 2,496 | 38.160 |
| tls5 | 24.119 | 49.869 | 2.960 | 24.333 | 15.562 | 0.517 | 6 | 1,814 | 88.443 |

## Measurements and checks

The [earlier two-host recordings](stall-chains.md#where-round-trips-stalled) started their server timer at admission, after a command had been decrypted and parsed. For 23 millisecond peaks with a full cache, the measured server interval always stayed below 120 µs. Adjacent messages on the same connection bounded the delay before admission and after send. This experiment measures the missing endpoint work directly on one Linux clock.

The client and server run in the same Linux VM and network namespace. The workload uses 20 persistent mutual TLS connections to 127.0.0.1 and two polling client workers. It schedules 16,000 commands per second for 60 seconds with 85% reads, 15% durable writes, 100 ms expirations and 58,000 live keys across four owners. Values vary among 1, 4 and 8 KiB. Server data uses SPDK NVMe/TCP with a fresh file-backed target and the [experimental 512-page descriptor rotation](descriptor-rotation.md). Each owner has 128 MiB of cache. No GET required a backend submission. The 10-second SIZ control uses the same sockets before starting the mixed workload.

The [driver](../ci/maintenance_trial.py) runs four modes twice in reverse order. The suffix identifies the cache fixture. Each mode gets a fresh target and a cold restart with the cache disabled.

- **plain** keeps the standard workload and one-second counters. No per-request timestamps are recorded.
- **trace** adds the previous client, server and owner recordings. It measures the longest interval between visits to each client socket.
- **tls** also records the start, finish, time spent in calls, first positive result, retries and plaintext byte totals for each direction at each endpoint. The server records when its poll begins and returns before the first read attempt.
- **poll** additionally checks client socket readability with a zero-timeout poll before each TLS read attempt up to the first positive read. The client always attempts the read, regardless of the poll result. A reply can arrive after a negative poll and still be returned by that read. A positive poll need not mean a complete TLS record is available.

Only the Linux scratch binaries include the new instrumentation. The launcher passes two [sealed anonymous files](../tests/socket_trace.hpp) with fixed capacity for 960,000 commands. Each timed request has one writer on each endpoint. The client selects its slot by arrival order and the server computes the matching slot from lane and sequence. The recorder excludes registration, authentication, preload and SIZ probes. It retains no plaintext. It writes 152 bytes per operation on the client and 144 on the server, or 284,160,000 bytes combined for this minute in addition to the earlier traces. Account for the extra memory when comparing timings.

### Which costs can be added?

The [analyzer](../ci/endpoint_report.py) checks slot order, record sizes, every request and reply byte count, clock ordering, exact round-trip sums and every second's peak RTT and socket visit gap. Each endpoint can be inside TLS work while the other endpoint is already making progress. Adding the two endpoints' raw TLS durations would count some intervals twice.

For the nonoverlapping timeline, split the request at the earlier of the client's write return and the server's poll return. Split the reply at the earlier of the server's write return and the client's first positive read return. Keep both original call durations separately. The client's first positive read can be partial. The round trip ends when the client verifies the entire reply.

1. Before admission, charge client setup and write, time until the server's final poll starts, the rest of that poll through return, delay before the first server read, the interval through the final server read and time until admission. The poll might already be in progress when the client writes.
2. Charge admission through reply readiness to the server. This includes possible forwarding, owner queueing, execution and any storage work. It excludes the transfer back to the socket core.
3. After readiness, charge time until the first server write, the server write interval, time to the client's first plaintext, and the remaining time through reply verification. This includes waiting for a client visit if it hasn't checked for a response yet.

For each earlier exchange, intersect those intervals with the time later GETs on that connection spent waiting. Charge only time after each affected GET's scheduled arrival. Several reads can be waiting at once, so cumulative waiting may exceed the minute. The totals must agree with the independent [prior-reply analysis](../ci/blocked_queue.py) for the slowest 8,160 GETs, including its tie rule. The original p99 bin starts at 47,185,920 ns. A separate count uses that fixed threshold and tests whether waiting for prior replies accounts for at least 80% of each read's elapsed time.

Within each command, split admission through reply readiness at handoff, queue exit, data submission and publication boundaries. Keep any overwrite probe inside preparation. Split the return path at release, receipt and first write. The SET charges must also fit the [independently calculated bounds](maintenance-queue.md) for unknown server clock offsets. Use the [owner records](../ci/owner_watch.py) to intersect long phases across all four owners, keeping only continuous intersections of at least 5 ms. Sum each read's overlap from its due time through verification of the preceding reply.

This timing join requires a single monotonic clock. For remote hosts retain endpoint-local durations and the [clock-rate sensitivity checks](stall-chains.md#did-the-delay-precede-admission-or-follow-send-completion). A poll timestamp records observation of readiness, which can occur after packet arrival. The space between calls cannot be attributed entirely to the network.

## Reproduction

From the repository root, `python3 -B ci/endpoint_report.py --results docs/results/docker-socket-endpoints.jsonl` prints the tables. Run `python3 -B tests/endpoint_results.py` to check the summaries, including overlapping writes and adversarial timing changes.

To record fresh trials use the [local SPDK fixture](resident-reads.md#reproduction) with Linux, OpenSSL and the scratch targets. The example runs from the build directory with the source at `/src`. Use a new output directory for each run. Allow room for the original request and owner recordings as well as both endpoint files.

```sh
python3 -B /src/ci/maintenance_trial.py run1 --cache 2 --sockets tls
python3 -B /src/ci/maintenance_trial.py run2 --cache 2 --sockets poll
python3 -B /src/ci/maintenance_trial.py run3 --cache 2 --trace
python3 -B /src/ci/maintenance_trial.py run4 --cache 2
python3 -B /src/ci/maintenance_trial.py run5 --cache 5
python3 -B /src/ci/maintenance_trial.py run6 --cache 5 --trace
python3 -B /src/ci/maintenance_trial.py run7 --cache 5 --sockets poll
python3 -B /src/ci/maintenance_trial.py run8 --cache 5 --sockets tls
python3 -B /src/ci/endpoint_report.py --collect run1 run2 run3 run4 run5 run6 run7 run8 > endpoints.jsonl
python3 -B /src/ci/endpoint_report.py --results endpoints.jsonl
```
