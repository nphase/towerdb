# Measuring response delivery on the virtual SSD hosts

**Seven of eight response-only trials missed the 250 µs p99 target. All eight missed it for 8 KiB replies.** The response probe uses a test command that skips the database. The same two hosts also missed the goal on every mixed-workload minute, even with all data resident. On this pair, improving the SSD alone would leave a substantial latency problem.

In the [earlier cache comparison](resident-reads.md), all four full-cache minutes passed. This repeat used a new pair of VMs and a later build. The host pair, software and time of day can all affect the comparison. Treat the earlier result as evidence of feasibility. A 250 µs service guarantee still needs repeatable results.

## What ran

The [benchmark build](https://github.com/nphase/towerdb/commit/b13407a3d3b0ab2b16dafbcde3c631ab01947071) ran on December 23, 2026 on separate N2 standard VMs in us-central1-a. The server had 16 vCPUs and the client had eight. Both ran Ubuntu 24.04 with kernel 7.0.0-1022-gcp. Four native storage owners used SPDK 25.05 on disposable virtual Local SSD, 512 descriptor pages per owner and both durability barriers. The client used 20 persistent mutual TLS connections and two polling workers.

Each minute scheduled 960,000 commands over 58,000 mixed-width keys at 16,000 commands/s. Each had 816,000 GETs and 144,000 durable SETs, with expiry and cleaning enabled. The full-cache treatment allocated 128 MiB per owner, enough for the 512 MiB test log. Trials 1, 2, 5 and 6 recorded [client TCP counters and server socket activity](request-delivery.md), client polling gaps and storage callbacks. The other four kept the ordinary window counters. The second half reversed the order of each comparison.

Before each minute, the [response control](resident-reads.md#response-control) replayed the first ten seconds of GET slots, leaving SET slots idle. Each probe checks 136,000 full replies on the same authenticated sockets. The server constructs a reply without visiting a storage owner. The control still includes client scheduling, TLS, parsing, response construction and network delivery. It runs separately, so subtracting its p99 from GET p99 would give a misleading estimate of database time.

## Eight runs in order

All times are p99 in µs. **GET** starts at scheduled arrival and ends at verified reply. **RTT** starts at dispatch. **Probe** is the response-only control. Counts are from the [saved measurements](results/gce-delivery-cache.jsonl).

| Run | Cache MiB | Trace | GET | RTT | 8 KiB GET | Probe | 8 KiB probe | GETs ≥250 µs |
|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | 0 | yes | 673.8 | 616.4 | 710.7 | 265.7 | 276.5 | 782,891 |
| 2 | 512 | yes | 315.9 | 304.1 | 332.8 | 335.4 | 349.7 | 47,706 |
| 3 | 512 | no | 302.1 | 293.9 | 317.4 | 329.2 | 344.6 | 36,322 |
| 4 | 0 | no | 2,818.0 | 1,007.6 | 2,838.5 | 285.2 | 298.5 | 786,002 |
| 5 | 512 | yes | 293.4 | 285.7 | 313.9 | 292.9 | 313.3 | 31,349 |
| 6 | 0 | yes | 778.2 | 650.2 | 809.0 | 270.3 | 282.1 | 784,946 |
| 7 | 0 | no | 643.1 | 600.1 | 673.8 | 281.1 | 295.4 | 780,432 |
| 8 | 512 | no | 284.7 | 280.1 | 299.0 | 248.6 | 259.8 | 18,986 |

- **The cache helped in all four pairs.** Scheduled GET p99 fell by 53.1%, 89.3%, 62.3% and 55.7%. The uncached owners read 12,411,816 pages. The cached owners read zero pages after startup. They served 3,137,696 GETs from cache, and 126,304 completed without a read plan.
- **The remaining misses matter.** Of 3,264,000 GETs per treatment, 3,134,271 missed 250 µs uncached (96.03%) and 134,363 missed cached (4.12%). Only trial 8 had any passing one-second windows, with 21 of 60. Every minute missed the goal even when starting the timer at dispatch.
- **Backlog varied sharply.** Trial 4 accounts for 45.549 of the 60.119 cumulative seconds GETs spent waiting for earlier replies on the uncached connections. Across the full-cache minutes the total was 1.036 seconds. Trial 4 was untraced. The recordings cannot locate the first delayed operation in that outlier. The largest scheduled GET in the eight trials took 17.128 ms, so the [original 47 ms event](remote-ssd.md#what-caused-the-47-ms-tail) did not recur.
- **All eight restarts passed.** The server drained replies, was killed, and reopened after the guarded controller reset with cache disabled. The ledger matched 464,000 final values or expected expirations after 1,152,000 timed durable writes and zero refusals. This repeats one population and keeps the virtual SSD powered.

## On which side did long requests wait?

The four traced minutes matched 3,840,000 commands. For a round trip of at least 1 ms, assign a stage only if the [clock bounds](request-delivery.md#classifying-long-round-trips) prove that it consumed more than half the elapsed time. Each count covers two minutes. Each column measures a different interval on that request. Queueing behind prior replies on the same connection happens before this timer starts.

| Cache | Command | ≥1 ms | Write returned to readable poll | Poll to admission | Admission to ready | Ready to verified reply | Unresolved |
|---|---|---:|---:|---:|---:|---:|---:|
| Off | GET | 4,445 | 163 | 0 | 4,029 | 118 | 135 |
| Full | GET | 215 | 65 | 0 | 2 | 93 | 55 |
| Off | SET | 43,118 | 18 | 0 | 42,998 | 11 | 91 |
| Full | SET | 4,167 | 21 | 0 | 4,103 | 16 | 27 |

**For uncached GETs, the server interval dominated 90.6% of the long round trips.** That interval includes queueing, cross-core delivery and the read itself. For example, trial 6's longest GET round trip lasted 9.254 ms. The request spent 8.551 ms in the storage owner's queue and 502 µs in read I/O. The [recorded examples](results/gce-request-delivery.jsonl) keep the server stages separate.

With the entire log resident, the server interval dominated only 2 of the 215 long GET round trips. For 158, either the delay before the server observed input or the delay after the reply became ready dominated. These intervals include host execution, socket processing and network delivery. Neither measures wire time alone. The long-round-trip subset does not explain every miss at 250 µs.

### One retransmission on one connection

Only one of the 3,840,000 timed requests saw a client TCP counter increase. It was SET 316,034 in trial 1. The client started GET 316,030 on another connection about 250 µs earlier. Both connections belonged to the same client polling thread and the same server socket thread. Both requests went to storage owner 3. The server polls reporting readability returned about 8 µs apart.

| Trial 1 slot | Command | Connection | Client retransmissions | Write complete by | Write to poll ≥ | Round trip |
|---:|---|---:|---:|---:|---:|---:|
| 316,030 | GET | 10 | 0 | 6.8 µs | 4.652 ms | 5.003 ms |
| 316,034 | SET | 14 | 1 | 15.0 µs | 4.402 ms | 5.111 ms |

The counter identifies the socket and the interval. It cannot show which bytes were retransmitted, or whether a retransmission caused the delay. In trial 6, GET 283,979 spent at least 5.021 ms from write completion to poll return without a client counter increase. None of the timed GETs saw an increase. Retransmission of a server reply is outside this client measurement.

### How a 1.57 ms round trip became a 17.13 ms GET

The largest scheduled GET, trial 6 slot 944,721, spent **15.528 ms waiting for its predecessor** and another 29.368 µs before dispatch. The round trip took 1.571 ms, including 1.214 ms queued on the storage owner and 173 µs waiting for its read. These client durations include the effect of the diagnostic probes.

Follow that connection backwards until the prior reply finished before the next command became due. The chain starts at SET 944,401 and spans 17 exchanges. None recorded a client retransmission. The 16 preceding operations together spent 22.897 ms queued on storage owners. Some of that time elapsed before the final GET was due. The three largest waits on different owners were GET 944,581 (5.693 ms), GET 944,701 (4.495 ms) and SET 944,541 (4.452 ms). No single 17 ms device operation was needed to produce the delay.

[Replay the chain](../ci/request_delivery.py) with every scheduled arrival unchanged. For each operation, take the later of its due time and the previous revised completion. Add the observed extra dispatch delay and its round trip less a fixed fraction of its own server queue time, rounding the reduction down to whole nanoseconds. This uses equal clock rates for the replay and preserves other service times. The 5% uncertainty allowance applies to the earlier majority analysis.

| Queue time removed from every exchange | Final scheduled GET latency |
|---:|---:|
| 0% | 17.128 ms |
| 50% | 5.072 ms |
| 95% | 0.447 ms |

This sensitivity check does not predict a live speedup. Changing queue time could change batching, expiry work and storage demand. The example shows how shorter waits accumulated across several owners. It cannot establish which event triggered the seven bursts in the original 47 ms minute.

## Which work overlapped the queue?

**Later GETs ran during 4,037 of 4,105 uncached owner waits of at least 1 ms.** They were the only measured activity for just 8.62% of the combined wait. Cleaning or expiry overlapped 57.95%. The [four recordings](results/gce-queue-overlap.jsonl) include 41 uncached waits of at least 5 ms. Every one overlapped a later GET. In the cached runs all 374 waits of at least 1 ms overlapped later GETs, but those GETs never ran alone during a measured wait.

For each waiting command, start the clock at local admission or dequeue on the destination owner and stop it at issue. Use that owner's timeline only. A later command reaches the owner strictly after the waiting command, starts service before it and is active for part of the wait. No later SETs met that condition in the waits of at least 1 ms.

The [interval calculation](../ci/queue_overlap.py) partitions each wait using the time from issue to reply readiness for every overlapping command and the time from start to finish for each cleaning or expiry slice. Concurrent activity of the same type counts once per waiting request. Two different waiting requests can accumulate time simultaneously. The entries below are total milliseconds for all waits of at least 1 ms. They include both waiting GETs and waiting SETs.

| Active requests on the owner | Uncached, no maintenance | Uncached, maintenance | Cached, no maintenance | Cached, maintenance |
|---|---:|---:|---:|---:|
| Neither earlier nor later | 44.154 | 1,786.857 | 0.755 | 273.465 |
| Earlier or simultaneous only | 1,585.167 | 61.985 | 174.716 | 0.002 |
| Later only | 542.224 | 1,770.233 | 0.000 | 2.895 |
| Both | 473.243 | 25.891 | 1.649 | 0.000 |

For the 17-exchange chain above, the owners recorded 24.112 ms in queues, including the final GET's own wait. Later reads were active during 14.404 ms. They overlapped neither earlier requests nor maintenance for only 1.958 ms. The measurements establish concurrency. They do not identify the blocking dependency or quantify time that a scheduler could save. A period with no recorded activity could still include other reactor work.

## SET arrivals during cleaning

In [the same four traces](results/gce-delivery-cleaner.jsonl), roughly 22% of the 144,000 SETs per uncached minute reached an owner while it was already cleaning. The remainder of that first cleaner turn accounted for about 35% of all SET queue time. Pacing could change the distribution of waits even if the total amount of cleaning stayed constant.

| Run | Cache MiB | Owner time cleaning | GET queue p99 µs | SET queue p99 µs | SETs arriving during cleaning | Initial turn overlap s | All SET queue s |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0 | 21.95% | 237.5 | 973.6 | 31,968 | 8.318 | 23.298 |
| 2 | 512 | 10.10% | 1.1 | 347.5 | 14,209 | 1.435 | 2.398 |
| 5 | 512 | 10.76% | 1.0 | 562.5 | 15,438 | 1.833 | 3.407 |
| 6 | 0 | 21.89% | 243.4 | 1,040.7 | 32,155 | 8.386 | 23.999 |

The [calculation](../ci/duty_report.py) uses server timestamps only. On each owner, intersect completed cleaner intervals with the time from first admission to last reply across all owners. Divide the sum by four times that window. A SET arrives at local admission or at dequeue on its destination owner. Count it if the cleaner has started and has yet to finish. Stop charging the SET at the earlier of its issue time and the end of that turn. Later cleaner turns and expiry are excluded. This measure includes any concurrent foreground work. It differs from [the queue partition](#which-work-overlapped-the-queue), which classifies every part of a wait.

Queue percentiles use exact nearest ranks over all commands of each type, including immediate issues. The [tests](../tests/duty_results.py) check queue sums and recording hashes against the interval report and compare the calculation with direct counting on 64 small timelines.

## Decision

Keep the durable barriers and the native SPDK reactor. For the uncached path, compare maintenance scheduling at fixed queue depth, read load and free-space reserve before limiting new reads. Preserve cleaning progress and check expiry decisions and the recovery ledger in each arm. For the delivery path, compare closer host placement with the same response probe and 8 KiB workload. The broad delivery interval includes TLS and scheduling. These measurements leave the [Seastar and networking decisions](../TODO.md#reactor-and-networking) open.

## Reproduction

Use the [two-host cache procedure](resident-reads.md) and the guarded reset after every process loss. Add `--request-gaps "$CLIENT_GAPS" --request-tcp` to the client and `--publications --request-sockets` to the traced server cases only. Retain the complete schedule. With the archived data, run the following from the repository root.

```sh
python3 -B ci/maintenance_report.py --cache "$SERVER" > intervals.jsonl
python3 -B ci/cache_report.py intervals.jsonl
python3 -B ci/duty_report.py intervals.jsonl --recordings "$SERVER" > cleaner.jsonl
for arm in 0:1 128:1 128:2 0:2; do
    name="cycle-nativeinlinecache${arm%:*}trace-16000-mtls-58000-packed-${arm#*:}"
    python3 -B ci/request_delivery.py "$SERVER/$name" "$CLIENT_GAPS/$name.tcp" --queue
done > delivery.jsonl
python3 -B ci/queue_overlap.py "$SERVER" intervals.jsonl delivery.jsonl > overlap.jsonl
```

[The tests](../tests/request_tcp_results.py) match the four delivery reports to the client and server recording digests and the independently counted round trips of at least 1 ms. [The full schedule test](../tests/cycle_results.py) validates all eight workload and recovery summaries. The raw recordings stay outside the repository.
