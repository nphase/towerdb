# How earlier exchanges affect the GET tail

**A long SET can hold up dozens of later GETs on a client connection.** Shortening that SET helps subsequent requests, even if the server does exactly the same work on each GET. On the [original virtual SSD workload](remote-ssd.md#what-caused-the-47-ms-tail) the first p99 measurement was 47.25 ms. We have window totals for that minute. We cannot replay its initiating requests. The following calculations use later minutes where both the client and the server recorded every command.

## What changes in the replay

Each of 20 persistent connections receives a slot every 1.25 ms. The next request waits for the previous reply to be verified. For each exchange, compute the time from the later of scheduled arrival or previous completion to actual dispatch. Retain that remainder, including time spent preparing the request or waiting to run on the client. Replay the original per-connection order from an empty queue.

```text
other dispatch = recorded send − max(arrival, previous recorded finish)
replayed send = max(arrival, previous replayed finish) + other dispatch
replayed finish = replayed send + recorded round trip − selected duration
replayed GET latency = replayed finish − arrival
```

The [analyzer](../ci/lane_replay.py) checks both recording hashes, matches each request to its owner by connection and sequence, and rejects a server interval longer than its client round trip. With no change every completion time must match. GET p99, p99.9, maximum, cumulative latency, total time behind earlier requests and exact misses must agree with the client. A [regression test](../tests/lane_replay_results.py) inserts a 50 ms SET, walks the queue through its last delayed read and checks a freshly idle connection.

Each table reports scheduled GET p99 in microseconds. The columns change one assumption at a time unless stated otherwise.

- **Cap descriptor** limits each SET's descriptor stage to 250 µs. This includes time through the callback. Both flush durations remain.
- **Instant SET** removes the entire round trip for every SET. This deliberately extreme bound leaves GET service and dispatch overhead intact.
- **No GET I/O** removes the submitted read through its callback. Overwrite probes, cleaning and expiry keep their original timings.
- **No queue** removes time waiting on the owning core before issue. **No handoff** removes measured transfers between the connection core and the owner. Both apply to GETs and SETs. The last two columns combine those changes, then remove GET I/O too.

Only the connection backlog is recomputed. The model freezes owner contention, polling gaps, TTL outcomes, I/O overlap and unrelated client pauses. An actual change to one of these systems can also change the others. In particular, rendering a SET instantaneous does not remove its measured effects on GETs already waiting on the same owner. The [per-GET analysis](read-path-budget.md) answers a different question by holding all other exchanges fixed.

## Original layout

The two [write traces](results/gce-commands-lanes.jsonl) used two descriptor locations per owner. The isolated cap reduces p99 by about 305 µs. Even a free SET round trip leaves 645–652 µs. Avoiding the owner queue has a larger effect in this calculation.

| Trace | Observed | Cap descriptor | Instant SET | No GET I/O | No queue | No handoff | No queue or handoff | Also no GET I/O |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| write 1 | 1,845.2 | 1,540.1 | 645.1 | 1,646.6 | 577.5 | 1,798.1 | 500.7 | 315.9 |
| write 2 | 1,843.2 | 1,538.0 | 652.3 | 1,644.5 | 577.5 | 1,796.1 | 502.8 | 315.4 |

## Descriptor placement

The [rotation traces](results/gce-rotation-lanes.jsonl) cover two matched pairs. The two-page cases still benefit from shorter descriptor stages. The 512-page cases see no visible p99 change from the cap. On those runs removing GET I/O leaves 615–630 µs. Removing queue, handoff and read time together leaves 317–323 µs. The [measured comparison](descriptor-rotation.md) changed the actual device access pattern and reduced the cost of the owner queue as well as the publication delay.

| Trace | Observed | Cap descriptor | Instant SET | No GET I/O | No queue | No handoff | No queue or handoff | Also no GET I/O |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| rotate2 1 | 1,521.7 | 1,353.7 | 774.1 | 1,308.7 | 658.4 | 1,488.9 | 608.3 | 361.5 |
| rotate512 1 | 800.8 | 800.8 | 706.6 | 615.4 | 579.6 | 781.3 | 546.8 | 317.4 |
| rotate512 2 | 816.1 | 816.1 | 714.8 | 629.8 | 584.7 | 796.7 | 550.9 | 323.1 |
| rotate2 2 | 1,546.2 | 1,368.1 | 767.0 | 1,331.2 | 659.5 | 1,513.5 | 610.3 | 361.0 |

## Cached and uncached reads

The [cache trials](results/gce-cache-lanes.jsonl) show a limit of holding independent timings fixed. Taking out GET I/O while preserving the original queue, SET costs and polling intervals leaves 564–593 µs p99. Even removing queue, handoff and GET I/O together leaves 266–272 µs. The [measured resident runs](resident-reads.md) did better. All data was in cache, including sources for overwrite checks, cleaning and expiry. The server spent less time handling replies and waiting for cross-core transfers. Keeping the original timings would miss those effects.

| Trace | Observed | Cap descriptor | Instant SET | No GET I/O | No queue | No handoff | No queue or handoff | Also no GET I/O |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| cache0 1 | 775.2 | 775.2 | 682.0 | 592.9 | 542.7 | 756.7 | 502.8 | 272.4 |
| cache128 1 | 235.8 | 235.8 | 235.8 | 235.8 | 235.3 | 230.4 | 229.9 | 229.9 |
| cache128 2 | 227.1 | 227.1 | 227.1 | 227.1 | 226.6 | 222.0 | 221.7 | 221.7 |
| cache0 2 | 743.4 | 743.4 | 669.7 | 564.2 | 535.6 | 728.1 | 497.7 | 266.2 |

## Which wait matters more on the virtual SSD?

**The answer changed with descriptor placement.** In all eight uncached two-page traces, removing SET owner waits reduced scheduled GET p99 by 39.7–43.1%. Removing the SET publication interval alone reduced it by 20.3–26.3%. In all four uncached [512-page traces](descriptor-rotation.md), GET queue time mattered more. Removing it reduced p99 by 15.4–17.8%, compared with 9.9–12.4% for removing SET queues.

With both owner waits removed, **8,924,871 of 9,792,000 uncached GETs still missed 250 µs**. Per-minute p99 remained between 535.6 and 659.5 µs. The two fully cached traces already met the aggregate goal. The `cache128` label means 128 MiB per owner, [512 MiB total](resident-reads.md). Read service on cache misses remains a separate problem even when reducing write delays helps the worst queues.

We used [all fourteen two-host SSD minutes](results/gce-ssd-priority.jsonl), including the earlier [maintenance tests](maintenance-queue.md#ssd-comparison). Each has 960,000 exchanges on 20 ordered connections. **No SET queue** removes only time from local admission or remote inbox removal to issue. **Half SET queue** removes half of each such interval rounded down. **No SET publication** removes the interval from submission through reply readiness, including both flushes. It retains any earlier overwrite probe and time waiting for the owner. **Neither SET stage** removes both intervals. **No GET queue** removes only the reads' owner waits. **Neither queue** removes the owner wait for both operations, retaining SET publication.

Each replay recomputes when a connection becomes free. All unrelated durations stay fixed, including time from the later of scheduled arrival or prior completion to actual client dispatch. The calculations use elapsed intervals on each host separately. They do not require a shared clock origin. Results are scheduled GET p99 in microseconds, rounded to the client histogram bin.

| Remote minute | Measured | Half SET queue | No SET queue | No SET publication | Neither SET stage | No GET queue | Neither queue |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| maint 1 | 1,808.4 | 1,226.8 | 1,071.1 | 1,361.9 | 640.0 | 1,667.1 | 568.3 |
| maintpace 1 | 1,806.3 | 1,214.5 | 1,040.4 | 1,349.6 | 614.4 | 1,685.5 | 571.4 |
| maintpace 2 | 1,828.9 | 1,224.7 | 1,040.4 | 1,347.6 | 619.5 | 1,710.1 | 604.2 |
| maint 2 | 1,794.0 | 1,216.5 | 1,060.9 | 1,347.6 | 635.9 | 1,642.5 | 561.2 |
| write 1 | 1,845.2 | 1,257.5 | 1,093.6 | 1,384.4 | 647.2 | 1,681.4 | 577.5 |
| write 2 | 1,843.2 | 1,261.6 | 1,097.7 | 1,386.5 | 654.3 | 1,693.7 | 577.5 |
| rotate2 1 | 1,521.7 | 1,101.8 | 917.5 | 1,212.4 | 775.2 | 1,349.6 | 658.4 |
| rotate512 1 | 800.8 | 713.7 | 707.6 | 748.5 | 707.6 | 674.8 | 579.6 |
| rotate512 2 | 816.1 | 722.9 | 714.8 | 757.8 | 714.8 | 690.2 | 584.7 |
| rotate2 2 | 1,546.2 | 1,116.2 | 918.5 | 1,222.7 | 769.0 | 1,392.6 | 659.5 |
| cache0 1 | 775.2 | 688.1 | 682.0 | 719.9 | 682.0 | 636.9 | 542.7 |
| cache128 1 | 235.8 | 235.8 | 235.8 | 235.8 | 235.8 | 235.3 | 235.3 |
| cache128 2 | 227.1 | 227.1 | 227.1 | 227.1 | 227.1 | 226.6 | 226.6 |
| cache0 2 | 743.4 | 673.8 | 669.7 | 699.4 | 669.7 | 613.4 | 535.6 |

| Remote minute | Measured | No foreground overlap | No cleaning overlap | No expiry overlap | No SET queue |
| --- | ---: | ---: | ---: | ---: | ---: |
| maint 1 | 1,808.4 | 1,278.0 | 1,435.6 | 1,792.0 | 1,071.1 |
| maintpace 1 | 1,806.3 | 1,265.7 | 1,413.1 | 1,790.0 | 1,040.4 |
| maintpace 2 | 1,828.9 | 1,267.7 | 1,441.8 | 1,812.5 | 1,040.4 |
| maint 2 | 1,794.0 | 1,269.8 | 1,417.2 | 1,777.7 | 1,060.9 |
| write 1 | 1,845.2 | 1,304.6 | 1,458.2 | 1,826.8 | 1,093.6 |
| write 2 | 1,843.2 | 1,304.6 | 1,460.2 | 1,826.8 | 1,097.7 |
| rotate2 1 | 1,521.7 | 1,073.2 | 1,222.7 | 1,505.3 | 917.5 |
| rotate512 1 | 800.8 | 711.7 | 731.1 | 797.7 | 707.6 |
| rotate512 2 | 816.1 | 719.9 | 739.3 | 813.1 | 714.8 |
| rotate2 2 | 1,546.2 | 1,085.4 | 1,241.1 | 1,531.9 | 918.5 |
| cache0 1 | 775.2 | 686.1 | 702.5 | 773.1 | 682.0 |
| cache128 1 | 235.8 | 235.8 | 235.8 | 235.8 | 235.8 |
| cache128 2 | 227.1 | 227.1 | 227.1 | 227.1 | 227.1 |
| cache0 2 | 743.4 | 671.7 | 686.1 | 742.4 | 669.7 |

The second table shortens SET owner waits only. Merge intervals when another foreground operation was active on that owner, then count cleaning and expiry only outside that union. Leave unclassified time in place. Each column removes one category across the whole run. On the two-page layout, removing foreground overlap lowered p99 by 29.2–30.7%, cleaning by 19.7–21.8% and expiry by 0.9–1.1%. These effects do not add. Each intervention changes which GET occupies the p99 rank. Overlap alone cannot tell us whether the waiting SET could safely have run earlier.

The [checker](../ci/ssd_priority.py) verifies the client, request and owner recording hashes, per-stage totals against the earlier queue accounting, per-request routing and order, the unmodified schedule, and the monotonicity of nested reductions. A change to SETs alone must preserve the sum of GET durations after waiting for earlier replies. In ten minutes the two common scenarios must also reproduce the earlier replay above. The [local priority comparison](yield-reclaim.md#recorded-minutes-with-completed-checkpoints) has a different request rate, payload distribution and storage path. None of these later recordings identify the first event in the seven [original bursts](remote-ssd.md#what-caused-the-47-ms-tail).

To check the published aggregates, run `python3 -B ci/ssd_priority.py --results docs/results/gce-ssd-priority.jsonl`. To regenerate them, use the four private capture directories with a `client`, `requests.bin` and `observers.bin` for each case.

```sh
set -eu
out=$(mktemp)
for suite in maintenance commands rotation cache
do
  python3 -B ci/ssd_priority.py --collect "$suite" --raw "$captures/$suite" >> "$out"
done
python3 -B ci/ssd_priority.py --results "$out"
```

## Reproduction

Use the original per-request recordings on a private machine. Each trial directory must contain the files `client` and `requests.bin` with the digests in the corresponding trace summary. The small JSONL results in the repository support checking the totals and regenerating the tables without the raw recordings.

```sh
python3 -B ci/lane_replay.py commands --collect /path/to/command-recordings > commands.jsonl
python3 -B ci/lane_replay.py rotation --collect /path/to/rotation-recordings > rotation.jsonl
python3 -B ci/lane_replay.py cache --collect /path/to/cache-recordings > cache.jsonl
python3 -B ci/lane_replay.py cache --results docs/results/gce-cache-lanes.jsonl
python3 -B ci/lane_replay.py commands --results docs/results/gce-commands-lanes.jsonl
python3 -B ci/lane_replay.py rotation --results docs/results/gce-rotation-lanes.jsonl
```
