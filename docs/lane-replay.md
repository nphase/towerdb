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
