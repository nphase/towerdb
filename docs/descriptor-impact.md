# How one slow descriptor reached twelve connections

In two recorded virtual SSD minutes, **a single write on one owner overlapped the first commands in queues on 12 of 20 connections**. In the first minute it was a foreground SET descriptor. In the second it was a cleaner descriptor. Both writes lasted less than 3 ms. Neither had a gap between completion checks as large as 19 µs.

These are [later recordings](ssd-commands.md), with client and server timings for every request. The [original 47 ms minute](remote-ssd.md#what-caused-the-47-ms-tail) lacked callback timings. We can show how such delays spread and quantify their effect in the later recordings. The two examples cannot identify the original trigger or separate the virtual controller, host scheduling and physical media.

## The two largest groups

- **Run 5.** Owner 3 took 2.812215 ms to write the descriptor for a publication that included SET 309,614. Its longest gap between checks was 15.761 µs. On connection 14 the following GET 309,634 waited 2.043534 ms for an earlier reply. Eleven other queue starters waited on this same owner during the delayed write. Those twelve queues accumulated 14.027 ms of prior-reply waits across their GETs.
- **Run 6.** A cleanup descriptor on owner 3 took 2.736282 ms. Its longest gap between checks was 18.992 µs. Twelve queue starters overlapped it, including slot 898,998 on connection 18. GET 899,018 waited for 2.473172 ms. The twelve queues accumulated 19.173 ms of GET waiting.

In replay, shortening just the overlapping portions beyond 250 µs on those starters recovered 13.493 and 16.098 ms of waiting respectively. These totals add the waits of concurrent clients. They can exceed the duration of a device command. Overlap alone cannot prove that the client would have made progress sooner. A different schedule could change the order and cost of other work.

## What was measured

[Ten recordings](results/gce-descriptor-impact.jsonl) cover 9.6 million scheduled commands with both durable barriers. The numbers follow the [first exchange analysis](queue-origins.md#storage-writes-during-the-first-exchange). Runs 5–6 timed [individual writes](ssd-commands.md). Runs 7–10 used [two, 512, 512 and two descriptor pages](descriptor-rotation.md) in that order. Runs 11–14 used the [512-page layout](resident-reads.md), with a full cache in 12 and 13 only. Each minute served 816,000 GETs and 144,000 SETs.

A late descriptor is a command that took at least 250 µs from submission to its completion callback. Match it to a foreground group or a cleaning or expiry publication on the same owner. Keep its first 250 µs. For each request, measure the remaining overlap in two disjoint intervals.

1. For the owner queue, measure only the time from local entry or remote dequeue to issue. Earlier publications can overlap this interval. Waiting to cross cores stays unchanged.
2. For a SET's own group, measure from the recorded first flush boundary through the descriptor callback. Shared SETs may have the same callback. The device count includes it once. Both flush durations, probes, data writes and completion processing after the callback stay unchanged.

Subtract these intervals from the matching round trips, then [replay each connection](lane-replay.md#what-changes-in-the-replay) from its first command. Keep the original arrival schedule, order and other dispatch costs. Each server nanosecond is treated as one client nanosecond. No absolute clocks are subtracted across machines. The replay holds all other costs fixed even where queueing overlaps useful work. This is a sensitivity test. It does not impose a timeout, skip a commit or change the server.

The first table reports scheduled GET p99 in microseconds. **Own** concerns the SET's own descriptor. **Prior SET**, **Cleanup** and **Expiry** cover the named earlier writes during queueing. **Queue** combines those three. **SET only** applies all reductions to SET requests and leaves GET service intact. **First** uses only the first qualifying interval in each request. **Frequent** includes only writes whose longest gap between checks was under 50 µs. **All** includes every qualifying overlap. The columns are separate replays.

The second table counts each delayed descriptor once across the measured request interval, including partial seconds at both ends. Earlier command summaries restrict counts to whole seconds. A queue starts when a connection has no prior reply outstanding at its due time and ends when it catches up. Count a connection toward a descriptor only when that write supplied the first excess interval on the queue starter and a later GET waited. **First per queue** shortens just that starter's first qualifying interval. A saving cannot exceed the smallest backlog since then, including at intervening SETs. **All saved** is the reduction in GET waiting under the last column of the first table.

| Run | Observed | Own | Prior SET | Cleanup | Expiry | Queue | SET only | First | Frequent | All |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5 | 1,845.2 | 1,540.1 | 1,546.2 | 1,505.3 | 1,830.9 | 1,058.8 | 774.1 | 696.3 | 683.0 | 677.9 |
| 6 | 1,843.2 | 1,538.0 | 1,538.0 | 1,505.3 | 1,833.0 | 1,067.0 | 789.5 | 711.7 | 691.2 | 687.1 |
| 7 | 1,521.7 | 1,353.7 | 1,386.5 | 1,323.0 | 1,509.4 | 1,177.6 | 1,035.3 | 1,056.8 | 1,006.6 | 1,003.5 |
| 8 | 800.8 | 800.8 | 800.8 | 799.7 | 800.8 | 799.7 | 799.7 | 799.7 | 799.7 | 799.7 |
| 9 | 816.1 | 816.1 | 816.1 | 816.1 | 816.1 | 816.1 | 815.1 | 815.1 | 815.1 | 815.1 |
| 10 | 1,546.2 | 1,368.1 | 1,380.4 | 1,343.5 | 1,536.0 | 1,167.4 | 1,002.5 | 1,028.1 | 973.8 | 970.8 |
| 11 | 775.2 | 775.2 | 775.2 | 775.2 | 775.2 | 775.2 | 775.2 | 775.2 | 775.2 | 775.2 |
| 12 | 235.8 | 235.8 | 235.8 | 235.8 | 235.8 | 235.8 | 235.8 | 235.8 | 235.8 | 235.8 |
| 13 | 227.1 | 227.1 | 227.1 | 227.1 | 227.1 | 227.1 | 227.1 | 227.1 | 227.1 | 227.1 |
| 14 | 743.4 | 743.4 | 743.4 | 743.4 | 743.4 | 743.4 | 743.4 | 743.4 | 743.4 | 743.4 |

| Run | Late writes | ≥2 connections | Most connections | GET wait s | First per queue saved s | All saved s | GETs still late |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 5 | 6,781 | 3,971 | 12 | 30.5867 | 26.0945 | 27.5878 | 708,053 |
| 6 | 6,817 | 3,954 | 12 | 30.4770 | 25.8245 | 27.3987 | 727,880 |
| 7 | 6,748 | 2,876 | 10 | 23.5532 | 13.2425 | 14.9715 | 785,407 |
| 8 | 37 | 6 | 4 | 4.6200 | 0.0088 | 0.0090 | 785,273 |
| 9 | 27 | 4 | 3 | 4.9448 | 0.0025 | 0.0025 | 785,438 |
| 10 | 6,985 | 3,048 | 10 | 24.4757 | 14.4323 | 16.3624 | 784,263 |
| 11 | 3 | 0 | 0 | 4.5008 | 0.0000 | 0.0000 | 776,450 |
| 12 | 9 | 0 | 0 | 0.0294 | 0.0000 | 0.0000 | 2,923 |
| 13 | 12 | 0 | 1 | 0.0204 | 0.0000 | 0.0000 | 1,599 |
| 14 | 2 | 0 | 1 | 3.8593 | 0.0003 | 0.0003 | 777,658 |

## Decision

In runs 5 and 6, limiting only a SET's own descriptor reduced GET p99 by 16.5–16.6%. Limiting earlier writes in the owner queue reduced it by 42.1–42.6%. Limiting just the first matching interval per queue recovered **84.7–85.3% of cumulative GET waiting**. In runs 7 and 10 this last figure was 56.2–59.0%. The first qualifying descriptor can affect several connections even with frequent polling.

In the matched pairs, the recorded 512-page p99 of 801 and 816 µs was lower than the two-page replay at 1,004 and 971 µs. Rotation also changes shorter command durations and subsequent contention. The measured improvement exceeds what the excess intervals alone accounted for. Keep both layouts in physical qualification. The rotated layout still needs power-cut validation. Across all eight uncached traces, **6,130,422 of 6,528,000 GETs (93.9%) still missed 250 µs** in the full replay. Reducing the [uncached read and response time](read-path-budget.md) remains necessary.

[A check for simultaneous read progress](descriptor-progress.md) uses the same ten recordings. In 2,545 groups a GET completed storage I/O while all four descriptor writes were pending. Queues associated with these four-owner episodes varied considerably across runs.

## Capture the first slow write

Use [`--trace-progress`](server.md#measuring-long-stalls) on a diagnostic native or Seastar server. Redirect stdout to a file, stop cleanly, then run `python3 -B tools/write_progress.py server.log --owners 4` with the actual number of owners. The [reader](../tools/write_progress.py) reports the earliest delayed data write and descriptor by submission time within the retained completion buckets, including completion checks and the longest gap. It checks the totals against the original progress rows. The [extra read counters](descriptor-progress.md#live-diagnostics) distinguish intervals with completions from intervals with only polling. The compact counters do not identify the client queues, record individual keys or persist across a kill. The analysis above uses the detailed private traces.

In [six socket tests](results/docker-write-progress.jsonl) the new recorder classified 768 writes on an isolated SPDK RAM target. It detected all 192 data writes and 192 descriptor writes with an injected 2 ms delay. Three data writes also crossed the threshold without injected delay. All 192 values matched after reopening. The single-shard tests switched between native and Seastar on reopen. These check the recorder and clean restart only.

## Reproduce

Run the following checks on the published results. Each witness row in the JSON holds the queue's first slot, peak waiting GET slot, wait, matching excess, role, saving at the peak, total GET wait and total saved in that queue. All durations in the JSON are nanoseconds. Descriptor times are relative to the first whole server second.

```sh
python3 -B ci/descriptor_impact.py --results docs/results/gce-descriptor-impact.jsonl
python3 -B tests/descriptor_impact_results.py
python3 -B tests/write_progress_results.py
```

With the [raw recording folders](queue-origins.md#reproduce) for runs 5 through 14, use `python3 -B ci/descriptor_impact.py --collect "$TRACE_ROOT"`. Numbered folders link to the original case names. The collector verifies both request logs, the owner recording and all previously published whole-second descriptor intervals, then reconciles the unchanged schedule with the client counters.

To repeat the socket tests, build the [allocator image](allocator.md#reproduce) and use a Linux guest with CPUs 0–11 available. No host storage device is attached.

```sh
out=$(mktemp -d)
docker run --rm --network none --shm-size=1g -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash /src/ci/stall.sh runtime-writes
python3 -B tools/write_progress.py "$out/writes-four-2000/server" --owners 4
```
