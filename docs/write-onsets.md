# When did the slow writes start?

**A repeating pattern explains where most storage bursts began in six probes, but it does a poor job of identifying the longest queues.** At the start of 531 of 551 bursts, all four owners were within four pages of a 1 MiB boundary in the longer write sequence. In 455 cases, all four had just completed the second page past a boundary. Only **two of seven** bursts reaching the original 47.186 ms threshold started near a boundary.

We checked whether this pattern could also have occurred during the [last burst of the original SSD run](ssd-staging.md). **If the surviving records are in their original append positions, all four owners could not have been near those boundaries together between 57.074 and 58.742 seconds.** This includes the backlog of at least 157 reads overdue by 250 µs at 57.752 seconds. The record positions come from a failed recovery. This result is conditional.

The evidence supports keeping the [rotated layout](rotated-set.md) available for testing. It does not justify a special scheduling rule at every 1 MiB boundary. A delay on one or two owners, an earlier disturbance, or a pause outside storage could still have built the queue.

## Virtual SSD probes

The [isolated probe](write-order.md) sent one pair per millisecond per owner, staggered by 250 µs. A pair writes a page, flushes, writes another page and flushes again. In six trials one position alternated between two pages and the other advanced one 4 KiB page at a time through 8,192 addresses. Each 256-page advance therefore corresponds both to 1 MiB and to **256 ms of scheduled arrivals**. The probe fixes the period, so elapsed time, sequence number and address are confounded. The pattern could also reflect a regular number of operations.

The [analyzer](../ci/write_onsets.py) combines writes taking at least 250 µs across all owners on one clock. It starts another burst when more than 20 ms separate the previous interval's latest completion from the next slow submission. It keeps groups of at least 16 slow writes with all four owners represented. A burst can include smaller gaps and need not be continuously busy. At its first slow submission, count completed writes in the 8,192-page sequence separately on each owner. Take each count modulo 256 to locate the next address. The near column requires all four offsets to be within four pages of zero, including from below.

| Trial | Write positions, pages | Bursts | Near | Exactly two on every owner | Reached 47.186 ms | Reached it and near |
|---|---|---:|---:|---:|---:|---:|
| 1 | 8192 / 2 | 99 | 97 | 78 | 1 | 1 |
| 2 | 2 / 8192 | 88 | 84 | 76 | 1 | 0 |
| 7 | 8192 / 2, separated | 93 | 92 | 76 | 0 | 0 |
| 10 | 8192 / 2, separated | 96 | 93 | 83 | 0 | 0 |
| 15 | 2 / 8192 | 95 | 93 | 82 | 1 | 0 |
| 16 | 8192 / 2 | 80 | 72 | 60 | 4 | 1 |
| Total | | 551 | 531 | 455 | 7 | 2 |

The separated runs place the two repeatedly written pages 16 MiB apart. The second pass swaps the two physical regions and reverses the order of experiments. No group met the burst definition in either 8192 / 512 run or either 8192 / 8192 run. The two 2 / 2 runs had 22 groups each, including [long queues without any advancing sequence](write-bursts.md).

### The seven longest cases in these six probes

For each group take the largest time from that pair's due time to a slow write's callback. This includes any inherited backlog. It can end before the pair's final flush. The last column times just the submission through callback of the write at that peak. The threshold is the lower edge of the earlier GET p99 bin, used for scale. These seven storage groups and the seven original client bursts are separate observations.

| Trial | Start s | Burst span ms | Slow writes | Four offsets | Peak ms | Write at peak ms |
|---|---:|---:|---:|---|---:|---:|
| 1 | 3.585 | 128.550 | 212 | 1, 1, 1, 1 | 48.108 | 3.424 |
| 2 | 29.907 | 98.705 | 166 | 212, 211, 211, 211 | 49.186 | 1.378 |
| 15 | 28.631 | 5099.873 | 5177 | 216, 215, 215, 215 | 3779.558 | 1.242 |
| 16 | 1.530 | 2683.502 | 2948 | 250, 250, 250, 250 | 59.981 | 3.880 |
| 16 | 4.512 | 555.519 | 791 | 160, 160, 160, 159 | 63.599 | 4.223 |
| 16 | 5.091 | 189.178 | 369 | 227, 227, 226, 226 | 60.826 | 3.234 |
| 16 | 13.314 | 130.424 | 212 | 2, 2, 2, 2 | 48.232 | 3.553 |

The 20 ms gap and boundary widths were selected while exploring the recordings. Grouping matters. A longer gap can merge separate episodes and move the reported start much earlier. Across all four gap choices at least 94% of groups started near the boundary. Some long queues began elsewhere under every choice.

| Gap ms | Bursts | Near | Exactly two | Reached 47.186 ms | Reached it and near |
|---:|---:|---:|---:|---:|---:|
| 5 | 579 | 545 | 464 | 10 | 4 |
| 10 | 565 | 539 | 461 | 10 | 2 |
| 20 | 551 | 531 | 455 | 7 | 2 |
| 40 | 544 | 524 | 450 | 5 | 3 |

## Test against the original database run

The [archived records](results/gce-pcie-staging.json) include all 4,800 SETs due between seconds 57 and 59. Use the actual page range occupied by each record, including the checksum. On each owner order them from the recorded head around the circular log. Continue numbering pages by adding 32,768 at wrap, preserving alignment. Treat the next address after completed data writes as the owner's position. Data for maintenance may occupy the gaps between foreground records.

The calculation assumes that the records still occupy their original positions, that each owner completes appends in physical order and that a completed write includes the whole record extent. It allows records to share a page. It uses client ordering and measured GET ceilings only, with no server clock conversion.

1. A SET cannot complete before its due time. It must complete by the reply to the following GET on the same connection. Bound that reply by the GET's scheduled time plus the maximum GET latency in that scheduled second.
2. A completed SET requires all its predecessors on both the owner and the connection. Propagate those requirements transitively. Move the earliest possible completion forward and the latest possible completion backward along the same edges.
3. For each candidate boundary on an owner, every record starting before the lower edge must be complete. Any record with a final page on or beyond the upper edge must still be incomplete. Reject contradictory prefixes and intersect the time bounds across owners. Keep the whole interval if the evidence leaves it possible. A surviving interval does not establish that the combination occurred.

The common range strictly between a first and last observed append on every owner is 57.073010484–58.997312499 s. With a tolerance of four or eight pages, there is just one possible combination of boundaries. They are pages 16,128, 7,424, 18,176 and 3,584 in owner order after undoing the wrap. Its outer time bounds are **58.742500000–58.788250258 s**, well after the four writes known to have been delayed by at least 47 ms. Even allowing 32 pages on either side leaves no combination at 57.752 s. These bounds cannot exclude a delay on a subset of owners, a different alignment or an earlier trigger. Records from the first six bursts are unavailable.

## Reproduce

The [saved onset rows](results/gce-write-onsets.jsonl) include the first and peak commands as start, end, owner, pair index and stage, then the group end, slow-write counts and completed advancing writes by owner. Times are nanoseconds from probe start. A stage of 0 or 2 identifies the first or second write. The checker reconciles them with the [source summaries](results/gce-write-order.jsonl). Recollecting the groups and alternative gap counts requires the private raw probes. The collector reruns the original schedule, address, digest and callback checks.

```sh
python3 -B ci/write_onsets.py --results docs/results/gce-write-onsets.jsonl
python3 -B tests/write_onsets.py
python3 -B ci/write_onsets.py --collect "$PROBE_DIRECTORY" > onsets.jsonl
cmp onsets.jsonl docs/results/gce-write-onsets.jsonl
```

The [test](../tests/write_onsets.py) compares the interval calculation with direct enumeration of all completed subsets on 300 small schedules. It also checks the actual four-page result by walking cuts between adjacent records, tracking completed requests and immediate connection predecessors independently. The next controlled comparison should change the per-owner arrival rate and shift the starting addresses separately, while retaining both barriers and recording all completions. That would separate alignment from elapsed time and operation count.
