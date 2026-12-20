# When one SET waits for several descriptor writes

**A SET overlapping two or more slow descriptor writes started the queue for 71 of the 97 GETs that waited at least 5 ms.** On the same four two-page runs, just 7,166 of 139,846 GETs with any prior wait were in this category. That is 73.2% of the longest waits versus 5.1% of all waits.

These are ten later virtual SSD recordings with per-command timing. None reached the [original 47.25 ms GET p99](ssd-waits.md). The original capture tells us how queues amplified delays. It lacks the timestamps needed to identify the first slow command in each burst. **A wait here ends when the connection is free** and excludes the GET’s own dispatch and round trip.

[Removing the worker handoffs](reply-gaps.md#replaying-the-cloud-waits) ahead of the same 97 GETs saved just 1.673 ms of their combined 547.777 ms wait. That isolates the post-to-dequeue interval from later waiting on the storage owner.

## Following SET 37,143

In run 6, the longest GET of the minute took 8.323869 ms. GET 37,163 waited **7.989137 ms** for SET 37,143 on the same connection, then took 14.501 µs to dispatch and 321.231 µs for the round trip. The SET took 9.234960 ms from dispatch through verification. It spent 5.876114 ms waiting to issue on owner 0. Its own descriptor stage added 2.702318 ms.

A descriptor makes a new log position visible on restart. The owner writes one when publishing a SET group, moving live records for cleaning or expiring a key. The server trace shows three such writes in sequence. Times below are relative to the SET’s arrival on its owner. Use only the interval **after** the first 250 µs of each write that overlaps either the owner queue or the SET’s own descriptor stage.

| Descriptor | Submitted ms | Callback ms | Longest gap between checks µs | Overlap beyond 250 µs, ms |
|---|---:|---:|---:|---:|
| Cleaning already in progress | −2.419147 | 0.401075 | 19.430 | 0.401075 |
| Earlier SET group | 2.773745 | 5.364322 | 17.354 | 2.340577 |
| Selected SET group | 6.343665 | 9.043772 | 18.861 | 2.450107 |

The first callback alone accounts for 0.401075 ms after this SET arrived. Together the three intervals total **5.191759 ms**. Shortening only those portions in the first exchange leaves a 2.797378 ms prior wait for GET 37,163. Even the shortened wait exceeds the entire 250 µs GET budget. The owner continued checking for completions, with no gap reaching 20 µs during any of the three commands.

The [interruption tests](publication-cuts.md) used the same SET slot on fresh images. They exercise the recovery consequences of stopping at these boundaries. They do not reproduce the original timing.

## How often it happened

Use [the 20 serial connection schedules](queue-origins.md) and [the descriptor callback comparison](descriptor-impact.md). A queue begins with the first command whose connection was free when it came due and ends when the connection catches up. Count each later GET with a positive wait once, by that first command. Keep GET starters together. For SET starters count the distinct same-owner descriptors with positive overlap beyond 250 µs. A descriptor can affect several connections.

| Run | Waiting GETs | GET starter | SET with zero | SET with one | SET with ≥2 | Wait ≥5 ms | Of those, SET with ≥2 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 5 | 32,668 | 2,288 | 4,629 | 24,782 | 969 | 33 | 20 |
| 6 | 32,704 | 2,388 | 4,724 | 24,527 | 1,065 | 31 | 27 |
| 7 | 37,175 | 2,495 | 16,828 | 15,285 | 2,567 | 11 | 10 |
| 8 | 16,576 | 1,307 | 15,227 | 40 | 2 | 0 | 0 |
| 9 | 17,307 | 1,407 | 15,882 | 16 | 2 | 0 | 0 |
| 10 | 37,299 | 2,408 | 15,864 | 16,462 | 2,565 | 22 | 14 |
| 11 | 16,288 | 1,260 | 15,028 | 0 | 0 | 0 | 0 |
| 12 | 36 | 23 | 13 | 0 | 0 | 0 | 0 |
| 13 | 61 | 39 | 21 | 1 | 0 | 0 | 0 |
| 14 | 14,639 | 1,117 | 13,521 | 1 | 0 | 0 | 0 |

Runs 5 and 6 used [write timing](ssd-commands.md). Runs 7–10 compared 2, 512, 512 and 2 descriptor pages per owner in that order. On the [matched rotation runs](descriptor-rotation.md), the count of waiting GETs behind SETs with multiple slow writes fell from **5,132 to 4**. Waits of at least 5 ms fell from 33 to zero. Runs 11–14 used the rotating layout with the [read cache](resident-reads.md) off, on, on and off.

## How much of the long wait is sensitive to later callbacks?

In replay, shorten only the queue's first exchange. Keep each following service time and due time fixed. Advancing its reply by a given amount can save at most the smallest positive prior wait through the GET in question. Include intervening SETs in that minimum. A newly idle connection ends the effect.

- Across the 97 waits of at least 5 ms, shortening the **first** overlapping descriptor to 250 µs leaves 23 at or above 5 ms. Shortening **all** overlapping descriptors of the queue starter leaves eight.
- For the 71 waits behind SETs with several slow writes, the corresponding counts are **12 and zero**. Of 400.668 ms of prior wait, the first-only calculation saves 111.408 ms. Including the later callbacks saves 294.019 ms.

This estimates sensitivity to the recorded intervals. A change to the actual service could shift other requests, grouping, cleaning and the callback times. The examples share connections and publications. Treat the GET counts as exposure to delay, without assuming independent events.

For the next remote run keep the per-request records, the complete sequence of publication callbacks and the longest client polling gaps. Compare the number of slow writes in each first exchange before testing a change to the cleaner alone. Keep both durability barriers. The [rotation comparison](descriptor-rotation.md#what-keeps-gets-above-250-µs) also showed that improving the queue leaves a separate read latency problem.

## Reproducing the calculation

The [collector](../ci/commit_chain.py) verifies the client, request and owner recordings against their digests, joins by connection and sequence, and reproduces the original wait totals and first-callback savings. Both times in a subtraction come from one host. The [compact results](results/gce-commit-chain.jsonl) keep the counts, the selected SET in each recording and each prior wait reaching 5 ms.

Each count row gives GET count, total wait, savings from the first callback, savings from all callbacks on that starter, then counts waiting at least 1.25, 2.5 and 5 ms. A long wait row gives GET slot, queue starter slot, class, wait and both savings. Times are integer nanoseconds. Request and descriptor positions are relative to the first whole server second. The server request records use one-based connection numbers. All slots are zero-based.

```sh
python3 -B ci/commit_chain.py --results docs/results/gce-commit-chain.jsonl
python3 -B tests/commit_chain_results.py
```

With the original recording directories use `python3 -B ci/commit_chain.py --collect "$COMMANDS" "$ROTATION" "$CACHE"`. Each must contain the corresponding case directories with `requests.bin`, `observers.bin` and `client`.
