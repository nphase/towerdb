# How a serial connection falls 47 ms behind

**Most queues crossed 47.186 ms after several smaller delays.** In 613 of 680 affected queues, even the largest individual exchange through the first crossing took less than that long once we excluded time waiting for a prior reply. These queues accounted for 378,516 of 427,719 reads reaching the threshold. The exact first request differed across all four repetitions of the same schedule.

**Keep the scheduled latency metric and measure the reply path under load.** In replay, reducing just the first long exchange in each queue still left 409,657 reads above threshold. Limiting the time from each send attempt through verification to 1 ms left 1,030. That interval spans the client, TLS, transport, database, storage and the client's next chance to process data. The replay does not locate the delay within those steps.

## Workload and outcome

These are four new local minutes in one shared Linux VM. They use the [same versioned schedule and protected cache](protect-cache.md#four-owner-versioned-traffic) throughout. Each run offered 16,000 commands/s on 16 persistent mutual TLS sockets with two client workers. Four native owners held 8,192 live records with 256-byte keys and 8 KiB values. The 16 MiB total cache fit one sixth of the live pages. Every run began with fresh RAM files behind an SPDK NVMe/TCP target.

Across the four runs, every GET returned the expected version and all 576,768 durable SETs succeeded. Five commands finished after their scheduled minute. After draining replies we killed the server, restarted the target, opened without the cache and checked all 8,192 final values per run. All 32,768 checks passed. Recovery wrote zero bytes. These runs exercise process loss on volatile storage. Physical power loss and full-scale capacity remain open.

| Run | Observer | GET p99 ms | Late GETs | Seconds missed | Drain ms | GETs ≥47.186 ms | Prior alone ≥47.186 ms | Own cost ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Off | 448.266 | 172,606 | 60 | 0.000 | 55,477 | 55,318 | 49 |
| 2 | On | 574.620 | 173,248 | 60 | 0.000 | 79,989 | 79,658 | 65 |
| 3 | On | 1533.018 | 269,989 | 60 | 1.061 | 140,071 | 139,528 | 123 |
| 4 | Off | 773.849 | 270,801 | 60 | 0.045 | 152,182 | 151,595 | 164 |

Every one of the 240 scheduled seconds missed the 250 µs GET p99 goal. The [earlier protected-cache series](protect-cache.md) on the shared host had much lower tails. Neither series controls other host activity. The two middle runs add an observer, whose overhead is unmeasured. Use the four runs to examine the queues that occurred. They cannot rank cache policies, runtimes or SSDs.

We use the lower edge of the [original virtual SSD p99 bin](remote-ssd.md#which-gets-waited-the-entire-47-ms-before-send), exactly 47,185,920 ns. All shorter references to 47 ms here use this threshold. The original minute lacks the per-request records needed to reconstruct its first stall. These later runs show how similar delays build up locally.

## Finding the first crossing

[Eleven additional minutes](reply-floor.md) used the mixed-size capacity workload. Keeping only reply intervals of at least 5 ms still put GET p99 over 47 ms in ten of them. The replay uses the lower bound available from the client logs without tracing every request.

On each socket, requests are due 1 ms apart. The next exchange can start at the later of its due time and the previous verified reply. Call this time *ready*. The interval from due to ready is prior waiting. The interval from ready through the first send attempt is other dispatch. The rest ends at reply verification. Own cost is other dispatch plus reply time. Prior alone and own cost can both reach the threshold on the same read.

A queue starts when prior waiting is zero. It lasts until the next such request or the final reply on that socket. Only queues with a GET reaching 47 ms are included below. Count the first **command** reaching 47 ms, even if it was a SET. Before send counts those first crossings whose send attempt was already at least 47 ms late. Accumulated means no own cost reached 47 ms up to and including that first crossing.

| Run | Queues | Started with SET | SET crossed first | Before send | Accumulated | GETs in accumulated queues |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 83 | 22 | 19 | 1 | 58 | 36,706 |
| 2 | 140 | 35 | 33 | 1 | 133 | 72,181 |
| 3 | 211 | 47 | 47 | 0 | 209 | 139,254 |
| 4 | 246 | 54 | 72 | 1 | 213 | 130,375 |

**The first crossing usually happened during a reply.** Only three first crossings reached 47 ms by dispatch. Among all later and initial slow reads together, 426,099 of 427,719 (99.62%) had already waited 47 ms before the connection was available. This distinction explains why a high dispatch percentile can coexist with a problem building up after send.

For each run take the queue with the most GETs reaching the threshold, breaking ties by the earliest start. Time is relative to the start of the schedule. Crossed at gives completion of the first command whose elapsed time reached the floor. Exchanges and largest cost cover the prefix through that reply. The final column counts the whole queue.

| Run | Socket | First due s | Crossed at s | Exchanges | Over 1 ms | At least | Largest cost ms | GETs ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 13 | 48.475750 | 48.605134 | 41 | 14 | 1 | 56.523 | 1,658 |
| 2 | 13 | 41.236750 | 41.310527 | 16 | 10 | 3 | 20.937 | 1,805 |
| 3 | 13 | 2.631750 | 2.722728 | 40 | 12 | 5 | 14.796 | 3,877 |
| 4 | 9 | 41.876500 | 41.991689 | 66 | 28 | 7 | 11.970 | 2,493 |

Within a continuously occupied queue, elapsed time equals 1 ms plus the sum of each own cost minus 1 ms. To find a lower bound on the number of costs needed, grant every exchange a full 1 ms, ignore any savings below it and add the largest positive excesses until the sum reaches 47.185920 ms including the initial 1 ms. In run 4 at least seven exchanges were needed, even under this generous accounting.

## Did other requests finish during the delay?

**In at least 661 of 680 queues, another socket sent a request and verified its reply while the largest exchange was waiting for its own reply.** In 467 cases that other request used both the same client worker and the same storage owner. All four owners served other requests in at least 453 cases. A pause covering that entire reply interval across all threads cannot explain these observations. Shorter pauses, slow I/O and delays specific to one connection remain possible.

| Run | Queues | Another reply | Same worker | Same owner | Same worker and owner | All owners |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 83 | 77 | 70 | 66 | 53 | 55 |
| 2 | 140 | 138 | 128 | 120 | 86 | 90 |
| 3 | 211 | 204 | 193 | 183 | 148 | 144 |
| 4 | 246 | 242 | 229 | 217 | 180 | 164 |

Select the largest own cost through the first crossing, with ties going to the earlier slot. Look strictly between its first send attempt and its verified reply. Count one queue per column if another socket both sent and completed there. The same-worker and same-owner tests can use different requests. The combined column requires a single request matching both. All owners requires at least one nested exchange to each of the four owners. The recorded schedule gives the key and hence the owner. Socket number determines the client worker. This uses only the client clock. Since short unaffected queues are stored as totals, all positive counts are lower bounds.

## What changes in replay

Keep the measured schedule and socket order. For each command, advance from the later of the scheduled arrival and the previous replayed completion. Keep the observed own cost except for one change per column. Report GETs still reaching the threshold. Earlier completion can only reduce a follower's prior waiting. It cannot create a slow GET elsewhere. Actual service costs could change under a different queue depth.

| Run | Observed | First ≥5 ms | GET costs | SET costs | Dispatch | Reply |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 55,477 | 53,789 | 4,347 | 32,094 | 53,701 | 158 |
| 2 | 79,989 | 76,509 | 10,594 | 41,685 | 78,818 | 0 |
| 3 | 140,071 | 134,098 | 19,975 | 75,503 | 137,163 | 713 |
| 4 | 152,182 | 145,261 | 24,462 | 73,188 | 150,331 | 159 |

- First ≥5 ms caps only the first own cost of at least 5 ms in each observed queue at 1 ms. It leaves queues made entirely of smaller delays unchanged.
- GET costs and SET costs cap every own cost of that type at 1 ms.
- Dispatch caps only other dispatch at 1 ms. Reply caps only send through verification at 1 ms. Waiting on a prior reply is recomputed throughout.

The GET and SET columns operate on different numbers of commands. Their effects overlap. They do not estimate the benefit of making a particular server change.

## Progress on independent CPUs

A [clock observer](../tools/poll_watch.hpp) on guest CPU 7 sampled continuously while both workers polled sockets on CPUs 10 and 11. Workers reuse their existing visit timestamps. A shared gap requires at least 5 continuous ms common to both workers and the observer. Count a queue if at least 5 ms of its prefix through first crossing overlaps recorded gaps on both workers or all three threads. GETs in these queues refers to the all-three subset and counts slow reads through the end of those queues.

| Run | Shared gaps | Queues | Both workers | All three | GETs in these queues | Replay both | Replay all three |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2 | 41 | 140 | 80 | 59 | 23,008 | 67,805 | 70,658 |
| 3 | 67 | 211 | 106 | 69 | 16,063 | 112,977 | 120,123 |

For each replay, shorten every own cost only by the time it actually overlaps the selected gaps, then recompute waiting. Across these two runs 190,781 of 220,060 slow reads survived removal of the three-way overlaps. This test misses shorter pauses and time spent waiting for the server while the client continues to poll. It cannot separate host scheduling from guest activity.

## Residual misses and repeatability

Give every command in a queue containing a cost ≥5 ms or any elapsed time ≥47.186 ms an on-time completion. Keep all other measurements and the original denominator. This deliberately optimistic bound still misses the goal in 223 of 240 seconds. A fix limited to those conspicuous queues would leave 278,612 other late GETs.

| Run | Exchanges ≥5 ms | Late GETs outside | Seconds still missing |
|---|---:|---:|---:|
| 1 | 4,611 | 80,930 | 58 |
| 2 | 5,489 | 60,856 | 58 |
| 3 | 8,676 | 74,634 | 54 |
| 4 | 8,616 | 62,192 | 53 |

Match by exact arrival slot across runs. That fixes the socket, key, operation, intended value history and due time. The last four columns count distinct slots seen in that many runs. Largest cost uses the earliest maximum through the first crossing. The final row includes every exchange with an own cost of at least 5 ms.

| Event | Occurrences | One run | Two runs | Three runs | All four |
|---|---:|---:|---:|---:|---:|
| Queue start | 680 | 680 | 0 | 0 | 0 |
| Largest cost | 680 | 678 | 1 | 0 | 0 |
| First crossing | 680 | 680 | 0 | 0 | 0 |
| Cost ≥5 ms | 27,392 | 26,080 | 642 | 8 | 1 |

No queue start or first crossing repeated at exactly the same slot. A shared workload phase can still matter even when its first affected request changes. The next test should place the driver on another host, preserve the client schedule and measure when a reply became ready, when the socket accepted it and when the client checked it. Include the sub-5 ms exchanges. Keep the native multicore baseline for this measurement. The [single-owner Seastar experiment](protect-cache.md) used a different topology.

[The follow-up](versioned-pair.md) matched request and reply markers on two kernels sharing a computer. In both high-rate Linux client runs, owner queue time had more effect on the replay than the GET storage read. The Docker port path accumulated a large backlog, so a separate physical client remains necessary.

## Reproduce and check

The [client](../tools/latency.cpp) accepts `--trace-arrivals --versioned-capacity --windows --poll-workers 2` with optional `--watch-cpu 7` on Linux. The observer needs another allowed CPU. The non-streaming client saves the existing bounded window samples after all workers finish. It records relative times, operation and socket position. No values or credentials appear in the trace.

The [packer and validator](../ci/onset_report.py) check every operation against its deterministic generator and verify socket order before packing. The [archive](results/queue-onset) retains the first slot and every pair of other-dispatch and reply durations in qualifying queues. Other queues contribute totals and maxima by scheduled second. Replay checks the combined operation counts, late GETs, maxima, waiting and dispatch sums, reply totals, and every watched exchange and follower count. Individual short queues outside the archive cannot be reconstructed. The [tests](../tests/queue_onset.py) include a queue crossing a second boundary with no 5 ms exchange. A [Linux socket test](../tests/skew.py) deliberately holds a reply across two arrivals.

```sh
python3 -B ci/onset_report.py
python3 -B tests/queue_onset.py
```

For new results use the [allocator image](allocator.md#reproduce) with CPUs 0–11 available. Keep the raw traces outside the repository.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/protect_cache.sh onset
python3 -B ci/onset_report.py pack "$out"/cache.* "$out/packed"
```
