# Which writes grow the GET queue?

**During eight controlled bursts, 5,316 of 26,112 GETs took at least 47.186 ms. Of those, 5,203 had already waited that long for an earlier reply.** In a replay, shortening SETs only by time they spent queued behind held commits left **one** GET over the threshold. Shortening only each SET's own descriptor stage left **1,873**. This points to a queue of earlier work on the owner, amplified by the client's one outstanding request per connection.

That result applies to consecutive delays with four-extent cleanup. In the [original SSD minute](remote-ssd.md#what-caused-the-47-ms-tail) we can [bound the cost of the preceding replies](ssd-waits.md), but the individual storage timestamps are missing. The delays injected here were **more concentrated than in any of ten later SSD traces**. Their effect establishes a way to produce a queue that big. The cause of the original seven bursts remains open.

## What changed

Use the [paired hold test](descriptor-pulses.md#test-design) with 7,820 mixed records, up to 256-byte keys and 8 KiB values. Four native owners serve 20 authenticated TCP connections over loopback. The server uses SPDK NVMe/TCP with a 64 MiB RAM target, 4 KiB sectors, no read cache, packing, asynchronous cleanup at 93% occupancy and groups of up to eight SETs. One in 16 SETs expires after 100 ms. Run 12 seconds at 16,000 commands/s, 85% GETs. Keep both flushes for durable acknowledgement.

A descriptor publishes a batch of changes to the recovery log. In the [test binary](../tests/descriptor_pulse.hpp) only, hold consumption of its successful completion before the final flush. Owners keep polling. The first owner to observe its 3,000th asynchronous descriptor starts the experiment. Repeat at two, four and six seconds after that trigger. In each event, use the same [79 measured delays](write-bursts.md) twice per owner, in order, for 241.335 ms of requested delay.

- **plain** records the first 158 descriptors with zero added delay.
- **all** delays the first 158 consecutive descriptors, including SET, cleanup and expiry commits.
- **set** delays the first 158 foreground SET commits. **clean** delays the first 158 cleanup commits.
- **4** uses up to four extents per automatic cleanup with no page pacing. **7** uses up to seven and [paces cleanup by foreground pages](reclaim-pacing.md). Read reuse stays off. The second pass reverses the order.

Selecting a writer changes the spacing between delays. It takes longer to deliver the same total when we skip the other writers. The comparison measures this combined effect. In all-4 the mean split per owner per event was 101.119 ms on SET, 127.928 ms on cleanup and 12.288 ms on expiry.

## Measured latency

Each p99 is from scheduled arrival to verified reply. Full covers 163,200 GETs. Eight seconds starts at the trigger and includes 108,800 GETs. The first 240 ms column pools 13,056 GETs due during the first 240 ms of the four events. No owner could finish all requested nonzero delays that early. The two counts use the same eight seconds and short intervals respectively, at the exact [original bin floor](ssd-waits.md) of 47,185,920 ns. The last column gives the range across events for the final release on the last owner, relative to each trigger.

| Target | Pass | Full p99 ms | Eight seconds p99 ms | First 240 ms p99 ms | ≥47.186 ms | First 240 ms ≥47.186 ms | Last release ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| plain-4 | 1 | 0.565 | 0.536 | 0.615 | 0 | 0 | 126.0–170.4 |
| all-4 | 1 | 166.461 | 186.122 | 88.605 | 7,130 | 3,559 | 264.4–273.5 |
| set-4 | 1 | 3.244 | 3.895 | 7.209 | 0 | 0 | 370.0–398.9 |
| clean-4 | 1 | 1.823 | 2.212 | 4.768 | 0 | 0 | 278.6–387.6 |
| clean-7 | 1 | 1.575 | 1.892 | 3.006 | 0 | 0 | 548.2–681.5 |
| set-7 | 1 | 128.844 | 140.509 | 5.644 | 3,800 | 0 | 384.5–575.2 |
| all-7 | 1 | 14.582 | 18.481 | 33.292 | 0 | 0 | 285.0–319.9 |
| plain-7 | 1 | 0.602 | 0.586 | 0.572 | 0 | 0 | 173.8–225.9 |
| plain-7 | 2 | 0.607 | 0.621 | 0.651 | 0 | 0 | 179.8–224.4 |
| all-7 | 2 | 303.038 | 311.951 | 314.573 | 10,275 | 3,264 | 281.7–336.1 |
| set-7 | 2 | 2.396 | 2.900 | 5.775 | 0 | 0 | 377.1–394.8 |
| clean-7 | 2 | 1.561 | 1.821 | 2.982 | 0 | 0 | 546.8–673.3 |
| clean-4 | 2 | 1.894 | 2.331 | 5.603 | 0 | 0 | 277.3–389.6 |
| set-4 | 2 | 57.737 | 72.876 | 7.758 | 2,047 | 0 | 368.1–387.7 |
| all-4 | 2 | 48.234 | 54.067 | 81.002 | 1,757 | 1,757 | 261.7–267.7 |
| plain-4 | 2 | 0.620 | 0.612 | 0.623 | 0 | 0 | 123.1–174.2 |

All eight all-4 events started with zero overdue GETs and zero overdue SETs. Their individual 240 ms GET p99s ranged from 62.128 to 92.537 ms. Neither single-writer treatment produced a GET over the threshold in those short intervals, even though the full run includes 3,800 in set-7 pass one and 2,047 in set-4 pass two. In all-4 pass one, 3,571 more were due after the last release in the final event.

**The 314.573 ms result has an important qualification.** In all-7 pass two, 5,471 slow GETs were already due in the preceding event after its holds ended. At the fourth trigger 3,664 GETs and 653 SETs were overdue. All 3,264 GETs due over the next 240 ms had waited at least 47.186 ms behind preceding replies. The first request in each of their queues did not overlap an injected hold on its owner. The other seven all-7 intervals had p99s of 13.828–39.191 ms. The outlier stays in the results. Attributing its entire backlog to the fourth injection would be wrong.

## What reached the final flush

Sum over the eight short intervals for each treatment. Count commits by the time the owner observed the **last flush**. Count SETs by actual group membership. GETs pending includes overdue commands still waiting to be sent at the end of each interval. Client replies count verifications in those intervals, so a flush and its reply can fall on opposite sides of a boundary.

| Target | SET commits | SETs flushed | Cleanup commits | Pages retired | Expiry commits | GETs pending | Client SET replies |
|---|---:|---:|---:|---:|---:|---:|---:|
| plain-4 | 4,592 | 4,612 | 4,458 | 40,113 | 272 | 4 | 4,612 |
| all-4 | 2,082 | 3,625 | 2,271 | 20,327 | 233 | 5,290 | 3,625 |
| set-4 | 3,355 | 4,562 | 4,123 | 37,034 | 262 | 68 | 4,562 |
| clean-4 | 3,188 | 4,573 | 3,833 | 34,325 | 266 | 54 | 4,573 |
| clean-7 | 3,881 | 4,594 | 2,195 | 35,214 | 266 | 27 | 4,594 |
| set-7 | 3,272 | 4,562 | 2,130 | 34,200 | 263 | 78 | 4,562 |
| all-7 | 2,241 | 4,336 | 1,765 | 28,348 | 255 | 5,014 | 4,336 |
| plain-7 | 4,587 | 4,605 | 2,337 | 37,532 | 266 | 4 | 4,607 |

Under consecutive delays, the four-extent owners finished 3,625 SETs in the time the undelayed control finished 4,612. Pending GETs increased from four to 5,290 across the same checkpoints. With either writer selected alone, more than 4,550 SETs finished and fewer than 70 GETs were pending. The [previous cleanup comparison](cleanup-pulses.md) also saw this deficit with four extents.

## Replaying shorter SETs

For each of 20 connections, start with the full sequence from the start of the run. Subtract the previous reply wait from each observed latency to obtain service including any other dispatch delay. Rebuild the completion time as the later of scheduled arrival and the previous simulated completion, plus service less the specified saving. Rerank all GETs due in the four short intervals, including ones whose queues started earlier. Unchanged replay must reproduce every observed completion.

For **earlier SET**, **cleanup** and **expiry**, subtract only the intersections between that writer's observed holds and a SET's time waiting on its own owner, from local admission or remote dequeue to issue. **Own** removes holds inside that SET's descriptor stage. **All earlier** combines the three earlier writers. **Earlier + own** combines all four intervals. **Zero SET RTT** removes every SET round trip and preserves dispatch overhead. Values are GET p99 in milliseconds.

| Target | Pass | Observed | Earlier SET | Cleanup | Expiry | Own | All earlier | Earlier + own | Zero SET RTT |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| all-4 | 1 | 88.605 | 53.871 | 43.909 | 83.100 | 72.876 | 27.787 | 24.314 | 23.265 |
| all-7 | 1 | 33.292 | 21.561 | 16.417 | 29.917 | 21.004 | 12.468 | 10.093 | 9.781 |
| all-7 | 2 | 314.573 | 265.290 | 260.047 | 305.136 | 268.435 | 198.967 | 157.286 | 10.338 |
| all-4 | 2 | 81.002 | 62.718 | 44.171 | 77.201 | 62.718 | 21.627 | 17.596 | 16.908 |

Across the two all-4 runs, removing only the waiting during earlier cleanup holds left 169 GETs at the threshold. Earlier SET holds alone left 646, expiry alone 4,133 and own holds alone 1,873. Removing all earlier holds left one, and including own holds left zero. These effects overlap. The replay keeps grouping, all other service, queue membership and GETs fixed. Actual service could change after a scheduling change. Even the zero SET round trip scenario missed 250 µs.

A separate check traces each slow GET back to the first request after its connection last caught up. Of the 5,316, a SET started the queue for 3,956. The first overlapping hold on that request's owner belonged to another SET for 2,881, to cleanup for 2,274 and to expiry for 161. This labels time overlap only. Many GETs can share the same first request.

## How hard was the injection?

Use the [ten later SSD captures](descriptor-impact.md), each with 59 complete seconds. Count only descriptor writes lasting at least 250 µs. Charge the whole submission-to-callback duration to the instant of the callback. Find the largest sum in any rolling interval of the indicated width. All durations in the table are milliseconds. Owner is the maximum across four owners. All uses one common sliding interval and sums concurrent work, so it can exceed wall time. The 240 ms and one-second peaks can occur at different times.

| SSD run | Pages | Owner 240 ms | Bounds for that owner | All 240 ms | Owner 1 s | All 1 s |
|---:|---:|---:|---:|---:|---:|---:|
| 5 | 2 | 35.046 | 34.445–37.680 | 131.962 | 113.760 | 443.137 |
| 6 | 2 | 34.926 | 34.718–35.244 | 133.070 | 121.114 | 462.392 |
| 7 | 2 | 34.790 | 34.790–36.057 | 128.995 | 104.495 | 361.452 |
| 8 | 512 | 3.686 | 3.686–3.686 | 7.783 | 3.686 | 7.783 |
| 9 | 512 | 1.342 | 1.342–1.342 | 4.258 | 1.342 | 4.258 |
| 10 | 2 | 29.475 | 28.915–31.327 | 105.984 | 89.166 | 331.295 |
| 11 | 512 | 0.513 | 0.513–0.513 | 0.513 | 0.513 | 0.513 |
| 12 | 512 | 0.736 | 0.736–0.736 | 0.736 | 0.736 | 1.043 |
| 13 | 512 | 2.913 | 2.913–2.913 | 2.913 | 2.913 | 2.913 |
| 14 | 512 | 0.604 | 0.604–0.604 | 0.604 | 0.604 | 0.604 |

The two-page layout reached 35.046 ms on one owner in 240 ms. The largest figure with 512-page rotation was 3.686 ms. In a full second the maximum on one owner was 121.114 ms. By comparison 104 of the 158 artificial waits per owner were at least 250 µs, totaling 237.517 ms per event or 950.067 ms across all four owners. Every event released its last hold within 682 ms. These are extra waits after a successful callback, while the SSD table measures actual time up to callback. Treat the concentrated injection as a stress case.

The [timing comparison](descriptor-timeline.md) applies the original gaps and offsets to the same local setup. It also checks for new queues after replay has ended.

[The shutdown report](server.md) can bound the same maximum from 10 ms buckets without a per-command file. For a 240 ms interval the best 24 consecutive buckets give a lower bound. At most 25 can intersect it, giving an upper bound. [The checker](../ci/descriptor_load.py) compares both bounds to exact timestamps for every owner and the combined stream at both widths, 100 comparisons in total.

## Recovery and expiry

All 16 runs completed 3,072,000 requests with 460,800 SETs and no refusals. The server recorded 333,336 cleanup commits through the last INFO samples, including preload. After SIGKILL the ordinary binary reopened each target. All 125,120 key states matched the expected ledger. No full run met 250 µs. The test covers process loss on a live target. Physical power loss remains untested.

The [interrupted first comparison](results/docker-descriptor-classes-interrupted.json) stopped in trial 12 when a GET returned version 84,815 of key 7,494. The client measured 101.238 ms from SET acknowledgement to GET dispatch for a 100 ms TTL. Its wall clock advanced 103 ms from SET submission to GET reply. The original server wall reading is missing. Eleven completed trials and the error are retained separately and excluded from the register.

The [deterministic replay](../tests/expiry_replay.cpp) moves that exact record through cleanup. With and without source reuse, 99 ms of server wall time reproduced the client warning. At 100 and 103 ms the value was absent. The reopened state agreed in all cases. This tests the boundary. It cannot establish the server clock in the interrupted attempt.

For the full rerun we retained the server decision and client timing for every request. On failure the harness also saves stopped images and the partial traces. The 28,800 timed SETs had 121,312 later reads before replacement. Of those, 116,792 missed and 26 were ambiguous from the client alone. All agreed with the server deadline, including four exactly at expiry and 30 one millisecond before.

For key 7,494 the two commands were scheduled 245 ms apart. In the interrupted run the measured interval from SET acknowledgement to GET dispatch was only 101.238 ms. In all 16 reruns the server measured 217–245 ms from setting the deadline to checking the GET, and every GET missed. None repeated the tight original timing. To inspect those two decisions even in a partial recording, run `python3 -B ci/publication_classes.py --inspect /out/CASE/expiry.bin` with the actual trial directory. For a different pair append `--slots PUT GET` using zero-based scheduled command numbers.

## Reproduce

From the repository root, verify [the summaries](results/docker-descriptor-classes.jsonl) and the SSD bounds.

```sh
python3 -B ci/publication_classes.py --results docs/results/docker-descriptor-classes.jsonl
python3 -B ci/descriptor_load.py
python3 -B tests/descriptor_pulse_results.py
python3 -B tests/write_progress_results.py
```

For fresh recordings use the [isolated allocator image](allocator.md#reproduce) with CPUs 0 through 11, a fresh output directory and no external network or host devices. From the build directory run the following.

```sh
bash /src/ci/stall.sh descriptor-classes
python3 -B /src/ci/publication_classes.py --collect /out > /out/classes.jsonl
```

The [collector](../ci/publication_classes.py) checks the first 158 eligible sequence numbers on each owner against the raw publications, the delay plan and the final flushes. It reconciles the owner counters and joins every SET to the group that committed it. The summaries retain trace hashes, per-event counts, latency and replay results. Raw local recordings stay outside Git. Repeating the timing experiment will give different numbers.
