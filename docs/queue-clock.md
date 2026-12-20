# Why SETs wait on the storage owner

**Cleanup was the largest part of SET wait, and shared pauses had the largest effect on GET p99 in replay.** Across eight instrumented runs, 18,533 GETs took at least 47.186 ms. Of those, 18,457 had already waited that long for the previous reply. They all came due in the four predicted slowdown windows. Removing the SET wait alone left 13,394 such GETs. Removing shared gaps alone left 4,369. Removing both without counting overlap twice left 1,477.

This is a local Linux guest on Docker Desktop. The pattern explains how a stall becomes a long queue on serial connections. The [original 47.25 ms virtual SSD minute](remote-ssd.md#what-caused-the-47-ms-tail) used two cloud machines without these clocks. Its seven initial triggers remain unresolved.

## Counting the wait

The [earlier storage traces](read-timing.md#what-overlapped-the-set-queue) left 45–52% of cumulative SET wait outside both foreground commits and long reactor phases in three slow trials. Frequent short turns could account for that time. The new [test server](../src/reactor.hpp) measures the owner's state whether a turn takes 1 µs or 10 ms.

For each SET start at dequeue on the storage owner, or at server admission for a local connection. End at issue, before checking the SET's own old value or starting its publication. This includes the short dispatch path even for a request issued immediately. A group follower ends its wait at the start of its successful staging attempt. A failed join leaves it in the queue. The test binary rejects speculative group probes because they can start before the join decision.

The [clock](../tests/turn_clock.hpp) accumulates nanoseconds by state on each owner. A SET snapshots the counters when queued and subtracts that snapshot at issue. Every queued SET must balance to the nanosecond, and the sum including dispatch must match the independent arrival-to-issue time. Several SETs can wait through the same interval. These are elapsed times charged to each waiter. They include scheduling and polling delays. They cannot measure the CPU or device time consumed by one operation.

- **Single** and **Group** cover publication by one or several earlier foreground writers. **Probe** covers verification of an earlier overwrite. **Stage** covers preparing earlier writes, including synchronous follower checks.
- **Move** covers the cleaner's source read phase through entry into publication, including draining outstanding reads and preparing the copy. **Retire** covers its publication through observed completion, including both flushes. **Expiry** covers its own read and publication phases.
- The owner records the active writer, probe or maintenance operation ahead of concurrent GETs. **Reads** counts outstanding GETs when none of those other operations owns the turn. **Other** combines dispatch, maintenance selection, the socket pass after a write or the last read, spent budgets and remaining short transitions. The [compact records](results/docker-queue-clock.jsonl) retain separate counts.
- Each interval uses the last state observed at enqueue, issue, probe handoff, the end of progress, maintenance entry or the end of a turn. A transition inside a call can remain charged to the previous state until the next sample. The [deterministic test](../tests/turn_clock.cpp) holds three SETs behind a GET and checks an overwrite probe, a two-member publication, reply handoff, two flushes per group and reopening.

## Pilot

[Two trials](results/docker-queue-clock-pilot.jsonl) used four extents per automatic cleanup with no independent CPU monitor. GET and SET p99 begin at scheduled arrival. RTT begins at dispatch. A late GET takes at least 250 µs. Wait is cumulative across all 28,800 SETs per run.

| Run | Server | Phase | Extents | Cleaner commits | CPU gaps ms | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | timed | center | 4 | 27,235 | — | 96.600 | 0.957 | 98.042 | 13,758 |
| 2 | timed | offset | 4 | 27,460 | — | 0.771 | 0.570 | 0.921 | 5,905 |

| Run | Queued SETs | Wait ms | Single | Group | Probe | Stage | Move | Retire | Expiry | Reads | Other |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,907 | 1,863.0 | 13.3% | 5.4% | 19.2% | 3.7% | 12.3% | 34.6% | 3.2% | 6.1% | 2.1% |
| 2 | 1,466 | 185.9 | 10.6% | 1.2% | 8.2% | 0.9% | 7.6% | 36.4% | 3.1% | 23.0% | 9.0% |

In the slow pilot cleanup accounted for 47.0% of wait, including 34.6% during retirement. Removing the entire SET wait in a connection replay still left 64.553 ms GET p99. This motivated testing whether [sharing cleanup barriers across more extents](wide-reclaim.md) changed the tail during a slowdown.

## Same workload at two timings

The [driver](../ci/queue_clock_trial.py) schedules 16,000 commands per second for 12 seconds on 20 serial connections with the 85/15 mix, mutual TLS and AUTH. It preloads 7,820 mixed-width records with keys up to 256 bytes and values up to 8 KiB. Of 28,800 durable writes, 1,800 request 100 ms expiry. The ring starts automatic cleaning at 93% with packing, scaled cleaning and combined output writes. The ordinary limit is four source extents. Only the seven-extent cases add `--wide-reclaim`. Both barriers remain in place. The cache and shared reads are off. No delay is injected.

One Linux guest runs a 64 MiB SPDK RAM target on CPU 1, four native owners on CPUs 2, 4, 6 and 8, client workers on 10 and 11 and a busy clock on CPU 12. **CPU gaps** sums intervals of at least 1 ms between readings on CPU 12 during the offered load. This clock uses no TowerDB socket. **Timed** records per-request and per-thread events. **Plain** uses the ordinary client and server with the same independent clock.

Choose the [minute window](guest-period.md#two-timing-predictions) before collecting data. **Center** runs span the predicted event. **Offset** runs begin 30 seconds later relative to that phase. Within each phase the test reverses the order of the two batch sizes, then reverses it again for the plain binaries.

| Run | Server | Phase | Extents | Cleaner commits | CPU gaps ms | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | timed | center | 4 | 27,202 | 271.0 | 173.801 | 0.942 | 174.850 | 14,804 |
| 2 | timed | offset | 7 | 14,699 | 34.8 | 0.937 | 0.645 | 1.212 | 7,347 |
| 3 | timed | center | 7 | 14,649 | 183.0 | 94.110 | 0.896 | 95.551 | 13,163 |
| 4 | timed | offset | 4 | 27,443 | 27.5 | 0.906 | 0.617 | 1.249 | 7,272 |
| 5 | timed | center | 7 | 14,593 | 147.3 | 167.772 | 0.913 | 168.821 | 13,303 |
| 6 | timed | offset | 4 | 27,495 | 0.0 | 0.646 | 0.511 | 0.799 | 4,969 |
| 7 | timed | center | 4 | 27,191 | 271.4 | 222.298 | 0.692 | 223.609 | 12,379 |
| 8 | timed | offset | 7 | 14,726 | 0.0 | 0.628 | 0.492 | 0.787 | 4,798 |
| 9 | plain | center | 7 | 14,556 | 238.1 | 230.949 | 0.743 | 231.997 | 13,093 |
| 10 | plain | offset | 4 | 27,475 | 0.0 | 0.624 | 0.503 | 0.772 | 4,757 |
| 11 | plain | center | 4 | 27,141 | 215.7 | 196.870 | 0.811 | 197.919 | 13,470 |
| 12 | plain | offset | 7 | 14,716 | 0.0 | 0.651 | 0.520 | 0.798 | 5,098 |
| 13 | plain | center | 4 | 27,289 | 167.5 | 150.733 | 0.712 | 152.044 | 11,125 |
| 14 | plain | offset | 7 | 14,692 | 0.0 | 0.644 | 0.513 | 0.795 | 4,915 |
| 15 | plain | center | 7 | 14,679 | 132.4 | 69.206 | 0.736 | 70.255 | 10,521 |
| 16 | plain | offset | 4 | 27,415 | 0.0 | 0.611 | 0.489 | 0.752 | 4,658 |

**Keep four extents as the default.** Seven reduced total cleaner commits by 46.3%, from 218,651 to 117,310 across eight trials per setting. Server pages written fell from 2,611,452 to 2,404,704. The ordinary server's centered comparisons went in opposite directions. Seven was slower in runs 9 versus 11 and faster in runs 15 versus 13. The larger CPU gap total went with the slower run both times. The independent clock recorded no CPU quota throttling. Its gaps alone cannot explain why the guest slowed down.

All eight centered runs reached 69–231 ms GET p99. All eight offset runs stayed between 611 and 937 µs, still above the 250 µs goal. GET RTT p99 stayed below 1 ms even when scheduled GET p99 exceeded 200 ms. On each connection the client waits for the earlier reply before dispatch. The RTT clock starts only then.

## Time spent in each state

| Run | Queued SETs | Wait ms | Single | Group | Probe | Stage | Move | Retire | Expiry | Reads | Other |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 3,008 | 1,832.5 | 12.6% | 6.7% | 4.8% | 2.7% | 8.2% | 45.7% | 7.3% | 9.2% | 2.7% |
| 2 | 1,655 | 313.0 | 16.3% | 1.8% | 4.2% | 1.3% | 12.1% | 33.2% | 2.3% | 22.5% | 6.3% |
| 3 | 2,549 | 1,556.0 | 14.9% | 10.0% | 6.3% | 2.0% | 12.0% | 33.0% | 9.7% | 9.6% | 2.5% |
| 4 | 1,859 | 289.2 | 17.5% | 1.7% | 4.9% | 1.7% | 8.2% | 38.2% | 2.3% | 18.6% | 6.7% |
| 5 | 2,615 | 2,160.6 | 14.5% | 9.0% | 4.5% | 3.4% | 17.4% | 39.2% | 5.1% | 4.7% | 2.3% |
| 6 | 1,364 | 130.4 | 9.2% | 0.8% | 4.6% | 0.6% | 9.0% | 38.1% | 2.8% | 23.0% | 12.0% |
| 7 | 2,624 | 1,682.6 | 14.6% | 7.6% | 3.1% | 4.1% | 10.8% | 47.5% | 2.0% | 7.4% | 2.7% |
| 8 | 1,164 | 110.7 | 6.3% | 0.3% | 4.3% | 0.6% | 11.7% | 32.0% | 3.3% | 27.9% | 13.7% |

The clock recorded 16,838 queued SETs out of 230,400 in the instrumented trials. In the four centered runs the cleaner occupied 45–58% of cumulative SET wait. Earlier foreground publication occupied 19–25%. A long pause while the cleaner owns the writer counts here too. The next comparison isolates overlap with shared gaps.

## Replaying shorter waits

The [report](../ci/queue_clock.py) reconstructs all 20 connections from the original schedule. For each request, keep the time from the later of its arrival and the previous reply until verification. Recompute that starting point as each preceding reply moves. The unchanged replay must reproduce every completion. Each experiment removes only the indicated time, keeping all other costs, versions and replies fixed. This measures sensitivity. Changing a real schedule would also change contention, expiry and grouping.

A **joint gap** requires a common interval of at least 250 µs between observations on all seven monitored threads. Exclude any interval containing a recorded request milestone, including a handoff, enqueue, wall-clock sample boundary, client poll observation or reply. The storage target is outside this group. Silence can include work between observations. These timings do not identify a host kernel event.

The latency columns give scheduled GET p99 in ms. The **Earlier writes** column removes SET wait during foreground publication. Probe and cleanup remove SET wait in the corresponding states. The Queue column removes the full owner wait of all SETs. The Joint gaps column removes measured shared silence from both GETs and SETs. The final counts use the [lower edge of the original p99 bin](remote-ssd.md#what-caused-the-47-ms-tail) and check whether the previous reply alone consumed that much time.

| Run | Observed | Earlier writes | Probe | Cleanup | Queue | Joint gaps | Gaps + cleanup | Gaps + queue | ≥47.186 ms | Already waiting |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 173.801 | 166.199 | 171.442 | 150.209 | 129.892 | 21.791 | 10.732–13.550 | 7.578 | 4,409 | 4,397 |
| 2 | 0.937 | 0.930 | 0.935 | 0.922 | 0.905 | 0.866 | 0.860–0.860 | 0.853 | 0 | 0 |
| 3 | 94.110 | 85.590 | 91.226 | 78.381 | 54.264 | 5.685 | 4.497–4.555 | 3.736 | 3,091 | 3,064 |
| 4 | 0.906 | 0.900 | 0.906 | 0.895 | 0.886 | 0.858 | 0.852–0.852 | 0.846 | 0 | 0 |
| 5 | 167.772 | 154.403 | 165.413 | 135.791 | 110.494 | 74.580 | 49.349–54.657 | 35.783 | 5,809 | 5,791 |
| 6 | 0.646 | 0.645 | 0.646 | 0.645 | 0.645 | 0.632 | 0.631–0.631 | 0.631 | 0 | 0 |
| 7 | 222.298 | 214.434 | 221.774 | 199.492 | 184.549 | 20.578 | 11.862–12.255 | 9.028 | 5,224 | 5,205 |
| 8 | 0.628 | 0.628 | 0.628 | 0.628 | 0.628 | 0.615 | 0.615–0.615 | 0.615 | 0 | 0 |

Count overlapping intervals once. For a SET with owner wait W, cleanup time C and joint silence S inside W, the additional cleanup time outside silence lies between `max(0, C − S)` and `min(C, W − S)`. Replay both bounds because state totals omit individual transition times. The exact combined queue replay subtracts all joint silence plus W − S. Concurrent connections each lose their own share of the same pause.

| Run | Gaps ≥1 ms | Near minute | Shared ms | SET wait during gaps ms | GETs ≥47.186 ms | After gap replay | After combined replay |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 34 | 30 | 197.44 | 538.58 | 4,409 | 584 | 129 |
| 2 | 5 | 0 | 36.09 | 15.18 | 0 | 0 | 0 |
| 3 | 30 | 26 | 156.07 | 388.69 | 3,091 | 20 | 0 |
| 4 | 3 | 0 | 25.21 | 4.27 | 0 | 0 | 0 |
| 5 | 25 | 25 | 118.88 | 329.43 | 5,809 | 2,929 | 923 |
| 6 | 0 | 0 | 10.43 | 0.00 | 0 | 0 | 0 |
| 7 | 27 | 27 | 217.97 | 365.50 | 5,224 | 836 | 425 |
| 8 | 0 | 0 | 8.97 | 0.00 | 0 | 0 | 0 |

The gap counts use a 1 ms minimum and the [preselected two-second window](guest-period.md#two-timing-predictions). Shared duration and overlap use the 250 µs minimum. Multiple waiting SETs can make overlap exceed the duration of a pause.

In all four centered traces, removing joint gaps reduced p99 more than removing all SET wait. Run 5 still reached 74.580 ms after removing the shared gaps, and 35.783 ms after also removing the remaining SET wait. Across the eight traces, 66,271 GETs remain late even in the combined replay. That includes 23,726 in offset runs. Shortening these queues alone cannot close the latency gap in this environment.

## How much depends on the pause definition?

**Removing every stretch of at least 250 µs with no recorded request progress eliminated all 18,533 GETs at or above 47.186 ms in replay.** It still left 62,822 GETs at or above 250 µs. Even after removing the remaining SET wait, 60,965 of 1,305,600 GETs (4.67%) missed the deadline. The long tail and the everyday latency budget call for separate measurements.

The first replay discarded a whole joint gap if any request milestone fell inside it. Here we split the timeline at every milestone first. Between the first admission and last server send, combine all connections on one clock. Include client sends and completions, both ends of each request's longest recorded client poll gap, server admission, owner handoffs, queue entry, issue, probe and publication marks, decision sample boundaries, reply readiness and send. Scheduled arrivals alone show no progress. Keep each interval of at least 250 µs between adjacent marks.

Intersect those intervals with the times between observations on the selected threads. Keep each intersection of at least 250 µs. A single milestone inside a 1 ms pause could now leave two qualifying pieces. The **All seven** row therefore includes at least as much time as the stricter definition above. **Owners and clients** excludes only the spare CPU. The final row drops all thread constraints. It represents the most time we can remove as continuous gaps of this size between these milestones. A thread might still be working or polling. The test does not require the storage target to have stopped.

Each row covers the same eight instrumented runs. Quiet time counts each interval once per run. Counts give GETs remaining after removing that time from all commands. **After both** also removes the rest of the SET wait, counting overlap once.

| Threads required | Quiet ms | ≥47.186 ms | ≥47.186 ms after both | Late GETs | Late after both |
|---|---:|---:|---:|---:|---:|
| All seven | 807.23 | 3,546 | 999 | 68,740 | 65,975 |
| Owners and clients | 917.21 | 2,891 | 529 | 68,252 | 65,519 |
| Both clients | 1,086.82 | 1,640 | 73 | 66,779 | 64,240 |
| Four owners | 1,067.40 | 651 | 25 | 66,702 | 64,159 |
| Spare CPU | 1,027.05 | 1,231 | 28 | 66,484 | 64,028 |
| None | 1,446.16 | 0 | 0 | 62,822 | 60,965 |

The four-owner rule alone left 651 extreme GETs. The two-client rule alone left 1,640. The independent CPU rule alone left 1,231. Each rule still requires no request milestone anywhere. They overlap, so the counts cannot be added or used to assign a delay to a single thread.

The next table breaks down the last row by run. It shows scheduled GET p99 in ms, with the original arrivals preserved. Even this generous replay left all eight runs over budget. It does not predict the result of a faster drive or a change to the reactor.

| Run | Recorded GET p99 | Remove all long gaps | Also remove SET waits | Late GETs left |
|---:|---:|---:|---:|---:|
| 1 | 173.801 | 2.044 | 1.559 | 10,843 |
| 2 | 0.937 | 0.771 | 0.767 | 6,519 |
| 3 | 94.110 | 1.729 | 1.260 | 9,947 |
| 4 | 0.906 | 0.746 | 0.744 | 6,386 |
| 5 | 167.772 | 3.543 | 1.804 | 9,720 |
| 6 | 0.646 | 0.616 | 0.616 | 4,931 |
| 7 | 222.298 | 1.204 | 0.843 | 7,852 |
| 8 | 0.628 | 0.602 | 0.602 | 4,767 |

## Which stage crossed 250 µs after replay?

**33,626 of 60,965 late GETs (55.2%) reached the deadline by server admission.** The largest single count was 18,809 first crossings between client dispatch and admission. Across the full set of late GETs, that interval alone consumed at least 250 µs in 16,277 cases. Another 10,794 crossed while a storage read was in flight. These numbers come from the most generous replay above. The [socket polling follow-up](arrival-clocks.md) adds client writes, socket readiness, TLS reception and parsing to that accounting in a new series.

For each command advance its connection to the later of scheduled arrival and the previous shortened reply. Remove the long quiet intervals where they occurred and skip all remaining SET queue time. For a late GET, charge the surviving wait for the previous reply, then the remaining parts of that GET in their original order. Check that the sum equals the replayed latency. Count the first stage to reach 250 µs exactly once. The last column independently counts every stage at least that long. Multiple stages can qualify on one GET. Center and offset refer to the full runs.

| Stage | First crossing | Center | Offset | Alone ≥250 µs |
|---|---:|---:|---:|---:|
| Prior reply | 7,024 | 6,171 | 853 | 7,024 |
| Client dispatch | 7,793 | 4,082 | 3,711 | 7,933 |
| Admission | 18,809 | 10,026 | 8,783 | 16,277 |
| Inbound handoff | 7,466 | 4,301 | 3,165 | 6,494 |
| Owner queue | 1,998 | 1,554 | 444 | 2,012 |
| Read setup | 210 | 111 | 99 | 29 |
| Read in flight | 10,794 | 7,136 | 3,658 | 7,138 |
| Result | 278 | 183 | 95 | 37 |
| Return handoff | 2,469 | 1,816 | 653 | 2,468 |
| Server send | 1,765 | 1,264 | 501 | 305 |
| Client finish | 2,359 | 1,718 | 641 | 1,853 |

**Admission** includes the client's send path, transport, socket scheduling, TLS processing and parsing through the request timestamp. **Inbound handoff** ends when a forwarded command reaches its storage owner. **Owner queue** ends when that owner issues the GET. **Read setup** ends at storage submission or completion of an inline lookup. The next two intervals end at consumption of the read and result readiness. **Return handoff** ends on receipt by the origin. Local commands have zero handoff costs. **Server send** is clipped at client verification if the server timestamps its return later.

Measure the admission interval on both endpoints before attributing these misses to the drive. The [earlier endpoint experiments](socket-endpoints.md) separated several of these events. A repeat needs the request and owner clocks on the same commands to distinguish late dispatch, delayed socket service and TLS work.

## Recovery and reproduction

The main series finished all 3,072,000 commands, including 460,800 durable writes, with zero refusals. Each run killed the server with the RAM target still running, waited for the short expiries and reopened without initialization on the ordinary native server. The [ledger check](../ci/cycle_trial.py) verified every expected value and absence. All 125,120 restart checks passed. The two pilots added 15,640 successful checks. See [guarded virtual SSD recovery](remote-ssd.md#recovery-coverage) for the separate controller reset procedure. Physical power cuts remain untested here.

Recheck the retained results from the repository root.

```sh
python3 -B tests/queue_clock_results.py
python3 -B ci/queue_clock.py --results docs/results/docker-queue-clock-pilot.jsonl --pilot
python3 -B ci/queue_clock.py --results docs/results/docker-queue-clock.jsonl
```

For new recordings use the [allocator image](allocator.md#reproduce) with guest CPUs 1 through 12 available. Keep networking disabled and omit host device mounts. The [runner](../ci/queue_clock.sh) uses a private output directory. Append `--pilot` for the two shorter controls. The minute reference belongs to this guest session. Calibrate independently before treating it as predictive on another system.

```sh
out=$(mktemp -d)
docker run --rm --init --network none --shm-size=1g \
  -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator bash /src/ci/queue_clock.sh
```

The compact rows include hashes for each raw recording. Keep raw logs private. To repeat the joins locally, replace `--results FILE` with `--collect TRIAL_DIRECTORY`.
