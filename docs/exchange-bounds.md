# Which side of the connection held up the reads?

**Earlier durable SETs were the largest contributor to slow reads in eight uncached two-page traces.** Server time between admission and result readiness for those SETs accounted for at least 56.81% of elapsed time across the slowest 1% of scheduled GETs. In four uncached minutes with 512 descriptor pages, the lower bound was 14.62%. The current GET's own round trip then accounted for 72.55%. The [matched rotation comparison](descriptor-rotation.md) is the controlled experiment. These pooled percentages describe where time went across multiple runs on different VM pairs.

**On fully cached reads the picture changes.** All 111 GET round trips lasting at least 1 ms spent more than half of their time outside the interval from server admission through send completion. In 55 the majority came before admission and in 34 it came after send completion. In 22 we cannot prove which side was slower. These delays are rare. The two cached minutes passed the overall scheduled GET p99 goal at 236 and 227 µs. The [previous analysis](stall-chains.md#where-round-trips-stalled) considered only one peak per second.

**A recurring delay near five seconds cannot directly account for all seven original bursts.** Some later exchanges on different sockets slowed together at intervals near 5.008 seconds. That spacing misses the [original time windows](#can-the-five-second-pattern-explain-the-original-bursts). Long queues can outlast an initiating event. The original 47.25 ms run lacks a matching per-request recording, so this test cannot identify its trigger.

## Time spent by the slowest scheduled reads

The [analyzer](../ci/exchange_bounds.py) pairs 13,440,000 operations across the 14 remote minutes in the [stall study](stall-chains.md). Trial order and raw recording digests are retained in the [results](results/exchange-bounds.jsonl). Each minute used 20 persistent mutual TLS connections, four owners, 16,000 commands per second, 85% reads and 15% durable writes. All 144,000 SETs per minute succeeded. These minutes are included in the [57 guarded restarts](remote-ssd.md#recovery-coverage). Reprocessing them adds no new restart or physical power-cut evidence.

Each remote row selects the slowest 8,160 GETs per minute from scheduled arrival to verified reply, with earlier slots winning ties. The local row uses **all** GETs at or above the original histogram floor of 47,185,920 ns in [four separate same-kernel tests](host-progress.md). There were no such GETs in the 14 remote minutes. Percentages divide summed time by summed elapsed time for the listed reads. Concurrent waits add together.

| Layout and cache | Reads | Blocked | Earlier GET work | Earlier SET work | Own RTT | Own work |
|---|---:|---:|---:|---:|---:|---:|
| 2 pages, 0 MiB | 65,280 | 76.25% | 4.62% | 56.81% | 23.36% | 14.64% |
| 512 pages, 0 MiB | 32,640 | 26.88% | 1.31% | 14.62% | 72.55% | 49.45% |
| 512 pages, 512 MiB | 16,320 | 1.15% | 0.01% | 0.06% | 97.92% | 2.87% |
| Local | 56,853 | 99.70% | 22.89% | 27.00% | 0.28% | 0.11% |

Blocked is the time waiting for earlier replies on the same connection. Earlier GET and SET work are separate lower bounds **within** that time. They include the owner queue and any storage operations before the result is ready. They exclude time before the client sent the request, TLS input, parsing and output. Own RTT is from this GET's dispatch until the client checked its reply. Own work is a lower bound **within** that RTT. The remaining elapsed time outside blocked and own RTT is client dispatch delay after the connection was free. Use the [stage analysis](maintenance-queue.md#which-set-stages-held-up-the-slowest-reads) to separate descriptor writes, the queue, cleaning and the two durability barriers.

For the uncached path, prioritize the [descriptor write pattern](write-order.md), then the [time to serve a read after queueing](read-path-budget.md). Keep both durability barriers. A different reactor could change queueing, polling and TLS behavior. These results do not establish that moving to Seastar would fix the delays.

## All long GET round trips

Count a stage only when its lower bound exceeds half of that GET's RTT. Before runs from client dispatch to server admission after parsing. Work runs from admission until the result is ready. Reply includes returning the result to the connection owner and completing the server send, clipped at client finish. After runs from send completion to client verification. Unresolved covers both split delays and insufficient timing precision. Rate is an allowance for variation in the relative rate of two monotonic clocks, with no steps. It is a sensitivity test.

| Layout and cache | Rate | GET RTT ≥1 ms | Before | Work | Reply | After | Unresolved |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2 pages, 0 MiB | 5% | 27,716 | 480 | 26,770 | 85 | 202 | 179 |
| 2 pages, 0 MiB | 1% | 27,716 | 489 | 26,778 | 93 | 205 | 151 |
| 512 pages, 0 MiB | 5% | 10,925 | 267 | 10,366 | 14 | 142 | 136 |
| 512 pages, 0 MiB | 1% | 10,925 | 270 | 10,371 | 14 | 148 | 122 |
| 512 pages, 512 MiB | 5% | 111 | 55 | 0 | 0 | 34 | 22 |
| 512 pages, 512 MiB | 1% | 111 | 58 | 0 | 0 | 34 | 19 |
| Local | 5% | 21,934 | 6,332 | 8,208 | 2,828 | 1,705 | 2,861 |
| Local | 1% | 21,934 | 6,377 | 8,540 | 3,036 | 1,744 | 2,237 |

At 5%, 37,136 of 38,641 uncached millisecond GETs spent most of the round trip in work. This classification does not distinguish an owner waiting in a queue from a physical storage delay. In the fully cached minutes, 3,552 of the 3,972 GET round trips reaching 250 µs lack a provable single majority at 5%. The clear result for the millisecond tail cannot be extrapolated to all deadline misses.

### Did the same threads serve other connections?

| Cache | Majority outside | One side | Client thread | Server thread | Both |
|---|---:|---:|---:|---:|---:|
| Uncached | 1,293 | 1,091 | 1,052 | 747 | 734 |
| Cached | 111 | 89 | 87 | 55 | 53 |

These counts use only remote GETs with RTT at least 1 ms at the 5% allowance. Majority outside allows time before admission and after send to combine. One side requires one of them to account for more than half the RTT by itself. The last three columns use that subset. For 53 of the 89 cached GETs with a known side, the same client polling thread dispatched another request and the same server connection thread admitted another request during the bounded delay. Neither thread was continuously stopped for that whole delay. The evidence cannot distinguish host networking, the route, TLS or socket scheduling.

On the client clock, anchor the bounded wait at dispatch or end it at verification. On the server clock, use the same duration divided by 1.05 and rounded down, ending at admission or beginning at send completion. Count only events strictly within those intervals. The two observations need not be simultaneous. Silence in a short interval cannot establish that a thread stopped.

## Can the five-second pattern explain the original bursts?

Combine overlapping GET and SET round trips of at least 1 ms when a strict majority is outside admission through send, using the 5% lower bound. Keep each group's first dispatch and count it once if another group begins in the same trial within 4 ms of the stated spacing, including the lower edge and excluding the upper edge. Skipped cycles do not count as a match. The spacing was first noticed in the two cached recordings. The other twelve recordings test whether it also appears with caching disabled. The comparison columns have equal widths. This exploratory comparison does not identify a timer, a host or a particular service.

| Cache | Minutes | Groups | 4.908 s | 5.000 s | 5.008 s | 5.108 s |
|---|---:|---:|---:|---:|---:|---:|
| Uncached | 12 | 469 | 4 | 5 | 27 | 3 |
| Cached | 2 | 31 | 0 | 1 | 10 | 0 |

The first original burst covers arrivals in second 2. Allowing even its longest GET to start at the very end gives a latest finish of 2.091469960 s. The sixth covers arrivals in second 49, giving a possible interval from 48 s to 49.110537740 s. An event inside a GET from each burst would therefore need a separation of **45.908530040–48.110537740 s**. Nine intervals of at most 5.012 s span at most 45.108 s. Ten of at least 5.004 s span at least 50.040 s. Even allowing skipped cycles, one sequence with that spacing cannot hit both. A different interval, missing ticks with an additional delay, or a queue persisting after the event remain possible.

## Clock bounds and verification

Every exchange constrains the mapping from server time to client time. Server admission cannot precede client dispatch and the result must be ready by client verification. The server may finish its send call **after** the client has received the bytes. The analyzer never uses send completion as a deadline for the clock fit.

For rate allowance r percent and a separation d on the server clock, the unknown offset can change by at most r × |d| / 100. Propagate each lower constraint from admission in both directions, taking the strongest lower bound at each timestamp. Do the same for the negated upper constraints from result readiness. Reject the trial if the lower envelope violates any upper constraint. Internally the calculation uses integer hundredths of a nanosecond. Durations round down only after the fit.

For each exchange use the earliest possible admission and latest possible send to bound the two outside portions separately. A second bound subtracts the longest possible admission-to-send duration from the round trip, without requiring the resulting outside time to be on a specific side. Shorten the admission-to-ready span by the rate allowance. Shorten the ready-to-send span in the same way and cap it by the remaining time from latest possible readiness to verification. Leave unassigned time in a separate bucket.

A later GET on a connection cannot be sent before the earlier exchange finishes. Charge overlap only after that GET becomes due. Move each minimum server interval as early as allowed by the preceding minimum durations. This minimizes its overlap with all later arrivals. End the minimum after-send interval at verification. The analyzer reconciles all charges with the saved per-operation waiting totals and the slowest 1% in each recording.

For the four local minutes, the [socket recorder](socket-endpoints.md) supplies the actual clock offset independently for 3,840,000 exchanges. The analyzer checks that each fitted range contains that offset and that the charges do not exceed direct measurements. For the 56,853 reads reaching the original bin, the measured share of elapsed time during prior admission-to-ready intervals was 52.74%. The conservative 5% calculation recovers 49.89%. This checks the method under a shared clock. It cannot verify the rate of the two remote clocks.

## Reproduction

The saved summary includes the raw recording digests, the duration and majority counts and a compact record of each qualifying external delay. The fields in each outside row are slot, dispatch relative to workload start, RTT, server duration, minimum before, minimum after, connection owner, dispatches on the same client thread and admissions on the same server thread. Times are nanoseconds. Null counts indicate no proven side.

```sh
python3 -B ci/exchange_bounds.py --results docs/results/exchange-bounds.jsonl
python3 -B tests/exchange_bounds_results.py
```

Regenerating the summaries requires the original private recording directories, each containing the case directories. Use the [host trial order](host-progress.md#reproduction) for the last four. The [regression test](../tests/exchange_bounds_results.py) also compares the clock calculation with exhaustive bounds and simulated changing rates.

```sh
python3 -B ci/exchange_bounds.py --collect gce-pcie-maintenance "$MAINT" > bounds.jsonl
python3 -B ci/exchange_bounds.py --collect gce-pcie-commands "$COMMANDS" >> bounds.jsonl
python3 -B ci/exchange_bounds.py --collect gce-rotation "$ROTATION" >> bounds.jsonl
python3 -B ci/exchange_bounds.py --collect gce-cache "$CACHE" >> bounds.jsonl
python3 -B ci/exchange_bounds.py --collect docker-host-progress "$HOST2" "$CONTROL2" "$CONTROL5" "$HOST5" >> bounds.jsonl
python3 -B ci/exchange_bounds.py --results bounds.jsonl
```
