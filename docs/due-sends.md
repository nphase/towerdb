# Sending ready commands before retries

TowerDB's [load generator](../tools/latency.cpp) can test whether sending ready requests earlier helps scheduled GET latency. The default is still round robin. In [earlier measurements](client-cpu.md#seconds-6-through-11), workers spent at least 250 µs on other connections while 993 prepared GETs waited to send.

**Keep round robin as the default.** Priority reduced late GETs by 68.3% in [one valid comparison](#reversing-all-eight-positions), but missed 19 of 64 one-second targets. The other three series missed sampling boundaries. In the [complete traces](#recording-all-16-seconds), 98.9% of GETs reaching 47.186 ms had already waited that long for the previous reply. Repeat on independent hosts before changing client defaults.

In a [later paired comparison](attempt-cpu.md) with a clock sample around each transfer attempt, prioritizing due sends improved scheduled GET p99 in every traced pair. It improved p99 in only one of four untraced pairs. Neither policy met the target every second.

## What changes

Both policies use 20 persistent TLS connections, one outstanding request per connection and two pinned workers. G prepares the values on a third CPU shared with the reporter. T uses the same producer and [plans the socket order](../tools/due_sends.hpp) once at the start of each worker sweep. T moves at most two already due and prepared commands ahead of the first pending exchange. Earlier sockets stay in place. All retries stay in their original relative order, including partial writes. Every active socket still gets a visit in every full sweep. The bound is on visits. It puts no wall time limit on a TLS call or a host pause.

The original arrival times, key choices, wire protocol, storage settings and durability remain unchanged. A request that becomes due during a sweep can still go out on its ordinary visit. The additional scan and clock read cost time even when no socket changes position. The client records actual promotions for each worker. A sweep moving two requests counts once in both `turns` and `doubles`. The [verifier](../tools/stream_check.py) reconciles their sum against the promoted GETs and SETs and checks each worker's offered mix. The totals cover the whole run and cannot identify individual promoted commands.

## Interrupted comparison

[The first attempt](results/reclaim-reads/due-timeout) ran on a shared Linux guest with a local RAM-backed SPDK NVMe/TCP target, four native storage owners and 16,000 records. Each 16-second run offered 3,000 operations/s, with two six-second 85/15 periods around four seconds of continuous reads. Each value was 8 KiB. Keys were eight bytes. We restored the same starting files between trials. Host load varied sharply. Use the two completed controls to check operation counts and recovery. They do not establish a speedup.

| Trial | Traced | GETs moved | SETs moved | GET p99 ms | Dispatch ms | Round trip ms | SET p99 ms | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | no | — | — | 515.375 | 508.559 | 15.417 | 217.580 | 14,917 | 16 |
| 2-T | no | 2,248 | 325 | 170.656 | 165.413 | 7.766 | 197.132 | 12,341 | 16 |

Both completed runs accepted all 5,400 durable SETs and checked all 16,000 IDs after restart. GET p99 starts at scheduled arrival. Dispatch and round trip are separate p99s and need not add up. Every second missed the 250 µs GET target.

**The third trial failed.** The client [timed out](results/reclaim-reads/due-timeout/3-T/timeout.txt) on SET 5,837 for key 99,999,998,436. Dispatch was already 4.793 seconds late. After sending the request, the client reported another 5.000 seconds without progress. The [sealed prefix](results/reclaim-reads/due-timeout/3-T/stream.txt) contains 6,177 complete replies, including 921 acknowledged SETs. Nineteen commands had no verified reply. The timeout occurred before the selected capture window, so the cause of the stall is unknown.

After server and target exit, the [cold scan](results/reclaim-reads/due-timeout/3-T/interrupted.json) checked all 16,000 IDs. It found 15,941 live values and 59 expected absences. **All 11 unresolved SETs, including the timed-out one, had the attempted value.** Their outcomes remain separate from the acknowledged count. The four namespaces recorded no recovery writes. This exercises process restart on the same software target. Physical power loss remains untested.

## Reversing all eight positions

[This series](results/reclaim-reads/due-reverse) used [c50dd46](https://github.com/nphase/towerdb/commit/c50dd46a5fae0f8312e0fd57ac861b135c68a82f). T took the first and seventh positions that failed in the two earlier series. Both policies passed the phase checks this time, including verification that cleaning finished before writes resumed. A quieter host coincided with much shorter delays across both policies. The reversal alone cannot explain the change.

Each trial checked 16,000 IDs after restart and accepted all 5,400 durable SETs. Within each of the four pairs, **T had lower scheduled GET and SET p99 and fewer late GETs**. Over 170,400 GETs per policy, G missed 7,251 deadlines (4.26%) and T missed 2,295 (1.35%). T promoted just 325 GETs and 55 SETs. These counters cover the full schedule. They do not show that a particular promotion prevented a later queue.

T missed **19 of 64** one-second p99 targets and G missed **26 of 64**. In the third pair T missed six seconds to G's three despite having the lower overall p99. Only 1-T met the full-run target at 187.647 µs and its worst second still reached 2.658 ms. No run met the deadline in every second.

| Trial | Traced | GETs moved | SETs moved | GET p99 ms | Dispatch ms | Round trip ms | SET p99 ms | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-T | no | 17 | 4 | 0.188 | 0.000 | 0.184 | 0.364 | 279 | 3 |
| 2-G | no | — | — | 0.280 | 0.006 | 0.267 | 0.599 | 525 | 6 |
| 3-G | yes | — | — | 23.986 | 19.464 | 2.912 | 39.518 | 2,444 | 8 |
| 4-T | yes | 171 | 28 | 0.550 | 0.013 | 0.378 | 1.896 | 679 | 5 |
| 5-G | no | — | — | 18.088 | 13.615 | 2.572 | 28.410 | 2,010 | 3 |
| 6-T | no | 69 | 10 | 0.381 | 0.007 | 0.345 | 0.700 | 662 | 6 |
| 7-T | yes | 68 | 13 | 0.356 | 0.003 | 0.332 | 0.822 | 675 | 5 |
| 8-G | yes | — | — | 43.385 | 38.535 | 2.806 | 60.031 | 2,272 | 9 |

| Trial | Prior reply | Ready GETs delayed | Ready p99 µs | GET reply p99 µs | SET reply p99 µs | GET gaps | SET gaps | Long GETs | Inherited | Storage |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3-G | 13 | 53 | 18.0 | 1,452.0 | 580.6 | 111 | 1 | 0 | 0 | 0 |
| 4-T | 0 | 5 | 3.0 | 212.5 | 243.5 | 5 | 1 | 0 | 0 | 0 |
| 7-T | 0 | 2 | 0.5 | 156.9 | 376.8 | 0 | 1 | 0 | 0 | 0 |
| 8-G | 0 | 0 | 0.6 | 151.0 | 283.1 | 0 | 0 | 0 | 0 | 0 |

| Trial | Command | Samples | After ready | After send | Between visits | Other attempts | First attempts | Later attempts |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 3-G | GET | 17,100 | 113 | 30 | 21 | 14 | 3 | 10 |
| 3-G | SET | 900 | 1 | 0 | 0 | 0 | 0 | 0 |
| 4-T | GET | 17,100 | 13 | 0 | 0 | 0 | 0 | 0 |
| 4-T | SET | 900 | 0 | 0 | 0 | 0 | 0 | 0 |
| 7-T | GET | 17,100 | 1 | 0 | 0 | 0 | 0 | 0 |
| 7-T | SET | 900 | 2 | 0 | 0 | 0 | 0 | 0 |
| 8-G | GET | 17,100 | 1 | 0 | 0 | 0 | 0 | 0 |
| 8-G | SET | 900 | 0 | 0 | 0 | 0 | 0 | 0 |

**What the trace missed.** In seconds 6 through 11, G had 53 ready GETs wait at least 250 µs and T had seven. There were 111 long gaps between attempts on outstanding GETs with G and five with T. All 111 came from one run. In the full logs, GETs reached 47.186 ms in second 1 of 3-G, seconds 13 and 14 of 5-G, and second 5 of 8-G. None of those seconds had a trace. In 8-G the fifth second had 87.818 ms scheduled GET p99 and 84.935 ms dispatch p99. The recorded six seconds of that trial had no long gaps on pending GETs. The trace cannot explain that earlier burst.

## Recording all 16 seconds

**Sixty queues accounted for all 5,309 GETs at or above 47.186 ms.** Each queue starts with a command on a free connection and ends when the previous reply no longer delays the next scheduled arrival. In [the complete recordings](results/reclaim-reads/due-full), 5,251 of those GETs had already waited that long for the preceding command. The current GET's own read took that long in 45 cases. Of the 5,309 long GETs, 4,169 belonged to queues that started with a GET and 1,140 to queues that started with a SET. These counts describe queue membership. They cannot assign all delay to the first command.

This series returned to the original order. We recorded **192,000** consecutive exchanges across four complete runs, including 170,400 GETs. The other four runs omitted tracing. All eight runs completed 5,400 durable writes and 16,000 restart checks each. The first control's last mixed reply arrived 15.366 ms after sampling started, invalidating the policy comparison. The recorded requests still let us replay the delays from empty connections through the last reply.

**How much waiting could one change explain?** In 3-T, removing all recorded owner queues in [replay](../ci/live_queue_replay.py) left GET p99 at 291.504 ms, down from 385.352 ms. Removing time overlapping gaps in SPDK target polling during server service left 84.017 ms. Separately removing measured client worker gaps left 69.599 ms. Both processes shared one guest. The two gap estimates can cover the same pause. In the same trial, the longest storage read took 114.027 ms and its entire interval overlapped recorded target gaps. That does not distinguish an unscheduled poller from a poller doing other work.

The last table keeps every scheduled arrival, advances completion on the same connection when a delay is removed and preserves the other measured costs. All server service covers admission through readiness. Even removing every round trip from 3-T left 1.567 ms p99 from dispatch and the queues it induced. Only after also removing measured dispatch gaps did this optimistic replay fall below 250 µs. This is a sensitivity test. No measured 3-T run achieved that latency.

<details>
<summary>Full schedules, queue origins and replay estimates</summary>

**Rejected comparison.** These are individual observations only.

| Trial | Failed check | Reply overrun ms | Controller overrun ms |
|---|---|---:|---:|
| 1-G | wrong sample time or SET prefix | 15.366 | 0.000 |

| Trial | Traced | GETs moved | SETs moved | GET p99 ms | Dispatch ms | Round trip ms | SET p99 ms | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | no | — | — | 715.129 | 708.837 | 32.539 | 243.270 | 19,578 | 16 |
| 2-T | no | 496 | 92 | 15.892 | 9.830 | 2.054 | 29.786 | 2,641 | 13 |
| 3-T | yes | 4,907 | 852 | 385.352 | 380.109 | 16.384 | 400.556 | 11,330 | 16 |
| 4-G | yes | — | — | 95.814 | 89.391 | 5.734 | 122.290 | 2,688 | 6 |
| 5-T | no | 992 | 28 | 42.795 | 36.766 | 4.948 | 1.090 | 3,026 | 8 |
| 6-G | no | — | — | 0.404 | 0.001 | 0.245 | 1.755 | 517 | 4 |
| 7-G | yes | — | — | 0.149 | 0.001 | 0.143 | 0.230 | 222 | 3 |
| 8-T | yes | 95 | 12 | 0.422 | 0.001 | 0.385 | 1.329 | 604 | 4 |

| Trial | Prior reply | Ready GETs delayed | Ready p99 µs | GET reply p99 µs | SET reply p99 µs | GET gaps | SET gaps | Long GETs | Inherited | Storage |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3-T | 6,098 | 1,029 | 1,012.7 | 16,351.2 | 72,089.6 | 3,839 | 1,049 | 4,626 | 4,590 | 36 |
| 4-G | 1,429 | 284 | 127.1 | 5,636.1 | 9,584.6 | 992 | 146 | 683 | 661 | 9 |
| 7-G | 91 | 40 | 0.5 | 131.3 | 209.7 | 74 | 16 | 0 | 0 | 0 |
| 8-T | 41 | 42 | 0.9 | 371.7 | 1,269.8 | 92 | 17 | 0 | 0 | 0 |

| Trial | Command | Samples | After ready | After send | Between visits | Other attempts | First attempts | Later attempts |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 3-T | GET | 42,600 | 2,648 | 1,219 | 793 | 624 | 86 | 544 |
| 3-T | SET | 5,400 | 573 | 249 | 138 | 114 | 20 | 100 |
| 4-G | GET | 42,600 | 820 | 295 | 199 | 174 | 25 | 156 |
| 4-G | SET | 5,400 | 89 | 28 | 13 | 11 | 0 | 11 |
| 7-G | GET | 42,600 | 56 | 17 | 13 | 6 | 2 | 4 |
| 7-G | SET | 5,400 | 10 | 3 | 1 | 0 | 0 | 0 |
| 8-T | GET | 42,600 | 169 | 30 | 27 | 23 | 8 | 22 |
| 8-T | SET | 5,400 | 41 | 3 | 2 | 2 | 1 | 1 |

| Trial | Queues | GET at front | SET at front | Peak read slot | Read ms | Target gaps ms |
|---|---:|---:|---:|---:|---:|---:|
| 3-T | 40 | 3,588 | 1,038 | 12,597 | 114.027 | 114.027 |
| 4-G | 20 | 581 | 102 | 2,895 | 73.734 | 70.408 |
| 7-G | 0 | 0 | 0 | 47,031 | 13.545 | 12.773 |
| 8-T | 0 | 0 | 0 | 15,427 | 3.879 | 3.314 |

| Trial | Time removed | GET p99 ms | Late GETs | Long GETs |
|---|---|---:|---:|---:|
| 3-T | None | 385.352 | 11,330 | 4,626 |
| 3-T | All owner queues | 291.504 | 10,716 | 2,410 |
| 3-T | Target gaps during service | 84.017 | 9,821 | 726 |
| 3-T | Client worker gaps | 69.599 | 10,109 | 856 |
| 3-T | All server service | 59.310 | 6,019 | 511 |
| 3-T | All round trips | 1.567 | 1,173 | 21 |
| 3-T | Round trips and dispatch gaps | 0.220 | 357 | 0 |
| 4-G | None | 95.814 | 2,688 | 683 |
| 4-G | All owner queues | 37.814 | 2,599 | 354 |
| 4-G | Target gaps during service | 6.898 | 2,407 | 29 |
| 4-G | Client worker gaps | 10.453 | 2,487 | 104 |
| 4-G | All server service | 5.194 | 1,659 | 20 |
| 4-G | All round trips | 0.149 | 333 | 0 |
| 4-G | Round trips and dispatch gaps | 0.079 | 103 | 0 |
| 7-G | None | 0.149 | 222 | 0 |
| 7-G | All owner queues | 0.147 | 220 | 0 |
| 7-G | Target gaps during service | 0.148 | 216 | 0 |
| 7-G | Client worker gaps | 0.146 | 197 | 0 |
| 7-G | All server service | 0.079 | 139 | 0 |
| 7-G | All round trips | 0.001 | 45 | 0 |
| 7-G | Round trips and dispatch gaps | 0.001 | 24 | 0 |
| 8-T | None | 0.422 | 604 | 0 |
| 8-T | All owner queues | 0.410 | 592 | 0 |
| 8-T | Target gaps during service | 0.385 | 580 | 0 |
| 8-T | Client worker gaps | 0.389 | 582 | 0 |
| 8-T | All server service | 0.230 | 408 | 0 |
| 8-T | All round trips | 0.001 | 44 | 0 |
| 8-T | Round trips and dispatch gaps | 0.001 | 8 | 0 |

</details>

## Two rejected comparisons

**Keep round robin as the default.** The [first eight runs](results/reclaim-reads/due-boundary) and [the full repeat](results/reclaim-reads/due-repeat) both failed the sampling checks. We cannot say which policy was faster. Each used [e034f34](https://github.com/nphase/towerdb/commit/e034f346f746d2ed4017bffcf751804150d06f31) and a fresh 16,000-key population. Each restored the same image within that series. T moved 58,740 commands across the two series. All 86,400 durable SETs succeeded. All 16 restarts agreed on 15,661 live records and 339 expected absences, for 256,000 ID checks. The client missed the GET target in all 256 seconds. Of 681,600 scheduled GETs, 371,792 took at least 250 µs.

**What caused the long GETs here?** The eight traces matched 144,000 requests, including 136,800 GETs. Of the 10,841 GETs reaching the original SSD threshold, **10,332 (95.3%)** had already waited that long for the previous reply on the same socket. Only 56 had an individual storage read that long. A slow exchange can delay many subsequent requests. These timings show how the queue spread across later arrivals on a shared software target. They cannot identify the initiating stall on the original SSD.

**Which client work coincided with the delays?** We found 8,291 GETs with at least 250 µs between the server returning from send and the client finishing the reply, even allowing for clock differences. For 5,390 of those, a single gap between client visits contained that much time after the send. In 4,285 cases we could account for at least 250 µs of that gap with recorded attempts on other sockets on the same worker. Later attempts met that threshold for 3,833 GETs and initial attempts for 490. The categories can overlap. Changing the order of new sends alone leaves repeat visits on other sockets in the same order.

**Why both series failed.** In both, the first and seventh trials were round robin. In the first series, the first controller measurement finished after the read-only phase, and a mixed reply in trial seven arrived after the first sample. In the second series, both trials still had mixed replies outstanding at the first observation. The first controller measurement also ran late. The tables report positive overruns relative to the first sample and the scheduled end of the read-only phase. No trial was dropped. All timings below are descriptive. The [normal verifier](../ci/read_interval.py) rejects both sets.

The [reversed series](#reversing-all-eight-positions) kept the arrival schedule, fixed thresholds and four untraced controls. The next test on independent hosts should distinguish time off CPU from active TLS and TCP work during repeat socket attempts.

### First series

<details>
<summary>All eight trials and four selected windows</summary>

**Rejected comparison.** These are individual observations only.

| Trial | Failed check | Reply overrun ms | Controller overrun ms |
|---|---|---:|---:|
| 1-G | reads do not bracket cleanup | 0.000 | 264.429 |
| 7-G | wrong sample time or SET prefix | 6.810 | 0.000 |

| Trial | Traced | GETs moved | SETs moved | GET p99 ms | Dispatch ms | Round trip ms | SET p99 ms | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | no | — | — | 927.990 | 923.795 | 30.245 | 951.058 | 24,193 | 16 |
| 2-T | no | 6,437 | 1,020 | 635.437 | 631.243 | 14.402 | 661.651 | 21,497 | 16 |
| 3-T | yes | 3,725 | 407 | 67.240 | 61.080 | 13.238 | 80.609 | 18,472 | 16 |
| 4-G | yes | — | — | 20.742 | 14.926 | 5.906 | 28.574 | 12,482 | 16 |
| 5-T | no | 2,671 | 364 | 67.240 | 61.014 | 9.863 | 77.070 | 15,232 | 16 |
| 6-G | no | — | — | 355.467 | 351.273 | 14.303 | 379.585 | 17,730 | 16 |
| 7-G | yes | — | — | 347.603 | 340.787 | 11.944 | 378.536 | 18,599 | 16 |
| 8-T | yes | 4,606 | 435 | 159.646 | 153.092 | 15.434 | 86.114 | 18,946 | 16 |

| Trial | Prior reply | Ready GETs delayed | Ready p99 µs | GET reply p99 µs | SET reply p99 µs | GET gaps | SET gaps | Long GETs | Inherited | Storage |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3-T | 1,958 | 1,406 | 3,502.1 | 18,251.8 | 29,884.4 | 2,332 | 173 | 406 | 309 | 4 |
| 4-G | 176 | 516 | 1,204.2 | 3,690.5 | 8,175.6 | 636 | 58 | 0 | 0 | 0 |
| 7-G | 3,398 | 1,155 | 2,895.9 | 17,399.8 | 35,389.4 | 2,610 | 373 | 1,984 | 1,915 | 22 |
| 8-T | 2,341 | 1,267 | 3,551.2 | 18,055.2 | 5,685.2 | 2,389 | 53 | 1,034 | 979 | 17 |

| Trial | Command | Samples | After ready | After send | Between visits | Other attempts | First attempts | Later attempts |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 3-T | GET | 17,100 | 1,918 | 641 | 384 | 293 | 44 | 251 |
| 3-T | SET | 900 | 126 | 50 | 29 | 22 | 2 | 19 |
| 4-G | GET | 17,100 | 654 | 146 | 86 | 55 | 13 | 40 |
| 4-G | SET | 900 | 46 | 9 | 7 | 4 | 2 | 2 |
| 7-G | GET | 17,100 | 2,322 | 949 | 627 | 509 | 61 | 454 |
| 7-G | SET | 900 | 278 | 102 | 67 | 51 | 3 | 48 |
| 8-T | GET | 17,100 | 1,964 | 765 | 439 | 363 | 29 | 330 |
| 8-T | SET | 900 | 35 | 7 | 5 | 5 | 2 | 4 |

</details>

### Repeat

<details>
<summary>All eight trials and four selected windows</summary>

**Rejected comparison.** These are individual observations only.

| Trial | Failed check | Reply overrun ms | Controller overrun ms |
|---|---|---:|---:|
| 1-G | wrong sample time or SET prefix | 409.141 | 328.908 |
| 7-G | wrong sample time or SET prefix | 283.696 | 0.000 |

| Trial | Traced | GETs moved | SETs moved | GET p99 ms | Dispatch ms | Round trip ms | SET p99 ms | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | no | — | — | 887.095 | 881.852 | 44.302 | 927.990 | 39,552 | 16 |
| 2-T | no | 2,782 | 153 | 178.520 | 171.704 | 9.716 | 10.945 | 16,532 | 16 |
| 3-T | yes | 7,975 | 1,096 | 457.179 | 451.412 | 20.808 | 470.286 | 25,395 | 16 |
| 4-G | yes | — | — | 232.260 | 225.706 | 14.909 | 36.831 | 20,414 | 16 |
| 5-T | no | 13,421 | 1,947 | 833.618 | 829.424 | 38.994 | 858.784 | 31,494 | 16 |
| 6-G | no | — | — | 223.347 | 217.580 | 21.758 | 233.308 | 25,409 | 16 |
| 7-G | yes | — | — | 1432.355 | 1428.161 | 39.059 | 1468.006 | 35,568 | 16 |
| 8-T | yes | 10,613 | 1,088 | 383.779 | 376.963 | 23.101 | 98.042 | 30,277 | 16 |

| Trial | Prior reply | Ready GETs delayed | Ready p99 µs | GET reply p99 µs | SET reply p99 µs | GET gaps | SET gaps | Long GETs | Inherited | Storage |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3-T | 1,874 | 1,809 | 3,321.9 | 14,581.8 | 14,417.9 | 3,413 | 210 | 136 | 79 | 0 |
| 4-G | 3,307 | 1,829 | 3,547.1 | 21,233.7 | 9,044.0 | 4,363 | 82 | 1,186 | 1,147 | 4 |
| 7-G | 6,381 | 1,710 | 2,969.6 | 23,265.3 | 42,860.5 | 4,834 | 609 | 3,936 | 3,839 | 0 |
| 8-T | 5,698 | 2,092 | 4,833.3 | 21,528.6 | 22,380.5 | 5,493 | 291 | 2,159 | 2,064 | 9 |

| Trial | Command | Samples | After ready | After send | Between visits | Other attempts | First attempts | Later attempts |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 3-T | GET | 17,100 | 3,061 | 1,072 | 684 | 540 | 69 | 475 |
| 3-T | SET | 900 | 180 | 54 | 33 | 28 | 4 | 27 |
| 4-G | GET | 17,100 | 3,953 | 1,525 | 1,009 | 816 | 90 | 739 |
| 4-G | SET | 900 | 77 | 16 | 11 | 6 | 1 | 5 |
| 7-G | GET | 17,100 | 3,700 | 1,392 | 960 | 758 | 80 | 681 |
| 7-G | SET | 900 | 364 | 136 | 86 | 71 | 7 | 64 |
| 8-T | GET | 17,100 | 4,793 | 1,801 | 1,201 | 951 | 104 | 863 |
| 8-T | SET | 900 | 267 | 71 | 48 | 36 | 2 | 33 |

</details>

## Reading the measurements

The first table covers every scheduled command, including requests delayed past the end of their second. Dispatch runs from scheduled arrival to the first socket attempt. Round trip runs from that attempt through the checked reply. Both columns show GET p99. The two percentiles can describe different requests.

The next two tables cover only the selected seconds, including any backlog inherited from earlier seconds. Each recording contains 17,100 GETs and 900 SETs. The [report](../ci/due_sends_report.py) uses the following measures.

* **Prior reply** counts GETs waiting at least 250 µs from scheduled arrival for the preceding reply. **Ready GETs delayed** counts GETs that waited at least another 250 µs from the latest of scheduled arrival, completion of the preceding reply and command preparation. A request can meet both thresholds.
* **Reply p99** starts at the end of the call that finished writing the request and ends at reply verification. **Gaps** count commands whose longest interval between socket attempts lasted at least 250 µs and fell after that write. A longer gap during a partial write could hide a shorter one later.
* **Long GETs** reached 47.18592 ms from scheduled arrival, the lower edge of the [virtual PCIe p99 bin](remote-ssd.md). Of these, **Inherited** counts GETs whose prior reply consumed that much time and **Storage** counts GETs whose own read took at least that long from submission to callback. These conditions can overlap.

### When the client returned to the socket

The last table gives lower bounds. Each count requires at least 250 µs. The [clock calculation](../ci/reply_gaps.py) permits a 5% difference in rate and unrelated clock origins. For every captured GET and SET, the client's first attempt preceded server admission and server readiness preceded client completion. These constraints give the latest possible client time of each server event. The send call may return **after** the client receives the reply. We never require it to return first.

**After ready** and **After send** count commands with at least that much time left before client completion after the server had prepared the reply or returned from sending it, respectively. **Between visits** restricts the latter interval to the longest recorded gap between socket attempts after the request was written. **Other attempts** requires at least 250 µs of that overlap inside recorded attempts on other sockets on the same worker. **First attempts** counts overlaps starting at dispatch. **Later attempts** counts overlaps with calls starting strictly after dispatch. We retain only the longest attempt per command. A call can include time off CPU, and the server returning from send does not prove that bytes were available at the client.

## Reproduction

Use a fresh output directory in the isolated [live fixture](live-pair.md). For a single client, add `--prepare-values --due-sends` to a two-worker [live run](../tools/live_churn.py) with 20 ordinary sockets. For a matched comparison, use the commands below. Trials 3, 4, 7 and 8 record seconds 6 through 11 on both sides of the connection and on the software target. The other four omit request tracing.

```sh
TMPDIR=/dev/shm python3 -B /src/ci/live_hosts.py loopback /out/due \
  --order GTTGTGGT --even-pairs --window 6 11 --capture-cpu --capture-target
python3 -B /src/ci/due_sends_report.py /out/due GTTGTGGT
```

Reproduce the checked-in reverse order with `python3 -B ci/due_sends_report.py docs/results/reclaim-reads/due-reverse TGGTGTTG`. Use `--order TGGTGTTG` on both client and server for the opposite order. This swaps the policies in every position and keeps the same recording windows. For comparisons on [independent hosts](live-pair.md#run-the-diagnostic), both peers need the same order and capture options.

From the repository root, verify the completed pair and the separate recovery evidence.

```sh
python3 -B ci/due_sends_report.py docs/results/reclaim-reads/due-timeout GT
python3 -B tests/due_sends_test.py
python3 -B tests/interrupted_recovery.py
```

These commands reproduce the tables for the rejected series. The full recording uses `--window 1 16` in place of `--window 6 11`. Each checks the original stream, restart, matched requests and sampling errors. Each exits with status 1 after printing the observations. Without `--rejected`, the report stops at the first failed timing check.

```sh
python3 -B ci/due_sends_report.py docs/results/reclaim-reads/due-boundary GTTGTGGT --rejected
python3 -B ci/due_sends_report.py docs/results/reclaim-reads/due-repeat GTTGTGGT --rejected
python3 -B ci/due_sends_report.py docs/results/reclaim-reads/due-full GTTGTGGT --rejected
```
