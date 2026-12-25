# Can slow replies alone put GET p99 above 47 ms?

**Yes, in 10 of 11 local minutes.** We replayed the arrival schedule keeping only intervals of at least 5 ms from first send attempt through verified reply. All other work took zero time. In 10 minutes enough GETs still reached 47.186 ms to put p99 there. That includes all four [cleaner comparisons](record-packing.md) and two of the three minutes without any cleaning.

Keeping only the slow **GET** reply intervals was enough to break the **250 µs** target in the same 10 minutes. Slow SET replies alone did so in four minutes. The next measurement should trace both commands across the client, network, owner and storage target. Making SETs instantaneous in an actual system could also shorten GETs that were blocked by writes. The replay keeps measured GET costs fixed and cannot predict that effect.

[Four longer runs](spare-space.md#how-much-of-a-slow-reply-overlapped-a-gap) added server polling clocks. Across those runs 55.4% of slow reply time coincided with a gap of at least 250 µs on at least one server owner. The replay compares dropping a whole affected reply with subtracting only the overlap.

## Recorded workload

The [four cleanup runs](record-packing.md), [six packed append trials](append-packing.md) and [larger client test](sparse-acks.md) used a shared ARM64 VM with a RAM-backed SPDK NVMe/TCP target. All used 16 TLS connections with one outstanding exchange each. Each minute scheduled 815,808 GETs and 144,192 SETs at 16,000 commands/s. Below, p99 and late counts come from the original measurements. The last two columns count individual reply intervals of at least 5 ms.

| Run | Keys | Cleaning commits | GET p99 ms | Late GETs | Slow GET replies | Slow SET replies |
|---|---:|---:|---:|---:|---:|---:|
| groups | 4,194,304 | 510,066 | 812.646 | 181,689 | 2,933 | 2,409 |
| records | 4,194,304 | 372,921 | 514.327 | 97,620 | 1,171 | 685 |
| records-repeat | 4,194,304 | 371,632 | 603.980 | 109,929 | 1,400 | 720 |
| groups-repeat | 4,194,304 | 523,288 | 402.129 | 101,579 | 1,219 | 946 |
| control | 4,194,304 | 151,136 | 1119.879 | 108,031 | 1,690 | 745 |
| packed | 4,194,304 | 0 | 589.300 | 94,751 | 2,002 | 945 |
| packed-repeat | 4,194,304 | 0 | 95.420 | 38,307 | 457 | 227 |
| control-repeat | 4,194,304 | 157,316 | 780.141 | 96,470 | 1,455 | 781 |
| small | 4,194,304 | 538,888 | 619.708 | 98,627 | 1,059 | 788 |
| expanded | 6,553,600 | 562,975 | 1018.167 | 143,360 | 1,809 | 1,287 |
| sparse | 8,650,752 | 0 | 983.564 | 109,148 | 1,740 | 795 |

The [client](../tools/poll_watch.hpp) recorded each exchange that took at least 5 ms from when the connection became available for that request until completion. This includes every reply interval of at least 5 ms, since the first send attempt can only occur after the connection is available. Reply time includes client polling and verification, transport, server work and storage. No server timestamps enter this calculation.

## What can break the 250 µs target?

Every column from “All slow replies” onward is a separate replay. Entries count GETs at or above the cut, including requests behind slow exchanges. The limit is **8,158 GETs per minute**. The GET and SET columns keep only slow reply times for the indicated command. The duration columns divide replies at exactly 47,185,920 ns, the lower edge of the [original remote p99 bin](remote-ssd.md#which-gets-waited-the-entire-47-ms-before-send). The last column keeps only slow replies whose full exchange had less than 5 ms of continuous overlap with any recorded gap on the assigned client worker during the schedule.

| Run | Cut | All slow replies | GET only | SET only | 5 to <47 ms | ≥47 ms | Without matching gap |
|---|---:|---:|---:|---:|---:|---:|---:|
| groups | 250 µs | 45,714 | 25,912 | 19,586 | 41,961 | 3,697 | 34,709 |
| records | 250 µs | 16,066 | 10,635 | 5,326 | 12,798 | 3,263 | 10,941 |
| records-repeat | 250 µs | 18,260 | 12,612 | 5,577 | 15,964 | 2,305 | 11,198 |
| groups-repeat | 250 µs | 21,076 | 12,268 | 8,645 | 17,943 | 3,081 | 15,798 |
| control | 250 µs | 28,562 | 20,777 | 7,652 | 18,368 | 10,161 | 15,599 |
| packed | 250 µs | 33,189 | 22,911 | 10,032 | 25,480 | 7,673 | 22,143 |
| packed-repeat | 250 µs | 7,365 | 4,362 | 2,962 | 5,230 | 2,102 | 3,758 |
| control-repeat | 250 µs | 22,210 | 14,774 | 7,323 | 19,042 | 3,120 | 13,987 |
| small | 250 µs | 18,421 | 10,863 | 7,505 | 13,416 | 4,975 | 10,537 |
| expanded | 250 µs | 29,594 | 17,367 | 12,148 | 24,286 | 5,322 | 20,480 |
| sparse | 250 µs | 28,467 | 20,639 | 7,732 | 20,810 | 7,648 | 17,766 |

With record packing enabled, the slow GETs alone left 10,635 and 12,612 GETs over budget. Slow SETs alone left 5,326 and 5,577. Even after dropping every slow exchange with a matching worker gap, the two runs still had 10,941 and 11,198 late GETs. A worker can continue polling while waiting for another thread or for I/O. The gap check cannot exclude shorter pauses or delays elsewhere.

## What can build a 47 ms queue?

| Run | Cut | All slow replies | GET only | SET only | 5 to <47 ms | ≥47 ms | Without matching gap |
|---|---:|---:|---:|---:|---:|---:|---:|
| groups | 47 ms | 13,732 | 7,047 | 2,558 | 8,923 | 2,697 | 1,612 |
| records | 47 ms | 8,818 | 3,961 | 873 | 3,112 | 2,100 | 491 |
| records-repeat | 47 ms | 9,664 | 5,856 | 1,244 | 6,751 | 1,389 | 1,093 |
| groups-repeat | 47 ms | 12,857 | 4,777 | 2,161 | 8,945 | 1,684 | 6,021 |
| control | 47 ms | 17,804 | 12,681 | 3,160 | 6,729 | 9,531 | 4,868 |
| packed | 47 ms | 20,709 | 11,819 | 2,812 | 12,128 | 6,285 | 10,016 |
| packed-repeat | 47 ms | 2,483 | 770 | 1,026 | 407 | 1,451 | 72 |
| control-repeat | 47 ms | 13,480 | 7,261 | 2,966 | 9,731 | 1,907 | 3,226 |
| small | 47 ms | 9,972 | 4,777 | 2,856 | 3,374 | 4,011 | 476 |
| expanded | 47 ms | 16,124 | 8,214 | 4,606 | 10,518 | 4,522 | 5,729 |
| sparse | 47 ms | 17,616 | 12,160 | 2,065 | 9,404 | 6,987 | 6,911 |

In the two whole-group controls, even retaining **only replies between 5 ms and the 47 ms cut** left 8,923 and 8,945 GETs above that cut. All individual replies in those replays were shorter than the threshold. Several delays on the same connection can compound before it catches up. Keeping only replies at or above 47 ms produced 2,697 and 1,684 such GETs. Outcomes from separate columns cannot be added because each replay changes when the connection is next available.

Two runs with room to spare at 4,194,304 keys illustrate how much the result can vary. In `packed`, 20,709 GETs reached 47 ms with only slow replies retained. In `packed-repeat`, just 2,483 did. Both had zero cleaning commits and still failed the measured 250 µs target. Keeping fewer costs yields a lower bound. A count below budget does not establish that the real workload would pass.

## Why this gives a lower bound

Number slots from zero. The due time is the slot number times 62,500 ns. Each connection gets one slot every millisecond. For each connection in isolation, start with a finish time of zero. For each scheduled request use

```text
ready  = max(due, previous finish)
finish = ready + retained reply duration
GET latency = finish − due
```

The original exchange adds both dispatch work after it is ready and time from send attempt to verified reply. The replay drops that dispatch work and either keeps the reply interval or sets it to zero. Since the maximum is monotone, each replay finish is at or before the measured finish. This avoids charging a previous request's queueing delay twice. It holds for this recorded sequence of costs. It cannot identify which subsystem delayed a reply or reconstruct the [first remote 47 ms event](remote-ssd.md#what-caused-the-47-ms-tail).

The [report](../ci/reply_floor.py) checks each stream digest, arrival counts and exchange history. It regenerates the GET and SET choices on each connection. Between retained slots it counts GETs whose due times precede the previous finish by at least the cut, including the retained slot and stopping before the next one. The [regression test](../tests/reply_floor.py) compares these counts with a direct replay of every slot in all 11 minutes. It also checks exact thresholds, random schedules, duplicate slots and all three tables above.

```sh
python3 -B ci/reply_floor.py
python3 -B tests/reply_floor.py
```

These checks use the archived client logs. They require neither a running server nor SPDK.
