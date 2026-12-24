# Where the client spent time during TLS retries

**Keep round robin as the default.** Giving due sends priority improved scheduled GET p99 in all four traced pairs and only one of four untraced pairs. The measurement adds two thread CPU clock reads and extra wall clock reads to every socket attempt. A change that looks good under that load needs independent confirmation with tracing off.

Six of 16 runs met the 250 µs GET p99 target overall. Every run missed at least one second. Across both orders, 96 of 256 seconds missed the target. The client verified all 86,400 SETs. After stopping both server and target, the restart checks matched all 256,000 key states across runs.

A [continuous 85/15 follow-up](poll-policy.md) measured aggregate worker CPU and tried bounded waits during TLS retries and idle periods. It includes the original schedule, cutoff backlog and recovery evidence for each run.

## A long queue while writes were quiet

All 109 **traced** GETs reaching the [original SSD threshold](remote-ssd.md#what-caused-the-47-ms-tail) occurred in [4-G of the first order](results/attempt-cpu/GTTGTGGT/4-G). They were due between 9.366 and 9.409 seconds, within the GET-only interval. By the time the preceding reply arrived, 76 had already waited at least 47,185,920 ns. The slowest GET, slot 28,119, took **78.081 ms** from its scheduled arrival. It waited 63.054 ms for its predecessor, then spent 14.970 ms from dispatch to verified reply.

The last SET reply of the first phase arrived at 5.9985 seconds. The owner snapshots around 9.001 and 9.505 seconds bracketed all 109 GETs through completion. The four owners reported the same publication state at both samples, including 50,297 pages written and 8,669 commit generations. No owner reported an active publication at either sample. No SETs were scheduled between 6 and 10 seconds. This reproduction shows a large backlog can form without intervening write publications. The original SSD incident lacks these clocks, and its initiating event remains unknown.

Each of the 109 scheduled-to-completion intervals overlapped at least 250 µs when both client workers were inside separate socket attempts and the storage target recorded a polling gap. The longest single shared interval was **16.264 ms**. This is simultaneous delay on three separate guest cores. It cannot identify which thread slowed first or separate guest work from a pause outside the VM. The other seven recordings also help interpret this result. Several had shared gaps without a single GET reaching 47.186 ms.

## How much CPU time was involved?

The eight instrumented runs covered 384,000 commands. A call to [advance](../tools/latency_connection.hpp) tries one nonblocking transfer. A successful partial transfer counts as progress. A retry returns without moving application bytes. Calls include timeout checks, TLS library and socket work, and any verification of received bytes. A successful TLS read can still leave more of a reply pending.

- The client made 22,060,154 retries. All were reads. The retries occupied 12.435 seconds across both workers and all eight recordings. At least 5.446 seconds were charged to the guest threads. The short calls leave substantial time unresolved by the clock margins.
- Of 344 commands whose longest attempt took at least 250 µs, 190 had a retry as that attempt. For 336, the guest charged at least 250 µs to the worker. None had a proven 250 µs outside the worker CPU clock. This does not rule out shorter off-CPU periods or unobserved host scheduling.
- Of those 344 long attempts, 186 overlapped a target polling gap for at least 250 µs. In 183, at least 250 µs of guest CPU time was charged inside that overlap. Guest thread accounting alone cannot establish the cost of the TLS code.
- After the payload and lane were ready, 639 GETs waited at least 250 µs for dispatch. For 306 of them, at least 250 µs overlapped charged time inside another socket's retained attempt. Retries alone accounted for that much overlap on 116.
- During the longest gap between visits to a socket, 205 GETs had at least 250 µs of waiting after the server returned from sending the reply. Another socket accounted for at least 250 µs of charged overlap in 97 cases, including 35 with that much in retries.

Counts of affected GETs can overlap. One delayed call may hold up multiple requests. Removing the measured time from every delayed request would count it more than once. The [earlier worker-gap evidence](client-cpu.md) and [queue replay](due-sends.md) cover complementary parts of the path.

## Experiment

Each order used the [paired Linux fixture](live-pair.md) on the same isolated ARM64 guest. The native server had four storage owners. A single target poller served four file-backed SPDK NVMe/TCP namespaces. The two client pollers and value producer used three other guest cores. All 20 connections used mutual TLS. The eight arms of each order began with copies of one verified image, a fixed placement and the same client schedule. Each arm had 16,000 eight-byte keys with 8 KiB values, a 100 ms expiry on selected SETs and 3,000 scheduled commands per second. The first and last six seconds were 85% GET and 15% SET. Four seconds of reads between them allowed outstanding writes, expiry and cleaning to finish. Overall percentiles include this read-only interval.

**G** prepares values in advance and polls sockets in round-robin order. **T** uses the same producer and [prioritizes up to two due sends](due-sends.md#what-changes). Trials 3, 4, 7 and 8 recorded all 48,000 commands along with server stages and target gaps. Trials 1, 2, 5 and 6 disabled those recordings. Compare adjacent pairs within each order. The orders are independent. The differences between controls and recordings can reflect both instrumentation and guest variability.

Each timing column ranks its own measurements, so percentiles do not add. Charged and off columns give separate lower bounds. Counts of long attempts retain one per command. The GET phase table counts intervals reaching 250 µs. The last table uses the intersecting time on both workers and the target, summed once across the timeline. Slow GETs count scheduled-to-completion intervals overlapping that intersection by at least 250 µs. The original bin floor is shown rounded to 47.186 ms.

### First order

| Trial | Traced | GET p99 ms | Dispatch p99 ms | RTT p99 ms | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|
| 1-G | no | 0.234 | 0.002 | 0.228 | 368 | 4 |
| 2-T | no | 0.367 | 0.014 | 0.328 | 718 | 8 |
| 3-T | yes | 0.244 | 0.003 | 0.239 | 407 | 7 |
| 4-G | yes | 3.916 | 0.519 | 1.163 | 1,522 | 6 |
| 5-T | no | 0.490 | 0.005 | 0.453 | 798 | 8 |
| 6-G | no | 0.232 | 0.002 | 0.226 | 351 | 5 |
| 7-G | yes | 0.535 | 0.028 | 0.379 | 802 | 7 |
| 8-T | yes | 0.192 | 0.002 | 0.189 | 241 | 1 |

| Trial | Retries | Retry wall ms | Charged ms | Off ms | Transfers | Transfer wall ms | Charged ms | Off ms | Clock conflicts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3-T | 2,658,967 | 1,491.087 | 651.027 | 0.000 | 96,000 | 875.345 | 840.480 | 0.000 | 0 |
| 4-G | 2,901,654 | 1,730.127 | 800.954 | 0.000 | 96,000 | 1,027.511 | 989.727 | 0.008 | 0 |
| 7-G | 2,826,760 | 1,591.980 | 696.324 | 0.000 | 96,000 | 959.249 | 922.500 | 0.000 | 0 |
| 8-T | 2,652,331 | 1,449.127 | 607.712 | 0.000 | 96,000 | 874.142 | 839.439 | 0.000 | 0 |

| Trial | Longest ms | Long attempts | Retries | Charged | Off | GETs ≥47.186 ms | Prior reply ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 3-T | 5.160 | 13 | 9 | 13 | 0 | 0 | 0 |
| 4-G | 26.548 | 99 | 55 | 96 | 0 | 109 | 76 |
| 7-G | 30.822 | 48 | 29 | 47 | 0 | 0 | 0 |
| 8-T | 1.421 | 7 | 5 | 7 | 0 | 0 | 0 |

| Trial | GET phase | Delayed | Other attempt | Charged | Off | Retry charged |
|---|---|---:|---:|---:|---:|---:|
| 3-T | dispatch | 28 | 13 | 13 | 0 | 8 |
| 3-T | reply | 0 | 0 | 0 | 0 | 0 |
| 4-G | dispatch | 144 | 85 | 85 | 0 | 33 |
| 4-G | reply | 63 | 33 | 26 | 0 | 11 |
| 7-G | dispatch | 83 | 44 | 44 | 0 | 21 |
| 7-G | reply | 35 | 25 | 23 | 0 | 8 |
| 8-T | dispatch | 19 | 4 | 4 | 0 | 4 |
| 8-T | reply | 0 | 0 | 0 | 0 | 0 |

| Trial | Target gap | Charged in gap | Both workers in gap | Shared ms | Longest shared ms | Slow GETs overlapping |
|---|---:|---:|---:|---:|---:|---:|
| 3-T | 5 | 5 | 4 | 0.553 | 0.290 | 0 |
| 4-G | 52 | 51 | 24 | 38.289 | 16.264 | 109 |
| 7-G | 27 | 26 | 14 | 10.207 | 5.701 | 0 |
| 8-T | 4 | 4 | 0 | 0.000 | 0.000 | 0 |

### Reversed order

| Trial | Traced | GET p99 ms | Dispatch p99 ms | RTT p99 ms | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|
| 1-T | no | 2.740 | 0.126 | 0.415 | 881 | 7 |
| 2-G | no | 0.219 | 0.003 | 0.216 | 303 | 4 |
| 3-G | yes | 0.539 | 0.019 | 0.353 | 742 | 7 |
| 4-T | yes | 0.206 | 0.001 | 0.203 | 268 | 3 |
| 5-G | no | 21.758 | 15.237 | 1.294 | 1,572 | 8 |
| 6-T | no | 0.350 | 0.009 | 0.320 | 676 | 9 |
| 7-T | yes | 0.382 | 0.009 | 0.331 | 680 | 7 |
| 8-G | yes | 1.565 | 0.042 | 0.600 | 830 | 5 |

| Trial | Retries | Retry wall ms | Charged ms | Off ms | Transfers | Transfer wall ms | Charged ms | Off ms | Clock conflicts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3-G | 2,818,223 | 1,568.993 | 680.953 | 0.000 | 96,000 | 912.838 | 877.626 | 0.000 | 0 |
| 4-T | 2,667,524 | 1,497.050 | 656.730 | 0.006 | 96,000 | 881.580 | 846.388 | 0.000 | 0 |
| 7-T | 2,722,401 | 1,529.530 | 667.735 | 0.000 | 96,000 | 917.454 | 882.220 | 0.000 | 0 |
| 8-G | 2,812,294 | 1,576.819 | 684.196 | 0.000 | 96,000 | 964.746 | 929.458 | 0.002 | 0 |

| Trial | Longest ms | Long attempts | Retries | Charged | Off | GETs ≥47.186 ms | Prior reply ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 3-G | 14.539 | 51 | 29 | 49 | 0 | 0 | 0 |
| 4-T | 0.880 | 6 | 4 | 6 | 0 | 0 | 0 |
| 7-T | 11.799 | 51 | 27 | 51 | 0 | 0 | 0 |
| 8-G | 15.096 | 69 | 32 | 67 | 0 | 0 | 0 |

| Trial | GET phase | Delayed | Other attempt | Charged | Off | Retry charged |
|---|---|---:|---:|---:|---:|---:|
| 3-G | dispatch | 108 | 38 | 38 | 0 | 12 |
| 3-G | reply | 45 | 12 | 10 | 0 | 4 |
| 4-T | dispatch | 16 | 3 | 3 | 0 | 2 |
| 4-T | reply | 4 | 3 | 3 | 0 | 0 |
| 7-T | dispatch | 90 | 35 | 35 | 0 | 8 |
| 7-T | reply | 19 | 14 | 14 | 0 | 2 |
| 8-G | dispatch | 151 | 85 | 84 | 0 | 28 |
| 8-G | reply | 39 | 21 | 21 | 0 | 10 |

| Trial | Target gap | Charged in gap | Both workers in gap | Shared ms | Longest shared ms | Slow GETs overlapping |
|---|---:|---:|---:|---:|---:|---:|
| 3-G | 30 | 29 | 13 | 5.084 | 2.228 | 0 |
| 4-T | 3 | 3 | 0 | 0.000 | 0.000 | 0 |
| 7-T | 23 | 23 | 4 | 2.476 | 1.680 | 0 |
| 8-G | 42 | 42 | 19 | 25.349 | 14.125 | 0 |

## How to read the clocks

The optional [client recorder](../tools/live_capture.hpp) takes wall timestamps immediately before and after the nonblocking call. Two thread CPU readings surround those timestamps. Two outer wall timestamps surround the CPU readings. Let W be the inner wall duration, M the combined outer margins and C the thread CPU delta. Assuming CPU accounting advances by no more than elapsed time, at least `max(0, C − M)` was charged during the call and at least `max(0, W − C)` was outside that thread's recorded CPU time. When C exceeds W + M, the entire call remains unclassified. The recorder rejects clock regression. Linux tests exercise a sleeping thread, a busy loop and an independent pause during encrypted traffic.

The recorder aggregates every call and retains the start, end, category and bounds for the longest call per command. To bound a partial overlap, subtract the entire nonoverlapping duration from each lower bound and clamp to zero. Retained calls on a given worker must be disjoint. For dispatch, count only the interval after the later of arrival, previous completion and preparation. For replies, use the part of the longest gap after both request transmission and the [latest possible server send](due-sends.md#when-the-client-returned-to-the-socket), allowing up to 5% clock-rate difference. Shorter attempts have no stored endpoints and cannot contribute to overlap counts.

Only the shared-kernel test compares the target timeline with both client clocks. The [report](../ci/attempt_report.py) checks the kernel markers and verifies that every server admission and reply-ready timestamp lies within its client exchange on the common monotonic clock. It intersects the two workers' long intervals with the independent target poll gaps. On separate hosts, it omits the common-clock table.

## Reproduce

The [saved evidence](results/attempt-cpu) contains all sixteen stream logs and restart receipts, plus eight compressed client, server and target recordings. The [tests](../tests/attempt_cpu.py) also check the quiet interval and reject overlapping calls on one worker.

```sh
python3 -B ci/attempt_report.py
python3 -B tests/attempt_cpu.py
python3 -B tests/capture_replay.py
```

Use the [allocator container](allocator.md#reproduce) with the [paired CPU layout](live-pair.md#run-the-diagnostic) for new runs. Mount no physical disks.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/attempt_cpu.sh
```

For a two-host replication, use the [private paired procedure](live-pair.md#run-the-diagnostic) with `--order GTTGTGGT --even-pairs --window 1 16 --capture-attempts --capture-target` on both hosts. Repeat with `TGGTGTTG` and new output directories. Check each server directory with `python3 -B ci/attempt_report.py DIRECTORY ORDER`. Retain the untraced controls. Independent host scheduling and physical storage measurements remain open.
