# How cleanup affects the 47 ms queue

**Wider cleanup batches with page pacing reduced GET p99 by 68–71% in the eight seconds containing the injected delays.** With four extents per batch and no pacing it was 61.41 and 59.83 ms. With seven and pacing it was 19.69 and 17.33 ms. The same change reduced the number of GETs at or above the [original virtual SSD p99 bin](remote-ssd.md#what-caused-the-47-ms-tail) from 4,995 to two across those windows.

A [follow-up with per-commit timing](publication-classes.md) counts SETs at the final flush and separates cleanup, foreground and expiry work. It also checks for an existing backlog when each delay starts.

This identifies a way to limit a growing queue. **The 250 µs goal remains open.** None of the 24 full trials passed it. The original minute had no per-command recording of storage delays. Earlier [uninstrumented comparisons](wide-reclaim.md#uninstrumented-comparison) gave mixed results. Keep the four-extent default and test wider batches on the intended storage and client hosts.

## Batch size and pacing

Run the [paired descriptor delay test](descriptor-pulses.md#test-design) in both orders. Each trial uses a 64 MiB SPDK RAM target over local NVMe/TCP, four native owners and 20 authenticated client connections on the same VM. At 16,000 scheduled operations/s for 12 seconds the 85/15 workload sends 163,200 GETs and 28,800 SETs. Keys run up to 256 bytes and values to 8 KiB. Each owner can group eight SETs. One in 16 scheduled SETs has a 100 ms expiry. The log starts cleaning at 93% with packing and combined relocation writes enabled.

Every two seconds, each owner postpones the final flush after a successful descriptor write for [79 measured delays](write-bursts.md) twice in succession. Four such events give each owner 632 holds totaling 965.339 ms of requested delay. The test binary keeps servicing I/O during the wait. Every durable reply still requires both flushes. Ordinary server binaries have no hold mechanism.

The number in each label is the maximum automatic cleanup width in extents. A sealed extent takes one to three pages. [Wider cleanup](wide-reclaim.md) shares a single descriptor and two flushes across up to seven extents whenever space permits. The paced cases also use [new foreground pages](reclaim-pacing.md) to decide when to resume cleanup. Burst cases run without this pacing. All four modes get the same delays.

[A separate test on mixed sizes](page-reclaim.md) uses a fixed twelve-page limit and varies how many complete extents can share the commit. It runs without injected delays.

**Reading the tables.** GET p99 spans all 12 seconds from scheduled arrival to verified reply. The next column uses all 108,800 GETs due during the eight seconds beginning at the trigger. Both threshold counts use those eight seconds. The first counts scheduled latency at or above 47,185,920 ns. The second requires that much time waiting for an earlier reply before dispatch. Cleanup counters cover the whole server run through the final INFO sample. Written pages include all writes reported by the server, including preload, data and descriptors. Each page is 4 KiB. These counts do not measure NAND wear.

| Mode | Pass | Cleanup commits | Read commands | Written pages | GET p99 ms | Eight seconds p99 ms | ≥47.186 ms | Already waiting ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| burst4 | 1 | 27,001 | 108,052 | 322,402 | 55.640 | 61.407 | 2,606 | 2,545 |
| burst7 | 1 | 14,569 | 102,021 | 298,232 | 26.771 | 31.228 | 160 | 148 |
| paced7 | 1 | 14,444 | 101,156 | 296,018 | 16.417 | 19.694 | 2 | 1 |
| paced4 | 1 | 26,829 | 107,365 | 320,667 | 48.103 | 54.657 | 1,719 | 1,670 |
| paced4 | 2 | 26,883 | 107,578 | 321,134 | 51.773 | 56.885 | 2,273 | 2,206 |
| paced7 | 2 | 14,477 | 101,379 | 296,589 | 14.713 | 17.334 | 0 | 0 |
| burst7 | 2 | 14,505 | 101,577 | 297,195 | 29.917 | 33.489 | 177 | 151 |
| burst4 | 2 | 26,942 | 107,814 | 321,952 | 54.067 | 59.834 | 2,389 | 2,329 |

Width had the larger effect in both orders. With pacing off, the number of cleanup commits fell by 46% while cleaner read commands fell by only 6%. Adding pacing at width seven brought eight-second p99 down another 37–48%. The threshold counts at width four include 4,874 GETs that had already waited at least 47.186 ms for the preceding reply across the two unpaced runs.

## Work completed before the holds ended

Use the first **240 ms** of each pair. The requested delays alone total 241.335 ms per owner, so even the quickest owner cannot be through them all. For each of the eight events per mode, count requests due and replies verified in the half-open interval. At its end, count all due GETs still pending and the subset still unsent. These counts include any backlog at the trigger. The last column counts individual releases of delayed descriptors across all four owners, including cleanup and expiry. Grouped foreground writes can share one release.

| Mode | GETs due | GETs pending | GETs unsent | SETs due | SET replies verified | Descriptors released |
|---|---:|---:|---:|---:|---:|---:|
| burst4 | 26,112 | 5,216 | 5,180 | 4,608 | 3,627 | 4,619 |
| burst7 | 26,112 | 2,306 | 2,246 | 4,608 | 4,163 | 4,413 |
| paced7 | 26,112 | 890 | 873 | 4,608 | 4,391 | 4,322 |
| paced4 | 26,112 | 4,466 | 4,433 | 4,608 | 3,764 | 4,548 |

The seven-extent paced case completed 764 more SET replies even with 297 fewer releases. Pending GETs fell from 5,216 to 890. In both cases over 98% of those pending GETs were still unsent. Fewer cleanup commits left more room for foreground work. These timestamps cannot identify the type of each held descriptor. The [retained counters](results/docker-descriptor-width.jsonl) include checkpoints every 60 ms from each trigger.

## Source reads

**Reusing pages saved 24.6% of cleaner read traffic across eight matched pairs.** The cleanup code needs the record headers to find the next extent. It fetches up to three pages per possible extent, bounded by the remaining source. Short extents often leave part of this buffer unused. Previously the next slice submitted reads for these pages again.

The new opt-in `--reuse-reclaim-reads` requires `--async-reclaim`. An enabled owner reserves space for 21 pages (84 KiB). It copies data out of DMA slots and keeps the unconsumed suffix of the logical source after skipping any wrap gap. No DMA slot stays pinned. The next plan can use this suffix if both the physical head and the completed retirement count match. A different retirement invalidates it even if the head returns to its old address. A narrower plan truncates it. No data from the buffer survives restart.

The owner cannot start the next slice until the prior final flush completes. Foreground mutations append new data and leave unretired sources sealed. The [engine](../src/engine.cpp) still validates checksums, lengths and padding, matches the current locator and checks the current expiry deadline when consuming a record. The on-disk format, relocation reserve, group size and acknowledgment policy are unchanged.

**Second comparison.** Keep page pacing enabled in every case. Plain records the same positions with zero injected delay. Paced uses the same paired delays as above. Read discards the suffix and reuse carries it forward. Both variants use separate source reads with no page cache. The [recordings](results/docker-descriptor-reuse.jsonl) show the same final ledger digest across all 24 trials.

| Mode | Pass | Cleanup commits | Read commands | Read pages | Reused pages | Written pages | GET p99 ms | Eight seconds p99 ms | ≥47.186 ms | Already waiting ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| plainread4 | 1 | 27,343 | 109,417 | 328,116 | 0 | 326,486 | 39.715 | 0.540 | 0 | 0 |
| plainreuse4 | 1 | 27,541 | 91,721 | 247,518 | 82,974 | 328,516 | 0.543 | 0.546 | 0 | 0 |
| plainreuse7 | 1 | 14,724 | 82,732 | 233,548 | 75,656 | 301,698 | 0.549 | 0.526 | 0 | 0 |
| plainread7 | 1 | 14,727 | 103,134 | 309,267 | 0 | 301,763 | 0.544 | 0.527 | 0 | 0 |
| pacedread7 | 1 | 14,343 | 100,452 | 301,203 | 0 | 293,980 | 244.580 | 12.567 | 0 | 0 |
| pacedreuse7 | 1 | 14,448 | 81,348 | 229,564 | 73,844 | 296,162 | 11.960 | 14.221 | 0 | 0 |
| pacedreuse4 | 1 | 26,861 | 89,523 | 241,760 | 80,566 | 320,945 | 48.169 | 54.591 | 1,720 | 1,679 |
| pacedread4 | 1 | 26,926 | 107,744 | 323,106 | 0 | 321,583 | 53.281 | 58.655 | 2,244 | 2,201 |
| pacedread4 | 2 | 26,819 | 107,315 | 321,822 | 0 | 320,341 | 53.871 | 53.805 | 1,804 | 1,754 |
| pacedreuse4 | 2 | 26,819 | 89,495 | 241,400 | 80,422 | 320,542 | 46.989 | 54.264 | 1,613 | 1,578 |
| pacedreuse7 | 2 | 14,428 | 81,246 | 229,263 | 73,725 | 295,822 | 10.519 | 12.255 | 0 | 0 |
| pacedread7 | 2 | 14,469 | 101,333 | 303,849 | 0 | 296,503 | 12.960 | 16.302 | 0 | 0 |
| plainread7 | 2 | 14,734 | 103,182 | 309,414 | 0 | 301,889 | 0.622 | 0.579 | 0 | 0 |
| plainreuse7 | 2 | 14,730 | 82,829 | 233,635 | 75,695 | 301,810 | 0.545 | 0.557 | 0 | 0 |
| plainreuse4 | 2 | 27,535 | 91,705 | 247,463 | 82,957 | 328,470 | 0.554 | 0.559 | 0 | 0 |
| plainread4 | 2 | 27,348 | 109,438 | 328,176 | 0 | 326,774 | 0.537 | 0.526 | 0 | 0 |

Cleaner read pages fell from 2,524,953 to 1,904,151 and read commands from 842,015 to 690,599 (18.0%). Retired pages rose slightly from 1,900,762 to 1,904,033. The 625,839 pages counted as reused include pages carried repeatedly. They cannot be treated as an exact savings estimate because the two runs need not retire the same number of pages.

The reduction held for all eight pairs. Eight-second p99 improved in just one of the two delayed pairs at each width. With no holds, every eight-second p99 was between 0.526 and 0.579 ms. Treat reuse as a traffic optimization. Leave it off by default.

| Mode | GETs due | GETs pending | GETs unsent | SETs due | SET replies verified | Descriptors released |
|---|---:|---:|---:|---:|---:|---:|
| plainread4 | 26,112 | 5 | 0 | 4,608 | 4,605 | 5,056 |
| plainreuse4 | 26,112 | 0 | 0 | 4,608 | 4,608 | 5,056 |
| plainreuse7 | 26,112 | 5 | 2 | 4,608 | 4,609 | 5,056 |
| plainread7 | 26,108 | 0 | 0 | 4,612 | 4,611 | 5,056 |
| pacedread7 | 26,116 | 530 | 501 | 4,604 | 4,463 | 4,362 |
| pacedreuse7 | 26,112 | 532 | 488 | 4,608 | 4,473 | 4,369 |
| pacedreuse4 | 26,112 | 4,293 | 4,256 | 4,608 | 3,793 | 4,562 |
| pacedread4 | 26,112 | 4,413 | 4,373 | 4,608 | 3,772 | 4,571 |

The plain cases have no added delay and can release all 5,056 markers. Replies can exceed arrivals when a request due before the trigger completes inside the interval. The backlog at 240 ms again tracked batch width more closely than reuse.

## A long pause after the injections

The largest full-run GET p99 was **244.580 ms** in the first pacedread7 trial. It had zero reads above the threshold in the eight-second interval and 6,423 outside it. Of those, 6,408 had already waited at least that long for a prior reply. The last injected hold ended at 6.981 seconds. The eight-second interval ended at 8.696 seconds. Scheduled GET p99 reached 302 ms in second 11.

From 10.714227255 to 10.779857255 seconds the client recorded **no new dispatch or completion for 65.630 ms** across all 20 connections. All 20 had an outstanding request throughout. For these requests the largest gap between client progress checks was 49.135 ms on the even lanes and 14.468 ms on the odd lanes. Both workers checked sockets inside the interval. Long client polling gaps could still contribute. The trace lacks simultaneous server and target progress records, so the cause and how much of the later backlog it explains remain unknown. The full-run numbers retain this and every other pause.

## Checking the target

An [independent idle test](../ci/reclaim_reuse.py) used a fresh 16 MiB file-backed SPDK namespace, combined cleaner reads and 3,067 separate 3,000-byte SETs. Each record occupied one page. The last SET triggered cleaning at 75%. While the server was idle the test watched the target's management socket for the expected writes. It checked the read byte and command deltas against INFO, killed the server, restarted the target and opened the log on the other runtime with reuse disabled.

Both [native and Seastar](results/docker-reclaim-reuse.jsonl) gave these counts. The eight reopens checked 24,536 values with zero verification writes. At width four a shorter read usually still takes one command. At width seven most slices fit in one combined read after reuse.

| Width | Reuse | Cleaner read pages | Read commands | Cleanup commits | Total written pages |
|---:|---|---:|---:|---:|---:|
| 4 | off | 9,189 | 767 | 767 | 9,969 |
| 4 | on | 3,067 | 765 | 767 | 9,969 |
| 7 | off | 9,180 | 876 | 439 | 9,641 |
| 7 | on | 3,067 | 438 | 439 | 9,641 |

The [reactor tests](../tests/reactor.cpp) cover a wrap with two padding pages, a partially carried record, a fully buffered slice, cache eviction and a seven-to-four transition under pressure, a newer locator, a synchronous intervening retirement and a damaged copy. The [crash tests](../tests/crash.cpp) exercised 559 simulated cuts with separate reads and 299 with combined reads, including 507 and 247 after a durable SET reply. The second cleanup window started with two saved pages of a three-page record. All recovery checks passed.

For the 24 complete timed trials, all 4,608,000 commands finished without refusal, including 691,200 SETs. After SIGKILL, all 187,680 key states matched the independent client ledger. This covers process loss with power maintained. [Physical power interruption and drive replacement](operations.md) still require independent hardware.

## Interrupted comparison

A [first attempt](results/docker-descriptor-reuse-interrupted.json) completed five runs and failed the client expiry check in pacedreuse7. Keep the entire attempt outside the completed comparison. The failed run stopped before ledger verification. The checker remained enabled for the full rerun.

For key 642, version 176,643, the client saw a miss on a 100 ms TTL. Its steady clock recorded 93.774 ms from SET send to receipt of the GET reply and 93.691 ms between SET acknowledgment and GET send. Its wall clock advanced 106 whole milliseconds by the diagnostic sample. That sample came after the reply. No server wall timestamps were captured for the failed exchange.

The [controlled replay](../tests/expiry_replay.cpp) places the same 256-byte key and 8 KiB value in the next cleanup window. With or without reuse, 93 and 99 ms of server wall time preserved the value. At 100 and 106 ms the record expired and the client flagged a premature miss given the recorded steady interval. The reopened state matched in every case. This reproduces the symptom under a specified clock difference. The actual server decision in the interrupted run remains unverified.

## Reproduce

Use the [isolated allocator image](allocator.md#reproduce) with CPUs 0 through 11, no external network or host devices and a fresh output directory per suite. Run from the container build directory. Preserve the source tree throughout a comparison.

```sh
bash /src/ci/stall.sh descriptor-width
python3 -B /src/ci/cleanup_pulses.py --collect /out > /out/width.jsonl
```

With a fresh output directory run the second comparison.

```sh
bash /src/ci/stall.sh descriptor-reuse
python3 -B /src/ci/cleanup_pulses.py --reuse --collect /out > /out/reuse.jsonl
```

For the independent target counts, enable both runtimes in the build and put the SPDK scripts on PATH.

```sh
cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
cmake --build . --target towerd towerd_seastar
export PATH=/opt/spdk/scripts:$PATH LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
PYTHONPATH=/src/tests python3 -B /src/ci/reclaim_reuse.py
```

The [analyzer](../ci/cleanup_pulses.py) checks raw timing before summarizing. Use `--results` with the appropriate JSONL file in place of `--collect` to print the tables. The binary traces stay outside Git. Run `python3 -B tests/descriptor_pulse_results.py` from the repository root to verify the retained results.
