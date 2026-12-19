# How many slow writes can build a 47 ms queue?

**In the two-page storage test, 22 consecutive pairs of writes and flushes were enough.** They required 68.703 ms of service on one owner, with arrivals 1 ms apart. Starting from an empty queue, the last pair would complete 47.703 ms after it was due. The two write commands accounted for 68.354 ms of the total service across the 22 pairs. Both flushes together took 0.267 ms. Keep both durability barriers.

This is [trial 13 of the isolated virtual SSD experiment](write-order.md#how-millisecond-writes-created-a-50-ms-queue). It recorded 50.292 ms p99 from scheduled arrival to the second flush. Both write positions rotated through two locations each. The database in the [original failed trial](remote-ssd.md#what-caused-the-47-ms-tail) reused two descriptor locations per owner and wrote record data across many pages. Its 47.25 ms p99 was for GETs on another host. This experiment demonstrates a queueing mechanism on virtual storage. No per-write trace survives from the original seven bursts.

[Burst onset analysis](write-onsets.md) found that 531 of 551 bursts in the six mixed 8192-page and two-page probes began near a common address boundary. Only two of seven groups reaching 47.186 ms did. The two-page-only probe below built a long queue without an advancing address sequence.

## What happened during those 22 pairs?

The shortest sequence in trial 13 starts at pair 25,752 on owner 3, counting from zero. It inherited 11.697 ms of waiting. The calculation above excludes that wait. On the original timeline **all four owners had writes outstanding simultaneously for 98.36% of the 68.703 ms interval**. The longest gap between completion checks on any of the 182 writes overlapping that interval was 32.679 µs. The mirror test, trial 4, took 28 consecutive pairs to build a delay of at least 47.186 ms. The four owners had writes outstanding together for 98.28% of that interval, with the largest check gap at 34.960 µs.

The four owners used separate queues on one virtual NVMe controller. Long gaps in polling cannot explain the simultaneous outstanding writes in these two intervals. The measurements include the time from submission through observing the callback. They cannot distinguish a controller delay, hypervisor scheduling or physical media. There was no network client or TLS processing in these probes.

Seven of sixteen trials had any pair reach 47,185,920 ns, the lower edge of the original GET p99 bin. The table gives one shortest sequence per qualifying trial. Last pair is the calculated scheduled latency from an empty queue. Prior wait is the actual wait inherited by the first pair before the selected interval. Other includes time between commands. The last two columns measure the fraction of service time with a write in progress on every owner. The final column additionally requires every one of those writes to have a maximum gap below 50 µs between checks.

| Trial | Measured p99 ms | Shortest sequence | Service ms | Writes ms | Both flushes ms | Other ms | Last pair ms | Prior wait ms | Four writes | Four with gaps <50 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 26.239 | 79 | 126.120 | 125.209 | 0.712 | 0.199 | 48.120 | 0.000 | 97.33% | 91.95% |
| 2 | 27.647 | 43 | 90.051 | 89.528 | 0.414 | 0.108 | 48.051 | 0.000 | 97.82% | 94.05% |
| 4 | 43.498 | 28 | 75.867 | 75.540 | 0.267 | 0.060 | 48.867 | 0.000 | 98.28% | 98.28% |
| 6 | 4107.800 | 6 | 60.092 | 60.008 | 0.070 | 0.013 | 55.092 | 41.160 | 99.42% | 72.32% |
| 13 | 50.292 | 22 | 68.703 | 68.354 | 0.267 | 0.082 | 47.703 | 11.697 | 98.36% | 98.36% |
| 15 | 3034.687 | 11 | 59.757 | 59.599 | 0.126 | 0.032 | 49.757 | 3677.134 | 99.29% | 99.29% |
| 16 | 39.468 | 44 | 90.494 | 89.849 | 0.480 | 0.165 | 47.494 | 0.000 | 96.70% | 90.48% |

## Separate the order from the individual durations

**In all five permutations of individual pairs, no pair reached 47.186 ms in any trial.** The original recordings had 44,540 such pairs. The calculation keeps every measured service duration and the same offered rate. Preserving longer sequences brought the delays back. In trial 13, moving blocks of 100 pairs kept p99 between 49.878 and 53.142 ms. Moving one pair at a time put it between 3.447 and 3.460 ms. The result shows why a list of individual write percentiles loses information needed to diagnose long queues.

The [replay](../ci/write_bursts.py) moves complete blocks of the stated size, starting at pair zero. It uses the same permutation on all four owners to preserve which four service times occurred at the same sequence number. It retains each owner's 1 ms period. The table shows the minimum and maximum scheduled pair p99 in milliseconds across five orders per block size. None of the columns describing a changed order represents an additional device run. A real device could produce different service times in a different order. Do not reorder writes in the database on the basis of this calculation.

| Trial | Measured p99 ms | Block of 1 | Block of 10 | Block of 50 | Block of 100 |
|---|---:|---:|---:|---:|---:|
| 1 | 26.239 | 3.892–3.970 | 7.634–8.604 | 19.634–23.816 | 26.776–33.032 |
| 2 | 27.647 | 3.645–3.743 | 7.783–8.382 | 20.369–26.969 | 23.816–24.920 |
| 3 | 0.167 | 0.167–0.167 | 0.167–0.167 | 0.167–0.167 | 0.167–0.167 |
| 4 | 43.498 | 3.025–3.049 | 11.363–11.833 | 35.163–41.481 | 40.995–42.213 |
| 5 | 0.156 | 0.156–0.156 | 0.156–0.156 | 0.156–0.156 | 0.156–0.156 |
| 6 | 4107.800 | 13.755–14.924 | 56.066–68.660 | 219.979–408.865 | 302.408–1050.798 |
| 7 | 21.728 | 3.366–3.459 | 6.470–7.017 | 15.875–17.472 | 17.765–18.368 |
| 8 | 0.481 | 0.479–0.480 | 0.480–0.481 | 0.482–0.482 | 0.481–0.481 |
| 9 | 0.321 | 0.320–0.321 | 0.321–0.321 | 0.321–0.321 | 0.321–0.321 |
| 10 | 24.356 | 3.550–3.744 | 7.191–7.592 | 17.255–20.886 | 19.414–20.545 |
| 11 | 0.941 | 0.902–0.929 | 0.928–0.939 | 0.939–0.940 | 0.939–0.940 |
| 12 | 0.165 | 0.165–0.165 | 0.165–0.165 | 0.165–0.165 | 0.165–0.165 |
| 13 | 50.292 | 3.447–3.460 | 12.998–13.400 | 40.637–43.564 | 49.878–53.142 |
| 14 | 0.180 | 0.180–0.180 | 0.180–0.180 | 0.180–0.180 | 0.180–0.180 |
| 15 | 3034.687 | 8.621–9.374 | 49.691–59.590 | 145.026–272.733 | 310.018–570.850 |
| 16 | 39.468 | 4.400–4.535 | 9.561–10.382 | 28.028–34.989 | 42.719–46.663 |

## How to verify the result

Each pair contains write, flush, write and flush. Its service starts at the later of scheduled arrival or the previous pair's final callback. It ends at its own final callback. Replaying all service times in order must reproduce measured p99, the maximum and the number reaching the original bin for every trial. The [collector](../ci/write_order.py) validates each address, barrier, callback and polling gap and compares the SHA-256 digest and all trial summaries with the [original measurements](results/gce-write-order.jsonl).

To find the shortest sequence, subtract the arrival period from each service duration. Look for a contiguous sum at least as large as the threshold minus one period. If a sequence contains an idle gap, starting immediately after that gap does at least as well. A shortest qualifying sequence therefore needs no inherited work and has no idle gap inside. The analyzer keeps increasing prefix sums in a deque. For ties it chooses the earliest starting index, then the lowest owner number. The [test](../tests/write_bursts.py) compares that calculation with 1,000 exhaustive queue simulations.

The [saved results](results/gce-write-bursts.jsonl) include the selected owner, starting index, inherited wait, and durations for both writes, both flushes and other work in order. Each owner's overlapping write intervals are clipped to the selected service window. The third field of each interval is the maximum polling gap of that entire write. The checker recomputes overlap and checks the selected owner's write durations against the corresponding pairs. Checking that there is no shorter sequence elsewhere requires the private raw recordings.

```sh
python3 -B ci/write_bursts.py --results docs/results/gce-write-bursts.jsonl
python3 -B tests/write_bursts.py
python3 -B ci/write_bursts.py --collect "$PROBE_DIRECTORY" > bursts.jsonl
```

The [new database recorder](publication-trace.md) captures all write and flush callbacks on the same steady clock as the server's request timings. It has passed local NVMe/TCP verification.

For the next matched database run, retain consecutive command timings across a queue buildup, including short commands, and the time when each owner first became busy. Compare the [two and 512 descriptor locations](descriptor-rotation.md) while keeping the data capacity, flush order, offered load and recovery checks fixed. A [full client and server trace](exchange-bounds.md) can then connect the queue to the GETs waiting behind those writes.
