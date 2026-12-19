# Timing individual NVMe writes

The [maintenance comparison](maintenance-queue.md#ssd-comparison) found long intervals around descriptor publication. The timer for that stage starts just after the reactor submits the descriptor and ends just after the reactor submits the following flush. A long stage could include a late I/O completion, slow detection of the completion, or other reactor work.

The [write-order experiment](write-order.md) varies address reuse with both flushes intact. The [GET timing analysis](read-path-budget.md) uses the same two tagged minutes to measure how much latency comes from reads themselves.

The [complete command recording](publication-trace.md) adds an optional trace of fast and slow writes and both flushes. It has been tested on a local SPDK NVMe/TCP fixture.

## Findings on virtual PCIe

**The two descriptor pages per owner accounted for 13,416 of the 13,453 writes that took at least 250 µs.** The [two tagged minutes and two controls](results/gce-pcie-commands.jsonl) used [bc1f9c4](https://github.com/nphase/towerdb/commit/bc1f9c4ce47dee4697a31fbbb444cba145a70a62) on December 19, 2026 on the same pair of N2 VMs as the [maintenance trials](maintenance-queue.md#ssd-comparison). Every command class shares the controller. An owner alternates writes to its two descriptor pages. Record data goes to many pages. Descriptor writes also follow a flush. This experiment observes those differences together.

| Command class | Commands in complete seconds | At least 250 µs | Late share |
|---|---:|---:|---:|
| Descriptor | 480,959–480,962 | 13,416 | 2.789% |
| Data | 494,870–494,873 | 37 | 0.0075% |

Of the late descriptor writes, 8,079 came from foreground publications, 4,940 from cleaning and 397 from expiry. The long foreground stages were especially revealing.

- All 7,002 foreground descriptor stages lasting at least 1 ms matched a late write callback. **15.109 of 15.137 cumulative seconds** in these stages elapsed before the callback. Each individual stage spent at least 90% of its time there.
- The longest gap between completion checks was below 50 µs in 6,972 of those stages. The maximum in either run was 184.2 µs. This rules out a single long pause in polling as the explanation for a millisecond of delay on these writes.
- Scheduled GET p99 was 1.843–1.845 ms with the recorder and 1.788–1.837 ms without it. All 3,840,000 commands completed with zero refusals. Each forced restart and controlled reset recovered the expected state of all 58,000 keys. No one-second window met 250 µs.
- None of the four runs had a GET longer than 8.33 ms. The [original 47 ms p99](remote-ssd.md#what-caused-the-47-ms-tail) remains a separate incident. These traces locate a repeatable source of blocking behind earlier SETs. They do not identify the event that triggered the seven original bursts.

**All four owners frequently saw late writes finish together.** On the same server clock, group overlapping late descriptor commands. For the strict four-owner comparison require exactly one command per owner and a common instant when all four were outstanding. Exclude groups linked only by a chain of overlaps. Of 2,338 such groups, 2,293 had submission timestamps spread over at least 250 µs and callbacks clustered within 50 µs. Median submission spread was 1.33–1.35 ms, compared with 8.1–8.8 µs between the first and last callback. The retained per-owner intervals are relative to the first complete measured second.

This is consistent with a shared delay across owners on the virtual controller. It does not distinguish guest scheduling, the hypervisor, controller behavior and physical flash. Repeat with independent controllers to test how often these delays coincide across devices.

The [follow-up comparison](write-order.md) exchanged the two address patterns while keeping both flushes and equal write sizes. Slow completions followed rapid reuse of two pages in either position. Cycling through 512 pages after the flush reduced second-write p99 to 63–65 µs on that controller.

The first three tables use the [owner queue and slowest GET accounting](maintenance-queue.md#which-set-stages-held-up-the-slowest-reads). The fourth table counts individual writes in complete server-clock seconds. A late write takes at least 250 µs. Each foreground stage in the last five columns of that table lasted at least 1 ms. The final table compares start and callback spreads.

| Run | GET p99 ms | RTT p99 ms | Worst second p99 ms | SET queue s | Foreground s | Cleaning s | Expiry s | Other s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| writetrace1 | 1.845 | 0.605 | 2.757 | 36.890 | 21.520 | 14.211 | 0.752 | 0.408 |
| writeplain1 | 1.788 | 0.601 | 2.449 | – | – | – | – | – |
| writeplain2 | 1.837 | 0.606 | 2.654 | – | – | – | – | – |
| writetrace2 | 1.843 | 0.611 | 2.654 | 37.013 | 21.640 | 14.232 | 0.734 | 0.407 |

| Run | Slowest 1% total s | Prior GET s | Prior SET s | Other blocked s | Other dispatch s | GET round trip s |
|---|---:|---:|---:|---:|---:|---:|
| writetrace1 | 20.424 | 1.612 | 14.184 | 0.025 | 0.074 | 4.528 |
| writetrace2 | 20.389 | 1.497 | 14.299 | 0.028 | 0.076 | 4.489 |

| Run | SET queue foreground s | Cleaning s | Expiry s | Other queue s | Preparation s | Data s | Descriptor s | Both flushes s | Handoff s | Outside s | Unplaced s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| writetrace1 | 2.992–3.446 | 2.659–2.966 | 0.124–0.139 | 0.017–0.018 | 1.658–1.678 | 0.699–0.707 | 4.715–5.104 | 0.114–0.116 | 0.000–0.000 | 0.010–1.206 | 0.000 |
| writetrace2 | 3.023–3.489 | 2.707–3.017 | 0.120–0.134 | 0.017–0.018 | 1.665–1.686 | 0.713–0.722 | 4.713–5.102 | 0.116–0.117 | 0.002–0.002 | 0.014–1.224 | 0.000 |

| Run | Late data | Late descriptors | Foreground | Cleaning | Expiry | Stages ≥1 ms | Matched | ≥90% to callback | Gaps <50 µs | Stage s | To callback s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| writetrace1 | 20 | 6,703 | 4,036 | 2,456 | 211 | 3,521 | 3,521 | 3,521 | 3,504 | 7.615 | 7.601 |
| writetrace2 | 17 | 6,713 | 4,043 | 2,484 | 186 | 3,481 | 3,481 | 3,481 | 3,468 | 7.522 | 7.508 |

| Run | GET p99 ms | RTT p99 ms | Worst second p99 ms | SET queue s | Foreground s | Cleaning s | Expiry s | Other s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| writetrace1 | 1.845 | 0.605 | 2.757 | 36.890 | 21.520 | 14.211 | 0.752 | 0.408 |
| writeplain1 | 1.788 | 0.601 | 2.449 | – | – | – | – | – |
| writeplain2 | 1.837 | 0.606 | 2.654 | – | – | – | – | – |
| writetrace2 | 1.843 | 0.611 | 2.654 | 37.013 | 21.640 | 14.232 | 0.734 | 0.407 |

| Run | Slowest 1% total s | Prior GET s | Prior SET s | Other blocked s | Other dispatch s | GET round trip s |
|---|---:|---:|---:|---:|---:|---:|
| writetrace1 | 20.424 | 1.612 | 14.184 | 0.025 | 0.074 | 4.528 |
| writetrace2 | 20.389 | 1.497 | 14.299 | 0.028 | 0.076 | 4.489 |

| Run | SET queue foreground s | Cleaning s | Expiry s | Other queue s | Preparation s | Data s | Descriptor s | Both flushes s | Handoff s | Outside s | Unplaced s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| writetrace1 | 2.992–3.446 | 2.659–2.966 | 0.124–0.139 | 0.017–0.018 | 1.658–1.678 | 0.699–0.707 | 4.715–5.104 | 0.114–0.116 | 0.000–0.000 | 0.010–1.206 | 0.000 |
| writetrace2 | 3.023–3.489 | 2.707–3.017 | 0.120–0.134 | 0.017–0.018 | 1.665–1.686 | 0.713–0.722 | 4.713–5.102 | 0.116–0.117 | 0.002–0.002 | 0.014–1.224 | 0.000 |

| Run | Late data | Late descriptors | Foreground | Cleaning | Expiry | Stages ≥1 ms | Matched | ≥90% to callback | Gaps <50 µs | Stage s | To callback s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| writetrace1 | 20 | 6,703 | 4,036 | 2,456 | 211 | 3,521 | 3,521 | 3,521 | 3,504 | 7.615 | 7.601 |
| writetrace2 | 17 | 6,713 | 4,043 | 2,484 | 186 | 3,481 | 3,481 | 3,481 | 3,468 | 7.522 | 7.508 |

| Run | Overlap groups | Single writes | All four | Median start spread µs | Median callback spread µs | Starts ≥250 µs apart, callbacks <50 µs apart |
|---|---:|---:|---:|---:|---:|---:|
| writetrace1 | 1,897 | 49 | 1,168 | 1,329.5 | 8.1 | 1,142 |
| writetrace2 | 1,919 | 76 | 1,170 | 1,352.9 | 8.8 | 1,151 |

## Measurement

For the disposable scratch build only, select `--pcie-commands` on both hosts using the [controlled SSD procedure](remote-ssd.md). Slots 34–37 are four fresh 512 MiB regions on one controller. The last region ends at 129 half-GiB units. The first and fourth runs record individual requests, owner activity and client polling gaps. The two middle runs use the same workload without the recorders.

The [SPDK backend](../src/nvme.cpp) marks writes to owner-relative pages 0 and 1 as descriptors. Data writes, including relocation runs, stay in the data class. On a watched write the timer starts immediately before submission and stops in the SPDK completion callback. The [version 4 recording](../src/owner_watch.hpp) adds the class, start, end, completion check count and longest gap for writes taking at least 250 µs. A command over 5 ms still contributes its original slow event. The existing per-second write counts include each command once.

The [analyzer](../ci/pcie_commands.py) uses whole seconds between the first admission and last reply on the server clock. It verifies late writes, large check gaps and the 5 ms subset for every owner and every complete second against the independent counters. A shared publication contributes one descriptor regardless of how many SETs it acknowledges.

- A foreground descriptor starts by the preceding flush boundary and finishes by the next stage boundary. Account for other descriptor callbacks inside cleaning or expiry on the same owner. Reject unexplained callbacks.
- Count one descriptor for each foreground publication and each maintenance commit. Exclude expiry scans without publication. A publication entirely within the interval contributes to the minimum count. The maximum also includes publications crossing either endpoint. Subtract these bounds from the total write count to bound data commands.
- For foreground stages lasting at least 1 ms, measure the portion from the first boundary to the actual callback. Keep unmatched stages in the denominator. The longest gap includes time before the first and after the last completion check. A small gap rules out a single long poll interruption during that command. The experiment cannot distinguish media service from queueing in the virtual controller or host.

## Reproduction

After all four recoveries, collect the schedule and timings in the same directory. Retain the raw client and server files until both checks finish.

```sh
python3 -B ci/wire_report.py --pcie-commands --separate-kernels --collect /out > schedule.jsonl
python3 -B ci/maintenance_report.py --commands /out > writes.jsonl
python3 -B ci/maintenance_report.py --results writes.jsonl
```
