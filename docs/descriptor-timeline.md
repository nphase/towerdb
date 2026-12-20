# Replaying the spacing of slow SSD writes

**None of the 1,523,200 GETs due during the fourteen eight-second windows reached 47.186 ms.** GET p99 was 0.531–0.691 ms, with 0.554 and 0.555 ms in the two controls. The 250 µs goal remains open. Preserving the spacing of the later SSD delays gave a very different result from [packing the delays together](publication-classes.md).

One full trial did reach 139.723 ms p99. Its first GET over the threshold was due **2.355 seconds after the last hold**. Every connection had caught up between the two events. This separate slowdown shows why a full-run percentile alone can misidentify what started a queue.

## Choose the inputs before starting the server

Take the [four-owner descriptor traces](publication-classes.md#how-hard-was-the-injection) from the two individual-write recordings and the four rotation comparisons. The source rows cover 59 complete seconds per run. Each entry gives the start and end of an actual descriptor write that took at least 250 µs. For each run choose the eight consecutive whole seconds with the largest summed duration of fully contained intervals across all owners. Resolve a tie with the earliest start. Preserve the relative times across owners. Do not copy one owner's delays to the others.

| Source | Descriptor pages | Start s | Windows | Duration ms |
|---|---:|---:|---:|---:|
| 5 | 2 | 1 | 1,141 | 2610.558 |
| 6 | 2 | 1 | 1,170 | 2601.540 |
| 7 | 2 | 1 | 1,213 | 1758.247 |
| 8 | 512 | 44 | 22 | 7.783 |
| 9 | 512 | 51 | 14 | 4.675 |
| 10 | 2 | 1 | 1,233 | 1701.567 |

The source page count identifies where the timings came from. All replay targets have the same normal layout. Durations add concurrent owners. A 2,610 ms total does not imply a continuous 2.61 s stop.

## Replay the intervals

Use the [same client, mixed records and cleanup settings as the four-extent tests](publication-classes.md#what-changed). Four owners serve 20 authenticated TCP connections. At 16,000 commands per second for 12 seconds the workload issues 85% GETs and 15% SETs over 7,820 records with keys up to 256 bytes, values up to 8 KiB and 100 ms expiry on one SET in 16. The target is a 64 MiB SPDK NVMe/TCP RAM device in an isolated Linux guest. No changes to the ordinary server, barrier order or acknowledgement policy are required.

The first owner to observe its 3,000th asynchronous descriptor arms a shared clock. At each successful descriptor completion in the [test-only binary](../tests/descriptor_pulse.hpp), check the interval for that owner. If completion falls in a recorded interval, wait only until that interval's original end before the last flush. The owner continues to poll. If no descriptor completes in an interval, skip it. The next interval still starts on time.

This models a period when descriptor completion is unavailable on an owner. There is no assumption that the SSD caused such an outage or that the local command would have hit the same location. Only the time remaining in a matched interval is injected. A full command from the original workload could have paid more. The local test also omits cross-host network latency, TLS and any correlated read or flush delays on the original device.

Run the six recordings and an empty schedule in both orders. For each owner the [collector](../ci/descriptor_timeline.py) checks every interval against the first eligible local completion, including every skipped interval. It verifies the original end, actual release, final barrier and SET group membership, and reconciles the command counts with INFO.

## Latency and recovery

Matched counts local descriptors delayed. Requested sums the remaining time when they first reached the interval. Overrun sums the time from the scheduled end until the next successful poll of that descriptor. All times are milliseconds. Both p99 columns measure scheduled arrival to verified reply. Full covers 163,200 GETs. Eight seconds covers 108,800 GETs due during replay. The last two columns count GETs over the original threshold in those eight seconds and the subset that already waited that long for the previous reply. The exact threshold is 47,185,920 ns.

| Source | Pass | Matched | Requested ms | Overrun ms | Full p99 ms | Eight seconds p99 ms | ≥47.186 ms | Prior wait ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| None | 1 | 0 | 0.000 | 0.000 | 0.558 | 0.554 | 0 | 0 |
| 5 | 1 | 893 | 1377.034 | 2.319 | 0.634 | 0.658 | 0 | 0 |
| 6 | 1 | 901 | 1408.268 | 6.310 | 0.610 | 0.659 | 0 | 0 |
| 7 | 1 | 785 | 790.539 | 4.753 | 0.544 | 0.539 | 0 | 0 |
| 8 | 1 | 10 | 1.869 | 0.007 | 0.564 | 0.564 | 0 | 0 |
| 9 | 1 | 3 | 0.613 | 0.001 | 0.537 | 0.531 | 0 | 0 |
| 10 | 1 | 758 | 715.528 | 4.224 | 0.545 | 0.551 | 0 | 0 |
| 10 | 2 | 744 | 699.862 | 2.882 | 0.546 | 0.557 | 0 | 0 |
| 9 | 2 | 3 | 0.827 | 0.005 | 0.570 | 0.553 | 0 | 0 |
| 8 | 2 | 4 | 0.633 | 0.002 | 0.534 | 0.539 | 0 | 0 |
| 7 | 2 | 784 | 764.282 | 2.976 | 139.723 | 0.554 | 0 | 0 |
| 6 | 2 | 900 | 1408.270 | 3.755 | 0.684 | 0.691 | 0 | 0 |
| 5 | 2 | 889 | 1389.050 | 4.766 | 0.626 | 0.663 | 0 | 0 |
| None | 2 | 0 | 0.000 | 0.000 | 0.555 | 0.555 | 0 | 0 |

Across both passes, 6,674 of 9,586 intervals caught a local descriptor. Of those, 5,851 belonged to foreground SETs, 653 to cleanup and 170 to expiry. Total requested time was 8.557 of 17.369 owner-seconds in the source intervals (49.3%). There were 32.000 ms of overruns in aggregate. The largest single overrun was 0.743 ms. Because the preserved spacing also reduces the amount of time applied, this test cannot isolate spacing alone. The [matched delay experiment](descriptor-pulses.md#longer-bursts-with-grouping-enabled) held the total requested time constant.

All 14 trials completed 2,688,000 commands including 403,200 SETs, with no refusals. Each process was killed and the ordinary server recovered the target. All 109,480 key states matched the expected ledger. Each of 106,148 reads of timed writes agreed with the recorded server deadline, including four whose result was uncertain from client timing alone. These runs cover process failure with the target still powered.

## The later slowdown

The only GETs above the threshold in the entire suite came from source 7, pass two. The last hold ended 7.998408 s after the trigger. All 20 connections had a new command due after that release with the previous command already complete. The last such points before the first slow GET were at least 10.348 s after the trigger. The 6,212 slow GETs were due between 10.352940 and 10.839940 s. Of those, 6,169 had waited at least 47.186 ms for the previous reply before they could be sent.

For that interval, start at the earliest of those 20 fresh commands and end at the last slow GET completion. Combine the timestamps for dispatch and completion, the endpoints of each client's longest gap between checks, every recorded server request phase and the observation, release and final flush of every asynchronous descriptor. The three longest gaps between timestamps were **18.634, 15.113 and 11.033 ms**.

- In the first gap three commands were outstanding. Two had already passed the server's send marker. The third had entered the server but had yet to issue. Both client workers had a gap between checks spanning the entire interval.
- In the next gap all 20 connections had outstanding commands, spread across all four owners. Seven were admitted but still waiting to issue, 11 were issued and two had results ready. All 20 client check gaps spanned the interval.
- The third gap also covered all 20 connections and both workers.

This shows a loss of recorded progress across multiple parts of the same guest. An unrecorded I/O, a scheduling delay or another system event could contribute. There is no host scheduling trace to prove a VM pause. In a [follow-up with independent clocks and a second client kernel](guest-period.md), the Linux client experienced a long queue with no artificial delays. In that run, all four owners, both client workers and a separate busy observer had 31 shared gaps of at least 1 ms.

## How much delay traveled through SETs?

In each replay, [reconstruct the serial connections](publication-classes.md#replaying-shorter-sets) from the first scheduled request. All scenarios preserve GET service and dispatch overhead. Earlier removes time a SET queued on its owner during a hold on a preceding publication. Own removes time in the hold on the SET's own descriptor. Both removes these disjoint intervals. Zero SET RTT removes all SET round trips. Columns through Zero SET RTT report reranked GET p99 during the eight seconds. The final column is the worst measured GET across the whole run. All times are milliseconds.

| Source | Pass | Observed | Earlier | Own | Both | Zero SET RTT | Worst GET in 12 s |
|---|---:|---:|---:|---:|---:|---:|---:|
| None | 1 | 0.554 | 0.554 | 0.554 | 0.554 | 0.554 | 3.486 |
| 5 | 1 | 0.658 | 0.634 | 0.579 | 0.552 | 0.551 | 8.440 |
| 6 | 1 | 0.659 | 0.620 | 0.579 | 0.546 | 0.546 | 4.314 |
| 7 | 1 | 0.539 | 0.536 | 0.523 | 0.519 | 0.519 | 2.134 |
| 8 | 1 | 0.564 | 0.564 | 0.564 | 0.564 | 0.564 | 8.551 |
| 9 | 1 | 0.531 | 0.531 | 0.531 | 0.531 | 0.531 | 4.417 |
| 10 | 1 | 0.551 | 0.549 | 0.539 | 0.538 | 0.538 | 2.484 |
| 10 | 2 | 0.557 | 0.554 | 0.547 | 0.544 | 0.544 | 1.859 |
| 9 | 2 | 0.553 | 0.553 | 0.553 | 0.553 | 0.551 | 8.431 |
| 8 | 2 | 0.539 | 0.539 | 0.539 | 0.539 | 0.539 | 4.061 |
| 7 | 2 | 0.554 | 0.550 | 0.541 | 0.538 | 0.538 | 178.952 |
| 6 | 2 | 0.691 | 0.660 | 0.615 | 0.581 | 0.578 | 9.304 |
| 5 | 2 | 0.663 | 0.631 | 0.582 | 0.551 | 0.551 | 3.353 |
| None | 2 | 0.555 | 0.555 | 0.555 | 0.555 | 0.551 | 9.523 |

In sources 5 and 6, removing both overlaps lowered p99 by 0.106–0.113 ms. Dropping every SET round trip left p99 at 0.519–0.578 ms across all fourteen windows. These fixed-service estimates leave an important latency gap even if writes cease to block the client. The next measurement should distinguish time in GET processing, connection handling and poll scheduling.

The original 47 ms recording [lacked per-command callback times](remote-ssd.md#what-caused-the-47-ms-tail). The six later inputs show what happened under their own schedules. They cannot establish the triggering event in that earlier minute.

## Reproduce

From the repository root, verify [the summaries](results/docker-descriptor-timeline.jsonl) against the original schedules and regenerate the tables.

```sh
python3 -B ci/descriptor_timeline.py --results docs/results/docker-descriptor-timeline.jsonl
python3 -B tests/descriptor_pulse_results.py
```

For fresh timings use the [isolated allocator image](allocator.md#reproduce) with CPUs 0 through 11, no external network, no host devices and a fresh output directory. In the container build directory run the following.

```sh
bash /src/ci/stall.sh descriptor-timeline
python3 -B /src/ci/descriptor_timeline.py --collect /out > /out/timeline.jsonl
```

The archive retains hashes, per-owner counts, durations, expiry checks, client timing summaries and replay estimates. Raw traces stay outside Git. Different machine scheduling will change which writes intersect the windows and how long they wait.
