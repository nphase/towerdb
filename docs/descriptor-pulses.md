# Can short delays in commit writes explain a 47 ms GET queue?

**Yes, in a controlled test.** Holding back 158 consecutive descriptor completions on each of four owners pushed scheduled GET p99 to **60.49 and 66.06 ms** in the eight seconds containing the injections. Holding back every sixth completion instead gave **1.71 ms** in both orders. Both arms used the same list of delays, repeated the same number of times. No individual requested delay reached 3.51 ms.

The [original virtual SSD minute](remote-ssd.md#what-caused-the-47-ms-tail) recorded 47.25 ms GET p99. Its [client counters](ssd-waits.md) put most of that delay before send. The original controller timings are missing. This experiment reproduces a queue of that magnitude using a real database and a synthetic delay schedule. It cannot establish which device, host or client event started the original bursts.

**Recovery passed in all 42 trials.** All 8,064,000 operations completed, including 1,209,600 durable SETs. All 328,440 key checks after process loss matched. The final client digest was identical across every arm. None of the 42 trials met the 250 µs target. These checks cover a local RAM target with power maintained.

[Follow-up tests](cleanup-pulses.md) apply the paired delays to different cleanup batch sizes. At 240 ms into the bursts the wider, paced configuration had 83% fewer pending GETs. The same study measures read reuse independently.

## Could a delay after a write prevent these stalls?

A cleaner issued the first descriptor in [1,650 of 2,597 four-owner stalls](descriptor-progress.md) on later virtual SSD runs. We checked what the scheduler could have observed at the start of each cleaning slice. The [collector](../ci/descriptor_cadence.py) verifies the archived request and owner recordings. Across ten minutes it found 1,019,480 cleanup starts in complete seconds. The table covers the four minutes with two descriptor pages, runs 5, 6, 7 and 10. The six runs with 512 pages had no qualifying four-owner groups.

| At the start of cleanup | All starts | First in a qualifying group |
|---|---:|---:|
| Count | 404,685 | 1,650 |
| Previous publication on this owner was a SET group | 308,751 (76.3%) | 1,212 (73.5%) |
| Previous publication completed less than 50 µs ago | 276,244 (68.3%) | 1,129 (68.4%) |
| Previous publication completed less than 250 µs ago | 403,485 (99.7%) | 1,650 (100%) |
| A publication with a slow descriptor completed on this owner less than 1 ms ago | 23,456 (5.8%) | 100 (6.1%) |
| Median completions across all four owners in the preceding millisecond | 5 | 5 |

Count a group of SETs once at the ready timestamp after the final flush. Count cleanup and publishing expiry slices at their completion markers. Omit read-only expiry checks. Match each slow descriptor (at least 250 µs from submission to callback) to its enclosing publication. The [counts](results/gce-descriptor-cadence.jsonl) include a histogram of prior completions across owners, from zero through nine or more. The history ends just before cleanup starts.

A fixed pause of 250 µs after each publication would affect nearly all observed cleanup starts. A pause after a recent slow descriptor would cover only 100 of the 1,650 leading starts. These figures describe eligibility on the original timeline. Changing the schedule could change the order and cost of subsequent operations. We left the scheduler defaults unchanged.

## Test design

- Use the second write times from the [79-pair sequence](results/gce-write-bursts.jsonl) in [virtual SSD probe 1](write-bursts.md). The first position advanced through 8,192 addresses. The second alternated between two. The sequence starts at pair 3,587 on owner 1 and was selected for its ability to build a long queue. The 79 durations total 120.667331 ms. Repeat the same sequence on all four owners for a controlled stress test. The original probe did not observe identical latencies on every owner.
- The [test server](../tests/descriptor_pulse.hpp) waits for the real, successful asynchronous descriptor completion, then postpones the final flush by the selected duration. It keeps polling other work. Data writes, the first barrier, descriptor writes and the final barrier all reach the SPDK target. An acknowledgement still requires the final flush. Delays apply to foreground, cleaner and expiry descriptors alike. The test binary accepts only the local four-owner NVMe/TCP fixture. The ordinary server has no delay hook.
- Use a fresh 64 MiB RAM target per trial, uncached reads and a packed circular log with a 93% cleaning trigger. Preload 7,820 mixed records. Run 20 persistent authenticated loopback connections at 16,000 operations/s for 12 seconds. The 85/15 workload uses 1, 4 and 8 KiB values and up to 256-byte keys. One in 16 scheduled SETs uses a 100 ms expiry. The server and load generator share a Linux VM. The original trial used separate VMs, mutual TLS, 58,000 keys and a virtual PCIe Local SSD.
- Start the common clock at the first owner to observe its 3,000th asynchronous descriptor. Each owner starts on its next eligible completion, including the triggering one. In the first design, launch a sequence every second for eight seconds. In the paired design, concatenate two copies every two seconds for eight seconds. Each delayed owner gets 632 holds totaling **965.338648 ms** of requested delay per run. Real storage time, scheduling gaps and excess time until the next check are additional. A sequence must finish before the next deadline.
- After replies drain, kill the process, restart the ordinary server with the cache and packing disabled and verify every value or expected absence against the independent client ledger. This checks process loss with power maintained. [Physical power interruption and independent replacement](operations.md) remain open.

**Modes.** Plain logs the same positions with zero delays. Spaced delays every sixth descriptor. Burst delays consecutive descriptors. Yield adds [one queued SET group ahead of automatic cleanup](yield-reclaim.md) to burst. Paced adds [page-based cleanup pacing](reclaim-pacing.md) to burst. Solo limits the burst run to one SET per commit. Other arms allow eight SETs and use group pacing, as in the original [failed run](results/gce-pcie-failure.json). A pair suffix indicates two copies per trigger. Each comparison reverses the order on pass two.

**Reading the tables.** GET p99 uses the full 12 seconds from scheduled arrival to verified reply. RTT starts at send. Eight seconds p99 reranks the 108,800 GETs due during the eight seconds beginning at the trigger. Both threshold counts cover the full run. The threshold is 47,185,920 ns, the lower edge of the original p99 histogram bin. The first count uses scheduled latency. The second requires that much wait for a previous reply before send. The last column is the share of the slowest 1,632 GETs’ total latency spent waiting for previous replies. SETs joined counts followers sharing a foreground publication.

## Longer bursts with grouping enabled

[All eight paired trials](results/docker-descriptor-pairs.jsonl) ran with up to eight SETs per commit. During the eight scheduled seconds of the two burst runs, **5,398 of 5,520** GETs reaching the threshold had already waited that long for earlier replies. In both spaced controls, zero GETs reached the threshold in the entire run. In the two burst runs 94.9–95.0% of cumulative GET waiting during the eight seconds overlapped at least one held descriptor. To measure overlap, merge intervals across all four owners before intersecting each GET's wait. This includes other owners and does not imply the request depended on every overlapping write.

| Mode | Pass | Cleanup commits | SETs joined | GET p99 ms | RTT p99 ms | Eight seconds p99 ms | ≥47.186 ms | Already waiting ≥47.186 ms | Wait in slowest 1% |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| spacedpair | 1 | 27,133 | 778 | 1.374 | 0.728 | 1.712 | 0 | 0 | 65.3% |
| burstpair | 1 | 26,908 | 1,728 | 144.179 | 1.679 | 66.060 | 7,045 | 6,958 | 99.5% |
| yieldpair | 1 | 26,943 | 1,120 | 63.046 | 0.741 | 69.730 | 3,618 | 3,557 | 99.1% |
| pacedpair | 1 | 26,843 | 1,197 | 50.790 | 0.590 | 57.082 | 2,108 | 2,046 | 98.9% |
| pacedpair | 2 | 26,837 | 1,164 | 45.744 | 0.586 | 50.332 | 1,448 | 1,411 | 99.4% |
| yieldpair | 2 | 26,996 | 1,041 | 60.817 | 0.724 | 65.602 | 3,583 | 3,498 | 99.0% |
| burstpair | 2 | 26,997 | 1,141 | 55.050 | 0.723 | 60.490 | 2,565 | 2,496 | 99.0% |
| spacedpair | 2 | 27,334 | 779 | 1.427 | 0.721 | 1.708 | 0 | 0 | 69.8% |

**The slowdown followed the injection schedule.** Each row below shows scheduled GET p99 in milliseconds by second from the trigger. Both treatments applied all 158 delays in the first second of every two-second interval. On the ordinary burst arm the final hold ended within 280 ms of each trigger. Seven of the eight seconds containing these holds crossed the original threshold (bold). All eight intervening seconds were below 0.57 ms. None of the 16 seconds with the spaced schedule crossed the threshold.

| Mode | Pass | 0–1 s | 1–2 s | 2–3 s | 3–4 s | 4–5 s | 5–6 s | 6–7 s | 7–8 s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| spaced | 1 | 2.22 | 0.71 | 2.27 | 0.56 | 2.15 | 0.53 | 2.15 | 0.51 |
| spaced | 2 | 2.23 | 0.60 | 2.22 | 0.56 | 2.22 | 0.56 | 2.20 | 0.53 |
| burst | 1 | **76.94** | 0.56 | **69.86** | 0.53 | **87.95** | 0.50 | 42.80 | 0.50 |
| burst | 2 | **68.94** | 0.56 | **80.35** | 0.51 | **65.21** | 0.54 | **54.07** | 0.53 |

**Full-run outlier.** In the first burst pair, 4,090 additional GETs outside the eight-second window crossed the threshold. The last hold ended at 6.650 seconds. In second 12, GET p99 reached 186.65 ms. The longest exchange in that second had a 60.25 ms gap in client checks. The experiment cannot assign that later slowdown to descriptor delay. Keep the 144.18 ms full-run result. The second pass reached 55.05 ms across the full run.

## Shorter bursts

[First comparison with individual client times](results/docker-descriptor-pulses.jsonl)

| Mode | Pass | Cleanup commits | SETs joined | GET p99 ms | RTT p99 ms | Eight seconds p99 ms | ≥47.186 ms | Already waiting ≥47.186 ms | Wait in slowest 1% |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| plain | 1 | 27,431 | 47 | 0.539 | 0.424 | 0.528 | 0 | 0 | 4.0% |
| spaced | 1 | 27,147 | 824 | 1.352 | 0.688 | 1.688 | 0 | 0 | 67.0% |
| burst | 1 | 27,067 | 1,149 | 21.135 | 0.716 | 24.740 | 45 | 40 | 97.7% |
| yield | 1 | 26,983 | 1,269 | 47.579 | 1.221 | 57.868 | 1,651 | 1,605 | 98.1% |
| paced | 1 | 26,937 | 1,213 | 17.891 | 0.580 | 21.299 | 15 | 11 | 97.0% |
| solo | 1 | 27,409 | 0 | 58.720 | 0.565 | 63.046 | 3,825 | 3,770 | 99.3% |
| solo | 2 | 27,342 | 0 | 59.965 | 0.523 | 64.160 | 4,085 | 4,024 | 99.2% |
| paced | 2 | 26,917 | 1,346 | 20.939 | 0.867 | 25.002 | 38 | 35 | 97.1% |
| yield | 2 | 27,043 | 1,071 | 19.268 | 0.668 | 22.544 | 15 | 13 | 97.1% |
| burst | 2 | 27,020 | 1,148 | 21.889 | 0.674 | 25.035 | 24 | 19 | 97.4% |
| spaced | 2 | 27,264 | 817 | 1.403 | 0.710 | 1.747 | 0 | 0 | 65.7% |
| plain | 2 | 27,324 | 367 | 18.907 | 0.632 | 33.751 | 656 | 616 | 97.4% |

The undelayed control in pass two had 656 GETs over the threshold and a 20.69 ms check gap on the longest exchange of second six. A long GET queue alone cannot identify storage as the cause. The launcher reported a shell parsing error after all 12 verified outputs were written because its source changed during execution. All 12 ledgers and binary recordings passed independent validation. We repeated the complete comparison with the final launcher.

[Repeat](results/docker-descriptor-repeat.jsonl)

| Mode | Pass | Cleanup commits | SETs joined | GET p99 ms | RTT p99 ms | Eight seconds p99 ms | ≥47.186 ms | Already waiting ≥47.186 ms | Wait in slowest 1% |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| plain | 1 | 27,515 | 74 | 0.595 | 0.448 | 0.601 | 0 | 0 | 20.2% |
| spaced | 1 | 27,132 | 1,145 | 97.124 | 1.202 | 104.858 | 4,080 | 4,047 | 99.1% |
| burst | 1 | 27,031 | 1,111 | 21.955 | 0.690 | 25.592 | 29 | 27 | 97.7% |
| yield | 1 | 27,006 | 1,050 | 20.873 | 0.683 | 24.478 | 40 | 36 | 97.2% |
| paced | 1 | 26,923 | 1,221 | 14.909 | 0.586 | 17.924 | 9 | 8 | 97.0% |
| solo | 1 | 27,443 | 0 | 131.858 | 0.904 | 137.888 | 9,059 | 8,970 | 99.3% |
| solo | 2 | 27,421 | 0 | 61.276 | 0.508 | 65.733 | 4,183 | 4,126 | 99.1% |
| paced | 2 | 26,866 | 1,205 | 20.152 | 0.563 | 23.757 | 14 | 12 | 97.9% |
| yield | 2 | 26,932 | 1,088 | 20.447 | 0.714 | 23.724 | 1 | 1 | 97.3% |
| burst | 2 | 26,946 | 1,453 | 62.325 | 1.247 | 22.381 | 2,683 | 2,632 | 98.9% |
| spaced | 2 | 27,287 | 815 | 1.323 | 0.679 | 1.673 | 0 | 0 | 67.2% |
| plain | 2 | 27,477 | 83 | 0.612 | 0.414 | 0.627 | 0 | 0 | 12.8% |

**Grouping had the clearest effect.** Across both comparisons with detailed client timing, the 32 one-second windows starting at each burst had p99 from 13.09 to 37.88 ms with grouping. With one SET per commit, all 32 reached 56.10 ms or higher. Each grouped run joined over a thousand SETs to an existing commit. In the original cloud run 13,418 SETs joined earlier commits, so a lack of grouping cannot explain the original delay.

Page pacing reduced p99 in the eight scheduled seconds in three of four comparisons with the ordinary burst arm. One improvement was just 0.033 ms. In the fourth pair p99 rose from 22.38 to 23.76 ms. Giving a queued SET group priority was inconsistent. Both policies still exceeded the 250 µs target. Keep the existing defaults until a dedicated device reproduces a benefit under ordinary traffic.

The repeat also showed why a single p99 is insufficient. Across the two comparisons, 30 of the 32 spaced seconds were below 3 ms. The last two triggered seconds of the first spaced run in the repeat exceeded 100 ms. The longest round trip in second eight started and ended between rounds, with a 16.5 ms gap in client checks. In the second burst run 2,675 of the 2,683 threshold crossings came outside the eight scheduled seconds. The undelayed control, polling gaps and events outside injection intervals show that other slowdowns exist on this VM.

## Pilot and validation

The [pilot](results/docker-descriptor-pilot.jsonl) retained the normal client output, hold intervals and all cold checks. Its separate timing file contained only the origin and zeroed rows. The [client](../tools/latency.cpp) now saves that file after the non-streaming window calculation has filled it. No individual waiting measurements from the pilot enter the other tables.

| Mode | Pass | Cleanup commits | SETs joined | GET p99 ms | RTT p99 ms |
|---|---:|---:|---:|---:|---:|
| plain | 1 | 27,381 | 54 | 0.545 | 0.421 |
| spaced | 1 | 27,226 | 806 | 1.425 | 0.729 |
| burst | 1 | 26,850 | 1,648 | 311.951 | 1.647 |
| yield | 1 | 27,043 | 1,019 | 22.249 | 0.720 |
| paced | 1 | 26,948 | 1,217 | 18.514 | 0.602 |
| paced | 2 | 26,885 | 1,231 | 15.368 | 0.593 |
| yield | 2 | 26,844 | 1,490 | 125.567 | 1.546 |
| burst | 2 | 27,010 | 1,128 | 19.137 | 0.689 |
| spaced | 2 | 27,224 | 823 | 1.376 | 0.699 |
| plain | 2 | 27,471 | 68 | 0.557 | 0.450 |

In the pilot’s first burst run, the longest round trip in second four was a SET scheduled at 3.310375 seconds. It had already waited until 3.379325 seconds to send, ahead of the first hold of that round at 3.383637 seconds. This is one reason to retain each run and the times around each injection.

## Reproduce the comparison

Build the [allocator image](allocator.md#reproduce) for the [isolated SPDK setup](../ci/stall.sh). Run each suite with a fresh empty output directory mounted at `/out`, from the build directory in a container with no external network or host devices. The tests need CPUs 0 through 11. Keep the launcher and source tree fixed while it runs.

```sh
bash /src/ci/stall.sh descriptor-pulses
python3 -B /src/ci/descriptor_pulses.py --collect /out > /out/pulses.jsonl
```

With a fresh output directory, run the paired schedule.

```sh
bash /src/ci/stall.sh descriptor-pairs
python3 -B /src/ci/descriptor_pulses.py --paired --collect /out > /out/pairs.jsonl
```

The [analyzer](../ci/descriptor_pulses.py) checks every hold's sequence number, observed completion and release time against the plan. It reconstructs the scheduled arrival, first possible dispatch and round trip of each GET using the same clock, checks every client second and verifies the cold ledger. The published rows contain hashes and summaries. The full binary traces remain outside the repository. The schedule lists each owner's first publication number, first observation and last release relative to client start, total excess delay and largest single excess, in nanoseconds. The last client window combines arrivals outside the eight-second interval.

Run `python3 -B tests/descriptor_pulse_results.py` from the repository root to verify the retained results, the cloud cadence counts and synthetic malformed recordings. Use the analyzer with `--results` and the appropriate `--paired` or `--pilot` flag to regenerate a table.
