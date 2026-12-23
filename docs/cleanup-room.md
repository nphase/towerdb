# Cleanup at 75% and 76% occupancy

The question is whether starting cleanup one percentage point later reduces the work of finding obsolete records once all four owners have begun cleaning. A is the ordinary 75% trigger. H starts at 76%. Both use the same physical capacity, four-extent publication limit, separate source reads, combined writes and durability settings. The A and H settings leave pacing off. A separate H versus E comparison at 76% isolates the effect of adding page pacing with [100 ms idle drain](reclaim-pacing.md#draining-after-writes-stop). Neither test changes the server default.

## How to measure it

Use the [settlement and recovery procedure](idle-drain.md#how-to-read-the-results). Start all arms from identical files within a series. Count all writes through the last automatic cleanup and check every key after process loss. When a higher trigger leaves more stale pages at rest, part of any apparent saving comes from releasing fewer pages.

The [sampler](../ci/cleanup_room.py) waits for the client to flush the middle one-second window and asks for INFO once. The load continues. It records whether the following window was still absent when the call finished. The client windows split GETs by scheduled arrival. Each one-second window contains 2,550 GETs, with 26 late replies sufficient to fail. A late reply took at least 250 µs from scheduled arrival. The worst p99 in the second half is the maximum of those one-second percentiles.

The owner counters use a different boundary. Sampled SETs sum completed groups and their additional members. Owners cleaning so far counts owners with a recorded cleanup commit by that observation. First bytes count the pages written by the owners so far. Later bytes include everything from that observation through confirmed idle. The sampler also splits live pages copied by the cleaner. INFO reads several counters in succession, so no exact association with the last SET of the first half is possible. Retain the counters even when the sample is late.

## Short pilot

The [pilot](results/reclaim-reads/drain/room-pilot) ran both policies for 12 seconds apiece with 16,000 keys. Each restart verified 15,661 full values and 339 expected absences. Each owner had begun cleaning by the midpoint. Starting at 76% reduced controller bytes by 29.6% overall and 21.6% after the INFO sample. It left 658 more stale pages. Scheduled GET p99 rose from 121.1 to 129.3 µs. Every one-second window passed.

| Run | GET p99 µs | GET RTT p99 µs | SET p99 µs | Late GETs | Failing seconds | Peak backlog |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 121.1 | 120.8 | 219.4 | 9 | 0 | 0 |
| 2-H | 129.3 | 128.9 | 213.0 | 24 | 0 | 0 |

| Run | First ratio | Final ratio | Controller bytes | Written later | Pages to release | Idle confirmed s |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 23.893 | 23.894 | 1,058,017,280 | 0.0% | 0 | 0.49 |
| 2-H | 16.789 | 16.824 | 744,972,288 | 0.2% | 0 | 0.49 |

| Run | Retired pages | Copied pages | Stale pages | Cleanup commits | Timer | Growth | Pressure | Open s | Scan s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 231,700 | 216,678 | 2,534 | 19,349 | — | — | — | 0.32 | 1.13 |
| 2-H | 160,548 | 146,184 | 3,192 | 13,416 | — | — | — | 0.32 | 1.13 |

| Run | Trigger | First late | Second late | First failing s | Second failing s | Worst second-half p99 µs |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 75% | 9 | 0 | 0 | 0 | 127.1 |
| 2-H | 76% | 1 | 23 | 0 | 0 | 169.2 |

| Run | Sampled SETs | Owners cleaning so far | First bytes | Later bytes | First copies in pages | Later copies in pages |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 2,704 | 4 | 583,008,256 | 475,009,024 | 120,558 | 96,120 |
| 2-H | 2,705 | 4 | 372,543,488 | 372,428,800 | 73,179 | 73,005 |

## Two minutes at one million keys

**Starting cleanup at 76% reduced controller bytes by 77.5% and 77.6% across the two pairs.** GET p99 rose by 4.9 µs and 5.6 µs. SET p99 fell from 450–458 µs to 249–265 µs. All 480 one-second GET windows passed. The test updated 54,000 different records in each run. Every restart checked 996,625 full values and 3,375 absences with zero writes during recovery.

The [four runs](results/reclaim-reads/drain/room) restored their own common starting image. They followed the [one-minute series](idle-drain.md#one-million-keys) on the same 16-vCPU N2 guest with the same server and client binaries. Four owners, two client workers on 20 persistent mutual TLS connections, and the SPDK NVMe/TCP target shared a kernel. The four namespaces were backed by tmpfs. The live population occupied just under 75% of each ring at load. The client issued 2,550 GETs and 450 durable SETs per second. Each SET had an eight-byte key and 8 KiB value. The target received no other application traffic. Each restart followed process termination while the VM stayed powered.

| Run | GET p99 µs | GET RTT p99 µs | SET p99 µs | Late GETs | Failing seconds | Peak backlog |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 148.7 | 148.2 | 458.2 | 64 | 0 | 0 |
| 2-H | 153.6 | 151.3 | 264.7 | 94 | 0 | 2 |
| 3-H | 136.7 | 136.4 | 249.3 | 62 | 0 | 2 |
| 4-A | 131.1 | 130.8 | 450.0 | 46 | 0 | 0 |

| Run | First ratio | Final ratio | Controller bytes | Written later | Pages to release | Idle confirmed s |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 165.224 | 165.224 | 73,161,060,352 | 0.0% | 0 | 0.49 |
| 2-H | 37.137 | 37.137 | 16,444,477,440 | 0.0% | 0 | 0.49 |
| 3-H | 37.137 | 37.137 | 16,444,424,192 | 0.0% | 0 | 0.49 |
| 4-A | 165.997 | 166.093 | 73,546,141,696 | 0.1% | 182 | 0.48 |

| Run | Retired pages | Copied pages | Stale pages | Cleanup commits | Timer | Growth | Pressure | Open s | Scan s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 16,422,152 | 16,269,903 | 23,250 | 1,368,936 | — | — | — | 3.83 | 69.86 |
| 2-H | 3,603,620 | 3,491,544 | 63,423 | 300,473 | — | — | — | 4.03 | 69.51 |
| 3-H | 3,603,608 | 3,491,532 | 63,423 | 300,472 | — | — | — | 4.03 | 69.85 |
| 4-A | 16,508,932 | 16,356,684 | 23,251 | 1,376,169 | — | — | — | 3.83 | 69.34 |

### How much of the saving came from leaving old records in the log?

Each owner gained 10,044 data pages before the trigger, which moved from 753,283 to 763,327 pages. This gave the fullest owner room for 3,412 full replacements instead of 64 before accounting for tombstones. That owner's controller wrote 48.75 bytes per SET byte at 76%, down from 323.63–327.07 at 75%.

Each run added 165,374 foreground and expiry pages. At 76% the cleaner released 112,076 net pages and left 63,423 stale pages. At 75% it released 152,248–152,249 and left 23,250–23,251 stale pages. Delaying cleanup therefore saved work partly by releasing fewer pages. **It also reduced live pages copied per net page released from 106.9–107.4 to 31.2.** This measure divides copied pages by retired pages minus copied pages. It excludes descriptor writes.

### What happened after all four owners began cleaning?

| Run | Trigger | First late | Second late | First failing s | Second failing s | Worst second-half p99 µs |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 75% | 14 | 50 | 0 | 0 | 246.3 |
| 2-H | 76% | 52 | 42 | 0 | 0 | 174.3 |
| 3-H | 76% | 23 | 39 | 0 | 0 | 157.4 |
| 4-A | 75% | 13 | 33 | 0 | 0 | 186.4 |

| Run | Sampled SETs | Owners cleaning so far | First bytes | Later bytes | First copies in pages | Later copies in pages |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 27,006 | 4 | 38,595,407,872 | 34,565,652,480 | 8,589,597 | 7,680,306 |
| 2-H | 27,003 | 4 | 6,017,605,632 | 10,426,871,808 | 1,251,054 | 2,240,490 |
| 3-H | 27,004 | 4 | 6,017,781,760 | 10,426,642,432 | 1,251,090 | 2,240,442 |
| 4-A | 27,002 | 4 | 38,828,937,216 | 34,717,204,480 | 8,642,247 | 7,714,437 |

INFO completed before the next reported window in all four runs. By then every owner had committed at least one cleanup slice. The later write totals fell by 69.8% and 70.0% in the two pairs. This effect persisted after cleaning began. The measurements include only about 4% of a ring span of new full values on the least advanced owner. They cannot establish long-term write amplification or flash wear.

## Reproduce

Use a checkout containing the [updated trial driver](../ci/live_churn_trial.py) and the [SPDK build instructions](idle-drain.md#reproduce). Keep the sibling `ci`, `tests` and `tools` directories together. Use an empty output path and build directory containing the same four binaries. The short series is a functional check. The larger comparison reverses order for the second pair.

```sh
python3 -B /src/ci/live_churn_trial.py --help
python3 -B /src/ci/live_churn_trial.py /out/room-pilot --count 16000 --seconds 12 --rate 3000 --compare-cleaning AH --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/room --count 1000000 --seconds 120 --rate 3000 --compare-cleaning AHHA --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/room-drain --count 1000000 --seconds 120 --rate 3000 --compare-cleaning HEEH --settle-cleaning --reopen-pct 95
python3 -B /src/ci/drain_report.py /out/room-pilot AH
python3 -B /src/ci/drain_report.py /out/room AHHA
python3 -B /src/ci/drain_report.py /out/room-drain HEEH
```
