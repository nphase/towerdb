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
