# Cleanup at 75% and 76% occupancy

The question is whether starting cleanup one percentage point later reduces the work of finding obsolete records once all four owners have begun cleaning. A is the ordinary 75% trigger. H starts at 76%. Both use the same physical capacity, four-extent publication limit, separate source reads, combined writes and durability settings. Page pacing is off. Neither test changes the server default.

## How to measure it

Use the [settlement and recovery procedure](idle-drain.md#how-to-read-the-results). Start all arms from identical files within a series. Count all writes through the last automatic cleanup and check every key after process loss. When a higher trigger leaves more stale pages at rest, part of any apparent saving comes from releasing fewer pages.

The [sampler](../ci/cleanup_room.py) waits for the client to flush the middle one-second window and asks for INFO once. The load continues. It records whether the following window was still absent when the call finished. The client windows split GETs by scheduled arrival. Each one-second window contains 2,550 GETs, with 26 late replies sufficient to fail. A late reply took at least 250 µs from scheduled arrival. The worst p99 in the second half is the maximum of those one-second percentiles.

The owner counters use a different boundary. Sampled SETs sum completed groups and their additional members. Owners cleaning so far counts owners with a recorded cleanup commit by that observation. First bytes count the pages written by the owners so far. Later bytes include everything from that observation through confirmed idle. The sampler also splits live pages copied by the cleaner. INFO reads several counters in succession, so no exact association with the last SET of the first half is possible. Retain the counters even when the sample is late.

## Reproduce

Follow the [SPDK build instructions](idle-drain.md#reproduce). Use an empty output path and build directory containing the same four binaries. The short series is a functional check. The larger comparison reverses order for the second pair.

```sh
python3 -B /src/ci/live_churn_trial.py /out/room-pilot --count 16000 --seconds 12 --rate 3000 --compare-cleaning AH --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/room --count 1000000 --seconds 120 --rate 3000 --compare-cleaning AHHA --settle-cleaning --reopen-pct 95
python3 -B /src/ci/drain_report.py /out/room-pilot AH
python3 -B /src/ci/drain_report.py /out/room AHHA
```
