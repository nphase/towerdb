# Cleanup cost through idle and restart

Each test compares three ways to schedule the same bounded automatic cleaner.

| Mode | Policy |
|---|---|
| A | Ordinary automatic cleanup. Each eligible turn can start a slice. |
| P | [Page pacing](reclaim-pacing.md) permits another slice on sufficient new pages, reserve pressure or a 10 ms timer after the previous slice. |
| D | [Page pacing with idle drain](reclaim-pacing.md#draining-after-writes-stop) replaces the recurring timer with 100 ms of write inactivity per owner. Until the next mutation, successive slices can run without that delay. |

## How to read the results

The [driver](../ci/live_churn_trial.py) restores the same four files and namespace identities for each arm of a series. Every arm starts with the same routing, load and client schedule. The native server uses durable writes, four owners, no TowerDB value cache and separate source reads on SPDK NVMe/TCP. Ring cleanup starts at 75%. Twenty persistent mutual TLS connections schedule 2,550 GETs and 450 SETs per second. Values are 8 KiB and keys are eight bytes. A subset of updates have a 100 ms TTL.

- GET p99 includes queueing from the scheduled arrival through client verification. RTT starts at dispatch. Percentiles use the client histogram upper edge capped at the observed maximum. At least 250 µs counts as late. Peak backlog comes from scheduled second boundaries.
- The first ratio uses owner pages sampled by INFO after the client exits. The final ratio uses target bytes through confirmed idle. Both divide by incoming key and value bytes. Written later is the fraction of final bytes beyond that first sample. The target and INFO are sampled at different times.
- Pages to release sums the net space each owner needs at that sample to fall strictly below its own trigger. The [settlement check](settled-cleaning.md) then waits past the last expiry and requires two unchanged idle samples at least 250 ms apart. Times run from driver exit to the second observation.
- Retired, copied and stale pages are measured through settlement. Each page is 4 KiB. Every new generation adds a descriptor. Every copied live value takes three pages. Retired minus copied measures net space recovered. Remaining stale pages include old versions and tombstones still below the trigger. The first slice of each lap is omitted from timer, growth and pressure counts.
- Only after settlement does the harness kill the server and target, reopen at 95% and verify the complete population with zero recovery writes. The VM stays powered. These are process-loss tests and controller traffic counts. Physical power loss and flash wear require dedicated drives.

## Three-second pilot

The [pilot](results/reclaim-reads/drain/pilot) used 16,000 records on a single 16-vCPU N2 VM. The client, server and SPDK target shared one Linux kernel. The target used four AIO files on tmpfs. The three arms ran in a fixed order. Each restart checked 15,913 live values and 87 expected absences.

| Run | GET p99 µs | GET RTT p99 µs | SET p99 µs | Late GETs | Failing seconds | Peak backlog |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 131.6 | 129.9 | 217.6 | 0 | 0 | 0 |
| 2-P | 149.2 | 149.0 | 340.5 | 9 | 0 | 0 |
| 3-D | 148.0 | 147.2 | 235.8 | 12 | 0 | 0 |

| Run | First ratio | Final ratio | Controller bytes | Written later | Pages to release | Idle confirmed s |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 24.649 | 24.651 | 272,887,808 | 0.0% | 0 | 0.48 |
| 2-P | 6.310 | 14.303 | 158,334,976 | 55.9% | 1,824 | 6.77 |
| 3-D | 5.017 | 13.788 | 152,637,440 | 63.6% | 2,112 | 0.54 |

| Run | Retired pages | Copied pages | Stale pages | Cleanup commits | Timer | Growth | Pressure | Open s | Scan s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 58,764 | 56,148 | 1,782 | 4,901 | — | — | — | 0.32 | 1.13 |
| 2-P | 32,952 | 30,336 | 1,782 | 2,746 | 2,317 | 422 | 0 | 0.32 | 1.14 |
| 3-D | 31,668 | 29,052 | 1,782 | 2,639 | 1,986 | 646 | 0 | 0.32 | 1.14 |

All three ended with 1,782 stale pages. D reached confirmed idle in 0.54 s versus 6.77 s for P. The first D sample represented only 36.4% of its final write traffic. A full minute with the same population can behave differently because the writer rotates through every key.

## One million keys

**The two idle-drain trials wrote 69.8% and 70.0% fewer bytes than ordinary automatic cleaning.** They saved only 2.3% against the original pacing policy. Their main advantage over that policy was how quickly they finished after traffic stopped. Confirmed idle took 13.2–13.3 seconds instead of 620–624 seconds. Automatic cleaning reached idle in under 1.4 seconds at much higher write cost.

The [six one-minute trials](results/reclaim-reads/drain/million) ran on the pilot VM with fresh images for this series. Ubuntu 24.04 ran the SPDK 25.05 target on guest CPU 1, native owners on 2, 4, 6 and 8, and the client on 10 and 11. The target used tmpfs. The client updated 27,000 distinct IDs in each minute. The six restarts each checked 998,311 full values and 1,689 expected absences, with no writes during recovery. Every SET succeeded. There were 161 late GETs among 918,000. All 360 scheduled seconds met the p99 goal. Unlike the [earlier traced comparison](million-controls.md), these runs had no per-request recording. The groups used different VMs. Keep their latency results separate.

| Run | GET p99 µs | GET RTT p99 µs | SET p99 µs | Late GETs | Failing seconds | Peak backlog |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 133.4 | 133.1 | 451.6 | 13 | 0 | 0 |
| 2-P | 145.4 | 145.2 | 314.4 | 32 | 0 | 0 |
| 3-D | 117.5 | 117.2 | 204.3 | 15 | 0 | 0 |
| 4-D | 115.6 | 114.9 | 207.4 | 26 | 0 | 0 |
| 5-P | 147.2 | 147.2 | 323.1 | 40 | 0 | 0 |
| 6-A | 151.0 | 150.5 | 470.5 | 35 | 0 | 0 |

| Run | First ratio | Final ratio | Controller bytes | Written later | Pages to release | Idle confirmed s |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 176.990 | 178.195 | 39,452,299,264 | 0.7% | 480 | 0.84 |
| 2-P | 7.845 | 54.767 | 12,125,319,168 | 85.7% | 61,032 | 623.65 |
| 3-D | 6.103 | 53.511 | 11,847,409,664 | 88.6% | 62,025 | 13.19 |
| 4-D | 6.103 | 53.511 | 11,847,409,664 | 88.6% | 62,025 | 13.28 |
| 5-P | 7.841 | 54.756 | 12,123,029,504 | 85.7% | 61,038 | 620.46 |
| 6-A | 174.998 | 177.209 | 39,234,129,920 | 1.2% | 634 | 1.35 |

| Run | Retired pages | Copied pages | Stale pages | Cleanup commits | Timer | Growth | Pressure | Open s | Scan s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 8,852,236 | 8,782,671 | 18,191 | 737,860 | — | — | — | 3.73 | 69.54 |
| 2-P | 2,693,932 | 2,624,367 | 18,191 | 224,538 | 212,958 | 11,574 | 0 | 3.93 | 68.65 |
| 3-D | 2,631,308 | 2,561,745 | 18,193 | 219,311 | 201,919 | 17,386 | 0 | 3.83 | 70.84 |
| 4-D | 2,631,308 | 2,561,745 | 18,193 | 219,311 | 201,919 | 17,386 | 0 | 3.83 | 68.59 |
| 5-P | 2,693,416 | 2,623,851 | 18,191 | 224,495 | 212,922 | 11,567 | 0 | 3.83 | 70.41 |
| 6-A | 8,803,071 | 8,733,504 | 18,189 | 733,763 | — | — | — | 3.83 | 73.69 |

The first post-traffic sample would understate total writes by 88.6% for D. Through idle, **each D run wrote 11.85 GB for 221.4 MB of SET payload**. Deferring work makes this first measurement particularly misleading. The six runs ended within four pages of each other in total stale space. Each owner finished between zero and four pages below the highest occupancy allowed without another pass.

### Why the busiest cleaner matters

The 75% trigger is 753,283 pages per owner. Starting room is how many more data pages fit before reaching that trigger. Each ratio below divides one controller's total written bytes by the incoming SET bytes routed to its owner.

| Owner | SETs | Starting room in pages | 1-A ratio | 2-P ratio | 3-D ratio | 4-D ratio | 5-P ratio | 6-A ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 6,728 | 4,158 | 118.61 | 50.90 | 49.97 | 49.97 | 50.89 | 118.58 |
| 1 | 6,676 | 5,406 | 83.62 | 47.60 | 47.12 | 47.12 | 47.57 | 83.61 |
| 2 | 6,791 | 3,372 | 141.35 | 55.18 | 53.49 | 53.49 | 55.18 | 141.30 |
| 3 | 6,805 | 192 | 366.66 | 65.21 | 63.31 | 63.31 | 65.21 | 362.83 |

Owner 3 began with 251,030 three-page records. Its 192 pages of room fit just 64 more full replacements before accounting for tombstones. It received 25.2% of SETs but made 52.2% of the live page copies in 1-A. This is a reason to test [one more percentage point of room](cleanup-room.md). It does not establish the causal contribution of starting occupancy on its own.

### Limits

One minute replaced only 2.7% of the population. Foreground SETs wrote just under 2% of a ring span on the least advanced owner. A cleaner can wrap by copying live records. Repeated wrap therefore does not establish sustainable performance as new data turns over. The one-million-key fixture covers 0.001% of the live capacity target. These are process restarts on a RAM target with no intervening traffic between confirmed idle and termination.

A separate [75% and 76% comparison](cleanup-room.md) samples the running owners halfway through the schedule.

## Reproduce

Use [the isolated Linux SPDK fixture](reclaim-pacing.md#reproduce) with 12 or more guest CPUs. The server and load generator build from [2f6d25f](https://github.com/nphase/towerdb/commit/2f6d25f97a860e52095329860ffeab914dd030d3). In the build directory, use a new output path for each series.

```sh
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib PATH=/opt/spdk/scripts:$PATH
cmake -S /src -B . -G Ninja -DCMAKE_BUILD_TYPE=Release -DTOWER_SPDK=ON
cmake --build . --target towerd latency towerctl route_counts
python3 -B /src/ci/live_churn_trial.py /out/pilot --count 16000 --seconds 3 --rate 3000 --compare-cleaning APD --settle-cleaning --reopen-pct 95
python3 -B /src/ci/reclaim_reads_report.py /out/pilot APD --settled
python3 -B /src/ci/live_churn_trial.py /out/million --count 1000000 --seconds 60 --rate 3000 --compare-cleaning APDDPA --settle-cleaning --reopen-pct 95
```

From the repository root run [the report](../ci/drain_report.py) and its [verification tests](../tests/drain_results.py) against the saved client streams and receipts.

```sh
python3 -B ci/drain_report.py docs/results/reclaim-reads/drain/pilot APD
python3 -B ci/drain_report.py docs/results/reclaim-reads/drain/million APDDPA
python3 -B tests/drain_results.py
```
