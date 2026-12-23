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

A separate [75% and 76% comparison](cleanup-room.md) samples the running owners halfway through the schedule.

## Reproduce

Use [the isolated Linux SPDK fixture](reclaim-pacing.md#reproduce) with 12 or more guest CPUs. The server and load generator build from [2f6d25f](https://github.com/nphase/towerdb/commit/2f6d25f97a860e52095329860ffeab914dd030d3). In the build directory, use a new output path for each series.

```sh
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib PATH=/opt/spdk/scripts:$PATH
cmake -S /src -B . -G Ninja -DCMAKE_BUILD_TYPE=Release -DTOWER_SPDK=ON
cmake --build . --target towerd latency towerctl route_counts
python3 -B /src/ci/live_churn_trial.py /out/pilot --count 16000 --seconds 3 --rate 3000 --compare-cleaning APD --settle-cleaning --reopen-pct 95
python3 -B /src/ci/reclaim_reads_report.py /out/pilot APD --settled
```

From the repository root run [the report](../ci/drain_report.py) and its [verification tests](../tests/drain_results.py) against the saved client streams and receipts.

```sh
python3 -B ci/drain_report.py docs/results/reclaim-reads/drain/pilot APD
python3 -B tests/drain_results.py
```
