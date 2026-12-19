# What occupies a storage owner while SETs wait?

The [first paired SSD minute](ssd-space.md#what-ran-while-sets-were-queued) left 41% of cumulative SET queue time outside foreground operations. The next comparison times asynchronous maintenance on the same steady clock as the owner queue. This is diagnostic instrumentation. It changes neither the write protocol nor the default scheduling policy.

## SSD comparison

**Earlier durable SETs occupied the connection for 70–72% of the time spent by the slowest 1% of GETs.** The biggest individual SET stage was the commit descriptor write. In each traced minute that stage alone accounted for at least 4.62 seconds of the 13.90–14.64 cumulative seconds that these reads waited for prior SETs. Both flushes together accounted for at most 0.125 seconds. Keep both durability barriers. The [next experiment](ssd-commands.md) separates descriptor command completion from surrounding reactor work.

On December 19, 2026 [9f7fe29](https://github.com/nphase/towerdb/commit/9f7fe2933dfdb83015b4bb1c4a73b6f54a2db4c6) ran on a fresh pair of 16 and 8 vCPU N2 guests with Linux 7.0.0-1021-gcp and SPDK 25.05. The [eight retained trials](results/gce-pcie-maintenance.jsonl) used one virtual PCIe controller. Each trial ran a minute of 85% reads and 15% writes, then killed the database, reset the controller and checked 58,000 final key states. All 7,680,000 commands completed, including 1,152,000 durable SETs with zero refusals. **5,673,447 of 6,528,000 GETs missed 250 µs.** Every one-second window missed the p99 target. The [cross-host restore](remote-ssd.md#cold-restore-on-a-separate-kernel) passed 928,000 more key checks on file copies.

- **Cleaning and expiry explain 97.3–97.5% of SET queue time outside foreground operations in these traces.** Of all time waiting at the owner, 57.9–58.7% overlapped other foreground work, 38.1–39.0% cleaning and 2.0% expiry. The remaining 1.0–1.2% includes scheduling and unmeasured work. About two thirds of the time charged to cleaning was between staging and publication. The old trace lacks the markers to split its own residual.
- **Page pacing did not consistently improve the tail.** With tracing off, scheduled p99 changed from 1.835 to 1.800 ms in the first pair and from 1.772 to 1.802 ms in the second. Cleaning completed 102,265–102,650 publications per run. At this fill level pacing changed little of the total work. Leave it optional.
- **Client polling gaps were uncommon in slow round trips.** Of 2,815,065 traced GETs with round trips of at least 250 µs, 2,808,629 had no gap as long as 50 µs and 102 had a gap of at least 250 µs. In 93.8–94.2% of slow round trips, neither the server interval nor the remainder alone reached 250 µs. Both portions need attention. The remainder includes client and network activity.
- **The original bursts did not recur.** We fixed the original nine scheduled seconds before comparing matching controls. Those seconds covered 15% of each minute and contained 97.7% of the original prior-reply waiting time. They accounted for 13.5–16.5% in the eight new minutes. None of the fifteen repeat minutes had even one GET reaching the original p99 bin. A deterministic feature of the request sequence alone is unlikely to explain the earlier bursts. The [first run](remote-ssd.md#what-caused-the-47-ms-tail) lacks server timings and client poll intervals, so the initiating event remains unknown.

The tables use `trace` and `plain` for default cleaning with and without diagnostics. `pacetrace` and `pace` enable page pacing. The first table uses every command. The middle two use the slowest 8,160 GETs per trace. The final table compares all matching runs against the original windows. Cumulative times add across waiting clients. Rounding can display a nonzero duration as zero.

| Run | GET p99 ms | RTT p99 ms | Worst second p99 ms | SET queue s | Foreground s | Cleaning s | Expiry s | Other s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| trace1 | 1.808 | 0.600 | 2.306 | 36.316 | 21.276 | 13.938 | 0.729 | 0.373 |
| plain1 | 1.835 | 0.603 | 2.507 | – | – | – | – | – |
| pace1 | 1.800 | 0.589 | 2.658 | – | – | – | – | – |
| pacetrace1 | 1.806 | 0.585 | 2.621 | 36.231 | 20.991 | 14.110 | 0.716 | 0.414 |
| pacetrace2 | 1.829 | 0.591 | 2.376 | 37.617 | 22.076 | 14.348 | 0.768 | 0.425 |
| pace2 | 1.802 | 0.585 | 2.691 | – | – | – | – | – |
| plain2 | 1.772 | 0.595 | 2.580 | – | – | – | – | – |
| trace2 | 1.794 | 0.596 | 2.376 | 36.168 | 20.992 | 14.039 | 0.732 | 0.405 |

| Run | Slowest 1% total s | Prior GET s | Prior SET s | Other blocked s | Other dispatch s | GET round trip s |
|---|---:|---:|---:|---:|---:|---:|
| trace1 | 19.680 | 1.222 | 13.990 | 0.022 | 0.074 | 4.371 |
| pacetrace1 | 20.072 | 1.366 | 14.424 | 0.023 | 0.067 | 4.192 |
| pacetrace2 | 20.298 | 1.420 | 14.642 | 0.025 | 0.069 | 4.142 |
| trace2 | 19.855 | 1.398 | 13.901 | 0.021 | 0.064 | 4.472 |

| Run | SET queue foreground s | Cleaning s | Expiry s | Other queue s | Preparation s | Data s | Descriptor s | Both flushes s | Handoff s | Outside s | Unplaced s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| trace1 | 2.853–3.310 | 2.607–2.914 | 0.121–0.136 | 0.015–0.016 | 1.647–1.665 | 0.700–0.708 | 4.722–5.119 | 0.111–0.111 | 0.000–0.000 | 0.011–1.214 | 0.000 |
| pacetrace1 | 2.960–3.428 | 2.725–3.052 | 0.154–0.168 | 0.018–0.019 | 1.739–1.764 | 0.711–0.719 | 4.723–5.114 | 0.109–0.109 | 0.000–0.000 | 0.051–1.287 | 0.000 |
| pacetrace2 | 2.983–3.469 | 2.618–2.927 | 0.132–0.148 | 0.018–0.019 | 1.755–1.778 | 0.727–0.737 | 5.015–5.420 | 0.123–0.124 | 0.001–0.001 | 0.019–1.270 | 0.000 |
| trace2 | 2.879–3.326 | 2.601–2.910 | 0.147–0.163 | 0.016–0.017 | 1.634–1.653 | 0.699–0.707 | 4.621–5.001 | 0.113–0.114 | 0.001–0.002 | 0.009–1.190 | 0.000 |

| Run | GET p99 ms | Longest GET ms | Seconds reaching original bin | Peak backlog | Wait in original burst seconds |
|---|---:|---:|---:|---:|---:|
| First | 47.251 | 110.538 | 9 | 827 | 97.7% |
| Slot 1 | 2.122 | 11.123 | 0 | 20 | 11.5% |
| Slot 8 | 2.126 | 22.633 | 0 | 17 | 12.3% |
| Slot 9 | 1.972 | 9.937 | 0 | 30 | 14.8% |
| Slot 16 | 2.044 | 10.380 | 0 | 20 | 18.7% |
| Slot 17 | 2.011 | 43.579 | 0 | 15 | 52.2% |
| Slot 24 | 2.007 | 10.093 | 0 | 22 | 16.9% |
| Slot 25 | 2.095 | 10.133 | 0 | 22 | 14.4% |
| trace1 | 1.808 | 7.103 | 0 | 15 | 14.9% |
| plain1 | 1.835 | 8.293 | 0 | 18 | 15.6% |
| pace1 | 1.800 | 8.146 | 0 | 21 | 15.4% |
| pacetrace1 | 1.806 | 9.005 | 0 | 19 | 15.7% |
| pacetrace2 | 1.829 | 6.983 | 0 | 33 | 16.4% |
| pace2 | 1.802 | 7.176 | 0 | 23 | 13.5% |
| plain2 | 1.772 | 9.853 | 0 | 17 | 15.4% |
| trace2 | 1.794 | 6.996 | 0 | 15 | 16.5% |

## Recording and accounting

In the [native server](../src/server.cpp), combining a version 2 sized owner watch with a request watch and asynchronous reclamation enables [version 3 events](../src/owner_watch.hpp). Each owner uses its existing 4 MiB event area. The owner reserves a row when it starts cleaning or a nonempty expiry batch. It records source completion, prior read drain, staging and final publication. Cleaning includes planning. Expiry starts immediately after a nonempty plan. An expiry batch that needs no publication ends at the staging decision. No record includes keys or values.

Read both sealed memory files after process exit. The [reader](../ci/owner_watch.py) rejects dropped events, overlapping maintenance, invalid stage order and unfinished work starting before the last measured reply. It accepts a trailing open slice after that reply. The number of completed publications at the final reply and at process loss must bracket the owner's INFO counters. A new publication can finish between INFO and SIGKILL.

The [queue analysis](../ci/pcie_queue.py) charges elapsed nanoseconds for each waiting command. It first merges foreground intervals on the same owner, including GETs that overlap a cleaner read. It then intersects the remaining time with the four stages of cleaning and the four stages of expiry. The last category includes uninstrumented work and scheduling. Time across multiple waiting commands adds up, so these sums can exceed wall time. Overlap alone cannot tell whether the CPU, device or another dependency delayed a particular completion.

The [client](../tools/latency.cpp) can also use `--windows-gaps` with `--trace-requests` on a churn run. The gap includes all time between consecutive checks of the pending connection. Client and server timestamps stay in their respective clock domains.

## Which SET stages held up the slowest reads?

The [tail analysis](../ci/blocked_queue.py) selects exactly 8,160 GETs per minute by scheduled latency, breaking ties in arrival order. For each, split elapsed time into waiting for preceding GET and SET exchanges, gaps between those exchanges before the connection becomes available, other dispatch time and its own round trip. A single delayed exchange can occupy a connection across several scheduled arrivals.

Consider a preceding SET. The client timestamp just before attempting to send and the timestamp after checking its reply must bracket the server interval from admission through reply readiness. The server's final send timestamp can fall outside this bracket. Use only elapsed durations, assuming comparable rates for the two monotonic clocks. If the measured server interval is longer than the round trip, keep the full contribution in the unplaced column.

Place the server interval as early and as late as the client timestamps allow. Within one outstanding exchange, later scheduled GETs on that connection can accumulate and none can complete. Moving a stage later can therefore only increase its contribution. These two placements give bounds on cumulative waiting time for each stage. The portions before admission and after ready take the opposite endpoints. The report checks both complete sums. These bounds describe time overlap. They do not predict how much faster a modified server would be.

## Reproduction

Use only the [disposable SSD setup](remote-ssd.md) with the serial guard, independent kernels and reset hook. Select `--pcie-maintenance` on both hosts. Slots 26 through 33 require at least 113 half-GiB regions in the test namespace. Each slot uses a separate 512 MiB range. Each minute offers 960,000 requests over 20 persistent mutual TLS connections after loading 58,000 keys. The first pass uses traced and plain default cleaning, then plain and traced [page pacing](reclaim-pacing.md). The second pass reverses the order. The client schedule and two durable flushes stay fixed. Preserve the client ledger, owner recording and request file until verification completes.

```sh
python3 -B ci/wire_report.py --pcie-maintenance --separate-kernels --collect /out > schedule.jsonl
python3 -B ci/maintenance_report.py --pcie /out > maintenance.jsonl
python3 -B ci/maintenance_report.py --results maintenance.jsonl
```

For a single-host diagnostic in an isolated Linux test environment with SPDK and the scratch binaries, run the following from the build directory. Use a fresh directory per pass. Omit `--trace` for an uninstrumented control or add `--pace` for page pacing. The target runs on a temporary AIO file and serves NVMe/TCP. The server alone is killed.

```sh
PYTHONPATH=/src/tests python3 -B /src/ci/maintenance_trial.py /out/trace1 --trace
python3 -B /src/ci/maintenance_report.py --collect /out/trace1 > local.jsonl
python3 -B /src/ci/maintenance_report.py --results local.jsonl
```

To regenerate the four comparison tables from the committed summaries, run the following. The second command also prints the original burst windows.

```sh
python3 -B ci/maintenance_report.py --results docs/results/gce-pcie-maintenance.jsonl
python3 -B ci/pcie_tail.py docs/results/gce-pcie-failure.json --compare docs/results/gce-pcie-maintenance.jsonl
```

## Local recorder validation

The [local runs](results/docker-maintenance.jsonl) checked the implementation under overload on a shared Docker host. In the first trace a 60-second schedule took 270.44 seconds to finish. The subsequent untraced file-backed control exceeded the 600-second client timeout during concurrent local testing. It produced no complete ledger and has no recovery result. That leaves no paired estimate of tracing overhead on the file-backed target.

Repeating both arms on a temporary memory filesystem with the same SPDK AIO target gave 3.07 s scheduled GET p99 without tracing and 1.60 s with tracing. Both missed the latency goal. The three completed trials each recovered all 58,000 expected key states after process loss. The first trace covered 88,415 cleaning commits and 8,983 expiry commits, plus one empty publication decision. The owner counts matched INFO. These are checks on the recorder and accounting, separate from the remote SSD trials.

Run `python3 -B ci/maintenance_report.py --results docs/results/docker-maintenance.jsonl` to verify the retained results.
