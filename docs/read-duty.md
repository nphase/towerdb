# Spacing the idle drain when GETs overlap

The [continuous-read experiment](read-interval.md#at-16000-operations-per-second) found that pacing by page count reduced writes but made GETs slower when only reads arrived. At 16,000 operations/s, the median one-second GET p99 rose by 86 and 124 µs in the seconds with evidence of paced cleanup. This follow-up tests whether readers benefit from leaving gaps between cleanup steps.

## What changes

Both policies start cleanup at 76% and pace it by foreground page growth. After 100 ms without a logical append, each owner can work through deferred cleanup. The control, E, drains continuously. J adds [`--reclaim-read-duty-pct 50`](reclaim-pacing.md#spacing-idle-cleanup-during-reads). During the drain, if an automatic slice overlaps at least one issued GET, the owner requests a delay equal to the elapsed time of that slice, capped at 10 ms. The delay starts only after the final flush and retirement. A slice with no competing GETs requests no delay.

The previous work used a different guest. Compare E and J within each new pair. They start from byte-identical sealed images, follow the same arrival and mutation sequence, use the same 20 mutual TLS connections and retain both durable barriers. Reopen at a 95% trigger after killing the server and target, check every value or expected absence and require zero writes during recovery.

## Reading the tables

The [workload and verification rules](read-interval.md#workload) apply unchanged. GET latency includes time waiting on a previous reply. Every one-second window has an exact allowance of 1% late GETs. The clock starts at scheduled arrival and a GET reaching 250 µs is late. First and resumed bytes each include the subsequent drain. The last SET reply starts the timer for the mid-run idle check. Final idle is measured from driver exit.

The matched seconds use J as the reference. Two complete INFO samples within the same second must show new cleanup commits. Use the same seconds in E. The final table splits these seconds further.

- Both cleaning includes only seconds with observed commits in both runs.
- Extra cleaning includes only seconds with observed J commits when E had already confirmed idle for the whole second.
- Quiet requires both runs to be confirmed idle throughout the second. Incomplete transition windows can fall outside all three subsets. The phase p99 and deadline counts always include them.

The subset GET and RTT columns are medians of one-second p99s, in microseconds. The phase tables use pooled histograms. Requested seconds sum the four owners' requested pauses from the first INFO observation to confirmed settlement. That total can exceed the time on the clock. The later counter extends from there through resumption and final settlement. The [report checks](../ci/read_interval.py) bound each owner's counters against its completed cleaner publications and the 10 ms cap.

The table of [latency bounds](read-interval.md#separating-a-queue-from-a-slow-round-trip) gives minimum counts of failing seconds. The 10 ms column counts individual GETs with a direct prior-reply wait that long. The peak is the failed second with the highest scheduled GET p99. Component p99s can refer to different requests.

## Short comparison

A fresh N2 guest with 16 vCPUs ran the [native four-owner build](https://github.com/nphase/towerdb/commit/07786c22ee15ebaba61e1baeeffc84593d28c6bc), the client and the SPDK v25.05 NVMe/TCP target on one kernel. Four files on tmpfs held the namespaces. This tests process loss on a powered target. It cannot qualify physical NVMe wear, power loss or remote latency.

The [16,000-key pilot](results/reclaim-reads/read-duty/pilot) used six seconds of 85/15 mixed traffic, four seconds of reads, then six mixed seconds at 3,000 operations/s. Both runs verified all 15,661 surviving values and 339 absent keys. J requested 389 pauses during the read interval. Both arms completed the same number of cleanup publications during the pause, wrote the same number of bytes and settled within the same observation interval.

**Only one of 32 seconds passed.** No GET waited for a previous reply. Of the 4,083 late GETs, 3,978 spent at least 250 µs between dispatch and verification. The short control was much slower than the [earlier pilot](read-interval.md#short-pilot) on another guest. The client could run on guest CPUs 10 and 11. The guest reported CPUs 2 and 10 as siblings on one core. This establishes potential contention with owner 0. It does not establish why this VM was slower.

| Run | First GET p99 µs | Read-only GET p99 µs | Resumed GET p99 µs | First SET p99 µs | Resumed SET p99 µs |
|---|---:|---:|---:|---:|---:|
| 1-E | 321.5 | 315.4 | 330.2 | 562.2 | 597.0 |
| 2-J | 300.0 | 308.7 | 308.2 | 538.6 | 542.7 |

| Run | First late | Read-only late | Resumed late | Failing seconds | Peak backlog | Matched seconds | Late in matched seconds | Worst matched p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 811 | 616 | 1,235 | 16 | 0 | 1 | 132 | 311.3 |
| 2-J | 506 | 406 | 509 | 15 | 0 | 1 | 139 | 324.1 |

| Run | Cleaning commits during reads | Idle confirmed s | Stale at pause | First bytes | Resumed bytes | Final stale | Final idle s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 1,889 | 1.00 | 2,693 | 206,761,984 | 221,880,320 | 3,198 | 0.52 |
| 2-J | 1,889 | 1.00 | 2,693 | 206,761,984 | 221,880,320 | 3,198 | 0.52 |

| Run | Cleaning GET µs | Cleaning RTT µs | Quiet seconds | Quiet GET µs | Quiet RTT µs | Quiet late | Quiet failing seconds | Resumed write ratio | Of which copies |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 311.3 | 307.7 | 1 | 321.5 | 320.5 | 174 | 1 | 10.02 | 7.23 |
| 2-J | 324.1 | 319.5 | 1 | 301.1 | 300.5 | 86 | 1 | 10.02 | 7.23 |

| Run | GETs ≥250 µs | RTT only | Dispatch only | Both | Sum only | Waited on GET | Waited on SET | Late with prior wait | Slowest GET µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 2,662 | 2,602 | 3 | 1 | 56 | 0 | 0 | 0 | 1,142.5 |
| 2-J | 1,421 | 1,374 | 3 | 1 | 43 | 0 | 0 | 0 | 3,291.7 |

| Run | Failed s | RTT alone ≥ | Dispatch alone ≥ | After removing prior waits ≥ | GETs waiting ≥10 ms, at least | Peak second | GET p99 µs | Dispatch p99 µs | RTT p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | 16 | 16 | 0 | 16 | 0 | 6 | 355.8 | 9.1 | 355.3 |
| 2-J | 15 | 15 | 0 | 15 | 0 | 2 | 334.8 | 8.5 | 332.8 |

| Run | Duty % | Pauses during reads | Requested s across owners | Later pauses | Both cleaning s | Both GET µs | Both RTT µs | Extra cleaning s | Extra GET µs | Extra RTT µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-E | off | 0 | 0.000 | 0 | 1 | 311.3 | 307.7 | 0 | — | — |
| 2-J | 50 | 389 | 0.108 | 0 | 1 | 324.1 | 319.5 | 0 | — | — |

To inspect [all failed seconds](results/reclaim-reads/read-duty/pilot), run the report below. The tables here omit individual failures when there are many of them.

## Checking client CPU placement

For these runs only, E selects CPUs 10 and 11 for the timed workload process and K keeps the same server settings but moves the client away from the core shared with an owner. The [driver](../ci/client_placement.py) requires one reported sibling of an owner in the original pair, selects a spare core and records the guest topology, the owners' actual CPUs and the affinity mask inherited by the latency process. There is no per-thread pinning inside that mask. The guest topology does not establish isolation on the underlying host. The observer, target, loading and post-restart scan retain their original settings.

The short run uses the same schedule as the 16,000-key pilot. The second comparison uses 30 seconds of mixed 85/15 traffic, 10 seconds of reads and another 30 mixed seconds, all at 16,000/s. Each of the four runs starts with the same 16,000 keys. The previous reply still has to finish before the next request on the same socket. The [turnover calculation](idle-drain.md#foreground-turnover) charges the full outstanding backlog against every owner. Later window counts begin with the first complete second after every owner's acknowledged SET data has spanned its own log. The client p99 still includes all earlier requests.

## Reproduce

Use [the Linux SPDK build](idle-drain.md#reproduce) with empty output directories. Run from the build directory with four disposable file targets and a separate temporary filesystem for their copies.

```sh
python3 -B /src/ci/live_churn_trial.py /out/pilot --count 16000 --seconds 16 --read-seconds 4 --rate 3000 --compare-cleaning EJ --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/fast --count 1000000 --seconds 150 --read-seconds 30 --rate 16000 --compare-cleaning EJJE --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/mask --count 16000 --seconds 16 --read-seconds 4 --rate 3000 --compare-cleaning EKKE --settle-cleaning --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/span --count 16000 --seconds 70 --read-seconds 10 --rate 16000 --compare-cleaning EKKE --settle-cleaning --reopen-pct 95
python3 -B /src/ci/read_interval_report.py /out/mask EKKE
python3 -B /src/ci/read_interval_report.py /out/span EKKE
python3 -B /src/ci/read_interval_report.py /out/pilot EJ
python3 -B /src/ci/read_interval_report.py /out/fast EJJE
```
