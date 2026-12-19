# Following every write and flush through a live server

**In five local minutes the recorder captured 6,209,953 NVMe write and flush callbacks without an overflow.** All 1,549,102 completed publications had both flushes. We matched every group of measured SETs to its callbacks, verified all 720,000 durable SET replies and checked 290,000 key states after five process kills. The fixture used 58,000 live keys repeatedly. These are local process restarts with a file-backed SPDK NVMe/TCP target. Physical power loss remains untested.

The [previous recorder](ssd-commands.md) kept individual writes taking at least 250 µs. A [replay of real device timings](write-bursts.md) showed that a queue could build across 22 consecutive pairs. The new option keeps fast commands and both flushes as well, so future measurements can follow the entire sequence without inferring the missing commands from one-second counts.

## Results

The pilot used the normal two descriptor locations. The four subsequent minutes compared two pages in trials 1 and 6 against 512 pages in trials 2 and 5, in opposite orders. All ran uncached. Each trial used four native owners, 20 persistent mutual TLS connections and 16,000 scheduled operations per second, with 85% GETs and 15% SETs. The client verified every reply before sending again on that connection. Each trial had a new storage target. The tests used one Linux VM on a shared Mac. Other work including builds, analysis and tests ran on the host. There were no uninstrumented controls in this series. Use the [separate-host paired results](descriptor-rotation.md) for the measured effect of rotation.

| Run | Data writes | Descriptors | Flushes | Timed SET groups | GET p99 ms | RTT p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| pilot | 310,083 | 304,459 | 608,918 | 134,699 | 910.164 | 3.068 |
| layout1 | 314,101 | 313,180 | 626,360 | 141,765 | 341.311 | 0.736 |
| layout2 | 313,672 | 312,277 | 624,554 | 141,063 | 12.190 | 1.360 |
| layout5 | 313,871 | 312,851 | 625,702 | 141,571 | 328.204 | 0.782 |
| layout6 | 310,920 | 306,335 | 612,670 | 136,280 | 615.514 | 2.777 |

The command counts include preload, the timed workload and maintenance through process termination. The number of timed SET groups is smaller than the number of SETs because multiple writes can share one publication. The 695,378 timed groups across all five runs matched unique descriptor writes and both flushes. The server recorded 1,562,647 data writes, 1,549,102 descriptor writes and 3,098,204 flushes. A single write can span multiple pages. All counts refer to the guest device interface.

| Run | Commands ≥5 ms | Gap ≥80% | All gaps <50 µs | Commands ≥47.186 ms | Longest ms | Its gap ms |
|---|---:|---:|---:|---:|---:|---:|
| pilot | 218 | 60 | 0 | 12 | 321.471 | 123.797 |
| layout1 | 44 | 10 | 1 | 2 | 217.735 | 177.813 |
| layout2 | 43 | 14 | 0 | 1 | 57.979 | 57.890 |
| layout5 | 32 | 8 | 0 | 2 | 271.049 | 87.084 |
| layout6 | 174 | 37 | 0 | 8 | 199.933 | 123.123 |

**Of 511 commands taking at least 5 ms, only one had all gaps between completion checks below 50 µs.** In 129, a single gap covered at least 80% of the command lifetime. This includes time to the first check and from the last check to the callback. A gap does not tell us when the device finished. A command in trial 2 took 57.979 ms and had a 57.890 ms gap. In the [isolated virtual PCIe probe](write-bursts.md#what-happened-during-those-22-pairs), the 22-pair interval showed frequent checks throughout. A long recorded lifetime can have different explanations.

### What overlapped the slowest reads?

| Run | Blocked | Work | Data | Descriptor | Flush | Long gaps | Frequent checks |
|---|---:|---:|---:|---:|---:|---:|---:|
| pilot | 99.90% | 70.97% | 21.68% | 6.36% | 13.78% | 16.97% | 11.76% |
| layout1 | 99.71% | 71.46% | 16.11% | 6.67% | 10.10% | 12.90% | 9.20% |
| layout2 | 96.86% | 62.48% | 19.78% | 6.61% | 12.55% | 15.89% | 12.14% |
| layout5 | 99.66% | 70.24% | 19.70% | 4.70% | 10.96% | 13.61% | 7.40% |
| layout6 | 99.85% | 68.24% | 23.31% | 5.02% | 12.61% | 20.67% | 6.54% |

These percentages use summed elapsed time across the slowest 8,160 GETs in each minute. Waiting on earlier replies accounted for 96.86–99.90% of that time. The other columns are conservative overlaps **within** that wait.

- Work covers the preceding requests from admission to result readiness on the server. It includes the owner queue and any delay getting to it.
- Data, descriptor and flush split the part of work with a publication command outstanding on the request's storage owner. These can be other requests' commands or maintenance. Concurrent waiting reads each contribute their own delay. The remainder includes reads, transfers and time with no write or flush outstanding.
- Long gaps use the single longest gap of each overlapping command if it reached 50 µs. Frequent checks use the entire overlap only when all gaps were shorter than 50 µs. The two columns leave out the rest of the lifetime of commands with a long gap.

These are time overlaps. They cannot establish that a specific write delayed a particular read. The first remote incident lacks command timing, and these local results cannot determine its initiating event.

### Final launcher check

A [sixth run](results/docker-publication-repeat.jsonl) repeated layout 1 after the launcher was changed to keep the recording descriptor separate from recovery. It captured 1,183,531 callbacks and 292,888 complete publications, checked all 144,000 durable SET replies and verified all 58,000 states on restart. Scheduled GET p99 reached 1,501.561 ms, with 5.300 ms round-trip p99. The shared VM was also running build and test work. This check is separate from the two balanced pairs.

Across all six runs the recorder retained 7,393,484 callbacks. All 864,000 durable SETs were accepted and the six cold restarts passed 348,000 key checks. These are additional local observations. The [57 guarded virtual PCIe restarts](remote-ssd.md#recovery-coverage) are a separate set.

## Instrumentation and checks

Only the disposable Linux scratch launcher supplies the optional sealed memory file. It reserves 524,288 rows per owner, about 96 MiB across four owners. Each row contains an operation class, submission time, callback time, completion check count, and the end and length of the longest gap. No keys, values or addresses are stored. One owner publishes the count after writing the row. If the file fills, the recorder increments a loss counter and lets the server proceed. The analyzer rejects that run. The server makes no file writes for this log in its request loop. The launcher copies the memory file to `publications.bin` after process loss.

The [reader](../ci/publication_report.py) checks monotonic, nonoverlapping callbacks per owner, validates polling gaps and matches all eight write and flush counters in every complete second against the independent owner timeline. Each publication has zero or more data commands followed by a flush, descriptor and final flush. Empty data is possible on head movement. Distinct foreground releases must have distinct groups of callbacks in the measured request boundaries. The checker allows a partial trailing group only after the final measured send. No trial here had a partial group. Each complete publication count matched the owner's counters.

For overlap with an earlier reply, use the [clock bounds](exchange-bounds.md#clock-bounds-and-verification) and clip every command to the request's admission-to-ready interval. Charge only time after a later GET on that connection became due. The local fixture runs under a shared monotonic clock with an unknown start offset. The two-host collector allows 5% relative rate variation. Round minimum durations down and place each as early as allowed. The collector reconciles the results against the preceding GET and SET totals on the client clock.

## Reproduction

The [summaries](results/docker-publications.jsonl) include the post-restart checks, independent counters, command totals, per-owner overlaps and raw recording digests. Run these checks from the repository root.

```sh
python3 -B ci/publication_report.py --results docs/results/docker-publications.jsonl
python3 -B ci/publication_report.py --results docs/results/docker-publication-repeat.jsonl
python3 -B tests/publication_trace.py
```

For new local recordings, use the [isolated Linux fixture](socket-endpoints.md#reproduction) with fresh directory names in the build directory. Each command runs a new target and includes verification after forced process loss. The pilot preceded the explicit publication marker in the trial summary. The reader also accepts a pilot with the matching raw recording in the original local slot.

```sh
python3 -B /src/ci/maintenance_trial.py pilot --publications
for i in 1 2 5 6
do
  python3 -B /src/ci/maintenance_trial.py "layout$i" --publications --rotation "$i"
done
python3 -B /src/ci/publication_report.py --collect pilot layout1 layout2 layout5 layout6 > publications.jsonl
python3 -B /src/ci/publication_report.py --results publications.jsonl
```

For a future [guarded disposable PCIe test](remote-ssd.md#failed-recovery-on-direct-reattachment), add `--publications` to the server invocation of `ci/cycle_wire.py` for traced maintenance, command, rotation or cache cases only. Keep the untraced controls. Run `ci/publication_report.py --pcie` with the traced case directories after verification. The existing serial, exclusive ownership, separate kernel and operator reset requirements still apply. The new capture option has been exercised on local NVMe/TCP. The separate-host path still needs a live run.
