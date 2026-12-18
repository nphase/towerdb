# Which requests hold up later GETs?

**The longest waits included many slow replies on the same connection.** About 54% of cumulative waiting in both one-minute trials occurred while an earlier operation was queued at its storage owner. Most of that time was behind a SET. Even an ideal read scheduler would still have to respect same-connection ordering and any outstanding write dependencies.

## Workload and results

The [full-value workload](live-stalls.md#workload) uses 20 connections, four native owners and one file-backed SPDK NVMe/TCP target in the same Linux VM. Each second has 2,550 GETs and 450 durable SETs with 8 KiB values over native mutual TLS. Both arms restore the same starting images. P paces cleaning by page growth, A uses the default. These instrumented runs use a fixed order. They are unsuitable for choosing a production default.

| Keys | Seconds | Policy | Scheduled GET p99, ms | GET round trip p99, ms | GETs ≥250 µs | Cumulative wait behind earlier replies, s |
|---:|---:|:---:|---:|---:|---:|---:|
| 16,000 | 3 | P | 1.976 | 1.976 | 4,247 | 0.001 |
| 16,000 | 3 | A | 4.522 | 2.826 | 5,611 | 0.651 |
| 200,000 | 60 | P | 2,042.626 | 17.105 | 123,503 | 39,961.026 |
| 200,000 | 60 | A | 266.076 | 5.906 | 133,389 | 1,177.289 |

All 378,000 requests completed. All 126 one-second windows missed 250 µs. After killing and restarting the server and target on the running VM, each pilot checked 15,913 surviving values and 87 expiries. Each minute checked 198,311 values and 1,689 expiries. Recovery used a 95% threshold to keep cleaning out of the scan.

## Attribution over the full minute

Each row splits the wait of later GETs by what an earlier request on the same connection was doing at that instant. The last column includes both durable barriers, descriptor writes, scheduling, TLS, socket and other processing.

| Policy | SET in owner queue | GET in owner queue | GET data | SET data | All other stages |
|:---:|---:|---:|---:|---:|---:|
| P | 37.5% | 16.5% | 17.7% | 10.5% | 17.8% |
| A | 35.5% | 18.6% | 16.1% | 9.9% | 19.9% |

The target went at least 250 µs between polls 58,325 and 68,909 times respectively. These gaps overlapped **80.9% and 80.3%** of waiting attributed to the owner queue. They also occupied **71.6% and 77.2%** of elapsed time through the last reply. With so much baseline overlap we cannot assign the stalls to the target from this measurement alone. Polls can be delayed by work on the target, file I/O or VM scheduling. Repeat with independent storage and an uninstrumented control before drawing device conclusions.

### Accounting

The [recorder](../src/request_trace.hpp) uses a separate preallocated, size-sealed Linux memory file. On completion it stores 19 unsigned 64-bit words per request. These include lane, sequence, operation, origin, owner and 14 timestamps. No key, value, certificate or credential bytes are stored. The file remains readable by the test after server process loss. The [target recorder](../ci/target_watch.c) similarly publishes completed poll intervals into a second file. These clocks can be compared only within one kernel.

The [analyzer](../ci/live_stages.py) orders each connection by sequence, reconstructs the operation and storage owner, and checks admission, all four durable publication steps and the reply against the client trace. The owner queue runs from dequeue of a forwarded request (admission if local) to issue. Storage stages run to observation of completion. They can include other work. Client pacing excludes time already attributed to another request.

For every stage interval, count each later GET on that lane from the later of its scheduled arrival or interval start through interval end, if positive. Prefix sums keep this practical when a queue grows long. Ten GETs waiting together for a second contribute ten seconds. This sum must equal the client's entire wait behind preceding replies. The round-trip durations must separately match each operation's client total. Target overlap intersects those same intervals with the target gaps and must never exceed the original wait.

## Reproduce

Use the [isolated Docker setup](reclaim-pacing.md#reproduce). In the build directory, run the following inside the disposable container. The trace requires 2–87 seconds at 3,000 operations/s and includes `--trace-stalls`. Use fresh output directories for every run.

```sh
(cd /opt/spdk/app/nvmf_tgt && cp /src/ci/target_watch.c . && make APP=tower_target C_SRCS=target_watch.c -j2)
cp /opt/spdk/app/nvmf_tgt/tower_target .
python3 -B /src/ci/live_churn_trial.py /out/stage-pilot --count 16000 --seconds 3 --compare-cleaning PA --reopen-pct 95 --trace-stages
python3 -B /src/ci/live_churn_trial.py /out/stage-minute --count 200000 --seconds 60 --compare-cleaning PA --reopen-pct 95 --trace-stages
python3 -B /src/ci/reclaim_reads_report.py /out/stage-minute PA
python3 -B /src/ci/live_stages.py /out/stage-minute/1-P /out/stage-minute/2-A
```

The [pilot recordings](results/reclaim-reads/stage-pilot) retain compressed client, server, owner and target traces for exact replay. The [one-minute results](results/reclaim-reads/stage-minute) retain the aggregate stage counts, client streams and recovery receipts only. [The test](../tests/live_stage_results.py) replays the pilots, rejects corrupt traces, checks the accounting against a brute-force calculation and reconciles the saved totals for both sizes.
