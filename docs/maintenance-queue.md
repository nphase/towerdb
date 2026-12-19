# What occupies a storage owner while SETs wait?

The [first paired SSD minute](ssd-space.md#what-ran-while-sets-were-queued) left 41% of cumulative SET queue time outside foreground operations. The next comparison times asynchronous maintenance on the same steady clock as the owner queue. This is diagnostic instrumentation. It changes neither the write protocol nor the default scheduling policy.

## Recording and accounting

In the [native server](../src/server.cpp), combining a version 2 sized owner watch with a request watch and asynchronous reclamation enables [version 3 events](../src/owner_watch.hpp). Each owner uses its existing 4 MiB event area. The owner reserves a row when it starts cleaning or a nonempty expiry batch. It records source completion, prior read drain, staging and final publication. Cleaning includes planning. Expiry starts immediately after a nonempty plan. An expiry batch that needs no publication ends at the staging decision. No record includes keys or values.

Read both sealed memory files after process exit. The [reader](../ci/owner_watch.py) rejects dropped events, overlapping maintenance, invalid stage order and unfinished work starting before the last measured reply. It accepts a trailing open slice after that reply. The number of completed publications at the final reply and at process loss must bracket the owner's INFO counters. A new publication can finish between INFO and SIGKILL.

The [queue analysis](../ci/pcie_queue.py) charges elapsed nanoseconds for each waiting command. It first merges foreground intervals on the same owner, including GETs that overlap a cleaner read. It then intersects the remaining time with the four stages of cleaning and the four stages of expiry. The last category includes uninstrumented work and scheduling. Time across multiple waiting commands adds up, so these sums can exceed wall time. Overlap alone cannot tell whether the CPU, device or another dependency delayed a particular completion.

The [client](../tools/latency.cpp) can also use `--windows-gaps` with `--trace-requests` on a churn run. The gap includes all time between consecutive checks of the pending connection. Client and server timestamps stay in their respective clock domains.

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
