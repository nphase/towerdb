# Where the native reactors spend time

During eight traced runs, 55 intervals between socket polls reached 250 µs. Checking the existing key took the largest share in 14 of them. Appending a checkpoint record led 12 more. No traced interval reached 1 ms. The longest client delay occurred with tracing disabled. These measurements identify work to improve, but they cannot explain every late reply.

## What the recorder counts

Use `--trace-owners --trace-work` on a native multicore server. The second flag enables the [thread CPU clock](pause.md) as well. Each [recorder](../src/work_profile.hpp) belongs to one owner. It starts at the return from a socket poll and stops before the next poll. It excludes the wait inside poll and includes guest scheduling delays outside poll. Recording starts with the pass that sees the first marked request. It includes work until shutdown, including post-run INFO and verification writes. Only complete passes contribute to totals.

Each nanosecond goes to the innermost active scope. For example, an old-key lookup during a forwarded command counts as a source probe. It contributes no time to the enclosing command or inbox. Scopes cover the following work.

- **Sockets** includes accept, wakeups and servicing connections. **Inbox** includes refreshing statistics, delivering replies and dequeuing forwarded work.
- **Progress** polls foreground and checkpoint completions on a normal turn. **Drain** covers synchronous waits for a slot or foreground I/O. **Command** includes issuing requests and staging writes. **Maintenance** runs the bounded background slice.
- **Source probe** and **shadow probe** cover index lookup and full-key checks, including any synchronous record reads and checksum verification. A call may miss in the index without reading the device. Source probes also include collisions, synchronous lookups and expiry checks.
- **Shadow append** includes encoding, packing, indexing and any synchronous write when sealing an extent. It covers both copying and mirrored mutations. **Shadow publish** includes sealing the final extent and the two publication barriers.
- **Other** accounts for time outside those scopes, including rebuilding the descriptor list, sampling clocks and scheduling decisions.

The server emits per-owner counts and wall times for all complete passes. For each gap of at least 250 µs it also emits a breakdown keyed by owner and start time. The [report](../ci/work_report.py) checks that each row matches one gap exactly, each owner balances to its recorded totals and each pass has one socket, inbox and progress scope. Guest thread CPU time is measured for whole gaps only. Timing adds clock reads. Use untraced controls for latency decisions.

## Measurements

The [listener fixture](accept.md#experiment) runs on a local Linux ARM64 VM. We kept rotated placement fixed for both arms. Each fresh 512 MiB RAM-backed SPDK NVMe/TCP target serves 4,096 keys with 8 KiB values over authenticated loopback. Six seconds at 32,000 scheduled operations/s, 16 connections, 85/15 GET/SET, uniform or 90% on 128 keys. Two or four owners use asynchronous durable writes, groups up to eight, work budgets, deferred mirrors, asynchronous checkpoint reads and no page cache. Each block runs plain, traced, traced and plain.

All 3,072,000 timed replies checked, including 1,536,000 paired traces. Reopening checked all 65,536 values across 16 runs. The servers switched banks 92 times. GET and SET P99 in µs start at scheduled arrival. RTT starts at dispatch. In window counts replies received during the six seconds. Ops/s includes drain. CPU per operation includes preload and time while the client writes its trace. The second table sums disjoint portions of slow passes across owners. Intervals on different cores can overlap in real time. The last column of the third table counts milliseconds inside passes longer than 10 ms.

| Case | GET P99 | SET P99 | GET RTT P99 | In window | Ops/s | Server CPU µs/op | Switches |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2-uniform-plain-rotate-1 | 326.7 | 575.5 | 261.1 | 191,995 | 31,999 | 43.24 | 4 |
| 2-uniform-trace-rotate-1 | 320.0 | 563.2 | 274.9 | 191,997 | 32,000 | 44.93 | 4 |
| 2-uniform-trace-rotate-2 | 345.1 | 558.1 | 273.9 | 191,994 | 31,999 | 44.82 | 4 |
| 2-uniform-plain-rotate-2 | 347.1 | 592.9 | 275.5 | 191,997 | 32,000 | 43.30 | 4 |
| 2-hot-plain-rotate-1 | 265.2 | 466.4 | 235.5 | 191,996 | 32,000 | 42.48 | 4 |
| 2-hot-trace-rotate-1 | 354.3 | 583.7 | 286.2 | 191,997 | 32,000 | 44.98 | 4 |
| 2-hot-trace-rotate-2 | 369.2 | 593.9 | 287.2 | 191,995 | 31,999 | 44.93 | 4 |
| 2-hot-plain-rotate-2 | 359.9 | 645.1 | 271.4 | 191,996 | 32,000 | 43.40 | 4 |
| 4-uniform-plain-rotate-1 | 266.8 | 429.6 | 229.4 | 191,996 | 31,999 | 60.33 | 8 |
| 4-uniform-trace-rotate-1 | 300.0 | 489.0 | 247.0 | 191,996 | 31,999 | 64.41 | 8 |
| 4-uniform-trace-rotate-2 | 318.0 | 501.8 | 257.0 | 191,994 | 31,999 | 64.25 | 8 |
| 4-uniform-plain-rotate-2 | 186,122.2 | 186,908.7 | 694.3 | 191,996 | 31,999 | 64.10 | 8 |
| 4-hot-plain-rotate-1 | 316.4 | 474.1 | 242.2 | 191,996 | 31,999 | 59.31 | 7 |
| 4-hot-trace-rotate-1 | 293.4 | 455.7 | 245.0 | 191,996 | 31,999 | 63.44 | 7 |
| 4-hot-trace-rotate-2 | 320.0 | 477.2 | 248.6 | 191,996 | 31,999 | 63.23 | 7 |
| 4-hot-plain-rotate-2 | 279.6 | 423.9 | 231.9 | 191,996 | 31,999 | 59.36 | 7 |

| Traced run | Gaps | Wall ms | CPU ms | Source probe ms | Shadow probe ms | Shadow append ms | Longest ms | Largest part |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| 2-uniform-trace-rotate-1 | 3 | 0.89 | 0.88 | 0.09 | 0.08 | 0.03 | 0.36 | progress |
| 2-uniform-trace-rotate-2 | 3 | 1.24 | 1.24 | 0.05 | 0.01 | 0.46 | 0.66 | progress |
| 2-hot-trace-rotate-1 | 8 | 3.18 | 2.96 | 0.35 | 0.00 | 0.00 | 0.89 | progress |
| 2-hot-trace-rotate-2 | 3 | 1.07 | 0.77 | 0.04 | 0.06 | 0.13 | 0.46 | sockets |
| 4-uniform-trace-rotate-1 | 8 | 2.64 | 2.32 | 0.98 | 0.05 | 0.45 | 0.57 | source_probe |
| 4-uniform-trace-rotate-2 | 12 | 4.02 | 3.84 | 1.13 | 0.00 | 0.81 | 0.42 | sockets |
| 4-hot-trace-rotate-1 | 9 | 2.68 | 2.17 | 0.85 | 0.00 | 0.51 | 0.37 | source_probe |
| 4-hot-trace-rotate-2 | 9 | 3.22 | 2.79 | 0.51 | 0.11 | 0.42 | 0.49 | other |

| Work | Calls | All ms | Gaps ms | Share of gap time | Gaps led | Above 10 ms |
|---|---:|---:|---:|---:|---:|---:|
| sockets | 8,438,531 | 21,214.33 | 4.51 | 23.8% | 12 | 0.00 |
| progress | 8,438,531 | 19,925.60 | 4.13 | 21.8% | 10 | 0.00 |
| source_probe | 231,048 | 3,734.18 | 3.99 | 21.1% | 14 | 0.00 |
| shadow_append | 67,986 | 1,656.14 | 2.81 | 14.8% | 12 | 0.00 |
| other | 0 | 9,753.40 | 1.27 | 6.7% | 3 | 0.00 |
| inbox | 8,438,531 | 5,121.76 | 1.12 | 5.9% | 3 | 0.00 |
| command | 1,530,609 | 2,180.97 | 0.70 | 3.7% | 1 | 0.00 |
| shadow_probe | 67,986 | 70.88 | 0.32 | 1.7% | 0 | 0.00 |
| maintenance | 86,551 | 148.98 | 0.08 | 0.4% | 0 | 0.00 |
| drain | 0 | 0.00 | 0.00 | 0.0% | 0 | 0.00 |
| shadow_publish | 46 | 1.49 | 0.00 | 0.0% | 0 | 0.00 |

## Interpretation

- No untraced run met the 250 µs GET P99 goal. In the slowest four-owner control, GET dispatch P99 was 185.6 ms and RTT P99 was 694.3 µs. The client fell behind the schedule. Separate percentiles cannot identify the triggering request. The [earlier multi-millisecond traced gaps](pause.md) did not recur here.
- Across 63.81 owner-seconds outside poll, source probes averaged 16.2 µs per call. Checkpoint appends averaged 24.4 µs, versus 1.0 µs for probing the destination. A change to the destination index alone has limited upside on this workload.
- No pass synchronously drained foreground I/O. Polling completions and servicing sockets consumed 64.5% of active time combined. Focus first on avoiding repeated work in the polling loop and on keeping synchronous record reads and writes off that path. Recheck on dedicated cores with a larger live population before changing runtime or scheduler defaults.

## Reproduce

Use the [SPDK image](nvme.md) with at least twelve visible CPUs and the Redis Python client. No host device is attached. Keep the output directory empty for a new run.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh work
python3 -B ci/work_report.py "$out" --save "$out/summary.jsonl"
python3 -B ci/work_report.py docs/results/docker-work.jsonl
```

The [retained rows](results/docker-work.jsonl) contain per-owner summaries. Reanalyzing individual gaps requires the original logs from the first command.
