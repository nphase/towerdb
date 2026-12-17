# Cleaning ahead of hot writes

**A burst that refused four SETs per run with the fixed cleaning window accepted all 320 with the scaled window.** This repeated twice on the native reactor and twice on Seastar. Across eight four-owner mixed runs, the original policy refused two writes and the scaled policy refused none. All eight missed the 250 µs scheduled GET p99 goal. Keep `--scale-reclaim` experimental and off by default.

## Why an overwrite can run out of space

The [circular log](ring.md) must keep its old data readable until the new records and descriptor are durable. A SET appends a version before its predecessor becomes reusable. When a few keys receive most updates, their obsolete versions can accumulate behind a long run of records that are still live. The cleaner can move four live extents in a slice and reclaim no usable space.

The [previous tests](allocator.md#client-latency) saw four refusals on the owner of the hot key. They did not record how much extra work the owner performed at the reserve. To test that explanation the [deterministic reactor test](../tests/reactor.cpp) loads the same number of records on a 4,096-page device, then repeatedly overwrites the first one. Each of the next 1,148 stays live. The test queues 20 rounds of 16 distinct versions and a dependent GET per round, with both oldest-first and newest-first read completions. In each ordering the fixed window hit the work limit four times and refused four SETs. Scaling eliminated both. Reopening checked the latest acknowledged value and every untouched key. A fully live arc still refuses writes at the bound.

## How the window works

[Asynchronous reclamation](async-reclaim.md#cleaning-through-live-records) can help a waiting plain SET before it would reach the space reserve. The fixed window is the smaller of 192 pages and one thirty-second of the data span. With [group pacing](wide.md#group-size-under-storage-pressure) the same test can also stop another SET joining a group. On a 4,096-page device the data span is 4,094 pages, so the fixed window is 127 pages.

The [reactor](../src/reactor.hpp) can scan four extents per slice and take at most four extra early slices before serving the waiting writer. That gives it a maximum of 20 source extents per turn. With equal-sized extents, covering the remaining source before running out of space needs roughly one free page for every 20 source pages. The [scaled window](../src/engine.cpp) takes the larger of the fixed window and the remaining source pages divided by 20, rounded up. Before a traversal starts it uses occupied data pages excluding skipped wrap padding. With 3,840 source pages remaining, this gives 192 pages. The window shrinks as scanning progresses.

This estimate is a scheduling hint. Mixed record lengths, partially packed extents, foreground bursts and the location of stale records all affect how far a slice gets. Neither the admission reserve nor the 94% trigger used in these trials changes. A successful slice stops early work once it frees data space. A blocked SET still gets at most 16 additional slices before its single execution attempt. Group order, full-key verification and both durable flushes are unchanged. Scaling requires asynchronous reclamation and, if grouping is enabled, paced groups.

The [server](server.md#multicore-nvme-reactors) reports the policy in INFO as `scale_reclaim`. The table columns correspond to the following counters, with a `reactor_N_` prefix for each owner in a group.

- **Early** counts extra slices before the SET needs the reserve (`ring_early_slices`).
- **Scaled** is the subset of Early outside the fixed window (`ring_scaled_slices`). It excludes changes to grouping.
- **At reserve** subtracts Early from `ring_extra_slices`. These additional slices run while the waiting SET cannot fit.
- **Limit hits** counts occasions when the SET still cannot fit after its extra work allowance (`ring_limit_hits`). The server counts the actual storage refusal separately.

## Mixed traffic

The [driver](../ci/allocator_trial.py) repeats the [poll array workload](allocator.md#mixed-traffic-after-the-poll-change) on a fresh 64 MiB SPDK NVMe/TCP RAM target for each run. Four native owners share 4,608 records with 256-byte keys and 8 KiB values. The client offers 16,000 operations/s over 16 authenticated connections for 12 seconds, with 163,122 GETs and 28,878 SETs in each schedule. Skew directs 90% of operations to a single key. The platform allocator is in use, socket buffer reuse is off and cleaning starts at 94%. Within each distribution, the policy order is fixed, scaled, scaled, fixed. GET and SET percentiles start at scheduled arrival. In 12 s counts successes by the original deadline. Written pages include preload and maintenance, measured before the final recovery markers.

| Run | Early | Scaled | At reserve | Limit hits | Refused | GET p99 µs | GET p99.9 ms | SET p99 µs | In 12 s | Written pages |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-fixed-1 | 268 | 0 | 0 | 0 | 0 | 322,961.4 | 394.26 | 329,252.9 | 191,999 | 545,675 |
| uniform-scaled-1 | 542 | 271 | 0 | 0 | 0 | 492,306.4 | 515.90 | 492,306.4 | 191,996 | 540,214 |
| uniform-scaled-2 | 3 | 3 | 0 | 0 | 0 | 1,601.5 | 18.78 | 2,330.6 | 192,000 | 553,174 |
| uniform-fixed-2 | 32 | 0 | 0 | 0 | 0 | 43,122.7 | 75.50 | 44,892.2 | 192,000 | 551,643 |
| skew-fixed-1 | 1,015 | 0 | 35 | 2 | 2 | 63,832.1 | 84.93 | 66,125.8 | 191,998 | 883,494 |
| skew-scaled-1 | 110 | 0 | 0 | 0 | 0 | 546.8 | 2.65 | 755.7 | 192,000 | 894,464 |
| skew-scaled-2 | 139 | 28 | 0 | 0 | 0 | 536.6 | 10.24 | 742.4 | 192,000 | 895,235 |
| skew-fixed-2 | 360 | 0 | 0 | 0 | 0 | 1,808.4 | 11.06 | 2,375.7 | 192,000 | 892,755 |

Both refusals occurred on owner 1 in the first second of the first hot run. The same owner recorded both limit hits and zero key-limit errors. All 36,864 post-restart value checks passed. In one scaled hot run no early slice fell outside the fixed window, so the latency difference cannot be attributed simply to extra slices. In the slowest uniform run the client was already 491.8 ms late at p99 before sending. These guest CPUs share a virtual machine. Dedicated client and server hosts remain necessary for a latency decision. The [archived trials](results/docker-prefix.jsonl) include per-second backlog and per-owner counts.

## Versioned bursts

The [burst driver](../ci/prefix_burst.py) gives one owner a fresh 16 MiB namespace with the same geometry as each mixed trial slice. It preloads 1,149 records in order, then stops the process briefly while 16 authenticated sockets each enqueue 20 overwrites of a distinct key in the first 16, followed by a GET. The remaining 1,133 keys keep their original values. Each payload identifies its key and version. After resuming the process, the driver records each refusal by lane and version, checks the ordered read against successful replies, kills the server and checks every key after reopening with the ordinary native server. This test exercises admission and recovery. No timing from the pause enters the mixed comparison.

| Run | Accepted | Refused | Early | Scaled | At reserve | Limit hits | Joined SETs | Cleaning commits | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| native-fixed-1 | 316 | 4 | 168 | 0 | 67 | 4 | 217 | 323 | 1,149 |
| native-scaled-1 | 320 | 0 | 226 | 84 | 0 | 0 | 207 | 324 | 1,149 |
| native-scaled-2 | 320 | 0 | 226 | 84 | 0 | 0 | 207 | 324 | 1,149 |
| native-fixed-2 | 316 | 4 | 168 | 0 | 67 | 4 | 217 | 323 | 1,149 |
| seastar-fixed-1 | 316 | 4 | 168 | 0 | 67 | 4 | 217 | 324 | 1,149 |
| seastar-scaled-1 | 320 | 0 | 226 | 84 | 0 | 0 | 207 | 324 | 1,149 |
| seastar-scaled-2 | 320 | 0 | 226 | 84 | 0 | 0 | 207 | 324 | 1,149 |
| seastar-fixed-2 | 316 | 4 | 168 | 0 | 67 | 4 | 217 | 324 | 1,149 |

Across the [eight bursts](results/docker-prefix-burst.jsonl), all 9,192 recovered values matched. Scaling led to fewer SETs joining a previous writer, in exchange for reaching the stale versions before hitting the reserve. Both runtimes use the same storage scheduler. Seastar ran one shard with its POSIX timer fallback, without real-time timer priority. These results do not select a multicore runtime.

## Interruption tests

The [fault suite](../tests/crash.cpp) exercises a 65-page data span. After three live extents move, 45 source pages remain. The scaled hint is three pages, one above the fixed window. A queued SET still fits. The scaled policy takes an extra slice and reaches the obsolete fifth record. The test interrupts data and descriptor writes, both flush boundaries and subsequent reuse, restoring from the stable image after each cut. Separate writes passed 600 cuts, including 280 after ACK. Combined writes passed 780, including 360 after ACK. All acknowledged replacements and untouched records survived. These tests simulate loss of volatile state. Neither the simulation nor a process kill measures drive-cache behavior during a physical outage.

## Reproduce

Build the [Seastar fixture](runtime.md#reproduce) first. Use an isolated Linux Docker VM with at least twelve logical CPUs. These runs use no host storage devices or external network. The original measurements used the optional [allocator image](allocator.md#reproduce) with no preload. Both suites use the default system allocator.

```sh
out=$(mktemp -d)
for suite in prefix prefix-burst; do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
        towerdb-seastar bash /src/ci/stall.sh "$suite" || exit 1
done
python3 -B ci/prefix_report.py "$out" --save "$out/mixed.jsonl"
python3 -B ci/prefix_report.py --burst "$out" --save "$out/burst.jsonl"
```

Replay the tables and corruption checks with `python3 -B tests/prefix_results.py`. The [report](../ci/prefix_report.py) checks budgets, versions, refusal counts, page totals, publication generations and recovery. Run the deterministic cases with `ctest --test-dir build -R '^(reactor|crash)$' --output-on-failure` after building the project.
