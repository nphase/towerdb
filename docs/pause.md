# How quickly can a delayed client catch up?

The [listener experiment](accept.md) showed long backlogs even after distributing connections evenly. A slow client, a slow server and a pause affecting the entire machine can all produce a similar end-to-end histogram. We ran two controls to narrow the investigation.

* An authenticated Redis 7.0.15 server on CPU 2 handled the same commands in memory with AOF and snapshots disabled. Redis supplies a baseline for the client and Linux loopback with a different server. It offers weaker durability here, so these numbers cannot rank the databases at equal guarantees.
* The same client deliberately slept once for 5 ms on the first connection at the halfway point of each traced pass. The schedule continued unchanged on all 16 connections. The other 15 connections show how frequently delays recur without a deliberate pause on that connection. They still share CPUs and the server.

## Findings

**A backlog of seconds is possible even in the Redis control.** The two untraced hot Redis runs reached GET P99 of 11.91 ms and 1.92 s. The two untraced hot TowerDB runs reached 538 ms and 5.54 s. In the slowest TowerDB run, GET round trip P99 was 7.62 ms. Scheduled arrivals kept accumulating while earlier replies occupied each connection. A large difference between arrival latency and round trip alone does not identify which part of the system first fell behind.

**TowerDB still missed 250 µs in every full pass.** The best result was 251.9 µs in an untraced uniform run, with 409.1 µs on its repeat. On the 15 unpaused lanes of the four traced TowerDB runs, round trip exceeded dispatch on 12,718 of 13,754 first blockers. Round trip includes Linux TCP, service time and the client receiving and checking the reply. Of those chains, four still occupied the last scheduled arrival of their lane. Redis had 3,888 RTT starts and 1,699 dispatch starts.

**Three paused TowerDB lanes that started free caught up 1.33–1.89 ms after waking.** The fourth had already inherited 105.47 ms of delay before the pause and took a further 220.60 ms to catch up after waking. That last result cannot be attributed to the 5 ms sleep alone. All four Redis lanes were free at the planned pause and caught up in 0.36–2.93 ms after waking.

**The guest OS charged 74.90 ms of thread CPU during the five gaps longer than 10 ms, which summed to 74.92 ms.** None overlapped the recorded copying interval on that owner. Across all 2,101 gaps the guest charged 1,214.78 ms across 1,299.73 ms of wall time. Copying overlapped 172.82 ms (13.3%). These totals sum intervals per owner, so simultaneous stalls count once per affected owner. CPU time within a virtual machine can include time when the host pauses a virtual CPU. This series did not reproduce the earlier 719 ms gap. It cannot establish the cause of that incident.

Keep the production defaults unchanged. Next separate polling for storage completions, inbox work, socket processing and the drain before maintenance. Run the same control and storage workload on dedicated physical CPUs to distinguish host scheduling from time inside the reactor. Keep the [Seastar comparison](runtime.md) open until both runtimes can be tested there.

## Method

The [runner](../ci/route_trial.py) repeats the four-owner configuration from the [listener trials](accept.md) with rotation enabled for reproducible socket placement. TowerDB uses durable grouped writes, asynchronous checkpoints, deferred mirrors, work budgets and no value cache. The target is a fresh 512 MiB RAM-backed SPDK NVMe/TCP namespace in a Linux ARM64 Docker VM. Its process remains on CPU 1 in the Redis control. Owners run on CPUs 2, 4, 6 and 8. The 16 authenticated clients share CPUs 10 and 11. Each connection has at most one outstanding command. Both arms use direct TCP on loopback.

Each six-second pass offers 32,000 operations/s over 4,096 keys with an 85/15 GET/SET mix and 8 KiB values. The hot workload directs 90% of operations to 128 keys. Each block runs Redis, TowerDB, TowerDB, Redis. Plain runs exclude tracing and the injected sleep. The traced and plain runs differ in both respects. Every pass includes all scheduled requests, including those completed after the deadline.

The [16 retained passes](results/docker-pause.jsonl) checked 3,072,000 timed replies. TowerDB completed 1,434,290 of 1,536,000 within the schedule, with 60 checkpoint switches and zero rejections. Fresh TowerDB processes verified all 32,768 values after reopening, including a distinct final marker per owner per pass. Redis completed 1,486,446 of 1,536,000 within the schedule with zero error replies. The runner verified 32,768 values in memory before stopping Redis.

## Measurements

Times in the first two tables are µs. GET and SET latencies start at scheduled arrival. Dispatch P99 and round trip P99 cover GETs. In window counts requests completed by the six-second deadline. Ops/s includes drain. Client and server CPU are process CPU µs per command over 192,000 timed requests and 4,096 preload writes, including client setup and output. Server CPU excludes the separate SPDK target. The `rotate` rows use TowerDB.

The second table follows the delayed request until a verified reply frees its connection by the next scheduled arrival. Each connection has one slot every 500 µs. Missed slots count subsequent arrivals occupied by unfinished requests. The wait before pause includes inherited delays. Catch-up starts at the end of the sleep. Other GET P99 is exact nearest rank over only the 15 other connections. Whole-run percentiles use histograms. A chain starts on a free lane when a GET or SET occupies its successor's slot. The last three columns count these starts on the 15 connections by the larger of dispatch and round trip, with ties going to dispatch, and give the longest chain in occupied slots.

The final table covers active intervals at least 250 µs long between returning from a socket poll and entering the next. Low CPU means thread time below half of wall time. Long means over 10 ms. Concurrent means the interval overlaps a recorded gap on at least one other owner. Copy ms measures overlap with [maintenance slices](../src/reactor.hpp) marked as copying on the same thread. That timer starts after draining foreground I/O and excludes background reads in flight between slices.

| Run | GET P99 | SET P99 | Dispatch P99 | RTT P99 | In window | Ops/s | Client CPU | Server CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-plain-redis-1 | 4,120.6 | 4,366.3 | 3,625.0 | 573.4 | 191,998 | 32,000 | 26.23 | 14.99 |
| uniform-plain-rotate-1 | 409.1 | 594.9 | 128.9 | 278.5 | 191,994 | 31,999 | 26.40 | 51.25 |
| uniform-plain-rotate-2 | 251.9 | 380.4 | 82.6 | 199.4 | 191,996 | 32,000 | 25.91 | 50.43 |
| uniform-plain-redis-2 | 141.8 | 152.3 | 72.4 | 111.5 | 191,998 | 32,000 | 23.50 | 12.70 |
| uniform-trace-redis-1 | 139.0 | 138.8 | 71.7 | 110.2 | 191,999 | 32,000 | 23.59 | 12.49 |
| uniform-trace-rotate-1 | 1,177.6 | 1,632.3 | 758.8 | 271.4 | 191,996 | 32,000 | 26.05 | 52.78 |
| uniform-trace-rotate-2 | 679.9 | 889.9 | 283.1 | 406.5 | 191,997 | 32,000 | 26.61 | 56.60 |
| uniform-trace-redis-2 | 307,757.1 | 307,757.1 | 307,232.8 | 3,301.4 | 191,994 | 32,000 | 29.49 | 20.55 |
| hot-plain-redis-1 | 11,911.2 | 11,550.7 | 11,419.6 | 929.8 | 191,926 | 31,974 | 30.07 | 18.26 |
| hot-plain-rotate-1 | 537,919.5 | 540,016.6 | 537,919.5 | 2,355.2 | 181,886 | 30,499 | 27.68 | 88.32 |
| hot-plain-rotate-2 | 5,544,869.9 | 5,544,869.9 | 5,544,869.9 | 7,618.6 | 100,438 | 16,780 | 34.06 | 162.06 |
| hot-plain-redis-2 | 1,920,991.2 | 1,920,991.2 | 1,918,894.1 | 5,029.9 | 142,535 | 25,061 | 35.94 | 26.67 |
| hot-trace-redis-1 | 61,669.4 | 60,948.5 | 61,079.6 | 688.1 | 191,998 | 32,000 | 28.50 | 16.52 |
| hot-trace-rotate-1 | 268,173.3 | 268,959.7 | 267,649.0 | 1,802.2 | 191,987 | 31,996 | 29.33 | 84.24 |
| hot-trace-rotate-2 | 86,376.4 | 87,294.0 | 85,852.2 | 803.8 | 191,996 | 31,999 | 30.04 | 72.97 |
| hot-trace-redis-2 | 217.9 | 213.8 | 99.7 | 157.2 | 191,998 | 32,000 | 27.35 | 15.45 |

| Traced run | Wait before pause | Pause | Missed slots | Catch-up after wake | Other GET P99 | Dispatch starts | RTT starts | Longest chain |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-trace-redis-1 | 2.5 | 5,093.1 | 10 | 356.6 | 138.5 | 39 | 89 | 6 |
| uniform-trace-rotate-1 | 21.0 | 5,021.7 | 12 | 1,330.1 | 1,153.3 | 40 | 354 | 94 |
| uniform-trace-rotate-2 | 0.1 | 5,058.9 | 12 | 1,351.8 | 676.4 | 143 | 1,241 | 19 |
| uniform-trace-redis-2 | 77.4 | 5,598.2 | 17 | 2,934.8 | 307,840.8 | 1,394 | 3,079 | 2,685 |
| hot-trace-redis-1 | 5.9 | 5,060.9 | 11 | 661.8 | 60,516.0 | 224 | 641 | 458 |
| hot-trace-rotate-1 | 105,472.6 | 5,084.3 | 662 | 220,595.1 | 268,966.8 | 561 | 7,014 | 3,508 |
| hot-trace-rotate-2 | 0.3 | 5,099.2 | 13 | 1,887.1 | 86,480.3 | 292 | 4,109 | 610 |
| hot-trace-redis-2 | 6.7 | 5,083.7 | 11 | 679.8 | 215.6 | 42 | 79 | 24 |

| TowerDB run | Gaps | Low CPU | Wall ms | CPU ms | Copy ms | Over 10 ms | Long and low CPU | Long and concurrent | Longest ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-trace-rotate-1 | 45 | 4 | 36.04 | 33.57 | 0.51 | 1 | 0 | 0 | 14.14 |
| uniform-trace-rotate-2 | 99 | 1 | 42.76 | 42.27 | 3.55 | 0 | 0 | 0 | 1.73 |
| hot-trace-rotate-1 | 1,514 | 74 | 900.53 | 846.60 | 147.86 | 1 | 0 | 1 | 11.19 |
| hot-trace-rotate-2 | 443 | 25 | 320.40 | 292.34 | 20.90 | 3 | 0 | 2 | 20.70 |

## Reproduce

Use the [SPDK image](../ci/Dockerfile) with CPUs 0 through 11 available and a fresh output directory. The disposable container needs no physical disks or external network.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh pause
python3 -B ci/pause_report.py "$out" --save "$out/summary.jsonl"
python3 -B ci/pause_report.py docs/results/docker-pause.jsonl
```

The latency client's `--trace-client` emits client records on loopback without sending a tracing command. The experiment adds `--pause-us 5000` after that flag or `--trace-owners`. A PAUSE row records the zero-based global slot, requested microseconds, and start and end in nanoseconds relative to the original schedule. The server's `--trace-cpu` requires `--trace-owners`. It reads `CLOCK_THREAD_CPUTIME_ID` twice per poll interval, appends the difference to each recorded gap, and writes a CPU_END count at shutdown. These calls cost time. Leave the option off for ordinary runs.

The [analyzer](../ci/pause_report.py) checks schedule order, individual client timings, summed durations, command counts, per-owner forwarding and the accounting for pauses and catch-up. The [regression tests](../tests/pause_results.py) also cover a lane that never catches up and reject malformed clock records.
