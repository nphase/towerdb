# Redis connection placement on pinned owners

The [multicore trace](routes.md) found a four-owner pass with 13 of the 16 timed sockets on one core. The first request blocked the next arrival on 239 of 256 lanes. Of the 192 first blockers whose largest interval was client pacing, 191 were the initial request. Only 48 of the chains with the greatest inherited waits began at that initial request. These are different questions. Startup can explain many early misses while a later request starts a longer backlog.

## Experiment

The native server accepts `--rotate-accept` with `--reactor` and at least two shards. The default lets all reactor threads poll a shared listener. With rotation, only the designated owner includes the listener in its poll. After accepting a socket, the owner passes the turn to its successor and wakes it via the existing nonblocking pipe. That includes sockets refused at the connection limit. The socket remains on the accepting thread for its lifetime. Key hashing, shard placement, admission limits, forwarding and the two publication barriers are identical. The change needs no storage migration.

This distributes consecutive connections. It cannot balance requests on existing sockets or predict hot keys. A slow reactor may delay a new connection during its turn. The server reports `rotate_accept` and cumulative `reactor_I_accepted` counts in INFO. These counts include admitted sockets that have since closed. A [socket test](../tests/accept_rotation.py) checks sequential and concurrent admission, half-close, contested increments, process loss and reopening with the default listener. With sufficient file descriptors it also fills the global 512-client limit and checks the next refusal and readmission.

The [fixture](../ci/route_trial.py) repeats the 85/15 workload with the same 4,096 numbered keys, 8 KiB values and 32,000 scheduled operations/s for six seconds on each fresh 512 MiB RAM-backed NVMe/TCP target. Each pass uses asynchronous durable writes, groups up to eight, work budgets, deferred mirrors, asynchronous checkpoint reads and no page cache. Hot directs 90% to 128 keys. CPUs 10 and 11 host all 16 authenticated clients. CPU 1 runs the target. The two owners use CPUs 2 and 4 and the four owners add CPUs 6 and 8. The VM has no dedicated physical cores.

Each block runs shared, rotated, rotated and shared. Each row includes 17 newly admitted sockets, one for preload followed by the 16 timed connections. The [analyzer](../ci/accept_report.py) checks the accept counters against each traced socket's owner. Only the preload connection issues untraced data commands before the final INFO sample. Its origin is the only reactor with no untraced forwards to it. Each rotated trace must cycle through the expected owners in exact order. The client verifies every response. Reopening with the default listener checks every value including a new last write per owner.

GET and SET times in µs start at scheduled arrival. Dispatch P99 and round trip P99 cover GETs. In window counts requests completed by the six-second deadline. Ops/s includes drain. CPU µs/op divides server process CPU time by timed requests plus preload. It includes setup after server startup and server work while the client emits trace output. Compare CPU costs within one tracing mode.

The second table groups GETs by scheduled second. Each P99 is an exact nearest rank in µs from individual observations. The main table uses histogram estimates across all six seconds. A new chain after one second starts with a request scheduled in seconds two through six. It must start free of an outstanding predecessor and finish after its next scheduled arrival on that lane. This separates recurring stalls from inherited wait without dropping slow requests from the full result.

## Measurements

| Case | Accepted per core | GET P50 | GET P99 | SET P99 | Dispatch P99 | RTT P99 | In window | Ops/s | CPU µs/op |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2-uniform-plain-shared-1 | 6 / 11 | 129.2 | 5,128.2 | 5,701.6 | 4,735.0 | 798.7 | 191,996 | 32,000 | 47.68 |
| 2-uniform-plain-rotate-1 | 9 / 8 | 119.2 | 2,564.1 | 2,883.6 | 2,150.4 | 630.8 | 191,995 | 31,999 | 47.12 |
| 2-uniform-plain-rotate-2 | 9 / 8 | 355.8 | 1,039,138.8 | 1,039,138.8 | 1,038,090.2 | 2,203.6 | 191,989 | 31,996 | 53.09 |
| 2-uniform-plain-shared-2 | 13 / 4 | 147.5 | 129,237.0 | 131,596.3 | 128,843.8 | 1,210.4 | 191,995 | 32,000 | 48.80 |
| 2-uniform-trace-shared-1 | 6 / 11 | 167.4 | 408,944.6 | 409,468.9 | 408,420.4 | 1,239.0 | 191,993 | 31,999 | 50.69 |
| 2-uniform-trace-rotate-1 | 9 / 8 | 167.4 | 139,460.6 | 140,247.0 | 139,198.5 | 1,161.2 | 191,997 | 31,999 | 51.51 |
| 2-uniform-trace-rotate-2 | 9 / 8 | 117.2 | 6,127.6 | 6,692.9 | 5,685.2 | 577.5 | 191,998 | 32,000 | 47.02 |
| 2-uniform-trace-shared-2 | 12 / 5 | 2,357,198.8 | 3,099,590.7 | 3,099,590.7 | 3,099,590.7 | 4,972.5 | 94,984 | 22,749 | 78.38 |
| 2-hot-plain-shared-1 | 4 / 13 | 139.8 | 670,040.1 | 672,137.2 | 670,040.1 | 1,234.9 | 171,088 | 29,606 | 52.98 |
| 2-hot-plain-rotate-1 | 9 / 8 | 133.4 | 182,452.2 | 193,200.1 | 181,927.9 | 1,105.9 | 188,542 | 30,973 | 49.87 |
| 2-hot-plain-rotate-2 | 9 / 8 | 138.0 | 68,157.4 | 68,812.8 | 67,764.2 | 1,062.9 | 191,988 | 31,998 | 49.31 |
| 2-hot-plain-shared-2 | 10 / 7 | 136.4 | 62,455.8 | 63,766.5 | 61,997.1 | 1,161.2 | 191,993 | 31,999 | 49.06 |
| 2-hot-trace-shared-1 | 8 / 9 | 134.1 | 10,666.0 | 11,567.1 | 10,256.4 | 760.8 | 191,994 | 32,000 | 47.78 |
| 2-hot-trace-rotate-1 | 9 / 8 | 128.4 | 11,092.0 | 11,403.3 | 10,649.6 | 698.4 | 191,996 | 31,999 | 47.43 |
| 2-hot-trace-rotate-2 | 9 / 8 | 143.4 | 45,154.3 | 44,433.4 | 44,695.6 | 942.1 | 191,997 | 32,000 | 50.03 |
| 2-hot-trace-shared-2 | 6 / 11 | 207.6 | 564,133.9 | 567,279.6 | 564,133.9 | 1,503.2 | 191,993 | 31,999 | 52.17 |
| 4-uniform-plain-shared-1 | 2 / 0 / 1 / 14 | 181.2 | 138,936.3 | 139,198.5 | 138,412.0 | 1,077.2 | 191,989 | 31,997 | 66.75 |
| 4-uniform-plain-rotate-1 | 4 / 4 / 5 / 4 | 166.4 | 7,479.3 | 7,553.0 | 7,028.7 | 675.8 | 191,995 | 31,999 | 70.17 |
| 4-uniform-plain-rotate-2 | 4 / 4 / 5 / 4 | 207.6 | 82,182.1 | 83,099.6 | 81,788.9 | 1,364.0 | 191,994 | 31,999 | 77.26 |
| 4-uniform-plain-shared-2 | 5 / 8 / 0 / 4 | 146.2 | 5,505.0 | 6,135.8 | 5,095.4 | 550.9 | 191,993 | 31,999 | 62.27 |
| 4-uniform-trace-shared-1 | 1 / 0 / 9 / 7 | 171.0 | 20,774.9 | 21,168.1 | 20,381.7 | 836.6 | 191,994 | 31,999 | 68.74 |
| 4-uniform-trace-rotate-1 | 4 / 4 / 5 / 4 | 165.1 | 8,568.8 | 9,175.0 | 8,151.0 | 690.2 | 191,991 | 31,998 | 70.53 |
| 4-uniform-trace-rotate-2 | 4 / 4 / 5 / 4 | 199.2 | 25,100.3 | 25,722.9 | 24,707.1 | 1,087.5 | 191,995 | 31,999 | 78.38 |
| 4-uniform-trace-shared-2 | 7 / 1 / 7 / 2 | 183.6 | 22,151.2 | 22,249.5 | 21,725.2 | 973.8 | 191,995 | 31,999 | 73.94 |
| 4-hot-plain-shared-1 | 8 / 5 / 1 / 3 | 163.3 | 94,240.8 | 95,158.3 | 93,847.6 | 1,052.7 | 188,884 | 31,501 | 68.18 |
| 4-hot-plain-rotate-1 | 4 / 4 / 5 / 4 | 169.7 | 12,746.8 | 12,402.7 | 12,304.4 | 726.0 | 191,980 | 31,995 | 71.55 |
| 4-hot-plain-rotate-2 | 4 / 4 / 5 / 4 | 172.0 | 12,910.6 | 12,976.1 | 12,501.0 | 750.6 | 191,992 | 31,998 | 70.93 |
| 4-hot-plain-shared-2 | 8 / 9 / 0 / 0 | 163.6 | 23,986.2 | 25,624.6 | 23,527.4 | 756.7 | 191,989 | 31,997 | 65.38 |
| 4-hot-trace-shared-1 | 0 / 7 / 9 / 1 | 222.7 | 642,777.1 | 642,777.1 | 641,728.5 | 1,413.1 | 191,994 | 31,999 | 73.59 |
| 4-hot-trace-rotate-1 | 4 / 4 / 5 / 4 | 2,306,867.2 | 20,367,540.2 | 20,333,985.8 | 20,367,540.2 | 24,150.0 | 113,708 | 6,566 | 411.74 |
| 4-hot-trace-rotate-2 | 4 / 4 / 5 / 4 | 106.6 | 80,216.1 | 81,264.6 | 79,822.8 | 833.5 | 191,995 | 31,999 | 53.44 |
| 4-hot-trace-shared-2 | 8 / 1 / 5 / 3 | 99.6 | 879.6 | 1,025.0 | 446.5 | 388.1 | 191,996 | 32,000 | 48.65 |

| Traced run | First second | Second | Third | Fourth | Fifth | Sixth | Lanes with a new chain after 1 s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2-uniform-trace-shared-1 | 8,626.9 | 3,552.4 | 418,660.0 | 373,728.8 | 3,076.6 | 1,969.9 | 16 |
| 2-uniform-trace-rotate-1 | 48,660.4 | 1,534.6 | 68,154.9 | 576.5 | 147,893.5 | 560.5 | 16 |
| 2-uniform-trace-rotate-2 | 7,672.0 | 8,118.1 | 9,029.8 | 516.2 | 2,032.2 | 625.9 | 16 |
| 2-uniform-trace-shared-2 | 188,546.6 | 2,457,075.0 | 3,167,273.6 | 3,102,091.4 | 2,721,719.6 | 2,679,784.9 | 0 |
| 2-hot-trace-shared-1 | 15,104.6 | 887.4 | 13,994.8 | 1,149.3 | 437.1 | 3,622.3 | 16 |
| 2-hot-trace-rotate-1 | 7,189.6 | 10,860.8 | 699.9 | 12,607.7 | 635.2 | 16,390.8 | 16 |
| 2-hot-trace-rotate-2 | 1,208.5 | 56,292.5 | 2,675.9 | 27,784.7 | 788.8 | 3,393.9 | 16 |
| 2-hot-trace-shared-2 | 7,490.8 | 584,174.2 | 467,699.4 | 313,375.4 | 10,241.2 | 633.7 | 16 |
| 4-uniform-trace-shared-1 | 3,601.9 | 8,141.6 | 4,471.0 | 22,983.6 | 27,838.8 | 1,847.9 | 16 |
| 4-uniform-trace-rotate-1 | 4,686.0 | 9,127.6 | 4,465.8 | 7,388.0 | 891.3 | 13,979.8 | 16 |
| 4-uniform-trace-rotate-2 | 14,126.8 | 632.6 | 28,762.0 | 28,010.5 | 1,945.5 | 26,218.8 | 16 |
| 4-uniform-trace-shared-2 | 3,799.5 | 1,374.5 | 27,916.8 | 10,170.0 | 1,241.3 | 26,031.7 | 16 |
| 4-hot-trace-shared-1 | 4,552.2 | 6,269.6 | 643,473.8 | 652,243.0 | 288,363.1 | 31,996.1 | 16 |
| 4-hot-trace-rotate-1 | 2,799.2 | 868,390.6 | 2,410,982.6 | 2,521,074.4 | 3,709,546.9 | 21,303,609.1 | 16 |
| 4-hot-trace-rotate-2 | 535.1 | 488.2 | 1,007.5 | 8,889.2 | 50,987.2 | 92,334.8 | 16 |
| 4-hot-trace-shared-2 | 418.6 | 1,981.2 | 239.7 | 648.3 | 443.0 | 1,563.0 | 16 |

## Decision

Keep the shared listener as the default. Rotation distributed the sockets as intended. It reduced GET P99 in five of eight untraced comparisons and four of eight traced comparisons, matching each policy by workload, owner count and repeat number. Neither configuration met 250 µs in any full run. Two passes per configuration on a virtualized machine cannot establish reliable speedups.

* On the four-owner untraced hot workload, rotation reached 12.75 and 12.91 ms compared with 94.24 and 23.99 ms for shared acceptance. On two owners with uniform keys, the rotated passes ranged from 2.56 ms to 1.04 seconds. A balanced socket count alone cannot guarantee predictable latency.
* GET P99 missed 250 µs in 79 of the 80 one-second windows after the first second across all traced passes. Of 256 traced lanes, 240 started a new chain after one second. A lane with uninterrupted backlog from an earlier arrival does not count as a new chain.
* The worst traced pass, `4-hot-trace-rotate-1`, had GET P99 of 20.37 seconds and GET round trip P99 of 24.15 ms. The client took 23.24 seconds to drain after the six-second schedule. All 16 lanes' longest backlogs started at sequence numbers 3,003 through 3,043, about 1.50–1.52 seconds after the start. None of those initial requests overlapped checkpoint copying during its inbox, storage or return intervals. Every owner recorded more than 150 gaps longer than 10 ms between socket polls. The longest gaps per owner ranged from 380 to 719 ms. These intervals include time when the host may have descheduled the reactor. They do not identify a physical device stall or prove a cause.

All [32 runs](results/docker-accept.jsonl) checked 6,144,000 timed replies and 131,072 values after reopen. There were 184 checkpoint switches, 5,941,022 in-window completions and zero rejected commands. The trace data include per-owner gap counts and six scheduled windows. The [report tests](../tests/accept_results.py) also reject inconsistent placement, missing windows and invalid timing records. The socket rotation, group and trace tests each passed three times with ThreadSanitizer on macOS ARM64.

## Reproduce

Use the [SPDK image](../ci/Dockerfile) with CPUs 0 through 11 available. These loopback tests use a fresh disposable target for each pass. Keep each experiment in a separate directory.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh accept
python3 -B ci/accept_report.py "$out" --save "$out/summary.jsonl"
python3 -B ci/accept_report.py docs/results/docker-accept.jsonl
```
