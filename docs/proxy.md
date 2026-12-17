# Proxy scheduling for encrypted requests

**One dedicated polling worker produced the lowest GET p99 in both passes.** It used a full CPU and recorded 126.3 and 121.5 µs. The four polling runs met the 250 µs target over the full minute. All four runs with normal waiting missed it. Each polling run still had slow seconds. This is a result for a virtual network on one machine.

## One and two workers

The [eight runs](results/docker-cycle-proxy.jsonl) keep the client, certificates, traffic, storage and four-owner layout from the [one-minute comparison](wire.md#one-minute-comparison). A separate client container connects through the internal bridge on the same Linux VM. Each fresh 64 MiB RAM-backed NVMe/TCP namespace starts with 7,820 mixed-width records. The two client workers schedule 16,000 commands per second for 60 seconds. Each connection rotates reads and writes. The mix is 85% GET, 15% SET with durable acknowledgments and periodic PX expirations.

The [fixture](../ci/cycle_wire.py) runs HAProxy 2.8.30. **wait** uses the usual blocking wait for I/O. **poll** enables [busy-polling](https://docs.haproxy.org/2.8/configuration.html#busy-polling), keeping the proxy worker active while it waits for socket readiness. The suffix is the worker count. One worker uses CPU 3. Two use CPUs 3 and 5, one per thread. Neither placement shares a guest CPU with the target, database owners or client workers. The [deployment configuration](../deploy/haproxy.cfg) is unchanged. Every arm requires mutual TLS 1.3 and Redis AUTH. The runner checks the private database port is unreachable from the client.

The client schedules from its own clock, verifies every reply and includes dispatch delay in GET p99. Seconds over budget counts one-second windows with GET p99 at least 250 µs. Late GETs are reads taking at least 250 µs from scheduled arrival to verified reply. The order reverses in the second pass.

The runner checks HAProxy's live worker count, polling setting and CPU affinity and reads [Linux scheduling statistics](https://docs.kernel.org/scheduler/sched-stats.html#proc-pid-schedstat) twice per worker. Proxy CPU is total worker execution time divided by the observation interval. Wait is aggregate time runnable in the guest scheduler's queue. It excludes time asleep waiting for I/O. Slices counts how many times the scheduler ran these threads. These process counters cover preload and the exchange of summaries as well as scheduled load. They cannot assign specific delays to individual commands. They also cannot establish how the hypervisor scheduled the VM.

| Mode | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Late GETs | Proxy CPU | Wait ms | Slices | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| wait1 1 | 273.9 | 31.95 | 375.3 | 14 | 9,061 | 0.49 | 234.0 | 973,192 | 0 |
| poll1 1 | 126.3 | 19.40 | 252.7 | 5 | 4,396 | 1.00 | 0.7 | 10 | 0 |
| wait2 1 | 404.5 | 5.73 | 571.4 | 17 | 16,375 | 0.63 | 356.3 | 1,416,817 | 0 |
| poll2 1 | 153.9 | 4.46 | 294.4 | 7 | 5,082 | 2.00 | 7.9 | 26 | 0 |
| poll2 2 | 178.9 | 17.86 | 333.8 | 9 | 6,469 | 2.00 | 0.6 | 16 | 0 |
| wait2 2 | 301.6 | 19.73 | 413.7 | 15 | 10,654 | 0.62 | 636.6 | 1,420,886 | 0 |
| poll1 2 | 121.5 | 5.44 | 243.2 | 6 | 5,332 | 1.00 | 3.0 | 9 | 0 |
| wait1 2 | 284.7 | 36.18 | 387.1 | 13 | 9,282 | 0.49 | 377.0 | 969,427 | 0 |

The [five-minute follow-up](stream.md) ran beyond the original client history limit. A polling run reached 374.34 ms GET p99. Keep that longer workload in the comparison when deciding whether to dedicate a CPU.

## What changed

With one worker, busy polling reduced GET p99 from 273.9 to 126.3 µs in the first pass and from 284.7 to 121.5 µs in the second. Its guest run queue wait was 0.7 and 3.0 ms across the entire observation, compared with 234.0 and 377.0 ms with ordinary waiting. Waking up less often and spending less time on the guest run queue are plausible contributors. Neither aggregate identifies the cause of any one delay.

Across both worker counts, 21,279 of 3,264,000 polling GETs arrived late, compared with 45,372 with normal waits. Polling still missed the target in 27 of 240 individual seconds. GET p99.9 ranged from 4.46 to 19.40 ms with polling. A second polling worker consumed another core and increased GET p99 in both passes. The p99.9 results varied.

All 7,680,000 commands completed, including 1,152,000 successful writes. 12 commands finished past their run deadline. Maximum drain time was 340.9 µs. The server process was killed after each run and the RAM target survived. All 62,560 recovery checks passed.

For the next dedicated-host comparison, keep the existing profile as a control alongside the [one-worker polling option](network.md#dedicated-proxy-cpu). Both need a repeat on separate machines with realistic client CPU limits and physical storage before choosing a service default.

## Timing the proxy and the database

Four [instrumented runs](results/docker-cycle-clock.jsonl) match every timed operation at three places. The client schedules commands and verifies replies. A [benchmark-only Lua filter](../ci/proxy_clock.lua) observes the last request and reply chunks inside HAProxy. TowerDB records admission, routing, storage work and the end of the socket send. The [join](../ci/proxy_clock.py) checks exactly 96,000 commands per pass, paired by connection and sequence. It verifies frame sizes, operation types, owners, ordering, counts and round-trip totals. Each pass lasts six seconds so its 96,000 commands fit within the multicore trace limit.

The client opens and authenticates each connection before creating the next one. Its [relative request trace](../tools/latency.cpp) uses `--trace-requests --churn-ms 100 --windows` with two polling workers. The [proxy module](../ci/proxy_clock.c) uses a fixed 3,072,000-byte mapping and receives only a connection number, direction and byte count from the [TCP filter](https://www.arpalert.org/src/haproxy-lua-api/2.8/index.html#FILTER.tcp_payload). It excludes preload, AUTH and trace registration. It reads the same Linux monotonic clock as the database on that host. The analysis uses only elapsed intervals from the client. The proxy filter adds work to both directions, so the primary performance comparison remains the uninstrumented one-minute series.

The first numeric column is GET p99 from scheduled arrival. Slow RTT counts GETs whose round trip alone reached 250 µs. The next four columns count which portion was longest on those slow requests. The last four show the mean time per portion over **all** GETs.

* **Outside** is client RTT minus elapsed time between the two proxy callbacks. It includes client work, transport, TLS and proxy scheduling outside those callbacks. It cannot isolate network transit.
* **Admission** runs from the last request callback through forwarding over loopback and TowerDB admission.
* **DB** covers the database through the final socket send, including reactor routing and waits. In 81 of 384,000 operations the proxy saw the complete reply before that send returned. The calculation ends the database interval at that callback in those cases to avoid double counting.
* **Return** runs from the end of the database interval to the last response callback in the proxy.

| Mode | GET p99 µs | Slow RTT | Outside | Admission | DB | Return | Outside µs | Admission µs | DB µs | Return µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| clockwait1 1 | 440.3 | 2,597 | 1,904 | 48 | 131 | 514 | 64.4 | 8.8 | 28.9 | 27.9 |
| clockpoll1 1 | 42,991.6 | 5,280 | 3,625 | 126 | 569 | 960 | 55.8 | 9.6 | 35.9 | 23.4 |
| clockpoll1 2 | 193.5 | 356 | 211 | 17 | 87 | 41 | 28.6 | 6.0 | 23.3 | 6.3 |
| clockwait1 2 | 285.7 | 1,479 | 1,154 | 13 | 43 | 269 | 62.3 | 7.7 | 25.9 | 27.2 |

Of 9,712 slow GET round trips, the outside interval was longest in 6,894. The database interval was longest in 830. A long outside interval also occurred in the faster polling repeat. The evidence supports testing the entire encrypted route before changing the storage runtime. It does not isolate a network driver problem.

**The 42.99 ms result came from a burst of delayed arrivals.** In the first polling pass, 4,722 of 5,382 late reads were scheduled in second five. The 20 backlogs with the most affected reads started on 20 different connections in slots 66,448 through 66,467. Those arrivals span 1.1875 ms. The heads included 17 GETs, three SETs and all four owners. Together they accounted for 3,280 of 4,118 late GETs waiting for a predecessor. The database was the longest part of seven heads, the outside interval five, admission four, return three and client dispatch one. No single owner or operation type accounts for that pattern. The repeat reached 193.5 µs GET p99 and only two late GETs waited for a prior reply.

All 57,600 writes succeeded. To collect the complete server trace the runner stops the database cleanly. All 31,280 recovery checks passed after reopening. Do not count these four runs as process-kill tests. A repeat on independent machines should retain the same one-minute controls and use shorter diagnostic traces to examine the first operations in any backlog.

## Repeat from a fresh build

The [repeat](results/docker-cycle-clock-repeat.jsonl) uses a new output directory, fresh binaries and the same workload and timing filter. All 57,600 writes and 31,280 recovery checks passed again.

| Mode | GET p99 µs | Slow RTT | Outside | Admission | DB | Return | Outside µs | Admission µs | DB µs | Return µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| clockwait1 1 | 21,069.8 | 6,096 | 4,344 | 92 | 288 | 1,372 | 84.2 | 11.5 | 36.0 | 43.6 |
| clockpoll1 1 | 190.2 | 451 | 270 | 18 | 92 | 71 | 28.8 | 5.8 | 22.6 | 6.4 |
| clockpoll1 2 | 177.7 | 166 | 100 | 13 | 35 | 18 | 28.8 | 5.8 | 22.0 | 5.9 |
| clockwait1 2 | 311.8 | 1,393 | 969 | 29 | 92 | 303 | 60.3 | 8.2 | 27.1 | 27.7 |

Both polling passes in the repeat met the full-run GET target. Ordinary waiting saw a 21.07 ms GET p99 result, with 4,162 late reads in second two. A large backlog occurred under each policy across the two series. Neither policy eliminated stalls.

Across both series, the outside interval was longest for 12,577 of 17,818 slow GET round trips. The database interval was longest for 1,337. The timing filter and the simultaneous load on a single VM limit what we can infer about a dedicated deployment. Reproduce the outliers on separate client and server hosts before attributing them to one component.

## Client and proxy combinations

The [polling proxy](results/docker-controls-poll.jsonl) ran first, followed by a fresh series with the [waiting proxy](results/docker-controls-wait.jsonl). Each series alternated client modes in both orders. The two containers shared one VM. Both roles checked the selected proxy policy, and the server queried the running HAProxy worker before the timed load. Each encrypted run used 16 connections and 4,500 requests/s for eight seconds. PING used no data. Both GET sizes used 128 keys already held in the page cache. The [report](../ci/control_report.py) checks that all timed reads hit the cache.

**Threads** means one blocking thread per client connection. **Poll** in the client column means two polling workers. The other column labels refer to the proxy. The numbers within a cell are individual runs in measurement order. Never subtract one run's percentiles from another to estimate a component cost.

| Command | Client | Wait p99 µs | Poll p99 µs | Wait p99.9 ms | Poll p99.9 ms |
|---|---|---:|---:|---:|---:|
| PING | threads | 348.2 / 514.0 | 356.4 / 378.9 | 5.76 / 17.43 | 2.04 / 4.23 |
| PING | poll | 148.5 / 195.6 | 87.0 / 2,650.1 | 4.50 / 5.12 | 1.65 / 28.57 |
| GET 8 B | threads | 314.4 / 311.3 | 350.7 / 366.6 | 2.30 / 0.56 | 4.08 / 3.07 |
| GET 8 B | poll | 194.0 / 143.6 | 920.6 / 5,636.1 | 3.18 / 4.55 | 30.87 / 43.06 |
| GET 8192 B | threads | 502.3 / 308.7 | 330.8 / 265.7 | 7.74 / 3.27 | 0.53 / 0.46 |
| GET 8192 B | poll | 167.9 / 152.1 | 94.3 / 94.8 | 4.83 / 2.97 | 1.99 / 0.31 |

**The normal-wait proxy met the target on all six polling-client controls. The polling proxy met it on three.** Cached 8 KiB reads improved in both passes with a polling client and polling proxy. Both small GET runs and one PING run stalled with that same combination. In the slowest small GET run, dispatch alone reached 3.48 ms p99. All twelve blocking-client controls missed the target. An application that cannot dedicate client CPU should measure its own request schedule before reserving a proxy CPU.

All 864,000 responses were verified. Within each proxy profile, both client policies used the same two virtual CPUs. The comparison can help choose a client for another test. Its fixed proxy order and shared guest do not establish how the results transfer to another deployment.

To repeat, use the allocator image and a fresh output directory from the repository root.

```sh
set -e
out=$(mktemp -d)
bash ci/cycle_wire.sh "$out" controls-poll
bash ci/cycle_wire.sh "$out" controls
python3 -B ci/control_report.py "$out/controls.jsonl" --against-poll "$out/controls-poll.jsonl"
```

## Two-host runner check

The [runner](../ci/peer_trial.py) now accepts the deployment profile for the [separate-host experiment](network.md#two-host-replay-with-paired-traces) and the PING and cached GET controls. Pass `--poll-proxy` to both hosts and to their report. Client polling remains independently selectable with `--poll-workers 2` for the mixed schedule or `--compare-clients` for the controls.

These [smoke results](results/docker-peer-busy.jsonl) use the two roles on loopback with the SPDK RAM target and one database owner. The first schedule has a paired trace. The second uses hot keys without a trace. Both use a dedicated polling proxy and two polling client workers. Latency and maximum block are in microseconds. The check confirms the two modes work together. It does not replace the test on separate hosts.

| Mix | Ops/s | Trace | GET P99 | P99.9 | RTT P99 | SET P99 | In window | Max block | DB / proxy CPU |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| uniform | 1,000 | yes | 155.9 | 1,830.9 | 155.6 | 293.4 | 8,000 | 0.0 | 0.092 / 1.000 |
| hot | 1,000 | no | 135.4 | 2,506.8 | 135.2 | 258.0 | 8,000 | — | 0.078 / 1.001 |

## Reproduce

Use the [allocator image](allocator.md#reproduce) and at least twelve guest CPUs. From the repository root, choose a fresh output directory and run the [isolated harness](../ci/cycle_wire.sh). The server and client have no external route. Retain all runs, including the slow ones.

```sh
set -e
out=$(mktemp -d)
bash ci/cycle_wire.sh "$out" cycle-proxy
python3 -B ci/wire_report.py --proxy --results "$out/cycle-proxy.jsonl"
```

For the optional diagnostic, build the additional image with the Lua development headers for the fixture's HAProxy. Only the server test container loads the timing module. The client and the normal service do not need it. Preserve the output directory to recheck the full traces.

```sh
docker build -t towerdb-proxy - < ci/proxy.Dockerfile
bash ci/cycle_wire.sh "$out" cycle-clock
python3 -B ci/wire_report.py --clock --collect "$out" > "$out/replay.jsonl"
cmp "$out/replay.jsonl" "$out/cycle-clock.jsonl"
```
