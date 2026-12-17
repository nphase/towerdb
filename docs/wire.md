# Scheduling an authenticated network client

**Polling improved scheduled p99 in all six paired controls on the private Docker network. All four one-minute mixed workloads over mutual TLS with the default proxy still missed the 250 µs GET target.** Both clients used the same two virtual CPUs. The original client ran one blocking thread per connection. The new option uses two polling workers, each of which can keep several encrypted connections moving. It trades idle CPU time for lower dispatch delay. All results here share one Linux VM. The [previous two-host measurements](network.md#two-host-spdk-comparison) remain the evidence for separate machines.

The [proxy scheduling follow-up](proxy.md) holds the client constant and tests dedicating one or two proxy CPUs to polling.

## How the client works

The [latency client](../tools/latency.cpp) connects and completes TLS 1.3, server verification, client authentication and Redis AUTH before starting the schedule. Each worker owns disjoint connections. It visits each active connection once per rotation and attempts one nonblocking write or read. The [connection code](../tools/latency_connection.hpp) preserves the buffer and length while OpenSSL needs another attempt. It checks the [current call's result](https://docs.openssl.org/3.0/man3/SSL_get_error/) on the same thread and follows the [write retry rules](https://docs.openssl.org/3.0/man3/SSL_write/). The five-second progress timeout covers a pending transfer. An error aborts the run. There is no reconnect or command replay.

The [TLS tests](../tests/tls.py) withhold the end of one response until a second request arrives on a different encrypted connection owned by the same worker. They also exercise malformed and truncated responses, an untrusted client certificate, incorrect server identity and AUTH failure.

The client measures all durations locally. Dispatch runs from scheduled arrival to the first send attempt. RTT runs from that attempt through reply verification. The `--windows` option with `--churn-ms` reports per-second dispatch time spent waiting for a previous response on the same connection, plus other dispatch delay. No server timestamp enters either calculation. Use `--windows-local` only on loopback. TTL validation compares client-side elapsed time against the interval from SET send to ACK plus the requested TTL, allowing 1 ms at either boundary. It assumes no significant clock steps or rate drift during a TTL.

The [streaming mode](stream.md) processes the same scheduled windows during long versioned runs. It adds a fixed queue per connection and reports client memory use alongside the latency distribution.

## PING and cached reads

The [paired controls](results/docker-wire-controls.jsonl) use the [two-host harness](../ci/peer_trial.py) on an internal Docker bridge. The client runs on CPUs 6 and 7. A single native file-backed reactor runs within CPUs 0–3 and HAProxy uses CPU 4. Every pass uses a fresh database and 16 authenticated connections at 4,500 operations/s for eight seconds. PING has no keys. Each GET workload preloads 128 keys. Every GET hit the 4 MiB cache. No timed read required storage. The rows are in execution order and all latency columns are in microseconds. The CPU column estimates core equivalents for the server and proxy over the whole client invocation, including setup.

| Response | P50 | P99 | P99.9 | Dispatch P99 | RTT P99 | In window | Page hits | DB / proxy CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| PING threads | 235.8 | 361.5 | 5,414.9 | 177.9 | 217.9 | 36,000 | 0 | 0.105 / 0.217 |
| PING poll | 95.5 | 164.9 | 2,388.0 | 10.7 | 160.3 | 36,000 | 0 | 0.095 / 0.179 |
| GET 8 B threads | 234.8 | 372.2 | 6,447.1 | 180.2 | 249.3 | 36,000 | 36,000 | 0.110 / 0.205 |
| GET 8 B poll | 96.0 | 164.6 | 905.2 | 0.2 | 162.0 | 36,000 | 36,000 | 0.101 / 0.184 |
| GET 8192 B threads | 246.0 | 313.9 | 1,783.8 | 149.8 | 214.5 | 36,000 | 108,000 | 0.130 / 0.251 |
| GET 8192 B poll | 105.3 | 149.5 | 399.9 | 0.2 | 149.5 | 36,000 | 108,000 | 0.117 / 0.203 |
| GET 8192 B poll | 106.1 | 174.1 | 5,357.6 | 0.2 | 173.8 | 36,000 | 108,000 | 0.117 / 0.208 |
| GET 8192 B threads | 241.7 | 354.8 | 2,424.8 | 170.5 | 200.2 | 36,000 | 108,000 | 0.124 / 0.242 |
| GET 8 B poll | 96.8 | 159.5 | 901.1 | 0.2 | 159.2 | 36,000 | 36,000 | 0.102 / 0.179 |
| GET 8 B threads | 231.9 | 548.9 | 1,632.3 | 180.7 | 438.8 | 36,000 | 36,000 | 0.116 / 0.213 |
| PING poll | 96.1 | 140.8 | 2,027.5 | 0.2 | 140.8 | 36,000 | 0 | 0.099 / 0.179 |
| PING threads | 234.8 | 340.0 | 786.4 | 174.6 | 189.4 | 36,000 | 0 | 0.107 / 0.210 |

All 432,000 responses arrived by the scheduled end. Dispatch p99 ranged from 149.8 to 180.7 µs with blocking threads and from 0.2 to 10.7 µs with polling. P99.9 still exceeded 5 ms in one polling run. The RTT distribution changed too, so comparing the dispatch percentiles alone would overstate what we know about the cause. The polling result is relevant to applications that can reserve client CPU time. It does not predict the performance of an arbitrary Redis client.

## Four owners with overwrites and expiry

The [network trials](results/docker-cycle-wire.jsonl) repeat the [versioned workload](backlog.md) with 7,820 mixed-width records and a fresh 64 MiB RAM-backed SPDK NVMe/TCP namespace per run. At the busiest owner, the initial records require an estimated 99.17% of data pages before cleaning. The circular log uses packing with a 93% trigger. Both TTL extensions are off. Durable writes, the two publication barriers, active expiry and full value checks stay enabled. There is no data cache.

The target uses CPU 1, the native owners use 2, 4, 6 and 8, HAProxy uses 3, and two polling workers use 10 and 11. All four paths run the same 20-connection client with 17 reads and three writes per 20 arrivals. Every six-second run preloads the keys outside the scheduled interval. The second pass reverses the order.

- **Direct** uses AUTH over loopback.
- **Proxy** adds a loopback-only plaintext HAProxy listener.
- **TLS** uses mutual TLS through HAProxy on loopback.
- **Peer** runs the TLS client in a separate container on an internal bridge. A separate authenticated channel moves the plan and client results. The client checks that it cannot reach the plaintext service on the server container.

A late GET takes at least 250 µs from scheduled arrival. Blocked counts late GETs that waited for a prior response. RTT only counts late GETs with RTT at least 250 µs and dispatch below 250 µs. A request can belong to both columns. The [report](../ci/wire_report.py) checks all categories and interval sums, client and proxy counts, the per-owner ledger and the recovery checks.

| Rate | Path | GET p99 µs | GET p99.9 µs | SET p99 µs | Late GETs | Blocked | RTT only | Refused |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 4,500 | direct 1 | 114.0 | 1,140.7 | 189.7 | 61 | 0 | 49 | 0 |
| 4,500 | proxy 1 | 1,908.7 | 11,550.7 | 3,137.5 | 895 | 154 | 684 | 0 |
| 4,500 | tls 1 | 333.8 | 1,497.1 | 500.2 | 424 | 6 | 408 | 0 |
| 4,500 | peer 1 | 232.4 | 6,946.8 | 289.3 | 200 | 32 | 151 | 0 |
| 4,500 | peer 2 | 210.2 | 3,559.4 | 281.1 | 140 | 20 | 102 | 0 |
| 4,500 | tls 2 | 200.2 | 3,256.3 | 257.8 | 146 | 14 | 115 | 0 |
| 4,500 | proxy 2 | 182.8 | 1,865.7 | 253.2 | 136 | 10 | 107 | 0 |
| 4,500 | direct 2 | 123.4 | 931.8 | 190.5 | 70 | 0 | 65 | 0 |
| 16,000 | direct 1 | 56.6 | 166.9 | 145.7 | 45 | 4 | 30 | 0 |
| 16,000 | proxy 1 | 290.8 | 939.0 | 466.4 | 1,019 | 77 | 917 | 0 |
| 16,000 | tls 1 | 149.8 | 3,555.3 | 235.8 | 390 | 126 | 240 | 0 |
| 16,000 | peer 1 | 161.0 | 1,642.5 | 249.1 | 320 | 92 | 214 | 0 |
| 16,000 | peer 2 | 184.3 | 2,158.6 | 286.7 | 508 | 143 | 353 | 0 |
| 16,000 | tls 2 | 327.2 | 2,883.6 | 454.1 | 1,171 | 271 | 886 | 0 |
| 16,000 | proxy 2 | 6,922.2 | 23,822.3 | 7,503.9 | 2,635 | 1,307 | 1,272 | 0 |
| 16,000 | direct 2 | 61.4 | 5,013.5 | 164.9 | 212 | 146 | 48 | 0 |

All 984,000 operations completed, including 147,600 writes. Three completed after their run's scheduled end. Eleven of 16 runs met the joint latency and write acceptance target. All 125,120 key checks passed after SIGKILL and reopen without packing. The target survived process loss.

The four peer passes all qualified over six seconds, yet six of the 24 individual seconds missed the target. For those four passes, 820 of 1,168 late GETs exceeded the budget in RTT alone, 65 in dispatch alone, 269 in both, and 14 only in combination. Of the total dispatch delay for late GETs, 568 of 829 ms came from waiting for earlier replies. The slowest plaintext proxy pass had 6.9 ms GET p99. All proxy runs reported zero backend queue depth at peak. This does not exclude processing delay in HAProxy or a scheduling pause.

The two peer runs at 16,000/s used about 1.59–1.60 client cores, 3.45 database cores and 0.44–0.46 proxy cores. These averages include setup and preload. The server interval additionally covers the control exchange. One of the 4,500/s peer passes had two server-side TCP retransmissions, measured across that container. All other retransmission counters were zero. There is no per-request attribution for those retransmissions.

## One-minute comparison

**Both peer repeats exceeded 250 µs over a full minute.** The [sustained runs](results/docker-cycle-minute.jsonl) keep the same setup at 16,000 operations/s and alternate direct and peer in reverse order. Each run offers 816,000 reads and 144,000 writes. Seconds over budget counts individual one-second windows with GET p99 at least 250 µs. Peak backlog counts unfinished requests at second boundaries. Shorter stalls can clear before that observation.

| Path | GET p99 µs | GET p99.9 µs | SET p99 µs | Seconds over budget | Peak backlog | In window | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|
| direct 1 | 63.5 | 3,035.1 | 169.0 | 3 | 0 | 960,000 | 0 |
| peer 1 | 281.6 | 23,724.0 | 387.1 | 11 | 56 | 959,999 | 0 |
| peer 2 | 251.4 | 11,059.2 | 346.6 | 11 | 9 | 959,999 | 0 |
| direct 2 | 62.4 | 1,890.3 | 165.6 | 2 | 10 | 960,000 | 0 |

The direct path qualified in 115 of 120 seconds and the peer path in 98 of 120. Every write succeeded. One operation per peer run finished just after the deadline, by 45 and 107 µs. All 31,280 recovery checks passed after process loss. The client consumed 1.95–1.97 CPU cores, the four owners together used 3.91–3.96, and the proxy used 0.50–0.51 when active.

The first peer run had 9,307 late GETs, including 4,529 in second 10 alone. The repeat had 8,220, just above the 8,160 reads representing 1% of its GETs. In both runs, over 99% of cumulative late GET dispatch delay was spent waiting for previous responses on the same connection. Of all late GETs across these two runs, 11,497 had RTT above budget with dispatch below it. The two effects can coexist. Only one extra cleaner interval reached 250 µs across both runs. The counter measures consecutive extra cleaning work and does not cover ordinary cleaning.

## How often the client checked for replies

The [follow-up](results/docker-cycle-gaps.jsonl) repeats the same one-minute schedule with `--windows-gaps`. It keeps two additional 64-bit numbers per operation, about 15.4 MB for 960,000 requests. The [client](../tools/latency.cpp) records the longest gap from one attempt to advance a pending connection to the next, including the last call through response verification. A gap can contain socket work, time on another connection or time off CPU. It cannot identify when a reply became available. All durations use one client clock.

The [summary](../tools/poll_gaps.hpp) answers two separate questions. Each row covers 816,000 reads and 144,000 writes. The two sets of slow reads can overlap.

1. For GETs whose round trip alone took at least 250 µs, how often did the client check the connection? **Tight** means every gap was under 50 µs. **Long gap** means at least one reached 250 µs. The remaining reads fall between these thresholds.
2. For late GETs still waiting on an earlier reply at scheduled arrival, which operation began the backlog on that connection? Walk back to the first operation whose own predecessor had already finished by its arrival. Count each delayed GET once against that first GET or SET, even across a one-second boundary. **First tight** means the first operation started within 50 µs of its schedule and every gap was under 50 µs. **First long gap** means at least one gap in that first operation reached 250 µs. These are counts of affected reads. Multiple reads can share the same first operation.

| Path | GET p99 µs | Late GETs | RTT ≥250 µs | Tight | Long gap | Blocked | GET first | SET first | First tight | First long gap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| direct 1 | 59.3 | 2,061 | 1,361 | 504 | 269 | 1,035 | 837 | 198 | 95 | 617 |
| peer 1 | 330.8 | 11,299 | 10,460 | 6,824 | 925 | 3,657 | 3,015 | 642 | 318 | 2,746 |
| peer 2 | 288.3 | 9,733 | 8,956 | 6,475 | 698 | 2,730 | 2,262 | 468 | 125 | 2,367 |
| direct 2 | 57.9 | 1,625 | 1,054 | 353 | 187 | 743 | 505 | 238 | 28 | 544 |

Across both encrypted runs, **13,299 of the 19,416 GETs with slow round trips (68.5%) had no gap as long as 50 µs**. That share was 65.2% on the first pass and 72.3% on the second. In second 40 of the first pass, the longest GET round trip was 4.06 ms and its largest gap just 22.5 µs. Checking connections more often would leave much of this waiting time unexplained.

Backlogs show a different pattern. Of 6,387 late GETs waiting for a previous reply, 5,113 (80.1%) were behind a first operation that had a gap of at least 250 µs. In second 39 of the first pass, the longest GET round trip was 21.27 ms and included a 16.04 ms gap. In second 40, scheduled GET p99 was still 36.18 ms despite every GET round trip finishing within 4.06 ms. The backlog carried delay into later arrivals.

The two encrypted runs missed the target in 18 and 14 one-second windows. Their GET p99.9 reached 36.77 and 31.23 ms. Both p99 and p99.9 were worse than in the earlier uninstrumented runs. The trials were sequential, so they cannot distinguish the cost of recording gaps from run-to-run variation. All 576,000 writes across the four runs succeeded and all 31,280 recovery checks passed.

Next, measure time spent inside the proxy and server separately, including waits before admission to an owner. Pair operations by connection and sequence. Use elapsed intervals from each machine. Absolute timestamps from separate hosts cannot be subtracted. These observations leave the network, proxy scheduling, owner scheduling and normal storage work in scope. They do not establish that DPDK would help.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with at least twelve guest CPUs. From the repository root, run the following command sequence. The [isolated runner](../ci/cycle_wire.sh) creates an internal bridge and temporary credential volume for each suite. It publishes no host ports. Only the client key, client certificate, server CA certificate, test password and benchmark executable go into the shared volume. The server and CA private keys stay in the disposable server container.

```sh
set -e
out=$(mktemp -d)
bash ci/cycle_wire.sh "$out" controls
bash ci/cycle_wire.sh "$out" cycle-wire
bash ci/cycle_wire.sh "$out" cycle-minute
bash ci/cycle_wire.sh "$out" cycle-gaps
python3 -B ci/control_report.py --compare-clients "$out/controls.jsonl"
python3 -B ci/wire_report.py --results "$out/cycle-wire.jsonl"
python3 -B ci/wire_report.py --minute --results "$out/cycle-minute.jsonl"
python3 -B ci/wire_report.py --gaps --results "$out/cycle-gaps.jsonl"
```

For separate machines use the [private two-host setup](network.md#two-host-replay-with-paired-traces). Append `--controls --compare-clients` to both roles for the paired PING and cached-read controls, and pass `--compare-clients` to `ci/control_report.py`. For the existing mixed single-owner schedule, add `--poll-workers 2` to both roles and to `ci/peer_report.py`. Use the same revision on each host. The client checks the selected driver before measuring. The four-owner SPDK results above come from an isolated RAM fixture. Physical PCIe, remote hardware and sustained device wear still require separate qualification.
