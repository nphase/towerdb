# Finding pauses in the encrypted workload

**The worst second in every minute of both runs intersected the same interval on the client clock.** It starts 13 seconds into each wall-clock minute. A complete five-millisecond pause across both client workers and the independent observer happened only once in ten minutes. The recurring event alone cannot explain the ordinary proxy's missed p99 target.

GET p99 measured **394.8 µs with ordinary waits** and **312.3 µs with polling**. Both exceeded the 250 µs budget. All 9.6 million commands completed, including 1.44 million successful SETs. One reply in each run finished after its scheduled run deadline. The longest drain took 23.178 µs. Both server processes were killed after load. The RAM target survived. Each reopen matched all 7,820 expected values or absences. The [full replay](../ci/cycle_ledger.py) and [reverse scan](../tools/stream_check.py) agreed on the final versions.

## What we measured

The [earlier five-minute comparison](stream.md) saw a burst in its last minute with polling enabled. The follow-up reverses the order. The ordinary proxy runs first. This time a third thread on the client continuously samples its own steady clock. It does no network or storage work. A pause on that thread can expose delays outside the database path.

The two containers share one Linux ARM64 VM. The observer uses guest CPU 7. The reporter and the two client polling workers share CPUs 10 and 11. The server uses four native SPDK owners on CPUs 2, 4, 6 and 8. The 64 MiB NVMe/TCP target uses guest RAM. One HAProxy worker on CPU 3 terminates mutual TLS and forwards to loopback. Each schedule issues 16,000 commands per second for 300 seconds, with 85% reads, 15% writes, durable acknowledgments and 100 ms expirations on selected writes. The client preloads 7,820 mixed-width records.

[All results](results/docker-cycle-pulse.jsonl) include late and refused operations. Scheduled GET latency starts at the planned arrival and ends when the client verifies the reply. A late GET takes at least 250 µs. Seconds over budget counts one-second windows that reached that threshold at p99. Peak backlog counts unfinished scheduled commands at the worst second boundary. Peak queue measures the busiest connection's completed samples waiting for the reporter.

### Reading the timing tables

A gap is at least 5 ms between consecutive clock checks. Worker checks occur when that worker visits an active socket, including visits before the next request is due. A shared gap requires at least 5 continuous milliseconds in common between the observer and **both** workers. A single shared gap can intersect multiple requests. The second table lists worker gap counts in worker order.

The final three columns use the following order.

1. Exchanges with at least 5 ms of overlap with a shared gap.
2. Exchanges with at least 5 ms of overlap with their own worker's gap that did not meet the shared test.
3. Exchanges without that much measured overlap with their own worker.

A slow exchange takes at least 5 ms from the later of scheduled arrival or completion of the previous reply on that connection. This removes time already spent queued behind the previous reply. It includes any further dispatch delay and send-to-reply time. Both GET and SET can start a backlog.

Each subsequent GET which waits for a preceding reply and takes at least 250 µs counts as a late follower. Follower wait sums only the time it waited for the previous reply. A new slow exchange can wait on an earlier one. The reporter counts its wait against the earlier exchange before transferring subsequent followers to the new one. The chain ends when a request finds the preceding reply already complete at scheduled arrival. Some late reads have no slow exchange ahead of them.

The third table gives the longest shared gap starting in each minute. Start is relative to the client's schedule. Clock second estimates the position within the wall-clock minute from a single client clock sample at startup. Sockets counts distinct connections whose slow exchange overlapped the gap by at least 5 ms. Worst second is the one-based scheduled second with the highest GET p99 in that minute. Its requests can have completed later.

The fourth table uses the [earlier control without TowerDB](client-pacing.md#timing-without-towerdb). Its longest pauses on all eight CPUs in each of two minutes began between seconds 13 and 14 of the wall-clock minute. We count slow exchanges by the time they were ready, including each connection's prior reply constraint. We compare the number that started in that one-second band with the largest count in any other whole second of the minute.

An overlapping window is a one-second slice of scheduled arrivals that intersects the band, even partially. Late GETs elsewhere counts only late reads scheduled outside those windows. Its denominator is **all** GETs. For the slow RTT floor, take every GET whose send-to-reply time alone reached 250 µs, then subtract every late GET scheduled inside the overlapping windows. This is a conservative lower bound. It does not account for how a change to the workload could affect subsequent requests. All published percentiles include every read.

| Worker | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Late GETs | Peak backlog | Peak queue | Client peak KiB, first → last | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Wait | 394.8 | 11.53 | 535.6 | 145 | 80,717 | 271 | 22 | 68,392 → 69,216 | 0 |
| Poll | 312.3 | 23.79 | 531.5 | 48 | 47,416 | 2 | 42 | 68,448 → 68,512 | 0 |

| Proxy | Clock gaps | Worker gaps | Shared gaps | Total shared ms | Slow exchanges | Late followers | Follower wait (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Wait | 4 | 6 / 4 | 1 | 5.56 | 20 / 65 / 449 | 18 / 1,415 / 6,384 | 0.48 / 29.29 / 110.29 |
| Poll | 3 | 8 / 4 | 0 | 0.00 | 0 / 112 / 795 | 0 / 1,649 / 10,822 | 0.00 / 28.67 / 201.03 |

| Proxy | Minute | Shared gap start (s) | Clock second | Shared gap (ms) | Sockets | Worst second | GET p99 then (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Wait | 1 | — | — | — | — | 49 | 18.678 |
| Wait | 2 | — | — | — | — | 109 | 21.070 |
| Wait | 3 | — | — | — | — | 169 | 33.161 |
| Wait | 4 | — | — | — | — | 229 | 13.763 |
| Wait | 5 | 289.018 | 13.433 | 5.56 | 20 | 290 | 60.752 |
| Poll | 1 | — | — | — | — | 38 | 33.620 |
| Poll | 2 | — | — | — | — | 98 | 23.495 |
| Poll | 3 | — | — | — | — | 158 | 44.499 |
| Poll | 4 | — | — | — | — | 218 | 71.172 |
| Poll | 5 | — | — | — | — | 278 | 34.341 |

| Proxy | Starts in second 13 | Most starts in another second | Late followers | Follower wait (s) | Overlapping windows | Late GETs elsewhere | Share of all GETs | Slow RTT floor elsewhere |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Wait | 319 | 49 | 6,170 | 132.62 | 10 | 60,388 | 1.48% | 56,167 |
| Poll | 524 | 126 | 9,080 | 208.75 | 10 | 30,110 | 0.74% | 21,204 |

## Interpretation

With ordinary waiting, 319 of 534 slow exchanges started during clock second 13. In each of the five minutes every connection had at least one such exchange. Across all other clock seconds, the highest count in any single bucket was 49. Only one continuous interruption reached 5 ms on all three observed threads together. That overlap covered 20 sockets. Most slow exchanges had less than 5 ms of continuous overlap with a pause on their worker. This check cannot exclude shorter pauses or a series of smaller delays.

**Ordinary waiting would still miss the target if all reads scheduled in the ten overlapping windows finished on time and all other timings stayed unchanged.** Outside those windows, 60,388 scheduled GETs were late. At least 56,167 had a send-to-reply time of at least 250 µs. Just 40,800 late GETs would consume the entire 1% allowance. Even removing their dispatch delay alone would leave too many late reads.

With polling, every connection also had at least one slow exchange during second 13 in every minute. Of the 907 slow exchanges, 524 started there. The ten overlapping windows contained 17,306 late reads. The other windows accounted for 30,110, or 0.74% of all GETs. In this case the recurring delays could have been enough to push the run over its budget. The measurement does not establish that eliminating them would fix p99.

The earlier 374.34 ms GET p99 polling run did not recur here. We have no observer trace from that run. The next comparison needs the same scheduled load on separate client and server hosts, with independent progress measurements on the proxy and storage owners as well. Test the ordinary network path between bursts before choosing a runtime or network stack.

The observer measures its own progress on a separate guest CPU. All three threads use the same client monotonic clock. Neither coincident gaps nor wall-clock phase distinguish hypervisor scheduling, host activity, VM pauses, process stops and other shared effects. A worker gap can include local socket or TLS processing. The observer consumes another CPU and adds instrumentation to the workers. Compare with the [non-instrumented runs](stream.md) and [earlier independent clocks](client-pacing.md#timing-without-towerdb) before attributing slow responses to a particular subsystem.

## Checks and reproduction

On Linux the optional [watch](../tools/poll_watch.hpp) requires a spare CPU in the inherited affinity mask. Use `--churn-ms 100 --windows-stream --poll-workers 2 --watch-cpu 7` with the usual TLS and workload options. The client removes the observer CPU from its own mask before launching the workers. Each progress trace and the slow-exchange list have a limit of 16,384 entries each. Overflow fails the measurement. The [report](../ci/pulse_report.py) checks clock coverage, worker ownership, overlap and the upper bounds on follower waits. No absolute host timestamps are compared across machines.

The [Linux control](../tests/watch_client.py) stops only the client for 150 ms, then stops only the server in a different second. A test relay confirms a request has gone to the stopped server before starting the 150 ms hold. The control checks affinity, both clocks and responses. The [report tests](../tests/cycle_results.py) check the threshold exactly, reject impossible intervals and reconcile both final ledgers against the earlier schedule.

Run the [allocator image](allocator.md#reproduce) with at least twelve allowed CPUs. No physical device or published port is required.

```sh
set -eu
out=$(mktemp -d)
bash ci/cycle_wire.sh "$out" cycle-pulse
for log in "$out"/cycle-pulse*/client
do
    python3 -B tools/stream_check.py "$log"
done
python3 -B ci/wire_report.py --pulse --results "$out/cycle-pulse.jsonl"
```

Regenerate the tables from the committed results with `python3 -B ci/wire_report.py --pulse`.
