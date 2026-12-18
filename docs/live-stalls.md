# Where GETs wait during full-value updates

The [earlier comparison](settled-cleaning.md#one-minute-at-200000-keys) showed that nearly all GET dispatch delay came from requests still pending on the same connection. Here we measure how much of that wait occurred before the **first** delayed reply in each queue. We also check whether the client, the storage owner or both stopped checking for progress.

## Workload

The [runner](../ci/live_churn_trial.py) restored the same four controller images for each pair and checked every initial record. Both trials used four native owners, one SPDK NVMe/TCP target poller, file-backed namespaces, no value cache, a 75% cleaning trigger, native mutual TLS and durable replies. The client scheduled 3,000 operations/s over twenty persistent connections, 85% GET and 15% SET, using eight-byte keys and 8 KiB values. Some SETs expire after 100 ms. P enables `--pace-reclaim`. A uses the default. The server and target were killed and restarted on a running Linux VM after each trial. The scan checked the final value or absence of every key.

## How to read the trace

The [latency client](../tools/latency.cpp) records four nanosecond offsets or lengths per request in slot order. They are the start of the exchange, the verified reply, the end of the longest gap between socket checks and the length of that gap. The interval includes the last socket call. The same worker also services other sockets. A gap does not necessarily mean the OS stopped scheduling a thread.

The [analyzer](../ci/live_stalls.py) replays each socket independently. One outstanding request per connection gives the following rule. When a request is due on an idle socket and its reply arrives after the next request is due, it starts a queue. The queue ends when the next request is due on an idle socket. For each GET stuck in that queue, we sum two amounts.

- The full wait runs from its due time through the preceding reply.
- The direct wait ends at the first reply in the queue. It is zero if that first reply already arrived when the GET was due.

These are sums over waiting GETs. Many waits can include the same interval. They can exceed the elapsed duration of a run. Removing an initial delay could affect later waits too. The direct wait does not estimate the savings from doing so.

For each exchange lasting at least 5 ms, the analyzer reconstructs the key and owner from the [live schedule](live-churn.md). An overlap requires at least 5 ms in common with **one** observed event on that owner during the exchange. A frequently checked command has no gap of 250 µs or more between checks for storage completion. The [owner recorder](owner-watch.md) measures reads, writes, flushes and phases of the reactor. The command could belong to another request or to cleaning. These intervals show concurrent work and cannot identify the device service time of a particular key.

## Measurements

| Keys | Seconds | Policy | Scheduled GET p99, ms | GET round trip p99, ms | GETs ≥250 µs | Queues | Blocked GETs | Full wait, s | Direct wait, s |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 16,000 | 3 | P | 83.362 | 7.512 | 4,547 | 68 | 938 | 42.733 | 3.645 |
| 16,000 | 3 | A | 3.015 | 2.503 | 5,415 | 149 | 159 | 0.314 | 0.304 |
| 200,000 | 60 | P | 98.173 | 2.359 | 92,809 | 503 | 3,960 | 369.462 | 25.518 |
| 200,000 | 60 | A | 8.864 | 3.199 | 124,253 | 6,487 | 8,224 | 58.904 | 25.891 |

All 126 one-second windows missed the GET deadline. Every write was accepted. Each [pilot](results/reclaim-reads/stall-pilot) recovered 15,913 values and 87 expiries. Each [one-minute trial](results/reclaim-reads/stall-minute) recovered 198,311 values and 1,689 expiries. The controllers recorded 16–24 KiB of writes during recovery. The server was stopped soon after the client exited, so use the [settled comparison](settled-cleaning.md) for cleanup cost.

**The first reply accounts for similar amounts of waiting in the two longer runs.** Waiting after that reply was 343.94 cumulative seconds with pacing and 33.01 seconds by default. Pacing reduced both the number of late GETs and the number of queues in this pair. It also had a far worse p99. The shared VM, extra instrumentation and fixed run order limit conclusions about the policy. Keep pacing optional.

### Which exchanges overlapped slow commands

Each column counts queues by their first request. The overlap columns can count the same queue.

| Policy at 200,000 keys | Started by SET | Client gap ≥5 ms | Owner phase overlap | Storage command overlap | Storage overlap with both sides checking below 250 µs |
|---|---:|---:|---:|---:|---:|
| P | 382 | 32 | 61 | 204 | 79 |
| A | 6,288 | 19 | 31 | 275 | 183 |

The first paced queue began with SET slot 3,702 at 1.234 seconds. A read on the same owner overlapped it for at least 5 ms while both the owner and client checked frequently. The default run's first SET was already 3.68 ms late when it started. Its reply finished 6.85 ms after scheduled arrival, just across the next arrival on that socket.

The most expensive paced queue started with SET slot 82,414 on owner 3. Its 107 delayed GETs accumulated 21.34 seconds of waiting, including 1.04 seconds before that SET replied. **Another 13 GETs and 17 SETs** on that socket took at least 5 ms each from send to reply before the queue cleared. Nine of those 30 exchanges overlapped slow storage commands. The most expensive default queue, starting at SET slot 137,639, included another six slow GETs and six slow SETs.

Across each full minute, 1,192 paced SETs and 12,536 default SETs took at least 5 ms from send to reply. Only 223 and 171 respectively overlapped any single storage command by that much. Multiple shorter commands, including the two durable publication barriers, can add up. The next comparison needs the individual publication stages and [target poller](target-watch.md) on the same clock, with uninstrumented repeats. This experiment did not reproduce the [interrupted SET](reclaim-reads.md#interrupted-minute-at-200000-keys).

## Reproduce

Use the [same Docker setup](reclaim-pacing.md#reproduce) and run these commands inside the build directory in the isolated container.

```sh
python3 -B /src/ci/live_churn_trial.py /out/stall-pilot --count 16000 --seconds 3 --compare-cleaning PA --reopen-pct 95 --trace-stalls
python3 -B /src/ci/live_churn_trial.py /out/stall-minute --count 200000 --seconds 60 --compare-cleaning PA --reopen-pct 95 --trace-stalls
python3 -B /src/ci/reclaim_reads_report.py /out/stall-minute PA
python3 -B /src/ci/live_stalls.py /out/stall-minute/1-P /out/stall-minute/2-A
```

The local Linux client accepts a sealed, preallocated memory file for at most 262,144 requests. The usual stream is unchanged. The optional recording adds memory and per-poll work. The runner saves `client.bin.gz` as signed little-endian 64-bit nanoseconds, starting with the local steady-clock origin, followed by the four fields per arrival. `owners.json.gz` holds the matching origin, schedule digest, events and per-second counters. No key or value bytes are recorded in these traces.

Run `python3 -B tests/live_stall_results.py` to replay all four saved pairs of client and owner traces. The [checks](../tests/live_stall_results.py) cover overlapping storage commands, timing corruption, slot ordering, every one-second backlog, GET and SET totals, controller images and restart receipts.
