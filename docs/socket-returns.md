# Did the client keep checking the delayed connection?

**The client tried connection 19 at least 60 times while GET 927,399 waited for earlier work.** At least 28 attempts came after the GET had already waited 20 ms. This result comes from the [original 47.25 ms virtual SSD minute](remote-ssd.md#what-caused-the-47-ms-tail). It uses the order of retained timestamps and the client schedule. It requires no estimate of the offset or relative rate of the two clocks.

An uninterrupted pause of that client worker cannot explain the entire wait. The client could still have paused for part of it. These calls were for requests ahead of the GET. We cannot tell which earlier command each one served, whether bytes moved, or why that exchange took so long. The original image only gives this level of detail for the final burst. The [failed restart](ssd-image.md) remains a separate durability failure.

## How to count the calls

The [client loop](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/tools/latency.cpp#L733-L776) visited ten connections per worker in ascending order, wrapping around after the last one. Connection and request numbers here start at zero. Each connection could have one outstanding exchange. A visit with work due made [one nonblocking TLS call](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/tools/latency_connection.hpp#L230-L278). Sending a command and verifying its reply took separate visits. The client could only send the next command on a later pass.

1. GET 927,399 followed SET 927,379 on connection 19. By the time the GET came due, every request preceding it on that connection was due too. Until the SET reached staging, each pass through connection 19 had to attempt an earlier request.
2. On connection 7, SET 928,007 reached staging before SET 927,379. Both requested the same 100 ms lifetime. The [stored deadlines](ssd-progress.md#five-connections-give-a-direct-count) establish the order, assuming a nondecreasing server clock and correct retained records.
3. On connection 7, requests 927,407 through 927,987 in steps of 20 all came due after GET 927,399. Each of these 30 exchanges had to complete before the client could dispatch SET 928,007. That gives 60 distinct visits plus the dispatch of the SET.
4. Both odd connections share one worker. Between each adjacent pair of the 61 visits to connection 7, there had to be a complete visit to connection 19. Restricting the count to times after 20 ms leaves 14 full exchanges plus the dispatch. The same calculation gives 28 visits.

The table covers the first GET following each of the [four late SETs](ssd-staging.md#bounds-for-the-final-burst). Wait is a lower bound through SET staging in milliseconds, rounded for display. Each count starts at the stated age and runs through staging. The columns overlap. Zero means no visit is required by the evidence. The final column uses the original p99 bin floor of 47,185,920 ns.

| Evidence | GET slot | Wait ms | From due | After 20 ms | After 40 ms | After 47.186 ms |
|---|---:|---:|---:|---:|---:|---:|
| Order | 923,220 | 0.000 | 0 | 0 | 0 | 0 |
| Order | 923,227 | 19.000 | 30 | 0 | 0 | 0 |
| Order | 923,558 | 0.000 | 0 | 0 | 0 | 0 |
| Order | 927,399 | 38.438 | 60 | 28 | 0 | 0 |
| 5% | 923,220 | 50.829 | 4 | 4 | 0 | 0 |
| 5% | 923,227 | 57.760 | 30 | 0 | 0 | 0 |
| 5% | 923,558 | 50.757 | 38 | 8 | 0 | 0 |
| 5% | 927,399 | 58.803 | 60 | 28 | 0 | 0 |
| 5% and append | 923,220 | 50.829 | 27 | 4 | 0 | 0 |
| 5% and append | 923,227 | 57.760 | 53 | 27 | 0 | 0 |
| 5% and append | 923,558 | 50.757 | 65 | 27 | 0 | 0 |
| 5% and append | 927,399 | 58.803 | 79 | 53 | 13 | 0 |

Order uses the timestamps without a clock rate. The 5% model adds continuous clock bounds with millisecond rounding. The last rows also assume the retained records stayed in their original append order on each owner. For each peer the [analyzer](../ci/socket_returns.py) counts dispatch and verification separately when the [timing or order constraints](ssd-progress.md#derivation) place them in the wait. It takes the highest single peer count minus one, floored at zero. Adding witnesses from different peers could count the same visit twice.

## Checks during long remote round trips

In [14 later SSD minutes](exchange-bounds.md#all-long-get-round-trips), **1,112 of 1,180 selected GETs** had a complete client visit to the delayed socket during the identified interval. In 780 of these, the server thread responsible for the connection also admitted a different command during its bounded interval. These are separate observations on two hosts. They need not be simultaneous.

Here the request was already dispatched. Select round trips of at least 1 ms where the 5% clock model puts a strict majority before server admission or after server send completion. This excludes ambiguous delays and time dominated by work on the server. In particular, 37,136 of the 38,641 uncached millisecond GETs spent most of the round trip in server work and are outside this table. No GET in these later minutes reached the original p99 bin.

| Cache MiB | Op | Side | Count | By order | Repeated | Short RTT gaps | Either | Both endpoints |
|---:|---|---|---:|---:|---:|---:|---:|---:|
| 0 | GET | Before | 747 | 566 | 464 | 693 | 731 | 570 |
| 0 | GET | After | 344 | 213 | 130 | 278 | 294 | 156 |
| 0 | SET | Before | 121 | 95 | 77 | 0 | 95 | 76 |
| 0 | SET | After | 60 | 43 | 25 | 0 | 43 | 21 |
| 512 | GET | Before | 55 | 15 | 7 | 51 | 53 | 41 |
| 512 | GET | After | 34 | 23 | 10 | 34 | 34 | 13 |
| 512 | SET | Before | 20 | 9 | 3 | 0 | 9 | 7 |
| 512 | SET | After | 15 | 5 | 2 | 0 | 5 | 3 |

- **By order** counts requests with at least one forced return. Repeated requires at least two. For a target connection, number its peers in cyclic order starting just after it. Use dispatch and verification marks strictly inside the bounded interval, retaining only one mark at each distinct time. Every step to a lower or equal peer number forces a visit to the target in between. Returning to the same peer also requires another pass.
- **Short RTT gaps** counts individual GETs known to have no gap of 250 µs or more between checks across their full round trip. The original [window counters](../tools/poll_gaps.hpp) identify these when the count of such long gaps is zero, or when the GET is the measured RTT peak and its largest gap is below 250 µs. Every selected interval exceeds 500 µs. It must contain at least two interior check marks in this case, and the first call must complete before the second starts. These counters cover GETs only.
- **Either** is the union. **Both endpoints** additionally requires a different admission on the same connection owner using the [server clock bound](exchange-bounds.md#did-the-same-threads-serve-other-connections). The observations cannot distinguish retrying a write from retrying a read, partial transfers, host networking, transport delays or server socket scheduling.

The [saved evidence](results/gce-socket-returns.jsonl) records the first maximal GET slot in each scheduled second and the peer marks in the order of the [directional bounds](results/exchange-bounds.jsonl). Each mark encodes nanoseconds from the start of the selected interval times 40, plus twice the connection number and one for verification or zero for dispatch. Each row matches the original client digest. The dispatch counts are checked against the prior analysis.

## Check against TLS calls

For each forced visit between marks at times a and b, its start lies in that interval. An upper bound on the longest check gap is the greatest of the distance from dispatch to the first b, each later b minus the preceding a, and the distance from the last a to verification. If there are no forced visits, use the whole round trip.

In [eight recorded Linux controls](arrival-clocks.md), every inferred count was at most the recorded TLS call count excluding the first write and final read. Every recorded maximum gap fit within its upper bound. These checks cover full round trips on a local RAM target. The test deliberately misses visits without peer marks.

Across 1,536,000 requests, the client made 63,941,626 calls between its first write and last read. The order test proved 229,697 of those calls on 70,706 requests. Of 42,123 round trips taking at least 250 µs with all check gaps below 250 µs, the gap bound identified 13,084.

## Keep exact gaps in a new SSD run

[Match the gaps to publication callbacks and inbox transfers](reply-gaps.md#reproduction) when capturing both ends of a rotation trial. The local controls verify the procedure under a common clock and with a 5% rate allowance.

For a traced [two-host maintenance, command, rotation or cache suite](remote-ssd.md), add `--request-gaps NEW_DIRECTORY` to the **client** invocation of `ci/cycle_wire.py`. It applies only to the traced cases. The partial cache suite has no traced cases. Use the rebuilt Linux `latency_scratch` client. The regular client, server and control connection formats stay unchanged.

The optional client recorder uses a fixed-size sealed memory file. After the workers finish, it copies the largest gap and its end for each slot from the existing window samples. It adds no clock calls to the timed loop. After the server acknowledges the normal log, the launcher checks the gap ranges and all ten polling counters per second, then creates a new file without overwriting an earlier one. A complete minute takes 15,360,072 bytes. The header has eight bytes of magic followed by the client log and data SHA-256 digests. Each slot contains two little-endian 64-bit nanosecond values, duration then end relative to the client schedule. No absolute host clock is needed. Retain the matching client report stored on the server.

```sh
python3 -B ci/request_gaps.py "$GAPS/$CASE.bin" "$RUN/$CASE/client"
```

The [integration test](../tests/queue_wire.py) checked all 96,000 requests over mutual TLS against the client summary on a local file fixture. It rejected mismatched reports, invalid intervals, truncation and replacement of an existing capture. These trials add no SSD restart or physical power-loss evidence.

## Three local restart controls

**All three forced restarts passed.** The [full-length fixture](../tests/request_gaps_linux.py) used four owners, 20 persistent mutual TLS sessions, 16,000 commands per second for 60 seconds and 58,000 keys with the original 85/15 mix. Each run accepted all 144,000 durable writes. The test saved the complete client log and gap file before killing the server. It then replayed the client ledger, reopened without initializing and verified all final values and expected expiries. This leaves an interval after the last acknowledgment and does not test a crash during publication. The [saved results](results/docker-request-gaps.jsonl) cover 2,880,000 requests and 174,000 key checks. These are local process losses on file-backed SPDK NVMe/TCP. The storage process survived.

The first run used the container filesystem. The next two used memory-backed files on tmpfs with the same program and schedule. The first target could not sustain the load. After one second 10,223 commands were already outstanding. At the end 481,723 were still waiting or in flight. Its 50-second GET p99 reflects sustained overload, a different pattern from the original seven bursts. Both tmpfs runs finished within the minute, with very different tails. The first two trials shared the host with other test or analysis work. The last ran separately. These fixtures cannot establish the isolated effect of changing one device or quantify the benefit of a runtime change.

| Backing | In 60 s | Drain s | GET p99 ms | RTT p99 ms | Blocked % | Queue % | Data % | Flushes % | Gap cap % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Container file | 478,277 | 50.147 | 50,063.213 | 13.992 | 99.999 | 61.06 | 24.48 | 5.80 | 1.17 |
| tmpfs 1 | 960,000 | 0.000 | 233.308 | 1.548 | 99.713 | 26.64 | 27.96 | 2.53 | 38.13 |
| tmpfs 2 | 960,000 | 0.000 | 11.338 | 0.453 | 99.257 | 22.23 | 27.78 | 2.29 | 37.13 |

GET p99 starts at scheduled arrival. RTT p99 starts at dispatch. The percentages refer to the 8,160 slowest scheduled reads in each trial, breaking ties by earlier slot. Blocked is the fraction of total elapsed time waiting for prior replies. The other percentages divide by **that waiting time**. Concurrent waits add together.

- Queue, data and both flushes are lower bounds for the indicated stages of earlier requests. Queue runs from arrival on the destination owner to the start of service. Data spans submission through callback and includes time before the owner processes a completion. Other costs include handoffs, preparation, overwrite checks, descriptors and reply delivery.
- Gap cap is an upper bound on the share one continuous polling gap per earlier request can cover. For each earlier request, move its largest gap to the very end of its round trip. Later placement can only add waiting reads. Intersect with each read's actual wait, starting at its scheduled time. Sum over prior requests, whose service intervals on that connection are disjoint. This allows many gaps across a queue. It does not bound the combined effect of multiple gaps within one request, or the later queueing that a brief pause could trigger.

**Much of the client gap time overlapped server work.** Measured uses the true position of each earlier exchange's recorded longest gap. The next four columns give lower bounds on that same time before admission, from admission to result readiness, from readiness to send completion and after send completion. All divide by total waiting time. The columns can leave some time unresolved. They describe overlapping clocks and must not be added to the server stages above.

| Backing | Offset range ns | Measured % | Before % | Work % | Reply % | After % |
|---|---:|---:|---:|---:|---:|---:|
| Container file | 5,250 | 1.17 | 0.05 | 0.98 | 0.03 | 0.02 |
| tmpfs 1 | 5,375 | 37.56 | 4.76 | 23.75 | 3.24 | 5.57 |
| tmpfs 2 | 5,292 | 36.43 | 3.03 | 19.63 | 2.64 | 10.83 |

In both tmpfs trials, over half the measured gap time coincided with server work. The client might have checked more often without seeing an earlier response. Prioritize a matched recording of the first delayed commands in a queue over interpreting polling gaps alone.

Both processes in these controls used the same Linux monotonic clock. The client log omits its absolute schedule origin. For each request, client dispatch minus server admission bounds the additive offset from below. Client verification minus server readiness bounds it from above. The [report](../ci/gap_report.py) intersects all 960,000 constraints and uses the earliest feasible placement for the stage lower bounds. To intersect a stage with a fixed client gap it uses the latest feasible start and earliest feasible end, clipping both at the gap. This calculation requires one kernel. The two-host table instead uses [clock-rate bounds](exchange-bounds.md).

To repeat, use the isolated Linux test image with SPDK and the scratch targets built. Run `python3 -B /src/tests/request_gaps_linux.py /out/NEW_RUN` in a fresh container with networking disabled. Use the ordinary writable layer once, then mount a fresh 2 GiB tmpfs at `/tmp` for each repeat. Keep the output directory outside that mount. Pass the three case subdirectories to the report in that order. The report's backing labels follow the argument order.

```sh
python3 -B ci/gap_report.py --results docs/results/docker-request-gaps.jsonl
python3 -B ci/gap_report.py --collect "$FILE_CASE" "$TMPFS_FIRST" "$TMPFS_SECOND" > /tmp/gap-report.jsonl
```

## Reproduce

```sh
python3 -B ci/socket_returns.py
python3 -B tests/socket_returns_results.py
```

With the archived raw inputs, regenerate the evidence and compare the files. Each remote directory contains the case directories with `client` and `requests.bin`. The local directory contains the [arrival recordings](arrival-clocks.md).

```sh
python3 -B ci/socket_returns.py --collect "$MAINT" "$COMMANDS" "$ROTATION" "$CACHE" > /tmp/remote-returns.jsonl
cmp /tmp/remote-returns.jsonl docs/results/gce-socket-returns.jsonl
python3 -B ci/socket_returns.py --replay "$ARRIVALS" > /tmp/local-returns.jsonl
cmp /tmp/local-returns.jsonl docs/results/docker-socket-returns.jsonl
```
