# Bounding requests by storage owner

**The smaller window reduced GET p99, but the workload still fell far behind.** With 500 mutual TLS connections, limiting each storage owner to 16 outstanding requests lowered scheduled GET p99 from 57.11 to 40.06 seconds in the first pair and from 66.77 to 41.47 seconds in the reverse pair. GET round-trip p99 fell from 933 and 1,353 ms to 90 and 108 ms. Both windows avoided the inbox refusal seen without a limit. Neither approached 250 µs. The client defaults stay unchanged. This benchmark used the native multicore server. The [single-shard Seastar comparison](desktop-path.md) evaluates a different runtime.

The [follow-up](inbox.md) matched client dispatch to server service through four more refusals. At admission each affected owner had 257 unverified exchanges requiring forwarding, including the request it refused.

## Why test 500 connections?

The [100-billion-ID schedule](live-churn.md#checking-each-owner) needs 3,429,800 requests/s to write one data span per owner in 72 hours with 64 owners and these 8 KiB values. At that rate, 60 serial connections allow 17.49 µs of average service time per request if evenly loaded. With 500 connections the budget rises to 145.78 µs. The calculation divides the connection count by the rate. It gives a concurrency bound. It says nothing about attainable throughput, tail latency or available storage.

The native server accepts up to 512 clients. The live driver can use 20 through 500 connections in multiples of 20, leaving space for control traffic. Every connection still has one request in flight at most. The workload assigns each original lane's keys across the connections by [permutation position](turnover.md#preserving-write-order), after wrapping the position to the lane width. That keeps every GET, overwrite and expiry for a key on the same serial stream. Polling workers share histograms across their own connections. Each socket keeps independent acknowledgment counts, a previous-reply timestamp, a bounded sample queue and TTL history.

## The interrupted runs

The first 500-connection trial stopped with [unexpected reply bytes](results/wide-live/unexpected-error.txt) on a GET. The [server snapshot](results/wide-live/unexpected-failure.jsonl) counted two rejected commands and no storage refusals. The [partial log](results/wide-live/unexpected.txt) has no valid interruption record. The exact response and the post-restart values from that attempt are unknown.

After adding exact recognition of refused requests, the [next trial](results/wide-live/busy.txt) stopped on [GET 89,225](results/wide-live/busy-error.txt). The server replied `-BUSY reactor inbox full` for ID 99,999,989,365 on owner 3. Its [snapshot](results/wide-live/busy-failure.jsonl) recorded one rejection and no storage refusals. The [inbox](../src/reactor_group.hpp) counts queued and in-flight forwarded work against a limit of 256 per owner. Five hundred serial connections can exceed it when requests concentrate on one owner. These new tests used different hardware and request counts from the [47 ms SSD observation](remote-ssd.md#what-caused-the-47-ms-tail). They do not establish the origin of that earlier backlog.

After process loss, the [cold check](results/wide-live/busy.json) matched all 16,000 IDs, including 745 absences. The client had verified 81,359 replies including 12,115 durable SETs. Of 499 unresolved commands, 256 were SETs. Thirty recovered values matched the attempt, and 226 matched the prior state. None of those 256 replies counted as acknowledged. The rejected GET was excluded from both confirmed and unresolved commands.

The [live client](../tools/latency_connection.hpp) stops on a complete `-BUSY reactor inbox full`, `-BUSY shard queue full` or SET `-OOM storage capacity reached` reply. The interrupted record marks those refusals as 1, 2 or 3 respectively. It never treats a refused SET as a possible new value. It seals the log only when it can reconstruct a verified prefix. Unknown bytes fail the run. No request is retried. See [verify-cut](live-interruption.md) for the procedure. The [tests](../tests/live_versions.py) replay all 500 connection histories from the recorded schedule and cross-check the client, owner and recovery counts.

### Which owner had the outstanding work?

**Owner 3 accounted for 343 of the 499 unresolved requests (68.7%).** It held 4,063 of 16,000 initial keys (25.4%). The distribution of outstanding work at shutdown was much less even than the distribution of stored keys. The rejected GET also targeted owner 3.

| Storage owner | Unresolved GETs | Unresolved SETs | Refusals | SETs matching prior state | SETs matching attempt |
|---:|---:|---:|---:|---:|---:|
| 0 | 2 | 2 | 0 | 0 | 2 |
| 1 | 3 | 0 | 0 | 0 | 0 |
| 2 | 76 | 73 | 0 | 58 | 15 |
| 3 | 162 | 181 | 1 | 168 | 13 |
| Total | 243 | 256 | 1 | 226 | 30 |

We reconstructed the first three columns from the [socket records](results/wide-live/busy.txt) and checked the SETs against the [recovery scan](results/wide-live/busy.json). The [forward replay](../tests/live_versions.py) walks the original 160,000 slots and checks all 500 stopping points. New [interruption reports](live-interruption.md#what-the-check-proves) include the split directly.

Each socket records where its worker stopped. A request can still be in the client, on the wire, in local or forwarded service, or waiting for reply verification. These counts therefore measure unverified work across the entire path. The server's 256-entry limit applies only to its forwarding inbox. The later INFO sample saw 235 requests in flight on owner 3. The records do not show which operation first slowed that owner.

## Limiting outstanding work

Add `--owner-window N` to the [mixed live run](live-churn.md#run-on-a-dedicated-test-database) to limit unverified requests per storage owner in one client process. Choose 1 through the smaller of 256 and the socket count. Keep the original verification command. The default leaves admission to the server. The option is independent of server configuration and does not change the server's queue sizes or durability. Combining multiple clients adds their limits together.

The [client](../tools/owner_window.hpp) assigns a ticket when a request first becomes eligible on a prepared, free socket. For a window of N, ticket T can start once at least T − N completions have returned capacity, using one-based tickets. The first N tickets can start immediately. Requests with permission may complete out of order across sockets. A delayed worker reuses its ticket. It never waits inside the admission check and can continue polling unrelated sockets. Each verified reply returns one slot. The schedule stays fixed, so delay before admission counts against dispatch and end-to-end latency.

The `OWNER_WINDOW` record reports commands, SETs, peak outstanding requests, the number deferred at least once and accumulated admission delay in nanoseconds by owner. Admission delay starts with the first unsuccessful check and ends when the check succeeds. It excludes time waiting for a preceding reply or for a payload. The [stream checker](../tools/stream_check.py) verifies the bounds and reconciles totals. On recovery the independent scan also compares every owner's SET count to its reconstructed key history. The option requires mixed traffic without a read-only interval, owner-directed sockets or send priority. For per-request timings use the [split socket recorder](inbox.md#reproduction).

[Partitioning the sockets by owner](owner-lanes.md) is a separate optional experiment. Use `--owner-lanes` alongside `--owner-window N` and a socket count divisible by 20 times the number of owners. It preserves the limit across workers and retains serial order for every key.

## Same schedule in both orders

The [four-controller test](../ci/live_churn_trial.py) uses fresh files behind SPDK NVMe/TCP on one Linux ARM64 Docker guest. The server has four owners, a 75% cleanup trigger, durable acknowledgment and no value cache. Two polling workers drive 20, 60 or 500 TLS connections. All trials use the last 16,000 IDs below 100 billion. Each run uses its own generated values and the same key, version and expiry schedule. The client verifies initial values, then schedules 16,000 commands/s for ten seconds. That gives 136,000 GETs and 24,000 SETs with 8 KiB values. A subset of the writes expires after 100 ms. Each socket holds at most one request outstanding, with no retries or pipelining.

We kill and restart the server and target, reopen the same files at a 95% cleanup trigger and compare every ID and deadline against the journal. This is a process-loss check on a small working set. A test of 100 billion live values, physical power loss and an independent client is still required.

The table shows totals at the deadline and additional seconds to drain. GET p99 starts at scheduled arrival. RTT p99 starts at dispatch. Both end at the verified reply. The cap, peak and deferred count describe the client-side window. Peak is the highest concurrency on a single owner. Client memory is peak process RSS sampled in the stream. The links lead to the client transcript and the separate recovery report.

| Run | Sockets | Cap | Completed by 10 s | SETs by 10 s | Drain s | GET p99 s | GET RTT p99 ms | Deferred | Peak per owner | Client MiB |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| [1](results/wide-live/1-20.txt) | 20 | – | 15,754 | [2,357](results/wide-live/1-20.json) | 35.58 | 34.964 | 30.15 | – | – | 34.6 |
| [2](results/wide-live/2-60.txt) | 60 | – | 20,813 | [3,112](results/wide-live/2-60.json) | 58.24 | 58.049 | 253.49 | – | – | 63.2 |
| [3](results/wide-live/3-128.txt) | 500 | 128 | 25,480 | [3,799](results/wide-live/3-128.json) | 57.00 | 57.110 | 933.23 | 65,401 | 128 | 373.8 |
| [4](results/wide-live/4-16.txt) | 500 | 16 | 28,294 | [4,268](results/wide-live/4-16.json) | 39.94 | 40.064 | 89.65 | 112,819 | 16 | 372.2 |
| [5](results/wide-live/5-16.txt) | 500 | 16 | 15,267 | [2,296](results/wide-live/5-16.json) | 41.36 | 41.473 | 107.87 | 111,560 | 16 | 372.2 |
| [6](results/wide-live/6-128.txt) | 500 | 128 | 21,575 | [3,209](results/wide-live/6-128.json) | 66.73 | 66.773 | 1352.66 | 61,115 | 128 | 375.5 |
| [7](results/wide-live/7-60.txt) | 60 | – | 31,748 | [4,753](results/wide-live/7-60.json) | 79.06 | 77.444 | 322.96 | – | – | 63.4 |
| [8](results/wide-live/8-20.txt) | 20 | – | 24,777 | [3,712](results/wide-live/8-20.json) | 45.58 | 44.896 | 40.11 | – | – | 34.6 |

The eight trials accepted all 192,000 durable writes and passed all 128,000 key checks on reopen. Each finished with 999 expiries and 15,001 persistent records. Each run reached one log span of foreground SETs on every owner only after draining. Across the eight trials, 27,506 SETs were acknowledged within the scheduled ten seconds. The late count was 1,087,975 of 1,088,000 GETs. Every one of the 80 scheduled seconds missed the target.

The cap of 16 gave shorter round trips and lower scheduled p99 than 128 in both orders. It also deferred over 111,000 commands in each trial. By the deadline it finished more work in the first pair and less in the reverse pair. The 20-connection control beat both 500-connection settings on round-trip p99. End-to-end results varied considerably. These short, heavily overloaded runs show how to bound pressure and account for unserved work. They cannot select a production limit.

## Earlier controls

Before repeating the full series on one build, the [20-socket control](results/wide-live/pilot-20.txt) and [60-socket control](results/wide-live/pilot-60.txt) finished 57,838 and 53,067 commands by ten seconds. The [first capped run](results/wide-live/pilot-128.txt) finished 40,835 by then. All three drained and matched the expected final state on [20](results/wide-live/pilot-20.json), [60](results/wide-live/pilot-60.json) and [500 sockets](results/wide-live/pilot-128.json). The client gained refusal handling and the optional window between the controls and the capped run. We excluded these three from the fixed-build comparison.

## Reproduction

Use the [allocator image](allocator.md#reproduce) with at least 12 Linux guest CPUs. The temporary controller images and certificates stay in the container. Run from the repository root with a fresh output directory. No host devices or network access are needed.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j2 --target towerd latency route_counts
    for trial in 1-20 2-60 3-128 4-16 5-16 6-128 7-60 8-20; do
        n=${trial#*-}
        case $n in
            16|128) args=(--sockets 500 --owner-window "$n") ;;
            *) args=(--sockets "$n") ;;
        esac
        python3 -B /src/ci/live_churn_trial.py /out/"$trial" --count 16000 \
            --rate 16000 --seconds 10 --reopen-pct 95 "${args[@]}"
    done'
python3 -B ci/owner_window_report.py --trials "$out"
```

Run `python3 -B ci/owner_window_report.py` without arguments to reproduce the archived table. The [model and schedule tests](../tests/live_versions.py) also check the 100-billion-ID arithmetic over 72 hours and replay each short workload in request order, independently of the inverse schedule. The [C++ tests](../tests/churn.cpp) check fragmented refusals, permit accounting across six threads, out-of-order completions, wraparound and independent owners. The [TLS test](../tests/native_tls.py) covers normal and interrupted runs beyond the old connection limit.
