# Reusing the reply object across storage owners

**Keep `--reply-slots` opt-in.** A connection can avoid about three C++ allocations per forwarded GET. Even with every command forwarded, both faster runs missed the 250 µs scheduled GET p99 target by several seconds on the overloaded VM.

[Eight one-minute trials on separate VMs with virtual NVMe](remote-reply-slots.md) tested the same option with mutual TLS, normal socket assignment and enough throughput to drain within 0.8 ms of the scheduled end. GET p99 rose in three of four matched pairs. All eight passed cold restart checks.

## What changes

A [native multi-reactor server](server.md#multicore-file-reactors) runs at most one command at a time per connection. Usually a forwarded command creates a promise and a future. The storage owner puts the reply target on a list so outstanding work has a stable address. With `--reactor --shards 4 --reply-slots` the same connection can instead use one [reply slot](../src/reactor_group.hpp) for many commands, even when consecutive keys belong to different owners.

1. The socket owner allocates the slot on the first forwarding attempt. The destination checks its 256-command limit before taking the slot or an optional spare buffer. A refused command can return BUSY without changing slot ownership.
2. The destination inbox lock transfers access to the target. The queued command holds its own reference. The [storage owner](../src/server.cpp) moves that reference into a vector reserved at startup. Compacting the vector moves pointers and preserves target addresses.
3. After the command finishes, including both flushes for a successful durable write, the owner publishes the ready state with release ordering. It stops touching the target and wakes the socket owner. The socket owner uses an acquire load, appends the reply after any older unsent bytes and returns the slot to idle.
4. Closing a connection drops its reference. An outstanding command retains the slot through completion. A new connection using the same descriptor gets a separate slot. Accepted writes can still complete.

The server reports `reply_slots` and, when enabled, counts allocations by socket owner in `reactor_I_reply_slots`. The count includes disconnected clients. Storage, the log format, admission limits and the number of commands executing per connection stay the same. [Lending an empty reply buffer](allocator.md) and [sending before polling](socket-replies.md) are separate experiments. Both stayed off for the measurements. Seastar remains a single-shard comparison with its own event loop.

## Allocation counts

The [driver](../ci/slot_trial.py) used one authenticated connection to rotate across the other three storage owners. Each row covers 1,536 misses and 1,536 hits measured separately in pipelines of 12, after one warmup batch for each. Keys were 256 bytes and values were 8 KiB. Every reply was checked in order. The [diagnostic build](../tools/alloc_meter.cpp) counts process-wide C++ allocation calls and requested bytes between INFO snapshots. This includes reporting overhead. Only one slot was allocated per experimental connection.

| Path | Miss calls | Hit calls | Miss bytes | Hit bytes | 8 KiB replies freed on another thread |
|---|---:|---:|---:|---:|---:|
| promise | 13,411 | 11,875 | 1,184,464 | 13,679,856 | 1,536 |
| slot | 8,815 | 7,279 | 877,749 | 13,373,140 | 1,536 |
| slot | 8,815 | 7,279 | 877,748 | 13,373,140 | 1,536 |
| promise | 13,411 | 11,875 | 1,184,464 | 13,679,856 | 1,536 |

For each set of 1,536 GETs the difference was 4,596 calls, or 2.99 calls per GET. Requested bytes fell by about 200 per request. A full-size reply still needed a buffer that another thread freed. The meter recognizes the 8,202-byte allocation for an 8 KiB value and RESP framing in this build.

## Scheduled latency and recovery

Each six-second trial used a new 64 MiB RAM-backed SPDK NVMe/TCP target and the regular release server in a shared Linux ARM64 VM. The target, four pinned storage owners and two client workers shared the machine. The client used authenticated loopback TCP without TLS. It preloaded 7,820 keys on eight connections, then ran an open-loop 85/15 schedule with mixed sizes through 256-byte keys and 8 KiB values. Selected writes had a 100 ms expiry. The circular log used packed relocation and started cleaning at 93%.

At 4,000/s each of the 20 serial request streams used one socket. At 16,000/s each stream used four sockets and selected the [next owner](owner-sockets.md) for each request. This forces every request through the inbox. Only one command per stream could be in flight. Compare the two reply paths within a rate. Both socket placement and offered load change between rates. Each series starts and ends with promises. The slot totals include the eight preload connections.

GET and SET p99 start at scheduled arrival and end at verified reply. GET RTT starts at dispatch. A late GET took at least 250 µs from its scheduled time. In window counts all completed commands by the end of the six seconds. The client drains outstanding requests before exiting.

| Rate/s | Path | Slots | GET p99 ms | GET RTT p99 ms | SET p99 ms | Late GETs | In window |
|---:|---|---:|---:|---:|---:|---:|---:|
| 4,000 | promise | 0 | 1,186.988 | 59.310 | 1,189.085 | 20,186 | 22,099 |
| 4,000 | slot | 28 | 514.851 | 43.516 | 517.472 | 19,716 | 21,957 |
| 4,000 | slot | 28 | 151.519 | 43.057 | 154.665 | 18,982 | 23,999 |
| 4,000 | promise | 0 | 484.966 | 50.397 | 486.539 | 19,590 | 23,979 |
| 16,000 | promise | 0 | 7,130.317 | 27.656 | 7,130.317 | 81,600 | 48,951 |
| 16,000 | slot | 88 | 5,544.870 | 27.623 | 5,544.870 | 81,599 | 27,762 |
| 16,000 | slot | 88 | 4,240.441 | 22.249 | 4,236.247 | 81,549 | 70,785 |
| 16,000 | promise | 0 | 8,078.230 | 36.897 | 8,078.230 | 81,600 | 42,347 |

Scheduled GET p99 fell in all four adjacent pairs, by 57% and 69% at 4,000/s and by 22% and 48% at 16,000/s. All 48 one-second windows missed the deadline. At 4,000/s the promise runs had 39,776 late reads out of 40,800. The slot runs had 38,698. Over 99.5% of cumulative GET dispatch delay in each of these runs came from waiting for earlier replies. The two controls at this rate differed by more than a factor of two. Two short pairs per rate on a shared machine cannot establish the size of an effect.

At 16,000/s, 326,348 of 326,400 GETs were late. In every run more than 99.99% of cumulative GET dispatch delay came from waiting for the preceding reply on the same stream. This fraction applies to the delay before sending. It excludes the request's own round trip. Even the faster run in the first pair finished fewer commands within six seconds than its control. These results give no reliable basis for predicting performance on a separate client and physical SSD.

All eight [timed runs](results/docker-reply-slots.jsonl) completed 480,000 operations including 72,000 durable SETs with zero refusals. After each run the driver killed the server and reopened the log with promises. It checked the last scheduled version of every key, PTTL and the exact surviving population. All 62,560 checks passed. Each 4,000/s run retained 7,649 keys and expired 171. Each 16,000/s run retained 7,397 and expired 423. The RAM target stayed powered. This covers process loss only. The timed workload used only GET and SET and ran before the PING correction below.

### Pilot

A [separate pilot](results/docker-reply-slots-pilot.jsonl) completed the allocation runs and the 4,000/s series with 31,280 successful recovery checks. Scheduled GET p99 in run order was 235.405, 181.142, 123.339 and 965.738 ms. The shell driver was edited while running and reported a parse error after writing the eighth result. The tables above use a clean repeat with the completed driver.

## Safety checks and reproduction

The [unit test](../tests/reply_slots.cpp) exercises refusal, an unfinished reply, overlapping posts, double publication, disconnection and immediate reuse across two destinations. Ten runs with ThreadSanitizer covered 100,000 handoffs. [File-backed sockets](../tests/reactor_group.py) exercise periodic writes, contention, disconnects and restarts. [Native TLS tests](../tests/native_tls.py) include a slow reader and a pipeline of 768 full-size replies with early sends. [Delayed SPDK reads](../tests/reply_loans.py) cover disconnects with a borrowed buffer and restart with the options off. An initial check relied on catching an outstanding read during a 50 ms delay. One repeat saw the buffer transfer and missed the outstanding read. The test now stops the private RAM target before sending the request. It observes the socket owner because the storage owner can block on outstanding reads during maintenance. The test requires the old socket to disappear and the control client to receive PONG with the old read still outstanding. Only then does the target resume and a new client connect.

### A stalled shard and PING

The paused target exposed a separate issue. With the control connection on the socket owner, INFO showed that the abandoned request was still outstanding after disconnect. The next PING timed out after 12 seconds. A bare PING used to go to shard zero, and PING with an echo message selected the shard by hashing the message. A stopped controller could therefore block an otherwise responsive socket through an unrelated reactor.

Native reactor groups now answer a valid PING locally after authentication. [Socket tests](../tests/reactor_group.py) require an authentication error before login, exact binary echo afterwards and zero forwarded commands or slot allocations. Probing a stored value on each shard is still necessary to check storage health. The paused-target test uses ordinary maintenance. The timed comparisons use work budgets. This observation does not establish the cause of the [47 ms SSD incident](remote-ssd.md#what-caused-the-47-ms-tail).

### Reproduce

To repeat the thread check with a compiler that supports ThreadSanitizer, run the following from the repository root.

```sh
set -eu
mkdir -p build
c++ -std=c++23 -pthread -fsanitize=thread -g -O1 -Isrc tests/reply_slots.cpp -o build/reply_slots_tsan
for i in 1 2 3 4 5 6 7 8 9 10
do
    build/reply_slots_tsan
done
```

Use the [allocator image](allocator.md#reproduce) with twelve guest CPUs and a fresh output directory. The trials use only disposable memory for the storage targets.

```sh
set -eu
out=$(mktemp -d)
for suite in reply-slots-next reply-slots reply-loans
do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
        towerdb-allocator bash /src/ci/stall.sh "$suite"
done
python3 -B ci/slot_report.py --collect "$out" > "$out/slots.jsonl"
python3 -B ci/slot_report.py --results "$out/slots.jsonl"
python3 -B tests/slot_results.py
```

The [report](../ci/slot_report.py) checks the raw streams on collection, reconstructs the final versions and expiry counts, and checks forwarding totals against the schedule. The [regression test](../tests/slot_results.py) regenerates both tables and rejects inconsistent evidence.
