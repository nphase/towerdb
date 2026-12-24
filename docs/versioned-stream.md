# Full-width traffic beyond four million requests

**GET p99 reached 274.9 µs over 270 seconds.** The 250 µs deadline allowed 36,722 late reads. We observed 37,828, or 1,106 too many. All 647,740 scheduled durable SETs succeeded and every key matched on a cold restart. This is one local trial of a longer client schedule. The production latency and endurance goals remain open.

## One continuous run

The [native four-owner setup](versioned-priority.md) used SPDK with RAM-backed NVMe/TCP targets, 16 mutual TLS connections, two polling workers and 16,000 scheduled commands per second. The client and server shared one Linux guest. The workload assigned 90% of traffic to 512 of 8,192 keys. Live extents occupied 96 MiB and the protected cache held 16 MiB. Independent reads during maintenance were enabled and write priority was off. The client scheduled 4,320,000 operations with no pause between windows.

| GETs | SETs | GET p99 µs | GET p99.9 µs | SET p99 µs | Late GETs | Late after subtraction | Missed seconds | Longest streak | Final backlog | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3,672,260 | 647,740 | 274.9 | 114294.8 | 909.3 | 37,828 | 16,689 | 20 | 4 | 1 | 0.045 |

The first four minutes together had 29,214 late reads among 3,264,061 GETs, inside budget. The last 30 seconds pushed the full run over. In second 245 alone, 7,638 of 13,533 reads missed. That second's GET p99 reached 139.7 ms, yet its backlog at the end of the second was zero. A periodic sample of queue depth can miss a whole burst.

| Seconds | GETs | Allowance | Late | Late after subtraction | Missed seconds | Peak boundary backlog | Client peak KiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1–60 | 815,808 | 8,158 | 10,080 | 4,776 | 6 | 4 | 35,764 |
| 61–120 | 815,944 | 8,159 | 9,218 | 3,516 | 3 | 3 | 35,764 |
| 121–180 | 816,153 | 8,161 | 4,567 | 2,147 | 3 | 151 | 35,764 |
| 181–240 | 816,156 | 8,161 | 5,349 | 2,750 | 5 | 5 | 35,764 |
| 241–270 | 408,199 | 4,081 | 8,614 | 3,500 | 3 | 16 | 35,764 |

Allowance is the maximum number of late GETs in each interval. Each interval uses counts for all its arrivals. The full-run percentile comes from the combined histogram. Peak boundary backlog is the most commands still awaiting completion at a one-second boundary.

## What made the difference?

The previous command on the same socket was still outstanding for 29,916 GETs. In 24,617 cases it was a GET and in 5,299 it was a SET. Those waits accounted for 1,568.47 of 1,572.63 cumulative seconds before the first send attempt. Concurrent waits add together.

| Late GETs | On time after removing prior wait | Reply alone ≥250 µs | Still late with reply <250 µs |
|---|---:|---:|---:|
| 37,828 | 21,139 | 13,726 | 2,963 |

Removing just that wait from each GET left 16,689 late reads and reduced the diagnostic p99 to 122.0 µs. Of those remaining late reads, 13,726 took at least 250 µs **from first send attempt through verified reply**. The other 2,963 needed some time before sending to miss. The first interval includes socket, server and client work. It cannot identify a slow device on its own.

A smaller share of arrivals experienced very long delays. GET p99.9 was 114.3 ms and the maximum was 258.2 ms. The [original 47 ms virtual SSD result](remote-ssd.md) used a different workload and host arrangement. This run shows how serialized connections can amplify a pause. To find where the pause starts, retain bounded samples of the first slow command and align them by request identity with owner readiness, send and verification events.

## A burst every 60 seconds

Only five of 270 scheduled seconds contained a GET at or above 47,185,920 ns. They were exactly 60 seconds apart. Those seconds contained **27,661 of the 37,828 late GETs (73.1%)** at the 250 µs deadline. We counted all of them in the result.

| Second | Late | Late after subtraction | Minimum GETs waiting ≥47.186 ms | Dispatch p99 ms | Reply p99 ms | Maximum GET ms | End backlog |
|---|---:|---:|---:|---:|---:|---:|---:|
| 5 | 6,667 | 2,552 | 82 | 57.868 | 3.420 | 86.633 | 3 |
| 65 | 7,069 | 2,134 | 2,037 | 241.697 | 4.514 | 258.199 | 1 |
| 125 | 3,588 | 1,434 | 133 | 120.848 | 0.894 | 131.521 | 1 |
| 185 | 2,699 | 1,310 | 128 | 74.056 | 1.503 | 85.532 | 0 |
| 245 | 7,638 | 2,716 | 936 | 139.198 | 3.269 | 163.061 | 0 |

At least 3,316 GETs spent 47.186 ms waiting for the preceding reply before they could start. This is a lower bound from the [rank and time calculation](protect-cache.md) applied independently to each second. With no per-second count of positive waits, the [calculation](../ci/protect_report.py) allows every GET in that second to have waited. It caps the largest possible contributions using the maximum, p99.9, dispatch p99 and exact number of late reads. Each earlier reply wait is bounded by its GET's dispatch and total time.

Earlier [clock-only controls](phase-controls.md) also measured recurring pauses on this VM. This log records time relative to the start of the workload. It cannot identify a shared wall-clock phase or prove that a VM pause caused any particular delay. Start a repeat at a different wall-clock offset and sample an independent CPU alongside the workers. The [original SSD minute](ssd-staging.md) had seven bursts inside one minute and needs separate evidence.

**Follow-up.** A [shifted start with an independent CPU](versioned-pulse.md) caught simultaneous gaps in all five predicted wall-clock intervals. The five original workload seconds all stayed below 47.186 ms. The repeat still had substantial delays outside the predictions.

## Space and restart

| Client peak KiB | Peak records per socket | Changed keys | GETs after update | Target MiB written | Cleaner commits | Relocated pages | Flushes | Cold checks |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 35,764 | 144 | 8,192 | 3,625,743 | 35224.44 | 641,161 | 5,756,577 | 2,586,166 | 8,192 |

The [harness](../ci/protect_group.py) waited for cleaning to settle, killed the writer with SIGKILL, restarted the target with the same RAM files and reopened the store with caching disabled. A per-owner MGET scan and an independent GET and PTTL scan both matched. DBSIZE was exactly 8,192. Reopening and verifying wrote zero bytes on every target. Flush counts cover two barriers per publication, including preload and cleanup. This measures process loss. Physical power interruption and 72 hours of NAND wear still require a hardware run.

## Native and Seastar recovery

A [second fixture](../ci/protect_trial.py) tested both directions of a runtime change. Each writer served a single shard over authenticated loopback with no TLS for 12 seconds. The same version stream targeted 2,048 keys with 90% of traffic going to 128 keys. It used a 4 MiB protected cache, 16 connections and the same 16,000 commands per second. The writer settled and was killed without an extra marker write. The other runtime opened the same ring with caching disabled.

| Writer | Reader | GETs | SETs | Ring wraps | Flushes | Generation | Cold checks | Recovery bytes written |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | Seastar | 163,122 | 28,878 | 42 | 114,300 | 57,151 | 2,048 | 0 |
| Seastar | Native | 163,122 | 28,878 | 42 | 114,072 | 57,037 | 2,048 | 0 |

Both writers accepted every SET and generated the same final version map. Each updated 1,588 keys. Each reader verified all 2,048 values including the 460 unchanged preloads, their persistence and exact population. The recovered generation matched its writer. [Both logs](results/versioned-soak) are short compatibility checks. The isolated container used Seastar's timer fallback and lacked real-time timer scheduling. A single pair with one owner cannot establish the faster multicore runtime.

## What the streaming client retains

For 128-byte, 512-byte and 8 KiB values on the same schedule, use the [variable-width client](packed-capacity.md#reproduce). It preloads the full population with MSETNX and reports a separate GET histogram and exact late count for each value size.

Use `--versioned-capacity --windows-stream --poll-workers N` for skewed or uniform 85/15 traffic with 256-byte keys and 8 KiB values. The [client](../tools/latency.cpp) preloads version zero, gives each connection its own keys and updates the expected version only after a successful SET. Each GET compares all 8,192 bytes with the expected value. A slot number and key identifier repeat throughout the payload. Changing the number of polling workers leaves the connection schedule intact.

The ordinary `--windows` mode stores every scheduled operation for later analysis and stops at 4,194,304 operations or 3,600 seconds. The streaming mode uses a fixed [16,384-entry queue](../tools/sample_queue.hpp) per socket, one 64-bit version per key, histograms and an eight-byte completion counter per scheduled second. It supports up to 64 sockets, 4,194,304 keys and seven days. Use a multiple of the socket count for both the total and the hot key range. A worker stops the run on queue overflow. A slow reporter cannot silently drop a request or delay the schedule by asking the worker to wait for space.

For example, the client-side completion counters for 72 hours use 2,073,600 bytes. The version map for 4,194,304 keys uses 32 MiB. Budget separately for socket queues, TLS buffers, histograms, the output file and both hosts. This tool repeatedly updates a bounded working set. For 100 billion live records, use the [range loader and journal](live-capacity.md) and [timed range traffic](live-churn.md). The much larger population requires a separate capacity demonstration.

## How to check a run

Each WINDOW row covers a second of scheduled arrivals, including operations completing after the cutoff. The client reports unfinished commands, the exact number of GETs reaching 250 µs and the subset still late after removing only the wait for the preceding reply on that connection. UNBLOCKED summarizes those residual durations. It retains preparation, dispatch after the socket is free and the time through verification. This subtraction cannot predict the effect of changing execution order. The service percentile always uses full scheduled latency.

After draining, the client writes one ACKS row per group of up to 256 consecutive key IDs. Each row starts with its first ID, followed by the last acknowledged one-based SET slot for each key, or zero for the preload. The [stream checker](../tools/stream_check.py) independently replays the per-connection random choices. It checks every window's operation mix, hot and cold reads, overwritten keys, observed versions and dispatch totals. It validates all ledger rows and rejects refusals, missing or malformed data and inconsistent final counts. It keeps one 64-bit expected version per key. Replay time grows with the number of operations.

The log is a final-state record for completed runs. Losing the client before it emits the ledger leaves the run incomplete. Use an [independent acknowledgment witness](operations.md#independent-acknowledgment-ledger) for interruption during writes.

New `UNBLOCKED` rows [split the remaining delays](commit-timing.md#which-gets-still-missed) at the client's first send attempt. `dispatch_only`, `rtt_only` and `both` count GETs for which the named intervals reached 250 µs. `combined` counts GETs reaching the threshold only in the sum. `dispatch_ns` and `rtt_ns` sum those intervals over all four late groups. The checker accepts earlier logs with none of these fields and rejects a partial breakdown.

### Running against a dedicated server

Use a fresh, isolated database with durable acknowledgments and a separate client with mutual TLS. This workload preloads and overwrites data. Choose a duration that fits the storage endurance budget. Keep the log on the client and require a zero exit status. Here HOST names the server certificate and CERTS holds the client key and certificates. Supply TOWER_PASSWORD through the environment.

```sh
set -eu
out=$(mktemp -d)
./build/latency --versioned-capacity --windows-stream --poll-workers 2 \
  --tls "$HOST" "$CERTS/server-ca.crt" "$CERTS/client.crt" "$CERTS/client.key" \
  6502 16 16000 270 8192 8192 512 90 > "$out/client"
python3 -B tools/stream_check.py --deadlines --timing --wait-bounds "$out/client"
```

Check `deadlines.meets_get_p99` separately. A consistent run can miss the latency target. Stop all writers, restart the server with the same geometry and verify the recovered values with this command. It scans GET and PTTL in batches of up to 16 keys. Every value must match and be persistent. With the exact population check, DBSIZE must also match the number of keys.

```sh
python3 -B tools/powercheck.py verify-stream "$out/client" "$HOST" 6502 "$CERTS" --exact-population
```

### Repeating the local storage test

Follow the [priority experiment build](versioned-priority.md#reproduce) through the build step. Run the following commands with the same private output directory.

```sh
docker run --rm --init --network none --shm-size=2g \
  -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
  -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
  towerdb-allocator python3 -B /src/ci/versioned_queue.py /out/stream --stream
python3 -B ci/versioned_soak_report.py "$out/stream/protect-stream-1"
```

The [archive](results/versioned-soak/protect-stream-1) retains the client log, per-owner counts, controller totals, build hashes and recovery report. Run `python3 -B tests/versioned_soak.py` to check the tables. The [loopback regression](../tests/version_stream.py) covers 16 and 40 sockets, uniform and skewed traffic, a partial final ledger chunk, uneven second boundaries, process loss and corrupted logs or recovered values.

For both directions of the single-owner restart, include `towerd_seastar` among the build targets and run these commands. The harness uses temporary files in the isolated container and refuses external interfaces.

```sh
docker run --rm --init --network none --shm-size=2g \
  -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
  -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
  -e PYTHONPATH=/src/ci:/src/tests:/src/tools \
  towerdb-allocator python3 -B /src/ci/protect_trial.py /out/cross --versioned
python3 -B ci/versioned_soak_report.py --cross "$out/cross"
```
