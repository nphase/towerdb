# Parallel verification of grouped overwrites

**Keep `--group-probes` off by default.** The option reused 627 of 631 follower reads. It lowered GET p99 in one pair and raised it in the other. All four completed runs missed 250 µs and accepted every write. One earlier attempt failed the premature-expiry check. The cause remains open.

A [later comparison on four file-backed controllers](followers.md) tests this path with 480 encrypted connections, including a separate option for unchecked followers. It measures group preparation independently of scheduled latency.

## Workload and checks

The [reactor option](probes.md#parallel-checks-for-queued-overwrites) gives otherwise synchronous SET followers a chance to verify the old record while the leader's read is outstanding. Both configurations use `--async-probes` and allow up to eight plain SETs to share one publication. Only the parallel rows add `--group-probes`. There is no waiting period to collect a larger group. Holding a DMA slot for a follower can reduce foreground GET concurrency. A group can also wait for a slower follower.

Each [run](../ci/group_probe_trial.py) used a fresh 64 MiB SPDK RAM target on CPU 1 in an isolated Linux ARM64 VM. Four native owners on CPUs 2, 4, 6 and 8 served mutual TLS and AUTH. Two polling client workers on CPUs 10 and 11 issued 16,000 commands per second for 60 seconds over 20 persistent connections. The 7,820 mixed-width records use keys through 256 bytes and values through 8 KiB. Each schedule has 816,000 GETs and 144,000 SETs, including writes with a 100 ms lifetime. The circular log used packed reclamation at 93% with asynchronous expiry. Each successful trial killed the server, reopened the RAM namespaces and verified every final version or expected absence.

## Interrupted comparison

The [initial attempt](results/docker-group-probes-interrupted.json) completed the serial control at 163.84 ms GET p99. Its first parallel run aborted. The client reported `lane=12 seq=43373 GET premature expiry`. The [ledger replay](../tests/group_probe_results.py) identifies key 3,351. The last scheduled SET for that key had a 100 ms TTL. The GET was due 96.25 ms later. This is the scheduled separation. The original log lacks actual send and completion times. It cannot establish the cause. The driver stopped before checking the recovered population for that run. Keep both records outside the completed paired comparison.

The [reactor test](../tests/reactor.cpp) uses the same binary key, value width and TTL with a group followed by a timed SET. At 96 ms on the steady clock, a 96 or 99 ms wall-clock advance leaves the value readable. A 100 or 101 ms advance expires it. Both configurations give the same result after restart. These controlled cases test the expiry boundary. They do not reconstruct the complete interrupted schedule or demonstrate a clock jump in it.

For the next comparison the client retained a millisecond wall-clock sample before sending each expiring SET. On an expiry error it now reports the key ID, version, TTL, prior miss flag, elapsed steady time from SET send to GET completion, ACK to GET send, approximate client wall elapsed time and the steady endpoint. Only the original monotonic bounds decide failure. The [socket test](../tests/stream_client.py) forces an invalid early miss and requires failure even with diagnostics enabled.

## Replay on the affected owner

The [replay](../tests/expiry_replay.cpp) walks the original schedule through slot 867,471 and dispatches every command routed to owner 3. It uses the real reactor and circular log on a simulated 4,096-page device with eight foreground slots. It preloads all 1,938 local records in key order. The model checks every reply, including the complete bytes of each value. It also checks each value, expiry time or expected absence after reopening the log.

Each simulated millisecond contains 16 scheduled arrivals across all owners. They use distinct connections. We issue the local subset in slot order and wait for every reply before advancing the clocks. This fixes the request order and changes the amount of grouping. The experiment excludes TLS, SPDK, other owners and host scheduling. It cannot reconstruct the actual arrival times or any refusals in the interrupted trial.

The [12 cases](results/expiry-replay.txt) produced identical summaries on macOS and Linux ARM64. Each checked 183,354 GETs and 32,268 SETs, including 2,014 with a TTL. In the parallel mode the reactor reused 3,984 checks with newest reads first and 4,139 with oldest first. Both read orders and both SET modes produced the following results. Only the last simulated millisecond received a clock adjustment.

| Wall clock adjustment | Elapsed steady time since SET | Owner wall time | Persisted expiry | GET for key 3,351 | GETs returning nil |
|---|---:|---:|---:|---|---:|
| None | 96 ms | 55,216 ms | 55,220 ms | version 865,932 | 10,083 |
| +3 ms | 96 ms | 55,219 ms | 55,220 ms | version 865,932 | 10,083 |
| +4 ms | 96 ms | 55,220 ms | 55,220 ms | nil | 10,084 |

In all 12 cases, reading the recovered record with the expiry filter disabled found the same 8 KiB payload and deadline. The 4 ms change reproduced the premature-expiry symptom with the correct data still present. It occurred in both modes. We have no evidence of that clock change during the interrupted run. The cause remains open. Keep the original client deadline check.

A [later measurement and replay](independent-gets.md#clock-samples-and-expiry) demonstrated the disagreement with actual clock pairs from two other schedules in the same kind of Linux guest. We still lack the clock readings and media from the original failure. The [instrumented repeats](expiry-decisions.md#grouped-overwrites) capture both staging and lookup on that owner and compare them with the stored deadline.

The [independent checker](../tests/group_probe_results.py) derives the owner population, operation counts and missing replies from the schedule. CTest runs the parallel case with no clock adjustment. To compare all combinations in a release build, run the following from the repository root.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target expiry_replay
for mode in serial parallel; do
  for jump in 0 3 4; do
    ./build/expiry_replay "$mode" "$jump"
    ./build/expiry_replay "$mode" "$jump" oldest
  done
done
```

## Instrumented runs

The [retained rows](results/docker-group-probes.jsonl) cover the forward and reverse order with the same binaries. Late GETs took at least 250 µs from scheduled arrival to verified reply. Missed seconds use the [exact count](deadlines.md). Peak backlog counts unfinished requests on one-second boundaries.

| Follower reads | GET p50 µs | GET p99 µs | GET p99.9 ms | Send to reply p99 µs | SET p99 µs | Late GETs | Missed seconds | Peak backlog | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Serial | 32.3 | 445.4 | 32.342 | 274.9 | 810.0 | 15,123 | 18 | 19 | 0 |
| Parallel | 31.7 | 722.9 | 24.936 | 259.1 | 1,153.0 | 15,751 | 22 | 1 | 0 |
| Parallel | 31.3 | 297.0 | 30.999 | 222.0 | 455.7 | 10,609 | 10 | 3 | 0 |
| Serial | 31.2 | 400.4 | 55.378 | 248.6 | 721.9 | 13,536 | 16 | 1,071 | 0 |

| Follower reads | Joined SETs | Parallel reads | Reused checks | Unused checks | Leader reads | Cleaning commits | Recovered keys checked | Clock forward µs | Clock back µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Serial | 409 | 0 | 0 | 0 | 127,071 | 127,082 | 7,820 | 404.1 | 438.2 |
| Parallel | 448 | 396 | 394 | 2 | 127,036 | 127,257 | 7,820 | 570.8 | 293.7 |
| Parallel | 259 | 235 | 233 | 2 | 127,211 | 127,179 | 7,820 | 199.6 | 0.0 |
| Serial | 422 | 0 | 0 | 0 | 127,068 | 127,318 | 7,820 | 31.7 | 145.8 |

On the first pass, the time from send to reply improved from 275 to 259 µs at p99, while the time from scheduled arrival to reply rose from 445 to 723 µs. On the second pass, both improved. The parallel rows had 26,360 late GETs against 28,659 in the controls, an 8.0% reduction across 1,632,000 reads per mode. Each completed run checked 7,820 records after a process kill. This VM did not provide independent hosts or physical media. Neither the timing differences nor the successful replays resolve the interrupted run.

Joined SETs include updates without a reusable candidate. Parallel reads count follower submissions. Reused checks count complete matches applied during staging. Unused checks include candidates that could not join. Caching was disabled. Leader reads exclude followers. Publication counters include the initial load. Only the scheduled workload contributes to latency.

The driver on CPU 9 brackets guest wall-clock samples with two monotonic reads approximately every 5 ms, including setup and drain. Each pair bounds the offset between clocks. The table reports the largest observed lower bounds on forward and backward changes in that offset. A step and reversal between samples can escape detection. These measurements do not identify a particular key or explain the earlier failure.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with at least twelve allowed CPUs. Keep other work off the machine. The target exists only inside the container.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash /src/ci/stall.sh group-probes
for setting in serial:1 parallel:1 parallel:2 serial:2; do
  cat "$out/cycle-native${setting%:*}-16000-mtls-7820-packed-${setting#*:}/verified.json" >> "$out/runs.jsonl"
done
python3 -B ci/group_probe_report.py "$out/runs.jsonl" --logs "$out"
```

The [report](../ci/group_probe_report.py) checks identities, binary and log hashes, client counts, owner activity, expiry, publications and recovered versions. With `--logs` it also rechecks the original measurements and clock samples.
