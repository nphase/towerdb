# Timing durable SETs from submission to completion

**GET p99 reached 53.3 ms on the ordinary binaries and 61.1 ms with write timing enabled.** Both 270-second runs missed the 250 µs target. Even after subtracting waits behind prior replies, p99 remained at 286–287 µs. The two runs establish that the long delays recur with the extra recording disabled. One run of each cannot quantify its overhead.

## Two long runs and a calibration

We used the [continuous versioned workload](versioned-stream.md) with 256-byte keys, 8 KiB values, 85% GETs and 15% SETs at 16,000 operations/s. Sixteen mutual TLS connections shared two polling workers. Each connection handled one request at a time. The 512 hot keys received 90% of operations across 8,192 keys. Four native owners used a protected 16 MiB cache for 96 MiB of live extents, reads during maintenance and a maximum of eight SETs per group. Write priority was off. All processes shared one Linux guest with RAM-backed NVMe/TCP namespaces.

| Run | Commands | SETs | Writes + flushes | Delayed | GET p99 µs | GET p99.9 ms | Late GETs | Missed seconds | Peak backlog | Cold checks |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| control | 80,000 | 11,960 | 120,548 | 116 | 1470.5 | 8.471 | 1,889 | 2 | 1 | 8,192 |
| pilot | 80,000 | 11,960 | 120,779 | 0 | 115.6 | 0.402 | 173 | 0 | 0 | 8,192 |
| long | 4,320,000 | 647,740 | 5,162,195 | 0 | 61145.1 | 343.409 | 87,856 | 41 | 4,611 | 8,192 |
| baseline | 4,320,000 | 647,740 | — | 0 | 53346.3 | 389.022 | 92,412 | 57 | 1,931 | 8,192 |

The first two runs each lasted five seconds. The control deliberately held every 1,024th asynchronous write or flush on each controller inside the target for at least 500 µs. All 116 delays appeared in the expected records. The pilot used the same three binaries with injection disabled. An earlier attempt at calibration failed after traffic because the collector requested a nonexistent aggregate INFO counter. We corrected the collector to read data and descriptor counts separately and repeated the calibration.

The long run used those same timed binaries without injection. The baseline followed with the regular client, server and SPDK target from the same build environment. Both retained the client observer. Peak backlog counts outstanding commands at one-second boundaries. Each trial drained, settled the cleaners, killed the server, restarted the target, reopened cold with caching disabled and verified all 8,192 keys. The two long runs produced the same version history and final ledger digest, with all 647,740 SETs accepted in each. These are process restarts after settlement. Physical power loss, storage endurance and 100 billion live records remain separate tests.

## Which GETs still missed?

| Run | On time without prior wait | Still late | Before send only | Reply only | Both | Combined | Adjusted p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|
| control | 599 | 1,290 | 27 | 1,156 | 27 | 80 | 516.1 |
| pilot | 2 | 171 | 4 | 151 | 1 | 15 | 115.6 |
| long | 45,081 | 42,775 | 1,379 | 35,017 | 1,807 | 4,572 | 287.2 |
| baseline | 49,839 | 42,573 | 1,471 | 34,714 | 1,810 | 4,578 | 286.2 |

Subtract only time waiting for the preceding reply on the same socket. Split the remainder at the first send attempt. Before send includes any preparation or scheduling delay after the socket is free. Reply includes sending, server work, transport, polling and verification. The two “only” columns mean just that interval reached 250 µs. Both means each interval reached 250 µs. Combined means only their sum did. Each row partitions all originally late GETs. Adjusted p99 comes from a separate histogram over all GETs. The service deadline still uses the full scheduled time.

The deadline permits 36,722 misses out of 3,672,260 GETs. Removing the prior wait still leaves 6,053 excess misses with timing and 5,851 without it. The reply interval alone reached 250 µs for 36,824 and 36,524 of the remaining GETs respectively, about 86% in both runs. Prior waits amplify the tail, and a change confined to client preparation would leave most of these misses in place.

## Checking the recurring pauses

| Run | Clock region | Seconds | Joint gaps ms | Slow starts | Following late GETs |
|---|---:|---:|---:|---:|---:|
| long | Predicted | 4 | 312.073 | 1,136 | 14,150 |
| long | Outside | 266 | 45.608 | 1,532 | 40,520 |
| baseline | Predicted | 5 | 315.030 | 1,337 | 25,700 |
| baseline | Outside | 265 | 103.726 | 1,783 | 33,775 |

The [earlier experiment](versioned-pulse.md) predicted one second from 9.5 through 10.5 seconds into each wall minute. Use only full bands on the client clock. Joint gaps are intersections of the separate observer and both polling workers, clipped at the band edges. Slow starts use the time a socket could start the exchange, after both scheduled arrival and the preceding reply. This groups slow GETs and SETs together and assigns their subsequent late GETs to the same region. No band was removed from the percentiles.

Those bands contained 87.2% of the instrumented run's joint gap time and 75.2% of the baseline's. In both runs, more late GETs followed slow exchanges that began outside the bands. A shared pause accounts for only part of the observed delay.

## Where the storage time went

The next two tables cover the instrumented 270-second run, including preload and cleanup. Counts exclude synchronous initialization and all reads. The first table measures issue through the initiator callback, excluding time for the owner to consume the callback. The second shows mean microseconds per command, followed by mean completion polls.

| Stage | Commands | ≥250 µs | ≥5 ms | Target ≥250 µs | Poll wait ≥250 µs | Inside earlier poll | Max ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Data | 1,295,327 | 7,427 | 132 | 257 | 344 | 2,675 | 96.334 |
| First flush | 1,288,956 | 1,440 | 34 | 65 | 183 | 2,037 | 102.195 |
| Descriptor | 1,288,956 | 1,491 | 34 | 76 | 203 | 2,576 | 45.065 |
| Final flush | 1,288,956 | 1,230 | 35 | 44 | 168 | 1,945 | 33.421 |

| Stage | To target | At target | Next poll | Delivery | Consume | Polls per command |
|---|---:|---:|---:|---:|---:|---:|
| Data | 29.63 | 3.59 | 1.40 | 3.94 | 0.66 | 13.74 |
| First flush | 8.03 | 0.85 | 1.30 | 3.78 | 0.66 | 5.14 |
| Descriptor | 9.01 | 1.60 | 1.48 | 3.64 | 0.64 | 5.95 |
| Final flush | 7.92 | 0.79 | 1.32 | 3.78 | 0.64 | 5.12 |

The SPDK initiator and target processes share the Linux monotonic clock in this guest. The [initiator](../tests/write_clock.hpp) and [target](../ci/write_target.c) record five consecutive intervals.

- **To target** starts just before submission and ends at entry to target execution. This includes initiator work, NVMe/TCP transfer, target receive processing and any pauses before execution.
- **At target** ends at the target completion call. The test uses RAM-backed files. This interval says little about physical NAND or controller cache flushes.
- **Next poll** ends at the first initiator poll starting at or after target completion. If the callback occurs in a poll that started earlier, the wait is zero. The first table counts these separately.
- **Delivery** ends at the initiator callback. It can include target work after the marker, transport, repeated polls and callback processing. The target marker cannot tell us when the initiator first had bytes to read.
- **Consume** ends when the owner observes completion while advancing publication.

## Which writes held up later reads?

The client records an exchange when it takes at least 5 ms from the later of its scheduled arrival and the prior reply. The client gap column requires at least 5 ms of overlap with a single recorded pause on that socket's assigned polling worker. A lack of overlap leaves shorter client delays possible. Server and storage timestamps are joined to the client by connection and sequence number. No absolute client time is subtracted from a server time.

| Client gap | Slow SETs | Server | Owner queue | Issue to ready | Target | Poll wait | Following late GETs | Their prior wait s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| No | 1,288 | 1,112 | 584 | 190 | 3 | 31 | 37,613 | 6047.386 |
| Yes | 234 | 207 | 116 | 111 | 12 | 36 | 2,665 | 458.112 |

The five timing columns count SETs reaching 5 ms in that interval. The server clock runs from admission to output drain. Owner queue starts at local admission or inbox dequeue and ends at issue. The next interval ends when the reply is ready on the owner. Target and poll wait each sum the time in that component across both intervals. The columns can overlap.

A following late GET arrived while an earlier reply was outstanding and took at least 250 µs from its scheduled arrival. It belongs to the last slow exchange on that socket until the queue clears or the next slow exchange takes over. Intervening commands also contribute to its wait. This association counts each follower at most once.

| Largest server interval | Slow SETs | Following late GETs | Their prior wait s |
|---|---:|---:|---:|
| Queue | 738 | 23,770 | 3616.676 |
| Publication | 270 | 6,996 | 1447.719 |
| Server <5 ms | 176 | 4,810 | 785.583 |
| To owner | 52 | 1,265 | 135.591 |
| Return | 50 | 697 | 40.753 |
| Drain | 2 | 75 | 21.064 |

This partition includes only slow SETs without a matching client gap. For server durations of at least 5 ms, assign each SET to its largest interval. To owner ends at dequeue, publication spans issue to readiness, return ends at receipt by the socket owner and drain ends at an empty output buffer. Drain can end after the client receives the bytes.

| Part | Queue ms | Queue ≥5 ms | Late followers | Issue to ready ms | Own ≥5 ms | Late followers |
|---|---:|---:|---:|---:|---:|---:|
| To target | 3297.861 | 171 | 5,041 | 1949.724 | 87 | 1,970 |
| At target | 354.123 | 3 | 71 | 167.566 | 0 | 0 |
| Next poll | 583.528 | 15 | 149 | 408.730 | 15 | 155 |
| Delivery | 609.779 | 10 | 521 | 291.542 | 6 | 216 |
| Consume | 62.980 | 0 | 0 | 19.509 | 0 | 0 |
| Outside commands | 1469.895 | 29 | 482 | 328.251 | 14 | 618 |

For each of those SETs, clip earlier writes and flushes on its owner to the queue interval and its group's commands to issue through readiness. Outside commands includes probes, preparation, work between commands and any other time without an outstanding publication command. Totals sum across requests. Concurrent waits and a shared group can count the same elapsed time more than once. Threshold columns count SETs accumulating at least 5 ms in one component. The adjoining follower counts apply only to those SETs.

## What to investigate next

For 738 of 1,288 slow SETs without a matching gap on the client worker, the server spent at least 5 ms on the request and its largest interval was waiting on the owner. Those SETs were followed by 23,770 late GETs. Inside the owner queue, time from submission to target entry was the largest measured component. Only three SETs accumulated 5 ms inside target execution across both intervals and 31 did so waiting for the next poll.

Instrument the path **before target execution** next. Check when the initiator hands off each submission, when data reaches the target socket and when the target drains it. Keep the baseline and measure sub-5 ms GET replies separately on independent hosts. These results give no reason to weaken either durability barrier or change runtime defaults. The experiment used native multicore reactors. The [Seastar comparison](runtime.md) remains single-shard. The first slow exchange in the [original 47 ms virtual SSD run](remote-ssd.md#what-caused-the-47-ms-tail) remains unresolved.

In a [follow-up transfer test](capsule-timing.md), the target accepted more data in the initial command. Both timed comparisons reduced submission latency. The two ordinary pairs disagreed on the effect on scheduled GET p99.

## Reproduce

The [archive](results/commit-timing) includes the streams, per-controller summaries, identity hashes, restart counts and every slow SET with its server record and overlapping writes and flushes. Rebuild the eight tables or run their regression test from the repository root.

```sh
python3 -B ci/commit_report.py
python3 -B tests/commit_timing.py
```

For a fresh measurement use the [Linux allocator image](allocator.md#reproduce) with 12 guest CPUs and about 500 MiB of free disk space for raw recordings in addition to the build. Use an empty private directory. The isolated Docker processes use temporary RAM files with only loopback available. The test binaries are explicit build targets. The [target wrapper](../ci/write_target.c) requires this SPDK build and the four test namespaces.

```sh
set -eu
out=$(mktemp -d)
mkdir "$out/input"
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash -ec '
    mkdir -p /out/build
    cd /opt/spdk/app/nvmf_tgt
    cp /src/ci/write_target.c /src/tests/write_shared.h .
    LDFLAGS="-Wl,--wrap=spdk_nvmf_request_exec,--wrap=spdk_nvmf_request_complete" \
        make -j2 APP=tower_writes C_SRCS=write_target.c
    cp tower_writes /out/build/
    cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/build -j3 --target latency_commits towerd_commits towerd latency
  '
run_stream_trial() {
  docker run --rm --init --network none --shm-size=2g \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
    -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
    towerdb-allocator python3 -B "$@"
}
run_stream_trial /src/ci/commit_trial.py /out/input/control --control
run_stream_trial /src/ci/commit_trial.py /out/input/pilot --pilot
run_stream_trial /src/ci/commit_trial.py /out/input/long
run_stream_trial /src/ci/versioned_queue.py /out/input/baseline --pulse
python3 -B ci/commit_report.py --pack "$out/input" "$out/results"
```

[Collection](../ci/commit_trial.py) sizes the socket history for SETs only. GETs advance each socket sequence. The four controller records use a size-sealed shared memory file with space for 2,097,152 commands per owner. The initiator reuses space for 1,048,576 poll starts per command. Overflow fails the trial. The initiator posts the queue ID, operation and block range. The target checks them against the namespace, keeps the command ID through completion and hands it back to the initiator callback. Each owner has one asynchronous publication command outstanding at a time.

[Packing](../ci/commit_report.py) checks all five raw hashes, replays reads and writes, matches every SET to a publication on its expected owner and reconciles generation, grouped SET and flush counts. Each publication ends in a flush, descriptor write and final flush. One SET group can need several data writes. The reader checks order, counts, sums, maxima and threshold crossings against independent INFO counters. Only the full raw inputs support repeating every match. The compact archive permits rechecking the summaries and every selected timeline. The [regression test](../tests/commit_timing.py) covers grouped writes, clipping an earlier command, a callback inside a poll, bad timestamps, incomplete barriers, inconsistent counters and missing delay injection.
