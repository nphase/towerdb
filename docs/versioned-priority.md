# Can a queued write protect the next read?

**Leave write priority off by default.** Giving a queued SET one turn before automatic cleanup improved scheduled GET p99 in the first untraced pair and worsened it in the second. All four untraced minutes met the 250 µs goal. Two of the four traced minutes missed. Even removing the entire SET queue in a replay left both failures over budget.

The [experiment](../ci/versioned_queue.py) fixes read admission at `--resume-gets maintenance` in both arms. The only policy change is [`--yield-reclaim`](yield-reclaim.md). When safe, one plain SET group can take the next automatic cleaner turn. A grant requires space for a maximum-sized SET and cleanup. A due timer, low space or explicit maintenance can still require a cleanup turn. A subsequent grant requires successful retirement. The feature cannot interrupt I/O already in progress.

The [same skewed workload](versioned-queue.md#how-to-read-the-comparison) uses four native owners on one Linux guest with an SPDK NVMe/TCP target in RAM. The 8,192 full-width keys and 8 KiB values occupy 96 MiB of extents. A 16 MiB protected cache and a 93% cleaning threshold apply to both arms. The client sends 815,808 GETs and 144,192 durable SETs per minute across 16 persistent mutual TLS connections. Each key belongs to one connection. The scheduled sequence is identical in every run.

Runs 1–2 and 7–8 use the ordinary server. Runs 3–6 record each command at both endpoints. Compare adjacent policy pairs. The second half reverses the order. The host is shared and guest CPU affinity cannot eliminate scheduling pauses. This tests one native multicore configuration. The [Seastar fixture](runtime.md) uses a single owner.

## Scheduled latency

Every minute permitted 8,158 GETs at or above 250 µs. Run 1 passed with just 14 to spare. Every minute had individual seconds with over 1% late reads. Each p99 and p99.9 includes the time waiting for the preceding command on the socket and the time spent verifying the reply.

| Run | Priority | Traced | GET p99 µs | GET p99.9 µs | SET p99 µs | Late GETs | Seconds missed | Unfinished | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | off | no | 248.6 | 93323.3 | 829.4 | 8,144 | 6 | 0 | 0.000 |
| 2 | on | no | 147.2 | 64094.2 | 464.4 | 6,259 | 6 | 0 | 0.000 |
| 3 | on | yes | 187.1 | 81395.7 | 605.2 | 7,265 | 5 | 0 | 0.000 |
| 4 | off | yes | 88.7 | 106430.5 | 345.1 | 4,630 | 1 | 0 | 0.000 |
| 5 | off | yes | 60293.1 | 216268.8 | 69074.9 | 15,678 | 11 | 0 | 0.000 |
| 6 | on | yes | 19824.6 | 175374.3 | 32243.7 | 12,504 | 5 | 0 | 0.000 |
| 7 | on | no | 227.6 | 241434.6 | 690.2 | 7,920 | 4 | 0 | 0.000 |
| 8 | off | no | 86.1 | 44957.7 | 340.0 | 3,803 | 2 | 0 | 0.000 |

Both policies passed three of four times. The [previous comparison](versioned-queue.md) missed in all four minutes with read advancement and priority off. The spread between repetitions with identical settings is large enough that a single passing minute tells us little about sustained service. Run 7 illustrates how much p99 alone can hide. Its p99 was 227.6 µs and its p99.9 was 241.4 ms.

## Space and recovery

All 1,153,536 durable SETs succeeded. All 6,526,464 reads returned the expected payload. After each minute the harness killed the server, restarted the target and server and verified all 8,192 final values. The counters include preload and cleaning. The minimum free count is the lowest across owners. The target reports logical writes, so this measures no physical NAND wear. The RAM files survive a process restart and would be lost on power failure.

| Run | Grants | Minimum free pages | Extra slices | Cleaner commits | Relocated pages | Written MiB | Flushes | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0 | 393 | 0 | 141,616 | 1,272,678 | 7901.96 | 586,144 | 8,192 |
| 2 | 2,287 | 396 | 0 | 141,602 | 1,272,516 | 7902.53 | 586,760 | 8,192 |
| 3 | 2,518 | 522 | 0 | 141,621 | 1,272,741 | 7903.81 | 586,966 | 8,192 |
| 4 | 0 | 417 | 0 | 141,620 | 1,272,732 | 7903.19 | 586,666 | 8,192 |
| 5 | 0 | 204 | 51 | 141,478 | 1,271,022 | 7892.59 | 584,660 | 8,192 |
| 6 | 2,556 | 207 | 72 | 141,444 | 1,270,620 | 7892.92 | 585,632 | 8,192 |
| 7 | 2,409 | 285 | 41 | 141,513 | 1,271,445 | 7897.52 | 586,334 | 8,192 |
| 8 | 0 | 444 | 0 | 141,616 | 1,272,678 | 7903.21 | 586,786 | 8,192 |

## Which cleaner turns could move?

The owner wait starts at local admission or inbox dequeue and ends at issue. An active slice began before that wait. A later slice began during the wait, including a tie at arrival. The split uses exact overlaps on the same owner. Times sum across requests and can overlap in wall time. Counts refer to SETs. A SET can encounter both kinds of slice.

| Run | SET queue ms | Active slice ms | Later slices ms | Any slice | Both | SET queue ≥250 µs | Cleaning ≥250 µs | Active ≥250 µs | Later ≥250 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | 1533.04 | 828.26 | 236.65 | 10,566 | 0 | 589 | 349 | 238 | 111 |
| 4 | 1745.62 | 899.43 | 526.98 | 12,785 | 0 | 573 | 398 | 208 | 190 |
| 5 | 4934.41 | 1751.04 | 1941.69 | 14,937 | 114 | 2,095 | 1,817 | 924 | 956 |
| 6 | 3558.01 | 1440.56 | 1074.49 | 11,508 | 183 | 1,432 | 1,095 | 611 | 535 |

A later slice can still be mandatory because of low space, an explicit request or a due timer. Priority cannot preempt an active slice. In runs 5 and 6 more than half of SETs that waited at least 250 µs had at least that much overlap with cleaning.

## Which reads waited behind a write?

Each row counts GETs immediately following a SET on the same connection. Blocked means the SET was unfinished when the GET came due. The last three columns require **both** a remaining wait of at least 250 µs and at least 250 µs of the specified cleaner overlap in the preceding SET queue. The two intervals can occur at different times. Counts can overlap and smaller waits can add up.

| Run | GET after SET | Late | Blocked | Prior alone ≥250 µs | After cleaning | After active slice | After later slices |
|---|---:|---:|---:|---:|---:|---:|---:|
| 3 | 122,519 | 1,140 | 970 | 876 | 211 | 120 | 91 |
| 4 | 122,519 | 715 | 633 | 595 | 234 | 119 | 115 |
| 5 | 122,519 | 2,550 | 2,297 | 2,164 | 1,326 | 663 | 715 |
| 6 | 122,519 | 2,013 | 1,822 | 1,751 | 832 | 438 | 438 |

## Replay with less SET waiting

Replay preserves scheduled arrivals, socket order, dispatch cost after the prior reply and GET service time. For each SET it subtracts the indicated queue component from reply time, capped at that reply's duration. It then recomputes each completion and propagates earlier finishes to every following command on that socket. The second threshold is 47,185,920 ns, the [original virtual SSD p99](remote-ssd.md).

| Run | Threshold | Observed | No active slice wait | No later slice wait | No cleaning wait | No SET queue |
|---|---:|---:|---:|---:|---:|---:|
| 3 | 250 µs | 7,265 | 7,053 | 7,064 | 6,855 | 6,566 |
| 3 | 47.186 ms | 1,460 | 1,351 | 1,258 | 1,141 | 966 |
| 4 | 250 µs | 4,630 | 4,324 | 4,414 | 4,111 | 3,938 |
| 4 | 47.186 ms | 2,354 | 1,985 | 2,114 | 1,706 | 1,520 |
| 5 | 250 µs | 15,678 | 14,650 | 14,210 | 13,211 | 12,292 |
| 5 | 47.186 ms | 8,704 | 6,833 | 6,840 | 5,394 | 4,411 |
| 6 | 250 µs | 12,504 | 11,692 | 11,495 | 10,701 | 9,991 |
| 6 | 47.186 ms | 6,339 | 5,288 | 5,305 | 4,462 | 3,819 |

In run 5, removing waits for later cleaner slices brought late GETs from 15,678 to 14,210. Even eliminating the full SET queue left 12,292. Run 6 still had 9,991 in that last case. This estimates sensitivity to one mechanism while holding all other costs fixed. The original SSD minute lacked these paired timestamps. Its cause remains open.

The next useful distinction is how much time a GET spends waiting behind another command versus how long it takes after that socket becomes available. The [streaming workload](versioned-stream.md) keeps both counts across longer runs without recording every event.

The [paired SET analysis](versioned-writers.md) follows continuous queues in the same recordings. It separates server work that delayed the head SET from the subsequent waits experienced by GETs.

## Reproduce

Use the [Linux allocator image](allocator.md#reproduce) with 12 guest CPUs, a private output directory and about 1.2 GiB free for the raw traces plus space for the build. The target runs on temporary RAM files inside a container with only loopback enabled. No host device is opened. Run these commands from the repository root.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash -ec '
    cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/build -j3 --target towerd towerd_expiry latency
  '
docker run --rm --init --network none --shm-size=2g \
  -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
  -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
  towerdb-allocator python3 -B /src/ci/versioned_queue.py /out/input --priority
python3 -B ci/versioned_priority.py --pack "$out/input" "$out/results"
```

The [reporter](../ci/versioned_priority.py) checks the binary and trace identities, per-owner counters, both flushes for each group, phase order, queue totals, replay bounds and each scheduled window. The [archive](results/versioned-priority) retains the window counts, individual examples, device totals and restart checks. Individual replays require the full raw inputs produced above.

```sh
python3 -B ci/versioned_priority.py
python3 -B tests/versioned_priority.py
```
