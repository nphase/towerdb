# Dispatch delay on the live client

**In the [eight-run comparison](#eight-runs-with-alternating-controls), the client was handling another connection during at least 250 µs of the delay for 993 ready GETs.** In six [matched local recordings](live-pair.md), 5,972 GETs spent at least 250 µs between the lane becoming free and the first send attempt. Of these, 5,626 still spent that long waiting **after** command preparation. For 3,900 of them at least 250 µs of that wait coincided with recorded polling gaps. Earlier recordings lack thread CPU samples. A gap can contain other work, time asleep or a delay in scheduling.

The [transfer attempt comparison](attempt-cpu.md) adds separate clock bounds for retries and calls moving bytes. Across sixteen runs, scheduling due sends first won four of four traced pairs and one of four controls. Keep the clock probes off during ordinary timing.

## How much time remains after preparation?

[The report](../ci/worker_cpu_report.py) starts the dispatch clock at the later of the scheduled arrival and completion of the preceding exchange on that lane. After preparation also excludes the time until the current command is ready. Gap and off-CPU counts use only this last interval. The last three columns sum milliseconds across requests whose post-preparation wait reached 250 µs. Many GETs can wait through one pause. Do not interpret these sums as elapsed time on the host.

Each pair uses the six-second window of 17,100 GETs and 900 SETs per arm. G generates values on the producer, F on the client workers. Dashes indicate missing CPU data. The second table in each group counts overlaps with the longest recorded socket attempt per command on the same worker. This includes first-attempt setup and any pause during the call. It cannot isolate time in the kernel. Multiple shorter attempts may be missing. The attempt and poller gap columns can cover the same time.

### Direct

| Trial | GETs | Late dispatch | After preparation | Gap ≥250 µs | Off CPU ≥250 µs | Wait ms | Gap ms | Off CPU ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 17,100 | 154 | 154 | 119 | — | 391.712 | 316.525 | — |
| 2-F | 17,100 | 1,274 | 1,150 | 727 | — | 2516.331 | 2123.965 | — |

| Trial | Other socket ≥250 µs | GET attempts ms | SET attempts ms |
|---|---:|---:|---:|
| 1-G | 93 | 204.079 | 44.009 |
| 2-F | 513 | 1330.302 | 42.517 |

### Loopback protocol

| Trial | GETs | Late dispatch | After preparation | Gap ≥250 µs | Off CPU ≥250 µs | Wait ms | Gap ms | Off CPU ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 17,100 | 624 | 623 | 506 | — | 1254.975 | 1065.430 | — |
| 2-F | 17,100 | 181 | 175 | 142 | — | 243.213 | 209.292 | — |

| Trial | Other socket ≥250 µs | GET attempts ms | SET attempts ms |
|---|---:|---:|---:|
| 1-G | 438 | 904.395 | 17.906 |
| 2-F | 106 | 143.308 | 0.286 |

### With target timing

| Trial | GETs | Late dispatch | After preparation | Gap ≥250 µs | Off CPU ≥250 µs | Wait ms | Gap ms | Off CPU ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 17,100 | 1,410 | 1,408 | 1,108 | — | 2902.814 | 2477.229 | — |
| 2-F | 17,100 | 2,329 | 2,116 | 1,298 | — | 2859.344 | 2137.624 | — |

| Trial | Other socket ≥250 µs | GET attempts ms | SET attempts ms |
|---|---:|---:|---:|
| 1-G | 976 | 1793.440 | 213.931 |
| 2-F | 1,093 | 1722.645 | 87.444 |

## Eight runs with alternating controls

[The repeat](results/reclaim-reads/client-cpu) used commit [8c6d086](https://github.com/nphase/towerdb/commit/8c6d086c35d7db3fdfceebe2d49e0176164967d0), a fresh sealed population and the same Linux loopback fixture. Twenty mutual TLS connections shared two pinned pollers. Each 16-second schedule offered 3,000 commands/s. Two six-second periods with 85% reads and 15% writes surrounded four seconds of reads. The client used eight-byte keys and 8 KiB values. Four native owners and one SPDK software target shared the guest with the client.

All 43,200 durable SETs succeeded. Eight cold scans checked 128,000 key states. Every scan found 15,661 live values and 339 expected absences. All 128 one-second windows exceeded the GET p99 budget. Prepared values had higher p99 than inline values in both control pairs and lower p99 in both instrumented pairs. Neither configuration qualifies for a change in default. Instrumentation, workload order and host activity could all affect the contrast.

| Trial | Recorded | Durable SETs | IDs checked | GET p99 ms | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|
| 1-F | no | 5,400 | 16,000 | 6.988 | 6,435 | 16 |
| 2-G | no | 5,400 | 16,000 | 10.994 | 7,205 | 16 |
| 3-G | yes | 5,400 | 16,000 | 3.977 | 9,160 | 16 |
| 4-F | yes | 5,400 | 16,000 | 202.375 | 8,024 | 16 |
| 5-G | no | 5,400 | 16,000 | 10.846 | 8,385 | 16 |
| 6-F | no | 5,400 | 16,000 | 4.112 | 8,732 | 16 |
| 7-F | yes | 5,400 | 16,000 | 186.384 | 14,742 | 16 |
| 8-G | yes | 5,400 | 16,000 | 44.040 | 8,886 | 16 |

### Seconds 6 through 11

The four instrumented runs matched 72,000 requests across the client and server. Of 68,400 GETs, 1,972 were ready to send for at least 250 µs. We found 1,472 that overlapped recorded polling gaps for at least that long. For 993, the same worker was inside recorded attempts on other sockets for at least 250 µs. The two sets may overlap.

| Trial | GETs | Late dispatch | After preparation | Gap ≥250 µs | Off CPU ≥250 µs | Wait ms | Gap ms | Off CPU ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 3-G | 17,100 | 459 | 459 | 366 | 0 | 572.545 | 470.953 | 0.000 |
| 4-F | 17,100 | 197 | 194 | 161 | 0 | 215.208 | 179.467 | 0.000 |
| 7-F | 17,100 | 969 | 923 | 648 | 0 | 1376.033 | 1140.581 | 0.000 |
| 8-G | 17,100 | 398 | 396 | 297 | 0 | 600.207 | 486.098 | 0.000 |

| Trial | Other socket ≥250 µs | GET attempts ms | SET attempts ms |
|---|---:|---:|---:|
| 3-G | 233 | 293.967 | 9.526 |
| 4-F | 75 | 83.650 | 11.947 |
| 7-F | 483 | 802.177 | 146.916 |
| 8-G | 202 | 343.255 | 6.498 |

**Zero is a lower bound.** Across the 2,307 long gaps, every thread CPU bracket was at least as wide as the elapsed gap. Even the largest gap, 31.394 ms, had a 31.401 ms bracket. The guest clocks could not establish whether the client workers had been descheduled. The intervals include work before and after the gap and cannot demonstrate continuous execution either. In a [controlled Linux test](https://github.com/nphase/towerdb/actions/runs/51392872450/job/158791813850), a 100 ms client stop yielded lower bounds of 100.051 and 100.020 ms for the two workers.

In the same selected seconds, 678 GETs reached the 47.186 ms threshold. For 639 of them the preceding reply was still outstanding 47.186 ms after the scheduled GET. All 261 in 7-F came from queues active before capture began. The 417 in 8-G belonged to queues starting with a GET. No GET's own storage read reached 47.186 ms. Run the [paired report](live-pair.md) with `FGGFGFFG` to check those counts. These are software-target observations. The earlier PCIe run lacks these timings.

The [bounded send experiment](due-sends.md) compares up to two ready sends per sweep against ordinary round robin. Keep one outstanding request per connection, charge all backlog to the original schedule, and check reply progress as well as dispatch. Use independent hardware to separate host scheduling delays from worker activity before making a deployment recommendation.

## Collecting CPU evidence

Add `--capture-cpu` to the [paired run](live-pair.md#run-the-diagnostic) on both roles, or to a direct `--capture-window` run. It is off by default. Instrumentation may affect timing. Interleave controls without capture using `--order FGGFGFFG --even-pairs` on the two-host harness. Keep the controller, arrival schedule, expiry, offered writes, recovery checks and worker placement the same. To reproduce the diagnostic on one disposable SPDK guest with the [target observer](live-pair.md#recording-target-polling-gaps) built, run from its build directory.

```sh
TMPDIR=/dev/shm python3 -B /src/ci/live_hosts.py loopback /out/cpu \
  --order FGGFGFFG --even-pairs --window 6 11 --capture-cpu --capture-target
python3 -B /src/ci/worker_cpu_report.py /out/cpu FGGFGFFG
```

[The client](../tools/live_capture.hpp) retains the longest interval between worker visits per captured completion, including time on other lanes. On each worker it periodically samples `CLOCK_THREAD_CPUTIME_ID` after a visit, normally when 50 µs have passed. For a new longest gap of at least 250 µs it takes a reading after the gap and subtracts a reading taken before its start. The first possible lower reading is zero CPU time since thread creation. A slow clock call can widen this bracket.

Format 2 stores the same [128-byte rows](live-capture.md#file-format) followed by one signed little-endian 64-bit CPU bound per row in slot order. A gap shorter than 250 µs has a sentinel of −1. A longer gap has a nonnegative bound in nanoseconds. The digest covers both parts. At 262,144 commands, the extra space is 2 MiB, for 34 MiB total. No payload or absolute CPU timestamps are stored. The original format remains readable.

For any overlap of duration W, count at least `max(0, W − CPU bound)` nanoseconds outside that worker's recorded CPU time. Even a partial overlap pays the full CPU bound. Match by worker across all sockets and scheduled seconds. CPU activity during a gap could serve another lane. Gaps below the retention threshold and shorter gaps discarded at a completion remain unclassified. These measurements cannot identify the cause of a host pause.

The [Linux TLS test](../tests/native_tls.py) stops the two client polling threads together during the read-only interval for 100 ms. The server stays up. It requires at least 50 ms outside recorded CPU time on **each** worker within the independently timed pause, then checks the cold restart. [Deterministic clock tests](../tests/churn.cpp) cover delayed samples, ties at the cutoff and clock regression.

## Failed first comparison

The [first run](results/reclaim-reads/client-timeout) stopped during the second uninstrumented control. The first arm completed 48,000 commands and checked 16,000 IDs on restart. In 2-G the client had sent the SET of key 99,999,998,508, but received no complete reply. It reported 5.063 seconds without progress, a maximum polling gap of 426 ms and 5.736 seconds of dispatch delay. The log checksum and schedule agree on 31,372 replies including 2,905 SET acknowledgements. Of 19 unresolved commands, seven were SETs. This run provides no CPU trace.

The target's first 15-second shutdown wait expired. That exception hid the original client error and the harness discarded the scratch images without running the recovery scan. **All recovery outcomes in 2-G are unknown.** The harness now waits up to another 120 seconds for confirmed termination after a failed client exits. It never reopens on an unconfirmed shutdown. The original client failure still fails the performance run. The [timeout drill](../ci/timeout_trial.py) can exercise both delayed confirmations via `python3 -B /src/ci/timeout_trial.py /out/late --late-exit` inside the isolated fixture. In the [repeat](live-interruption.md#recovery-after-a-delayed-shutdown), both processes exited and all 16,000 IDs matched after restart.

Recompute the archived evidence from the repository root.

```sh
python3 -B ci/worker_cpu_report.py docs/results/reclaim-reads/live-pair-target GF
python3 -B ci/worker_cpu_report.py docs/results/reclaim-reads/client-cpu FGGFGFFG
python3 -B ci/live_pair_report.py docs/results/reclaim-reads/client-cpu FGGFGFFG
python3 -B tests/worker_cpu_test.py
```
