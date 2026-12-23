# Dispatch delay on the live client

**The next measurement is CPU time during client polling gaps.** In six [matched local recordings](live-pair.md), 5,972 GETs spent at least 250 µs between the lane becoming free and the first send attempt. Of these, 5,626 still spent that long waiting **after** command preparation. For 3,900 of them at least 250 µs of that wait coincided with recorded polling gaps. Earlier recordings lack thread CPU samples. A gap can contain other work, time asleep or a delay in scheduling.

## How much time remains after preparation?

[The report](../ci/worker_cpu_report.py) starts the dispatch clock at the later of the scheduled arrival and completion of the preceding exchange on that lane. After preparation also excludes the time until the current command is ready. Gap and off-CPU counts use only this last interval. The last three columns sum milliseconds across requests whose post-preparation wait reached 250 µs. Many GETs can wait through one pause. Do not interpret these sums as elapsed time on the host.

Each pair uses the six-second window of 17,100 GETs and 900 SETs per arm. G generates values on the producer, F on the client workers. Dashes indicate missing CPU data.

### Direct

| Trial | GETs | Late dispatch | After preparation | Gap ≥250 µs | Off CPU ≥250 µs | Wait ms | Gap ms | Off CPU ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 17,100 | 154 | 154 | 119 | — | 391.712 | 316.525 | — |
| 2-F | 17,100 | 1,274 | 1,150 | 727 | — | 2516.331 | 2123.965 | — |

### Loopback protocol

| Trial | GETs | Late dispatch | After preparation | Gap ≥250 µs | Off CPU ≥250 µs | Wait ms | Gap ms | Off CPU ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 17,100 | 624 | 623 | 506 | — | 1254.975 | 1065.430 | — |
| 2-F | 17,100 | 181 | 175 | 142 | — | 243.213 | 209.292 | — |

### With target timing

| Trial | GETs | Late dispatch | After preparation | Gap ≥250 µs | Off CPU ≥250 µs | Wait ms | Gap ms | Off CPU ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-G | 17,100 | 1,410 | 1,408 | 1,108 | — | 2902.814 | 2477.229 | — |
| 2-F | 17,100 | 2,329 | 2,116 | 1,298 | — | 2859.344 | 2137.624 | — |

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

The target's first 15-second shutdown wait expired. That exception hid the original client error and the harness discarded the scratch images without running the recovery scan. **All recovery outcomes in 2-G are unknown.** The harness now waits up to another 120 seconds for confirmed termination after a failed client exits. It never reopens on an unconfirmed shutdown. The original client failure still fails the performance run. The [timeout drill](../ci/timeout_trial.py) can exercise both delayed confirmations via `python3 -B /src/ci/timeout_trial.py /out/late --late-exit` inside the isolated fixture.

Recompute the archived evidence from the repository root.

```sh
python3 -B ci/worker_cpu_report.py docs/results/reclaim-reads/live-pair-target GF
python3 -B tests/worker_cpu_test.py
```
