# A recurring delay in the local Linux VM

**All four CPUs stopped recording progress together for 33.4, 63.9 and 81.7 ms in three predicted windows.** The workers ran independent clocks, with no TowerDB, SPDK or database I/O in their loops. The last trial also omitted the host observer. This is a local scheduling or execution delay that can affect an entire benchmark. Its cause beneath the four processes remains unknown.

The [original 47 ms GET p99](ssd-staging.md) occurred on a different pair of machines in Google Cloud. Its seven bursts arrived within a single minute. A disturbance once per minute cannot directly account for all seven. In the [virtual PCIe storage example](write-bursts.md), the longest gap checking an outstanding write over a 68.7 ms sequence was just 32.7 µs. Do not assign the two incidents a common cause.

## Why vary the addresses and timing?

In [six earlier probes](write-onsets.md), all four advancing writes were near a 1 MiB boundary at the start of 531 out of 551 bursts. The scheduled rate made 256 pages, 256 operations per owner and 256 ms coincide. We built a [separate probe](../tests/address_probe.cpp) with these changes.

- At 1,000 pairs/s per owner, 256 scheduled pairs take 256 ms. At 800 pairs/s they take 320 ms.
- The first write advances through 8,192 addresses. Begin all four owners at zero, shift all four by 96 pages, or stagger them at 0, 64, 128 and 192. The second write alternates between two pages.
- A fourth control starts all owners at zero and rotates the second write through 512 pages. Every pair still writes, flushes, writes and flushes.
- Repeat in reverse order with the two physical halves exchanged. Within one trial the four owners share a controller and use distinct ranges.

The [local fixture](../ci/phase_trial.py) used SPDK NVMe/TCP over temporary memory-backed AIO files on one Linux VM. Each owner issued 4,096 pairs per trial. All **48 trials** passed full readback before detach and after fresh attachment, covering 786,432 pairs and 3,145,728 commands. The [first pass](results/docker-write-phase.jsonl) and [repeat](results/docker-write-phase-repeat.jsonl) ran without a host echo. The [third pass](results/docker-write-phase-host.jsonl) added one. Other tests ran on the same host. These are storage probe times from scheduled arrival through the final flush. There are no Redis clients in this test.

## What moved between trials?

Four trials had pair p99 above 100 ms. The other 44 were between 349 µs and 15.1 ms. The table shows every outlier and the intersection of the four owners' busy intervals leading to their respective longest delays. A busy interval begins at the most recent pair that became due after its owner finished the preceding pair. It ends at the slowest pair's final callback. Each owner can be polling, waiting on I/O, processing completions or delayed by scheduling.

| Pass | Trial | Pairs/s per owner | First write | Second pages | Pair p99 ms | Common busy interval on guest clock, s |
|---|---:|---:|---|---:|---:|---|
| First | 8 | 800 | Aligned | 512 | 822.002 | 1172915.807–1172916.721 |
| Repeat | 7 | 800 | Staggered | 2 | 235.467 | 1173035.956–1173036.362 |
| Echo | 3 | 1,000 | Staggered | 2 | 437.822 | 1173156.371–1173156.899 |
| Echo | 13 | 1,000 | Aligned | 512 | 312.518 | 1173215.749–1173216.079 |

For the first outlier the four owners' worst busy intervals lasted 915–920 ms each. Within each interval, sum just the largest gap between completion checks per command when that gap was at least 50 µs. Those gaps covered **55.9%, 74.5%, 66.9% and 58.5%** respectively. They include submission through first check and final check through callback. A gap does not tell us when the target completed the request.

The first two outliers were about 120 seconds apart. The third pass overlapped the next predicted time, then produced another outlier roughly 60 seconds later. In retrospect, each of the four one-second windows around these minute marks that overlapped an active trial matched one outlier. Two intervening windows fell outside timed storage trials. They provide no control. The local workload also produced only one burst near a common physical boundary out of 70 groups under the [same grouping rule](write-onsets.md#virtual-ssd-probes). This fixture did not reproduce the virtual PCIe address pattern.

## Predict the next windows without storage

Use 1172916 s on the Linux monotonic clock as the reference. The predicted seconds are centered 360, 420 and 480 seconds later. For each, the [CPU-only control](../ci/phase_clock.py) runs four independent Python processes on guest CPUs 2, 4, 6 and 8. Each samples the monotonic clock for 20 seconds, beginning ten seconds before the center. Results are written only after sampling. The [saved evidence](results/docker-phase-timing.json) retains consecutive sample gaps of at least 1 ms. A gap overlapping an edge counts outside unless it lies entirely in the selected second.

| Center, guest s | Largest gap per CPU inside, ms | Largest gap per CPU elsewhere, ms | Longest simultaneous gap, ms | Host observations during the second |
|---:|---|---|---:|---:|
| 1173276 | 43.0, 111.9, 87.1, 48.0 | 15.3, 19.3, 11.9, 24.3 | 33.427 | 479 |
| 1173336 | 97.6, 159.0, 72.4, 112.8 | 30.5, 31.8, 41.7, 38.4 | 63.905 | 361 |
| 1173396 | 173.5, 109.8, 167.0, 111.8 | 18.3, 17.2, 15.4, 12.3 | 81.729 | Disabled |

All twelve individual maxima and each four-way overlap occurred in the predicted seconds. In the first two trials, the [host observer](host-progress.md) recorded sends, receives and timed wakeups, allowing a 5% clock-rate difference and unknown offset. The longest gaps between guest echoes were 103.7 and 512.6 ms. Host observations during the two storage outliers in the third pass totaled 186 and 43 over their respective common busy intervals. Echo delays can involve the host, VM or Docker pipes. The silent trial isolates the clock loops from that observer. In the first CPU window a second echo process was already waiting for the following control. The measurement cannot distinguish guest scheduling from vCPU scheduling or identify a particular host task.

## Repeat the checks

The [command checker](../ci/phase_report.py) derives every address and deadline from the arm, checks both flushes and polling counts and reconstructs the beginning of each worst queue. Output columns are trial, pairs/s, descriptor width, offset, stagger, pair p99 in ns, late writes by position, late writes with a check gap of at least 50 µs, burst count and matches to elapsed time, sequence number, all addresses and any address. The [timing checker](../ci/phase_timing.py) matches the saved clock and host intervals. The [test](../tests/phase_controls.py) includes synthetic pauses and invalid command streams.

```sh
for suffix in "" -repeat -host
do
  python3 -B ci/phase_report.py --tcp --results "docs/results/docker-write-phase$suffix.jsonl"
done
python3 -B ci/phase_timing.py --results docs/results/docker-phase-timing.json
python3 -B tests/phase_controls.py
```

For fresh recordings use the [isolated Docker image](allocator.md#reproduce) with at least nine logical CPUs, SPDK RPC tools on PATH, no PCI devices, private networking, 2 GiB tmpfs at /tmp and the source mounted at /src. Use the same Linux VM across runs. From a writable SPDK build directory in that environment, run the following with fresh output paths.

```sh
cmake --build . --parallel 3 --target phase_probe address_probe
python3 -B /src/ci/phase_trial.py first
python3 -B /src/ci/phase_trial.py repeat
python3 -B /src/ci/phase_report.py --tcp --collect first > docker-write-phase.jsonl
python3 -B /src/ci/phase_report.py --tcp --collect repeat > docker-write-phase-repeat.jsonl
```

For the monitored series, use the same mounted build directory from the host with `python3 -B ci/host_probe.py observed --phase --build "$BUILD"`. Collect `$BUILD/observed` as the third report, named `docker-write-phase-host.jsonl`. A new machine will have a different monotonic clock and may have no recurring event. If investigating a specific predicted second, run `python3 -B ci/phase_clock.py clock1 --at "$BEGIN_NS"` on the host. Choose a future **guest** monotonic start within five minutes and ten seconds before that second. Use `clock2` and `clock3` one and two minutes later, with `--silent` for the third. For the six-minute prediction design above, pass the three reports' directory to `--summaries`, the first reference in nanoseconds to `--base`, and the observed and clock parent directories to `--collect` in the timing checker.

The phase binary has a distinct serial guard and only accepts slots `phase-01` through `phase-16`. These 512 MiB regions start 2 GiB apart from 138 to 168 GiB. Normal servers, scratch servers and the previous probe reject those names. The local runner takes no device argument. Each trial scans for nonzero bytes before writing. A hardware comparison still requires a dedicated disposable namespace, independent fencing and reset procedures, and independent timing of the storage target and both hosts. Never point a probe at live media.
