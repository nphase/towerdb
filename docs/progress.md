# When an NVMe command looks slow

[New write diagnostics](descriptor-impact.md#capture-the-first-slow-write) split the existing write count by data and descriptor, retaining the earliest slow submission in each class. The earlier recordings on this page contain the original combined rows.

**Four native owners accepted all 3,840,000 operations and reached 177–247 µs GET p99 in all four minutes.** The two runs with cleaning reached 193 and 184 µs. GET p99.9 was still 35.7–91.1 ms. Only one of the eight single-owner trials met the 250 µs threshold. Across the twelve runs, 11,519,981 of 11,520,000 operations succeeded, 19 SETs were refused and all 196,608 value checks passed after restart. These results cover a small loopback workload on a virtual RAM target.

[Read progress during descriptor writes](descriptor-progress.md#live-diagnostics) is available on the current server. It uses the same per-owner clock and reports only successful reads submitted after the delayed descriptor.

## Measuring progress

The [earlier timing controls](client-pacing.md#timing-without-towerdb) saw large gaps even with no database. Counting time between submission and completion in TowerDB alone would charge every such gap to storage. The new [trace](../src/progress_trace.hpp) records how often the owner asks SPDK for completions while a command is outstanding. The client also records how often it tries to advance a pending exchange. An independent process samples the three process CPU clocks.

### Controlled delay

The [calibration](../tests/progress_trial.py) uses a separate 32 MiB RAM namespace and the SPDK delay device. Each GET reads a stored 8 KiB value. The device holds reads for 100 ms. During the second GET the driver waits 25 ms after sending, then asks the kernel to stop just the server for 150 ms. The delay and the pause overlap. The driver resumes the child and checks the reply. Both reads in each run must fall inside the matching client interval. The server uses its normal reactor drain policy here.

| Runtime | Requested pause | TCP ms | I/O ms | Polls | Largest interval ms |
|---|---|---:|---:|---:|---:|
| native | 0 ms | 100.243 | 100.069 | 233,514 | 0.061 |
| native | 150 ms | 183.482 | 183.142 | 62,648 | 153.040 |
| seastar | 0 ms | 100.265 | 100.070 | 212,510 | 0.334 |
| seastar | 150 ms | 190.908 | 190.648 | 73,662 | 156.702 |

The server checked for completions over 200,000 times during each unpaused read. In each paused read a single interval between checks exceeded 150 ms. This distinguishes the two injected conditions. A long interval in a mixed run can also include a slow poll call, other reactor work or preemption. It does not identify the scheduler or the device as the cause.

### Workload

The [driver](../tests/progress_trial.py) fills all 16,384 key positions with 256-byte keys and 8 KiB values, distributing exactly 4,096 positions per owner in the four-owner cases. The authenticated loopback client rewrites the same 12,000-key subset before starting each uniform 85/15 schedule. It offers 16,000 operations/s for 60 s on 16 connections, with 815,808 GETs and 144,192 SET attempts. Each connection waits for its previous reply. The absolute schedule continues during a stall. The checksum and reply checks stay enabled. After the measured process shuts down cleanly, a native process reopens the same namespace and checks all 16,384 values. Overwrites repeat the value for each key. See the [version-changing tests](queue-recovery.md) for stale versions and interrupted requests.

The native and Seastar processes use the same SPDK queue code. One native owner, one Seastar shard and four native owners run in that order. Each configuration runs tight, room, room, tight, always on a fresh RAM-backed NVMe/TCP namespace. The 224 MiB tight layout starts at about 85.7% live occupancy and must reclaim space. The 2,304 MiB room layout fits the whole workload without reclamation. Its target reserves 3,072 MiB of memory versus 1,024 MiB for tight. This changes memory pressure as well as cleaning activity.

- The ARM64 Linux Docker VM runs the sampler on CPU 0, target on 1, owners on 2 or 2/4/6/8 and polling client workers on 10/11. Pinning guest CPUs cannot reserve physical cores. Seastar reported the POSIX timer fallback and no real-time timer priority.
- The circular log uses a 94% trigger, asynchronous reclamation, combined relocation writes, asynchronous overwrite probes, paced groups of up to eight SETs and queued GET resumption. Each durable publication requires both barriers. The cache is off, read depth is eight and work budgets are enabled. The four-owner case uses adaptive wakeups with a 250 µs poll interval. Asynchronous expiry is enabled with a budget of eight. No keys expire in this experiment.
- Both the client and the owner collect extra timings. The observer asks to sleep 2 ms between samples. These are diagnostic runs. Use untraced controls for throughput claims and a separate client for a production decision.

## Results

GET and SET p99 include time from scheduled arrival to a verified reply. RTT starts at the first send attempt. SET latency excludes refused writes. A good second requires scheduled GET p99 below 250 µs and zero refusals for its arrivals. Backlog counts unfinished requests at a second boundary. Cleanings count completed reclamation publications at the final INFO.

| Run | GET p99 ms | GET p99.9 ms | GET RTT p99 µs | SET p99 ms | Seconds below 250 µs | Max backlog | At 60 s | Refused | Cleanings |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| native-1-tight-1 | 243.007 | 311.951 | 540.7 | 245.629 | 35 | 4,401 | 0 | 0 | 209,807 |
| native-1-room-1 | 44.237 | 317.194 | 413.2 | 48.169 | 24 | 1,811 | 1 | 0 | 0 |
| native-1-room-2 | 218.890 | 282.591 | 1011.7 | 222.560 | 21 | 3,592 | 0 | 0 | 0 |
| native-1-tight-2 | 114.950 | 229.638 | 414.7 | 115.737 | 36 | 2,094 | 0 | 0 | 211,138 |
| seastar-1-tight-1 | 855.638 | 1000.342 | 984.1 | 856.687 | 46 | 12,346 | 1 | 19 | 208,327 |
| seastar-1-room-1 | 0.167 | 17.334 | 132.1 | 0.588 | 50 | 12 | 1 | 0 | 0 |
| seastar-1-room-2 | 10.748 | 168.296 | 215.3 | 15.614 | 50 | 6 | 0 | 0 | 0 |
| seastar-1-tight-2 | 0.836 | 97.124 | 148.7 | 2.025 | 53 | 1,494 | 1 | 0 | 212,787 |
| native-4-tight-1 | 0.193 | 35.717 | 154.9 | 0.466 | 56 | 3 | 1 | 0 | 215,748 |
| native-4-room-1 | 0.247 | 57.475 | 169.0 | 0.527 | 55 | 3 | 0 | 0 | 0 |
| native-4-room-2 | 0.177 | 65.470 | 142.8 | 0.361 | 55 | 4 | 1 | 0 | 0 |
| native-4-tight-2 | 0.184 | 91.095 | 140.3 | 0.419 | 58 | 2 | 1 | 0 | 216,079 |

### Where the worst second went

Each row picks the scheduled second with the highest GET p99. The percentage is the fraction of total GET dispatch delay spent waiting for the previous reply on that connection. The longest exchange is the largest send-to-verification interval across **both** operations due that second. It may occur later under backlog. The client gap covers consecutive attempts on its lane, including the final socket call. The sampler gap is the longest step in the bracket around that exchange. Common time is the intersection of that step, the client gap and one observed interval between reactor turns. A sampler step includes the requested sleep.

The I/O column gives the full duration of the retained command with the greatest time overlap with that exchange. R, W and F mean read, write and flush. This is a timing comparison across all owners. It cannot identify which request issued the command. The command's own longest poll gap can fall partly or entirely outside the exchange. A missing overlap means none of the retained bucket peaks intersected it.

| Run | Worst second | GET p99 ms | Waiting for prior reply | Longest exchange ms | Client gap ms | Sampler gap ms | Common ms | Overlapping I/O ms | Poll gap ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| native-1-tight-1 | 58 | 340.26 | 99.99% | 79.956 | 33.464 | 33.628 | 33.284 | F 42.454 | 37.839 |
| native-1-room-1 | 51 | 333.45 | 99.89% | 144.795 | 67.986 | 70.789 | 67.640 | R 73.589 | 68.763 |
| native-1-room-2 | 9 | 301.47 | 99.99% | 12.816 | 5.359 | 8.921 | 0.000 | W 2.931 | 1.732 |
| native-1-tight-2 | 23 | 249.04 | 99.98% | 101.288 | 30.972 | 37.367 | 16.157 | W 41.443 | 22.447 |
| seastar-1-tight-1 | 3 | 1033.90 | 100.00% | 75.216 | 34.948 | 54.650 | 30.853 | W 61.606 | 54.343 |
| seastar-1-room-1 | 11 | 31.62 | 99.84% | 12.778 | 1.580 | 5.555 | 1.580 | F 5.147 | 3.461 |
| seastar-1-room-2 | 58 | 184.03 | 99.97% | 64.695 | 24.493 | 29.740 | 18.429 | R 24.868 | 18.673 |
| seastar-1-tight-2 | 45 | 112.46 | 99.96% | 58.078 | 9.851 | 12.921 | 9.851 | W 10.951 | 10.911 |
| native-4-tight-1 | 40 | 58.46 | 99.83% | 55.345 | 20.441 | 29.576 | 18.459 | R 41.665 | 20.584 |
| native-4-room-1 | 35 | 73.79 | 99.90% | 73.134 | 13.786 | 15.309 | 0.000 | W 25.893 | 7.259 |
| native-4-room-2 | 26 | 81.40 | 99.88% | 37.715 | 12.357 | 20.453 | 0.039 | R 20.079 | 6.558 |
| native-4-tight-2 | 17 | 114.43 | 99.93% | 30.440 | 4.983 | 11.461 | 4.983 | W 9.315 | 7.816 |

### Queue progress through the whole minute

Each row selects the longest command completed during the observation minute. A poll interval spans submission to the first check, consecutive starts of completion checks, or the final check to callback. Share is the largest such interval divided by the same command's duration. A poll call includes the diagnostic bookkeeping and any callbacks. The last two columns are independent maxima and may describe different events.

| Run | Longest I/O ms | Polls | Largest interval ms | Share of I/O | Longest poll call ms | Longest reactor interval ms |
|---|---:|---:|---:|---:|---:|---:|
| native-1-tight-1 | F 42.454 | 194 | 37.839 | 89.1% | 8.839 | 37.442 |
| native-1-room-1 | R 73.589 | 553 | 68.763 | 93.4% | 68.703 | 68.763 |
| native-1-room-2 | W 87.593 | 188 | 56.019 | 64.0% | 36.257 | 55.991 |
| native-1-tight-2 | W 41.443 | 245 | 22.447 | 54.2% | 14.265 | 26.147 |
| seastar-1-tight-1 | W 61.606 | 185 | 54.343 | 88.2% | 28.695 | 56.016 |
| seastar-1-room-1 | F 6.565 | 384 | 3.386 | 51.6% | 3.459 | 5.051 |
| seastar-1-room-2 | R 24.868 | 72 | 18.673 | 75.1% | 4.578 | 18.672 |
| seastar-1-tight-2 | W 10.951 | 2 | 10.911 | 99.6% | 4.897 | 15.834 |
| native-4-tight-1 | R 41.665 | 808 | 20.584 | 49.4% | 40.865 | 40.908 |
| native-4-room-1 | W 25.893 | 4,433 | 7.259 | 28.0% | 10.529 | 11.730 |
| native-4-room-2 | R 20.079 | 644 | 6.558 | 32.7% | 5.727 | 21.415 |
| native-4-tight-2 | R 18.902 | 2 | 18.885 | 99.9% | 18.620 | 19.359 |

### Independent timing

Clock second gives the wall-clock phase within a minute at the start of the largest sample gap. Run second counts from the beginning of offered traffic, starting with 1. The last three columns use the 60 longest exchanges selected one per scheduled second. Common time uses the same three intervals as in the worst-second table. Multiple connections and overlapping intervals make these counts unsuitable for estimating lost time.

| Run | Sampler gaps ≥10 ms | Max ms | Clock second | Run second | Peak exchanges ≥10 ms | Common ≥10 ms | Max common ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| native-1-tight-1 | 8 | 43.824 | 13.299 | 58 | 7 | 1 | 33.284 |
| native-1-room-1 | 9 | 70.789 | 13.449 | 52 | 6 | 1 | 67.640 |
| native-1-room-2 | 15 | 64.099 | 13.502 | 37 | 11 | 3 | 54.926 |
| native-1-tight-2 | 10 | 37.367 | 13.456 | 23 | 5 | 2 | 16.157 |
| seastar-1-tight-1 | 33 | 54.650 | 59.725 | 3 | 7 | 2 | 44.988 |
| seastar-1-room-1 | 0 | 9.738 | 24.179 | 22 | 1 | 0 | 1.698 |
| seastar-1-room-2 | 5 | 29.740 | 13.582 | 58 | 3 | 1 | 18.429 |
| seastar-1-tight-2 | 2 | 12.921 | 13.433 | 45 | 2 | 0 | 9.851 |
| native-4-tight-1 | 4 | 29.576 | 13.374 | 40 | 2 | 1 | 18.459 |
| native-4-room-1 | 4 | 15.309 | 13.403 | 35 | 1 | 0 | 2.084 |
| native-4-room-2 | 4 | 20.453 | 13.418 | 26 | 1 | 0 | 0.467 |
| native-4-tight-2 | 4 | 21.470 | 13.346 | 17 | 1 | 0 | 4.983 |

## What the results support

In ten of the twelve runs, the longest independent sample gap began between 13.29 and 13.59 seconds past a wall-clock minute, even though its position in the workload varied. That pattern also appeared in the [earlier control with no database](client-pacing.md#timing-without-towerdb). Of 47 selected exchanges lasting at least 10 ms, 11 had at least 10 ms of measured overlap across the client, reactor and sampler. None of the 720 one-second windows is excluded from the latency calculations.

In each run's worst second, at least 99.8% of GET dispatch delay was time waiting for an earlier reply. A stall on a serial connection delays later requests even when their own round trips are short. Sampling the backlog only at one-second boundaries can miss a spike that drains before the next boundary.

The first native run with no cleaning shows why a long I/O interval needs context. A 73.589 ms read included 68.763 ms between checks. The client's polling gap, one reactor interval and an independent timer step intersected for 67.640 ms. The second native run without cleaning had a 301 ms worst-second GET p99 with no such intersection in that second's selected exchange. Some delays coincide with a broader interruption in the guest. The experiment cannot assign all delays to it.

The first Seastar tight run reached a backlog of 12,346 and refused 19 SETs. Its repeat accepted all writes. In the first Seastar room run the GET p99 was 167 µs, while GET p99.9 reached 17.3 ms. In the repeat p99 rose to 10.75 ms. Seastar and the single native owner ran in different minutes, and the four-owner configuration also changes the CPU budget. Keep native as the default. Neither the pass counts nor the very slow runs can rank these runtimes on physical hardware.

For the next comparison use dedicated physical CPUs and a separate load generator. Calibrate each host with the [independent timing control](client-pacing.md#timing-without-towerdb). Repeat with and without tracing, vary the cleaner independently of target memory reservation and check both p99 and p99.9 while retaining all refusals. Use local intervals on each host and request identifiers across the network. The current clock intersection is valid only on loopback.

## Evidence and bounds

The [SPDK path](../src/nvme.cpp) uses one fixed pool of tickets per owner. The [trace](../src/progress_trace.hpp) retains 16,384 buckets of 10 ms, about 164 seconds. Turn and poll counts, maximum queue depths, command completions and publications accumulate in each bucket. Only the longest interval of each kind ending in the bucket survives. A long event can span empty buckets. The [report](../ci/progress_report.py) checks owner coverage, client and server counts, barrier counts, event timing and the recovered population. It retains the [calibration](results/docker-progress-cal.jsonl) and [minute summaries](results/docker-progress.jsonl) without keys or values.

- `windows` groups by scheduled arrival and keeps the selected overlapping intervals and CPU bracket. The [client](../tools/latency.cpp) and server use the same Linux monotonic clock. CPU times include every thread in the process. Do not compare absolute timestamps between hosts.
- `observed` groups server events by completion time on a grid aligned to the 10 ms boundary nearest the start of the minute. The signed shift is at most 5 ms. An arrival before a boundary may complete after it. The analysis intersects timestamps directly for the exchange table.
- `coverage` includes the initial population, second preload and shutdown. Final INFO can precede the last cleanup. A publication in the last turn can complete after the last sample of publication counts. The verifier allows one such difference per owner. A clean restart in a RAM namespace cannot establish survival of a power failure.

## Reproduce

Use the [Seastar fixture](runtime.md#reproduce) with at least twelve logical CPUs and memory for the target, client and server. Reserve the VM for the benchmark. The container requires no host device or external network. Each run creates a new output directory and refuses to overwrite an existing one.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh progress-cal
python3 -B ci/progress_report.py --calibration "$out" --save "$out/calibration.jsonl"
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh progress
python3 -B ci/progress_report.py "$out" --save "$out/progress.jsonl"
```

Replay the archived tables and corruption checks without SPDK or Docker with `python3 -B tests/progress_results.py`.
