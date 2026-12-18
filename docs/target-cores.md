# Sharing an NVMe/TCP target across four controllers

**Four target cores reduced late GETs by 40.2% in the instrumented million-key comparison.** Across two trials per setting, 139,594 of 306,000 GETs were late with one target core and 83,446 with four. Even the fastest million-key run had GET p99 of 2.515 ms against the 250 µs deadline. Every one-second window missed the goal.

## What changed

The [earlier measurements](cleaning.md#timing-storage-commands) found that most slow storage reads had no long gap between checks by the owner. In the SPDK 25.05 fixture the [AIO backend](https://github.com/spdk/spdk/blob/v25.05/module/bdev/aio/bdev_aio.c) calls `fsync` synchronously for a flush. With one poller, time inside that call can affect all four controllers. The [driver](../ci/cleaning_trial.py) varies the target CPU mask while keeping TowerDB on CPUs 2, 4, 6 and 8. The control process uses CPU 9 and the two client workers run on CPUs 10 and 11. The server and target are separate processes in one Linux ARM64 Docker VM.

- With mask `0x2`, one poll group on CPU 1 has all four I/O queue pairs.
- With mask `0xaa`, CPUs 1, 3, 5 and 7 each have one poll group with one I/O queue pair.

The harness maps `nvmf_get_stats` poll group names to CPUs from `framework_get_reactors`. It checks all four admin and I/O queues before preload verification, then checks placement and cumulative commands again after the server exits. These management calls stay outside the arrival schedule. The four-core setting consumes three additional polling CPUs. This is a target configuration experiment. It does not change the number of database owners or the client concurrency.

## Results with owner timing

The [retained runs](results/docker-target-cores.jsonl) used the same [server and client binaries](https://github.com/nphase/towerdb/commit/9539ec00a98b5ed29f22cb72fdde4af333267f7f) throughout. The two 16,000-key pilots lasted eight seconds. The four one-minute million-key runs used the order one, four, four, one. Each run restored the same four files for its size, verified every initial value and TTL, then drove 3,000 scheduled operations/s over 20 persistent authenticated TLS connections. The 85/15 mix includes 100 ms expirations and durable SETs. The [page bound](cleaning.md#before-cleaning-can-start) excludes automatic cleaning throughout the schedule at the 95% trigger. The final counts also show zero cleaning.

| Keys | Cores | GET p50 ms | GET p99 ms | GET p99.9 ms | Send to reply p99 ms | SET p99 ms | Late GETs | Peak backlog | Drain ms | Refused |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 16,000 | 1 | 0.170 | 4.760 | 16.876 | 3.592 | 10.764 | 8,428 | 61 | 0.000 | 0 |
| 16,000 | 4 | 0.135 | 2.114 | 7.930 | 1.903 | 7.799 | 3,973 | 12 | 13.591 | 0 |
| 1,000,000 | 1 | 0.189 | 3.105 | 76.939 | 2.114 | 7.897 | 65,909 | 25 | 1.144 | 0 |
| 1,000,000 | 4 | 0.152 | 2.515 | 35.717 | 2.030 | 6.947 | 41,178 | 2 | 0.000 | 0 |
| 1,000,000 | 4 | 0.143 | 3.731 | 66.716 | 2.130 | 10.109 | 42,268 | 241 | 0.000 | 0 |
| 1,000,000 | 1 | 0.238 | 21.266 | 94.634 | 2.982 | 28.606 | 73,685 | 78 | 0.000 | 0 |

| Keys | Cores | Target reads | Writes | Flushes | Mean read µs | Mean write µs | NVMe completions per poller after opening |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 16,000 | 1 | 67,555 | 7,604 | 7,580 | 89.8 | 113.7 | 82,739 |
| 16,000 | 4 | 67,558 | 7,624 | 7,616 | 132.2 | 90.3 | 19,894 / 20,729 / 21,249 / 20,926 |
| 1,000,000 | 1 | 2,899,526 | 57,239 | 57,168 | 148.3 | 119.5 | 3,013,933 |
| 1,000,000 | 4 | 2,899,527 | 57,249 | 57,192 | 155.7 | 128.7 | 751,904 / 754,772 / 753,619 / 753,673 |
| 1,000,000 | 4 | 2,899,527 | 57,199 | 57,106 | 162.5 | 130.0 | 751,919 / 754,704 / 753,603 / 753,606 |
| 1,000,000 | 1 | 2,899,526 | 57,036 | 56,876 | 155.4 | 130.6 | 3,013,438 |

| Keys | Cores | Complete seconds | Reads ≥250 µs / total | Writes ≥250 µs / total | Flushes ≥250 µs / total | Long read check gaps |
|---:|---:|---:|---:|---:|---:|---:|
| 16,000 | 1 | 7 | 6,561 / 21,083 | 585 / 6,648 | 5,456 / 6,625 | 24 |
| 16,000 | 4 | 7 | 2,917 / 21,062 | 302 / 6,678 | 5,600 / 6,674 | 17 |
| 1,000,000 | 1 | 59 | 56,052 / 178,527 | 5,227 / 56,284 | 45,902 / 56,216 | 190 |
| 1,000,000 | 4 | 59 | 30,715 / 178,528 | 6,585 / 56,290 | 47,262 / 56,234 | 282 |
| 1,000,000 | 4 | 59 | 32,374 / 178,527 | 5,749 / 56,240 | 49,126 / 56,147 | 236 |
| 1,000,000 | 1 | 59 | 61,734 / 178,520 | 6,217 / 56,076 | 44,738 / 55,917 | 229 |

The target counts subtract the baseline observed after initial open from the counters after server termination. They include preload verification, scheduled traffic and drain. The block-device means divide summed latency ticks by command count and tick rate. The reads include many checks before timing. These means cannot stand in for the client p99. Poller totals appear in ascending CPU order. The [checker](../ci/target_scaling.py) subtracts the block-device reads and writes from the change in completed NVMe commands. This workload issues no other I/O commands besides flushes, and the difference matched two flushes per new publication.

The [owner counters](owner-watch.md#counting-commands-at-the-get-deadline) include only complete clock seconds inside scheduled traffic. Within those seconds late storage reads fell from 117,786 to 63,089 across the two million-key runs per setting. Slow flushes rose from 90,640 to 96,388. Giving more queues their own poller helped reads in these samples. It did not make individual flushes consistently faster. A shared filesystem and virtualized transport remain possible sources of stalls. This comparison cannot predict direct PCIe performance.

All 768,000 requests completed with zero refusals. Each run killed the database and storage service, then reopened on one target core and verified all final values and expected expirations. The checks covered 4,032,000 key states across repeated populations and recorded no controller writes during recovery. The control machine, VM and filesystem stayed powered.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with at least twelve allowed CPUs and 20 GB of disposable space for one baseline and its copy. Use an empty results directory and run serially. The container has no external network or physical devices.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j4 --target latency towerd
    python3 -B /src/ci/cleaning_seed.py /tmp/small
    python3 -B /src/ci/cleaning_seed.py /tmp/million --million
    for name in poll-s1 poll-s4 poll-m1a poll-m4a poll-m4b poll-m1b; do
      case "$name" in poll-s*) seed=small ;; *) seed=million ;; esac
      case "$name" in *1*) cores=1 ;; *) cores=4 ;; esac
      python3 -B /src/ci/cleaning_trial.py /tmp/$seed /out/cycle-match-$name 95 --owner-timing --target-cores $cores
      cat /out/cycle-match-$name/verified.json >> /out/cores.jsonl
    done'
python3 -B ci/target_scaling.py "$out/cores.jsonl"
```
