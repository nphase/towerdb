# Measuring the cost of circular-log cleaning

The first [million-key mixed trial](file-cycle.md) spent 32.93 ms at GET p99. To separate cleaning work from other causes, the [comparison](../ci/cleaning_trial.py) runs the same arrivals from an identical set of four files. The [seed loader](../ci/cleaning_seed.py) writes each initial population once with grouped conditional inserts. Each trial copies its files, checks all four SHA-256 digests and opens the namespaces with the original identities. The load generator reads the entire population with owner-local MGET and checks each PTTL. Any unexpected value, deadline, key count or owner count prevents the timed run.

Four native owners use the same CPUs, TLS, AUTH, durability, expiry, packing and scheduling settings as the original run. One Linux VM hosts the client, database and SPDK AIO target. Each controller has 580,000 pages at one million keys or 9,600 pages at 16,000 keys. The scheduled phase sends 3,000 operations/s on 20 persistent connections. The 60-second run at one million keys contains 153,000 GETs and 27,000 individual SETs. The smaller pilot lasts eight seconds. Changing the cleaning trigger from 75% to 95% leaves room for all arrivals without automatic reclamation in these tests. The checker requires positive cleanup counts at 75% and zero at 95%.

The load generator verifies replies and reports the last accepted version for each key. The harness kills TowerDB, retrieves controller counters, kills the storage target and restarts both processes. It then verifies every value or expected expiry against an independent replay of the arrivals. This checks process interruption while the VM survives. Physical power loss, SSD wear, remote latency and sustained admission at high occupancy require separate tests.

## Matched trials

Each row in the [retained data](results/docker-cleaning.jsonl) is one complete run. The two 16,000-key pilots preceded the four million-key runs. On each size the controller identities, image hashes, startup reads and expected final versions matched. The 95% setting is a control for this specific duration and geometry. Using up more free space before cleaning can leave too little time to find stale records during sustained writes.

A late GET took at least 250 µs from scheduled arrival to verified reply. Peak backlog counts unfinished requests at the busiest one-second boundary. The first 20 seconds at one million keys contain 51,000 GETs. The final 40 contain 102,000. Dispatch measures time until send. The send-to-reply interval includes server and storage time. Percentiles from separate intervals cannot be added.

Controller traffic counts all bytes written after opening the restored files through server termination. The denominator for bytes per input byte includes key and value bytes for accepted timed SETs. Initial loading, controller metadata below the target, device caching and NAND wear are outside the ratio. Cleanup counts come from the last `INFO` before termination. The [owner recorder](owner-watch.md) captures loop phases and storage commands lasting at least 5 ms. Long check gaps count slow commands with at least one gap of 5 ms or more between checks, including submission and final completion. Poll phases include intentional waiting. Timings use the same Linux monotonic clock and the recorder covers the scheduled interval.

| Keys | Trigger | GET p50 ms | GET p99 ms | GET p99.9 ms | SET p99 ms | Late GETs | Peak backlog | Refused |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 16,000 | 75% | 0.535 | 4.186 | 11.338 | 13.042 | 15,883 | 5 | 0 |
| 16,000 | 95% | 0.210 | 374.866 | 418.906 | 382.206 | 9,586 | 525 | 0 |
| 1,000,000 | 75% | 0.526 | 25.362 | 119.013 | 36.962 | 109,239 | 22 | 0 |
| 1,000,000 | 95% | 0.238 | 33.686 | 171.442 | 43.123 | 74,329 | 162 | 0 |
| 1,000,000 | 95% | 0.244 | 5.161 | 72.221 | 11.846 | 75,251 | 78 | 0 |
| 1,000,000 | 75% | 739.246 | 23119.004 | 23790.092 | 23152.558 | 151,394 | 40,230 | 0 |

| Keys | Trigger | Cleanups | Controller writes MB | Bytes per input byte | Slow reads / writes / flushes | Long check gaps | Long phases | Longest phase ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 16,000 | 75% | 6,017 | 280.26 | 16.82 | 10 / 2 / 3 | 0 | 1 | 10.827 |
| 16,000 | 95% | 0 | 45.12 | 2.71 | 313 / 68 / 51 | 27 | 59 | 37.575 |
| 1,000,000 | 75% | 26,754 | 1449.95 | 11.81 | 667 / 159 / 87 | 21 | 35 | 11.927 |
| 1,000,000 | 95% | 0 | 341.49 | 2.78 | 2,545 / 584 / 476 | 41 | 128 | 38.056 |
| 1,000,000 | 95% | 0 | 344.81 | 2.81 | 336 / 33 / 47 | 15 | 18 | 17.061 |
| 1,000,000 | 75% | 9,866 | 702.37 | 5.72 | 10,653 / 4,125 / 1,072 | 11 | 638 | 52.543 |

| Run at 1M keys | Trigger | Late GETs in first 20 s | Late GETs in last 40 s | Worst second p99 ms | Dispatch p99 ms | Send to reply p99 ms |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 75% | 20,193 | 89,046 | 138.674 | 22.839 | 4.628 |
| 2 | 95% | 27,312 | 47,017 | 197.132 | 30.245 | 6.513 |
| 3 | 95% | 23,140 | 52,111 | 100.794 | 1.188 | 2.490 |
| 4 | 75% | 49,892 | 101,502 | 23890.756 | 23119.004 | 47.186 |

### Before cleaning can start

The [independent calculation](../ci/cleaning_report.py) starts each owner with its measured data pages. It charges every scheduled SET a separate extent and every expiring SET an immediate tombstone page, even if a later overwrite will supersede it. A packed group cannot require more pages than the separate records. The two descriptor slots, wrap allowance and relocation reserve leave 579,993 eligible pages on each large namespace. Metadata updates reuse the fixed slots.

At 75%, the earliest possible trigger is **22.203 seconds** into the scheduled stream. The verifier checks the first 20 one-second intervals using each window's end plus its maximum GET latency. Every one of those reads finished before automatic cleaning could start. At 95%, even the upper bound on page demand never reaches the trigger. Time after 20 seconds includes some activity before the first cleanup.

**Cleaning increased controller traffic. It cannot explain the entire latency problem.** The two controls wrote 341–345 MB compared with 702–1,450 MB at 75%. Both controls had fewer late reads in the last 40 seconds. But even before cleaning was possible, 20,193 to 49,892 of 51,000 GETs missed the deadline. All 240 one-second windows at one million keys exceeded the p99 target. Moving the trigger later would postpone work while reducing the space available to absorb a burst.

The first pair saw GET p99 rise from 25.362 to 33.686 ms when cleaning was avoided. In the reverse pair the control reached 5.161 ms and the run with cleaning reached **23.119 seconds**. The latter accumulated 40,230 outstanding arrivals at one boundary. Its dispatch p99 also reached 23.119 seconds. On the same run, send-to-reply p99 reached 47.186 ms. The queue extended the impact of slow replies to later requests. The wide spread before cleaning and the two different directions rule out a reliable estimate of a p99 improvement from this comparison.

All 768,000 commands across the six trials completed. Verification after process loss covered 4,032,000 key states across repeated populations, with zero controller writes during each verification. These trials used the original native executable before adding the optional pause below. The reproduction uses the current build with that option off.

## Delay between automatic slices

The optional [reactor setting](server.md) lets the next automatic cleanup slice wait after the preceding one publishes. A slice scans up to four source extents. It still finishes every write and both barriers before retiring its source pages. The delay uses the reactor's monotonic clock. The cleaner yields with no pending storage operations and keeps an idle wakeup deadline. An explicit checkpoint, a due expiry, the normal maintenance tick or low space can take precedence. At low space the owner uses the same conservative estimate as [scaled cleaning](prefix.md) with a 256-byte key and 8 KiB value.

The [virtual-clock tests](../tests/reactor.cpp) hold the clock fixed while issuing a SET and a dependent GET. They check that the next slice becomes runnable at the deadline, that a due expiry advances independently and that pressure never waits for the timer. The pressure cases include both a reclaimable extent and a fully live log. A delay can defer necessary work and leave less free space later. It is off by default.

## Idle progress

The [idle drill](../ci/cleaning_idle.py) uses a single owner and a fresh 4,096-page namespace. It loads 1,022 full 8 KiB values in 146 groups. One final SET crosses the 75% trigger. After the ACK the harness polls a separate target management socket without issuing database commands. It checks for exactly 6,542 page writes including setup, data, descriptors and relocation. The all-live pass must finish using only the runtime's own timers.

Both native and Seastar completed all 256 cleanup publications with the 4 ms pause enabled. After killing both processes, the native server reopened generation 404 in each trial and verified all 1,023 values without writing. The [recorded times](results/docker-cleaning-idle.jsonl) include management polling and scheduling. These are progress checks. Seastar used the POSIX timer fallback without real-time scheduling in the container.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with CPUs 0 through 11 and at least 20 GB of disposable space for the seed and one copy in addition to the build. The following uses container-local temporary images and no physical devices. Keep the output directory for the raw logs. Run the comparisons serially.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j4 --target latency towerd towerd_seastar
    python3 -B /src/ci/cleaning_idle.py > /out/idle.jsonl
    python3 -B /src/ci/cleaning_seed.py /tmp/small
    python3 -B /src/ci/cleaning_seed.py /tmp/million --million
    for name in s75 s95 m75a m95a m95b m75b; do
      case "$name" in s*) seed=small ;; m*) seed=million ;; esac
      case "$name" in *75*) trigger=75 ;; *95*) trigger=95 ;; esac
      python3 -B /src/ci/cleaning_trial.py /tmp/$seed /out/cycle-match-$name $trigger
      cat /out/cycle-match-$name/verified.json >> /out/cleaning.jsonl
    done'
python3 -B ci/cleaning_report.py "$out/cleaning.jsonl"
```
