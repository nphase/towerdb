# Measuring the cost of circular-log cleaning

The first [million-key mixed trial](file-cycle.md) spent 32.93 ms at GET p99. To separate cleaning work from other causes, the [comparison](../ci/cleaning_trial.py) runs the same arrivals from an identical set of four files. The [seed loader](../ci/cleaning_seed.py) writes each initial population once with grouped conditional inserts. Each trial copies its files, checks all four SHA-256 digests and opens the namespaces with the original identities. The load generator reads the entire population with owner-local MGET and checks each PTTL. Any unexpected value, deadline, key count or owner count prevents the timed run.

Four native owners use the same CPUs, TLS, AUTH, durability, expiry, packing and scheduling settings as the original run. One Linux VM hosts the client, database and SPDK AIO target. Each controller has 580,000 pages at one million keys or 9,600 pages at 16,000 keys. The scheduled phase sends 3,000 operations/s on 20 persistent connections. The 60-second run at one million keys contains 153,000 GETs and 27,000 individual SETs. The smaller pilot lasts eight seconds. Changing the cleaning trigger from 75% to 95% leaves room for all arrivals without automatic reclamation in these tests. The checker requires positive cleanup counts at 75% and zero at 95%.

The load generator verifies replies and reports the last accepted version for each key. The harness kills TowerDB, retrieves controller counters, kills the storage target and restarts both processes. It then verifies every value or expected expiry against an independent replay of the arrivals. This checks process interruption while the VM survives. Physical power loss, SSD wear, remote latency and sustained admission at high occupancy require separate tests.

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
