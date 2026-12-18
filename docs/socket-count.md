# Persistent connections at a fixed arrival rate

**Keep 20 connections as the comparison baseline.** With one million keys, 60 sockets had fewer late reads than 20 on both passes. The slowest 1% still took milliseconds to seconds. The best setting for p99 changed on repeat, and every one of the 384 one-second windows across both population sizes missed the goal.

The [target CPU trials](target-cores.md#without-owner-timing) had two stalls lasting seconds. In each, over 99.99% of total GET dispatch delay was spent waiting for previous replies on the same connection. More connections let unrelated keys proceed while those replies are outstanding. They also allow more concurrent work to reach the storage system.

## Holding arrivals constant

The [client](stream.md#comparing-independent-keys-on-more-connections) generated the same 20 logical streams in every trial. Each connection had at most one outstanding command. Splitting each stream across two or three sockets preserved key order, scheduled arrival times, versions and expirations. Two client workers drove every configuration. The [checker](../ci/socket_scaling.py) regenerates the request counts on each additional socket and verifies the same final ledger digest for each population.

Each run used a fresh, hash-checked copy of the same four [file-backed namespaces](cleaning.md#matched-trials) for its size. Four native owners served mutual TLS and AUTH. Each controller had a separate SPDK NVMe/TCP target poller. The 95% trigger excluded cleaning. Both owner recorders were off. The pilot and full series used the same Linux client and server binaries. The Linux ARM64 Docker VM shared a computer with other work. Separate functional checks ran during some setup and recovery intervals. Treat the results as local observations. No CPU or physical drive isolation was established.

The [nine runs](results/docker-socket-count.jsonl) each offered 3,000 operations/s, 85% reads and 15% durable writes. The three 16,000-key pilots lasted eight seconds each. Six million-key trials ran for one minute each in forward and reverse order. A late GET took at least 250 µs from scheduled arrival to verified reply. Peak backlog counts unfinished requests at one-second boundaries. Drain measures time to finish after the schedule ended.

## Results in run order

Dispatch runs from scheduled arrival until send. Reply runs from send to validated response. The two p99 values can describe different requests. The second table divides both wait components by **all** GETs. Target mean write time excludes separate flush commands.

| Keys | Sockets | GET p50 ms | GET p99 ms | Dispatch p99 ms | Reply p99 ms | SET p99 ms | Late GETs | Peak backlog | Drain ms | Refused |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 16,000 | 20 | 0.141 | 3.072 | 0.011 | 1.989 | 7.471 | 4,341 | 31 | 0.000 | 0 |
| 16,000 | 40 | 0.144 | 241.959 | 235.143 | 7.291 | 263.979 | 5,367 | 477 | 0.000 | 0 |
| 16,000 | 60 | 0.139 | 3.547 | 0.010 | 2.478 | 7.782 | 4,913 | 2 | 0.000 | 0 |
| 1,000,000 | 20 | 0.143 | 38.011 | 34.472 | 2.564 | 47.841 | 44,228 | 33 | 0.000 | 0 |
| 1,000,000 | 40 | 0.142 | 3.273 | 0.009 | 2.462 | 9.421 | 42,010 | 33 | 0.000 | 0 |
| 1,000,000 | 60 | 0.147 | 2.736 | 0.009 | 2.265 | 7.995 | 42,913 | 5 | 0.000 | 0 |
| 1,000,000 | 60 | 2.077 | 1696.596 | 1684.013 | 50.659 | 1723.859 | 133,357 | 3,784 | 1821.254 | 0 |
| 1,000,000 | 40 | 2.564 | 59.310 | 52.494 | 20.775 | 75.629 | 142,581 | 160 | 22.755 | 0 |
| 1,000,000 | 20 | 903.873 | 2856.321 | 2852.127 | 29.262 | 2864.710 | 151,907 | 6,778 | 2627.439 | 0 |

| Keys | Sockets | GETs waiting for GET | GETs waiting for SET | Mean wait µs | Other dispatch µs | Mean reply µs | Flushes | Target mean write µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 16,000 | 20 | 103 | 44 | 58.75 | 1.66 | 295.05 | 7,608 | 117.3 |
| 16,000 | 40 | 900 | 221 | 7,575.27 | 9.00 | 666.90 | 7,440 | 157.6 |
| 16,000 | 60 | 70 | 32 | 78.32 | 2.11 | 366.22 | 7,622 | 118.6 |
| 1,000,000 | 20 | 2,436 | 698 | 1,410.22 | 2.90 | 363.05 | 56,858 | 137.1 |
| 1,000,000 | 40 | 559 | 264 | 86.73 | 1.57 | 343.15 | 57,106 | 131.4 |
| 1,000,000 | 60 | 406 | 182 | 74.59 | 3.85 | 354.26 | 57,160 | 129.5 |
| 1,000,000 | 60 | 24,418 | 12,884 | 76,361.94 | 6.72 | 3,898.36 | 43,790 | 759.2 |
| 1,000,000 | 40 | 21,595 | 17,869 | 3,735.93 | 6.38 | 2,733.80 | 41,886 | 861.3 |
| 1,000,000 | 20 | 121,238 | 26,281 | 935,200.10 | 15.76 | 3,958.79 | 38,976 | 885.5 |

The clearest benefit came on the first pass. With 20 sockets, GET p99 was 38.01 ms and dispatch p99 was 34.47 ms. With 60, GET p99 was 2.74 ms and dispatch p99 fell below 9 µs. Send-to-reply p99 still exceeded 2 ms.

All three configurations deteriorated on the reverse pass. With 60 sockets, GET p99 reached 1.697 seconds and send-to-reply p99 exceeded 50 ms. With 40 sockets, scheduled p99 was much lower at 59.31 ms, yet more reads missed the 250 µs deadline. Reducing the number of late reads and reducing the longest stalls can favor different settings.

Across 306,000 million-key GETs per setting, 20 sockets had 196,135 late reads, 40 had 184,591 and 60 had 176,270. The 60-socket reduction relative to 20 was 10.1%. Mean target write time rose from 129–137 µs to 759–886 µs between passes. These observations cannot establish what caused the slowdown. The next comparison needs an independent load client and storage host, with target write and flush stalls recorded alongside the client's backlog.

All nine trials checked the population before traffic and after killing the server and restarting storage. All 6,048,000 final key checks matched. The device counters showed two flushes for each committed generation and zero bytes written during recovery. The [regression test](../tests/socket_results.py) verifies the table, counters, workload and order.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with at least twelve allowed CPUs and 20 GB of disposable space for a baseline and its copy. Run serially. The baseline and its copies stay inside the container. A disposable Docker volume can also provide the scratch space.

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
    for trial in s20 s40 s60 m20a m40a m60a m60b m40b m20b; do
      case "$trial" in s*) seed=small ;; *) seed=million ;; esac
      sockets=${trial:1:2}
      run=/out/cycle-match-links-$trial
      python3 -B /src/ci/cleaning_trial.py /tmp/$seed "$run" 95 --no-owner-watch --target-cores 4 --clients "$sockets"
      cat "$run/verified.json" >> /out/sockets.jsonl
    done'
python3 -B ci/socket_scaling.py "$out/sockets.jsonl"
```
