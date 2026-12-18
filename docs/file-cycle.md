# Mixed updates and expiry on four file-backed controllers

**All 180,000 requests completed at one million keys. GET p99 was 32.93 ms.** The client scheduled 153,000 reads and 27,000 durable writes over one minute. After stopping both processes, the checker verified 998,331 live values and 1,669 expected expiries. Every second missed the 250 µs read target. The shorter trials use a different file size and duration. They test the procedure and the reporting correction.

| INFO | Keys | GET p50 ms | GET p99 ms | GET p99.9 ms | SET p99 ms | Late GETs | Slow seconds | Peak backlog | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Prior | 16,000 | 0.514 | 6.881 | 42.205 | 15.614 | 15,687 | 8/8 | 6 | 0 |
| Prior | 1,000,000 | 1.029 | 32.932 | 115.868 | 42.533 | 145,178 | 60/60 | 242 | 0 |
| Publisher | 16,000 | 319.291 | 713.032 | 796.918 | 724.566 | 20,254 | 8/8 | 1,417 | 0 |
| Prior | 16,000 | 695.206 | 1904.214 | 1971.323 | 1912.603 | 20,199 | 8/8 | 4,667 | 0 |
| Publisher | 16,000 | 767.558 | 4190.110 | 4471.128 | 4219.470 | 20,259 | 8/8 | 6,544 | 0 |
| Publisher | 16,000 | 1272.971 | 2646.606 | 2814.378 | 2654.994 | 20,182 | 8/8 | 5,850 | 0 |
| Prior | 16,000 | 358.089 | 1583.350 | 1755.316 | 1585.447 | 20,267 | 8/8 | 2,179 | 0 |
| Prior | 16,000 | 1690.305 | 3418.358 | 3514.827 | 3430.941 | 20,393 | 8/8 | 7,510 | 0 |
| Reader | 16,000 | 382.730 | 1130.365 | 1285.554 | 1145.045 | 20,184 | 8/8 | 2,502 | 0 |
| Reader | 16,000 | 0.519 | 6.283 | 37.159 | 14.762 | 15,587 | 8/8 | 6 | 0 |
| Prior | 16,000 | 0.570 | 10.158 | 27.918 | 19.431 | 16,110 | 8/8 | 9 | 0 |

A late read took at least 250 µs from scheduled arrival to verified reply. Slow seconds count windows where GET p99 reached that threshold. Backlog samples count unfinished operations at each second boundary.

## What took time

In the million-key run **145,178 of 153,000 GETs** were late. Dispatch p99 was 29.82 ms. From send to reply, p99 was 7.77 ms. The two percentiles can refer to different requests. In total the client spent 248.52 of 248.83 cumulative seconds of dispatch delay waiting on previous replies on the same connection. The sum spans 20 connections. On 120,451 late GETs, the send-to-reply interval alone exceeded the threshold while dispatch remained below it. The [follow-up comparison](cleaning.md#matched-trials) measures storage and socket progress with and without cleaning on the same initial images. Even eliminating the entire dispatch delay would leave a large latency problem.

The last second ended with 12 requests outstanding. They drained in 10.70 ms. There were 1,689 expiring writes, 117 reads of versions with deadlines and 116 misses. An overwrite can replace a deadline before verification. The checker uses the last accepted version for each key.

## Storage traffic and recovery

The million-key preload took 203.00 seconds. The 142,871 conditional groups occupied 1,717,973 data pages. Adding one descriptor per group and four initial pages gives exactly the 1,860,848 pages reported before timing. The last `INFO` recorded 18,092 cleaning commits and 2,123,728 total pages written. The controllers counted 2,123,756 pages (8,698,904,576 bytes) through server termination. One additional generation was visible on reopen, which took 12.705 seconds from launching TowerDB to readiness with the target already online. The controller counters recorded zero writes across reopen and verification.

The original 16,000-key pilot reported 5,943 cleanups in aggregate and 5,944 across the individual owners. At that point `INFO` read the totals first and reread the individual owners while formatting the response. The aggregate accounted for generation 11,673. Recovery found generation 11,674. The [server](../src/server.cpp) now samples the individual counters once per owner, before formatting any detail. The reader retries up to twice if the generation changes or the two cleaning counts disagree. Shared values such as key counts and forwarded requests come from the same observation for totals and details. Counters can still advance during the sample. The checker requires exact agreement on both revised builds. In older samples both counts must fit between the last reported generation and recovery.

## Comparing the reporting changes

The first three rows show the original pilot, the million-key run and the small pilot repeated with [double-buffered publication](https://github.com/nphase/towerdb/commit/1cf9d68a155395e4b07518439d4ee8a3f5d2acd1). The third run reached 713 ms GET p99. Its preload took 7.09 seconds, compared with 2.86 in the original pilot. We then held the client and configuration fixed and reversed the order within each comparison. All runs used fresh files.

- **Publisher.** The previous server measured 1.90 and 1.58 seconds GET p99. Publishing two alternating sets of counters on the request path measured 4.19 and 2.65 seconds. This pair of comparisons raised a regression concern. We removed the publisher experiment.
- **Reader.** Sampling on the `INFO` path alone measured 1.13 seconds and 6.28 ms. The same prior build measured 3.42 seconds and 10.16 ms on either side. Both versions ran much faster in the second pair. Preload times also dropped from 6.72–6.85 seconds to 3.08–3.52 seconds. Reclamation counts matched exactly in both reader trials, with 1,778 and 5,877 cleanups.

The same prior server produced markedly different results across trials. In each of the ten smaller runs the verifier found the same final versions. All eleven trials accepted every scheduled operation. Several runs built a large queue under load. They do not establish which part of the virtualized storage stack or the server caused it. No latency improvement is claimed for the reporting change.

## Method

In the table, Prior is [b5f74b5](https://github.com/nphase/towerdb/commit/b5f74b5cd080471c7f393ce59a3ad2b6e66de553), Publisher is the intermediate experiment and Reader is the version selected for the main branch.

The [harness](../ci/file_cycle_trial.py) creates four new Linux files, each exported by one SPDK AIO namespace over loopback NVMe/TCP. The small test allocates 9,600 pages per owner and the large one 580,000. Each page is 4 KiB. One ARM64 Linux VM hosts all components. Four native storage owners use CPUs 2, 4, 6 and 8. The target uses CPU 1, the harness CPU 9 and the client CPUs 10 and 11. The server uses durable acknowledgment, direct mutual TLS, AUTH, no TowerDB value cache, the circular log with a 75% cleaning trigger, asynchronous expiry and packed reclamation.

The [optional grouped preload](server.md) uses eight connections to insert pairs with `MSETNX` before timing starts. Each worker walks every eighth key and groups up to seven keys on one owner. The [independent checker](../ci/file_cycle_report.py) routes keys, packs records and reconciles every group and page with the server's first report. Each owner starts with one metadata page and publishes a descriptor for every accepted group. The `initial` data in the [results](results/docker-file-cycle.jsonl) gives the grouped data pages. The replay's `model.pages` gives the corresponding count for individual records.

The [streaming client](stream.md) then sends 3,000 scheduled operations per second on 20 persistent connections. The [85/15 workload](cycle.md) rotates writes across lanes and uses 8, 64 and 256-byte keys paired with 1, 4 and 8 KiB values. Every sixteenth group of three scheduled writes receives a 100 ms expiry. The test stops on an unexpected response. Capacity errors are recorded separately. After all replies arrive, the harness samples `INFO`, kills TowerDB, reads the four controller counters and kills the target. It reopens the same files with stable namespace IDs, waits for expiring writes to age out before verification and reads every key in owner-local batches of up to 32. The expected version of each key comes from [replaying the scheduled writes](../ci/cycle_ledger.py) and excluding refused ones.

These tests cover process loss with the VM still running. All four files share the underlying storage. They provide no measurement of physical power-loss safety, NAND wear or separate-host network latency.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with CPUs 0 through 11 available and at least 10 GB of free Docker scratch space for the large run, plus build and log space. The container uses its own temporary images and no physical devices. Keep the output directory for the raw client logs. The full trial can take several minutes.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j3 --target towerd latency
    python3 -B /src/ci/file_cycle_trial.py /out/cycle-small
    python3 -B /src/ci/file_cycle_trial.py /out/cycle-large --million'
cat "$out/cycle-small/verified.json" "$out/cycle-large/verified.json" > "$out/rows.jsonl"
python3 -B ci/file_cycle_report.py "$out/rows.jsonl"
```

To repeat the build comparison, place an archive of `b5f74b5` in the output directory before running Docker. Build the old server separately and use the same new client for all trials. Use the same image, shell exports and working directory as above. The comparison used `-DTOWER_SEASTAR=ON` in both build directories with the native `towerd` executable. The client and verifier come from the current revision.

```sh
mkdir "$out/info-src"
git archive b5f74b5 | tar -xf - -C "$out/info-src"
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j3 --target towerd latency
    cmake -S /out/info-src -B /out/info-old -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/info-old -j4 --target towerd
    ln -s /out/build/latency /out/info-old/latency
    for arm in old1 new1 new2 old2; do
      case "$arm" in
        old*) cd /out/info-old; flags=--legacy-info ;;
        *) cd /out/build; flags= ;;
      esac
      python3 -B /src/ci/file_cycle_trial.py "/out/cycle-file-$arm" $flags
    done'
```

The [stored evidence](results/docker-file-cycle.jsonl) also includes the smaller repeat and both four-run comparisons. To reproduce the Publisher comparison, build the server from `1cf9d68` in a separate directory and use the same client with it. Check all retained rows with `python3 -B tests/file_cycle_results.py`.
