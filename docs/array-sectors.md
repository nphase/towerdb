# Reading fewer sectors during recovery checks

**The million-key audit read 56.4% fewer bytes with the same 877,451 device commands.** Every recovered value and expiry agreed. The improvement applies to the verification scan after startup. Replay still reads full pages. Under live 85/15 traffic, one of four runs met the 250 µs scheduled GET p99 goal and every run missed it in at least one second. Keep both options off by default.

[A larger interruption test](ten-million.md) checked ten million mixed records on each of four fresh opens. Parallel scans moved about 55.6% fewer bytes with shorter transfers. Host resource pressure precludes a speed comparison.

## How packed records share one transfer

Enable [`--async-mget`](async-mget.md) and [`--sector-gets`](sector-gets.md) together on an uncached SPDK reactor. The [array reader](../src/async_mget.hpp) handles both `MGET` and [`TOWER.MGETPTTL`](paired-reads.md). The native server supports multiple owners and the Seastar adapter supports one.

1. Plan at most 16 keys at a time against one sealed index and one expiry timestamp. Round each candidate's offset down and its [end hint](../src/record_location.hpp) up to a logical sector.
2. Group candidates with the same first block and page count. Before submission, extend the read from the earliest rounded start to the latest rounded end. This includes any gaps. Two keys can require a full page together even when each would take a short read alone. Reversing their order has no effect on the span.
3. Submit one command per group using the existing slot limit. Verify the completed size, then check each record's length, checksum, key and expiry independently. A collision advances only that key to the next candidate. Partial transfers bypass the page cache. A failed check cannot emit a partial array.
4. Count the transfer once in `mget_reads` and the submitted bytes once in `mget_read_bytes`. The subset using fewer bytes counts toward `mget_trimmed_reads`. The difference from full pages for those commands goes into `mget_bytes_saved`. Sharing avoids whole commands and is counted separately in `mget_shared`.

There is no new batching delay, on-disk field, durability setting or per-key allocation. Inline arrays and 4 KiB devices keep full-page reads. Separate ordinary GETs can [share a request](shared-gets.md) only when their already submitted ranges match.

## Recovery after interrupted writes

The [fixture](../ci/sparse_epoch_trial.py) used four RAM-backed SPDK NVMe/TCP controllers with 512-byte sectors in both modes. A native server with four owners ran circular logs, the word index and [page-limited cleanup](page-reclaim.md). The workload used 256-byte keys and 128-byte, 512-byte and 8 KiB values. It scheduled 16,000 commands per second over 16 mutually authenticated TLS connections at pipeline depth 16. The server was killed during traffic. Each interruption left 256 commands without replies.

- The [65,536-key pilot](results/array-sectors/pilot/result.json) recorded 112,035 replies in seven completed windows, including 16,789 acknowledged SETs covering 14,797 distinct keys. All 38 pending SETs retained the previous value.
- The [1,048,576-key run](results/array-sectors/full/result.json) recorded 1,010,491 replies in 63 completed windows, including 151,589 acknowledged SETs covering 141,174 distinct keys. All 36 pending SETs retained the previous value.

For each population the target restarted over the original files. Eight fresh server processes recovered the same owner state and left all four image hashes unchanged. The target recorded zero writes during these reopens. Every pass checked all keys against the client ledger. The [verifier](sparse-scan.md) used paired reads for settled keys, then a separate GET and PTTL for each key with a pending SET. These are process interruption tests. Physical power loss and 100 billion live records remain untested.

| Run | Workers | Path | Scan s | Device reads | Device bytes | Shorter array reads | Array bytes saved |
|---|---:|---:|---:|---:|---:|---:|---:|
| pilot | 1 | Pages | 0.951 | 56,847 | 237,039,616 | 0 | 0 |
| pilot | 1 | Sectors | 0.919 | 56,847 | 98,287,104 | 56,351 | 138,650,624 |
| pilot | 1 | Sectors | 0.828 | 56,847 | 98,287,104 | 56,351 | 138,650,624 |
| pilot | 1 | Pages | 0.878 | 56,847 | 237,039,616 | 0 | 0 |
| pilot | 32 | Pages | 0.270 | 56,872 | 237,142,016 | 0 | 0 |
| pilot | 32 | Sectors | 0.208 | 56,872 | 98,307,584 | 56,352 | 138,732,544 |
| pilot | 32 | Sectors | 0.171 | 56,872 | 98,307,584 | 56,352 | 138,732,544 |
| pilot | 32 | Pages | 0.175 | 56,872 | 237,142,016 | 0 | 0 |
| full | 1 | Pages | 19.984 | 877,451 | 3,661,148,160 | 0 | 0 |
| full | 1 | Sectors | 13.663 | 877,451 | 1,596,869,120 | 869,381 | 2,064,185,344 |
| full | 1 | Sectors | 13.554 | 877,451 | 1,596,869,120 | 869,381 | 2,064,185,344 |
| full | 1 | Pages | 14.258 | 877,451 | 3,661,148,160 | 0 | 0 |
| full | 32 | Pages | 2.742 | 878,219 | 3,664,293,888 | 0 | 0 |
| full | 32 | Sectors | 2.230 | 878,304 | 1,597,880,320 | 870,413 | 2,066,668,032 |
| full | 32 | Sectors | 2.253 | 878,210 | 1,597,365,760 | 870,261 | 2,066,797,568 |
| full | 32 | Pages | 7.071 | 878,069 | 3,663,679,488 | 0 | 0 |

Each row excludes target discovery and startup. Startup accounted for another 713,695,232 bytes on each million-key pass. The one-worker scans used identical batches. On the larger image there were 877,379 array reads, 171,204 shared results, 43 collision retries and 72 reads for pending keys. Shortening arrays saved 2,064,185,344 bytes and the 36 ordinary GETs saved another 93,696. PTTL read full pages. With 32 workers the assignment of keys to batches can vary. The different read counts reflect that grouping. All timings include guest scheduling effects.

## Native and Seastar

The [socket test](../tests/runtime_array_sectors.py) packed three short values on one page and placed an 8 KiB value after a 3,800-byte value. It checked duplicates, a missing key, both array formats, reversed key order and two identical remaining lifetimes for a live key. Acknowledged markers had to survive a process kill and reopen on the other runtime. [All eight runs](results/array-sectors/sockets.jsonl) and the final Seastar reopen passed. Across the two measured arrays per run, both runtimes issued four device reads and shared eight results. The target measured 32,768 bytes with pages and 20,480 with sectors.

The [simulator](../tests/async_mget.cpp) also compares 1,920 requests with synchronous results over six slot limits and five sector settings. It checks partial completions, corrupt followers, disjoint sectors, a span that grows back to a full page, expiry changes and collision retries.

## Encrypted traffic

Each [12-second run](results/array-sectors/load.jsonl) used a fresh target with 512-byte sectors. Twenty serial TLS connections sent 163,200 GETs and 28,800 durable SETs to four native owners. Another connection sent 1,200 paired commands rotating through all owners. Each fetched seven stable 8 KiB values and checked their persistent lifetimes. All 115,200 writes succeeded. A fresh server with the options disabled checked 7,820 keys after each run.

| Path | GET p99 ms | Late GETs | Array p99 ms | GETs during arrays | Array bytes | Single GET bytes saved | Refused SETs | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Pages | 357.040 | 26,391 | 86.923 | 359 | 103,219,200 | 0 | 0 | 7,820 |
| Sectors | 0.154 | 906 | 2.763 | 194 | 79,439,360 | 456,015,872 | 0 | 7,820 |
| Sectors | 4.399 | 4,582 | 6.332 | 235 | 78,951,936 | 456,352,256 | 0 | 7,820 |
| Pages | 0.483 | 2,701 | 4.092 | 299 | 103,219,200 | 0 | 0 | 7,820 |

All modes used asynchronous arrays and an empty, disabled cache. The 8,400 array reads per run saved 23.0% and 23.5% of bytes in the two sector runs. The packed record offsets and conservative end hints determine how much each transfer can omit. Enabling sector reads also changed ordinary GETs. This experiment cannot isolate the latency effect of shorter arrays alone.

The first attempt selected page reads for all four trials because the runner matched the wrong part of the trial name. We discarded that series. The [runner and report](../ci/mget_report.py) now verify the planned order against the server mode, device sector size and actual submitted byte counts. The tables include all four reruns, including the slow first control.

| Run | Seconds missed | Worst late count | Dispatch p99 ms | RTT p99 ms | Late on RTT alone | Wait ≥47.185920 ms, minimum | Queued as all owners replied, minimum |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 7 | 11,509 | 356.516 | 1.903 | 13,915 | 7,323 | 1,595 |
| 2 | 1 | 401 | 0.003 | 0.138 | 710 | 0 | 0 |
| 3 | 4 | 1,413 | 3.387 | 0.450 | 2,427 | 0 | 0 |
| 4 | 6 | 633 | 0.032 | 0.306 | 2,017 | 0 | 0 |

A late GET took at least 250 µs from its scheduled arrival to verification. The fastest run had 906 late GETs out of 163,200. Its first second alone had 401 out of 13,600, above the allowance of 136. The whole-run percentile hides this burst.

In run 1 at least 7,323 GETs waited 47.185920 ms for the previous reply on their connection. At the end of second four, at least 1,595 GETs across at least seven connections were already waiting while each owner completed a paired request. The last two columns apply the [same conservative bounds](paired-reads.md#when-an-owner-can-still-answer-another-client) as the earlier experiments. Zero means the counters could not establish a positive lower bound. Even with all prior waiting removed, round trips alone exceeded the deadline for 13,915 GETs in that run. The first cause of the original remote SSD burst remains unresolved.

## Reproduce

For the archived data, build the footprint calculator and run the report. The [archive test](../tests/array_sector_archive.py) regenerates these tables and checks that corrupted counters, reordered trials and changed recovery records fail validation.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_footprint async_mget_tests
python3 -B ci/array_sector_report.py build/packed_footprint
ctest --test-dir build -R '^(async_mget|array_sector_archive)$' --output-on-failure
```

For a fresh measurement use the [offline Linux image](allocator.md#reproduce) with at least 13 guest CPUs. Keep the output directory outside the checkout. The tests use disposable targets with isolated networking and require no host devices.

```sh
set -eu
out=$(mktemp -d)
for suite in runtime-array-sectors array-sectors; do
    docker run --rm --init --network none --shm-size=2g --memory=3900m --memory-swap=3900m \
      -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
      -e PYTHONPATH=/src/ci:/src/tests:/src/tools towerdb-allocator bash /src/ci/stall.sh "$suite" \
      > "$out/$suite.log"
done
grep '^ARRAY_SECTORS ' "$out/runtime-array-sectors.log" | cut -d' ' -f2- > "$out/sockets.jsonl"
(cd ci && python3 -B -c 'from cycle_report import array_sector_order; print(*array_sector_order(),sep="\n")') |
    while read -r name; do cat "$out/$name/verified"; done > "$out/load.jsonl"
docker run --rm --network none --memory=3900m --memory-swap=3900m \
    -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator \
    cmake --build /out/build --target live_verify
run_array_scan() {
    name=$1
    shift
    docker run --rm --init --network none --shm-size=2g --memory=3900m --memory-swap=3900m \
      -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
      -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib towerdb-allocator \
      python3 -B /src/ci/sparse_epoch_trial.py "/out/$name" --continuous --page-policy separate \
      --reclaim-window pages --pipeline-depth 16 --sector-scans "$@"
}
run_array_scan pilot --pilot
run_array_scan full
python3 -B ci/array_sector_report.py build/packed_footprint --folder "$out" --logs "$out"
```
