# Sharing a SET page with live records during cleanup

**Sharing data pages reduced controller writes by 8.3% and 6.3% compared with sharing the commit alone. Keep `--pack-reclaim-set` off by default.** The change lowered scheduled GET p99 from 134.48 to 123.86 ms in one pair and raised it from 296.75 to 435.68 ms in the reversed pair. Publishing SETs separately delivered the lowest scheduled GET p99 in both comparisons. None met 250 µs.

## What changes

A durable plain SET can already [share a commit](join-cleanup.md) with one automatic cleanup. Giving that SET its own extent left most of a 4 KiB page unused for short records. With [`--pack-reclaim-set`](server.md#sharing-cleanup-with-a-set), the same owner can fill that space while it already has the source records in memory. It takes no extra requests, adds no waiting period and reads at most the same four source extents.

The [engine](../src/engine.cpp) verifies the full key or establishes absence before staging the SET. It assigns the SET its final address and charges the entire page against available space before moving any other record. Even if an old record has the same key, the cleaner copies it only if its exact old address is still current.

- At least 16 bytes must remain on the SET page for the next header. A whole group can follow if every header still fits in page one and the group can absorb the SET within its original page count.
- Otherwise the owner can move a prefix of complete records into the spare space and keep the remaining records together. When a combined extent would run past the physical end of the log, the owner seals the SET in place. This preserves the address assigned to it before the scan.
- When no records survive the scan, the owner still publishes the SET. The old prefix stays pinned until the new descriptor is durable. Only then can the writer receive success, a dependent GET observe the new version, and the owner count the page as shared if it contains a survivor.

The option implies `--join-reclaim-set`, `--pack-reclaim-records` and `--pack-reclaim`. It uses the existing durable publication rules and disk format. `ring_packed_sets` counts actual sharing, including partial moves that saved no whole page on that turn. The SET page counts toward foreground data. Only additional pages count toward `ring_relocated_pages`.

## Matched runs

Each run started with 1,048,576 persistent 256-byte keys. Each group of 128 IDs has 112 values of 128 bytes, 15 of 512 bytes and one of 8 KiB. The six scheduled minutes used the same client and server binaries and the same three consecutive 20-second intervals on [one clock](continuous.md). Two client workers used 16 persistent mutual TLS connections, each with one outstanding request. Each second had 16,000 arrivals and each request had an 85% chance of GET. Each complete run served 815,870 GETs, acknowledged all 144,130 SETs and changed 134,751 distinct IDs.

Four native owners each had 45,056 pages, including 512 rotating descriptor slots and two guards. Automatic cleanup started at 40,084 data pages. All runs used the word index, no value cache, packed appends, individual record packing on cleanup, asynchronous probes and cleanup, groups of up to eight SETs and scaled reclamation. The owners, load generator and single SPDK NVMe/TCP target thread shared one ARM64 Linux VM. The target exposed four private controllers backed by RAM. Development work shared the host.

We ran three policies and then reversed the order. **Separate** publishes foreground groups and cleanup independently. **Joined** adds `--join-reclaim-set` to share the descriptor and persistence barriers. **Shared** uses `--pack-reclaim-set` to allow data page sharing too. A suffix of 2 marks the second pass.

## Controller writes

The [report](../ci/shared_page_report.py) independently routes each write and checks the publication counts per owner. It matches two identical idle snapshots at least 250 ms apart to the recovered generation and data page count. Each controller must agree exactly with its owner's written pages. The initial load used 152,084 data pages, 32,783 batch descriptors and 12 initialization pages across the four owners. The totals below exclude those 757,264,384 bytes. Each minute wrote 33,967,232 bytes of new values, excluding keys and metadata.

| Run | Joined | Same page | SET pages | SET commits | Relocated | Cleanups | Bytes | B/value B |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| separate | 0 | 0 | 143,169 | 140,828 | 2,321,515 | 550,985 | 12,929,011,712 | 380.63× |
| joined | 14,623 | 0 | 144,861 | 127,911 | 2,366,993 | 561,579 | 13,112,705,024 | 386.04× |
| shared | 14,555 | 14,549 | 144,857 | 127,978 | 2,149,271 | 512,714 | 12,021,022,720 | 353.90× |
| shared2 | 15,737 | 15,711 | 144,549 | 126,489 | 2,193,184 | 522,497 | 12,233,601,024 | 360.16× |
| joined2 | 16,228 | 0 | 144,674 | 126,120 | 2,356,934 | 559,292 | 13,054,033,920 | 384.31× |
| separate2 | 0 | 0 | 142,560 | 140,218 | 2,308,744 | 548,010 | 12,859,523,072 | 378.59× |

Count each ordinary SET group and each cleanup once for its descriptor page. Add foreground data and relocated pages, then multiply by 4,096 for controller bytes through idle. A joined SET shares the cleanup descriptor. Every owner reused at least a full log. These counters measure traffic received by the virtual controllers. Physical NAND wear needs drive measurements.

In the first pair, shared pages cut relocation by 217,722 pages while the number of foreground data pages differed by just four. On the reverse pass, relocation fell by 163,750 pages. The immediate number of SETs sharing space was far smaller than the reduction in pages copied across repeated trips around the log. Grouping, cleanup frequency and the layout of later source pages all affect the totals. Even with sharing the controllers wrote 354–360 bytes per value byte. The [free space comparison](spare-space.md) measured a larger reduction with more headroom on a different population.

## Scheduled latency

Each run could have at most 8,158 GETs at or above 250 µs to meet the target. The first percentile column starts at scheduled arrival. Reply timing starts at the first send attempt. The third removes only time waiting for the preceding reply on that connection. The calculation keeps observed dispatch work and reply times fixed. A change to concurrency could also change those times. The worst second is the one with the most late GETs. Peak backlog counts unfinished requests at a one-second boundary.

| Run | GET p99 ms | Reply p99 µs | Without prior wait µs | Late GETs | Missed s | Worst s | Late in worst s | Peak backlog |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| separate | 43.647 | 358.4 | 372.7 | 25,672 | 24 | 19 | 11,835 | 571 |
| joined | 134.480 | 308.7 | 318.0 | 20,933 | 16 | 2 | 7,179 | 6,840 |
| shared | 123.863 | 376.3 | 391.7 | 24,110 | 22 | 20 | 10,926 | 2,785 |
| shared2 | 435.683 | 538.6 | 564.2 | 34,248 | 21 | 5 | 11,795 | 8,945 |
| joined2 | 296.747 | 384.5 | 396.3 | 27,347 | 19 | 50 | 13,612 | 2,712 |
| separate2 | 221.512 | 475.6 | 495.1 | 35,060 | 34 | 31 | 11,976 | 3,184 |

Across the six runs, 167,370 of 4,895,220 GETs missed the deadline. Of 360 individual seconds, 136 missed their own p99 target. Even after subtracting waits for previous replies, 104,819 GETs still missed. Both shared-page runs had more late GETs than their joined controls. The first had a lower p99 despite the increase in misses.

## How much waiting can we prove?

The [original virtual SSD minute](remote-ssd.md#what-caused-the-47-ms-tail) had a GET p99 bucket starting at 47,185,920 ns. These tests record aggregate timings, so the last four columns are conservative minimum counts. The third numeric column concerns the slowest 8,158 GETs only. The final column concerns all GETs.

| Run | Late without wait | Slowest 1% | ≥80% waiting | By rank | By time | Wait ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|
| separate | 17,199 | 8,158 | 6,886 | 743 | 2,741 | 2,741 |
| joined | 13,216 | 8,158 | 7,794 | 8,047 | 5,982 | 8,047 |
| shared | 16,176 | 8,158 | 7,723 | 8,019 | 4,932 | 8,019 |
| shared2 | 20,214 | 8,158 | 7,962 | 8,114 | 10,756 | 10,756 |
| joined2 | 16,117 | 8,158 | 7,954 | 8,110 | 8,309 | 8,309 |
| separate2 | 21,897 | 8,158 | 7,801 | 8,068 | 7,578 | 8,068 |

The [checker](../ci/shared_page_report.py) uses the low edge of each histogram bucket. Let the remaining time on a GET be its elapsed time minus the wait for the previous reply. The client records both the number of remaining times at or above 250 µs and their sum. Subtract 250 µs per such GET. To count how many can reach a higher threshold, divide that excess time by the extra time required per GET and round down.

- **At least 80% waiting.** A GET in the slowest 1% with less than 80% spent waiting must have remaining time above one fifth of the p99 floor. Subtract the maximum number of these exceptions.
- **By rank.** If the prior wait is below 47,185,920 ns, the remaining time must cover at least the gap to the latency floor plus one nanosecond. Apply the same calculation at p99 and p99.9 and use the stronger bound.
- **By time.** Within each scheduled second, allow every on-time GET 249,999 ns of prior wait and every late GET 47,185,919 ns. If the reported total exceeds those allowances, each longer wait can cover at most that second's maximum GET latency minus 47,185,919 ns of the excess. Round the required count up, then sum over disjoint seconds.

Across these six minutes, at least **45,940 GETs** spent 47.186 ms or more waiting on a prior reply. Of the 8,158 slowest GETs per run, at least 46,120 of 48,948 combined spent 80% or more of their time waiting.

The last column takes the larger of the rank and time bounds because they can describe the same requests. The [tests](../tests/shared_pages.py) check both against individual requests with known wait times. Earlier replies amplified the stalls. These bounds cannot identify the first slow exchange on the remote SSD. [Independent clock measurements](continuous.md#a-control-without-towerdb) also found periodic delays in this VM without database traffic.

## Process loss and recovery

The [four-owner driver](../ci/sparse_epoch_trial.py) killed TowerDB and stopped the target, then restarted both from the same four images. Recovery disabled the joined SET and individual record options and used a 95% cleanup trigger. The independent client replayed the sealed command history and checked each value, PTTL and the total key count. Image digests matched before and after verification.

| Run | Replies | SETs | Changed IDs | Unresolved | Old SET | New SET | Checked | Reopen writes B |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| separate | 960,000 | 144,130 | 134,751 | 0 | 0 | 0 | 1,048,576 | 0 |
| joined | 960,000 | 144,130 | 134,751 | 0 | 0 | 0 | 1,048,576 | 0 |
| shared | 960,000 | 144,130 | 134,751 | 0 | 0 | 0 | 1,048,576 | 0 |
| shared2 | 960,000 | 144,130 | 134,751 | 0 | 0 | 0 | 1,048,576 | 0 |
| joined2 | 960,000 | 144,130 | 134,751 | 0 | 0 | 0 | 1,048,576 | 0 |
| separate2 | 960,000 | 144,130 | 134,751 | 0 | 0 | 0 | 1,048,576 | 0 |
| cut | 1,008,055 | 151,215 | 140,850 | 16 | 2 | 0 | 1,048,576 | 0 |

The seventh run kept the first three intervals, then entered a fourth. After the report for second 63, the driver stopped the writer for 40 ms and killed it. The 16 unresolved requests included two SETs. Each of those keys retained its previous value. All 151,215 acknowledged SETs were accounted for in the final versions. Together the seven cold scans checked 7,340,032 records across repeated populations. The interrupted run had the option enabled at startup. No final owner snapshot was possible, so we cannot tell whether either pending write had joined cleanup.

## Transfer between native and Seastar

The [single-owner exercise](../ci/join_burst.py) initially loads 144 full-size records into a 608-page namespace. Every sixth record remains untouched, giving the cleaner live records to copy while the clients update the other 120. Eight clients each pipeline 15 alternating SET and GET pairs in each of ten rounds. The values rotate among 128 bytes, 512 bytes and 8 KiB. The writer uses dense slots and optionally a 1 MiB cache of exact keys. The opposite runtime opens the images with standard slots and the option disabled. It must read all final versions and TTLs without any controller writes or image changes.

| Files | Writer | Key cache | Cleanups | Joined | Same page | Probes | Wraps | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| RAM | native | no | 148 | 128 | 57 | 128 | 3 | 144 |
| RAM | native | yes | 171 | 156 | 64 | 0 | 3 | 144 |
| RAM | Seastar | no | 142 | 127 | 61 | 127 | 3 | 144 |
| RAM | Seastar | yes | 178 | 161 | 64 | 0 | 3 | 144 |
| Temp | native | no | 126 | 113 | 48 | 113 | 2 | 144 |
| Temp | native | yes | 131 | 130 | 43 | 0 | 2 | 144 |
| Temp | Seastar | no | 125 | 121 | 44 | 121 | 2 | 144 |
| Temp | Seastar | yes | 122 | 121 | 46 | 0 | 2 | 144 |

All eight cases verified every pipelined GET and all 1,152 record checks across cold restarts. RAM used temporary files under `/dev/shm`. Temp used the container’s normal temporary directory and a smaller memory limit. These trials exercise compatibility. Seastar reported that its performance counter and real-time timer thread were unavailable in the container.

An earlier pilot updated all 120 records and used 512 pages. It timed out during a pipelined read while another SPDK target was doing a million-key recovery scan. Shutdown also timed out. An isolated run in RAM passed, but one further attempt in the normal temporary directory finished the traffic without sharing any pages. We excluded it because it missed the intended path. This led us to interleave the untouched records, rotate widths more often and check for a positive sharing count on every run. The original timeout remains unexplained.

## Simulated power interruption

The [fault model](../tests/crash.cpp) exercised 5,370 interruptions with the option enabled and 360 successful controls. All 360 interruptions after acknowledgment recovered the new value. The model uses both descriptor FUA and the ordinary two-flush protocol, 15 tear lengths per layout and overwrites inside and outside the source prefix. It checks the entire old or new generation on each restart.

The first 4,500 cuts cover five tail positions with 8 KiB source values, including a wrap that prevents a merge. Another 870 cuts split groups of short records across pages. The [reactor tests](../tests/reactor.cpp) cover an entirely obsolete prefix, the final legal header position and one byte beyond it, detached writers, cached overwrite checks, inserts and dependent GETs. Physical power loss, steady-state endurance and a live 100-billion-key restart remain open.

## Replay and reproduce

Recheck the [archived evidence](results/shared-pages) locally with the following commands.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_footprint reactor_tests crash_tests
python3 -B ci/shared_page_report.py build/packed_footprint
ctest --test-dir build -R '^(reactor|crash|shared_pages)$' --output-on-failure
```

To create fresh evidence, follow the [isolated build instructions](sparse-epochs.md#reproduce-the-interruption) through the definition of `run_epoch_trial`. Keep the fresh output path and use the following invocations in place of the original trials.

```sh
for name in separate joined shared shared2 joined2 separate2
do
    run_epoch_trial "$name" --continuous --drain --page-policy "${name%2}"
done
run_epoch_trial cut --continuous --page-policy shared
docker run --rm --network none --memory=4000m --memory-swap=4000m \
    -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator bash -ec '
      cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
      cmake --build /out/build -j2 --target towerd_seastar
    '
docker run --rm --init --network none --shm-size=2g --memory=3900m --memory-swap=3900m \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -w /bin-test \
    -e TMPDIR=/dev/shm -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
    -e PYTHONPATH=/src/ci:/src/tests:/src/tools towerdb-allocator bash -ec '
      export PATH=/opt/spdk/scripts:$PATH
      python3 -B /src/ci/join_burst.py --shared
    ' > "$out/burst.jsonl"
docker run --rm --init --network none --shm-size=256m --memory=1950m --memory-swap=1950m \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -w /bin-test \
    -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib -e PYTHONPATH=/src/ci:/src/tests:/src/tools \
    towerdb-allocator bash -ec '
      export PATH=/opt/spdk/scripts:$PATH
      python3 -B /src/ci/join_burst.py --shared
    ' > "$out/burst-control.jsonl"
python3 -B ci/shared_page_report.py build/packed_footprint --folder "$out"
```
