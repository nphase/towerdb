# Recovering 6,553,600 mixed records with packed appends

**Packing let us recover 56.25% more live records in the same 4.31 GB of storage.** Every recovered value matched its latest acknowledged version. At 4,194,304 keys, packing reduced initial data pages by 36.38% and kept the cleaner idle for two one-minute tests. Filling that spare space with additional keys pushed the cost to **390.79 controller bytes per updated value byte**. Scheduled GET p99 reached **1,018.167 ms** in the larger test. Keep packing optional and reserve space for updates.

The [live trials](results/append-packing) used RAM-backed SPDK NVMe/TCP on one shared ARM64 Linux VM. They cover process restarts after the workload drained. The [100 billion key calculation](#sizing-100-billion-mixed-records) separately counts placement and pages. Physical power cuts, SSD wear, remote latency and a sustained load at full scale remain open.

## Equal capacity

The [append rule](packing.md#packing-new-writes) starts a fresh extent when sharing a partial page would add a page to the next record or split its header. It keeps record order and durability barriers and adds no waiting for more requests. Only records already in a publication can share space. The load used eight client lanes issuing owner-local MSETNX batches of up to 32 records within a 65,536-byte frame. Each data I/O combined up to four adjacent extents. The `mset_pages` counter records data pages after publication.

All full trials ran in table order. The first four reversed the order of the two policies in the second pair. Only the controls had `--pack-appends` disabled during the workload. The small trial reduced capacity by 35% with the original key count. The expanded trial kept the original capacity of 263,168 4 KiB pages per owner and increased the key count. Three five-second pilots each checked 65,536 keys after 68,040 GETs and 11,960 SETs.

| Run | Pages/owner | Load pages | Extents | Load I/Os | Load bytes | Load s | Replay pages | Ready s | Verified |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| control | 263,168 | 956,444 | 522,701 | 139,122 | 4,454,584,320 | 9.74 | 998,062 | 2.56 | 4,194,304 |
| packed | 263,168 | 608,499 | 542,963 | 149,612 | 3,029,401,600 | 10.14 | 750,711 | 2.58 | 4,194,304 |
| packed-repeat | 263,168 | 608,499 | 542,963 | 149,612 | 3,029,401,600 | 10.24 | 753,431 | 2.59 | 4,194,304 |
| control-repeat | 263,168 | 956,444 | 522,701 | 139,122 | 4,454,584,320 | 10.53 | 998,064 | 2.23 | 4,194,304 |
| small | 171,008 | 608,499 | 542,963 | 149,612 | 3,029,401,600 | 10.16 | 647,856 | 1.66 | 4,194,304 |
| expanded | 263,168 | 950,655 | 848,255 | 233,647 | 4,732,862,464 | 15.80 | 998,064 | 2.47 | 6,553,600 |

The [independent counter](../tests/packed_pages.cpp) and the counters on all four owners agree on every preload. With identical keys, packing reduced load bytes by 31.99% including metadata. More separate extents raised data I/O count by 7.54%. Load time went in opposite directions in the two pairs. The smaller page count provides space savings without establishing faster loading.

Each trial used the same server binary with four native reactors, four private controllers on a single SPDK target thread, `--word-index`, no value cache, a 95% cleaning threshold, `--scale-reclaim --pack-reclaim`, and 512 rotating descriptor slots plus two guards per owner. Only the expanded trial used a rebuilt client with a larger limit on the number of tracked versions. The [mixed workload](packed-capacity.md#population-and-workload) uses 256-byte keys with a little-endian eight-byte ID followed by bytes 0 through 247. Every 128 keys include 112 values of 128 bytes, 15 of 512 bytes and one of 8 KiB. Each value repeats its ID and version. The mean is 236 bytes.

## Cost of cleaning

A [follow-up on the smaller log](record-packing.md) kept the preload fixed and varied how the cleaner filled partial pages. Moving individual records reduced copies per page freed from about 23 to 16 in both pairs.

The target reports controller bytes written. Subtract the 4 KiB preload pages, one descriptor per batch, four initial descriptors and eight guards. The remaining update bytes include foreground data and descriptors, relocated data and cleaning descriptors, including work after the last reply. The denominator counts only the new SET value bytes. Replay pages count the final committed span and can include superseded records.

| Run | Value bytes | Wraps | Retired | Copied | Cleaning commits | Foreground pages | Update bytes | Bytes/value byte |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| control | 34,083,840 | 4 | 1,068,361 | 970,107 | 151,136 | 277,404 | 5,728,858,112 | 168.08× |
| packed | 34,083,840 | 0 | 0 | 0 | 0 | 282,123 | 1,155,575,808 | 33.90× |
| packed-repeat | 34,083,840 | 0 | 0 | 0 | 0 | 287,583 | 1,177,939,968 | 34.56× |
| control-repeat | 34,083,840 | 6 | 1,111,003 | 1,012,391 | 157,316 | 278,122 | 5,930,307,584 | 173.99× |
| small | 34,083,840 | 16 | 2,399,730 | 2,301,962 | 538,888 | 271,782 | 12,749,340,672 | 374.06× |
| expanded | 34,083,840 | 12 | 2,510,606 | 2,424,561 | 562,975 | 264,350 | 13,319,725,056 | 390.79× |

In the equal-capacity pairs, update bytes fell 79.83% and 80.14% because neither packed minute needed cleaning. That advantage depends on the free space at the start. Both pressure tests reused every log. In the small test, retiring 2,399,730 pages freed only 97,768 after copies. Each net page freed required 23.55 copies. The expanded run retired 2,510,606 pages but freed only 86,045, or 28.18 copies per net page. Reserve enough space to measure repeated cleaning cycles before choosing a production density. A fresh load alone understates the cost.

## Latency and restart

Two pollers drove 16 persistent mutually authenticated TLS connections with one outstanding command per connection. A guest observer ran alongside them. Each minute scheduled 16,000 operations/s at the 85/15 mix. All 865,152 durable SETs succeeded across the six minutes. The five 4,194,304-key runs each changed 141,860 distinct keys and read updated versions 14,001 times. The expanded run changed 142,574 keys and read updated versions 8,923 times.

| Run | GETs | SETs | Late GETs | Late without prior wait | Missed seconds | GET p99 ms | 8 KiB p99 ms | GET p99.9 ms | SET p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| control | 815,808 | 144,192 | 108,031 | 61,359 | 57 | 1119.879 | 1126.171 | 1252.000 | 1126.171 |
| packed | 815,808 | 144,192 | 94,751 | 49,286 | 42 | 589.300 | 597.688 | 673.186 | 591.397 |
| packed-repeat | 815,808 | 144,192 | 38,307 | 24,161 | 41 | 95.420 | 89.129 | 274.727 | 100.401 |
| control-repeat | 815,808 | 144,192 | 96,470 | 53,260 | 53 | 780.141 | 791.675 | 887.095 | 783.286 |
| small | 815,808 | 144,192 | 98,627 | 63,819 | 51 | 619.708 | 633.340 | 735.052 | 621.806 |
| expanded | 815,808 | 144,192 | 143,360 | 84,079 | 54 | 1018.167 | 1032.847 | 1176.502 | 1015.022 |

Latency starts at scheduled arrival. A minute allows 8,158 GETs at or above 250 µs. Every run exceeded that limit even after subtracting each GET's wait for the previous reply on its connection. The best packed minute still had at least 24,161 late GETs after that adjustment. The expanded run recorded 1.847 ms p99 from first send attempt through reply verification, versus 1,018.167 ms from scheduled arrival. These percentiles rank requests separately. This shared VM cannot identify the first slow exchange in the [original remote 47.25 ms result](remote-ssd.md#what-caused-the-47-ms-tail).

| Run | End backlog | Owners cleaning | Later commits | Later copies | Later writes | Idle check s | Verify s |
|---|---:|---:|---:|---:|---:|---:|---:|
| control | 0 | 0 | 0 | 0 | 0 | 0.259 | 271.74 |
| packed | 0 | 0 | 0 | 0 | 0 | 0.258 | 260.95 |
| packed-repeat | 0 | 0 | 0 | 0 | 0 | 0.259 | 254.11 |
| control-repeat | 1 | 0 | 0 | 0 | 0 | 0.255 | 259.24 |
| small | 3 | 4 | 28,675 | 123,843 | 152,518 | 2.174 | 257.81 |
| expanded | 3 | 4 | 54,490 | 236,492 | 290,982 | 3.387 | 647.23 |

End backlog counts commands still outstanding at the schedule boundary. After all replies, the fixture compared the first snapshot with two identical idle snapshots at least 250 ms apart. Later writes count 4 KiB pages including cleaning descriptors and are already included in update bytes. In the expanded run, all owners were still cleaning and wrote 290,982 more pages before the idle check completed.

The fixture sent SIGKILL to TowerDB and its target, restarted the target on the same images and opened with packing disabled and eight simultaneous recovery reads per owner. Ready time includes server startup and client authentication. It excludes target startup and the subsequent verification scan. The [verifier](../tools/stream_check.py) replayed the acknowledged histories, checked every value and required PTTL of −1 for every persistent key. All **27,525,120 checks across overlapping populations** passed with unchanged image hashes and zero writes during reopen and verification. There was no expiry churn. Development tests shared the host during some scans. The 100 billion key sizing job ran during the expanded verification scan after timed traffic ended, so scan times are unsuitable for comparing the layouts.

## Native and Seastar compatibility

In a [separate single-owner test](../ci/append_runtime.py), each runtime wrote 4,096 records using 128 MSETNX and 16 MSET batches, rejected one conflicting MSETNX, and produced an identical image with 720 data pages. After process loss, the other runtime and the native binary from [before the option](packed-wrap.md) each reopened the packed image with the standard index and packing off. All [16,384 checks](results/append-packing/runtime.json) passed with zero writes. Seastar used a timer fallback and lacked real-time scheduling in this guest. This tests compatibility only. Keep the native multicore default. The [engine and simulated crash tests](packing.md#packing-new-writes) cover batch boundaries and interrupted publications separately.

## Sizing 100 billion mixed records

The [routing tool](../tools/packed_footprint.cpp) processed every ID from 0 through 99,999,999,999 in 462.05 seconds on the shared host. It keeps partial batches for eight logical loader lanes and 64 owners. The fixed key suffix permits a 256-entry lookup table for that part of the server hash. The tool compared 1,534,064 results against the full server hash during the [archived calculation](results/append-packing/footprint.json). Full reference runs matched for the 4,194,304 and 6,553,600 key populations and separate ranges including the last 1,048,576 IDs. The [regression test](../tests/append_packing.py) also compares the four-owner model with the live preload counters.

| Owners | Peak owner | Keys on peak | Slots/owner | Index and expiry bytes | GiB |
|---|---:|---:|---:|---:|---:|
| 64 | 39 | 1,562,585,945 | 1,757,909,189 | 903,621,131,264 | 841.56 |

The [earlier resident index test](word-index.md) used eight-byte keys with a different busiest owner. Here the [sizing calculation](../ci/packed_footprint.py) provisions equal arrays using the peak 256-byte key population. It includes the eight-byte slots, expiry summaries and their parent levels. It excludes process memory and I/O buffers. This calculation did not allocate the full index or write the values.

| Layout | Batches | Data pages | Load I/Os | Peak owner | Peak pages | Data TB | Set TB at 95% | Set TB at 75% | Tag bits at 95% |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ordinary | 3,125,000,256 | 22,752,171,796 | 3,335,435,052 | 46 | 355,526,006 | 93.193 | 98.104 | 124.265 | 12 |
| packed | 3,125,000,256 | 14,529,675,132 | 3,578,108,159 | 4 | 227,048,714 | 59.514 | 62.652 | 79.359 | 13 |

The encoded records total 51.2 decimal TB including 20 bytes per record beyond the key and value. Packing reduces initial data bytes by 36.14%. Data TB sums the occupied pages across owners. Set TB sizes 64 equal namespaces to keep even the fullest log strictly below the specified cleaning trigger. It includes 512 rotating slots per owner, guard pages and the minimum reserve for admitting a batch before packing. Tag bits are the remaining fingerprint bits at the indicated geometry.

The 75% figure of **79.359 TB** is an initial sizing estimate for this exact mix and batching order. It excludes extra headroom for sustained overwrites, growth and hardware provisioning. The largest live trial here covered 0.0065536% of the key target. A [follow-up with sparse acknowledgments](sparse-acks.md) passed the dense client's 8,388,608-key limit and verified 8,650,752 records. A live test of 100 billion records still needs full storage allocation, churn, recovery and independent verification.

## Reproduce

Build the model and check the archived results without starting a server.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_pages packed_footprint
python3 -B ci/append_packing.py build/packed_pages
python3 -B ci/packed_footprint.py
python3 -B tests/append_packing.py build/packed_pages build/packed_footprint
```

For a fresh size calculation, pass the first ID, count, owner count and thread count. The tool keeps eight logical loader lanes at any thread count from one through eight. Use `--reference` for the full server hash on every key.

```sh
out=$(mktemp -d)
build/packed_footprint 0 6553600 4 4 --reference > "$out/reference.json"
build/packed_footprint 0 6553600 4 8 > "$out/fast.json"
cmp "$out/reference.json" "$out/fast.json"
build/packed_footprint 0 100000000000 64 8 > "$out/footprint.json"
python3 -B ci/packed_footprint.py "$out/footprint.json"
```

For new live trials, use the [offline Linux image](allocator.md#reproduce), at least 12 guest CPUs, 5 GiB of shared memory and additional RAM for the target and clients. The [fixture](../ci/packed_capacity_trial.py) uses new temporary files on shared memory and rejects external networking. Use a fresh output name for each trial. Run one trial at a time.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash -ec '
    cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/build -j3 --target towerd latency towerd_seastar
  '
measure_appends() {
  name=$1
  shift
  docker run --rm --init --network none --shm-size=5g \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
    -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
    towerdb-allocator python3 -B /src/ci/packed_capacity_trial.py \
      "/out/$name.json" --append-test "${name%%-*}" "$@"
}
for name in small-pilot packed-pilot control-pilot
do
  measure_appends "$name" --pilot
done
for name in control packed packed-repeat control-repeat small expanded
do
  measure_appends "$name"
done
python3 -B ci/append_packing.py build/packed_pages --folder "$out"
```

The [comparison](../ci/append_packing.py) requires the same storage executable across runs, identical client builds at equal key counts, matching acknowledged versions and complete device accounting. It expects all four logs to wrap in the control, small and expanded configurations and no cleaning in the two larger-space packed minutes. A different outcome needs separate analysis. The archived expanded test used a rebuilt client with the higher limit. The current client supports all six profiles.

For the [runtime compatibility test](../ci/append_runtime.py), build the earlier native SPDK server from [the revision immediately before append packing](https://github.com/nphase/towerdb/tree/bad9b7dddeaee8fbe17d5498f4b1208f5b8c9f28) in a separate directory. Use the current directory for the new native and Seastar servers.

```sh
mkdir "$out/before"
git archive bad9b7dddeaee8fbe17d5498f4b1208f5b8c9f28 | tar -x -C "$out/before"
docker run --rm --network none -v "$out:/out" towerdb-allocator bash -ec '
  cmake -S /out/before -B /out/old -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
  cmake --build /out/old -j3 --target towerd
'
docker run --rm --init --network none --shm-size=512m \
  -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out/old:/previous:ro" -v "$out:/out" \
  -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
  towerdb-allocator python3 -B /src/ci/append_runtime.py /out/runtime.json --previous /previous
```
