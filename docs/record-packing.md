# Packing individual records during log reuse

**Moving individual records reduced controller writes after loading by 25.1% and 27.3% in two comparisons.** At 4,194,304 keys, the cleaner copied about 16 pages per net page freed, down from 23. Both policies recovered every value. The faster policy for scheduled GET p99 changed when we reversed the order, and all four runs missed 250 µs. Keep `--pack-reclaim-records` off by default.

[Using more source extents in each commit](page-reclaim.md) gives the packer more opportunities to fill the final page while keeping the original twelve-page read limit.

## Controlled comparison

Each [full run](results/record-packing) started from a fresh image of 4,194,304 keys. We ran groups, records, records again and then groups again. Both policies pack whole groups of survivors. Only the records runs enabled [moving individual records](packing.md#moving-individual-records) with `--pack-reclaim-records`. Each cleaner turn examines at most four source extents. Both policies keep the same publication and flush rules.

We repeated the [smaller log test](append-packing.md#cost-of-cleaning) on one shared ARM64 Linux VM. Four native owners used private SPDK 25.05 NVMe/TCP controllers that shared one target thread and RAM-backed files. There was no value cache. Each owner had 171,008 pages of 4 KiB, including 512 rotating descriptor slots and two guards. Cleaning started at 161,965 of 170,494 data pages. Both configurations used the word index, packed appends, scaled cleaning, combined reads and writes, and groups of up to eight SETs. Two five-second pilots used 65,536 keys and 4,608 pages per owner.

Eight client lanes preloaded batches of up to 32 owner-local records. Each 256-byte binary key identifies a versioned value. Every 128 keys have 112 values of 128 bytes, 15 of 512 bytes and one of 8 KiB. Two client workers drove 16 mutually authenticated TLS connections, with one outstanding request per connection. Each minute scheduled 16,000 commands/s at an 85/15 read/write mix. All full runs had identical binaries, placement, preload and acknowledged histories. Each changed 141,860 distinct keys and served 14,001 reads of updated versions. There were no expirations in the timed runs.

## Storage work

The controller counters include work after the final reply. For the full runs we subtract 3,029,401,600 bytes from writes for initialization and loading. Those bytes covered 608,499 data pages, 131,089 batch descriptors and 12 initialization pages. Each minute wrote 34,083,840 bytes of values, excluding keys and metadata. Foreground pages include data and descriptors for timed SETs. Each cleaning commit adds one descriptor plus the copied pages. Freed pages equal retired pages less copies.

| Run | Foreground pages | Cleaning commits | Copies | Freed | Copies/freed | Update bytes | Bytes/value byte |
|---|---:|---:|---:|---:|---:|---:|---:|
| groups-pilot | 23,760 | 5,944 | 19,914 | 5,930 | 3.36 | 203,235,328 | 73.50× |
| records-pilot | 23,952 | 5,105 | 16,186 | 6,022 | 2.69 | 185,315,328 | 67.02× |
| groups | 262,419 | 510,066 | 2,178,013 | 93,122 | 23.39 | 12,085,239,808 | 354.57× |
| records | 273,701 | 372,921 | 1,563,134 | 98,714 | 15.83 | 9,051,160,576 | 265.56× |
| records-repeat | 270,506 | 371,632 | 1,559,139 | 97,129 | 16.05 | 9,016,430,592 | 264.54× |
| groups-repeat | 272,927 | 523,288 | 2,231,951 | 98,335 | 22.70 | 12,403,367,936 | 363.91× |

Allowing partial moves cut the number of pages copied by 28.2% and 30.1%. Foreground traffic varied with the way SETs grouped together. Even in the first pair, where the record policy wrote 4.3% more foreground pages, it saved over 3 GB overall. It still wrote about 265 controller bytes per value byte.

| Run | Wraps | Retired | Splits | Shrunk pages | Whole merges | Owners busy | Later writes | Idle check s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| groups-pilot | 8 | 25,844 | 0 | 0 | 5,215 | 0 | 0 | 0.251 |
| records-pilot | 8 | 22,208 | 6,593 | 0 | 5,300 | 0 | 0 | 0.259 |
| groups | 16 | 2,271,135 | 0 | 0 | 89,687 | 4 | 248,315 | 2.774 |
| records | 12 | 1,661,848 | 474,722 | 0 | 95,602 | 0 | 0 | 0.251 |
| records-repeat | 12 | 1,656,268 | 474,289 | 0 | 94,033 | 0 | 0 | 0.256 |
| groups-repeat | 16 | 2,330,286 | 0 | 0 | 94,924 | 4 | 139,698 | 1.544 |

A split moves one or more complete records out of a group. **None of the 949,011 splits in the two full runs immediately removed a page from the remaining group.** They changed how later survivors fit together. Whole merges saved one page each. The total write reduction includes the effect of copying live data fewer times as space cycles through the log. The [controlled example below](#native-and-seastar-recovery) also tests immediate savings.

The fixture sampled each owner after the last reply, then waited for two identical idle snapshots at least 250 ms apart. Both whole-group runs had four owners still cleaning at the first snapshot. Later writes count 4 KiB pages through the idle check and are included in update bytes. Both record runs were already idle.

| Run | Read commands | Read bytes | Write bytes | Minimum free pages | Probe reads |
|---|---:|---:|---:|---:|---:|
| groups-pilot | 120,315 | 709,390,336 | 250,605,568 | 187 | 11,792 |
| records-pilot | 116,962 | 668,168,192 | 232,685,568 | 205 | 11,888 |
| groups | 3,683,034 | 31,877,230,592 | 15,114,641,408 | 4,151 | 129,940 |
| records | 3,134,487 | 25,136,779,264 | 12,080,562,176 | 5,620 | 135,630 |
| records-repeat | 3,129,344 | 25,073,471,488 | 12,045,832,192 | 4,964 | 134,020 |
| groups-repeat | 3,735,949 | 32,527,364,096 | 15,432,769,536 | 5,168 | 135,236 |

These controller totals include initialization, preload, timed commands and any remaining work before shutdown. Read bytes fell by 21.1% and 22.9%. The minimum is the lowest reported free page count across owners. Probe reads count asynchronous checks on the write path. Controller traffic cannot establish physical NAND wear.

## Why the latency result is inconclusive

Scheduled GET p99 fell from 812.646 to 514.327 ms in the first pair. In the second, records ran first and took 603.980 ms against 402.129 ms for groups. The same ordering held for counts of late GETs. In each pair the second trial had lower p99. With two pairs on a shared VM we cannot separate the policy's effect on latency from run order and other activity. Development builds and tests shared the host during some trials.

GET latency starts at scheduled arrival. The 250 µs target allows 8,158 late GETs per minute. The column without prior wait subtracts each GET's wait for the previous reply on its connection and gives a lower bound on remaining misses.

| Run | Late GETs | Late without prior wait | Missed seconds | GET p99 ms | 8 KiB p99 ms | GET p99.9 ms | SET p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| groups-pilot | 4,982 | 3,243 | 4 | 5.775 | 4.882 | 13.533 | 5.636 |
| records-pilot | 2,588 | 1,825 | 3 | 2.175 | 1.921 | 8.421 | 2.691 |
| groups | 181,689 | 97,714 | 54 | 812.646 | 823.132 | 874.512 | 813.695 |
| records | 97,620 | 62,363 | 51 | 514.327 | 514.327 | 592.445 | 518.521 |
| records-repeat | 109,929 | 70,231 | 46 | 603.980 | 606.077 | 698.352 | 605.028 |
| groups-repeat | 101,579 | 64,926 | 42 | 402.129 | 397.410 | 519.569 | 404.750 |

The [timing bounds](packed-wrap.md#when-the-deadline-was-missed) use routed SET sizes and outstanding commands. The first period ends at the last second with no backlog where even charging a separate extent per SET keeps every owner below the cleaning threshold. The last period begins after all owners must have exceeded the original space, even crediting each owner's entire minute of foreground packing savings and subtracting three pages per outstanding command. The transition includes uncertain time on either side of the first wrap. The backlog column shows the largest outstanding command count at a second boundary.

| Run | Phase | Seconds | GETs | Late | Late without prior wait | Peak end backlog |
|---|---:|---:|---:|---:|---:|---:|
| groups | Before cleaning | 1–15 | 203,919 | 3,739 | 2,403 | 2 |
| groups | Transition | 16–41 | 353,425 | 110,321 | 57,429 | 12,270 |
| groups | After reuse | 42–60 | 258,464 | 67,629 | 37,882 | 293 |
| records | Before cleaning | 1–15 | 203,919 | 3,031 | 2,165 | 2 |
| records | Transition | 16–34 | 258,217 | 19,429 | 16,677 | 109 |
| records | After reuse | 35–60 | 353,672 | 75,160 | 43,521 | 8,105 |
| records-repeat | Before cleaning | 1–15 | 203,919 | 1,233 | 944 | 1 |
| records-repeat | Transition | 16–36 | 285,439 | 64,237 | 36,351 | 10,373 |
| records-repeat | After reuse | 37–60 | 326,450 | 44,459 | 32,936 | 217 |
| groups-repeat | Before cleaning | 1–15 | 203,919 | 3,365 | 2,779 | 7 |
| groups-repeat | Transition | 16–35 | 271,841 | 14,215 | 13,351 | 5 |
| groups-repeat | After reuse | 36–60 | 340,048 | 83,999 | 48,796 | 6,855 |

Dispatch ends at the first send attempt. Reply time continues from there through verification. Their percentiles rank requests separately. An exchange counts as slow when at least 5 ms elapses from the later of scheduled arrival and the preceding reply through completion. We checked for 5 ms of continuous overlap with a sampling gap on the assigned client worker during the schedule. A slow reply alone spends at least 5 ms from first send attempt through verification. The last two columns count later GETs on the same connection that missed their deadline behind a slow exchange.

| Run | Dispatch p99 ms | Reply p99 ms | Slow exchanges | No poller gap | Of those, slow reply | Late GETs behind slow exchanges | Behind those without gap |
|---|---:|---:|---:|---:|---:|---:|---:|
| groups | 812.646 | 2.466 | 5,544 | 4,839 | 4,732 | 105,622 | 97,729 |
| records | 513.802 | 1.440 | 1,949 | 1,748 | 1,682 | 47,409 | 45,166 |
| records-repeat | 602.931 | 1.581 | 2,215 | 1,843 | 1,777 | 47,865 | 44,932 |
| groups-repeat | 401.605 | 1.280 | 2,195 | 1,964 | 1,946 | 46,476 | 45,067 |

The peak backlog at a second boundary was at most seven commands before cleaning and at least 6,855 later in each full run. Across all four minutes, 10,137 of 10,394 slow exchanges without a matching client polling gap spent at least 5 ms between the first send attempt and the verified reply. Slow exchanges without a matching gap preceded 232,894 of the 247,372 late GETs behind slow exchanges. A long stall on the client worker alone cannot explain these queues. That interval still includes client, transport, server and storage delays. It does not isolate the cause of the [original remote 47.25 ms tail](remote-ssd.md#what-caused-the-47-ms-tail).

[Replaying the slow replies](reply-floor.md) left more than 8,158 GETs at or above 47.186 ms in all four runs even when every reply shorter than 5 ms took zero time. Slow GET replies alone were enough to miss the 250 µs target in both record runs.

[A follow-up with two log sizes](spare-space.md) fixed the cleaning policy, reversed test order and measured socket polling gaps over at least four full log lengths per owner. Copies per page freed fell to about 9.6 with more space. Scheduled GET p99 remained above 250 µs in every run.

## Recovery after process loss

After cleaning settled, the fixture killed TowerDB and the SPDK target with SIGKILL. It restarted the target on the same files and reopened with whole-group cleaning, both new packing options disabled and eight concurrent replay reads per owner. Ready time includes server startup and authentication after the target was available. A separate [verifier](../tools/stream_check.py) reconstructed the final acknowledged versions, compared every value and required PTTL of −1 for each persistent key.

| Run | GETs | SETs | Replay pages | Ready s | Verify s | Verified |
|---|---:|---:|---:|---:|---:|---:|
| groups-pilot | 68,040 | 11,960 | 15,531 | 0.222 | 3.88 | 65,536 |
| records-pilot | 68,040 | 11,960 | 15,535 | 0.225 | 3.99 | 65,536 |
| groups | 815,808 | 144,192 | 647,856 | 1.516 | 272.51 | 4,194,304 |
| records | 815,808 | 144,192 | 647,856 | 2.136 | 277.56 | 4,194,304 |
| records-repeat | 815,808 | 144,192 | 647,856 | 1.719 | 265.82 | 4,194,304 |
| groups-repeat | 815,808 | 144,192 | 647,855 | 1.627 | 239.10 | 4,194,304 |

All 576,768 durable SETs succeeded in the four full minutes. All **16,777,216 checks across four runs of the same population** passed. Both pilots passed another 131,072 checks. Reopen and verification left the image hashes unchanged and wrote zero bytes. These are process failures on a powered RAM-backed target after work drained. Physical power loss and recovery during active writes require separate tests.

## Native and Seastar recovery

The first experiment deliberately creates space for a split. A single owner loads 64 repetitions of four groups on a 576-page log. Each repetition contains 16 records in this order.

| Group | Encoded sizes in bytes | Input pages |
|---|---|---:|
| A | 3,692 | 1 |
| B | 404, 404, 7,788 | 3 |
| C | Six records of 404 bytes | 1 |
| D | Six records of 404 bytes | 1 |

The [cleaner](packing.md#moving-individual-records) moves the first 404 bytes of B into A. B then fits in two pages. Moving four whole records from D into C fills C to 4,040 bytes and leaves 808 bytes in D. Both policies published four extents per turn and retired the same 384 input pages over 64 commits during the first traversal. First writes include those descriptors. All copies include a subsequent traversal. Total bytes include initialization, load, both traversals and foreground changes.

| Writer | Reader | Policy | First splits | First copies | First writes | All copies | Total bytes | Verified |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| native | seastar | groups | 0 | 384 | 448 | 712 | 7,008,256 | 1,024 |
| native | seastar | records | 128 | 320 | 384 | 648 | 6,737,920 | 1,024 |
| seastar | native | records | 128 | 320 | 384 | 648 | 6,754,304 | 1,024 |
| seastar | native | groups | 0 | 384 | 448 | 712 | 7,008,256 | 1,024 |

After that first pass each writer replaced 64 records, deleted 16 and assigned short expirations to another 16. A second forced pass left 992 keys. All four images had 328 data pages at the end. Expiration work can publish additional tombstones. The fixture killed the server and RAM storage process, restarted both on the same files, switched runtimes and reopened with the standard index and packing off. All 4,096 value and expiry checks passed, including 128 expected absences. Reopening and verification wrote zero bytes and left each image hash unchanged. The guest denied real-time scheduling and performance events to Seastar, which used a timer fallback. This comparison tests correctness and storage work only.

[Simulated interruptions](packing.md#moving-individual-records) separately covered an overwrite of a moved record, a wrap with skipped space, torn writes, two descriptor policies and reuse of the retired pages. Those tests and the live process kills leave physical power-loss behavior unverified.

## Reproduce

The [report](../ci/record_packing.py) checks the captured histories, uninterrupted and reopened populations, controller reads and writes, occupancy equations and published split counters. The [tests](../tests/record_packing.py) also compare the independent routing calculation to every owner and reject corrupted evidence. To run locally without SPDK, use a C++23 build and Python.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_pages packed_footprint engine_tests crash_tests
python3 -B ci/record_packing.py build/packed_pages
ctest --test-dir build -R '^(record_packing|engine|crash)$' --output-on-failure
```

To collect new results use the [offline Linux image](allocator.md#reproduce), at least 12 guest CPUs and enough free memory for the container. The [timed](../ci/packed_capacity_trial.py) and [cross-runtime](../ci/record_runtime.py) fixtures use private RAM-backed files and require loopback-only networking. They refuse to replace an existing report. Use a fresh output directory. Run the two pilots first and confirm both recovered before starting the larger runs.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash -ec '
    cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/build -j3 --target towerd latency towerd_seastar
  '
run_cleaner() {
  name=$1
  shift
  docker run --rm --init --network none --shm-size=4g --memory=5400m --memory-swap=5400m \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
    -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
    towerdb-allocator python3 -B /src/ci/packed_capacity_trial.py \
      "/out/$name.json" --cleaner "${name%%-*}" "$@"
}
docker run --rm --init --network none --shm-size=128m --memory=2100m --memory-swap=2100m \
  -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
  -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
  towerdb-allocator python3 -B /src/ci/record_runtime.py /out/runtime.json
for name in groups-pilot records-pilot
do
  run_cleaner "$name" --pilot
done
python3 -B ci/record_packing.py build/packed_pages --folder "$out" --pilots-only
for name in groups records records-repeat groups-repeat
do
  run_cleaner "$name"
done
python3 -B ci/record_packing.py build/packed_pages --folder "$out"
```

The comparison requires the same builds and exact acknowledged histories for like populations. It also checks for log reuse on every owner, an idle finish and evidence of splits when the new policy is on. A materially different outcome needs separate analysis.
