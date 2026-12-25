# Packing live records during cleaning

**Packing reduced average engine page writes by 56.9%** in the [scheduled mixed-size workload](independent.md). SET p99 improved in every pair. GET p99 was higher in three of four pairs. Keep `--pack-reclaim` off by default while testing other distributions, including overwrites of packed keys.

## Packing new writes

[Six live trials](append-packing.md) compare initial page counts, cleaning costs and recovery. A [separate sizing run](append-packing.md#sizing-100-billion-mixed-records) routes all 100 billion 256-byte keys with the same mix of values.

With `--ring --pack-appends`, a pending prefix can share the next record's extent only when its 16-byte header fits in the first page and the resulting extent uses no more pages than the next record would need alone. For example, a 3,776-byte record followed by a 788-byte record would normally spill into a second 4 KiB page and seal it. Starting the second record on the next page costs the same two pages and leaves 3,308 bytes for following records in that publication. A long record can still absorb a prefix when the combined bytes fit its two or three pages.

The policy changes where the [engine](../src/engine.cpp) seals a page. It preserves insertion order, publication groups, the two durability barriers and the on-disk format. Existing conservative space checks still reserve each record separately before admitting a batch. The policy does not collect more requests or pack across commits. A series of individually committed short SETs still costs one data page per SET. It can create more extents, so compare `mset_commands` together with `mset_pages`. [Combining adjacent writes](mset-runs.md) and packing during cleanup can be selected independently.

[Engine tests](../tests/engine.cpp) compare 256 batches against a minimum computed by trying all legal in-order extent boundaries without wrap. A separate test overwrites, expires, deletes and relocates records across 16 reopens with a prefix map and cache. [Crash tests](../tests/crash.cpp) add 1,440 cases with mixed MSET and MSETNX values, both contiguous and split writes, simulated torn media, two descriptor policies, and recovery between the standard and eight-byte index layouts. An acknowledged group must be complete. An unacknowledged group may be wholly visible or wholly absent. These simulated failures do not certify physical power-loss behavior.

## Moving individual records

[Two comparisons with 4,194,304 keys](record-packing.md) measured 25.1% and 27.3% fewer controller bytes written after loading. Scheduled GET p99 moved in opposite directions. Keep this option off by default.

When a short SET already shares the cleanup commit, [`--pack-reclaim-set`](shared-pages.md) can use the free space on its first page too. Page sharing is optional and preserves the SET’s position even when relocation wraps.

Use `--ring --pack-reclaim-records` to let the cleaner fill part of a page from the next group. This enables `--pack-reclaim` and keeps its first choice of merging the entire group when possible. When that fails, the [engine](../src/engine.cpp) takes the longest prefix of complete records that fits in the pending page. It leaves at least one record in the next extent, adjusts every affected byte offset, seals the pending page and considers the remaining records for the next merge. The usual exact-address and expiry checks apply before moving any record.

For example, three groups of six 404-byte records occupy three 4 KiB pages. No two groups fit together as a whole. Moving four records from the second group to the first leaves two that can join all six in the third. The output has two pages of ten and eight records. A split can also drop a continuation page immediately. With 3,692 bytes pending, consider a source containing records of 404, 404 and 7,788 bytes. The final header would fall beyond the first page if all three were appended. Moving just the first 404 bytes exactly fills the pending page and leaves 8,192 bytes in the next extent, saving one page.

Neither output can grow in pages during a split. The pending page remains fully charged against the reserve. The surviving headers in the second extent move toward its start. This preserves order, the source budget, the wrap allowance and the on-disk format. Both outputs belong to the same publication and the owner keeps the old prefix pinned until its descriptor is durable. There is no new waiting period or cross-publication buffer. The option defaults off and can change on reopen.

The [engine tests](../tests/engine.cpp) check exact boundaries, mixed pages, 256 randomized four-extent slices, repeated wraps, overwrites, deletion, expiry, cache and index changes. The [crash tests](../tests/crash.cpp) exercise 1,290 simulated interruptions including 510 after acknowledging a replacement. Each case recovers a word-index image with the standard index, with separate or combined data writes and either a final flush or descriptor FUA. These tests simulate torn writes and interrupted reads. Physical power-loss validation remains open.

## Changing the order of survivors

The [window packing experiment](window-pack.md) constructs an alternative layout for the same complete source extents. Only the current live record at each exact index address is eligible. The cleaner may change placement within a single automatic publication. Read order, the FIFO retirement boundary, and the order of foreground mutations stay the same.

## What changes

The circular cleaner traditionally seals the surviving records from each source extent separately. A short record followed by a 4 KiB value uses three pages across two extents. If the short record and the next header fit in page one, and their combined bytes fit in two pages, they can share the second extent's existing page budget.

The [optional packing policy](../src/engine.cpp) holds at most one partial page of survivors within the current slice. It charges that whole page against the space reserve before scanning another extent. It appends the next group only when its last 16-byte header stays entirely within page one and its original page count can hold both groups. Otherwise the partial page is sealed separately. All output extents remain contiguous and at most three pages long. The owner adjusts byte offsets and preserves expiry hints for every relocated index entry, including at a wrap. The maximum source budget remains four extents per slice.

Each merge saves one page relative to sealing those survivors separately. [INFO](server.md#multicore-nvme-reactors) counts these direct savings after the descriptor's final flush. The larger effect in this test came from moving the same cold records fewer times in subsequent laps. [Combining SPDK submissions](coalesce.md) is a separate option and stayed enabled in both arms. Packing uses the existing disk format, requires `--ring` and works with synchronous and asynchronous reclamation.

## Scheduled trials

We repeated the [independent read test](independent.md#workload) on the same virtualized ARM64 setup with one durable SPDK owner, 16 MiB of RAM-backed NVMe/TCP, scaled cleaning at 93%, 1,716 records, no value cache, 16,000 operations/s and 12 seconds per run. Each pair compares the same runtime and repeat number. **Single** seals survivors from each source extent separately. **Packed** adds `--pack-reclaim`. Runs for each runtime were ordered single, packed, packed, single. Only the first 16 keys were overwritten. All 567 one-page records in the untouched set eventually shared space with other survivors in every packed run.

| Run | Trigger | Refused | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Pages moved | Pages written |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| native-single-1 | 93% | 0 | 56.8 | 0.14 | 463.9 | 0 | 722,271 | 940,111 |
| native-packed-1 | 93% | 0 | 70.9 | 0.37 | 168.4 | 0 | 252,295 | 405,185 |
| native-packed-2 | 93% | 0 | 66.0 | 0.43 | 160.3 | 1 | 252,295 | 405,179 |
| native-single-2 | 93% | 0 | 88.4 | 13.99 | 1,902.6 | 1 | 721,011 | 938,676 |
| seastar-single-1 | 93% | 0 | 55.4 | 0.13 | 412.7 | 0 | 722,472 | 940,341 |
| seastar-packed-1 | 93% | 0 | 63.0 | 0.15 | 146.9 | 0 | 252,295 | 405,191 |
| seastar-packed-2 | 93% | 0 | 73.6 | 0.15 | 151.8 | 0 | 252,295 | 405,194 |
| seastar-single-2 | 93% | 0 | 70.0 | 0.40 | 540.7 | 0 | 722,055 | 939,858 |

The [eight runs](results/docker-packed.jsonl) accepted all 1,536,000 scheduled operations by their original deadlines. All 13,728 values matched after SIGKILL and native reopen with packing disabled. Percentiles start at scheduled arrival. The seconds column counts individual one-second windows that missed 250 µs GET p99.

| Mean per run through the INFO snapshot | Single | Packed |
|---|---:|---:|
| Engine pages read | 1,582,316 | 803,616 |
| Engine pages written | 939,747 | 405,187 |
| Pages relocated | 721,952 | 252,295 |

Counts include the identical preload and subsequent maintenance. Packing cut relocation by 65.1%. A packed run had 567 direct page savings and about 535,000 fewer total page writes on average. Treat this as a result for the specified hot set and immutable neighbors. This measures neither physical SSD write amplification nor NAND endurance. The widest GET p99.9 variation was in the native controls. Neither runtime has been qualified for sustained remote latency.

## Queued bursts

The [paused burst](prefix.md#mixed-record-sizes) put all 320 overwrites into a single backlog. All [eight runs](results/docker-packed-burst.jsonl) accepted every mutation and recovered all versions. Packing reduced average pages written by 16.1% through INFO. More maintenance can finish between the snapshot and process loss. These runs contribute no latency samples.

| Run | Trigger | Accepted | Refused | Limit hits | Joined SETs | Pages relocated | Pages written | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| native-single-1 | 93% | 320 | 0 | 0 | 179 | 3,498 | 10,239 | 1,716 |
| native-packed-1 | 93% | 320 | 0 | 0 | 116 | 1,974 | 8,588 | 1,716 |
| native-packed-2 | 93% | 320 | 0 | 0 | 116 | 1,974 | 8,588 | 1,716 |
| native-single-2 | 93% | 320 | 0 | 0 | 179 | 3,498 | 10,239 | 1,716 |
| seastar-single-1 | 93% | 320 | 0 | 0 | 179 | 3,507 | 10,249 | 1,716 |
| seastar-packed-1 | 93% | 320 | 0 | 0 | 116 | 1,980 | 8,595 | 1,716 |
| seastar-packed-2 | 93% | 320 | 0 | 0 | 116 | 1,974 | 8,588 | 1,716 |
| seastar-single-2 | 93% | 320 | 0 | 0 | 179 | 3,507 | 10,249 | 1,716 |

## Recovery

The [crash tests](../tests/crash.cpp) check the last legal header position, a one-byte overflow, a boundary at exactly two pages, four-way packing, colliding fingerprints, expiry, overwrites, deletes and space at the relocation reserve. All 8,193 allowed value lengths passed with packing on and off, crossing 294 wraps per sweep.

The interruption tests vary the write prefix and interrupt individual transfers, flushes, descriptor publication and reuse near a wrap. Recovery has to return an allowed atomic state and retain every acknowledged update.

| Publication path with packing enabled | Simulated cuts | After ACK |
|---|---:|---:|
| Synchronous | 4,060 | 1,250 |
| Asynchronous | 9,160 | 3,790 |
| Asynchronous with combined submissions | 13,665 | 5,655 |
| Total | 26,885 | 10,695 |

A [two-owner file test](../tests/snapshot.py) waits for both owners to publish packed records, replaces one sibling per owner and deletes another, kills the server and verifies all 128 keys after offline backup and restore with packing off. These checks cover process loss and simulated device faults. Physical power cuts and restoration on independently powered replacement SSDs remain open.

## Overwrites and expiry across the whole population

**Packing accepted all 602,310 offered writes across the first five fill levels, through 97% initial fill.** At 99% it refused five 8 KiB writes, all between operations 284 and 859 of the first window. Without packing, the 99% run refused 94,967 of 120,462 writes. This is a capacity comparison on a small log. It gives no network latency estimate or proof of a 100-billion-key deployment.

The [endurance tool](../tools/endurance.cpp) assigned 2,048 keys the same three widths as the scheduled test and committed each preload individually. This took 4,111 pages. Each arm started from a fresh file on a Linux ARM64 RAM filesystem with a 1 MiB cache. Initial fill is the ratio of those pages to the data span. The cleaning trigger stayed at 93% in every arm. Packing reduces physical occupancy as it runs, so these percentages describe the starting state only.

Each row covers four windows of 200,000 operations on one engine with synchronous publication. A seeded generator sampled all keys uniformly and chose writes 15% of the time. Each accepted write changed the version. On write steps divisible by 127, it set a deadline 4,096 operations later. A maintenance call every four operations could relocate at most four source extents. A refused write got no retry. The driver immediately checked that the old value or expiry still held. It verified all reads, then reopened after each window and checked every key, expiry, generation, occupied page count, wrap gap and extent count before enabling packing again.

| Initial fill | Packing | Accepted | Refused | TTL writes | Expired | Merges | Pages moved | Wraps | Engine GB | WA |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 84% | off | 120,462 | 0 | 945 | 690 | 0 | 989,084 | 252 | 6.17 | 11.12× |
| 84% | on | 120,462 | 0 | 945 | 694 | 32,046 | 426,877 | 137 | 3.55 | 6.39× |
| 95% | on | 120,462 | 0 | 945 | 694 | 45,719 | 869,371 | 257 | 5.55 | 9.99× |
| 95% | off | 86,008 | 34,454 | 679 | 529 | 0 | 1,437,566 | 370 | 7.73 | 21.59× |
| 90% | off | 120,461 | 1 | 945 | 680 | 0 | 1,362,347 | 352 | 7.88 | 14.21× |
| 90% | on | 120,462 | 0 | 945 | 694 | 39,677 | 612,771 | 188 | 4.39 | 7.91× |
| 93% | on | 120,462 | 0 | 945 | 693 | 43,544 | 751,938 | 225 | 5.02 | 9.04× |
| 93% | off | 110,037 | 10,425 | 860 | 640 | 0 | 1,385,860 | 363 | 7.84 | 15.88× |
| 97% | off | 59,833 | 60,629 | 478 | 401 | 0 | 1,492,019 | 377 | 7.61 | 34.69× |
| 97% | on | 120,462 | 0 | 945 | 693 | 48,306 | 1,021,225 | 299 | 6.23 | 11.22× |
| 99% | on | 120,457 | 5 | 945 | 692 | 50,701 | 1,209,831 | 350 | 7.08 | 12.75× |
| 99% | off | 25,495 | 94,967 | 202 | 190 | 0 | 1,560,791 | 385 | 7.47 | 111.04× |

The [first sweep](results/docker-packed-churn.txt) and [repeat](results/docker-packed-churn-repeat.txt) each ran 9.6 million operations with 98,304 checks after reopening. All counters matched across repetitions, excluding wall time and the refusal positions added in the repeat. The table shows one sweep. Merges count direct pages saved. Engine GB covers foreground writes, relocation, expiry and descriptor pages after preload. WA divides these bytes by logical record bytes, including headers and tombstones. At 84%, where both arms accepted every update, packing reduced engine writes by 42.5%. At higher fills the accepted workloads differ. Comparing WA alone there overstates the improvement because the control accepted fewer updates and was more likely to refuse larger ones.

## Replaying the five refusals

**Bounded asynchronous cleaning with packing accepted every write in both replays at 99% initial fill.** Synchronous cleaning with packing reproduced the original five refused writes at operations 284, 302, 500, 524 and 859. Each carried an 8 KiB value. Without packing, both cleaning policies refused hundreds of writes.

The [replay](../tests/replay_fill.cpp) uses the first 8,192 operations from the seeded endurance schedule above. It offers 1,238 writes and 6,954 reads per pass through a policy. The first 4,111 occupied pages, 4,153-page data span, record widths, one sealed extent per initial key, 1 MiB cache, 93% trigger and TTL rules match the file test. Each run uses a fresh 4,155-page SPDK RAM namespace on NVMe/TCP, including two commit pages. The test checks the loopback transport, namespace geometry, controller serial and blank media before writing.

| Pass | Policy | Accepted | Refused | Original five accepted | Extra slices | Limit hits | Pages written |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | sync-single | 154 | 1,084 | 0/5 | 0 | 0 | 18,623 |
| 1 | sync-packed | 1,233 | 5 | 0/5 | 0 | 0 | 18,784 |
| 1 | async-packed | 1,238 | 0 | 5/5 | 6 | 0 | 19,063 |
| 1 | async-single | 793 | 445 | 4/5 | 11,366 | 441 | 122,444 |
| 2 | sync-single | 154 | 1,084 | 0/5 | 0 | 0 | 18,623 |
| 2 | sync-packed | 1,233 | 5 | 0/5 | 0 | 0 | 18,784 |
| 2 | async-packed | 1,238 | 0 | 5/5 | 9 | 0 | 19,138 |
| 2 | async-single | 801 | 437 | 2/5 | 11,262 | 432 | 121,763 |

The [recorded runs](results/docker-replay-fill.txt) compare two scheduling policies. Sync calls engine maintenance every four operations. Async sends each request through the native reactor with one outstanding command, asynchronous overwrite reads, coalesced relocation writes and scaled cleaning. SET grouping and both TTL extensions are off. Async can take up to 16 extra slices to make room. The two policy changes together affect when cleaning starts and how often the owner runs it. These runs cannot attribute the difference to one setting alone. Single and packed differ only in whether the cleaner combines records. Each admitted write gets a new version. A refusal triggers an immediate read of the previous version, with no retry.

One operation advances the test clock by one millisecond. Device completions can take different numbers of polls, even when the sequence of offered requests stays fixed. The page counts cover engine writes after preload, including descriptors. After draining, the test drops the cache, reconstructs the engine with packing off and checks every key, value, deadline and the committed generation. All 16,384 key checks passed. This is orderly recovery on the same live device. For scheduled latency under concurrent updates, see the [four-owner runs](backlog.md).

## Reproduce

Use the [same isolated fixture](independent.md#reproduce) with at least twelve guest CPUs. To replay the archived tables and corruption tests, run `python3 -B tests/prefix_results.py`. To collect new results, use a fresh output directory.

```sh
out=$(mktemp -d)
for suite in prefix-width-pack prefix-reads-pack; do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
        towerdb-allocator bash /src/ci/stall.sh "$suite" || exit 1
done
python3 -B ci/prefix_report.py --pack "$out"
python3 -B ci/independent_report.py --pack "$out"
ctest --test-dir build -R '^(crash|snapshot|ops|prefix_results)$' --output-on-failure
```

For the mixed-size endurance sweep, use the same release build with `endurance` and a disposable RAM filesystem with at least 64 MiB free. Run the following in Bash from the build directory inside the fixture. The [test](../tests/endurance_report.py) compares both archived sweeps and the table above.

```sh
set -e
cmake --build . --target endurance
export TMPDIR=/dev/shm
for arm in 84-single 84-packed 95-packed 95-single 90-single 90-packed \
           93-packed 93-single 97-single 97-packed 99-packed 99-single; do
    opts=(--ring --mixed-records)
    if [[ $arm == *-packed ]]; then opts+=(--pack-reclaim); fi
    ./endurance "${arm%-*}" 200000 4 "${opts[@]}"
done > /out/churn.txt
python3 -B /src/ci/ring_report.py --mixed /out/churn.txt
```

For the 99% replay, run twice from the repository root with the [allocator image](allocator.md#reproduce). The test invokes the reactor directly and has no network client. Its operations are excluded from the scheduled latency totals.

```sh
set -e
out=$(mktemp -d)
for pass in 1 2; do
    mkdir "$out/$pass"
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out/$pass:/out" -w /out/build \
        towerdb-allocator bash /src/ci/stall.sh replay-fill > "$out/$pass.log"
    grep '^REPLAY ' "$out/$pass.log" >> "$out/replay.txt"
done
python3 -B ci/ring_report.py --replay "$out/replay.txt"
```
