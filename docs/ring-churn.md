# Missing keys after sustained deletes and expiry

**The original circular index eventually scanned every slot on a miss.** With 4,096 live records and 5,120 index slots, replacing the population four times left 1,024 deletion markers. Every miss visited all 5,120 slots. With the new deletion rule, the final median was 38 slots and P99 was 294. Both runs admitted every planned record. This measures index work, separate from end-to-end GET latency.

## Why this matters

The [circular cleaner](ring.md#reclamation-and-durability) retires old data without rebuilding the active index. In the original linear index, a deletion always left a marker. A lookup had to pass through the marker in case another key had collided with the deleted key and landed farther along. A later insertion could reuse a marker. At a fixed live population, the table eventually ran out of never-used slots, the only way to end a miss early. An insertion also had to finish the search before it could safely reuse a hole.

The circular index now counts how many live keys need the search to continue past each slot. A displaced insertion increments the counters from its home slot up to, but excluding, its destination. Deletion reverses that path. As soon as a deleted slot has no remaining dependencies it becomes empty. A live slot stays in place. Reusing an earlier hole preserves the dependencies of keys beyond it. An overwrite or cleaner relocation updates the existing address without adding a dependency.

The [12-byte slot](../src/index.hpp) still contains a 32-bit fingerprint and a 64-bit word. [Packed locations](../src/record_location.hpp) occupy the low 55 bits including length and TTL hints. The circular index uses the upper nine bits for the count. Candidate comparisons, I/O and expiry checks see only the original location. Counts saturate at 511 and then remain pinned until the index is rebuilt. This can leave extra markers under severe collisions. It cannot turn a required marker into an empty slot. The [tests](../tests/store.cpp) exercise 514 keys with an identical hash across a wrap, an overwritten replacement, and the maximum representable location.

The change applies to the experimental circular layout. It adds no bytes per slot and makes no on-disk change. The two-bank and bucket comparisons retain their original deletion behavior. A restart derives the new counters while replaying the retained log. Single-owner INFO exposes `ring_deleted_slots`. This counts index markers, separate from tombstone records still on the device.

## Replacing the live population

The [driver](../tools/ring_churn.cpp) uses an in-memory device with 14,563 data pages, two descriptors, 256-byte binary keys and 8 KiB values. The live records occupy 12,288 pages (84.4%). Each turn removes the oldest 1,024 keys, completes one explicit cleaning pass in slices of at most four extents, checks that the removed keys are absent and inserts 1,024 new keys. One run deletes explicitly and another lets absolute expiry remove the same keys during cleaning. The probe counts below are identical across those two workloads. At every turn, one synthetic miss starts at each possible index slot. The driver also verifies all 20,480 distinct keys against expected values or absence before and after reopening each device.

| Turn | Original markers | New markers | Original median | New median | Original P99 | New P99 |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 0 | 0 | 6 | 6 | 90 | 90 |
| 1 | 477 | 362 | 13 | 12 | 110 | 110 |
| 4 | 956 | 721 | 83 | 35 | 502 | 355 |
| 8 | 1,015 | 688 | 422 | 37 | 1,901 | 292 |
| 12 | 1,023 | 700 | 2,560 | 35 | 5,069 | 584 |
| 16 | 1,024 | 726 | 5,120 | 38 | 5,120 | 294 |

[Original results](results/ring-churn-before.txt) and [counted results](results/ring-churn-counted.txt) have identical page totals at every turn. Explicit deletes took 282,625 page writes and 15 wraps. Expiry during cleaning took 245,761 writes and 14 wraps. The test also checks an idle expiry sweep in a collision chain crossing the end of the table. These workloads establish neither a worst-case probe bound nor admission under concurrent network traffic. A [four-owner network test](route-capacity.md#expired-keys-and-replacement-writes) checks whether expired keys leave room for their replacements during automatic cleaning.

## Ten million resident entries

The [index benchmark](../tools/index_bench.cpp) used one 150,000,000-byte slot array per layout, one worker and ten million operations per phase. It runs the same 85/15 schedule for each layout with synthetic IDs that fit the packed address. Churn replaces roughly 15% of the population once. Both layouts verify all replaced identities. The [forward](results/ring-index-forward.csv) and [reverse](results/ring-index-reverse.csv) orders ran on the local ARM64 macOS host. Times are P99 in **nanoseconds** for the index operation alone.

| Phase | Linear first | Counted second | Counted first | Linear second |
|---|---:|---:|---:|---:|
| Uniform | 375 | 375 | 333 | 375 |
| Half of reads miss | 458 | 417 | 333 | 417 |
| Hot | 250 | 250 | 250 | 250 |
| Churn | 375 | 417 | 416 | 417 |

A new insertion or deletion now traverses the displaced prefix a second time to update counts. The first churn comparison cost an additional 42 ns at P99. The second differed by 1 ns. These short measurements show no consistent churn speedup. The benefit in the longer test is avoiding the observed full-table scans. The 100-billion-entry index trial predates this change and did not exercise this layout.

## Reproduce

Use the [Release build](../README.md#run-locally). The [baseline commit](https://github.com/nphase/towerdb/commit/2e2956d298a45137abdc6cde0d81beb73f5ded68) includes the same driver with the original index. The [regression test](../tests/churn_results.py) compares current output to the retained counted results, including the page counts at every turn.

```sh
cmake --build build --target ring_churn index_bench
./build/ring_churn --full
./build/index_bench 10000000 1 10000000 1 --compare-ring
./build/index_bench 10000000 1 10000000 1 --compare-ring-reverse
python3 -B tests/churn_results.py ./build/ring_churn
```
