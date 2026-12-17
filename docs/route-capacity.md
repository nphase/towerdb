# Owner capacity at 100 billion keys

**Four owners would need at least 25,000,083,032 key positions each to admit this set.** With `--keys 25000000000`, owner 0 would reach its limit while the other three still had 83,032 free positions in total. The [server](../src/server.cpp) applies `--keys` to each engine independently. An owner cannot use another owner’s free slots.

## What was counted

The [streaming scan](../tools/route_counts.cpp) hashed each eight-byte little-endian integer from 0 through 99,999,999,999 with the [production hash function](../src/store.cpp). These are the same IDs used in the [two-host resident index test](experiments.md#concurrent-100-billion-entry-index-check). That test evenly divided ID ranges. Here each key selects a partition using the high 16 bits of its hash. The partition number modulo the owner count selects the owner. The [saved histogram](results/routes-100b.json) contains 65,536 counts, ranging from 1,520,491 to 1,531,180 keys, plus sums of IDs and hashes modulo 2⁶⁴.

An ARM64 Linux repeat using GCC 13.3 and 11 workers matched all 65,536 counts and both sums from the eight-worker Apple Clang run. The two scans used different range boundaries. They used the same hash implementation.

The [report](../ci/route_capacity.py) checks the total and the closed-form sum of IDs. It adds the partitions for each owner count without hashing again. No layout from two through 64 owners fits this set with just the rounded-up mean per owner. The size of that shortfall varies. With 48 owners, 16 owners receive 1,366 partitions each and 32 receive 1,365. With 64 owners each gets exactly 1,024 partitions. There is still variation within partitions.

## Initial load sizing

Only the ID distribution was measured at full scale. The table models an initial load of distinct keys with 8 KiB values, durable publication after every SET, no deletes or overwrites and the default 75% circular cleaning trigger. Each record occupies three 4 KiB pages including its header and checksum. A 256-byte key with the same value also takes three pages, but its hash distribution may differ.

- **Largest** is the smallest per-owner `--keys` setting that could hold this exact population, assuming adequate device space. It leaves no capacity for growth on the busiest owner.
- **Over mean limit** counts all keys above the rounded-up mean limit on their respective owners. **Spare keys** counts unoccupied positions when every owner is configured for the busiest one.
- **Index + expiry** includes 12 bytes per slot and eight bytes per 256-slot region. An owner with capacity *k* allocates *k* plus ceil(*k* / 4) slots. These figures exclude allocator overhead, cache, DMA buffers and process memory. The ring uses one index. The two-bank layout can require a second one.
- **Pages per owner** is the minimum equal slice length that keeps the busiest owner strictly below the [cleaning trigger](../src/engine.hpp) after the last SET. This accounts for two descriptor pages, two wrap pages, three relocation pages and the small-device cap on the trigger. **Namespace TB** is the sum of those equal slices in decimal TB. It excludes replication and spare devices.

| Owners | Smallest | Largest | Over mean limit | Spare keys | Index + expiry bytes | Pages per owner | Namespace TB |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 100,000,000,000 | 100,000,000,000 | 0 | 0 | 1,503,906,250,000 | 400,000,000,008 | 1,638.400000 |
| 2 | 49,999,945,551 | 50,000,054,449 | 54,449 | 108,898 | 1,503,907,887,744 | 200,000,217,804 | 1,638.401784 |
| 4 | 24,999,971,417 | 25,000,083,032 | 83,032 | 332,128 | 1,503,911,244,896 | 100,000,332,136 | 1,638.405442 |
| 8 | 12,499,897,038 | 12,500,119,038 | 275,063 | 952,304 | 1,503,920,571,840 | 50,000,476,160 | 1,638.415603 |
| 16 | 6,249,895,909 | 6,250,143,009 | 417,606 | 2,288,144 | 1,503,940,661,760 | 25,000,572,044 | 1,638.437489 |
| 24 | 4,165,500,638 | 4,167,331,945 | 8,489,705 | 15,966,680 | 1,504,146,374,208 | 16,669,327,788 | 1,638.661599 |
| 32 | 3,124,918,078 | 3,125,141,923 | 670,139 | 4,541,536 | 1,503,974,550,784 | 12,500,567,700 | 1,638.474410 |
| 48 | 2,082,744,223 | 2,084,479,399 | 16,491,666 | 55,011,152 | 1,504,733,566,656 | 8,337,917,604 | 1,639.301304 |
| 63 | 1,586,822,944 | 1,588,484,968 | 18,226,124 | 74,552,984 | 1,505,027,457,360 | 6,353,939,880 | 1,639.621478 |
| 64 | 1,562,408,648 | 1,562,609,288 | 994,046 | 6,994,432 | 1,504,011,440,128 | 6,250,437,160 | 1,638.514599 |

At four owners the modeled circular layout requires about 1.504 TB for slots and expiry metadata and 1.6384 PB of storage. The current SPDK group splits **one namespace**. The scan held counters only. It did not allocate the indexes, write the values, serve requests or recover at 100 billion keys. Neither the 75% trigger nor the higher [experimental triggers](queue-recovery.md#earlier-cleaning-and-write-cost) establish sustainable admission or device endurance.

## Live boundary checks

The [integration test](../tests/route_capacity.py) sends IDs 0 through 256 with distinct 8 KiB values to two file-backed ring reactors. They split 133 and 124. With a limit of 129 the server refuses exactly four SETs. With 133 per owner it accepts all 257. At 540 pages per owner there is no cleaning on first load. Reducing the slice to 539 pages triggers cleaning on the busier owner. The test kills the server in each case, reopens the files and verifies every value and every expected miss. A separate Python hash checks all 65,536 bins for small ranges near both ends of the full ID space, including uneven worker splits.

## Reproduce

The saved scan used eight workers on Apple silicon with Apple Clang 21. For the Linux repeat, change the worker count to 11 and compare all JSON fields except `workers`. For a smaller run, reduce the count and choose no more workers than IDs. The last command runs the live boundary checks against loopback.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target route_counts towerd -j4
build/route_counts 0 100000000000 8 > build/routes-100b.json
python3 -B ci/route_capacity.py build/routes-100b.json
python3 -B ci/route_capacity.py docs/results/routes-100b.json --owners 4 16 32 --ring-start-pct 94
ctest --test-dir build -R '^route_capacity$' --output-on-failure
```
