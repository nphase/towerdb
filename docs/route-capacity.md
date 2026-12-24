# Owner capacity at 100 billion keys

**Four owners would need at least 25,000,083,032 key positions each to admit this set.** With `--keys 25000000000`, owner 0 would reach its limit while the other three still had 83,032 free positions in total. The [server](../src/server.cpp) applies `--keys` to each engine independently. An owner cannot use another owner’s free slots.

## What was counted

The [streaming scan](../tools/route_counts.cpp) hashed each eight-byte little-endian integer from 0 through 99,999,999,999 with the [production hash function](../src/store.cpp). These are the same IDs used in the [two-host resident index test](experiments.md#concurrent-100-billion-entry-index-check). That test evenly divided ID ranges. Here each key selects a partition using the high 16 bits of its hash. The partition number modulo the owner count selects the owner. The [saved histogram](results/routes-100b.json) contains 65,536 counts, ranging from 1,520,491 to 1,531,180 keys, plus sums of IDs and hashes modulo 2⁶⁴.

An ARM64 Linux repeat using GCC 13.3 and 11 workers matched all 65,536 counts and both sums from the eight-worker Apple Clang run. The two scans used different range boundaries. They used the same hash implementation.

The [report](../ci/route_capacity.py) checks the total and the closed-form sum of IDs. It adds the partitions for each owner count without hashing again. No layout from two through 64 owners fits this set with just the rounded-up mean per owner. The size of that shortfall varies. With 48 owners, 16 owners receive 1,366 partitions each and 32 receive 1,365. With 64 owners each gets exactly 1,024 partitions. There is still variation within partitions.

The [optional loader check](live-capacity.md#checking-a-planned-population-against-the-live-server) compares these limits against the running server before sending records, then checks the key count of each owner.

The [adaptive cleanup projection](headroom.md#capacity-projection) uses the same histogram to calculate how many additional full-size overwrites the busiest owner can accept before first cleanup. Keep the fixed threshold for sizing the initial population.

## Initial load sizing

The [foreground turnover calculation](live-churn.md#can-the-schedule-turn-over-every-log) uses the measured routing histogram to check whether a proposed 85/15 schedule can write a full log of 8 KiB values on every owner.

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

At four owners the modeled circular layout requires about 1.504 TB for slots and expiry metadata and 1.6384 PB of storage. The [multi-controller layout](nvme-set.md) distributes equal owner slices across devices. A four-controller configuration would require about 409.6 TB per device at this width. With 64 owners and 64 controllers the requirement is about 25.60 TB per device. The scan held counters only. It did not allocate the indexes, write the values, serve requests or recover at 100 billion keys. Neither the 75% trigger nor the higher [experimental triggers](queue-recovery.md#earlier-cleaning-and-write-cost) establish sustainable admission or device endurance.

### Eight-byte slots

Use `python3 -B ci/route_capacity.py docs/results/routes-100b.json --word-index --expiry-index` to size the [eight-byte option](word-index.md). The 64-owner plan allocates 903,634,629,632 bytes with all expiry levels. For the same data, 32 owners would each need more than the supported 2³³ − 1 data pages. The key limit remains independent of how many slots back it.

### Dense slots

The [nine-byte index](dense-index.md) changes the number of slots and the size of the expiry hierarchy. The fingerprint depends on the logical size of one owner slice. The placement scan measures the busiest owner in the 64-owner plan over all 100 billion IDs.

```sh
python3 -B ci/route_capacity.py docs/results/routes-100b.json --owners 4 16 64 --dense-index --expiry-index
```

### Compact slots

The tables above use the default twelve-byte slots. With `--ring --compact-index`, keep the same per-owner limits, page counts and expiry hierarchy. Multiply the slot count alone by ten. The [index comparison](compact-index.md) checks the smaller allocation against the same routing histogram. The loader checks reported slot bytes against the configured key limit and index width when those fields are available.

```sh
python3 -B ci/route_capacity.py docs/results/routes-100b.json --owners 4 16 64 --compact-index --expiry-index
```

## Physical capacity of controller sets

Using the saved 100 billion ID histogram, 64 owners and the 75% cleaning trigger, an empty [rotated set](rotated-set.md) needs **1,638,514,733,088,768 bytes** of provisioned namespaces to hold the initial 8 KiB values without starting reclamation. This is a sizing calculation. A single host with these live values, a full recovery and sustained write admission remains unverified.

| Owners | Members | Owners per member | Logical pages per owner | Ordinary pages per member | Rotated pages per member | Rotated bytes per member |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 4 | 16 | 6,250,437,160 | 100,006,994,560 | 100,007,002,752 | 409,628,683,272,192 |
| 64 | 8 | 8 | 6,250,437,160 | 50,003,497,280 | 50,003,501,376 | 204,814,341,636,096 |
| 64 | 16 | 4 | 6,250,437,160 | 25,001,748,640 | 25,001,750,688 | 102,407,170,818,048 |
| 64 | 32 | 2 | 6,250,437,160 | 12,500,874,320 | 12,500,875,344 | 51,203,585,409,024 |
| 64 | 64 | 1 | 6,250,437,160 | 6,250,437,160 | 6,250,437,672 | 25,601,792,704,512 |

The logical slice includes the two descriptor addresses. Rotation uses those two pages as guards and reserves 512 extra 4 KiB pages per owner. The difference is 128 MiB across 64 owners. A set divides whole owners equally among members, with one equal-sized namespace per member. The member count must divide the owner count. For an offline conversion, size the destination from the **actual source's logical page count**, which can exceed this minimum, and retain separate room for the original media and backup.

```sh
python3 -B ci/route_capacity.py docs/results/routes-100b.json --owners 64 --set-members 4 8 16 32 64
```

[Live preflight](live-capacity.md#checking-a-planned-population-against-the-live-server) verifies the logical and physical counts separately. Add headroom for service traffic and growth before provisioning.

## Initial write volume with conditional batches

This [calculation](../ci/insert_report.py) uses the same 100 billion distinct IDs, full 8 KiB values, four owners, eight loader workers and a durable journal checkpoint every 65,536 keys. It assumes an uninterrupted fill with no reclamation, updates, expiry or refusals. Each successful [conditional batch](live-capacity.md#conditional-batches) shares a single descriptor publication among up to seven keys. Each key still consumes three data pages. Each owner initializes one additional descriptor.

| Method | Publications | Data and descriptor bytes written |
|---|---:|---:|
| SET NX | 100,000,000,000 | 1,638,400,000,016,384 |
| MSETNX lower bound | 14,285,714,286 | 1,287,314,285,731,840 |
| MSETNX upper bound | 14,327,566,966 | 1,287,485,714,309,120 |

The lower bound rounds the total key count up to groups of seven. At each of the 1,525,879 journal checkpoints each worker can have one incomplete group per owner. With at most six unused places in each such group, the upper bound is the integer part of `(keys + 6 × workers × owners × checkpoints) / 7`. Count two flushes per publication plus the initialization barriers. The table excludes the client journal and filesystem or device write amplification.

A [full grouping scan](mset-runs.md#counting-an-uninterrupted-load) now places the four-owner result inside these bounds at 14,306,638,473 publications and 1,287,399,991,201,792 bytes. With 64 owners, eight workers and the same checkpoint size, the scan counted 14,620,541,909 publications. Combining adjacent data writes would reduce the 64-owner data command count from 100 billion to 28,794,635,317 at the same byte volume.

This saves about **351 TB of modeled writes** during initial load. Required namespace space is unchanged because descriptor pages are reused. The [live comparison](live-capacity.md#conditional-batches) concerns a smaller population. The model establishes no load time or SSD lifetime at full scale.

## Live boundary checks

[Two four-owner SPDK trials](live-capacity.md) loaded the first 32,687 and the last 32,446 IDs separately. Both matched the predicted key limit at the busiest owner. Each reopened after process loss and verified every value plus one refused neighboring ID.

The [integration test](../tests/route_capacity.py) sends IDs 0 through 256 with distinct 8 KiB values to two file-backed ring reactors. They split 133 and 124. With a limit of 129 the server refuses exactly four SETs. With 133 per owner it accepts all 257. At 540 pages per owner there is no cleaning on first load. Reducing the slice to 539 pages triggers cleaning on the busier owner. The test kills the server in each case, reopens the files and verifies every value and every expected miss. A separate Python hash checks all 65,536 bins for small ranges near both ends of the full ID space, including uneven worker splits.

The [optional expiry index](expiry.md#capacity-cost) adds upper levels above those regional bounds. Use `--expiry-index` with the capacity report to account for them. The [full-size expiry check](expiry.md#full-size-deadline-arrays) allocated and verified the deadline arrays for both four and 64 owners.

## Expired keys and replacement writes

**A key can already miss on GET and still consume a position in the index.** In this four-owner trial, reserving 64 more key positions per owner let all 512 replacement SETs succeed on the first attempt. With just enough space for the original keys, 42 and 47 replacements were refused. The [server counters](server.md#options-and-semantics) identified every refusal as a key limit. None came from the storage page budget. A [separate four-owner comparison](expiry.md#replacement-writes-scheduled-at-100-ms) kept the key limit full, scheduled new IDs starting 100 ms after expiry and varied the expiry budget.

The [network test](../tests/route_recovery.py) uses a fresh 64 MiB RAM-backed SPDK NVMe/TCP namespace in each run. Each native owner has 4,096 pages. It uses durable replies, asynchronous overwrites, a 94% circular cleaning trigger, paced SET groups of up to eight and [queued GETs](write-delays.md#serving-independent-queued-gets). It sends eight-byte IDs with versioned 8 KiB values. This is an admission and recovery test with bursts of writes. It has no scheduled latency target.

1. The 4,608 IDs split 1,132 / 1,131 / 1,212 / 1,133. At the mean limit of 1,152, the server refuses exactly 60 SETs on owner 2. Kill the server. Reopen with a higher key limit and confirm all 4,548 acknowledged payloads and 60 misses.
2. Insert the missing keys and overwrite the entire population three times. On each owner delete 64 keys and give 64 others a one-millisecond TTL. Wait 20 ms and confirm all 512 GETs miss.
3. Record how many expired keys still count toward each owner's limit. Attempt 128 fresh IDs on each owner with the same page budget. Recheck every value and miss after the index counts settle. Retry only explicitly refused writes, with a different value version.
4. Kill the server again. Export the namespace while offline and verify that the export issued no writes or unmaps. On both the original namespace and restored files, check 4,608 current values and 512 misses.

An [initial comparison](results/docker-routing-pilot.txt) observed 43 and 46 replacement refusals at the smaller limit. A [repeat with the new counter](results/docker-routing-limits.txt) separated key limits from page pressure. In each series the second pair reverses the order. The table shows the instrumented repeat. The retained count is a sample before replacement begins. Sweeps can free more positions as writes arrive.

| Key limit per owner | Retained on owner 2 | Refused replacements | Other owners refused | Cleaning publications | Final checks per copy |
|---:|---:|---:|---:|---:|---:|
| 1,212 | 55 | 42 | 0 | 3,835 | 5,120 |
| 1,276 | 56 | 0 | 0 | 3,836 | 5,120 |
| 1,276 | 55 | 0 | 0 | 3,836 | 5,120 |
| 1,212 | 56 | 47 | 0 | 3,836 | 5,120 |

All retries succeeded. Adding 64 positions covers this specific 64-key expiry burst on each owner. For a real deployment, measure the largest number of expired records awaiting a sweep alongside the live population and expected growth on each owner. A slower sweep or larger burst can exceed this allowance. The experiment does not bound expiry latency at full scale.

## Counts at the publication boundary

A separate repeat of the SPDK test failed the immediate DBSIZE check following acknowledged retries. The failed run stopped at the count assertion before verifying individual values or exporting the namespace. It did not capture the differing counts. The earlier completed runs above are retained.

The [reactor](../src/reactor.hpp) could finish a durable SET and begin reading a cleaning slice in the same pass. Previously the server suppressed count updates throughout both stages. A remote client could receive the ACK while its next DBSIZE saw the older count. The owner now saves the key and logical byte counts before staging a group. During an unfinished publication it exposes those saved counts. After the final flush the newly published counts are visible even if the cleaner has started. A queued INFO or DBSIZE also refreshes the local owner's counters before taking the aggregate. Different owners still report independently.

The [deterministic regression](../tests/reactor.cpp) starts with 62 three-page records, then inserts the 63rd to cross the cleaning trigger. It checks that 62 remains visible during the foreground write and 63 becomes visible at the ACK while cleaning is in progress. The cleaner stages an expiry. The test checks that the public count stays at 63 until the cleaner's own final flush, then returns to 62. The network test retains the immediate DBSIZE assertion without polling for the expected answer after the retry.

All [12 post-fix runs](results/docker-routing-counts.txt) passed the immediate check. They completed 61,440 value or miss checks on the recovered namespaces and another 61,440 on the restored files. All six runs with 64 extra positions per owner accepted every replacement on the first attempt. These are process crashes on powered, RAM-backed storage.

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

For the four-owner expiry and recovery checks, build the [isolated SPDK fixture](ring.md#reproduce). The test requires CPUs 1, 2, 4, 6 and 8 in the container. Every run creates a new in-memory target. The exact counts at the time of the sweep depend on timing.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh route-recovery
```
