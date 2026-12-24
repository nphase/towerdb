# Can the 100-billion-key index fit in 1 TiB?

**The projected index and expiry metadata fit, with about 42.6 GiB left for everything else.** With 64 owners, the estimate is 1,053,777,406,080 bytes. The host also needs memory for its operating system, DMA buffers, networking, caches, recovery and the rest of TowerDB. The densest owner is already at its configured key limit. The projection includes no room for more keys.

[Use the nine-byte option](server.md#dense-circular-index) only when its memory savings justify the lookup cost. The ten-byte option has shorter probe paths and a wider fingerprint on the projected large devices. The default remains twelve bytes. All three use the same durable format.

The [eight-byte layout](word-index.md) reduces this estimate by another 150.14 GB. Its packed-record fingerprint can be shorter. Compare the cost of cold misses before changing the server flags.

## Scope

- The [placement scan](../tools/index_profile.cpp) hashed all **100 billion** eight-byte IDs and counted the home slots of the most populated of 64 owners. It allocated a byte per possible home for each of two layouts. It did not store payloads.
- The [resident test](../tools/index_capacity.cpp) held **250 million** real index entries across 64 owners at once. It used synthetic record positions and checked them on lookup, deletion, insertion and a final scan.
- Full-value tests used four virtual SPDK controllers on one ARM64 Linux guest. Each of two fresh fixtures held **262,144** live records with 8 KiB values. The index was rebuilt in a different layout on restart.
- Qualifying one host requires a live load with expiry and churn followed by independent verification of every record after restart. A 75% cleaning trigger and three pages per record still require about 1.64 PB of logical namespace capacity for the maximum-value initial load.

## How slots work

Each owner with capacity *k* allocates *k* plus ceil(*k* / 6) [dense slots](../src/index.hpp), up to about 85.7% occupancy. Standard and compact allocate *k* plus ceil(*k* / 4), up to 80%. Each dense slot has a one-byte fingerprint followed by eight bytes. The code uses byte arrays and bit casts so it can access unaligned words safely.

In the eight-byte word, 51 bits are normally available for the record byte position plus two reserved offsets. Three bits encode the read size, one indicates expiry, and nine count the live probe paths that continue past this slot. A dense index uses up to eight spare high bits from the position for additional fingerprint bits. The width is fixed before initialization or replay. It depends on the largest offset the entire log could use, including the reserved offsets. Increasing the per-owner log can shorten the fingerprint even if the number of keys stays constant.

The server rejects an address that would overlap the borrowed bits. A matching fingerprint is only a candidate. The engine still compares the full key and validates the record. The [index tests](../tests/store.cpp) cover offset widths from 43 to 51 bits, both sides of the size transitions, all eight read lengths, TTL flags, collisions across slot zero, path saturation and reuse.

## When a miss can stop

For linear probing, every key stored beyond its home crosses each intervening slot, including any deleted markers. After checking the current slot, a read can stop when its count is zero. A saturated count stays conservative until replay. A writer looking for space still walks to a vacant position. The two operations have different return contracts. A read miss returns a position beyond the end so it cannot be reused as an insertion point.

The [engine](../src/engine.cpp) uses the read-only search for GET, the initial MGET candidates, asynchronous overwrite planning and the next candidate after a full-key mismatch. All three counted layouts benefit. The randomized test replaces 100,000 keys in a full 1,024-key population per layout and verifies the survivors.

## Measuring the busiest owner

Owner 36 received 1,562,609,288 keys. The scan used the production hash and matched the ID sum, hash sum and owner count of the [earlier routing scan](route-capacity.md). For each layout it counted the keys whose first probe would be at each slot. The positions of individual records and their fingerprints were not retained.

For a fresh fill of distinct keys, the number of keys continuing beyond a slot is the excess of incoming keys and new arrivals over that slot's capacity of one. Start the circular sweep just after the first global minimum of cumulative arrivals minus slots. This leaves no unprocessed path across the cut. Each crossing contributes one extra probe to a successful lookup. Dividing the key count plus all crossings by the key count gives the exact mean hit cost for this fill, regardless of insertion order.

A miss starting at each possible home ends at either the first empty slot or the first slot with zero crossings. Each segment of length *k*, including its terminal slot, contributes one miss at every distance from one through *k*. Percentiles below give **slot inspections under uniform starting positions**. They are independent of elapsed time, storage service and the actual distribution of miss traffic. The maximum crossing count stayed well below saturation at 511. The model is specific to the fresh load. Deletion, overwrites and an alternative ID set can change the result.

For up to one million IDs the tool also builds each production index, checks the total insertion probes and walks from every home using both stop rules. The one-million-key and routed regression cases run in CI.

## Measurements

The first table includes all per-region expiry bounds and their 64-way hierarchy. The second uses the full owner histogram. Tables three and four use the last 250 million IDs below 100 billion, four workers and no swap during any measured phase. The dense driver places synthetic records near the end of a 6,250,437,158-page span, forcing the 14-bit fingerprint of the planned 64-owner log. The driver erases every eighth key, changes its location hints on reinsertion and checks all 250 million again.

The cold runs use the same ID interval and payload seed for both fixtures. Eight workers load through native mutual TLS using owner-local MSETNX groups. After stopping both processes the checker reads every key and its TTL, then probes a disjoint range of absent IDs. Controller read deltas exclude reopening the image. They agree with per-owner NVMe counters. These small logs permit 16-bit fingerprints even for dense slots. At the projected device size, the resident test gives a better indication of the number of candidate comparisons.

The last two tables compare copies of the same 16,000-key starting images with four owners, 20 mutually authenticated sockets, a 75% cleaning threshold, no value cache and 8 KiB values. C means compact and D means dense. Each minute schedules 153,000 GETs and 27,000 durable SETs, with a 100 ms expiry on one in 16 write rounds.

Dispatch spans the scheduled arrival through send, including time waiting for an earlier reply on the same connection. Reply spans send through verification. The GET percentile includes both intervals. Each percentile can describe a different request. Dispatch share divides total dispatch time by total GET time across all GETs. Backlog is the maximum at a one-second boundary.

Target reads include overwrite probes and cleaning through shutdown. Slow reads and polling gaps come from the final initiator INFO sample, taken before shutdown. The traffic ratio divides controller write bytes by acknowledged SET payload bytes. It cannot measure NAND writes.

| Owners | Keys per owner | Tag bits | Slot bytes | Bytes with expiry | Bytes left in 1 TiB |
|---|---:|---:|---:|---:|---:|
| 4 | 25,000,083,032 | 10 | 1,050,003,487,368 | 1,053,707,203,464 | 45,804,424,312 |
| 16 | 6,250,143,009 | 12 | 1,050,024,025,584 | 1,053,727,814,512 | 45,783,813,264 |
| 64 | 1,562,609,288 | 14 | 1,050,073,441,920 | 1,053,777,406,080 | 45,734,221,696 |

| Layout | Mean hit | Max crossing | Miss stop | Mean miss | p99 | p99.9 | Max miss |
|---|---:|---:|---:|---:|---:|---:|---:|
| compact | 3.000 | 44 | empty | 12.999 | 96 | 169 | 692 |
| compact | 3.000 | 44 | zero crossings | 9.000 | 83 | 155 | 690 |
| dense | 4.000 | 58 | empty | 24.988 | 192 | 343 | 1,141 |
| dense | 4.000 | 58 | zero crossings | 18.990 | 174 | 322 | 1,140 |

| Layout | Slot bytes | Anonymous KiB | Extra candidates on hits | Delete markers |
|---|---:|---:|---:|---:|
| compact | 3,129,198,080 | 3,057,004 | 7,459 | 20,617,847 |
| dense | 2,628,526,464 | 2,568,300 | 45,268 | 23,278,809 |

| Layout | Absent-key stop | Probes | Max probes | Extra candidates |
|---|---:|---:|---:|---:|
| compact | empty | 3,215,708,571 | 479 | 45,203 |
| compact | zero crossings | 2,222,178,145 | 470 | 33,130 |
| dense | empty | 6,148,260,206 | 936 | 360,125 |
| dense | zero crossings | 4,663,260,920 | 899 | 282,717 |

| Loaded as | Reopened as | Load reads | GET + PTTL reads | Extra reads on hits | Miss reads |
|---|---:|---:|---:|---:|---:|
| dense | compact | 43 | 524,300 | 12 | 44 |
| compact | dense | 16 | 524,318 | 30 | 80 |

| Run | GET p99 ms | Dispatch p99 ms | Reply p99 ms | Dispatch share of GET time | SETs by cutoff | Max backlog | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-C | 873.464 | 870.318 | 10.093 | 96.74% | 26,998 | 3,101 | 0.74 |
| 2-D | 1,020.264 | 1,017.119 | 7.176 | 97.42% | 26,997 | 2,852 | 2.86 |
| 3-D | 5,662.310 | 5,662.310 | 36.241 | 99.88% | 26,834 | 13,123 | 514.52 |
| 4-C | 11,223.958 | 11,223.958 | 40.042 | 99.92% | 22,785 | 28,153 | 11,137.30 |

| Run | Target reads | Reads ≥5 ms | Of those, all polls <250 µs apart | SET groups | Cleanups | Relocated pages | Bytes per SET payload byte |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-C | 376,858 | 1,098 | 449 | 21,299 | 34,656 | 331,635 | 8.74 |
| 2-D | 396,017 | 868 | 372 | 21,939 | 39,441 | 390,327 | 9.93 |
| 3-D | 308,144 | 3,340 | 2,832 | 15,352 | 17,459 | 129,306 | 4.57 |
| 4-C | 304,175 | 6,764 | 6,264 | 14,892 | 16,474 | 121,542 | 4.39 |

## What to use

**Keep the nine-byte option for memory-constrained trials.** At 250 million keys it saved 500,671,616 bytes (16.0%) against compact. Stopping at zero crossings cut probes on 250 million absent IDs by 24.2% for dense and 30.9% for compact. Dense still made over eight times as many extra candidate comparisons on those misses. On the small devices each layout could use 16 bits of tag. The extra reads on hits were 30 versus 12, with another 80 versus 44 reads for the 262,144 absent IDs. Both restarts verified every value and TTL.

**No layout consistently improved latency.** All four owners accepted enough SETs to cover a full log span within each minute. All 108,000 SETs eventually succeeded, and the four cold checks covered all 64,000 key states. The last run still had 4,215 writes outstanding at the cutoff and needed over 11 seconds to drain. Compact had the lower scheduled GET p99 in the first pair and the higher p99 in the second. Even the lowest send-to-verified-reply p99 of 7.176 ms exceeded the 250 µs budget.

Dispatch accounted for at least 96.74% of total GET time. A delayed reply can hold up many scheduled requests on its socket. In the last run 6,264 of 6,764 slow reads had no measured gap of 250 µs between owner polls. That leaves target processing, guest scheduling and underlying storage to separate. Runs three and four had fewer cleanups and relocated fewer pages, yet both ran slower. These loopback measurements cannot establish physical drive latency or explain the original remote tail on their own.

## Durability and compatibility

The [power-loss model](../tests/crash.cpp) tested all nine combinations of writing and reopening index widths with two explicit flushes and with [descriptor FUA](descriptor-fua.md). The five new combinations involving dense slots each passed 468 ordinary and 396 FUA traces. The resulting 4,320 additional traces include successful completions, torn writes, conditional and unconditional batches, wraparound and collision chains. Simulated interruptions cannot prove physical drive behavior.

The [native and Seastar fixtures](results/dense-index/collisions.jsonl) force four 256-byte keys to share the same 16-bit fingerprint and home slot. A dense lookup reads one, two and three candidates for the three live keys, then three for the absent key. Each run includes expiry, slot reuse, 400 overwrites, two log wraps and a restart on the other runtime with the other width. The [inspection test](../ci/inspect_trial.py) compares read-only verification on one controller and four-controller sets. It rejects corrupt bytes and inadequate key limits.

### Recovery at the end of a large namespace

The [sparse SPDK test](../ci/dense_span.py) addressed the last pages of the planned slices directly. It ran a single owner at each size. Private tmpfs files backed the namespaces. Each file allocated only 45,056 bytes. This checks address arithmetic and record placement across the wrap with real NVMe/TCP commands. It cannot measure drive latency, media durability or capacity under a full population.

| Slice model | Logical pages | Tag bits | Unused pages at wrap, native writer | Unused pages at wrap, Seastar writer |
|---|---:|---:|---:|---:|
| 4 owners | 100,000,332,136 | 10 | 0 | 1 |
| 16 owners | 25,000,572,044 | 12 | 1 | 2 |
| 64 owners | 6,250,437,160 | 14 | 2 | 0 |
| Maximum supported ring | 549,755,813,889 | 8 | 0 | 1 |

Each trial seeded an empty circular log near the end, then wrote two 8 KiB values at high addresses and a third at the beginning. The four 256-byte keys have distinct 16-bit tags but share the shorter tag and home slot 39 of 40. Both before and after the process kill, three GET hits and a miss required one, two, three and three candidate reads. A conditional batch with one conflicting key left both values unchanged.

[All eight restarts](results/dense-index/spans.jsonl) passed on the opposite runtime. The checker read the three extents and both descriptors directly from each file and compared them byte for byte, including CRCs and skipped pages. The offline checker also reopened each image with both index widths. Controller counters recorded 49,152 bytes written during each load and zero during verification.

Finally the test changed the last value byte of the second record on each stopped image. The dense and compact offline checks and the dense server all rejected each damaged image with a record CRC32C error. All 24 rejections left the namespaces untouched.

## Reproduce

Check the [saved results](results/dense-index) and recompute the 100-billion-ID memory plan from the repository root.

```sh
python3 -B ci/dense_report.py
python3 -B tests/dense_index.py
python3 -B ci/route_capacity.py docs/results/routes-100b.json --owners 4 16 64 --dense-index --expiry-index
```

To rerun the experiments, use the [allocator image](allocator.md#reproduce) with 12 CPUs, at least 8 GiB of guest memory and room for private controller files and a build. The driver runs one large index at a time.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/dense_index.sh
```
