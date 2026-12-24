# One host, 100 billion index entries

**All 100 billion routed entries and their expiry bounds fit on one host.** The [production circular index](../src/index.hpp) and [expiry arrays](../src/expiry.hpp) occupied **903,634,629,632 bytes (841.58 GiB)**. A second pass found the expected record position and read hints for every ID. This closes the single-host index test. The [largest verified population with 8 KiB values](live-capacity.md#one-million-full-values) remains one million records.

**Keep the eight-byte layout opt-in.** It saves 150,142,776,448 bytes (14.25%) against the [nine-byte plan](dense-index.md) with the same 64 owners. In return, more probes are necessary as the table fills. At the largest span tested, packed records sometimes have only an eight-bit fingerprint. In a controlled comparison, 1.41% of successful searches and 10.02% of misses then encountered an extra candidate. On cold storage, this can put additional I/O inside the slowest 1% of requests.

## What was resident

One 32-vCPU x86-64 N2 extended-memory VM had 864 GiB configured, Ubuntu 24.04, transparent huge pages enabled and swap disabled. The [driver](../tools/routed_resident.cpp) allocated all 64 indexes and all levels of each expiry hierarchy in a single process. Each worker owned two indexes. The workers exchanged batches of hashes in ID order, keeping only 16,777,216 inputs in flight. Each owner processed its own probes and updates. The driver prefetched upcoming home slots, without changing the server's request path.

- Hash every eight-byte little-endian integer from 0 through 99,999,999,999. Route by the high 16 bits modulo 64. [The independent histogram](results/routes-100b.json) predicts 1,562,609,288 entries on owner 36, the busiest. All owners get that key limit and 1,757,935,449 slots each.
- Allocate 900,062,949,888 bytes of slots, 3,515,871,232 bytes of leaf deadlines and 55,808,512 bytes of parents. One leaf covers 256 slots. Every sixteenth owner-local entry gets a synthetic expiry, for 6,250,000,029 in total. Check the root against the first due time and check every expiring entry's leaf bound on the second pass.
- Use a unique three-page extent per entry in each owner's modeled log, ending near the high address limit of a 6,250,437,158-page data area. Recompute the owner-local ordinal on lookup. Verify the encoded address, three-page read hint and expiry bit. Compare the sum of addresses against a closed-form calculation and the hash sum and all 64 owner totals against the saved scan.
- Probe 97,656,250 disjoint IDs starting at 100 billion in steps of 1,024. Check their routing against a [separate Python calculation](results/word-index/misses.json). The match callback rejects all absent candidates. This measures search work. Full key comparisons require the separate record tests below.

No payloads, physical devices or networking participated in this measurement. The 8 KiB value model at the 75% cleaning trigger requires [1,638,514,598,871,040 bytes of logical storage](route-capacity.md#initial-load-sizing) for the initial load. The 182.42 GiB left on a hypothetical 1 TiB node must cover everything else, including the operating system, DMA, caches, clients and peak recovery memory.

## Measuring residency

This table uses [Linux process counters](results/word-index/resident.jsonl) from the end of each pass. Allocation and building the expiry tree count toward fill time. The other durations are differences of cumulative times. The complete run took 19 minutes 41 seconds. Each snapshot reported 841.79 GiB of anonymous resident memory and zero swap. Index construction and the second pass each made 499,729,366,471 slot inspections. At most 0.0061% of the aligned hits could have needed an extra key check. The longest probe is a maximum. Extra candidates count comparisons, so one search can contribute more than once.

| Pass | IDs | Seconds | Anonymous KiB | Probes/ID | Longest | Extra candidates |
|---|---:|---:|---:|---:|---:|---:|
| fill | 100,000,000,000 | 669.350 | 882,678,048 | 4.997 | 2,110 | 6,095,423 |
| verify | 100,000,000,000 | 509.987 | 882,678,048 | 4.997 | 2,110 | 6,095,423 |
| miss | 97,656,250 | 1.221 | 882,678,048 | 32.958 | 1,920 | 48,809 |

## What a miss costs on the busiest owner

The [placement driver](../tools/index_profile.cpp) counts how many IDs start at each home on owner 36. For a fresh table, a queue of arrivals minus occupied slots gives the exact number of probe paths continuing past each slot. The driver walks the ring from an empty slot and counts how many homes need each possible number of inspections. The small test cross-checks every starting position against actual index lookups. Miss percentiles below assume uniformly distributed homes. They count slots inspected, independently of key comparisons and I/O latency.

| Layout | Mean hit | Max crossing | Saturated | Mean miss | Miss p99 | Miss p99.9 | Max miss |
|---|---:|---:|---:|---:|---:|---:|---:|
| compact | 3.000 | 44 | 0 | 9.000 | 83 | 155 | 690 |
| dense | 4.000 | 58 | 0 | 18.990 | 174 | 322 | 1,140 |
| word | 5.000 | 78 | 1,257 | 33.004 | 300 | 551 | 1,977 |

A read-only miss at p99 inspects **300 slots** with the eight-byte layout, up from 174 with nine bytes and 83 with ten. The [new scan](results/word-index/profile.json) found 1,257 positions with at least 63 continuing paths among 1,757,935,449 slots. Those positions remain conservative until the index is rebuilt. Further churn can increase their number. The observed mean of 32.958 probes across the 64-owner miss sample agrees closely with the busiest owner's 33.004 under uniform starting positions.

## How often a short tag needs an extra comparison

This table measures the **fraction of searches** that touched at least one additional candidate. The [precision test](results/word-index/precision.jsonl) held the last eight million IDs across four owners and used identically placed homes for all six layouts. It evaluated eight million successful lookups and eight million disjoint misses, erased every eighth ID, changed its read and expiry hints, reinserted it and rechecked all eight million locations. Offset 64 forces every record to start inside a page. Actual packed traffic depends on the distribution of offsets. macOS lacks the Linux process counters, so the zero memory fields in this file are unavailable measurements.

| Start | Tag bits | Data pages | Hits | Misses | Hits after refill |
|---|---:|---:|---:|---:|---:|
| Aligned | 16 | 6,250,437,158 | 0.0058% | 0.0503% | 0.0058% |
| Offset 64 | 8 | 6,250,437,158 | 1.4073% | 10.0159% | 1.4073% |
| Offset 64 | 10 | 2,147,483,647 | 0.3789% | 2.9848% | 0.3789% |
| Offset 64 | 12 | 536,870,911 | 0.0974% | 0.7859% | 0.0974% |
| Offset 64 | 14 | 134,217,727 | 0.0256% | 0.1998% | 0.0256% |
| Offset 64 | 16 | 33,554,431 | 0.0058% | 0.0503% | 0.0058% |

## Full-value cold restarts

This table covers two fresh [SPDK populations](results/word-index/live.jsonl). Each run wrote 2 GiB of values over mutual TLS to four file-backed NVMe/TCP controllers using conditional batches, killed the server, restarted the target and reopened on the other layout. With the TowerDB cache off, the verifier checked every value and required its TTL to indicate a persistent key. The baseline was two controller reads per hit, one for GET and one for PTTL. The client also issued 262,144 disjoint misses. Both layouts used 16-bit tags on these small controllers.

| Cold index | Records | Bytes written on reopen | Extra hit reads | Miss reads |
|---|---:|---:|---:|---:|
| Dense | 262,144 | 0 | 30 | 80 |
| Word | 262,144 | 0 | 22 | 125 |

## Scheduled 85/15 traffic

The [four one-minute runs](results/word-index/minute) used the same saved starting images and the same schedule with 16,000 eight-byte keys, 8 KiB values, expirations, mutual TLS, durable writes, 20 client connections and four owners. The client, server and SPDK AIO controllers shared one Linux guest. The server had its record cache disabled. D denotes the nine-byte dense layout and W the eight-byte word layout. Each minute scheduled 153,000 GETs and 27,000 SETs. After draining, the test killed the process and reopened the images with the standard index to check every final value or absence.

| Run | GET p99 ms | Dispatch p99 ms | Reply p99 ms | Dispatch / GET time | Prior reply / dispatch time | Late GETs | Reply ≥250 µs |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-D | 1,325.400 | 1,321.206 | 9.257 | 98.43% | 99.98% | 130,054 | 123,994 |
| 2-W | 1,650.459 | 1,646.264 | 13.189 | 98.92% | 99.99% | 132,844 | 125,908 |
| 3-W | 34,493.956 | 34,493.956 | 63.504 | 99.98% | 100.00% | 152,778 | 138,005 |
| 4-D | 15,015.608 | 15,015.608 | 42.271 | 99.96% | 100.00% | 152,774 | 136,087 |

Dispatch starts at the scheduled arrival. Waiting for the prior reply on the same connection accounts for most of that time. The two percentage columns are ratios of totals. The three p99s describe different distributions and cannot be added. The final column counts GETs where send through verification alone reached the deadline, including requests that had already waited 250 µs to be sent.

| Run | SETs by cutoff | Peak backlog | At cutoff | Drain ms | Target reads | Initiator reads ≥5 ms | Slow with poll gaps <250 µs | Cleanups | Bytes written / payload byte |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-D | 26,999 | 3,866 | 2 | 0.47 | 404,323 | 1,273 | 437 | 41,517 | 10.40 |
| 2-W | 26,869 | 5,234 | 857 | 212.70 | 383,630 | 1,786 | 386 | 36,350 | 9.14 |
| 3-W | 14,137 | 85,732 | 85,732 | 34,387.23 | 304,739 | 13,233 | 2,570 | 16,609 | 4.42 |
| 4-D | 21,257 | 38,249 | 38,249 | 15,975.40 | 304,407 | 8,182 | 2,278 | 16,520 | 4.41 |

The slow-read column comes from the initiator. The next column counts the subset where each gap between polls was below 250 µs. These commands remained slow even with regular polling. The write ratio includes cleaning and descriptors at the controller boundary. Measuring physical flash wear requires a drive with media counters.

**All 108,000 writes succeeded after the queues drained, and all 64,000 post-restart checks passed.** All 240 one-second windows missed the 250 µs GET target. Each layout had a much slower second run. The worst eight-byte minute accumulated 85,732 unfinished requests and needed another 34.39 seconds to drain. In each run, 123,994 to 138,005 GETs spent at least 250 µs between dispatch and reply verification alone. The target allows 1,530 late GETs per minute. The two slowest runs had 8,182 and 13,233 initiator reads lasting at least 5 ms, up from 1,273 and 1,786. This shared guest cannot isolate the index's effect from CPU scheduling and controller delays. Use independent hosts and physical drives for the next latency comparison.

## How the word is encoded

Use [`--ring --word-index`](server.md#eight-byte-circular-index) for the server or [`towerctl --word-index`](operations.md) during offline verification. The default stays unchanged. Restarting with another layout rebuilds the DRAM index from the same circular log. There is no record format change.

For a limit of *k* keys the allocation contains *k* + ceil(*k* / 8) slots, up to 88.89% occupancy. One 64-bit slot contains the following fields.

| Bits | Meaning |
|---|---|
| 58–63 | Live probe paths continuing past this slot. At 63 the count stays saturated until rebuild, so a reader may keep searching but cannot stop too early. |
| 54–57 | Three read-size bits and one expiry bit. |
| 53 | Select page-aligned or byte-offset representation. |
| 0–52 | For aligned records, a page number and 16-bit tag. For packed records, a byte offset plus two and the remaining tag bits. Zero and one are reserved for unused and deleted slots. |

The byte representation takes at least 37 bits for the offset, and enough to encode the last byte including the sentinel adjustment. An owner must have fewer than 2³³ data pages. This excludes the 32-owner plan for the full-value population. A short match still returns the full 16-bit search tag so an overwrite or relocation can switch to aligned storage. A real candidate must pass the engine's full-key comparison.

## Recovery and fault coverage

The [forced collisions](results/word-index/collisions.jsonl) used 256-byte keys sharing the same home and 16-bit tag on native C++ and Seastar. Both runtimes handled expiration, removal, 400 overwrites, relocation and two wraps. Reading the three stored aliases and a missing key took 1, 2, 3 and 3 controller reads with the word index.

In [eight sparse namespace tests](results/word-index/spans.jsonl), distinct full tags agreed on their low 8, 10, 12 or 14 bits. A packed batch near the end of each log took 1, 1, 2 and 2 reads for the same search pattern. After moving two records to aligned locations and wrapping the log, the counts fell to 1, 1, 1 and 1. Reopening on the other runtime reproduced them without writes. The checker also compared descriptor and record bytes independently. Corrupting one byte in each image caused all 24 opens to reject the checksum, covering both offline layouts and the opposite server runtime. The sparse files exercised high addresses with only three live records each.

The [fault model](../tests/crash.cpp) exercises all 16 writer and reader layout pairs. The seven new pairs added 6,048 simulated failure cases across coalesced MSET and MSETNX, with 468 per pair using two flushes and 396 using descriptor FUA. Physical power interruption, sustained wear, crash recovery with 100 billion payloads and end-to-end latency at that scale remain untested.

## Reproduce

Run the small tests and reconcile the archived evidence from the repository root. The optional independent miss scan recomputes every absent key in Python.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target routed_resident index_capacity index_profile
python3 -B ci/route_capacity.py docs/results/routes-100b.json --word-index --expiry-index
python3 -B ci/word_report.py
python3 -B tests/word_index.py build/routed_resident build/index_capacity
python3 -B tests/word_index.py --misses | cmp - docs/results/word-index/misses.json
```

The separate home-count scan allocates about 1.76 GB. It compresses this population to one counter per slot for owner 36. The precision sweep uses about 72 MB for the slots. The large resident scan needs a dedicated host with more than 842 GiB of available memory plus space for the OS and scratch buffers. The measured host had 886,240,428 KiB available at launch. Use the small invocation first.

```sh
build/index_profile 0 100000000000 64 36 1562609288 8 word > profile.json
build/index_capacity word 99992000000 8000000 4 4 6250437158
for pages in 6250437158 2147483647 536870911 134217727 33554431
do
    build/index_capacity word-shared 99992000000 8000000 4 4 "$pages"
done
g++ -std=c++23 -O3 -DNDEBUG -pthread -Isrc tools/routed_resident.cpp src/store.cpp -o build/check
build/check 1000000 64 17000 6250437158 4
```

Full-scale command for the dedicated Linux host only, measured with GCC 13.3.0 on Linux 7.0.0-1022-gcp.

```sh
build/check 100000000000 64 1562609288 6250437158 32 > resident.jsonl
```

For the storage trials use the [allocator image](allocator.md#reproduce), 12 virtual CPUs, at least 8 GiB of guest RAM and free space for temporary files. The driver accepts `recovery` or `minute` to run one part in isolation.

```sh
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/word_index.sh
```
