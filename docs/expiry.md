# Releasing expired keys at a full index

In the two four-owner comparisons, `--expiry-budget 8` released the last of 360 expired positions in **45–63 ms under load**. The original sweep needed **840–1,314 ms**. These times measure when the client could observe the freed slots. A GET can already return a miss before the slot is available for a new ID. [Earlier admission tests](route-capacity.md#expired-keys-and-replacement-writes) showed how that gap causes refusals.

For the separate comparison with overlapping GETs, see [asynchronous expiry](async-expiry.md). All trials on this page used synchronous expiry reads and publication.

## Scheduling

The default reactor inspects up to 32 slots per 10 ms tick when scanning a due region. It can skip a whole 256-slot region if its earliest known TTL is still in the future. At 100 billion keys even a walk over the region bounds alone is substantial.

The optional `--expiry-budget N` works with durable circular reactors, including the Seastar adapter. N is 1 through 32. The first turn still uses the normal timer. While overdue work remains the owner requests another turn on the next socket pass. Each turn examines at most one region and loads at most N TTL-bearing candidates. Each record can span three pages. A turn that deletes records writes tombstones and waits for durable publication. N bounds the number of candidate reads. Slow storage can still delay a reply.

The [index](../src/expiry.hpp) maintains a 64-way tree of conservative minimum deadlines above the existing region bounds. The owner selects the next due region in circular slot order. Equal deadlines and changes behind the cursor cannot keep selecting the first region. Clearing a lower bound before a scan is safe because a partial region resumes unconditionally. Writes behind the cursor lower the bound again, while obsolete deadlines can cause an extra scan. Recovery rebuilds the upper levels from the replayed region bounds. Keys, locations and on-disk bytes have the same format.

When a cleaning lap is underway the [reactor](../src/reactor.hpp) can run one expiry turn between cleaner publications. It first drains read plans and waits for writes and reclamation I/O. It gives the next slice to the cleaner. It also favors cleaning near the space reserve. The expiry turn preserves the relocation reserve and space for another maximum-sized SET. A tombstone can invalidate a copy already moved behind the head, so the owner records that the lap changed. INFO exposes `expiry_budget` and counts these turns in `reactor_expiry_interleaves` or `reactor_<id>_expiry_interleaves`.

## Capacity cost

The [capacity calculation](../ci/route_capacity.py) uses the [100 billion ID routing scan](route-capacity.md). It sizes each owner for the busiest one and rounds each tree level separately. At four owners the extra arrays take about 62 MB in total. The model excludes allocator overhead, process memory, cache, DMA and values. The large-scale input is a hash histogram of eight-byte IDs. These memory estimates do not establish full-payload capacity.

| Owners | Region bytes | Extra bytes with expiry budget | Slots and all deadlines, bytes |
|---:|---:|---:|---:|
| 1 | 3,906,250,000 | 62,003,992 | 1,503,968,253,992 |
| 4 | 3,906,262,976 | 62,004,256 | 1,503,973,249,152 |
| 16 | 3,906,339,456 | 62,005,760 | 1,504,002,667,520 |
| 64 | 3,906,523,648 | 62,009,344 | 1,504,073,449,472 |

## Full-size deadline arrays

The [memory driver](../tools/expiry_check.cpp) allocated the actual region and parent arrays for the [measured per-owner key limits](route-capacity.md#initial-load-sizing). Each run kept all owners allocated together in one ARM64 Linux VM. A single thread initialized a synthetic future deadline in every region, built the tree, lowered every 4,093rd deadline starting at the last region, then found and rearmed those regions in ascending order. It checked the original deadline of **every** region in circular order starting at the midpoint, cleared each one and verified every leaf and root was empty.

| Owners | Regions checked | Array bytes | Sparse rechecks | Built RSS KiB | Lowest anonymous KiB after build | Swap KiB |
|---:|---:|---:|---:|---:|---:|---:|
| 4 | 488,282,872 | 3,968,267,232 | 119,300 | 3,883,000 | 3,876,352 | 0 |
| 64 | 488,315,456 | 3,968,532,992 | 119,360 | 3,883,556 | 3,876,832 | 0 |

The [raw readings](results/expiry-100b.txt) capture Linux process RSS, anonymous RSS and swap at startup, after building, after rearming and after clearing. At the three post-build samples the anonymous resident bytes covered the array capacities and Linux reported zero process swap. These point samples cannot rule out eviction between samples or paging by the host. This exercises the full metadata for expiry only. It does not allocate the 12-byte key slots, store any records or measure server expiry throughput at 100 billion keys.

To rerun on Linux, allow at least 4 GiB of available RAM plus system overhead. The [report](../ci/expiry_memory.py) verifies the allocated bytes, counts and residency against the original routing data. The driver accepts the key limit per owner and the number of owners, with a total limit of 101 billion positions to accommodate uneven routing.

```sh
cmake --build build --target expiry_check
build/expiry_check 25000083032 4 > build/expiry-100b.txt
build/expiry_check 1562609288 64 >> build/expiry-100b.txt
python3 -B ci/expiry_memory.py docs/results/routes-100b.json build/expiry-100b.txt
```

## Churn under load

The [runner](../tests/expiry_churn.py) fills every key position with 16,384 distinct 256-byte binary keys and 8 KiB values on an isolated 224 MiB SPDK NVMe/TCP RAM target. The owner limits are 4,096 each on four native owners and 16,384 on one native or Seastar owner. Each owner starts at about 85.7% physical live occupancy. The target runs on CPU 1, the native owners on 2, 4, 6 and 8 or a single runtime on 2, the expiry client on 9 and the load generator on 10 and 11. The server uses durable ACKs, a 94% cleaning trigger, asynchronous reclamation and probes, paced groups of up to eight, queued GET progress and no cache.

Each trial uses a fresh namespace and three rounds of 360 expirations. The quiet round targets 256, 64, 32 and 8 keys on the four owners. During a separate 12-second stream of 16,000 scheduled operations/s the second round targets 90 keys per owner and the third reverses the original skew. A single owner receives all 360 each time. The 16 authenticated foreground connections use two polling workers and the same 163,122 GET and 28,878 SET schedule over 12,000 stable keys. The expiring keys are separate. The table identifies runtime, owners, budget (0 means default) and pass. The second four-owner pass reverses the budget order.

Each PEXPIRE batch of eight uses a relative TTL rounded up from one target deadline. The client waits until the last conservative deadline estimate from the replies plus 2 ms. It samples INFO while checking 360 individual GET misses and then polls approximately every 2 ms until every slot is free. Release times run from the target deadline to the first zero observed on the slowest owner. They include TTL setup uncertainty, scheduling and sampling delay. The [saved results](results/docker-expiry.jsonl) include bounds, all occupancy changes observed by the client, per-owner release times and each miss duration.

The two miss columns are the 357th fastest single-request round trips out of 360 in each loaded round, including Python and local TCP. The two count columns sum over the three intervals from setting TTLs through observing release, before replacement. Each trial replaces all 1,080 expired keys with fresh IDs, kills the server, reopens with the default native sweep, reads every live value and confirms every expired ID is absent. The target stays powered.

| Case | Quiet ms | Even ms | Skew ms | Even misses µs | Skew misses µs | Interleaved slices | Cleaner publications |
|---|---:|---:|---:|---:|---:|---:|---:|
| native-4-0-1 | 1,930.3 | 840.1 | 1,213.4 | 98.3 | 125.0 | 0 | 10,940 |
| native-4-1-1 | 27.5 | 200.1 | 158.6 | 124.4 | 141.8 | 722 | 6,222 |
| native-4-8-1 | 14.0 | 63.4 | 44.5 | 189.0 | 219.8 | 126 | 4,993 |
| native-4-32-1 | 9.1 | 64.3 | 77.6 | 291.0 | 155.2 | 114 | 5,187 |
| native-4-32-2 | 15.4 | 45.0 | 66.3 | 180.5 | 279.4 | 125 | 5,196 |
| native-4-8-2 | 8.5 | 47.0 | 47.0 | 208.5 | 127.4 | 144 | 4,943 |
| native-4-1-2 | 19.7 | 237.4 | 141.1 | 151.1 | 111.9 | 715 | 6,324 |
| native-4-0-2 | 1,865.5 | 1,314.0 | 1,113.2 | 200.2 | 149.7 | 0 | 11,777 |
| native-1-0-1 | 6,861.5 | 930.6 | 983.2 | 134.3 | 107.5 | 0 | 10,316 |
| native-1-8-1 | 19.3 | 41.1 | 99.0 | 352.1 | 141.3 | 146 | 4,331 |
| seastar-1-0-1 | 6,613.4 | 938.9 | 975.4 | 142.1 | 211.1 | 0 | 10,309 |
| seastar-1-8-1 | 14.1 | 30.2 | 137.2 | 164.4 | 236.7 | 145 | 4,522 |

| Case | GET P99 µs | GET P99.9 µs | SET P99 µs | Seconds under 250 µs | End backlog | Pages written | Tombstones |
|---|---:|---:|---:|---:|---:|---:|---:|
| native-4-0-1 | 865.3 | 34,996.2 | 1,679.4 | 10/12 | 0 | 721,885 | 648 |
| native-4-1-1 | 120.7 | 285.2 | 329.7 | 12/12 | 1 | 735,802 | 1,080 |
| native-4-8-1 | 189.7 | 22,118.4 | 435.2 | 11/12 | 1 | 732,278 | 1,080 |
| native-4-32-1 | 168.7 | 1,624.1 | 455.7 | 11/12 | 1 | 731,475 | 1,080 |
| native-4-32-2 | 123.4 | 1,353.7 | 332.3 | 10/12 | 1 | 731,783 | 1,080 |
| native-4-8-2 | 104.1 | 342.0 | 303.1 | 12/12 | 1 | 732,304 | 1,080 |
| native-4-1-2 | 115.1 | 328.2 | 323.1 | 12/12 | 1 | 735,792 | 1,080 |
| native-4-0-2 | 82,313.2 | 116,129.8 | 79,953.9 | 10/12 | 0 | 717,185 | 690 |
| native-1-0-1 | 92.8 | 238.1 | 527.4 | 12/12 | 0 | 698,560 | 409 |
| native-1-8-1 | 95.1 | 280.1 | 503.8 | 12/12 | 1 | 704,655 | 1,080 |
| seastar-1-0-1 | 132.9 | 3,330.0 | 596.0 | 10/12 | 1 | 698,333 | 410 |
| seastar-1-8-1 | 107.3 | 299.0 | 597.0 | 12/12 | 0 | 704,586 | 1,080 |

The second table measures the separate 85/15 stream. GET and SET latencies start at scheduled arrival. The end backlog counts requests that drained after the 12-second deadline. Page counts include preload, data, tombstones, reclamation and publication. Tombstones are derived from logical bytes after accounting for the known population, TTL updates, replacements and client writes. The cleaner can drop an expired record at the head without writing a tombstone.

All twelve runs accepted every operation. They verified 196,608 live values and 12,960 absent keys on restart. The three four-owner budgets all met scheduled GET P99 below 250 µs in both passes. Both default four-owner runs missed it. With one candidate per turn every second passed, but releasing the final position under load took 141–237 ms. A budget of eight released positions sooner and had one run with GET P99.9 of 22.1 ms. The budget of 32 produced two miss P99s above 250 µs on four owners. In the single-owner comparison both native and Seastar shortened expiry delays with a budget of eight. Each has only one pair.

The four-owner eight-read runs wrote about 1.4–2.1% more engine pages than the matched default passes. Some of that difference reflects the extra tombstones. Raw page writes do not establish device wear. The publication counts in the first table cover shorter intervals when slots return faster. Keep the existing default. These short trials in a [VM with measured scheduling gaps](client-pacing.md#timing-without-towerdb) leave the sustained remote latency and physical endurance questions open.

## Replacement writes scheduled at 100 ms

With four owners, the default sweep refused **2,017 of 2,160** first attempts to replace expired keys. Of those, 1,335 refusals came from 1,440 attempts during concurrent load. Each opt-in budget accepted **2,160 of 2,160** on the first attempt. All eight four-owner runs had foreground GET P99 under 250 µs, including both runs with heavy refusals. An admission check is essential when interpreting the latency results.

A [second series](results/docker-expiry100.jsonl) used the same maximum-size population, TTL schedule, cleaner settings and 85/15 foreground traffic. Instead of waiting for the owner counts to fall, the second client tried to insert 360 new IDs starting 100 ms after each target deadline. It checked the 360 expired GETs first, then submitted eleven pipelines of 32 SETs and one of eight. Each batch rotated among owners with work left. Client and server ran on loopback with a RAM target.

The three refusal columns count first attempts out of 360 per burst. Timing columns span all three bursts and use the same target deadline as zero. They show when the client called the first pipeline and when the last pipeline returned. Client scheduling, GET checks and earlier replies can delay submission. The results describe a sequence of requests over that interval. They cannot establish how many slots were available at precisely 100 ms.

| Case | Quiet refused | Even refused | Skew refused | First batch start ms | Last batch end ms | GET P99 µs | GET P99.9 µs | SET P99 µs | Pages written |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| native-4-0-1 | 341 | 339 | 325 | 101.2–110.1 | 113.9–153.4 | 115.7 | 324.1 | 319.5 | 723,031 |
| native-4-1-1 | 0 | 0 | 0 | 101.6–110.1 | 152.8–167.7 | 140.8 | 560.1 | 371.2 | 736,735 |
| native-4-8-1 | 0 | 0 | 0 | 101.5–109.2 | 148.3–171.8 | 130.7 | 343.0 | 333.3 | 731,812 |
| native-4-32-1 | 0 | 0 | 0 | 106.7–110.1 | 145.4–165.9 | 108.7 | 408.6 | 309.2 | 731,621 |
| native-4-32-2 | 0 | 0 | 0 | 100.9–110.1 | 143.2–173.7 | 153.1 | 1,097.7 | 375.3 | 731,616 |
| native-4-8-2 | 0 | 0 | 0 | 103.5–103.9 | 140.5–168.8 | 232.4 | 24,707.1 | 510.5 | 731,578 |
| native-4-1-2 | 0 | 0 | 0 | 100.9–110.1 | 146.1–170.8 | 110.8 | 1,314.8 | 315.9 | 736,183 |
| native-4-0-2 | 341 | 337 | 334 | 100.2–104.7 | 113.7–142.0 | 113.3 | 1,531.9 | 316.9 | 722,816 |
| native-1-0-1 | 355 | 358 | 358 | 101.4–107.1 | 114.5–136.8 | 44,826.6 | 81,002.5 | 48,234.5 | 691,831 |
| native-1-8-1 | 0 | 0 | 0 | 104.4–110.1 | 133.0–191.5 | 91.6 | 625.7 | 549.9 | 705,193 |
| seastar-1-0-1 | 351 | 358 | 357 | 100.4–101.6 | 111.6–129.0 | 145.2 | 1,755.1 | 734.2 | 694,175 |
| seastar-1-8-1 | 0 | 0 | 0 | 101.1–107.8 | 133.8–186.3 | 2,744.3 | 34,144.3 | 5,742.6 | 705,150 |

The [validator](../ci/expiry_report.py) checks each pipeline against the clock and reconciles refusals across replies, per-owner key limits and total storage failures. The 192,000 timed foreground operations in each trial are counted separately. The client deducted accepted IDs when tracking the remaining expired slots. Only refused replacement IDs were retried, after every owner had released all the old slots. Timing of those retries is outside the foreground percentiles. Slot release can occur during the gap between INFO samples, including the time spent sending replacements. Use the first series above for release timing.

With four owners and a budget of eight, engine page writes rose about 1.2% on both passes relative to the default. GET P99.9 reached 24.7 ms in one of those passes. A budget of one took more pages but held GET P99 below 250 µs in each one-second window on both passes. These short trials leave the default unchanged. They do not predict the behavior of an application with a stricter deadline or a slower device.

The [one-second windows](client-pacing.md#one-minute-runs) show how dispatch delays can dominate the aggregate. In the slowest second on the native single owner with default expiry, GET P99 was 81.79 ms from scheduled arrival. The corresponding dispatch P99 was 81.13 ms and round-trip P99 was 2.82 ms. The longest exchange in that window was a SET sent 2.638 seconds into load, after the first loaded replacement round ended at 2.249 seconds. The exchange lasted 77.32 ms. In the second four-owner run at budget eight, the worst second had GET P99 of 25.49 ms, dispatch P99 of 24.77 ms and round-trip P99 of 0.75 ms. Percentiles summarize separate distributions and cannot be added. Dispatch time includes waiting for the previous reply. These measurements do not identify the cause of the stalls.

The single-owner native and Seastar cases each accepted all 1,080 first attempts with budget eight. The native run measured 91.6 µs GET P99 and the Seastar run measured 2.74 ms. In Seastar's slowest second, between the two loaded bursts, dispatch P99 reached 34.21 ms and round-trip P99 reached 1.74 ms. Seastar used its POSIX timer fallback and lacked real-time timer priority in the container. Each configuration ran only once on one owner, with large stalls in different runs. Keep the native default pending dedicated CPU and physical NVMe trials.

All 12 runs completed all 2,304,000 foreground operations combined. After retries and process kills, native recovery checked 196,608 live values and 12,960 absent keys, including both Seastar runs. This again leaves physical power loss untested.

## Interruptions and recovery

The [cut test](../tests/crash.cpp) fills a circular index with 32 TTL records and a persistent witness. It relocates four records before the deadline, then expires all 32 between cleaner publications. Their 256-byte keys force the tombstones across several page writes. It replaces a moved key, observes its reply and publishes another cleaner slice.

Across 117 simulated interruptions the test cuts every write and flush in that sequence with nine choices for the persisted prefix of a failed write. On reopening it checks both the exact stored records before the deadline and their visibility after it. The old group or the complete tombstone group can survive an interrupted expiry publication. The witness must always survive, and every one of the 27 interruptions after the new SET acknowledgment recovered the new value. The simulator discards volatile data. Physical power loss and controller-specific cache behavior still require hardware tests.

[Reactor tests](../tests/reactor.cpp) cover a fixed timer with arriving GETs, space pressure, and synchronous and asynchronous cleaning. [Read-path tests](../tests/read_path.cpp) compare the tree with a flat scan, including trailing groups, updates behind the cursor and the maximum timestamp. The [network test](../tests/route_capacity.py) checks refusal at a full index, reuse after expiry and reopening without the option.

The initial local ThreadSanitizer run exceeded the 20-second reactor test timeout and reported a nonzero shutdown status after the network test reopened its files. There was no race report. The reactor passed directly and took 71 seconds on the CTest repeat. Only ThreadSanitizer builds now have a longer reactor timeout. The network test passed directly, on the full focused repeat and on three more consecutive runs. The first exit remains unexplained. The test now includes the process exit code in its assertion.

## Reproduce

Use the [Seastar build](runtime.md#reproduce) and an otherwise idle Docker VM with at least twelve logical CPUs. These tests use no host block device. The result validator can also run without Docker.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh expiry
python3 -B ci/expiry_report.py "$out" --save "$out/expiry.jsonl"
python3 -B ci/expiry_report.py docs/results/docker-expiry.jsonl
python3 -B ci/route_capacity.py docs/results/routes-100b.json --owners 1 4 16 64 --expiry-index
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh expiry100
python3 -B ci/expiry_report.py --reuse "$out" --save "$out/expiry100.jsonl"
python3 -B ci/expiry_report.py --reuse docs/results/docker-expiry100.jsonl
python3 -B tests/expiry_results.py
```
