# Retiring obsolete records during ordinary commits

**Keep `--trim-prefix` opt-in.** On an ordered rewrite of the oldest keys, the native and Seastar owners both avoided all 299 cleanup commits. On the 85/15 workload, trimming reduced cleanup commits by about 10.4% and target reads by about 2.5%. Almost all the same live pages still had to move. The reduction in bytes written was only 0.59–0.61% after charging for a complete final pass. All four minutes missed 250 µs scheduled GET p99.

## What can leave the log early

An owner can advance its circular log's head when it already knows the oldest extent holds a single obsolete record. For example, if the oldest three pages contain one key and its replacement occupies three new pages, the descriptor publishing the replacement can also drop the original. This avoids a later read, descriptor write and barriers for that cleanup. The implementation does not issue an NVMe deallocate command.

- [Two bits per data page](../src/prefix_map.hpp) distinguish a shared first page, a current singleton, an obsolete singleton and a continuation. The [engine](../src/engine.cpp) sets them as it seals each extent and rebuilds them on validated replay. Overwriting or removing a verified index entry can mark its old singleton obsolete. A tag match or a TTL deadline alone cannot. A single tombstone may leave only when all older extents have gone. Multiple records sharing an extent still need ordinary cleanup.
- Each ordinary durable publication can skip at most eight obsolete extents, bounded by 24 data pages and any intervening wrap gap of up to two pages. Stop at the first live or shared extent. A running cleaner or explicit checkpoint retains its source. An outstanding older GET prevents foreground trimming. Other reads and writes keep their usual publication gates.
- The descriptor carries the shorter range. Only after the final flush or descriptor FUA can the owner reuse those pages, retire the cache prefix and count the trim. Speculative cleaner reads expire after head movement, including a full lap to the same address. Admission cannot count a planned trim as free space.
- Reopening with trimming disabled needs no conversion. The map is volatile. A trim skips rereading obsolete pages, so it cannot diagnose latent damage there. Replay still verifies the committed range. Keep the normal offline verification and backup procedures.

`INFO` exposes `trim_prefix` and `prefix_bytes_per_shard` when enabled. The counters `ring_trim_commits`, `ring_trim_extents` and `ring_trim_pages` count completed trims, whole extents and data pages excluding wrap padding since startup. In a group read `reactor_I_` counters between publications. Account for these pages separately from the cleaner's retired pages.

**Memory at 100 billion keys.** For the [64-owner plan](word-index.md), each 6,250,437,160-page slice needs 1,562,609,290 bytes for this map, rounding up after subtracting both descriptor pages. That adds 100,006,994,560 bytes (93.14 GiB) overall. With the measured eight-byte index and expiry arrays the projection is 1,003,641,624,192 bytes (934.71 GiB) before other allocations. This would exceed the 864 GiB test host. The [capacity planner](../tools/capacity_plan.py) checks the reported map size separately. The 100 billion entry run had no prefix maps or live payloads.

## Ordered overwrites on two runtimes

The [runtime fixture](../ci/trim_runtime.py) seeded 120 keys of 256 bytes each with 8 KiB values, then reopened the 512-page namespace with the eight-byte index, no record cache and the 75% trigger. Each of ten laps replaced all keys in order, six per MSET. After process loss, the other runtime reopened without trimming, checked every final value and TTL, and issued zero writes during recovery.

| Runtime | Trim | Publications | Cleanups | Reads | Bytes written | Wraps | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native | off | 499 | 299 | 2,703 | 16,789,504 | 7 | 120 |
| Native | on | 200 | 0 | 2,400 | 15,564,800 | 7 | 120 |
| Seastar | on | 200 | 0 | 2,400 | 15,564,800 | 7 | 120 |
| Seastar | off | 499 | 299 | 2,703 | 16,789,504 | 7 | 120 |

Each enabled run released 1,200 extents and 3,600 pages in its 200 foreground commits. Controls ended with 372 data pages versus 360 enabled. The figures cover the writer after seeding and exclude recovery. A preliminary unpaced Seastar control returned a storage-capacity error. Six full-size replacements can append 18 pages while an ordinary cleanup slice handles at most four extents. The reported comparison checks occupancy after every batch and waits below the cleaning threshold before continuing, in all four arms. It measures work under that pacing. A [follow-up with pipelined batches](batch-pressure.md) tests server-side pacing with the client occupancy check removed.

## Continuous 85/15 traffic

Each minute started from the same 16,000-key image with the highest eight-byte IDs below 100 billion, 8 KiB values and a standard index. Four native owners used durable writes, no value cache and four temporary RAM-file namespaces on one SPDK NVMe/TCP target. Twenty persistent mutual TLS connections offered 3,000 operations/s with a fraction of SETs expiring after 100 ms. H uses [adaptive headroom](headroom.md) with the 75% floor. T adds trimming at 4,129 bytes per owner. The second pair reverses order.

| Run | Trimming commits | Extents | Pages | Reads | Cleanups | Flushes | Moved pages | Write ratio | After full pass |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-H | 0 | 0 | 0 | 314,152 | 18,966 | 94,964 | 149,835 | 5.185 | 6.105 |
| 2-T | 3,895 | 7,840 | 22,888 | 306,302 | 17,004 | 91,124 | 149,805 | 5.149 | 6.069 |
| 3-T | 3,922 | 7,900 | 23,040 | 306,234 | 16,989 | 91,042 | 149,808 | 5.148 | 6.068 |
| 4-H | 0 | 0 | 0 | 314,145 | 18,964 | 95,036 | 149,820 | 5.185 | 6.106 |

| Pair | Reads | Cleanups | Relocation | Bytes through full pass |
|---|---:|---:|---:|---:|
| 2-T vs 1-H | -2.50% | -10.34% | -0.02% | -0.59% |
| 3-T vs 4-H | -2.52% | -10.41% | -0.01% | -0.61% |

Each run completed all 27,000 SETs by cutoff. The verifier checked all 16,000 keys including expected expirations. All four cold reopens wrote zero bytes. Reads, flushes, cleanup publications and relocation cover the minute through stable automatic settlement. Divide target bytes written by 27,000 × 8,192 bytes for the write ratio. The last column of the first table includes the subsequent full traversal that left three pages per persistent value on every owner. The [validator](../ci/settle_cleaning.py) reconciles each owner's initial data plus new writes less descriptors, cleanup retirements and trimmed pages with final occupancy. Controller writes do not measure physical media wear.

## Where GET time went

| Run | GET p99 ms | Dispatch p99 ms | Reply p99 ms | Dispatch / GET time | Backlog peak | SETs by cutoff | Missed seconds | Reads ≥5 ms | Slow with poll gaps <250 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-H | 41.026 | 35.455 | 1.673 | 87.46% | 6 | 27,000 | 27 | 270 | 47 |
| 2-T | 15.434 | 9.798 | 2.075 | 76.66% | 5 | 27,000 | 32 | 225 | 5 |
| 3-T | 50.725 | 45.548 | 1.921 | 84.67% | 322 | 27,000 | 27 | 282 | 0 |
| 4-H | 10.486 | 6.242 | 0.973 | 73.20% | 1 | 27,000 | 15 | 224 | 10 |

| Run | Late GETs | Late after send alone | Waited ≥47.186 ms | Seconds missing on dispatch | On reply | Still missed without prior waits |
|---|---:|---:|---:|---:|---:|---:|
| 1-H | 6,819 | 5,828 | 498 | 9 | 27 | 27 |
| 2-T | 7,851 | 6,869 | 61 | 10 | 31 | 32 |
| 3-T | 6,721 | 5,817 | 170 | 7 | 27 | 27 |
| 4-H | 4,461 | 3,799 | 85 | 5 | 15 | 15 |

Dispatch measures scheduled arrival to first send attempt. Reply measures that attempt through validation. Dispatch accounted for 73–87% of summed GET time. The percentiles describe different samples and cannot be added. The last four columns of the second table are [lower bounds](../ci/poll_report.py). The 47.186 ms column counts GETs that waited at least that long behind earlier replies before dispatch. The final column credits every prior-reply wait it can without changing measured reply times.

Of 240 seconds, 101 missed the GET target. **The reply interval alone missed in at least 100 of those seconds.** In 3-T, the slowest minute, every one of the 282 reads taking at least 5 ms included a gap of at least 250 µs between initiator polls. Its longest measured read was 45.0 ms, below the scheduled GET p99 of 50.725 ms. A single storage read cannot explain the full tail there. This does not identify the initiating stall in the [original SSD incident](remote-ssd.md#which-gets-waited-the-entire-47-ms-before-send).

These runs shared a Linux guest on a development host. A short host build and engine check also overlapped the first control. The lower read counts repeated in both orders. Latency moved in opposite directions. Recheck on separate hosts with real devices and sustained admission before considering a default change.

## Recovery and reproduction

The [fault suite](../tests/crash.cpp) covers 957 simulated publication cuts and tears across overwrites, deletions and multi-key writes with three wrap geometries and both flush and FUA completion. Another 180 traces hold an older GET across publication. [Engine tests](../tests/engine.cpp) mix packed records, expiry, deletes, checkpointing, cache reuse and repeated replay through all four layouts. The [network test](../tests/trim_prefix.py) kills two owners after independent trims, reopens without the option and checks deletion and the surviving value. Physical power interruption remains untested.

Regenerate the tables from the [receipts](results/trim-prefix) and check the two-owner path with a local build.

```sh
python3 -B ci/trim_report.py
python3 -B tests/trim_prefix.py build/towerd
```

For a fresh run use the [allocator image](allocator.md#reproduce) with enough CPUs for the four owners, target and three client workers. The runner places the [runtime](../ci/trim_runtime.py) and [mixed](../ci/headroom_trial.py) receipts in a new directory. Supply that directory to the report script.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/trim_prefix.sh
python3 -B ci/trim_report.py "$out"/trim.*
```
