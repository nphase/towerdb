# Starting cleanup according to indexed pages

**The adaptive trigger reduced controller writes by 62.4–62.7% compared with the 75% default** after returning all owners to equal occupancy. A fixed 85% trigger gave nearly the same result. On this workload, most of the reduction came from letting obsolete versions accumulate before relocating live records. Raising the trigger leaves less room for bursts and a long stretch of live records at the head. Keep the option disabled by default.

Across the six minutes, all 162,000 SETs were acknowledged before their respective cutoffs. All six missed 250 µs scheduled GET p99. The two adaptive runs reached 1.577 and 18.874 ms. They beat their 75% controls but split against 85%. This shared-machine measurement cannot establish a repeatable latency improvement.

## How it works

On a durable circular log, add `--reclaim-headroom` to let each owner adjust when automatic cleanup starts and stops. The configured [ring threshold](server.md) remains the floor. The [engine](../src/engine.hpp) calculates the following values in 4 KiB pages.

- The data limit excludes two descriptors, two pages for wrap padding and three pages for relocation.
- The candidate is the integer midpoint between the estimated indexed pages and that data limit, rounded down.
- Use the greater of the configured threshold and the candidate capped at the ordinary 90% threshold. Both fixed thresholds preserve the existing foreground reserves, including on tiny devices. An explicit 95% setting still means 95%.
- At each completed publication the cleaner compares data occupancy, excluding skipped wrap pages, against the current threshold. The optional [page pacing](reclaim-pacing.md) uses the same threshold. Explicit checkpoints still walk the original source, and the SET admission checks and durability barriers are unchanged.

**The estimate uses existing index entries.** Each [record location](../src/record_location.hpp) encodes the position and the last page needed by the record. All records in an extent start on its first page. The record starting at offset zero contributes that page. Only the last record can reach subsequent pages, which it contributes. An overwritten prefix can leave the first page uncounted while a later record survives. This makes the estimate conservative for packed data. An indexed record with an elapsed TTL still counts until it leaves the index. This measures the pages occupied by indexed records in their current layout. Packing during a future pass can reduce that count.

The [mutation and replay paths](../src/engine.cpp) subtract the old address contribution and add the new one for each change, including relocation. The counters have constant size per owner. Reconstruction uses the ordinary replay scan. There is no per-key allocation, additional read or format change. INFO exposes `reclaim_headroom`, `ring_indexed_pages` and `ring_trigger_pages`. In a group, the latter two use the `reactor_I_` prefix and are sampled between publications. Check stable observations when comparing several fields.

## Continuous writes through full cleanup

We restored the same four files before each minute. The 16,000 keys were the highest eight-byte IDs below 100 billion. Values were 8 KiB. The native server ran four owners with a standard index, no value cache and durable publication through a single file-backed SPDK NVMe/TCP target poller in an ARM64 Linux guest. Twenty persistent mutual TLS connections offered 3,000 requests per second, 85% reads and 15% writes. Two pinned pollers used the ordinary round-robin loop with a separate payload producer. Selected writes had 100 ms TTLs.

S uses the ordinary 75% trigger. H adds the adaptive option with a 75% floor. F fixes the threshold at 85%, near the expected adaptive value for this fixture. The second half reverses the order. We measured writes through a stable idle interval and then charged every policy for a complete explicit traversal to leave exactly three pages per remaining value.

| Run | Trigger pages at rest | Cleanup commits | Flushes | Relocated pages | Stale pages | Idle ms | Write ratio | With full pass |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-S | 12382 / 12382 / 12382 / 12382 | 62,206 | 181,494 | 662,205 | 4,514 | 404.438 | 15.475 | 16.385 |
| 2-H | 13834 / 13770 / 13924 / 13990 | 18,967 | 95,184 | 149,844 | 10,505 | 416.929 | 5.187 | 6.108 |
| 3-F | 14033 / 14033 / 14033 / 14033 | 19,012 | 95,184 | 150,987 | 11,114 | 431.845 | 5.208 | 6.130 |
| 4-F | 14033 / 14033 / 14033 / 14033 | 19,010 | 95,168 | 150,957 | 11,116 | 409.428 | 5.208 | 6.129 |
| 5-H | 13834 / 13770 / 13924 / 13990 | 18,966 | 94,952 | 149,835 | 10,502 | 404.009 | 5.185 | 6.105 |
| 6-S | 12382 / 12382 / 12382 / 12382 | 61,523 | 180,076 | 654,000 | 4,513 | 402.528 | 15.310 | 16.220 |

The ratios divide target write bytes by 27,000 × 8,192 payload bytes per minute. They include descriptors, expiry and relocation, excluding the identical initial load. The first ratio ends after automatic cleanup has settled. The second includes every write in a forced traversal. Idle time measures the first quiescent observation after client exit, including waiting out TTLs. It must stay stable for at least 250 ms. Flushes and cleanup commits cover the period through automatic settlement. The four trigger values are per owner at rest. Stale pages are those released by the explicit pass.

| Run | GET p99 ms | Dispatch p99 ms | RTT p99 ms | SET p99 ms | Seconds missed | GETs late | Peak backlog | Final backlog | SETs by cutoff |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-S | 10.945 | 6.963 | 1.391 | 15.057 | 32 | 6,317 | 171 | 0 | 27,000 |
| 2-H | 1.577 | 0.061 | 0.646 | 2.470 | 21 | 3,486 | 1 | 0 | 27,000 |
| 3-F | 7.578 | 3.621 | 0.681 | 9.880 | 28 | 4,669 | 351 | 0 | 27,000 |
| 4-F | 4.084 | 0.908 | 1.087 | 5.816 | 27 | 5,596 | 5 | 0 | 27,000 |
| 5-H | 18.874 | 14.500 | 1.147 | 27.951 | 26 | 5,103 | 304 | 0 | 27,000 |
| 6-S | 24.805 | 19.562 | 0.929 | 30.507 | 26 | 5,519 | 42 | 0 | 27,000 |

GET latency includes waiting for the previous reply on that connection. Dispatch time ends at the first send attempt. RTT includes receipt and verification. The one-second decision uses the exact number of scheduled GETs reaching 250 µs. Peak backlog uses the largest one-second cutoff. Each percentile belongs to one run.

### How much did waiting for prior replies explain?

| Run | Late GETs blocked | Prior waits in seconds | Waited ≥47.186 ms | Seconds missed on dispatch | On RTT | After removing prior waits |
|---|---:|---:|---:|---:|---:|---:|
| 1-S | 1,877 | 41.891 | 0 | 7 | 30 | 32 |
| 2-H | 854 | 12.627 | 0 | 5 | 20 | 21 |
| 3-F | 1,589 | 159.742 | 199 | 4 | 27 | 28 |
| 4-F | 1,272 | 83.845 | 173 | 6 | 27 | 27 |
| 5-H | 2,121 | 133.457 | 191 | 5 | 26 | 26 |
| 6-S | 2,052 | 289.405 | 591 | 5 | 25 | 26 |

The first two columns after the run name count late GETs with a previous reply outstanding and sum their wait time across connections. The remaining columns use the [same lower bounds as the polling comparison](poll-policy.md#how-much-of-the-tail-came-before-send). At least **1,154 GETs** waited for an earlier reply for at least 47,185,920 ns, the lower edge of the [original SSD p99 bin](remote-ssd.md#what-caused-the-47-ms-tail). A zero lower bound leaves the actual count unknown. These are separate local workloads.

Of 360 one-second windows, 160 missed 250 µs GET p99. **In at least 155 of those 160 seconds the measured round trip alone missed the target.** Dispatch alone missed in at least 32 seconds. The two counts can overlap. Subtracting all direct waits for previous replies while keeping other recorded times fixed would still leave all 160 seconds over target, including 47 across the two adaptive runs. This calculation cannot predict how actual concurrency changes would affect round trips. Separate client scheduling, transport and storage service on independent hosts before choosing a new default.

### Comparing the policies

| Comparison | Change in cleaner commits | In pages moved | In bytes at rest | In bytes with full pass | GET p99 change ms |
|---|---:|---:|---:|---:|---:|
| 2-H vs 1-S | -69.5% | -77.4% | -66.5% | -62.7% | -9.368 |
| 2-H vs 3-F | -0.2% | -0.8% | -0.4% | -0.4% | -6.001 |
| 5-H vs 6-S | -69.2% | -77.1% | -66.1% | -62.4% | -5.931 |
| 5-H vs 4-F | -0.2% | -0.7% | -0.4% | -0.4% | +14.791 |

Each comparison uses the control in the same half of the sequence. Against 75%, both adaptive runs relocated over 77% fewer pages. They left roughly 6,000 more obsolete pages across the four owners before forced cleanup. Even charging for a complete traversal of every surviving value, write traffic fell from 16.220–16.385 to 6.105–6.108 bytes per SET payload byte. Both comparisons to 85% were within 0.4% on total bytes.

The 75% setting on this fixture starts at 12,382 pages per owner. The busiest owner initially held 12,189 pages of current records. Before expirations or deletes, as few as 65 full-size overwrites there can start cleanup. At the same occupancy the adaptive threshold was 14,349 pages, enough for 719 such overwrites before the 720th reached the trigger.

The [runner](../ci/live_churn_trial.py) stopped the service and target after each run. The [offline check](offline-live.md) verified every key before starting an online scan with automatic cleanup held at 95%. The first online scan had to match with zero target writes. The runner then started a separate service for the [forced pass](quiet-pass.md), stopped the target again and repeated the online check. The [report](../ci/headroom_report.py) reconciles per-owner generations, writes, flushes, physical wrap, stable occupancy and identical version ledgers. These checks cover the same 16,000 IDs repeatedly.

## Runtime and interruption checks

The [single-owner test](../ci/headroom_runtime.py) exercised both SPDK runtimes with 256-byte keys and 8 KiB values. A 512-page namespace held 120 records. With a computed threshold of 432 pages, 23 overwrites brought occupancy to 429 without cleaning. The next overwrite started cleanup. Removing 40 keys lowered the threshold to 379. Adding 60 raised it to the cap of 455. Removing the 20 additional keys restored 432. Eight clients then checked pipelined SET and GET pairs. After process loss the opposite runtime rebuilt a standard index and checked every value and deadline. A configured 95% floor remained at 480 pages. These are correctness checks with a single owner.

| Writer | Index | Overwrites | Cleanups | Wraps | Cold keys |
|---|---:|---:|---:|---:|---:|
| Native | Compact | 1,224 | 690 | 16 | 120 |
| Native | Dense | 1,224 | 691 | 16 | 120 |
| Seastar | Compact | 1,224 | 679 | 16 | 120 |
| Seastar | Dense | 1,224 | 681 | 16 | 120 |

The [crash model](../tests/crash.cpp) exercised 714 simulated interruptions, including 616 after acknowledgment. With 39 indexed pages, a SET crossed the adaptive threshold at 48 pages. Cuts covered source reads, coalesced copies, wrap and descriptor publication with conventional flushes and forced-unit-access descriptors. The dense writer reopened through the compact index. Every acknowledged value survived and each restart recomputed the expected threshold. [Engine tests](../tests/engine.cpp) also cover packed prefixes, expiration, a change of record size and explicit checkpoints across all three index layouts.

## Changing population and record sizes

The [changing-size test](../ci/headroom_wave.py) gives the two policies a harder comparison. We also include a third policy T, fixed at 90%. A single native reactor used the dense index and a 1,024-page file-backed SPDK NVMe/TCP namespace without packing or a value cache. Each trial started empty and passed through five populations in the same order.

- 180 keys with 3,584-byte values occupied 180 pages.
- 276 keys with 8,192-byte values occupied 828 pages.
- 240 keys evenly split between 3,584, 5,632 and 8,192 bytes occupied 480 pages.
- The population returned to 276 large values, then to 180 small values.

Each stage removed excess keys, wrote every current key and shuffled through six additional overwrites per key. Keys were 256 bytes. Every pipeline of 20 commands contained three mutations and 17 verified GETs, including a GET immediately after each mutation. Each trial included 8,064 SETs and 132 deletes. This closed-loop test compares space and write cost. It supplies no scheduled latency result.

| Run | Mutations | GETs | Cleanup commits | Relocated pages | Min free pages | Target pages | Write ratio |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-F | 8,196 | 46,444 | 8,547 | 77,410 | 109 | 111,757 | 9.076 |
| 2-H | 8,196 | 46,444 | 5,813 | 44,604 | 87 | 76,217 | 6.190 |
| 3-T | 8,196 | 46,444 | 5,598 | 42,624 | 57 | 74,022 | 6.012 |
| 4-T | 8,196 | 46,444 | 5,598 | 42,618 | 54 | 74,016 | 6.011 |
| 5-H | 8,196 | 46,444 | 5,798 | 44,458 | 87 | 76,056 | 6.177 |
| 6-F | 8,196 | 46,444 | 8,550 | 77,539 | 112 | 111,889 | 9.087 |

H alternated between 763 and 916 pages as the population changed. F stayed at 865 pages and T at 916. Both adaptive trials used 31.8–32.0% fewer target bytes than F and 2.8–3.0% more than T. The minimum free space observed before a cleaner relocation was 87 pages for H, 109–112 for F and 54–57 for T. These samples describe this workload only. They cannot guarantee space during a burst. All mutations succeeded.

The [validator](../ci/headroom_report.py) reconstructs each stage's page count from the 20-byte record overhead, key length and payload sizes. At every stage it reconciles foreground pages, relocated pages, retired pages and descriptor generations against used space and writes. Every trial ended with a full traversal to exactly 180 data pages. Target pages include that traversal and exclude the initial empty descriptor. The write ratio divides those bytes by the SET payload bytes. The target counters matched engine writes in all six runs. After we killed the native process and restarted the target, Seastar reopened the files through the standard index and checked all 276 possible keys per run, including 96 absent keys.

## Capacity projection

The [100-billion-ID routing scan](route-capacity.md) gives the busiest owner count for each geometry. Keep the original equal slices sized to end the full-value load immediately below the 75% trigger. Each 8 KiB record occupies three pages. For repeated same-size overwrites without TTLs or other work, subtract the busiest owner's initial occupancy and one page from its adjusted trigger, then divide by three and round down. That many overwrites on that owner remain below the new trigger. Other owners can start independently.

| Owners | Pages per owner | Busiest owner live pages | Fixed trigger | Adjusted trigger | Overwrites before cleaning |
|---|---:|---:|---:|---:|---:|
| 4 | 100,000,332,136 | 75,000,249,096 | 75,000,249,097 | 87,500,290,612 | 4,166,680,505 |
| 16 | 25,000,572,044 | 18,750,429,027 | 18,750,429,028 | 21,875,500,532 | 1,041,690,501 |
| 64 | 6,250,437,160 | 4,687,827,864 | 4,687,827,865 | 5,469,132,508 | 260,434,881 |

This projects the distance to first cleanup. The index, initial disk and foreground reserve requirements remain unchanged. The [capacity loader](live-capacity.md) retains conservative sizing and checks both the indexed count and the trigger after a routed load with the option enabled. Full live occupancy at 100 billion keys, physical flash wear, a 72-hour run and recovery after physical power loss still need hardware evidence.

## Reproduce

The [saved evidence](results/headroom) contains all six stream logs, offline receipts, post-restart checks and cross-runtime results.

```sh
python3 -B ci/headroom_report.py
python3 -B tests/headroom.py
```

Use the [allocator image](allocator.md#reproduce) with at least three client cores separate from the four owners and target. The script runs the engine, crash and reactor tests before starting the fresh comparisons on disposable namespace files.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/headroom.sh
```
