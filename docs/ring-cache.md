# Keeping a wrapped log in the page cache

**A 496 MiB cache served the entire active portion of a 512 MiB test log in two local trials.** With the default placement the same budget sent 52,394 GETs to storage across the two controls. The experimental `--ring-cache` setting brought that number to zero and also removed all reads for maintenance and overwrite checks after startup. Scheduled GET p99 was worse in both matched pairs. Keep the setting off by default.

## Why the pages fit

A shard has 32,766 data pages in this test. Each 124 MiB cache holds 31,744 pages in 3,968 sets of eight. Cleaning starts around 30,468 data pages with the 93% trigger. Both the clean and dirty portions of the active log consume space. A record can remain in the log after a newer write supersedes it.

By default the [page cache](../src/page_cache.hpp) selects a set using the physical page number modulo the number of sets. When the log wraps, its page numbers skip back to two. The two sides of the wrap can compete for the same sets, and a recently accessed retired page can outlive a page still in use.

With log order, the cache adds the span of the log to any block below the durable head before selecting a set. When the head wraps, it advances the offset by one span modulo the set count. Surviving pages stay in their sets. Tags still identify physical blocks. The owner clears the tags for the retired pages and advances across any unused wrap padding after the descriptor's final flush. Both commit pages bypass the cache.

Any consecutive interval of at most eight times the set count maps to at most eight pages per set. Keeping that interval resident also requires filling it, allowing for wrap padding and fitting any new copies written before the old pages retire. A 93% trigger does not cap occupancy at 93%. The server allocates the cache after recovery and fills it as pages are used. A cold start, a large burst or an uneven distribution of writes can still cause misses.

Enable this with `--reactor --durability durable --ring --cache-mib 124 --ring-cache` on a circular log. The memory budget is per owner, excluding tags and other process memory. Check `ring_cache` and total `cache_mib` in INFO. Omit `--ring-cache` on restart to switch back. There is no change to the disk format, key checks or acknowledgment rule.

## Matched trials

The local Docker fixture put the client, server and file-backed SPDK NVMe/TCP target in the same Linux VM. Each minute ran on a fresh target with four owners and the [experimental 512-page descriptor rotation](descriptor-rotation.md). The same 20 persistent mutual TLS connections issued 16,000 commands per second, including 85% GETs and 15% durable SETs, with 100 ms expirations and 58,000 initial keys. Each pair used the same slot number and cache budget. Each repeat reversed the order.

The table reports data reads from the initial load through the end of mixed traffic. Storage GETs count client read submissions. Pages include reads for maintenance and writes. GET p99 starts at scheduled arrival. RTT starts at dispatch. The separate [response probe](resident-reads.md) ran before the minute. The last column gives a [lower bound](../ci/pcie_tail.py) on how many of the slowest 1% of GETs spent at least 80% of their time waiting for earlier replies on the same connection.

| Run | MiB | Order | Storage GETs | Pages read | GET p99 ms | RTT p99 µs | Response p99 ms | Late GETs | Missed seconds | At least 80% waiting |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 496 | Log | 0 | 0 | 3,049.26 | 3,493.9 | 247.20 | 237,810 | 60 | ≥7,887 of 8,160 |
| 2 | 496 | Physical | 26,254 | 214,488 | 2,927.62 | 2,977.8 | 0.53 | 216,009 | 60 | ≥8,022 of 8,160 |
| 3 | 496 | Physical | 26,140 | 215,761 | 616.56 | 846.8 | 38.93 | 70,639 | 60 | ≥8,014 of 8,160 |
| 4 | 496 | Log | 0 | 0 | 695.21 | 1,957.9 | 0.73 | 117,798 | 60 | ≥7,999 of 8,160 |
| 5 | 256 | Log | 356,654 | 1,735,696 | 667.94 | 1,493.0 | 0.50 | 105,598 | 60 | ≥7,879 of 8,160 |
| 6 | 256 | Physical | 409,393 | 1,899,583 | 299.89 | 519.2 | 0.40 | 40,529 | 60 | ≥7,873 of 8,160 |
| 7 | 256 | Physical | 409,689 | 1,901,304 | 309.33 | 504.3 | 0.34 | 38,971 | 60 | ≥7,870 of 8,160 |
| 8 | 256 | Log | 357,354 | 1,744,649 | 272.11 | 473.1 | 9.44 | 35,797 | 60 | ≥7,868 of 8,160 |

The two 496 MiB runs with log order reached 3.05 s and 695 ms GET p99. At least 7,887 and 7,999 of their respective slowest 8,160 GETs spent at least 80% of their time waiting for earlier replies. The response probe itself ranged from 0.53 to 247 ms across these four trials. The local timing variability limits any conclusion about performance on dedicated hosts. The earlier [two-host comparison](resident-reads.md#when-the-cache-is-smaller-than-the-log) used physical placement. It remains to be repeated with log order.

At 256 MiB, storage GETs fell from 819,082 to 714,008 across two trials per setting, a 12.8% reduction. Total data pages read fell 8.4%. The latency comparison reversed direction between pairs. All 480 one-second windows in the eight trials missed 250 µs. A page cache policy alone has yet to resolve the [queueing seen in the original SSD capture](ssd-staging.md).

## Recovery coverage

All eight minutes completed 6,528,000 GETs and 1,152,000 timed durable SETs in total, without refusals. After each minute the test waited for replies to drain, killed the process, waited for the short expirations and reopened with the cache disabled. The checks verified 464,000 values or expected absences over repeated runs of the same population. This fixture uses temporary storage and leaves the VM powered.

The [reactor test](../tests/reactor.cpp) keeps the old prefix readable until the final flush succeeds. A failed flush leaves the prefix intact. The [interruption model](../tests/crash.cpp) exercised 7,995 cuts with the new cache, packed records, combined reads and writes, including 2,835 cuts after an acknowledged atomic update. Every interrupted run reopened from the stable image without cache state. The [read tests](../tests/read_path.cpp) cover all starting heads of a 19-page log, reuse with multiple retirement sizes and 1,000 overwrites of an 8 KiB value.

A [separate Linux file test](../tests/runtime_ring_cache.py) overwrote a 256-byte key with 208 successive 8 KiB values through two or more wraps. A second key stayed unchanged. After killing the native writer, Seastar verified both keys without a cache. The reverse direction also passed. The [two-shard backup test](operations.md#restore-on-a-second-kernel) also passed 1,024 key checks in each direction between macOS and Linux, including a durable change after restore. Both kernels ran on the same physical host. This checks file interoperability only. The physical power interruption and independent drive replacement tests remain open.

## Reproduction

Run `python3 -B ci/ring_cache_report.py --results docs/results/docker-ring-cache.jsonl` on the [saved rows](results/docker-ring-cache.jsonl). The [checks](../tests/ring_cache_results.py) require the same final ledger digest and cold recovery in every trial. The local policy rows are excluded from the remote reports.

Use the [Linux SPDK scratch build](socket-endpoints.md#reproduction) to repeat the comparison in eight new output directories. Run one minute at a time.

```sh
python3 -B /src/ci/maintenance_trial.py trial1 --cache 10 --ring-cache
python3 -B /src/ci/maintenance_trial.py trial2 --cache 10
python3 -B /src/ci/maintenance_trial.py trial3 --cache 11
python3 -B /src/ci/maintenance_trial.py trial4 --cache 11 --ring-cache
python3 -B /src/ci/maintenance_trial.py trial5 --cache 9 --ring-cache
python3 -B /src/ci/maintenance_trial.py trial6 --cache 9
python3 -B /src/ci/maintenance_trial.py trial7 --cache 12
python3 -B /src/ci/maintenance_trial.py trial8 --cache 12 --ring-cache
python3 -B /src/ci/ring_cache_report.py --folders trial{1..8} --save results.jsonl
```
