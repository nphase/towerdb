# Keeping frequently read pages in a small cache

**Use `--protect-cache` as a workload experiment.** In four one-minute trials over mutual TLS, protecting reused pages cut GET reads sent to storage by 46.23–46.83% and all target read commands by 29.24–29.60%. Every scheduled GET p99 exceeded 250 µs. The lowest p99 was 262 µs in a control. Keep ordinary LRU as the default.

The benefit depends on key popularity. Across 32 shorter single-owner trials, the same option cut storage reads for GET by 45.2–47.1% for the hot set and just 1.5–1.7% for uniform traffic. Six of eight protected hot runs met the target, compared with two of eight LRU runs. None of the 16 uniform runs met it.

## What changes in the server

Enable `--protect-cache` with [log-order placement](ring-cache.md), a positive `--cache-mib` and [asynchronous reclamation](server.md). The unit is MiB per owner. Read `protect_cache` in INFO to check whether the setting is active. Omit the option on restart to return to ordinary replacement. It changes no stored bytes, index representation or acknowledgment rule.

- The [cache](../src/page_cache.hpp) assigns eight pages to each set as before. Only the owner modifies it. New installations enter the ordinary least-recently-used list. Reusing a page promotes it into the protected list. At most six pages in a set have protection. On a seventh promotion, the least recently used protected page becomes the newest ordinary page. The two ordinary places remain available to incoming data.
- Protection uses one bit of the existing recency counter. There is no extra per-key or per-page allocation. On promotion the owner examines at most eight tags, independent of cache size. This follows the [bounded owner work](redpanda.md) principle. No background cache worker is involved.
- Asynchronous cleanup and expiry scans can read cached pages without changing priority. A miss still installs data. When a verified index entry changes, the [engine](../src/engine.cpp) lowers the eviction priority of an obsolete page-aligned record that extended beyond its first page. In this format no other header can follow it. This optimization is conservative for short and packed records. It never makes log space available or invalidates a reader's bytes.
- The cache still checks physical block tags. Reinstallation replaces both content and priority. A partially cached extent can still require a full read. Retired pages leave the cache only after the usual durable publication, unless displaced by normal replacement.

## Four-owner versioned traffic

Each arm began on fresh namespaces and an empty cache. Four owners each had 8,192 4 KiB pages for the log and a 4 MiB cache. Together they held 8,192 live 256-byte keys with 8 KiB values. Their three-page extents occupy 96 MiB before any stale versions. The 16 MiB data cache can hold one sixth of that. The cleaning trigger was 93%. All arms used durable commits, eight read slots per owner, asynchronous SET verification, bounded work per turn and combined cleaner reads.

The [driver](../ci/protect_group.py) offered 16,000 requests/s over 16 authenticated mutual TLS connections on two client workers. Each minute included 815,808 GETs and 144,192 SETs. The seeded schedule selected a set of 512 popular keys with 90% probability. We reversed the order for the second pair. The [client](../tools/latency.cpp) verified every returned value. All 576,768 SETs across the four minutes finished before their cutoffs. There were no refusals.

| Run | Policy | Cached GETs | GET reads | Target reads | GET p99 ms | Dispatch p99 ms | Reply p99 µs | SETs | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | LRU | 601,217 | 214,588 | 397,646 | 188.219 | 187.695 | 309.2 | 144,192 | 0.000 |
| 2 | Protected | 700,425 | 115,377 | 281,367 | 281.543 | 280.494 | 215.8 | 144,192 | 0.000 |
| 3 | Protected | 701,637 | 114,166 | 280,151 | 5.382 | 4.563 | 197.6 | 144,192 | 0.000 |
| 4 | LRU | 601,087 | 214,712 | 397,968 | 0.262 | 0.018 | 192.5 | 144,192 | 0.000 |

Cached GETs count complete hits on the asynchronous GET path. GET reads count submissions on that path. A small number of inline GETs are counted separately. Target reads include initial load, probes and cleaning through stable idle. GET time starts at scheduled arrival. Dispatch ends at the first send attempt. Reply includes delivery and verification. The p99 values need not describe the same request.

| Run | Late GETs | Missed seconds | On reply alone | Waited ≥47.186 ms | Peak backlog | Worst second | Late in worst second | Total GET time waiting on prior replies |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 21,743 | 9 | 7 | 8,151 | 5,835 | 9 | 7,243 | 98.70% |
| 2 | 19,959 | 11 | 9 | 8,154 | 2,306 | 2 | 12,642 | 99.22% |
| 3 | 12,388 | 6 | 4 | 262 | 2 | 55 | 8,451 | 92.68% |
| 4 | 8,365 | 4 | 3 | 1,621 | 7 | 49 | 5,653 | 93.20% |

The minute-level p99 hides large differences between seconds. In the first control, seconds 8 and 9 accounted for 14,206 of 21,743 late GETs. In run 2, second 2 alone accounted for 12,642. Across all 240 seconds, 30 missed 250 µs p99. At least 23 of those missed on the reply interval alone. Peak backlog samples the end of each second, so a burst that drains within a second can be missed entirely.

**At least 18,188 GETs waited 47.186 ms behind prior replies before dispatch.** The [validator](../ci/protect_report.py) computes a lower bound in each run, using the lower edge of the [original SSD incident's](remote-ssd.md#which-gets-waited-the-entire-47-ms-before-send) p99 bin. It checks two constraints and takes the larger lower bound.

1. At least one more than the integer part of 1% of GETs reached the lower edge of the dispatch p99 bin. To have waited less than the threshold, each such GET needs enough other dispatch work to cover the difference. Give these requests all the other dispatch time in the minute.
2. Within a second, a ranked prior wait cannot exceed the same rank of dispatch or total elapsed time. Bound waits by the observed maximum, p99.9, dispatch p99 and the count under 250 µs. Merge those ceilings across seconds, then intersect with whole-minute ranks. Assign positive waits to the largest ceilings. First allow every wait up to one nanosecond below the threshold. Cover any remaining measured wait time using the largest available excesses first.

The second bound matters even when dispatch p99 is short. It established at least 1,621 such waits in run 4, which had a dispatch p99 of just 18 µs. The [tests](../tests/protect_cache.py) check the bound against synthetic exchanges whose individual waits are known. These measurements identify propagation on a connection. They do not identify the first stall on the original SSD.

| Protected vs LRU | GET reads | All reads | Read bytes | Write bytes |
|---|---:|---:|---:|---:|
| 2 vs 1 | -46.23% | -29.24% | -14.63% | -0.07% |
| 3 vs 4 | -46.83% | -29.60% | -14.77% | -0.01% |

Cleaning still reads long ranges of pages. Saving individual GET commands therefore reduces total bytes less than the command count suggests. Write traffic was nearly unchanged. The same Linux guest hosted the clients, owners and a single SPDK NVMe/TCP target running four temporary RAM-file controllers. The developer host was shared. This cannot establish a production latency ranking or physical SSD wear.

The [four follow-up minutes](queue-onset.md) record individual timings for this versioned schedule. They identify the first command to cross the threshold on each occupied connection and test how much delay remains after shortening different parts of each exchange.

## Versions and recovery

The new `--versioned-capacity` mode gives each socket an exclusive stripe of keys in both the hot and cold ranges. Key count and hot count must be multiples of the socket count. It requires `--windows`, at most 4,194,304 keys and one outstanding request per connection. Every 8 KiB value repeats the little-endian key ID and a 64-bit version. Initial versions are zero. SET writes the one-based arrival number. The client changes its expected version only on ACK. This pattern exposes stale sectors and mixed versions. It is synthetic and compressible.

Each minute changed 6,980 distinct keys. Of the reads, 776,019 checked a previously updated value. A [separate Python replay](../ci/cache_schedule.py) regenerates the complete schedule from the seeds for these refusal-free trials. The verifier checks per-owner GETs, grouped writes, barriers, committed data pages, retirement, wrap count and the independent controller counters.

After settlement the harness killed the server, stopped the target, reattached each image and reopened with the cache disabled. For each of the four minutes it checked all 8,192 values against the independently replayed final versions. Recovery issued zero writes. This is a process-loss test. A physical power cut remains outstanding.

## Single-owner controls

The shorter [runtime tests](../ci/protect_trial.py) used one 4 MiB cache and 2,048 live records. Each arm offered the same 64,000 requests on 16 authenticated sockets, including 54,418 GETs. Each used a fixed per-key payload, then wrote a distinct marker, killed the process and checked every value using the other runtime with caching disabled. A hot arm directed 90% of traffic to 128 keys. Each block of four rows reverses order for its second pair.

| Runtime | Keys getting 90% | Policy | GET reads | All reads | GET p99 µs | Reply p99 µs | Late GETs | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 128 | LRU | 13,820 | 25,460 | 435.2 | 333.8 | 1,068 | 2,048 |
| Native | 128 | Protected | 7,390 | 18,023 | 274.9 | 248.3 | 632 | 2,048 |
| Native | 128 | Protected | 7,448 | 18,056 | 223.0 | 210.9 | 402 | 2,048 |
| Native | 128 | LRU | 13,579 | 25,222 | 387.6 | 250.9 | 817 | 2,048 |
| Native | Uniform | LRU | 47,706 | 63,301 | 284.2 | 262.7 | 803 | 2,048 |
| Native | Uniform | Protected | 46,955 | 62,752 | 799.7 | 291.8 | 1,247 | 2,048 |
| Native | Uniform | Protected | 46,904 | 62,665 | 20,480.0 | 427.5 | 2,294 | 2,048 |
| Native | Uniform | LRU | 47,733 | 63,354 | 1,779.7 | 695.3 | 3,581 | 2,048 |
| Seastar | 128 | LRU | 13,589 | 25,214 | 368.6 | 323.6 | 1,094 | 2,048 |
| Seastar | 128 | Protected | 7,428 | 18,009 | 231.2 | 227.3 | 406 | 2,048 |
| Seastar | 128 | Protected | 7,222 | 17,807 | 245.8 | 241.9 | 501 | 2,048 |
| Seastar | 128 | LRU | 13,641 | 25,241 | 3,334.1 | 515.1 | 1,894 | 2,048 |
| Seastar | Uniform | LRU | 47,755 | 63,359 | 297.5 | 267.8 | 838 | 2,048 |
| Seastar | Uniform | Protected | 46,955 | 62,737 | 12,582.9 | 1,105.9 | 4,394 | 2,048 |
| Seastar | Uniform | Protected | 46,941 | 62,750 | 258,211.8 | 1,937.4 | 2,916 | 2,048 |
| Seastar | Uniform | LRU | 47,652 | 63,260 | 288.3 | 278.5 | 920 | 2,048 |

All 16 initial trials wrote complete receipts. The first launcher encountered a shell syntax error after the last result because the script changed during the run. We retained the evidence and ran the entire comparison again with the finalized launcher and client.

| Runtime | Keys getting 90% | Policy | GET reads | All reads | GET p99 µs | Reply p99 µs | Late GETs | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 128 | LRU | 13,624 | 25,257 | 229.1 | 224.5 | 410 | 2,048 |
| Native | 128 | Protected | 7,391 | 18,007 | 210.4 | 205.1 | 262 | 2,048 |
| Native | 128 | Protected | 7,447 | 18,049 | 228.6 | 216.1 | 426 | 2,048 |
| Native | 128 | LRU | 13,658 | 25,296 | 240.4 | 233.5 | 477 | 2,048 |
| Native | Uniform | LRU | 47,691 | 63,283 | 463.4 | 324.6 | 1,435 | 2,048 |
| Native | Uniform | Protected | 46,963 | 62,721 | 512.0 | 309.8 | 1,136 | 2,048 |
| Native | Uniform | Protected | 46,972 | 62,749 | 536.6 | 332.8 | 1,303 | 2,048 |
| Native | Uniform | LRU | 47,719 | 63,332 | 288.8 | 269.8 | 819 | 2,048 |
| Seastar | 128 | LRU | 13,594 | 25,233 | 317.4 | 249.6 | 717 | 2,048 |
| Seastar | 128 | Protected | 7,344 | 17,946 | 288.3 | 229.6 | 648 | 2,048 |
| Seastar | 128 | Protected | 7,413 | 18,059 | 239.9 | 230.1 | 459 | 2,048 |
| Seastar | 128 | LRU | 13,737 | 25,367 | 98,697.2 | 1,546.2 | 7,367 | 2,048 |
| Seastar | Uniform | LRU | 47,734 | 63,333 | 891.9 | 395.8 | 1,701 | 2,048 |
| Seastar | Uniform | Protected | 46,925 | 62,641 | 294.9 | 289.8 | 1,123 | 2,048 |
| Seastar | Uniform | Protected | 47,018 | 62,782 | 262.7 | 249.1 | 635 | 2,048 |
| Seastar | Uniform | LRU | 47,719 | 63,309 | 282.6 | 263.2 | 873 | 2,048 |

## Reproduce

The [crash suite](../tests/crash.cpp) repeated 7,995 combinations of cuts and tears with protected replacement, including 2,835 after ACK. They cover a wrapped log, combined reads, packing, relocation, multi-key publication and subsequent reuse. [Cache tests](../tests/read_path.cpp) force a seventh promotion, check that scans cannot protect superseded pages, then exercise head movement and physical page reuse. [Socket tests](../tests/skew.py) replay both uniform and skewed version streams across a kill and restart.

Regenerate the five tables from [the archived results](results/protect-cache) and run the consistency checks.

```sh
python3 -B ci/protect_report.py
python3 -B tests/protect_cache.py
```

For fresh runs use the [allocator image](allocator.md#reproduce) with CPUs 0–11 available. Each invocation writes a new `cache.*` directory under the mount. The runner uses temporary files inside the isolated guest. The example collects the three result directories separately.

```sh
set -eu
out=$(mktemp -d)
for name in short repeat minute
do
  kind=short
  if [ "$name" = minute ]; then kind=minute; fi
  docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
    towerdb-allocator bash /src/ci/protect_cache.sh "$kind"
  mv "$out"/cache.* "$out/$name"
done
python3 -B ci/protect_report.py "$out"
```
