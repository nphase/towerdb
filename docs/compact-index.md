# Compact in-memory index for circular logs

**At 250 million entries, ten-byte slots saved 625,839,616 bytes (16.67%).** The price is more false matches to check against full keys. The smaller layout is opt-in. Use the [server option](server.md#compact-circular-index) for memory-constrained experiments. Keep the default twelve-byte layout for latency comparisons.

## Memory and candidate checks

The [driver](../tools/index_capacity.cpp) allocated 64 production circular indexes concurrently inside one ARM64 Linux guest. It used four workers and the final 250 million eight-byte little-endian IDs below 100 billion. Each owner had room for the busiest owner's 3,911,497 keys. A separate [routing histogram](results/compact-index/routes.json) agrees on every owner and the hash sum. Each width ran in a separate process. Anonymous resident memory includes the rest of the process. Swap is sampled after each phase.

| Index | Slot bytes | Anonymous KiB after fill | Swap KiB after fill |
|---|---:|---:|---:|
| standard | 3,755,037,696 | 3,668,328 | 0 |
| compact | 3,129,198,080 | 3,057,000 | 0 |

Each slot holds a fingerprint and eight bytes containing a 55-bit locator and a nine-bit count of probe paths that cross it. The locator retains the record position, size class and expiry flag. The compact fingerprint is the low 16 bits of `(hash >> 32) ^ (hash >> 56)`. The top byte mixes in bits outside the home slot for large power-of-two tables. Membership still requires checking the stored key. Both layouts use the same home slot and linear probing. A saturated path count remains conservative until rebuild.

The driver stored synthetic locations and checked the expected address on each match. It looked up all keys, searched for disjoint IDs offset by 100 billion, erased every eighth key and reinserted those 31.25 million keys with different locator metadata. It then checked all locations again. Probes count DRAM slots visited. Extra candidates count fingerprint matches rejected by the address check. The counts of probes and deleted markers agreed across widths.

| Phase | Searches | Probes | Max probes | Standard extra | Compact extra | Deleted markers |
|---|---:|---:|---:|---:|---:|---:|
| insert | 250,000,000 | 746,588,224 | 468 | 5 | 7,459 | 0 |
| lookup | 250,000,000 | 746,588,224 | 468 | 5 | 7,459 | 0 |
| miss | 250,000,000 | 3,215,708,571 | 479 | 50 | 45,203 | 0 |
| erase | 31,250,000 | 93,339,434 | 458 | 0 | 804 | 20,617,847 |
| refill | 31,250,000 | 478,359,540 | 472 | 6 | 6,174 | 0 |
| verify | 250,000,000 | 746,588,224 | 468 | 5 | 7,459 | 0 |

That is 29.84 extra candidate checks per million successful lookups and 180.81 per million misses for compact slots. A real lookup may find the candidate in cache or have to fetch it from storage. Neither this frequency nor the longest probe path bounds a different key distribution. The driver does not allocate payloads or measure storage latency.

## Sizing 100 billion live keys

These are projections from the [complete ID histogram](route-capacity.md), including the expiry regions and the optional hierarchy of minimum deadlines. Each owner gets the peak key count plus 25% rounded up in slots. Sizes exclude caches, network queues, DMA, allocator and process overhead.

| Owners | Standard with TTL, bytes | Compact with TTL, bytes | Bytes saved |
|---|---:|---:|---:|
| 4 | 1,503,973,249,152 | 1,253,972,418,832 | 250,000,830,320 |
| 16 | 1,504,002,667,520 | 1,253,996,947,136 | 250,005,720,384 |
| 64 | 1,504,073,449,472 | 1,254,055,963,392 | 250,017,486,080 |

For four owners, switching to compact slots would free about 250 GB of RAM. The three-page live records still take about 1.64 PB of namespace capacity at the default 75% cleaning trigger. The [earlier 100-billion-entry test](experiments.md#concurrent-100-billion-entry-index-check) used two hosts. The full population with values and restart on one host remains open.

## Cold scans across index widths

Each fresh fixture loaded 262,144 distinct eight-byte keys with 8 KiB values, 2 GiB of user payload. Eight workers used owner-local MSETNX groups over native mutual TLS. The four SPDK NVMe/TCP controllers used private file-backed namespaces of 263,104 pages each. Both runs used the same population and 4,096-key journal checkpoints. Each stopped the server and target, reopened with the other width, and verified the full value and PTTL for every key with the cache off.

| Loaded as | Reopened as | Load reads | GET + PTTL reads | Extra cold reads |
|---|---:|---:|---:|---:|
| standard | compact | 0 | 524,300 | 12 |
| compact | standard | 18 | 524,288 | 0 |

Controller read deltas exclude opening and replay. They agree with each owner's [NVMe counters](server.md#live-nvme-latency-counters). Both scans had zero writes and neither load refused storage. A cold scan has a floor of 524,288 reads because each key gets two requests. Placement can vary with insert order. These numbers count physical requests to the virtual controllers, including any repeated lookup within a command.

## Forcing collisions and recovery faults

Four 256-byte keys with different full hashes have home 39 of 40 and compact tag 2,245. The chain crosses slot zero. Each stored value spans three pages. The first compact test read **1, 3, 4 and 4** candidates for the three hits and one miss. After rejecting a fingerprint match, the reactor restarted a synchronous lookup from the beginning.

- On a stable index the reactor now checks each subsequent cached candidate immediately. For a cold candidate it releases the previous DMA view and submits another asynchronous read from the original logical slot. Shared requests keep their own keys, decision times and response types. A detached request needs no retry.
- A staged candidate or an overlapping publication that could have replaced the first locator still uses the owner's ordinary lookup. A compact tag never authorizes returning a value on its own.
- The [native and Seastar runs](results/compact-index/collisions.jsonl) each read **1, 2, 3 and 3** candidates in compact mode and **1, 1, 1 and 0** with standard tags. Every run checked MSETNX conflicts, expiry, reuse, 400 overwrites, two wraps and a deletion. It reopened with both the runtime and the width changed and checked all four keys.
- [Modeled faults](../tests/crash.cpp) covered 468 MSET and MSETNX traces for each of the four combinations of writing and reopening width, 1,872 in total. These include torn writes and wrap. The [reactor checks](../tests/reactor.cpp) cover reordered completions, partial-sector reads, shared aliases, TTL boundaries, disconnects and short transfers. Physical power-loss validation is still required.

## Offline verification

The [inspection test](../ci/inspect_trial.py) used 96 full-sized records per fixture on one NVMe/TCP controller and on a four-controller set. Both widths reported identical committed generations, page counts and key counts for circular logs. Both rejected a key limit of two and a corrupted value in the last member without emitting partial success or writing to any member. The bank controls rejected compact mode. See the [four fixtures](results/compact-index/inspection.jsonl) and [offline commands](operations.md).

## Matched 85/15 traffic

The [mixed driver](../ci/compact_churn.py) starts the native server from a verified copy of one sealed 16,000-key population per run. S means standard, C means compact. The same ARM64 guest hosts 20 mutual TLS client connections, four owners and one stock SPDK target poller serving four files on shared storage. The cache stays off. Each owner has 16,516 pages with a 75% cleaning trigger. Each schedule offers 2,550 GETs and 450 durable SETs per second for 60 seconds. Each value is 8 KiB. One in 16 SETs has a 100 ms TTL.

GET latency begins at scheduled arrival. Dispatch ends at send and reply time starts there. Their percentiles can belong to different requests. Max backlog is the largest count of unfinished commands at a one-second boundary. Final backlog is the count still outstanding at the 60-second cutoff, before drain. The cold scan reopens at 95% and compares every key with the version journal and offline audit.

| Run | GET p99 ms | Dispatch p99 ms | Reply p99 ms | SETs by cutoff | Max backlog | Final backlog | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-S | 7,516.19 | 7,516.19 | 20.94 | 26,999 | 22,819 | 5 | 1.12 |
| 2-C | 8,547.99 | 8,547.99 | 23.72 | 23,778 | 25,164 | 21,437 | 4,048.49 |
| 3-C | 34,225.52 | 34,225.52 | 51.12 | 16,097 | 72,647 | 72,647 | 34,334.33 |
| 4-S | 11,391.73 | 11,374.95 | 38.99 | 23,597 | 32,205 | 22,663 | 6,898.98 |

**All four runs failed the scheduled GET p99 target of 250 µs.** All 108,000 SETs eventually succeeded. The third run acknowledged 16,097 of 27,000 SETs by cutoff and needed another 34.33 seconds to drain. Only runs 1, 2 and 4 covered a full log span on every owner by cutoff. All 64,000 cold key checks passed, including 999 expired keys per trial.

Dispatch p99 is close to end-to-end p99 in every run. The first standard run caught up from 22,819 outstanding commands to five, so looking only at the last second would hide most of the wait. Even send-to-reply p99 exceeded 20 ms in each run. The large variation between repeats on this shared host and the absence of per-request candidate counts prevent attributing the stalls to fingerprint width. The results support a memory saving. They do not establish a speedup or explain the [original remote tail](remote-ssd.md#what-caused-the-47-ms-tail).

## Reproduce

Replay the [archived results](results/compact-index) without a running server.

```sh
python3 -B ci/compact_report.py
python3 -B tests/compact_index.py
```

To repeat the full series, use the [allocator image](allocator.md#reproduce) with 12 guest CPUs, at least 8 GiB of guest memory and room for the build and private files. Run from the repository root. No external controller is used.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/compact_index.sh
```
