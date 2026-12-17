# Where the four-owner backlog starts

**Packing live records during cleaning removed all storage refusals in six short comparisons.** Five of those six packed runs also met the scheduled GET p99 goal at 16,000 operations/s. The sixth reached 818 µs. Packing remains an experiment. These runs used a 64 MiB RAM-backed SPDK NVMe/TCP namespace in a Linux VM, with client and server on the same host.

The [previous comparison](cycle.md#alternating-revisions) showed a latency regression when expiring SETs could wait for space and issue asynchronous overwrite reads. To separate those effects, we traced both features independently. The largest delays here occurred even with both extensions disabled.

## Following a late GET

The [client workload](cycle.md) rotates 17 GETs and three SETs across 20 connections in each group of 20 arrivals. Every six-second trial offers 96,000 commands, including 900 SETs with PX 100. The first 16 keys and values have maximum width. The rest mix 8, 64 and 256-byte keys with 1, 4 and 8 KiB values. Each key belongs to one socket. Each socket has one outstanding command at a time. Four native owners use durable commits, no data cache and a 93% cleaning trigger.

A late GET takes at least 250 µs from scheduled arrival through reply validation. RTT starts at send. Each socket has a new arrival every 1.25 ms. If its previous reply came after that deadline, we count the time until that reply as blocked. Follow earlier exchanges on the same socket back to the first one whose predecessor had finished by its deadline. This is the head of the backlog.

The [trace analysis](../ci/cycle_trace.py) joins client and server times by socket and sequence on a shared monotonic clock. For every request it checks the route and partitions elapsed time into [stages](routes.md). It separates time in ordinary and extra cleaner slices from time in the owner queue. The overwrite read runs from submission through the completion callback, before validation. Its duration comes out of preparation time. The stages must add up exactly.

For each blocked late GET, charge the blocked part to the largest stage of the head command. This is a way to locate where a backlog started. Later slow commands can also prolong it. The retained records include one peak per socket, the head's stage times, and overlapping owner I/O and loop events from [progress samples](progress.md). Other requests can share those events. “Extra at peak” counts sockets where extra cleaning was the head's largest stage for the most blocked late GET, out of sockets with such a GET. Refusals include the PX subset.

## Separating the two TTL options

In the [first eight trials](results/docker-cycle-trace.jsonl) each owner has 4,094 data pages. Owner 2 would need 4,045 pages (98.8%) for its initial share of 7,780 keys with one sealed extent per record. These are estimates before cleaning, which can start during preload.

Ordinary SET optimizations stayed on throughout. Base leaves both extensions for expiring writes off. Probe enables `--ttl-probes`, space enables `--ttl-reclaim` and both enables `--async-ttl-sets`. The second pass reverses the order.

| Run | Refused | PX refused | GET p99 ms | RTT p99 µs | Late GETs blocked | Extra slices | Extra at peak |
|---|---:|---:|---:|---:|---:|---:|---:|
| base 1 | 291 | 46 | 221.774 | 87.4 | 17,623/17,691 | 15,524 | 20/20 |
| probe 1 | 257 | 38 | 141.033 | 94.5 | 14,779/14,921 | 14,534 | 20/20 |
| space 1 | 146 | 13 | 130.941 | 83.8 | 11,415/11,493 | 12,646 | 20/20 |
| both 1 | 137 | 12 | 74.711 | 79.2 | 7,722/7,785 | 12,473 | 20/20 |
| both 2 | 141 | 12 | 142.868 | 83.3 | 10,369/10,451 | 12,555 | 20/20 |
| space 2 | 108 | 6 | 161.743 | 104.8 | 10,883/10,976 | 11,612 | 20/20 |
| probe 2 | 269 | 44 | 116.654 | 91.0 | 13,741/13,883 | 15,089 | 20/20 |
| base 2 | 375 | 64 | 402.653 | 183.8 | 26,146/26,389 | 17,049 | 20/20 |

In all 160 socket peaks, the head was on owner 2 and its largest stage was extra cleaning. Of 113,589 late GETs, 112,678 waited for a prior response. Looking only at RTT would have missed the latency failure in every run. Enabling just the space wait reduced total refusals from 666 to 254 across the two repetitions, including a drop from 110 to 19 refused PX writes. All configurations missed the joint target. Tracing changes timing, and these shorter runs do not reproduce the earlier ordering of scheduled p99.

## Packing at two fill levels

The [second eight trials](results/docker-cycle-compare.jsonl) keep the TTL extensions off. Single writes one extent per relocated record. Packed enables `--pack-reclaim` to [combine live records](packing.md). At 7,820 keys the initial estimate on owner 2 rises to 4,060 pages (99.17%).

| Run | Refused | PX refused | GET p99 ms | RTT p99 µs | Late GETs blocked | Extra slices | Extra at peak |
|---|---:|---:|---:|---:|---:|---:|---:|
| 7780 single 1 | 194 | 29 | 57.213 | 185.3 | 7,364/7,823 | 12,885 | 20/20 |
| 7780 packed 1 | 0 | 0 | 0.060 | 59.5 | 59/93 | 13 | 0/10 |
| 7820 packed 1 | 0 | 0 | 0.818 | 293.4 | 729/1,621 | 13 | 0/20 |
| 7820 single 1 | 622 | 90 | 288.883 | 88.3 | 29,196/29,262 | 21,966 | 20/20 |
| 7820 single 2 | 513 | 79 | 272.105 | 88.4 | 25,744/25,820 | 20,500 | 20/20 |
| 7820 packed 2 | 0 | 0 | 0.057 | 56.2 | 26/61 | 13 | 0/10 |
| 7780 packed 2 | 0 | 0 | 0.057 | 55.7 | 111/185 | 12 | 0/20 |
| 7780 single 2 | 229 | 39 | 65.077 | 89.0 | 8,691/8,835 | 14,196 | 20/20 |

The four unpacked runs refused 1,558 writes. Extra cleaning on owner 2 dominated the head command in 80 of 80 socket peaks. With packing, it dominated zero of 60 peaks. All four packed runs accepted every write. In the slowest packed run, only 729 of 1,621 late GETs waited for the previous reply. Of that blocked time, 29.9% was associated with heads dominated by the inbound handoff, 16.3% by other owner queue time, 16.2% by data I/O and 10.9% by the return handoff. The delays spanned all four owners.

## Counters without tracing

The [four controls](results/docker-cycle-live.jsonl) use 7,820 keys. INFO counts a completed run of one to sixteen consecutive extra cleaner slices once, even if several clients waited. The interval excludes the initial cleaning slice and includes time spent serving other work while cleaning. Counters include preload. The table sums runs and slices across owners and shows the maximum duration on any owner.

| Run | Refused | GET p99 µs | Extra slices | Runs | Runs ≥250 µs | Longest ms |
|---|---:|---:|---:|---:|---:|---:|
| single-1 | 924 | 1,254,096.9 | 28,530 | 4,233 | 3,769 | 34.335 |
| packed-1 | 0 | 53.1 | 11 | 6 | 1 | 0.288 |
| packed-2 | 0 | 54.3 | 11 | 6 | 1 | 0.280 |
| single-2 | 653 | 540,016.6 | 24,473 | 4,035 | 3,572 | 5.518 |

Both packed runs accepted all writes. The unpacked runs refused 1,577 and had thousands of extra cleaning intervals at least as long as the GET latency budget. The two packed controls had one such interval each. For the next dedicated-host test, keep packing as a separate arm and collect these counters with remote scheduled latency, owner handoff times and device write volume. Short runs on a shared VM cannot establish a stable service level or physical drive wear.

## Recovery and reproduction

An [independent replay](../ci/cycle_ledger.py) checks accepted versions, refusals and expiration. All 155,920 key checks passed on reopen without packing. The 16 traced runs require orderly shutdown to dump their logs (124,640 checks). The four controls use SIGKILL after the last reply and foreground publication (31,280 checks). The target stays alive throughout. After all PX deadlines have passed, MGET must return the exact final value or an absent key for an expired final version.

Under space pressure, the cleaner can remove expired records as it relocates live ones. One owner in the first control made no separate expiry commits. The [validator](../ci/cycle_report.py) allows this only when that owner has committed cleaning work, hit the space limit and reached the exact final live key count. Publication counts and the full key comparison are still required.

Run these commands from the repository root with the [allocator image](allocator.md#reproduce). The collector writes one summary per run. Retain the output directory to inspect raw events.

```sh
set -e
out=$(mktemp -d)
for suite in cycle-trace cycle-compare cycle-live; do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
        towerdb-allocator bash /src/ci/stall.sh "$suite"
done
for mode in trace compare live; do
    set --
    if [ "$mode" != trace ]; then set -- "--$mode"; fi
    python3 -B ci/cycle_trace.py "$@" --collect "$out" > "$out/$mode.jsonl"
    python3 -B ci/cycle_trace.py "$@" --results "$out/$mode.jsonl"
done
python3 -B tests/cycle_results.py
```
