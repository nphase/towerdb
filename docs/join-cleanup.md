# Sharing a cleanup publication with one SET

**Experimental and off by default.** Sharing lowered scheduled GET p99 in six of eight pairs. When we waited for cleanup to finish, sharing increased controller writes by 11–12% in both pairs. [See the decision](#decision) and the [unexplained cold audit](#one-unexplained-cold-audit).

The experimental [server option](server.md#sharing-cleanup-with-a-set) lets a waiting SET share a cleaner's data flush and descriptor. Ordinary durable publication adds a final flush. With [descriptor FUA](descriptor-fua.md) the descriptor itself must complete durably. Neither path acknowledges a SET before that point.

## Why try this

The [original 47 ms GET tail](remote-ssd.md#what-caused-the-47-ms-tail) came mostly from time waiting to send behind earlier replies. In [later traces](queue-origins.md), SETs frequently started those queues. The [previous optimization](reclaim-probes.md) can look up an old key while the cleaner is already writing. The SET still needs its own durable publication. This test moves that lookup earlier, while the cleaner reads, so both can publish together.

## Ordering and recovery

1. The [owner](../src/reactor.hpp) accepts at most the head SET for a four-extent automatic cleanup. The SET must be unconditional, with no expiry option. It must fit with the ordinary foreground reserve and the early space allowance **before** the owner retires anything. The wider seven-extent slice, an explicit checkpoint, a conditional SET and a timed SET keep their existing paths.
2. While the old index is sealed, the owner verifies the first candidate using the exact key cache, full cached pages or a single DMA read in the last of eight maintenance slots. Four three-page source reads plus a possible split at wrap leave that slot free. A cold probe needs an outstanding cleaner read. All probes, source reads and old GET plans must drain before staging. A fingerprint collision leaves the SET queued for ordinary processing. A miss also checks the insertion path for a later fingerprint that could require a synchronous fetch.
3. The [engine](../src/engine.cpp) stages the SET as its own extent at the tail. The original head, gap and all old data remain pinned. The cleaner still verifies each source record. If the SET supersedes one of them, its old address no longer matches the live index, so the owner can omit that relocation. The cleanup can append at most four more extents. Physical I/O remains capped at four extents or twelve pages per command. The optional [shared-page experiment](shared-pages.md) also allows the first extent to hold survivors when the SET is short.
4. The SET stays at the queue head until publication. Later GETs of that key remain behind its dependency marker. Unrelated GETs can use the existing read budget. INFO keeps the pre-publication key and logical byte counts. Disconnecting the writer detaches the reply without canceling the accepted command.
5. One descriptor publishes the new SET, relocated bytes and advanced head. The old descriptor still references the intact original prefix before the change. The owner releases old pages and replies only after persistence. Subsequent writers cannot consume any retired space earlier.

## Failure tests

The [crash model](../tests/crash.cpp) crossed two flush protocols, two SET locations and four tail positions. With 15 live 8 KiB values, the overwrite either replaces the first key of a four-extent prefix or a key outside it. Prior overwrites followed by reclamation move the tail while keeping 45 pages of records. This exercises a straight append, a wrap while relocating, a wrap in the SET itself and retirement of a pre-existing two-page gap in the source. A shared publication can issue one data run or split at the wrap or the four-extent limit.

The test interrupts reads, completion polls, data writes, descriptors and flushes with 15 tear lengths. All **3,870 traces**, including successful controls, passed. Every restart under the standard index recovered all 15 values from the exact generation selected by the descriptor. In 480 traces the client already had a successful reply. These comprised 240 controls and 240 interruptions after acknowledgment. Each recovered the new value. The writer used dense slots. These tests simulate device behavior. Physical power interruption is still required.

The [reactor tests](../tests/reactor.cpp) also check reply ordering, a disconnected writer, lookup collisions, capacity limits, ineligible commands and an injected read error.

## Measurements

The [pipelined checks](../ci/join_burst.py) used eight workers on one owner. Each key had a single writer. In each of ten rounds, each worker sent 15 alternating SET and GET pairs without waiting for each individual reply. All keys were 256 bytes, all values 8 KiB. The writer used dense slots and the opposite runtime reopened with standard slots after SIGKILL. The optional 1 MiB cache stores exact keys for overwrite checks. Both modes had the page cache disabled.

The [timed comparison](../ci/join_cleanup.py) used the native multicore server, four file-backed SPDK NVMe/TCP controllers, one target poller, 20 mutually authenticated connections and no page cache in a shared ARM64 Linux guest. Each series used byte-identical copies of its own 16,000-key starting population. All four owners used the standard index, a 75% trigger, automatic expiry, scaled reclamation, packing, at most four extents per cleanup and ordinary durable SET groups of up to eight.

Each minute scheduled 153,000 GETs and 27,000 SETs at 3,000 requests/s. The value was 8 KiB and changed on every SET. One in 16 write rounds used a 100 ms expiry. **S** uses separate publications. **J** enables the shared path. The first series used the initial implementation. All subsequent series include the later insertion-path guard. Compare within each series.

Scheduled percentiles include time before send. RTT runs from the first send attempt through verified reply. “RTT only” counts GETs whose RTT reached 250 µs while pre-send time stayed below 250 µs. The “Behind” columns count every GET with an earlier GET or SET outstanding on its connection when due, including requests that still met the deadline. Prior wait sums that waiting time across all GETs. Its share divides by total scheduled GET time. Peak backlog is the largest snapshot at a one-second boundary.

The [checker](../ci/join_report.py) reconciles all SETs against separate groups, additional group members and shared SETs. A shared SET contributes three foreground pages and shares the cleaner descriptor. Relocated pages exclude those foreground pages. The INFO flush count is twice the sum of completed separate groups, cleanups and inferred expiry batches. Target counters include additional work through process termination. The write ratio divides controller bytes by acknowledged SET payload bytes. It excludes the initial load and later background activity after process loss. It cannot establish NAND wear.

Excess pages are the occupied pages in all four descriptors at the first offline inspection, less three pages per expected persistent key. This includes obsolete records, tombstones, expired records still awaiting removal and wrap padding. It measures how much is left above the final payload footprint. It does not predict how many live records the cleaner must rewrite to release that space.

In the final series the [idle check](../ci/settle_cleaning.py) waits for all TTLs and automatic cleanup to finish. It requires two identical samples at least 250 ms apart, no pending work on any owner and the expected surviving key count. Quiet time starts at client exit and ends at the first of those two samples. Later bytes include everything beyond the pages already published at the first INFO after exit, including any writes in progress at that point. The checker compares all four owners’ read and write commands with the target, checks the descriptor and flush counts against each recovered generation and requires zero outstanding commands. The exit and idle write ratios use the same denominator of 27,000 × 8,192 bytes. Stale pages exclude wrap padding. Net pages freed subtracts relocated pages from all retired data pages. Pages copied per freed page divides the relocated pages by that difference. These two columns cover the entire run through idle.

### Cold cleanup threshold

| Owner pages before | Pages after | Bytes written | Idle audit |
|---|---:|---:|---:|
| 15,683 | 15,683 | 0 | pass |
| 15,684 | 15,672 | 4,096 | rejected |

### Pipelined ordering and cross-runtime restart

| Writer | Key cache | Shared SETs | Probe reads | Separate groups | Followers | Cleanups | Wraps |
|---|---:|---:|---:|---:|---:|---:|---:|
| native | no | 6 | 6 | 300 | 894 | 299 | 7 |
| native | yes | 10 | 0 | 296 | 894 | 293 | 7 |
| Seastar | no | 8 | 8 | 302 | 890 | 300 | 7 |
| Seastar | yes | 9 | 0 | 297 | 894 | 294 | 7 |

### First series

| Run | Audit | GET p99 ms | Before send p99 ms | GET RTT p99 ms | SET p99 ms | SET RTT p99 ms | Seconds over budget |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-S | pass | 1,004.536 | 1,002.439 | 8.569 | 1,017.119 | 47.841 | 60 |
| 2-J | pass | 862.978 | 859.832 | 29.852 | 874.512 | 76.022 | 60 |
| 3-J | pass | 1,484.784 | 1,480.589 | 21.168 | 1,497.367 | 59.441 | 60 |
| 4-S | pass | 6,593.446 | 6,593.446 | 24.314 | 6,601.834 | 103.678 | 60 |

| Run | Late GETs | RTT only | Behind GET | Behind SET | Prior wait s | Share of GET time | Peak backlog | SETs by cutoff | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-S | 132,978 | 101,448 | 18,619 | 13,191 | 6,461.057 | 97.34% | 2,623 | 26,997 | 1.235 |
| 2-J | 147,611 | 37,141 | 87,076 | 23,631 | 25,412.427 | 98.37% | 2,460 | 26,987 | 29.023 |
| 3-J | 134,806 | 67,522 | 50,615 | 16,985 | 19,446.953 | 98.50% | 4,087 | 26,996 | 4.937 |
| 4-S | 139,823 | 64,819 | 56,784 | 18,510 | 152,590.138 | 99.79% | 19,621 | 24,193 | 3,602.538 |

| Run | Shared SETs | Probe reads | Separate groups | Followers | Cleanups | Expiry | Flushes at INFO | Target flushes | Relocated pages | Excess pages | Write ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-S | 0 | 0 | 21,016 | 5,984 | 39,398 | 1,685 | 124,198 | 124,204 | 389,961 | 5,859 | 9.90 |
| 2-J | 8,266 | 8,037 | 12,467 | 6,267 | 19,470 | 1,683 | 67,240 | 67,245 | 151,470 | 5,995 | 4.96 |
| 3-J | 6,843 | 6,732 | 15,700 | 4,457 | 22,068 | 1,679 | 78,894 | 78,894 | 180,960 | 4,515 | 5.61 |
| 4-S | 0 | 0 | 18,714 | 8,286 | 29,220 | 1,684 | 99,236 | 99,239 | 273,714 | 11,333 | 7.52 |

### Reverse order

| Run | Audit | GET p99 ms | Before send p99 ms | GET RTT p99 ms | SET p99 ms | SET RTT p99 ms | Seconds over budget |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-J | pass | 865.075 | 860.881 | 7.979 | 873.464 | 35.717 | 60 |
| 2-S | pass | 2,164.261 | 2,164.261 | 22.348 | 2,176.844 | 72.876 | 60 |
| 3-S | pass | 966.787 | 964.690 | 21.234 | 980.419 | 72.876 | 60 |
| 4-J | failed | 4,131.389 | 4,127.195 | 37.814 | 4,143.972 | 94.241 | 60 |

| Run | Late GETs | RTT only | Behind GET | Behind SET | Prior wait s | Share of GET time | Peak backlog | SETs by cutoff | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-J | 128,962 | 109,013 | 12,576 | 7,492 | 4,038.540 | 95.99% | 2,677 | 26,998 | 3.198 |
| 2-S | 138,075 | 74,126 | 47,349 | 16,861 | 59,390.035 | 99.55% | 4,877 | 26,281 | 2,122.660 |
| 3-S | 130,732 | 66,249 | 49,219 | 15,176 | 18,978.098 | 98.67% | 3,073 | 26,998 | 1.296 |
| 4-J | 152,670 | 4,012 | 122,009 | 26,660 | 303,869.993 | 99.82% | 9,352 | 25,909 | 2,847.972 |

| Run | Shared SETs | Probe reads | Separate groups | Followers | Cleanups | Expiry | Flushes at INFO | Target flushes | Relocated pages | Excess pages | Write ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-J | 7,007 | 6,811 | 17,653 | 2,340 | 42,071 | 1,681 | 122,810 | 122,812 | 421,632 | 5,507 | 10.48 |
| 2-S | 0 | 0 | 19,412 | 7,588 | 34,111 | 1,687 | 110,420 | 110,422 | 332,859 | 11,822 | 8.72 |
| 3-S | 0 | 0 | 20,172 | 6,828 | 26,123 | 1,676 | 95,942 | 95,942 | 229,518 | 4,522 | 6.67 |

### Repeated reverse order

| Run | Audit | GET p99 ms | Before send p99 ms | GET RTT p99 ms | SET p99 ms | SET RTT p99 ms | Seconds over budget |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-J | pass | 853.541 | 850.395 | 20.316 | 861.929 | 67.371 | 60 |
| 2-S | pass | 1,367.343 | 1,365.246 | 24.117 | 1,377.829 | 87.425 | 60 |
| 3-S | pass | 1,912.603 | 1,910.505 | 14.942 | 1,925.186 | 72.352 | 60 |
| 4-J | pass | 1,153.434 | 1,151.336 | 27.918 | 1,163.919 | 76.546 | 60 |

| Run | Late GETs | RTT only | Behind GET | Behind SET | Prior wait s | Share of GET time | Peak backlog | SETs by cutoff | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-J | 143,754 | 78,186 | 46,768 | 18,815 | 10,440.052 | 97.24% | 2,500 | 26,984 | 52.150 |
| 2-S | 146,287 | 52,704 | 71,213 | 22,472 | 44,009.427 | 99.25% | 4,014 | 26,997 | 2.679 |
| 3-S | 134,621 | 83,047 | 36,457 | 15,039 | 29,728.450 | 99.24% | 5,520 | 26,999 | 1.263 |
| 4-J | 147,883 | 43,794 | 80,903 | 23,363 | 33,818.119 | 98.84% | 3,530 | 26,988 | 35.457 |

| Run | Shared SETs | Probe reads | Separate groups | Followers | Cleanups | Expiry | Flushes at INFO | Target flushes | Relocated pages | Excess pages | Write ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-J | 8,230 | 7,982 | 13,928 | 4,842 | 27,785 | 1,685 | 86,796 | 86,802 | 252,732 | 7,940 | 7.02 |
| 2-S | 0 | 0 | 17,161 | 9,839 | 23,664 | 1,686 | 85,022 | 85,024 | 202,770 | 7,301 | 6.07 |
| 3-S | 0 | 0 | 20,459 | 6,541 | 24,064 | 1,682 | 92,410 | 92,410 | 204,987 | 4,512 | 6.18 |
| 4-J | 8,369 | 8,120 | 12,415 | 6,216 | 20,677 | 1,684 | 69,552 | 69,559 | 170,292 | 10,379 | 5.33 |

### Waiting for cleanup to finish

| Run | Audit | GET p99 ms | Before send p99 ms | GET RTT p99 ms | SET p99 ms | SET RTT p99 ms | Seconds over budget |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-S | pass | 790.626 | 788.529 | 12.648 | 804.258 | 59.441 | 60 |
| 2-J | pass | 1,115.685 | 1,111.491 | 8.372 | 1,124.073 | 38.207 | 60 |
| 3-J | pass | 565.182 | 560.988 | 11.141 | 574.620 | 48.300 | 60 |
| 4-S | pass | 1,119.879 | 1,117.782 | 16.433 | 1,132.462 | 64.029 | 60 |

| Run | Late GETs | RTT only | Behind GET | Behind SET | Prior wait s | Share of GET time | Peak backlog | SETs by cutoff | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-S | 137,846 | 92,933 | 28,581 | 16,365 | 7,966.663 | 97.50% | 2,342 | 26,936 | 204.030 |
| 2-J | 136,510 | 109,758 | 14,800 | 12,100 | 6,151.201 | 97.04% | 3,476 | 26,999 | 4.549 |
| 3-J | 135,482 | 100,156 | 22,452 | 12,858 | 2,982.971 | 93.38% | 1,404 | 26,998 | 1.412 |
| 4-S | 138,885 | 80,125 | 40,644 | 18,170 | 14,731.337 | 98.38% | 3,088 | 26,999 | 0.922 |

| Run | Shared SETs | Probe reads | Separate groups | Followers | Cleanups | Expiry | Flushes at INFO | Target flushes | Relocated pages | Excess pages | Write ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-S | 0 | 0 | 20,016 | 6,984 | 33,206 | 1,687 | 109,818 | 109,818 | 314,298 | 4,517 | 8.37 |
| 2-J | 7,869 | 7,641 | 15,965 | 3,166 | 37,405 | 1,684 | 110,108 | 110,108 | 364,569 | 4,515 | 9.30 |
| 3-J | 6,950 | 6,798 | 16,680 | 3,370 | 29,753 | 1,680 | 96,226 | 96,226 | 272,994 | 4,516 | 7.48 |
| 4-S | 0 | 0 | 19,296 | 7,704 | 26,259 | 1,686 | 94,482 | 94,482 | 231,198 | 4,523 | 6.69 |

| Run | Quiet after ms | Later cleanups | Later bytes | Stale pages | Net pages freed | Pages copied per freed page | Exit ratio | Idle ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-S | 3,983.761 | 1,949 | 80,187,392 | 4,513 | 81,171 | 3.87 | 8.01 | 8.37 |
| 2-J | 428.381 | 203 | 9,027,584 | 4,508 | 81,173 | 4.49 | 9.26 | 9.30 |
| 3-J | 416.372 | 0 | 24,576 | 4,512 | 81,165 | 3.36 | 7.48 | 7.48 |
| 4-S | 401.997 | 0 | 24,576 | 4,519 | 81,164 | 2.85 | 6.69 | 6.69 |

## Decision

**Keep sharing off by default.** Compare adjacent runs 1 and 2, then 3 and 4 within a series. The first three series stopped the service immediately after the workload and the first INFO request. The fourth let cleanup finish. These comparisons share a machine, so the large differences between controls matter.

* All 12 immediate-stop trials completed their 180,000-command schedules after draining. None finished all 27,000 SETs by the one-minute cutoff. Every one of 720 one-second windows missed the 250 µs scheduled GET p99 goal. The best minute still had a GET p99 of 853.541 ms, with 850.395 ms p99 before send and 20.316 ms p99 for the round trip. These percentiles describe separate distributions and cannot be added.
* In those twelve trials, shared publication lowered scheduled GET p99 in five of six pairs, but lowered GET round-trip p99 in just three. In the first pair the scheduled time fell from 1,004.536 to 862.978 ms while GET round-trip p99 increased from 8.569 to 29.852 ms. The number of late GETs rose by 14,633. More than one measure is needed to judge the tail.
* Waiting behind previous replies accounted for 95.99% to 99.82% of the sum of GET times in those twelve runs. In the fastest of those twelve minutes, 78,186 of the 143,754 late GETs exceeded the RTT budget with pre-send time below budget. Reducing queueing can help the worst delays. Meeting the target also requires faster service once requests leave the client.
* Of the five immediate-stop pairs with complete controller evidence, three used fewer flushes and wrote fewer bytes when sharing. In the repeated first pair the shared run saved 3,233 separate groups but added 4,121 cleanups. The target recorded 1,778 more flushes. In the repeated second pair the shared run saved 22,851 flushes and left 5,867 more excess pages.
* In the series through idle, each owner passed the controller checks, and all 64,000 cold checks passed with zero recovery writes. The two shared runs reduced separate groups by 4,051 and 2,616 but added 4,199 and 3,494 cleanup commits respectively. Net pages freed differed by at most two in each pair. Sharing copied an extra 50,271 and 41,796 pages and raised the two write ratios from 8.37 to 9.30 and from 6.69 to 7.48. A lower foreground publication count alone is a poor predictor of SSD traffic.
* Across all 16 trials, sharing reduced scheduled GET p99 in six of eight pairs and GET RTT p99 in five. All 432,000 SETs eventually succeeded. None of the 16 clients completed every SET by cutoff. All 960 seconds missed the GET target, with 2,226,925 of 2,448,000 GETs late. Even the best minute, 3-J in the final series, had 565.182 ms p99. Of its 135,482 late GETs, 100,156 crossed 250 µs in the round trip alone with a shorter pre-send wait. Repeat on separate client and storage hosts with device timings before changing defaults.

* Native and Seastar writers shared 33 publications across 4,800 pipelined SETs. All 480 cold checks passed on the opposite runtime. Seastar remains an optional single-owner implementation. These checks establish interoperability and ordered replies, with no comparative throughput claim.

## One unexplained cold audit

Eleven of the twelve immediate-stop runs have complete cold audits covering 176,000 keys. Across those eleven, the highest starting occupancy was 15,119 pages. During cold verification the controllers wrote 32 pages, fully explained by 16 expiry tombstones and their descriptors. In the first reverse series, 4-J reached the idle audit after the verifier checked values, expirations, routing and the final digest. The [traceback](results/join-cleanup/reverse/4-J/failure.txt) records a failure in the combined activity check. That runner discarded the individual counters with the temporary devices and never wrote a verified result. Its [full client stream](results/join-cleanup/reverse/4-J/stream.txt) remains in the timing comparison. It had 7,244 commands outstanding at cutoff and drained for another 2,847.972 ms. The storage table excludes it. The successful repeat does not resolve the earlier failure.

The [audit](../ci/recovery_audit.py) now saves the specific failed invariant, both offline scans, INFO state, controller writes and verifier summary in `audit-failure.json` before raising. The runner finishes collecting the other comparisons and still fails the series. The original requirement for a quiet scan is unchanged.

The [boundary check](../ci/join_boundary.py) starts two four-controller sets with one live 8 KiB value and a prefix of obsolete versions. Both use ordinary recovery with sharing disabled and a 95% cleanup trigger. The first table shows what happened without any client writes. At 15,683 pages the owner stayed idle. One page higher it reclaimed four obsolete records, wrote a single 4 KiB descriptor and kept the value and TTL intact. This reproduces a reason the quiet-scan check can fail. There is no saved occupancy reading for the original failed run, so its cause remains unknown.

## Reproduce

Recompute the [saved results](results/join-cleanup) in a checkout.

```sh
python3 -B ci/join_report.py
python3 -B tests/join_cleanup.py
```

For fresh runs, use the [allocator image](allocator.md#reproduce) with 12 CPUs. This runs the threshold fixtures, pipelined checks, both immediate-stop orders and one series through idle. The extra reverse repeat in the archive was a diagnostic rerun. All images and sockets stay inside the disposable container.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/join_cleanup.sh
```
