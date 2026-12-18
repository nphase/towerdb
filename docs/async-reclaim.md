# GETs during circular log reclamation

**The latest eight runs accepted all 231,024 scheduled writes. None met the 250 µs GET P99 goal.** The [latest policy](#cleaning-through-live-records) keeps the cleaner moving when a pass frees no data pages. Its asynchronous runs improved three of four paired GET P99s. The earlier attempts below show how many writes each refused on the way to this result.

## Ordering and resource bounds

Add `--async-reclaim` to a durable SPDK owner running `--reactor --ring --overlap-reads --read-depth 8 --async-writes`. It defaults off. The [disk layout](ring.md#disk-layout) and recovery procedure are identical with either setting. A file restore needs `--ring` alone as its format option. Native and Seastar owners use the same [reactor](../src/reactor.hpp).

* The owner takes a snapshot of the generation and log head. It reads up to twelve retained pages to cover four extents. By default a read covers at most three pages. [Combined reads](reclaim-reads.md) can cover up to twelve adjacent pages. A wrapped window can occupy five of the eight separate maintenance DMA slots. A partial extent at the end can be read again next time. Small records can therefore add read traffic.
* Independent GETs can finish on the original locations. The owner drains every outstanding read plan before changing the index, rechecks the window, validates record checksums and copies only records at their current indexed address. Expired and superseded records drop out. A cache-only window follows the same path.
* During publication, reads of a moved record can use the staged bytes. A fingerprint collision still needs a full key check. Data writes, the data flush, the alternate descriptor and the final flush advance by completion. Even an entirely obsolete prefix needs both barriers. The old prefix stays protected until final completion. Any I/O error stops the owner.
* Mutations wait in the command queue. A GET behind a queued mutation of the same key waits too. Each phase admits at most one read depth of new GET device submissions, so a newest-first device can still finish older work. The first implementation gave the queue a turn after every slice. Expiry sweeps, collision fallbacks and CPU work such as decoding can still occupy the owner synchronously.

Single-owner INFO reports source DMA requests in `checkpoint_reads`, peak and pending in `checkpoint_read_peak` and `checkpoint_read_pending`, and deferrals in `checkpoint_read_yields`. `ring_async_extents` counts staged relocation extents. `ring_async_writes` counts data submissions in completed reclamation publications. [Adjacent writes](coalesce.md) can share one submission. `ring_async_commits` counts completed reclamation publications separately from client commits. `ring_gets_during_reclaim` counts admitted GETs, `ring_inline_gets` counts those that did not submit foreground DMA, and `ring_gets_completed` counts replies ready before final completion. Socket delivery can be later. Multiple owners expose these extents, writes, commits and completed GETs under the `reactor_I_` prefix.

## Paired load at 84.4% physical fill

The [first version](https://github.com/nphase/towerdb/commit/bf69de149bdb4ce54cccded3a0cc44dc9edd1d41) and its [retained trials](results/docker-flow.jsonl) used the [32 MiB workload](ring-density.md#cleaning-trigger) and a 94% trigger. Each distribution ran synchronous, asynchronous, asynchronous and synchronous reclamation on separate RAM-backed SPDK NVMe/TCP targets. Sixteen authenticated clients scheduled 16,000 operations/s over twelve seconds with 256-byte keys and 8 KiB values. Each run checked 2,304 values after SIGKILL and restart. The client reused each key's payload. See the separate version check below.

The two hot asynchronous runs reached the 15-page reserve, with 141 and 137 explicit storage refusals. The hot controls retained at least 150 free pages at sampled slice starts. Their queues drained 1.58–1.89 seconds beyond the scheduled window. Uniform GET P99 varied from 31.8 to 359 ms in the controls and 14.8 to 59.4 ms with the option. These short virtualized runs do not establish device latency. Latencies below start at scheduled arrival and use µs. The write ratio includes preload and descriptors. Source reads and relocation data writes are command counts.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 359,137.3 | 418,906.1 | 359,137.3 | 28,878 | 0 | 191,864 | 15,984 | 62.07 |
| 2304-uniform-async-1 | 59,441.2 | 74,186.8 | 62,128.1 | 28,878 | 0 | 191,997 | 16,000 | 58.21 |
| 2304-uniform-async-2 | 14,827.5 | 29,851.6 | 19,169.3 | 28,878 | 0 | 191,998 | 16,000 | 57.80 |
| 2304-uniform-sync-2 | 31,817.7 | 40,239.1 | 32,342.0 | 28,878 | 0 | 191,999 | 16,000 | 61.09 |
| 2304-hot-sync-1 | 2,143,289.3 | 2,315,255.8 | 2,143,289.3 | 28,878 | 0 | 165,778 | 13,828 | 72.10 |
| 2304-hot-async-1 | 14,762.0 | 31,621.1 | 16,875.5 | 28,737 | 141 | 191,855 | 15,988 | 61.66 |
| 2304-hot-async-2 | 14,008.3 | 25,428.0 | 16,433.2 | 28,741 | 137 | 191,861 | 15,988 | 61.81 |
| 2304-hot-sync-2 | 1,851,785.2 | 2,011,168.8 | 1,851,785.2 | 28,878 | 0 | 170,162 | 14,141 | 70.46 |

| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 36,432 | 437,184 | 351,330 | 480 | 54 | 512,490 | 7.95 | 11.77 |
| 2304-uniform-async-1 | 36,095 | 433,140 | 347,286 | 360 | 53 | 508,109 | 7.88 | 0.17 |
| 2304-uniform-async-2 | 36,108 | 433,296 | 347,442 | 345 | 53 | 508,278 | 7.88 | 0.12 |
| 2304-uniform-sync-2 | 36,221 | 434,652 | 348,798 | 480 | 54 | 509,747 | 7.91 | 0.02 |
| 2304-hot-sync-1 | 47,999 | 575,988 | 490,134 | 159 | 71 | 662,861 | 10.28 | 1,885.08 |
| 2304-hot-async-1 | 45,243 | 542,706 | 457,275 | 15 | 67 | 626,682 | 9.77 | 0.38 |
| 2304-hot-async-2 | 45,360 | 544,098 | 458,655 | 15 | 67 | 628,195 | 9.79 | 0.31 |
| 2304-hot-sync-2 | 47,984 | 575,808 | 489,954 | 150 | 71 | 662,666 | 10.28 | 1,577.76 |

| Case | Source reads | Data writes | GETs admitted | GETs ready | Inline GETs |
|---|---:|---:|---:|---:|---:|
| 2304-uniform-async-1 | 144,380 | 115,762 | 99,096 | 93,773 | 106 |
| 2304-uniform-async-2 | 144,432 | 115,814 | 98,005 | 92,736 | 110 |
| 2304-hot-async-1 | 180,902 | 152,425 | 127,066 | 121,057 | 39 |
| 2304-hot-async-2 | 181,366 | 152,885 | 127,087 | 120,757 | 41 |

## Waiting for space

The [repeat](results/docker-flow-repeat.jsonl) on the [bounded wait revision](https://github.com/nphase/towerdb/commit/ed9044181d8de1406cafeb1c668ac73391ea2a4c) saw six and four refused SETs in the two hot asynchronous runs, down from 141 and 137. The hot runs made 271 and 211 extra reclamation passes. Both synchronous controls accepted every write and still needed about 1.5–1.8 s to drain. The two uniform asynchronous runs never needed an extra pass. One recorded a GET P99 of 589 ms, the other 4.1 ms. The large spread precludes a reliable latency estimate.

A plain SET arriving at the limit joins the queue when cleaning can still make progress. When the SET is first in line, the owner checks the exact encoded size against space outside the relocation and deletion reserves after each flush. If it cannot fit, the cleaner can take up to 16 additional slices, each at most four extents. It stops earlier when the SET fits or no more maintenance is due. It then executes the SET once. The work limit does not bound wall time. The owner never retries a mutation after executing it. With [`--ttl-reclaim` or `--async-ttl-sets`](backlog.md#separating-the-two-ttl-options), the same rule applies to unconditional SET with one valid EX or PX. The rule does not apply to MSET, deletes, conditional writes or a key-count limit. Each additional slice counts toward `ring_extra_slices` in single-owner INFO. [Duration counters](backlog.md#counters-without-tracing) measure consecutive extra slices as a single interval.

The [deterministic test](../tests/reactor.cpp) fills an arc with 82 three-page extents, holds an unrelated read across a flush, and queues a SET plus a dependent GET. If the fifth extent is obsolete, two extra slices make space and the dependent GET sees the new version. If all records are live, exactly 16 extra slices run, the SET fails and the GET sees the old version.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 30,539.8 | 37,290.0 | 30,933.0 | 28,878 | 0 | 191,997 | 16,000 | 61.24 |
| 2304-uniform-async-1 | 589,299.7 | 617,611.3 | 594,542.6 | 28,878 | 0 | 191,997 | 16,000 | 59.75 |
| 2304-uniform-async-2 | 4,128.8 | 15,286.3 | 6,258.7 | 28,878 | 0 | 191,997 | 16,000 | 57.59 |
| 2304-uniform-sync-2 | 43,188.2 | 54,788.1 | 44,695.6 | 28,878 | 0 | 191,801 | 15,984 | 61.04 |
| 2304-hot-sync-1 | 2,036,334.6 | 2,168,455.2 | 2,038,431.7 | 28,878 | 0 | 167,829 | 13,934 | 71.54 |
| 2304-hot-async-1 | 531,103.7 | 547,356.7 | 534,249.5 | 28,872 | 6 | 190,328 | 15,867 | 62.79 |
| 2304-hot-async-2 | 12,451.8 | 31,457.3 | 14,843.9 | 28,874 | 4 | 191,995 | 16,000 | 61.81 |
| 2304-hot-sync-2 | 1,767,899.1 | 1,895,825.4 | 1,767,899.1 | 28,878 | 0 | 171,346 | 14,230 | 70.04 |

| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 36,233 | 434,796 | 348,942 | 483 | 54 | 509,903 | 7.91 | 0.08 |
| 2304-uniform-async-1 | 36,171 | 434,052 | 348,195 | 351 | 53 | 509,094 | 7.90 | 0.24 |
| 2304-uniform-async-2 | 36,135 | 433,620 | 347,766 | 357 | 53 | 508,629 | 7.89 | 0.20 |
| 2304-uniform-sync-2 | 36,207 | 434,484 | 348,630 | 480 | 53 | 509,565 | 7.90 | 11.89 |
| 2304-hot-sync-1 | 47,962 | 575,544 | 489,687 | 153 | 71 | 662,377 | 10.27 | 1,779.02 |
| 2304-hot-async-1 | 43,873 | 526,212 | 440,373 | 15 | 65 | 608,950 | 9.45 | 100.15 |
| 2304-hot-async-2 | 45,611 | 547,101 | 461,259 | 15 | 67 | 631,582 | 9.80 | 0.02 |
| 2304-hot-sync-2 | 48,051 | 576,612 | 490,758 | 147 | 71 | 663,537 | 10.29 | 1,492.90 |

| Case | Source reads | Data writes | GETs admitted | GETs ready | Inline GETs | Extra slices |
|---|---:|---:|---:|---:|---:|---:|
| 2304-uniform-async-1 | 144,684 | 116,065 | 104,383 | 98,246 | 126 | 0 |
| 2304-uniform-async-2 | 144,540 | 115,922 | 97,357 | 92,185 | 114 | 0 |
| 2304-hot-async-1 | 175,404 | 146,791 | 125,810 | 118,529 | 39 | 271 |
| 2304-hot-async-2 | 182,367 | 153,753 | 127,287 | 121,179 | 38 | 211 |

## One early slice

The [third comparison](results/docker-flow-early.jsonl) at [4854da6](https://github.com/nphase/towerdb/commit/4854da644cc85399ebfcd702a59b7be27aa9d931) allowed one extra slice before the waiting SET would consume the last 48 data pages outside the admission reserve. The early threshold was capped at 1% of the data span. This was a scheduling change. It preserved the same storage reserves, the 94% trigger and the maximum of 16 extra slices.

The hot runs took 44 and 40 early slices and refused three SETs each. All six refusals coincided with reaching the 16-slice cap while the queued SET still could not fit. The synchronous controls again had no refusals. Neither uniform run took an early slice. Both were well above the target even though one reached 2.56 ms. The [large-address tests](performance.md#circular-log-sizing-at-100-billion-keys) also forced a wrapped source spanning five DMA slots at the maximum supported address.

The early column counts a subset of the extra slices. Limit hits count times the SET at the head still needed more space after all 16 extra slices. Both counters cover only the optional asynchronous cleaner.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 23,625.7 | 37,486.6 | 24,477.7 | 28,878 | 0 | 191,966 | 15,998 | 60.94 |
| 2304-uniform-async-1 | 269,484.0 | 289,931.3 | 271,581.2 | 28,878 | 0 | 191,996 | 16,000 | 59.13 |
| 2304-uniform-async-2 | 2,555.9 | 10,289.2 | 4,718.6 | 28,878 | 0 | 191,997 | 15,999 | 57.74 |
| 2304-uniform-sync-2 | 25,624.6 | 37,683.2 | 26,902.5 | 28,878 | 0 | 191,996 | 15,999 | 60.58 |
| 2304-hot-sync-1 | 1,977,614.3 | 2,076,180.5 | 1,975,517.2 | 28,878 | 0 | 168,164 | 13,985 | 71.13 |
| 2304-hot-async-1 | 212,860.9 | 230,162.4 | 215,744.5 | 28,875 | 3 | 191,982 | 15,998 | 61.91 |
| 2304-hot-async-2 | 321,912.8 | 338,165.8 | 323,485.7 | 28,875 | 3 | 191,262 | 15,940 | 62.63 |
| 2304-hot-sync-2 | 1,698,693.1 | 1,845,493.8 | 1,700,790.3 | 28,878 | 0 | 172,306 | 14,191 | 70.20 |

| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 36,263 | 435,156 | 349,302 | 477 | 54 | 510,293 | 7.92 | 1.37 |
| 2304-uniform-async-1 | 36,182 | 434,184 | 348,330 | 342 | 53 | 509,240 | 7.90 | 0.21 |
| 2304-uniform-async-2 | 36,139 | 433,668 | 347,814 | 345 | 53 | 508,681 | 7.89 | 0.44 |
| 2304-uniform-sync-2 | 36,278 | 435,336 | 349,482 | 480 | 54 | 510,488 | 7.92 | 0.46 |
| 2304-hot-sync-1 | 47,999 | 575,988 | 490,134 | 156 | 71 | 662,861 | 10.28 | 1,728.63 |
| 2304-hot-async-1 | 44,947 | 539,154 | 453,309 | 15 | 66 | 622,972 | 9.66 | 1.65 |
| 2304-hot-async-2 | 43,328 | 519,672 | 433,827 | 15 | 64 | 601,871 | 9.34 | 44.68 |
| 2304-hot-sync-2 | 48,046 | 576,552 | 490,695 | 162 | 71 | 663,469 | 10.29 | 1,529.72 |

| Case | Source reads | Data writes | GETs admitted | GETs ready | Inline GETs | Extra slices | Early | Limit hits |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-async-1 | 144,728 | 116,110 | 102,700 | 96,753 | 133 | 0 | 0 | 0 |
| 2304-uniform-async-2 | 144,556 | 115,938 | 97,470 | 92,124 | 127 | 0 | 0 | 0 |
| 2304-hot-async-1 | 179,718 | 151,103 | 125,899 | 119,114 | 54 | 233 | 44 | 3 |
| 2304-hot-async-2 | 173,224 | 144,609 | 126,315 | 118,631 | 29 | 228 | 40 | 3 |

## Cleaning through live records

The [fourth comparison](results/docker-flow-lead.jsonl) used the same 32 MiB device size, 84.4% live fill, 94% trigger, client mix and run order. All 1,536,000 scheduled operations completed across the eight runs. None were refused. The two hot asynchronous runs took 435 and 416 extra slices, all before running out of space. The sampled minimum free page counts were 66 and 72, compared with the admission reserve of 15. Hot GET P99 fell from 1.67 and 1.47 seconds in the controls to 27.5 and 262 ms. The asynchronous owner drained both hot runs in under 0.5 ms after arrivals stopped.

The two uniform asynchronous runs took zero extra slices. Their GET P99s were 4.3 and 302 ms. The second was slower than its 31.4 ms control. The timing spread persists even when this particular scheduling rule does no extra work. None of these short local runs establishes a safe production fill level, an end-to-end remote latency bound or flash endurance.

The current owner compares the number of source data pages retired with the number it wrote. Releasing unused wrap padding does not help the data budget. When a pass frees no data and the next eligible SET would leave fewer than 192 pages outside the reserves, it can perform up to four additional slices before handing the writer its turn. The threshold is capped at 1/32 of the data span. Early work stops on the first slice that frees data. A SET that cannot fit still has the 16-extra-slice limit above. The new INFO field `ring_early_limit` identifies the four-slice bound. The [reactor tests](../tests/reactor.cpp) force both an early exit on an obsolete record and the full four extra passes through an entirely live arc.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 100,139.0 | 123,207.7 | 101,318.7 | 28,878 | 0 | 190,515 | 15,880 | 61.66 |
| 2304-uniform-async-1 | 4,309.0 | 13,975.6 | 6,897.7 | 28,878 | 0 | 191,999 | 16,000 | 58.00 |
| 2304-uniform-async-2 | 301,989.9 | 327,680.0 | 306,708.5 | 28,878 | 0 | 191,998 | 16,000 | 58.77 |
| 2304-uniform-sync-2 | 31,424.5 | 43,581.4 | 31,948.8 | 28,878 | 0 | 191,875 | 15,988 | 61.24 |
| 2304-hot-sync-1 | 1,667,235.8 | 1,845,493.8 | 1,667,235.8 | 28,878 | 0 | 173,169 | 14,360 | 69.48 |
| 2304-hot-async-1 | 27,525.1 | 46,137.3 | 30,769.2 | 28,878 | 0 | 191,996 | 15,999 | 61.91 |
| 2304-hot-async-2 | 262,406.1 | 283,639.8 | 265,814.0 | 28,878 | 0 | 191,998 | 16,000 | 62.27 |
| 2304-hot-sync-2 | 1,472,200.7 | 1,660,944.4 | 1,474,297.9 | 28,878 | 0 | 175,090 | 14,540 | 68.55 |

| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 36,190 | 434,280 | 348,426 | 483 | 53 | 509,344 | 7.90 | 91.01 |
| 2304-uniform-async-1 | 36,159 | 433,908 | 348,054 | 321 | 53 | 508,941 | 7.89 | 0.10 |
| 2304-uniform-async-2 | 36,095 | 433,140 | 347,286 | 348 | 53 | 508,109 | 7.88 | 0.20 |
| 2304-uniform-sync-2 | 36,195 | 434,340 | 348,483 | 483 | 53 | 509,406 | 7.90 | 9.03 |
| 2304-hot-sync-1 | 48,051 | 576,612 | 490,758 | 147 | 71 | 663,537 | 10.29 | 1,370.02 |
| 2304-hot-async-1 | 45,465 | 545,331 | 459,474 | 66 | 67 | 629,667 | 9.77 | 0.46 |
| 2304-hot-async-2 | 43,355 | 519,948 | 434,094 | 72 | 64 | 602,177 | 9.34 | 0.09 |
| 2304-hot-sync-2 | 47,955 | 575,460 | 489,606 | 147 | 71 | 662,289 | 10.27 | 1,204.58 |

| Case | Source reads | Data writes | GETs admitted | GETs ready | Inline GETs | Extra slices | Early | Limit hits |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-async-1 | 144,636 | 116,018 | 97,617 | 92,245 | 101 | 0 | 0 | 0 |
| 2304-uniform-async-2 | 144,380 | 115,762 | 99,406 | 93,475 | 107 | 0 | 0 | 0 |
| 2304-hot-async-1 | 181,777 | 153,158 | 126,977 | 120,799 | 37 | 435 | 435 | 0 |
| 2304-hot-async-2 | 173,316 | 144,698 | 125,746 | 118,395 | 42 | 416 | 416 | 0 |

## Recovery

The [reactor tests](../tests/reactor.cpp) hold source reads, complete them out of order, force collisions and expiry, exercise cache-only windows, and queue a disconnected writer followed by a dependent GET. Faults cover corrupt, short and failed source reads plus all fourteen submission and completion boundaries of four data writes, two flushes and one descriptor. The [crash simulator](../tests/crash.cpp) interrupted reads, relocation and an atomic MSET across 32 starting positions. It checked 8,990 cuts, including 3,550 after acknowledgment. Every acknowledged version and both untouched witnesses survived. Two more sweeps exercised extra slices when the SET could still fit and when it had to wait for space. Across 1,120 such interruptions, all 260 cuts after acknowledgment recovered the new value. The synchronous sweep still covers 4,010 cuts. These are simulated interruptions.

The [versioned SPDK drill](results/docker-flow-recovery.txt) recorded 19,200 acknowledged writes and 1,735 asynchronous cleaner commits on one, two and four owners. After killing each server, export left source write and unmap counters unchanged. [The independent ledger](../tests/spdk_export.py) verified the latest version of all 6,400 keys on native restart, file restore and corrected file reopen. It rejected a deliberately stale valid value at each width. Seastar reopened the single-owner device, performed 1,023 asynchronous reclamation commits during verification of 2,304 keys and wrote a marker read back by native. The container used the timer fallback. This tests interoperability. Physical power loss, real NAND wear and a separate failure domain remain open.

## Reproduction

Run `bash /src/ci/stall.sh flow` and `bash /src/ci/stall.sh flow-recovery` in the [isolated fixture](ring.md#reproduce) with a fresh output directory. Generate the tables with `python3 -B ci/fill_report.py --ring flow OUTPUT`. The [accounting test](../tests/fill_results.py) rechecks the stored tables, generations, queue and storage errors, read and write counts, page geometry and restart totals.
