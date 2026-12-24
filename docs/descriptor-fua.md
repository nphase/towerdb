# Does a persistent descriptor write shorten the tail?

**Keep the default two explicit flushes.** Requesting Force Unit Access (FUA) on the descriptor removed a command from every complete asynchronous publication. Including the [follow-up](#follow-up-with-initiator-counters), the descriptor stage became faster at p99 in all three traced pairs. Client GET p99 improved in two pairs and worsened in two. One control timed out. No minute met the 250 µs target.

## Publication protocol

The [publisher](../src/io.hpp) waits for all data writes and then for the namespace flush. The default path writes the descriptor and completes one more flush. The optional path marks only the single 4 KiB descriptor write with FUA, waits for its successful completion and then acknowledges the group. The [NVMe Write specification](https://www.nvmexpress.org/wp-content/uploads/NVM-Express-1_4c-2021.06.28-Ratified.pdf#page=272) assigns bit 30 of command dword 12 to persistence of the specified write. That flag does not order earlier data writes. This is why the first flush remains mandatory, even for a cleanup with no new data.

- The [server option](server.md#descriptor-force-unit-access) is experimental and defaults off. Normal builds accept it only for asynchronous durable circular publication on direct PCIe. All synchronous paths, including initialization, keep the existing protocol. The disk format and replay rules stay the same.
- The [standard-build test](../ci/fua_transport.py) rejected six launches across native and Seastar, including a four-member TCP set. The controllers reported zero bytes written. A transport being able to carry the bit does not establish that its backend honors it.
- An isolated test build enables a separate flag only on loopback. In the installed SPDK 25.05 source, the NVMe target passes CDW12 to the block device, but the stock Linux AIO file write does not request persistence for this bit. The [test target](../ci/flush_aio.h) checks the bit on the received request and requests [per-write data integrity completion](https://man7.org/linux/man-pages/man2/preadv2.2.html) with `RWF_DSYNC`. It rejects a flagged write outside the two descriptor pages. All other writes and asynchronous file syncs follow the [earlier AIO experiment](flush-target.md). These are virtual devices on shared storage. No physical power interruption was performed.

## Faults and delayed completions

The [error campaign](results/descriptor-fua/faults.jsonl) ran both runtimes, both publication modes and five outcomes on private files. The four successful trials acknowledged the SET and recovered the new value. All 16 fault trials ended the server with no success reply. Reopening through the stock target found the following.

| Injection | Separate final flush | Descriptor with FUA |
|---|---|---|
| First flush submission or completion failure | Old value | Old value |
| Final barrier submission failure | New descriptor was already written | Old descriptor remained |
| Final barrier completion failure | New value | New value |

The completion errors were injected after the actual persistence operation. The final flush submission failure on the control shows a descriptor can survive process termination without a successful durability reply. Applications must treat an unconfirmed update as uncertain.

In a separate [notification test](../ci/fua_pause.py) the isolated target stopped after the kernel returned the last persistence operation and before sending its completion. The SET client waited five seconds and disconnected. A different owner served `INFO` while the writer was still publishing. The [failure snapshots](results/descriptor-fua/pauses.jsonl) identified exactly one outstanding command in each case, a flush in the control and a descriptor in the FUA trial. After resuming the target, the server completed the commit. A cold restart found both 8 KiB values. The new `--nvme-stats` option on [the live driver](../ci/live_churn_trial.py) includes these counts and ages when collecting a failure snapshot.

In the [repeat](results/descriptor-fua/repeat/pauses.jsonl), even the first control flush took 5.016 ms as seen by the initiator. It already counted as slow before the deliberate pause. The checker requires one additional slow completion between the two samples and verifies the final command count.

The [volatile-media model](../tests/crash.cpp) persists only the descriptor on a successful FUA. Power loss discards all volatile bytes before the independent reopen. The FUA trials passed 1,584 MSET and MSETNX traces across all four combinations of writing and reopening index widths, 85 traces with full eight-SET groups and 324 traces with an outstanding GET. These counts include successful completions. The model also passed 252 interruptions during expiry and 1,560 during wide cleaning, including 54 and 1,404 after acknowledgement, respectively.

## Matched minutes

One ARM64 Linux Docker guest ran four native server owners, 20 mutually authenticated TLS sessions, two client workers and one target thread serving four private NVMe/TCP namespaces. Every arm started from a checked copy of the same 16,000-key population. Each owner had 16,516 pages and a 75% cleaning threshold. Each minute scheduled 153,000 GETs and 27,000 durable SETs with 8 KiB payloads. One in 16 write rounds used a 100 ms expiry. Value caching was off. A fresh process reopened the files with the stock target at 95% and checked all keys, including expired keys. The completed runs also received an offline audit of all four owners.

**A** uses a second asynchronous file sync. **P** uses a persistent descriptor. Uppercase rows record client and target timestamps. Lowercase rows disable both recordings. The short [pilot](results/descriptor-fua/pilot) is an independent replay fixture. The first table uses histogram upper bounds from scheduled arrival through reply. Dispatch ends at send. Quantiles can describe different requests. Backlog counts all unfinished commands at 60 seconds. Turnover requires at least 5,505 successful SETs per owner before cutoff.

New generations come from offline replay after subtracting the initial commits. Flushes count real namespace commands. A target can stop between a data barrier and its descriptor, or between an ordinary descriptor and its final flush. The [checker](../ci/fua_report.py) accounts for the last incomplete publication on each owner. The descriptor interval starts when the target submits the descriptor and ends on the last durability completion. The traces cover foreground and background work. Dashes indicate unavailable measurements.

The third table uses exact nearest ranks, so p99 can be slightly below the histogram upper bound. Free SETs preserves each socket's order and each GET's observed local dispatch work and send-to-reply duration. It gives SETs zero service time, then rebuilds each queue in schedule order. The next column also removes the GET dispatch work. The last p99 uses just the original GET round trips. These are sensitivity calculations. Changing actual service time could also change cleaning, batching and storage contention.

| Run | GET p99 ms | Dispatch p99 ms | Reply p99 ms | SETs by cutoff | Backlog | Drain ms | Turnover by cutoff |
|---|---:|---:|---:|---:|---:|---:|---|
| 1-A | 766.509 | 764.412 | 1.905 | 26,999 | 1 | 0.63 | yes |
| 2-P | 1,354.760 | 1,352.663 | 3.908 | 26,999 | 1 | 1.98 | yes |
| 3-p | 845.152 | 843.055 | 5.825 | 26,997 | 7 | 4.85 | yes |
| 4-a | 6,736.052 | 6,727.664 | 26.411 | 24,220 | 18,494 | 5,891.37 | yes |
| 5-a | Failed | — | — | — | — | — | — |
| 6-p | 11,492.393 | 11,492.393 | 25.854 | 24,859 | 14,223 | 3,427.35 | yes |
| 7-P | 6,174.015 | 6,174.015 | 30.573 | 25,500 | 9,964 | 2,723.96 | yes |
| 8-A | 9,831.449 | 9,831.449 | 31.425 | 23,078 | 26,112 | 6,908.68 | yes |

| Run | New generations | Flushes | Forced writes | Descriptor p99 ms | Max ms | Late GETs | Waiting on prior reply at 250 µs |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 82,361 | 164,722 | 0 | 3.475 | 157.757 | 54,725 | 7,629 |
| 2-P | 67,436 | 67,436 | 67,436 | 2.813 | 144.245 | 68,906 | 16,064 |
| 3-p | 55,059 | 55,060 | — | — | — | 111,839 | — |
| 4-a | 39,964 | 79,929 | — | — | — | 128,835 | — |
| 5-a | Failed | — | — | — | — | — | — |
| 6-p | 38,600 | 38,604 | — | — | — | 139,911 | — |
| 7-P | 31,028 | 31,030 | 31,028 | 10.572 | 3,029.945 | 149,732 | 135,931 |
| 8-A | 39,407 | 78,815 | 0 | 22.311 | 538.717 | 139,253 | 112,420 |

| Run | Actual p99 ms | Free SETs p99 ms | Also remove dispatch p99 ms | GET RTT p99 ms | ≥47.186 ms actual | ≥47.186 ms with free SETs | ≥47.186 ms RTT |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 766.337 | 11.594 | 9.624 | 1.903 | 5,277 | 1,007 | 45 |
| 2-P | 1,354.014 | 85.165 | 72.784 | 3.906 | 8,539 | 1,728 | 74 |
| 7-P | 6,173.092 | 2,253.371 | 2,237.201 | 30.563 | 124,710 | 13,495 | 724 |
| 8-A | 9,826.340 | 524.034 | 502.833 | 31.395 | 97,630 | 12,764 | 866 |

| Run | SET groups | Cleanup commits | Relocated pages | Inferred expiry commits | Extra pages at stop | Controller bytes per payload byte |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 24,805 | 55,874 | 586,194 | 1,682 | 1 | 13.91 |
| 2-P | 23,644 | 42,117 | 421,326 | 1,675 | 0 | 10.58 |
| 3-p | 20,419 | 32,954 | 311,745 | 1,682 | 58 | 8.32 |
| 4-a | 15,766 | 22,507 | 195,717 | 1,689 | 20 | 5.90 |
| 6-p | 15,732 | 21,179 | 180,378 | 1,685 | 58 | 5.59 |
| 7-P | 14,108 | 15,234 | 108,063 | 1,684 | 32 | 4.11 |
| 8-A | Inconsistent INFO | — | — | — | — | — |

## What the timings establish

The seven completed minutes acknowledged 189,000 SETs. Every owner met the turnover threshold each time, but 793,201 of 1,071,000 GETs reached 250 µs. The two traced pairs improved descriptor p99 from 3.475 to 2.813 ms and from 22.311 to 10.572 ms. Even the best GET round-trip p99 was roughly 1.9 ms. One forced descriptor took **3.03 seconds**. A shorter protocol did not bound completion time.

Across four recordings, 235,518 of the 236,156 GETs reaching the original 47,185,920 ns histogram boundary were still waiting on a preceding reply at that instant. Giving every SET zero service time reduced that count of long GETs to 28,994. Removing GET dispatch work as well left 28,147. Only 1,709 individual GET round trips reached the same duration. Queueing behind other reads can sustain the tail even after the write component is removed in replay. These timestamps cannot establish the trigger of the [original virtual PCIe incident](remote-ssd.md#what-caused-the-47-ms-tail).

The last table reconciles foreground SET groups and joins, cleanup descriptors, three-page data records, relocation pages, and the remaining expiry generations. Each expiry group in these samples fit in a page plus one descriptor. Extra pages are controller writes after the live snapshot or still in flight at that sample. The ratio divides measured controller bytes by acknowledged SET payload bytes, excluding the initial load. This is host write traffic. Measuring NAND wear still requires the physical endurance test.

## The interrupted control

[Run 5-a](results/descriptor-fua/minute/5-a/failure.txt) stopped after 34 complete one-second windows. A SET on lane 6 to owner 0 finished sending its request but saw no reply for five seconds. The client reported a largest poll gap of 49.37 ms. The [snapshot](results/descriptor-fua/minute/5-a/failure.jsonl) showed owner 0 publishing, zero storage refusals and an empty forwarding inbox. Its command ages were unavailable. The later controlled pause demonstrates a diagnostic method. It cannot identify this timeout's cause.

The driver kept the failed run and continued from untouched copies. The [sealed client journal](results/descriptor-fua/minute/5-a/stream.txt) records 16,051 acknowledged SETs and 15 pending SETs. All 16,000 recovered keys matched the permitted outcomes. All 15 uncertain values matched the attempted update. No timeout counts as a successful performance run or as an additional acknowledgement.

## A page-count discrepancy

Run 8-A's `INFO` reported four fewer pages in the total than in the sum over owners. The old code read the atomics for the total and then read them again while formatting owner detail. The page breakdown for that recording is excluded. The independent controller and cold-replay data remain available. The checker identifies that original raw recording by its digest and rejects a new inconsistency.

The [concurrent sampling test](../ci/fua_sampling.py) used four writers, 4,096 SETs and 900 cleanups per case. Each case verified its last 64 full values after reopening. With the binary used for the timing runs, 196 of 4,100 replies disagreed by up to 12 pages. Reusing each owner's sample in the total and the detail eliminated disagreements across 5,903 further replies in both modes. Individual owners can still be sampled at different times. The minute timings precede this reporting change.

## Follow-up with initiator counters

A [fresh 60-second pair](results/descriptor-fua/pair) used the same corrected binary as the concurrent sampling test and enabled `--nvme-stats` on both sides of the comparison. Both runs passed turnover, page reconciliation and the cold check of all 16,000 keys. These rows are separate from the original eight because the server now records poll gaps. Run numbers restart at one.

| Run | GET p99 ms | Dispatch p99 ms | Reply p99 ms | SETs by cutoff | Backlog | Drain ms | Turnover by cutoff |
|---|---:|---:|---:|---:|---:|---:|---|
| 1-A | 1,247.805 | 1,245.708 | 10.863 | 26,998 | 3 | 3.26 | yes |
| 2-P | 3,128.951 | 3,128.951 | 8.700 | 26,999 | 4 | 3.34 | yes |

| Run | New generations | Flushes | Forced writes | Descriptor p99 ms | Max ms | Late GETs | Waiting on prior reply at 250 µs |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 58,343 | 116,686 | 0 | 7.108 | 318.305 | 105,519 | 40,395 |
| 2-P | 71,538 | 71,538 | 71,538 | 2.742 | 192.443 | 85,523 | 27,282 |

| Run | Actual p99 ms | Free SETs p99 ms | Also remove dispatch p99 ms | GET RTT p99 ms | ≥47.186 ms actual | ≥47.186 ms with free SETs | ≥47.186 ms RTT |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-A | 1,246.794 | 113.980 | 102.065 | 10.849 | 21,377 | 2,816 | 176 |
| 2-P | 3,128.734 | 728.549 | 696.066 | 8.690 | 22,073 | 5,091 | 207 |

| Run | SET groups | Cleanup commits | Relocated pages | Inferred expiry commits | Extra pages at stop | Controller bytes per payload byte |
|---|---:|---:|---:|---:|---:|---:|
| 1-A | 19,935 | 36,722 | 356,928 | 1,686 | 0 | 9.22 |
| 2-P | 23,394 | 46,466 | 473,268 | 1,678 | 0 | 11.62 |

| Run | Command | Completed at INFO | ≥5 ms | ≥5 ms with all polls <250 µs apart | Target commands | Target ≥5 ms | Target ≥47.186 ms |
|---|---|---:|---:|---:|---:|---:|---:|
| 1-A | read | 385,101 | 1,141 | 150 | 385,101 | 838 | 22 |
| 1-A | data | 65,283 | 163 | 18 | 65,283 | 125 | 4 |
| 1-A | descriptor | 58,343 | 145 | 14 | 58,343 | 121 | 5 |
| 1-A | flush | 116,686 | 1,661 | 393 | 116,686 | 1,583 | 34 |
| 2-P | read | 424,105 | 1,460 | 115 | 424,105 | 1,171 | 26 |
| 2-P | data | 75,067 | 241 | 22 | 75,067 | 180 | 2 |
| 2-P | descriptor | 71,538 | 366 | 46 | 71,538 | 339 | 24 |
| 2-P | flush | 71,538 | 667 | 138 | 71,538 | 629 | 50 |

The final table compares the SPDK initiator's live sample against target service from submission to completion, excluding startup reads. The target keeps counting through shutdown. In this pair all 1,267,661 commands reconciled by owner and operation with no extras. Reads include internal probes and cleaning. A slow read command is not necessarily a slow GET.

Of 5,844 commands taking at least 5 ms at the initiator, 896 had every polling interval below 250 µs. The other 4,948 each had at least one longer gap. The target itself recorded 4,986 commands at or above 5 ms, including 167 reaching 47.186 ms. Gaps and long target service can overlap. A gap alone cannot establish which thread caused the delay.

Counting both studies, the descriptor stage improved in all three traced pairs. GET p99 improved in two of four completed pairs. All nine completed minutes missed 250 µs, and all ten runs passed a total of 160,000 restart checks. Across the six complete traces, 278,507 of 279,606 long GETs still awaited a prior reply at 47.186 ms. Giving SETs zero service time in replay left 36,901 long GETs. Only 2,092 individual GET round trips took that long. The next test needs independently scheduled client and storage hosts with simultaneous queue and command timing.

## Reproduce

Recheck the [archive](results/descriptor-fua) from the repository root. Pilot traces include the original compressed target and client clocks. Minute archives contain their digests and summaries, journals, cold counts and the failed trial. The fresh-run driver retains raw minute clocks under its output folder and returns a failure status for any interrupted trial.

```sh
python3 -B ci/fua_report.py --pilot --replay
python3 -B ci/fua_report.py
python3 -B ci/fua_report.py --pair
python3 -B tests/descriptor_fua.py
```

To run the experiments with the [allocator image](allocator.md#reproduce), use a guest with at least 12 CPUs, private temporary files and no external network or hardware devices.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/descriptor_fua.sh
```
