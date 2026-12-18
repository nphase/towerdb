# Combining adjacent relocation writes

**A larger write cut command count by 70% in four untraced runs. GET P99 improved in three of four comparisons.** Uniform P99 fell below a millisecond twice. Hot P99 was about 6 ms both times. All eight runs accepted every write and missed the 250 µs target. Keep this option experimental. The spread between the controls is large, and both hot runs with combined writes moved more pages.

A separate [read option](reclaim-reads.md) combines adjacent misses on the source side of the same relocation.

## What changes

The [earlier traces](reclaim-traces.md) found that relocation writes accounted for about half of the time late GETs queued during cleaning. The [asynchronous cleaner](async-reclaim.md) can relocate four extents per publication. It issued up to four serial writes before the first flush. For a live prefix of four maximum-sized records that meant four round trips for 48 KiB of adjacent data.

Add `--coalesce-reclaim` to a durable SPDK server using `--reactor --ring --overlap-reads --read-depth 8 --async-writes --async-reclaim`. It is off by default. The native and Seastar owners share the [publication code](../src/io.hpp).

* The [engine](../src/engine.cpp) still stages individual extents. A GET can see a relocated value in memory before publication. A queued mutation still waits for retirement.
* The [SPDK backend](../src/nvme.cpp) copies adjacent bytes directly into one 48 KiB DMA buffer per owner, up from 12 KiB. It issues one write per contiguous run, with a second submission if the destination crosses the end of the circular range. The bounds check uses the owner's own slice. Offsets zero and one are reserved for descriptors.
* A slice containing only obsolete data issues zero relocation writes. Every publication still flushes data, writes the alternate descriptor and flushes again before reusing the old prefix. A failed operation fences the owner. Foreground submissions, disk format and file restore flags are unchanged.
* In INFO, compare `ring_async_extents` (logical extents staged) with `ring_async_writes` (data writes in completed cleaner publications) after the owner drains. The latter counts TowerDB calls to SPDK. A lower layer can split transfers. The page counters measure how much data the engine wrote. They cannot establish NAND write amplification.

## Untraced comparison

The [eight runs](results/docker-fuse.jsonl) used separate 32 MiB RAM-backed SPDK NVMe/TCP targets on Linux ARM64 in Docker. The owner, target and client shared one VM. Each owner preloaded 2,304 records, a physical live fill of 84.4%, and started cleaning at 94%. Sixteen authenticated connections scheduled 16,000 operations/s over twelve seconds with 256-byte binary keys and 8 KiB values. Each run had 163,122 GETs and 28,878 SETs. Hot traffic directed 90% of operations to 128 keys. Each pair matches the same distribution and repetition number. The second pair reverses order.

`split` submits each relocation separately. `join` enables `--coalesce-reclaim`. Latencies are in µs from scheduled arrival through verification. Good operations/s includes drain time. CPU per attempt and engine write amplification (WA) include preload. At the end of each run the harness killed the server and checked every value after restart. Each key has a fixed payload in the timing test, so the [version check](#recovery) uses a separate workload.

In the four combined runs, 556,077 logical extents took 167,411 data submissions. CPU time per attempt fell in all four comparisons. More efficient submission did little to reduce bytes written. Hot WA reached 10.20–10.21× compared with 9.86–9.97× in the controls. The second hot control had a better P99 than its combined run, 5.37 versus 6.16 ms, and a worse P99.9, 33.16 versus 19.20 ms. The first hot control took an extra 293 ms to drain.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-split-1 | 66,584.6 | 85,065.7 | 70,385.7 | 28,878 | 0 | 191,999 | 16,000 | 57.38 |
| 2304-uniform-join-1 | 832.5 | 4,964.4 | 1,511.4 | 28,878 | 0 | 191,997 | 16,000 | 52.39 |
| 2304-uniform-join-2 | 773.1 | 1,728.5 | 1,464.3 | 28,878 | 0 | 191,997 | 16,000 | 52.55 |
| 2304-uniform-split-2 | 2,785.3 | 12,779.5 | 4,964.4 | 28,878 | 0 | 191,998 | 16,000 | 56.87 |
| 2304-hot-split-1 | 362,807.3 | 384,827.4 | 364,904.4 | 28,878 | 0 | 187,026 | 15,618 | 62.94 |
| 2304-hot-join-1 | 6,004.7 | 16,465.9 | 8,568.8 | 28,878 | 0 | 192,000 | 16,000 | 55.79 |
| 2304-hot-join-2 | 6,160.4 | 19,202.0 | 8,962.0 | 28,878 | 0 | 191,999 | 16,000 | 55.84 |
| 2304-hot-split-2 | 5,365.8 | 33,161.2 | 9,191.4 | 28,878 | 0 | 191,998 | 16,000 | 61.24 |

| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-split-1 | 36,095 | 433,140 | 347,286 | 348 | 53 | 508,109 | 7.88 | 0.14 |
| 2304-uniform-join-1 | 36,216 | 434,592 | 348,738 | 438 | 54 | 509,682 | 7.91 | 0.25 |
| 2304-uniform-join-2 | 36,203 | 434,436 | 348,582 | 399 | 53 | 509,513 | 7.90 | 0.15 |
| 2304-uniform-split-2 | 36,168 | 434,016 | 348,162 | 336 | 53 | 509,058 | 7.90 | 0.19 |
| 2304-hot-split-1 | 45,923 | 550,947 | 465,093 | 63 | 68 | 635,744 | 9.86 | 293.47 |
| 2304-hot-join-1 | 47,642 | 571,704 | 485,850 | 99 | 70 | 658,220 | 10.21 | 0.00 |
| 2304-hot-join-2 | 47,577 | 570,915 | 485,061 | 99 | 70 | 657,366 | 10.20 | 0.04 |
| 2304-hot-split-2 | 46,482 | 557,622 | 471,768 | 69 | 69 | 642,978 | 9.97 | 0.04 |

| Case | Source reads | Extents | Data commands | GETs admitted | GETs ready | Inline GETs | Extra slices | Early | Limit hits |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-split-1 | 144,380 | 115,762 | 115,762 | 96,124 | 90,648 | 127 | 0 | 0 | 0 |
| 2304-uniform-join-1 | 144,864 | 116,246 | 36,191 | 64,990 | 58,342 | 60 | 0 | 0 | 0 |
| 2304-uniform-join-2 | 144,812 | 116,194 | 36,178 | 65,431 | 59,059 | 75 | 0 | 0 | 0 |
| 2304-uniform-split-2 | 144,672 | 116,054 | 116,054 | 94,318 | 89,184 | 118 | 0 | 0 | 0 |
| 2304-hot-split-1 | 183,649 | 155,031 | 155,031 | 124,013 | 117,510 | 38 | 424 | 424 | 0 |
| 2304-hot-join-1 | 190,568 | 161,950 | 47,556 | 85,539 | 77,032 | 21 | 215 | 215 | 0 |
| 2304-hot-join-2 | 190,305 | 161,687 | 47,486 | 85,568 | 77,032 | 24 | 208 | 208 | 0 |
| 2304-hot-split-2 | 185,874 | 157,256 | 157,256 | 123,498 | 117,288 | 40 | 371 | 371 | 0 |

## Wall-clock comparison

A [second eight runs](results/docker-pair.jsonl) added [request and cleaner wall timestamps](reclaim-traces.md#measurement-boundaries) without reading the CPU clock. The harness joined all 1,536,000 requests to server records. All writes succeeded. Shutdown was orderly to dump the traces. All 18,432 checks on restart passed.

Each arm had 652,488 GETs. The separate submissions produced 203,034 GETs at or above 250 µs (31.1%). The combined submissions produced 61,213 (9.4%). The time owners spent in the data interval fell from 16.24 to 6.66 seconds summed over four runs. For late GETs, total queue time fell from 92.54 to 23.24 request-seconds. Of that, the overlap with relocation writes fell from 36.03 to 4.87 request-seconds. A request-second counts two clients waiting together for half a second as one second of waiting.

Source reads now account for 3.98 request-seconds and staging for 2.38. The two flushes and descriptor account for a further 4.84. Foreground SETs overlap 5.77. Multiple intervals matter at this point. The traced hot results were faster than the untraced results, so use the traces to locate waits and keep the untraced comparison for decisions about defaults.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-split-1 | 240,910.3 | 271,056.9 | 243,269.6 | 28,878 | 0 | 191,997 | 16,000 | 57.90 |
| 2304-uniform-join-1 | 821.2 | 5,840.9 | 1,583.1 | 28,878 | 0 | 191,997 | 16,000 | 52.34 |
| 2304-uniform-join-2 | 1,108.0 | 9,207.8 | 1,859.6 | 28,878 | 0 | 191,996 | 16,000 | 53.01 |
| 2304-uniform-split-2 | 2,033.7 | 4,087.8 | 3,641.3 | 28,878 | 0 | 191,999 | 16,000 | 57.28 |
| 2304-hot-split-1 | 149,946.4 | 167,510.0 | 152,043.5 | 28,878 | 0 | 191,998 | 16,000 | 61.71 |
| 2304-hot-join-1 | 1,200.1 | 14,090.2 | 2,031.6 | 28,878 | 0 | 191,997 | 16,000 | 55.94 |
| 2304-hot-join-2 | 1,298.4 | 9,420.8 | 2,285.6 | 28,878 | 0 | 191,999 | 16,000 | 56.10 |
| 2304-hot-split-2 | 31,719.4 | 44,302.3 | 34,603.0 | 28,878 | 0 | 191,997 | 16,000 | 61.71 |

| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-split-1 | 36,164 | 433,968 | 348,114 | 354 | 53 | 509,006 | 7.90 | 0.27 |
| 2304-uniform-join-1 | 36,192 | 434,304 | 348,450 | 429 | 53 | 509,370 | 7.90 | 0.14 |
| 2304-uniform-join-2 | 36,205 | 434,460 | 348,603 | 429 | 53 | 509,536 | 7.90 | 0.16 |
| 2304-uniform-split-2 | 36,116 | 433,392 | 347,532 | 354 | 53 | 508,376 | 7.89 | 0.04 |
| 2304-hot-split-1 | 45,226 | 542,496 | 456,642 | 60 | 67 | 626,596 | 9.72 | 0.15 |
| 2304-hot-join-1 | 47,629 | 571,548 | 485,694 | 84 | 70 | 658,051 | 10.21 | 0.08 |
| 2304-hot-join-2 | 47,644 | 571,728 | 485,874 | 111 | 70 | 658,246 | 10.21 | 0.03 |
| 2304-hot-split-2 | 45,381 | 544,362 | 458,508 | 63 | 67 | 628,617 | 9.75 | 0.09 |

| Case | Source reads | Extents | Data commands | GETs admitted | GETs ready | Inline GETs | Extra slices | Early | Limit hits |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-split-1 | 144,656 | 116,038 | 116,038 | 96,828 | 91,309 | 117 | 0 | 0 | 0 |
| 2304-uniform-join-1 | 144,768 | 116,150 | 36,175 | 65,027 | 58,465 | 76 | 0 | 0 | 0 |
| 2304-uniform-join-2 | 144,820 | 116,201 | 36,180 | 66,383 | 59,757 | 67 | 0 | 0 | 0 |
| 2304-uniform-split-2 | 144,464 | 115,844 | 115,844 | 96,430 | 91,130 | 111 | 0 | 0 | 0 |
| 2304-hot-split-1 | 180,832 | 152,214 | 152,214 | 125,898 | 119,419 | 42 | 407 | 407 | 0 |
| 2304-hot-join-1 | 190,516 | 161,898 | 47,555 | 86,356 | 77,446 | 25 | 236 | 236 | 0 |
| 2304-hot-join-2 | 190,576 | 161,958 | 47,556 | 86,697 | 77,794 | 28 | 191 | 191 | 0 |
| 2304-hot-split-2 | 181,454 | 152,836 | 152,836 | 126,147 | 119,821 | 46 | 437 | 437 | 0 |

| Case | Late GETs | Prior reply | Other dispatch | To admission | Queue | Prepare | Read | Encode | Output | Return |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-split-1 | 47,639 | 31,581 | 90 | 18 | 15,891 | 0 | 17 | 0 | 3 | 39 |
| uniform-join-1 | 12,332 | 1,204 | 52 | 18 | 11,024 | 0 | 12 | 0 | 1 | 21 |
| uniform-join-2 | 14,507 | 1,895 | 105 | 45 | 12,384 | 0 | 23 | 0 | 10 | 45 |
| uniform-split-2 | 28,440 | 9,578 | 77 | 13 | 18,712 | 0 | 27 | 0 | 6 | 27 |
| hot-split-1 | 68,009 | 51,851 | 147 | 12 | 15,946 | 0 | 23 | 0 | 9 | 21 |
| hot-join-1 | 17,254 | 2,378 | 98 | 29 | 14,674 | 0 | 28 | 1 | 3 | 43 |
| hot-join-2 | 17,120 | 2,599 | 68 | 18 | 14,370 | 0 | 25 | 0 | 4 | 36 |
| hot-split-2 | 58,946 | 40,799 | 157 | 11 | 17,950 | 1 | 18 | 0 | 3 | 7 |

| Case | Late queue ms | Cleaner ms | Foreground SET ms | Other ms | Worst GET ms | Earlier replies | First command | Largest interval |
|---|---:|---:|---:|---:|---:|---:|---|---|
| uniform-split-1 | 22,184.4 | 15,950.2 | 5,085.0 | 1,149.3 | 288.4 | 314 | SET | queue |
| uniform-join-1 | 4,365.5 | 3,061.7 | 1,111.3 | 192.5 | 13.0 | 26 | GET | queue |
| uniform-join-2 | 5,233.3 | 3,566.6 | 1,390.0 | 276.6 | 15.3 | 5 | GET | queue |
| uniform-split-2 | 11,870.0 | 9,077.1 | 2,374.2 | 418.7 | 9.9 | 6 | SET | queue |
| hot-split-1 | 31,719.7 | 24,289.7 | 6,042.6 | 1,387.4 | 178.9 | 1,210 | GET | queue |
| hot-join-1 | 6,896.6 | 4,938.4 | 1,638.8 | 319.4 | 26.7 | 21 | SET | queue |
| hot-join-2 | 6,742.2 | 4,805.3 | 1,626.5 | 310.4 | 20.0 | 16 | GET | queue |
| hot-split-2 | 26,768.8 | 20,549.9 | 5,147.3 | 1,071.6 | 52.2 | 236 | GET | queue |

#### Split relocation commands

| Stage | Calls | Wall ms | Owner CPU ms | At least 250 µs | Max µs | CPU at max µs | Queue overlap ms | Poll gap overlap ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| plan | 162,887 | 83.3 | – | 0 | 65.4 | – | 175.7 | 0.0 |
| source | 162,887 | 5,389.6 | – | 38 | 14,541.3 | – | 12,144.6 | 21.1 |
| drain | 162,887 | 493.7 | – | 6 | 1,102.2 | – | 1,214.6 | 2.3 |
| stage | 162,887 | 3,240.3 | – | 3 | 1,251.9 | – | 6,867.8 | 2.5 |
| data | 536,932 | 16,244.4 | – | 162 | 12,002.4 | – | 36,026.0 | 41.0 |
| flush | 162,887 | 1,974.2 | – | 11 | 1,239.1 | – | 4,371.9 | 2.5 |
| descriptor | 162,887 | 2,165.5 | – | 17 | 3,478.4 | – | 4,803.7 | 6.2 |
| final | 162,887 | 1,924.7 | – | 16 | 685.5 | – | 4,262.5 | 3.4 |

#### Join relocation commands

| Stage | Calls | Wall ms | Owner CPU ms | At least 250 µs | Max µs | CPU at max µs | Queue overlap ms | Poll gap overlap ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| plan | 167,670 | 87.7 | – | 0 | 92.7 | – | 60.4 | 0.0 |
| source | 167,670 | 5,290.2 | – | 4 | 6,651.2 | – | 3,980.0 | 1.4 |
| drain | 167,670 | 272.7 | – | 2 | 290.0 | – | 243.3 | 0.0 |
| stage | 167,670 | 3,451.4 | – | 0 | 176.6 | – | 2,379.1 | 0.0 |
| data | 167,466 | 6,656.2 | – | 15 | 1,419.3 | – | 4,867.0 | 1.0 |
| flush | 167,670 | 2,115.8 | – | 5 | 1,523.0 | – | 1,612.1 | 1.5 |
| descriptor | 167,670 | 2,266.4 | – | 1 | 577.2 | – | 1,673.1 | 0.1 |
| final | 167,670 | 2,054.2 | – | 4 | 727.4 | – | 1,556.9 | 0.4 |

## Recovery

The [reactor tests](../tests/reactor.cpp) force four adjacent live records into one transfer, then position the destination near the highest supported address with zero, one or two pages of padding. Each wrap must issue two six-page writes and reopen with five distinct values. Other tests check cache eviction, GET visibility, a queued writer, all eight submission and completion failures for one combined write and three publication steps, and the zero-write case.

The [crash simulation](../tests/crash.cpp) tries fifteen persisted prefix lengths from zero to 49,152 bytes. It checks an atomic MSET across 32 starting positions and exercises a queued SET near the relocation reserve. All 13,200 circular interruptions and 1,575 pressure interruptions passed. The 5,655 interruptions after acknowledgment recovered the new version. This model permits a torn command and keeps the two flush boundaries intact.

The initial recovery workload overwrote keys in order. The single owner reached the trigger with only obsolete records at the head, so the new assertion requiring data writes failed. A second attempt to start a separate ledger on a populated target correctly failed the empty-target check. The [revised workload](../tests/spdk_export.py) inserts 512 fixed records at the first ledger write and checks each separately. Each subsequent update carries its own version. The harness requires that every owner reduce submissions and move at least its share of the fixed records.

The [completed SPDK drill](results/docker-fuse-recovery.txt) acknowledged 19,200 ledger writes and 1,536 fixed inserts on one, two and four owners. Across those runs, 1,536 extents took 386 data writes. Every owner combined at least two records. No write was refused. After killing each process, the exporter issued zero writes and zero unmaps on the source. All 7,936 keys matched on native restart, on a fresh file restore and again on reopening the repaired file copy. The ledger rejected an intentionally restored old version at all three widths.

The single-owner Seastar runtime reopened the same data, verified 2,816 keys, completed 1,023 cleaner publications and wrote a marker read back by native. The container could not set real-time scheduling for the Seastar timer thread. This is a compatibility check on a RAM target. Physical power loss, replacement-device recovery and flash endurance still need separate tests.

## Reproduce

Use the [isolated Docker fixture](ring.md#reproduce) and fresh output directories. Run each series alone. The summary files omit individual trace rows. The [accounting](../tests/fill_results.py) and [trace checks](../tests/reclaim_results.py) validate the retained results and tables.

```sh
for series in fuse pair; do
    out=$(mktemp -d)
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh "$series"
    if [ "$series" = fuse ]; then
        python3 -B ci/fill_report.py --ring fuse "$out" --save "$out/summary.jsonl"
    else
        python3 -B ci/reclaim_report.py --pair "$out" --save "$out/summary.jsonl"
    fi
done
docker run --rm --network none -v "$PWD:/src:ro" towerdb-seastar bash /src/ci/stall.sh fuse-recovery
python3 -B tests/fill_results.py
python3 -B tests/reclaim_results.py
```
