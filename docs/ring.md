# Circular log reclamation

## What changed

**The circular log accepted every scheduled SET in these eight runs. It missed the 250 µs scheduled GET P99 target in all eight.** Keep the two-bank format as the default while testing shorter maintenance pauses.

The workload used the same 2,304 live keys, 256-byte binary keys, 8 KiB values and 64 MiB RAM-backed SPDK NVMe/TCP namespace in each run. Each record occupies three 4 KiB pages. The live set takes 6,912 of 16,382 physical data pages (42.2%). In the control that also means 84.4% of one 8,191-page bank. The new layout can use space previously set aside for an entire second bank. There is no evidence here of sustained service at 84.4% of *physical* capacity. See the [100 billion key sizing calculation](performance.md#circular-log-sizing-at-100-billion-keys).

| Across both rates | Two banks | Circular log |
|---|---:|---:|
| Scheduled mutations | 231,024 | 231,024 |
| Successful mutations | 115,352 | 231,024 |
| Explicit storage refusals | 115,672 | 0 |
| Queue rejections | 0 | 0 |
| Engine pages written including preload | 2,684,395 | 1,563,204 |
| Engine write amplification | 9.71× | 3.03× |
| Maintenance publications | 305 | 93,501 |
| Recovered values checked | 18,432 | 18,432 |

The new owner processed 374,004 extents and moved 471,879 data pages over 68 wraps. Each group of four extents required a synchronous durable publication. Hot traffic left more unchanged records in the oldest extents. At 16,000/s, moving those records required about 86,460 pages per hot run versus 31,572 per uniform run. This gives us a reason to measure the cost of the maintenance reads and flushes before changing runtimes. The measurements alone cannot assign every delayed GET to storage.

## Disk layout

Start a fresh local experiment with `./build/towerd --file /tmp/new-tower-ring --pages 16384 --keys 8192 --reactor --durability durable --ring`. Use a unique prefix and keep the same settings on reopen. Files and SPDK both support this opt-in format. The normal bank options for shadow reservation, asynchronous checkpointing, deferred mirroring and scanning are incompatible. Foreground asynchronous SPDK writes, reads and probes still work. Old servers cannot open the new layout. No automatic migration or downgrade is provided.

Each owner keeps one index. It uses the same [packed records, CRC32C and locator](storage.md) as the bank format. Local blocks 0 and 1 still alternate as commit pages. The remaining span starts at block 2 and is limited to 2³⁹ − 1 pages. All offsets below are bytes within one commit page. Integers are unsigned and little-endian.

| Offset | Meaning |
|---|---|
| 0 | Eight ASCII bytes `TOWERR02` for a file or single owner, `TOWERRS2` for an NVMe slice |
| 8 | 64-bit generation |
| 16 | Oldest retained data page relative to block 2 |
| 24 | Retained page count including any skipped suffix |
| 32 | Owner device size in pages including both descriptors |
| 40, 48, 56 | Namespace pages, owner count and owner number for slices, zero otherwise |
| 64 | Skipped suffix of zero, one or two pages |
| 72–4091 | Zero padding |
| 4092 | CRC32C of the preceding 4,092 bytes |

The append position is the oldest position plus the retained count modulo the span. Each sealed extent occupies one to three contiguous pages. If the last page or two cannot hold it, the owner charges that unused suffix to the retained count and begins the extent at zero. Replay walks forward in time, validates the packed records and skips the suffix. A valid descriptor in the wrong format or slice prevents opening, even when it is the older alternate. A torn descriptor can fall back to the last valid generation.

### Reclamation and durability

1. Reserve three pages for relocation, two for a possible wrap and one for a deletion. Automatic maintenance starts once data occupies at least 75% of the span less the five relocation and wrap pages. A foreground batch checks capacity before applying a mutation.
2. The owner drains pending reads and publication, then scans at most four sealed extents per turn. It validates records and compares each candidate with the exact indexed address. Overwrites, tombstones and expired versions can be discarded in oldest-first order. An earlier value for a discarded deletion has already left the retained sequence. The surviving subset of an extent fits in at most its original number of pages.
3. All source pages remain protected while the owner appends copies. Only then can it publish the new oldest position. The owner flushes data, writes the alternate descriptor and flushes again. Reuse starts after that second flush returns. A device error fences the owner. Durable client acknowledgment still requires both foreground barriers.
4. Automatic cleaning can stop under the threshold. An explicit `TOWER.CHECKPOINT` requests a traversal of the data present when queued. After one lap through a mostly live log, the owner waits for additional data before automatically starting another. A full live set can still exhaust usable capacity. This layout retains deleted index slots until reuse or reopen, so heavy churn and long probe chains need separate testing.

In single-owner INFO, `checkpoints` counts committed reclamation slices in ring mode. `checkpoint_bank_pages` describes the whole data span and `checkpoint_active_pages` includes the gap. `checkpoint_min_free_pages` samples free space immediately before each slice, while the bank control samples the source at a switch. It is not a continuous low-water measurement. `ring_scanned_extents`, `ring_relocated_pages`, `ring_wraps`, `ring_skipped_pages` and `ring_released_padding` count work since open. `ring_gap_pages` gives the current skipped suffix.

## Recovery tests

The [fault suite](../tests/crash.cpp) exercised all 8,193 allowed value lengths, colliding fingerprints, a full log, atomic batch refusal, expiry, deletes, cache reuse, damaged records and incompatible descriptors. It verified 294 wraps in the size sweep. The interruption sweep varied the retained write prefix at each data transfer, descriptor write and flush around reclamation and a paired update with a delete. All 4,010 simulated interruptions recovered an allowed state. All 1,110 interruptions after acknowledgment preserved the acknowledged version.

The [separate versioned drill](../tests/spdk_export.py) wrote three distinct versions of every key, recorded the acknowledgment ledger, killed the server and exported each stopped SPDK namespace to files. The [retained results](results/docker-ring-recovery.txt) cover 19,200 acknowledged SETs and 1,736 reclamation commits across one, two and four owners. Export read the retained ranges on both sides of the wrap. Device counters recorded zero bytes written or unmapped on the source. All 6,400 latest values matched after native restart, after restore to files and after repairing and reopening the file copy. The ledger rejected an intentionally restored old value with a valid checksum at each width.

The single-owner [Seastar build](runtime.md) also reopened the native log, checked 2,304 latest values and wrote a marker that the native server recovered. It used the timer fallback and lacked real-time scheduling in the unprivileged container. This checks interoperability. It provides no Seastar latency comparison. Process death and simulated interruptions cannot establish physical power-loss safety, flash endurance or recovery in another failure domain.

The [offline tools](../tools/snapshot.py) identify formats during verification and reject mixed sets. `towerctl copy` keeps the source format. A compacted copy can require different space due to packing order. Always use new destinations. Restart restored circular files with `--ring`.

## Measurement method

The [driver](../ci/fill_trial.py) used fresh Linux ARM64 RAM targets in an isolated Docker network. A native SPDK owner ran on CPU 2, target on CPU 1 and sixteen authenticated clients on CPUs 10–11. The owner used read depth eight, a zero-size page cache, asynchronous durable data writes, overlapping reads, work budgets and one SET per publication. The control added asynchronous checkpoint reads and deferred mirrors. The circular log used synchronous reclamation. Each distribution ran in bank, FIFO, FIFO, bank order. Hot directs 90% to 128 keys. Every trial schedules 163,122 reads and 28,878 writes without retrying refusals. Each ends with SIGKILL and a check of all 2,304 values on restart. The timing client reuses payloads. Version evidence comes from the separate drill above.

Latency starts at scheduled arrival and is reported in µs. Good operations/s includes drain. CPU is server time per attempt including preload. Write amplification divides engine bytes written by encoded bytes of successful SETs, including preload. The [accounting test](../tests/fill_results.py) checks both page balances, descriptor generations, padding, wrap counts, operation totals and the retained tables. Neither aggregate amplification nor the short burst rates establish steady-state NAND wear.

## Sustained load

At 16,000/s for twelve seconds the circular owner completed 191,998 or 191,999 requests inside each window. Scheduled GET P99 reached 447–476 µs under uniform access and 21–24 ms with hot keys. The controls refused 35,287 writes and varied substantially in latency.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-bank-1 | 287.2 | 1,503.2 | 494.6 | 20,418 | 8,460 | 183,539 | 15,295 | 55.74 |
| 2304-uniform-fifo-1 | 447.0 | 1,691.6 | 657.4 | 28,878 | 0 | 191,999 | 16,000 | 45.91 |
| 2304-uniform-fifo-2 | 475.6 | 2,576.4 | 703.5 | 28,878 | 0 | 191,999 | 16,000 | 46.01 |
| 2304-uniform-bank-2 | 210,763.8 | 241,172.5 | 7,700.5 | 19,632 | 9,246 | 182,752 | 15,229 | 56.10 |
| 2304-hot-bank-1 | 270.3 | 702.5 | 459.3 | 20,317 | 8,561 | 183,438 | 15,287 | 55.53 |
| 2304-hot-fifo-1 | 20,971.5 | 52,035.6 | 21,135.4 | 28,878 | 0 | 191,999 | 16,000 | 48.22 |
| 2304-hot-fifo-2 | 23,887.9 | 57,344.0 | 24,215.6 | 28,878 | 0 | 191,998 | 16,000 | 47.97 |
| 2304-hot-bank-2 | 150,470.7 | 174,325.8 | 72,613.9 | 19,858 | 9,020 | 180,784 | 15,095 | 56.66 |

| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-bank-1 | 55 | 449,172 | 388,077 | 1 | – | 479,020 | 10.20 | 0.04 |
| 2304-uniform-fifo-1 | 9,403 | 112,836 | 31,572 | 4,092 | 7 | 165,703 | 2.57 | 0.01 |
| 2304-uniform-fifo-2 | 9,403 | 112,836 | 31,572 | 4,095 | 7 | 165,703 | 2.57 | 0.01 |
| 2304-uniform-bank-2 | 53 | 432,792 | 374,055 | 1 | – | 461,852 | 10.18 | 0.04 |
| 2304-hot-bank-1 | 55 | 449,172 | 388,617 | 1 | – | 479,156 | 10.25 | 0.05 |
| 2304-hot-fifo-1 | 13,977 | 167,724 | 86,460 | 4,076 | 10 | 225,165 | 3.49 | 0.05 |
| 2304-hot-fifo-2 | 13,977 | 167,724 | 86,457 | 4,079 | 10 | 225,162 | 3.49 | 0.02 |
| 2304-hot-bank-2 | 54 | 440,982 | 381,444 | 1 | – | 470,146 | 10.26 | 122.15 |

## Burst load

At 32,000/s for six seconds, the circular owner needed another 342–1,290 ms to drain. All four circular runs had worse GET P99 than their paired controls. The controls refused 80,385 writes, about 70% of all offered writes. Neither layout sustained the offered mix at this rate.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-bank-1 | 7,348.2 | 10,862.6 | 9,846.8 | 8,585 | 20,293 | 171,677 | 28,613 | 32.01 |
| 2304-uniform-fifo-1 | 553,648.1 | 598,736.9 | 553,648.1 | 28,878 | 0 | 178,653 | 29,740 | 33.97 |
| 2304-uniform-fifo-2 | 411,566.1 | 494,403.6 | 413,663.2 | 28,878 | 0 | 182,204 | 30,276 | 33.35 |
| 2304-uniform-bank-2 | 6,053.9 | 9,125.9 | 7,503.9 | 8,675 | 20,203 | 171,794 | 28,633 | 31.86 |
| 2304-hot-bank-1 | 5,062.7 | 7,381.0 | 6,332.4 | 9,039 | 19,839 | 172,157 | 28,693 | 31.86 |
| 2304-hot-fifo-1 | 1,323,302.9 | 1,423,966.2 | 1,327,497.2 | 28,878 | 0 | 158,480 | 26,337 | 38.24 |
| 2304-hot-fifo-2 | 1,214,251.0 | 1,329,594.4 | 1,216,348.2 | 28,878 | 0 | 161,746 | 26,664 | 37.72 |
| 2304-hot-bank-2 | 7,446.5 | 13,271.0 | 8,831.0 | 8,828 | 20,050 | 171,945 | 28,658 | 32.37 |

| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-bank-1 | 21 | 170,712 | 150,753 | 1 | – | 194,330 | 8.63 | 1.01 |
| 2304-uniform-fifo-1 | 9,396 | 112,752 | 31,482 | 4,095 | 7 | 165,606 | 2.57 | 455.97 |
| 2304-uniform-fifo-2 | 9,395 | 112,740 | 31,467 | 4,095 | 7 | 165,590 | 2.57 | 341.70 |
| 2304-uniform-bank-2 | 22 | 178,902 | 152,925 | 1 | – | 196,863 | 8.67 | 0.05 |
| 2304-hot-bank-1 | 23 | 187,092 | 160,014 | 1 | – | 205,409 | 8.76 | 0.10 |
| 2304-hot-fifo-1 | 13,974 | 167,688 | 86,424 | 4,076 | 10 | 225,126 | 3.49 | 1,290.16 |
| 2304-hot-fifo-2 | 13,976 | 167,712 | 86,445 | 4,079 | 10 | 225,149 | 3.49 | 1,200.70 |
| 2304-hot-bank-2 | 22 | 178,902 | 153,069 | 1 | – | 197,619 | 8.59 | 0.06 |

## Reproduce

Use the [SPDK fixture prerequisites](fill.md#reproduce) and the [Seastar build](runtime.md) for cross-runtime recovery. Run the containers sequentially with no physical device attached. The [sustained data](results/docker-ring.jsonl) and [burst data](results/docker-peak.jsonl) retain the original server and client counters.

```sh
for series in ring peak; do
    out=$(mktemp -d)
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh "$series"
    python3 -B ci/fill_report.py "$out" --ring "$series" --save "$out/summary.jsonl"
    python3 -B ci/fill_report.py "docs/results/docker-$series.jsonl" --ring "$series"
done
docker run --rm --network none -v "$PWD:/src:ro" towerdb-seastar bash /src/ci/stall.sh ring-recovery
ctest --test-dir build -R '^(crash|snapshot|fill_results)$' --output-on-failure
```
