# What cleanup costs after traffic ends

The [initial pacing comparison](reclaim-pacing.md) measured writes through process termination soon after the load driver exited. A paced owner can still have a long pass ahead of it. Here the same client workload runs to completion and then the server stays up until automatic cleaning and expiry settle. Only then do we kill the database and storage target and check the recovered values.

[At one million keys](idle-drain.md#one-million-keys), the comparison now includes a third policy which drains after 100 ms of inactivity on each owner.

## What counts as settled

The [runner](../ci/live_churn_trial.py) restores identical copies of four controller images for each arm within a series. A uses the original schedule, P adds `--pace-reclaim`. The native server uses one owner per controller with a 75% trigger, durable replies and no value cache. The client schedules 2,550 GETs and 450 SETs per second over twenty persistent mutual TLS connections. Each record has an eight-byte ID and an 8 KiB value. Some SETs expire after 100 ms. The client, database and file-backed SPDK NVMe/TCP target share one Linux VM.

1. Before preflight, record each owner's committed generation and occupancy. The restored images have three pages per record and zero writes since opening.
2. After the driver exits, sample the owners with INFO. Then read controller counters by management RPC. Neither sample is simultaneous with the final reply. A controller can be ahead of its owner while writes are in flight.
3. Wait past the final possible expiry. Require the projected surviving key count. Check that every owner reports no queued cleanup pass, active pass, publication or forwarded work in flight. A timer wait between slices still counts as pending.
4. Sample again at least 250 ms later. If any tracked field changed, resume polling. Report the first observation of the stable pair. These times include sampling delays and are upper bounds on when the observed state was reached. The wait limit is 30 minutes at one million keys and ten minutes for smaller loads. The original 10 ms page-pacing timer alone can take over ten minutes for 62,500 four-extent steps. For an untraced comparison that includes [draining after writes stop](reclaim-pacing.md#draining-after-writes-stop), use `--compare-cleaning APDDPA --settle-cleaning --reopen-pct 95`. D uses 100 ms of write inactivity.
5. Kill the server and read each controller's final counters. Kill the target, reopen at the 95% trigger and verify every value or expected absence. Require zero recovery writes.

The [accounting check](../ci/settle_cleaning.py) requires exact agreement between each controller's final byte count and the owner's published pages times 4,096. Every generation writes one descriptor. The other written pages advance the data cursor. The [server counters](server.md) exclude wrap padding from occupied data pages.

```text
final data pages = initial data pages + written pages − new generations − retired pages
written pages    = new data pages + relocated pages + new generations
```

Each SET adds three pages. Tombstones add at most one page per expiring SET. Each relocated live value occupies three pages. A physical wrap can skip up to two pages. The checker reconciles each owner's wrap count with the distance its cursor traveled.

All write ratios use incoming SET key and value bytes as the denominator. The first ratio uses published pages at the first INFO after the driver exits. The final ratio uses controller bytes after cleanup. These measurements include expiry, metadata and relocation. They do not measure physical NAND wear. A quiet owner can still have stale records below the trigger.

## Three seconds at 16,000 keys

| Run | GET p99, ms | First ratio | Final ratio | Later cleanup commits | First stable sample, s |
|---|---:|---:|---:|---:|---:|
| 1 P | 2.017 | 5.853× | 14.050× | 1,851 | 8.248 |
| 2 A | 3.228 | 11.849× | 17.305× | 1,219 | 0.863 |

In the [pilot](results/reclaim-reads/quiet-pilot), the apparent write reduction changed from 50.6% at the first sample to 18.8% after cleanup. With pacing, 58.3% of all bytes were published after the first sample. Even after the later target RPC, the controller received another 89,698,304 bytes. Both restarts matched 15,913 surviving values and 87 expiries.

## One minute at 16,000 keys

The [four runs](results/reclaim-reads/quiet-turnover) each issued 153,000 GETs and 27,000 durable SETs. Every ID changed and a further 11,000 writes revisited earlier IDs. Even the least busy owner received 1.19 times its entire ring in new SET data alone. Every restart verified 15,001 live values and 999 expected expiries. There were no storage refusals.

| Run | GET p99, ms | GET p99.9, ms | SET p99, ms | GETs ≥250 µs | First ratio | Final ratio | First stable sample, s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 A | 5.267 | 100.270 | 14.664 | 112,143 | 12.908× | 12.938× | 0.204 |
| 2 P | 5.046 | 75.497 | 12.599 | 87,423 | 6.808× | 7.028× | 5.624 |
| 3 P | 4.768 | 176.685 | 13.500 | 88,336 | 6.806× | 7.038× | 5.670 |
| 4 A | 12.517 | 187.171 | 24.445 | 113,807 | 13.348× | 13.380× | 0.199 |

Including cleanup, pacing reduced controller writes by 45.7% in the first pair and 47.4% in the second. It reduced relocation by more than half in both. The paced runs published about 3% of their bytes after the first sample. The original schedule published under 0.3% then. Neither paced run needed a pressure start.

| Run | New pages including expiry | Relocated pages | Descriptors | Later cleanup commits | Non-live pages at rest | Wraps per owner |
|---|---:|---:|---:|---:|---:|---|
| 1 A | 82,686 | 538,647 | 78,014 | 143 | 4,516 | 11, 8, 10, 10 |
| 2 P | 82,686 | 241,734 | 55,465 | 1,226 | 4,503 | 5, 5, 5, 5 |
| 3 P | 82,689 | 242,262 | 55,486 | 1,287 | 4,512 | 5, 5, 5, 5 |
| 4 A | 82,680 | 560,772 | 79,748 | 149 | 4,511 | 11, 8, 11, 10 |

The automatic cleaner stops below its threshold. Non-live pages are the final occupied data pages minus three pages per surviving value. They include superseded records and tombstones. The four final occupancies differ by at most 13 pages. A forced pass that rewrites all live data would be a separate experiment.

### Latency after a full log of foreground writes

Physical wrap alone is weak evidence of churn because the log starts nearly three quarters full and the cleaner copies live data. The [report](../ci/reclaim_reads_report.py) reconstructs the scheduled write IDs in each one-second window and assigns them to owners. At each boundary, subtract the entire client backlog from the smallest owner SET count. That lower bound on acknowledged SETs must cover the 16,514-page ring with three pages per SET. Exclude the crossing window and all earlier ones.

By second 51 the four owners had 5,742, 5,606, 5,757 and 5,845 scheduled writes. With at most four unfinished requests, every owner had acknowledged at least 5,602 SETs, more than the required 5,505. The final nine seconds included 22,950 GETs per run.

| Run | GETs ≥250 µs in seconds 52–60 | Worst one-second GET p99, ms |
|---|---:|---:|
| 1 A | 17,112 | 15.188 |
| 2 P | 13,187 | 99.877 |
| 3 P | 12,879 | 3.801 |
| 4 A | 17,251 | 35.258 |

Pacing reduced the number of late reads in both pairs. The worst one-second p99 rose in the first pair and fell in the second. All 240 windows across the full four minutes missed 250 µs. Keep pacing optional while measuring longer runs and high-fill behavior on physical drives.

## One minute at 200,000 keys

This [separate pair](results/reclaim-reads/quiet-minute) repeated the earlier large workload with the post-traffic checks. Every SET addressed a different ID. Each run changed 27,000 of 200,000 records, far short of a full turnover. All four owners wrapped once, including copies and the initial load position. Each restart verified 198,311 live values and 1,689 expiries. Neither run refused a write.

| Run | GET p99, s | GET p99.9, s | GET round trip p99, ms | SET p99, s | Pending at 60 s | Drain beyond 60 s | Effective ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 P | 8.875 | 9.395 | 29.819 | 8.892 | 1 | 0.039 ms | 3,000 |
| 2 A | 17.918 | 19.227 | 43.057 | 17.918 | 43,297 | 19,319.938 ms | 2,269 |

Effective throughput includes the time to finish outstanding client replies. It excludes the separate wait for automatic cleanup. The paced run had 26,293 commands outstanding at second 40 but had almost caught up by the end. Its GET p99 was far worse than the [earlier paced trials](reclaim-pacing.md#one-minute-at-200000-keys), which reached 5.04 and 8.90 milliseconds. In both new trials over 99.99% of cumulative GET dispatch delay was spent waiting for a predecessor on the same connection. The round trip itself also exceeded the budget. The stream shows how delays spread through the queue. It cannot identify the original cause of the stalls.

| Run | First ratio | Final ratio | Later cleanup commits | Bytes published later | Non-live pages at rest | First stable sample, s |
|---|---:|---:|---:|---:|---:|---:|
| 1 P | 5.092× | 13.852× | 41,482 | 1,939,443,712 | 8,575 | 172.383 |
| 2 A | 5.422× | 14.175× | 41,349 | 1,937,838,080 | 8,579 | 65.377 |

Both runs published more than 60% of their bytes after the first INFO. The reduction from pacing was 6.1% at the first sample and 2.3% at rest. Each trial started a new server and target from copies of the same four controller images. The first samples also occur after very different amounts of client drain time. Do not apply these percentages to older trials or extrapolate them to long-term wear. Other work on the host, including a local build during the first cleanup wait, may have affected elapsed times.

## Decision

Keep page pacing experimental. In the smaller workload with repeated overwrites, much of the reduction survived the wait for cleanup. The larger run had little final difference in bytes, much slower reads and a long wait after traffic. Neither series establishes repeatable low latency. The [explicit pass comparison](quiet-pass.md) measures the cost of clearing what remains below the automatic trigger. Repeat with dedicated resources and timing on both sides of the storage path before choosing a default.

## Reproduce

Follow the [build and container instructions](reclaim-pacing.md#reproduce). Use an empty output directory with room for both the original and the working copy of the largest fixture, about 7 GB of temporary space inside the container. Run the following in the container build directory in place of the earlier timed commands.

```sh
python3 -B /src/ci/live_churn_trial.py /out/quiet-pilot --count 16000 --seconds 3 \
    --compare-cleaning PA --reopen-pct 95 --settle-cleaning
python3 -B /src/ci/live_churn_trial.py /out/quiet-turnover --count 16000 --seconds 60 \
    --compare-cleaning APPA --reopen-pct 95 --settle-cleaning
python3 -B /src/ci/live_churn_trial.py /out/quiet-minute --count 200000 --seconds 60 \
    --compare-cleaning PA --reopen-pct 95 --settle-cleaning
```

Verify the retained results from the repository root. Replace the three paths with your output directories to check a new series.

```sh
python3 -B ci/reclaim_reads_report.py docs/results/reclaim-reads/quiet-pilot PA --settled
python3 -B ci/reclaim_reads_report.py docs/results/reclaim-reads/quiet-turnover APPA --settled
python3 -B ci/reclaim_reads_report.py docs/results/reclaim-reads/quiet-minute PA --settled
python3 -B tests/reclaim_reads.py
python3 -B tests/live_versions.py
```

The checker requires an explicit `--settled` when the receipts contain post-traffic samples. It rejects mixed comparisons. The [tests](../tests/reclaim_reads.py) vary owner counters, timer waits, recovery writes and the client backlog at the turnover boundary. Use the [capacity planner](live-churn.md#can-the-schedule-turn-over-every-log) to size the next workload.
