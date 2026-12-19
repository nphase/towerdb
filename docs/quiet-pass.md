# What does a full checkpoint reclaim after automatic cleanup?

[Automatic cleaning](settled-cleaning.md) can leave obsolete records below the trigger. An operator can now request a full traversal of an individual shard on a quiet server. It rewrites every surviving record to recover the remaining space. Keep this option off during normal operation.

## Procedure

The [runner](../ci/live_churn_trial.py) copies the same four sealed namespace images before each trial within a series. A uses automatic cleaning at 75% occupancy. P adds [page pacing](reclaim-pacing.md). The client, native reactors and a file-backed SPDK NVMe/TCP target share one Linux VM. Each owner has one namespace. Durable acknowledgments, mutual TLS, zero value cache, 20 client connections and 3,000 scheduled operations per second are common to all eight runs. Keys are eight-byte IDs ending at 99,999,999,999 and values are 8 KiB. No test holds 100 billion records.

1. Run 85% GET and 15% SET with selected 100 ms expirations. After all replies, wait for the projected live count, no pending work and stable owner counters at least 250 ms apart. Kill TowerDB and the target.
2. Restart both with a 95% threshold to keep automatic cleaning idle and enable [routed checkpoints](server.md#checkpoint-commands). Check every expected value and absence against the independent client journal. Require zero recovery writes. Use the same images for the next step.
3. Issue four pipelined `TOWER.CHECKPOINT routing-key` requests, using one binary routing key per owner. The replies only confirm acceptance. In the interruption test, kill the server after all four owners retire pages. For a full pass, wait until each owner retires exactly its starting occupancy, reports no work pending and stays stable for at least 250 ms. Kill the server, collect controller totals and kill the target.
4. Restart both again with routed checkpoints disabled. Repeat every value and expiry check against the same journal and require zero writes. Compare the committed generations and data occupancy with the earlier scan.

The [accounting](../ci/settle_cleaning.py) uses 4 KiB pages. Each live value occupies three pages. In the full case, the final occupancy must be exactly three times the number of survivors on each owner. Extra pages written must equal the live pages moved plus one descriptor per committed generation. Retired pages include both obsolete records and live records whose copies were written. Freed pages count only the net reduction in occupancy.

## Results

The [interruptions](results/reclaim-reads/lap-cut) followed three seconds of traffic and 87 expected expirations per run. Counts use the recovered generations because the server can advance between sampling and termination. Controller traffic can include an unpublished slice. Every owner advanced at least one generation and retained some stale pages.

The [four turnover runs](results/reclaim-reads/lap-turnover) and [two larger runs](results/reclaim-reads/lap-minute) each scheduled 153,000 GETs and 27,000 SETs over one minute. Latency is measured from scheduled arrival through verified reply, **before** the two restarts and the explicit pass. The [bounds without prior waits](ssd-waits.md) hold all other times fixed. Late GETs took at least 250 µs. Write ratios divide controller bytes by incoming SET key and value bytes (8,200 per SET). They exclude the initial load and include automatic cleanup through idle. The last ratio also includes the explicit pass. Observed time includes polling delays up to the first complete idle sample.

| Cut | Durable SETs | Initial pages | New generations | Written KiB | Pages freed | Checks per scan |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-P | 1,350 | 49,518 | 13 | 616 | 15 | 16,000 |
| 2-A | 1,350 | 49,514 | 12 | 636 | 18 | 16,000 |

| Keys | Run | GET p99 ms | SET p99 ms | Late GETs | GET p99 without prior waits (ms) | Write ratio at rest | With full pass |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16,000 | 1-A | 808.45 | 821.04 | 134,228 | 13.02–55.79 | 8.33× | 9.24× |
| 16,000 | 2-P | 3,305.11 | 3,321.89 | 134,348 | 25.95–74.49 | 4.53× | 5.44× |
| 16,000 | 3-P | 9,797.89 | 9,814.67 | 152,802 | 36.24–143.71 | 3.94× | 4.85× |
| 16,000 | 4-A | 21,239.96 | 21,239.96 | 152,953 | 48.16–202.48 | 4.68× | 5.59× |
| 200,000 | 1-P | 2,810.18 | 2,818.57 | 130,782 | 13.97–98.29 | 15.00× | 26.94× |
| 200,000 | 2-A | 12,012.49 | 12,029.26 | 152,824 | 41.22–146.86 | 14.18× | 26.12× |

| Keys | Run | Freed pages | Live pages moved | Descriptors | Extra MiB | Written per byte freed | Observed by (s) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16,000 | 1-A | 4,508 | 45,003 | 4,163 | 192.05 | 10.91× | 6.14 |
| 16,000 | 2-P | 4,511 | 45,003 | 4,196 | 192.18 | 10.91× | 6.14 |
| 16,000 | 3-P | 4,496 | 45,003 | 4,204 | 192.21 | 10.94× | 6.05 |
| 16,000 | 4-A | 4,509 | 45,003 | 4,184 | 192.14 | 10.91× | 3.10 |
| 200,000 | 1-P | 8,581 | 594,933 | 50,447 | 2,521.02 | 75.21× | 90.08 |
| 200,000 | 2-A | 8,579 | 594,933 | 50,473 | 2,521.12 | 75.23× | 61.02 |

## What changed

**A complete traversal removed every stale page.** At 16,000 keys all IDs were overwritten and 11,000 updates revisited an ID. There were 999 expected expirations. The checkpoint moved the same 45,003 live pages in each case and freed 17.56–17.62 MiB. The first pair can establish [turnover during the scheduled minute](settled-cleaning.md#one-minute-at-16000-keys) by second 51. The other pair still had 24,867 and 59,337 commands pending at the deadline. The total volume of foreground writes after drain exceeded one ring on every owner in all four runs.

At 200,000 keys only 13.5% of the IDs changed. After 1,689 expirations there were 198,311 live records. Each full traversal moved 594,933 live pages. With both schedules the pass wrote 2.46 GiB for about 33.5 MiB freed, roughly 75 bytes per byte freed. In these two runs the paced arm wrote more bytes before the explicit pass and took longer to settle. The [earlier pair](settled-cleaning.md#one-minute-at-200000-keys) showed a small saving. The direction did not repeat.

**Keep the checkpoint optional.** Fixed-size values make it possible to predict the cost. With three pages per survivor and no concurrent mutations, the data writes alone cost at least three times the surviving record count in pages. Divide this by the difference between occupancy and those live pages to estimate the minimum cost per page freed. If the difference is zero, a traversal cannot recover space. Do not apply this shortcut to variable-size or shared extents.

None of the six minute-long trials met the latency target. The scheduled GET p99 rose from 0.81 s in the first smaller run to 21.24 s in the last, with the same automatic schedule at both ends. At 200,000 keys, the last run took another 12.58 s to finish the 18,565 requests outstanding after 60 seconds. In every minute more than 99.9% of GET dispatch delay was spent waiting for previous replies. Even removing those waits leaves the p99 above 250 µs in all six. This shared VM cannot establish a latency winner between A and P. The explicit work ran only after the first restart and could not have caused these queues.

These are process interruptions on a running host. Controller bytes do not measure physical NAND wear. A real power cut, independent storage and the [72-hour test](validation.md) are still required.

## Reproduce

Follow the [container instructions](reclaim-pacing.md#reproduce). Use a new output directory and allow about 7 GB of temporary storage inside the container. Run in the build directory.

```sh
python3 -B /src/ci/live_churn_trial.py /out/lap-cut --count 16000 --seconds 3 \
    --compare-cleaning PA --reopen-pct 95 --settle-cleaning --post-cleanup cut
python3 -B /src/ci/live_churn_trial.py /out/lap-turnover --count 16000 --seconds 60 \
    --compare-cleaning APPA --reopen-pct 95 --settle-cleaning --post-cleanup full
python3 -B /src/ci/live_churn_trial.py /out/lap-minute --count 200000 --seconds 60 \
    --compare-cleaning PA --reopen-pct 95 --settle-cleaning --post-cleanup full
```

From the repository root, render the tables or inspect individual runs. The [tests](../tests/reclaim_reads.py) check the published results and reject mismatched images, missing recovery traffic, unbalanced page counts, mode changes and altered final records.

```sh
python3 -B ci/quiet_pass_report.py docs/results/reclaim-reads
python3 -B ci/reclaim_reads_report.py docs/results/reclaim-reads/lap-cut PA --settled --post-cleanup cut
python3 -B ci/reclaim_reads_report.py docs/results/reclaim-reads/lap-turnover APPA --settled --post-cleanup full
python3 -B ci/reclaim_reads_report.py docs/results/reclaim-reads/lap-minute PA --settled --post-cleanup full
python3 -B tests/reclaim_reads.py
```
