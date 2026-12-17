# Physical fill and scheduled GET latency

## Same keys, half the physical space

At 84.4% physical live fill, the circular log accepted every write and still took about **11 seconds beyond the twelve-second arrival window** to finish each run. With 42.2% live fill the same workload finished all or almost all requests inside the window. The [engine-only density sweep](ring.md#physical-occupancy) checks that the latest value survives a reopen under a fixed maintenance schedule. This network experiment measures how long clients actually wait.

We used the [same client and owner settings](ring.md#measurement-method) at 16,000 scheduled operations/s. A single pinned native SPDK reactor served 16 authenticated clients on a RAM-backed NVMe/TCP namespace. Each trial loaded 2,304 binary keys of 256 bytes with 8 KiB values. The timed phase scheduled 163,122 GETs and 28,878 SETs. Uniform and hot runs used identical operation counts. Hot sent 90% to 128 keys. Every run ended with SIGKILL and a check of every key after reopening. Payloads were constant per key. A [separate versioned drill](ring.md#recovery-tests) checks overwrite versions.

The [size comparison](results/docker-size.jsonl) used revision `5c2fd01`. Each distribution ran 64, 32, 32 and 64 MiB with the same 75% trigger. Two descriptor pages leave 16,382 or 8,190 data pages. The 6,912 live pages fit in either namespace. Only the larger one can drop below the 75% trigger through cleaning alone.

The smaller device required 98,526–98,737 maintenance commits and 20.45–20.49× engine write amplification per run. Each 32 MiB run completed only 99,543–102,699 requests by the deadline. The 64 MiB results also show variability. One uniform trial had a 252 ms GET P99. Short runs with a virtualized target cannot establish a production latency bound.

The tables report scheduled latencies in µs, CPU time in µs per attempt including preload and successful operations/s including drain. Minimum free pages are sampled just before maintenance. Write amplification divides all engine bytes written by the encoded bytes of successful SETs, including preload.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-64m-1 | 529.4 | 3,555.3 | 829.4 | 28,878 | 0 | 191,999 | 16,000 | 45.91 |
| 2304-uniform-32m-1 | 11,173,625.9 | 11,341,398.0 | 11,190,403.1 | 28,878 | 0 | 99,543 | 8,285 | 124.75 |
| 2304-uniform-32m-2 | 10,619,977.7 | 10,838,081.5 | 10,619,977.7 | 28,878 | 0 | 102,379 | 8,486 | 119.04 |
| 2304-uniform-64m-2 | 251,658.2 | 274,202.6 | 251,658.2 | 28,878 | 0 | 191,998 | 16,000 | 47.66 |
| 2304-hot-64m-1 | 22,282.2 | 55,640.1 | 21,823.5 | 28,878 | 0 | 192,000 | 16,000 | 48.89 |
| 2304-hot-32m-1 | 10,502,537.2 | 10,698,809.8 | 10,502,537.2 | 28,878 | 0 | 102,699 | 8,531 | 118.42 |
| 2304-hot-32m-2 | 11,022,630.9 | 11,140,071.4 | 11,039,408.1 | 28,878 | 0 | 101,139 | 8,346 | 121.00 |
| 2304-hot-64m-2 | 23,298.0 | 58,654.7 | 23,363.6 | 28,878 | 0 | 191,999 | 16,000 | 48.33 |

| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-64m-1 | 9,403 | 112,836 | 31,572 | 4,092 | 7 | 165,703 | 2.57 | 0.03 |
| 2304-uniform-32m-1 | 98,735 | 1,184,019 | 1,097,427 | 930 | 145 | 1,320,890 | 20.49 | 11,174.81 |
| 2304-uniform-32m-2 | 98,526 | 1,181,574 | 1,095,042 | 921 | 145 | 1,318,296 | 20.45 | 10,625.95 |
| 2304-uniform-64m-2 | 9,400 | 112,800 | 31,533 | 4,092 | 7 | 165,661 | 2.57 | 0.07 |
| 2304-hot-64m-1 | 13,977 | 167,724 | 86,460 | 4,079 | 10 | 225,165 | 3.49 | 0.00 |
| 2304-hot-32m-1 | 98,718 | 1,183,866 | 1,097,412 | 828 | 145 | 1,320,858 | 20.49 | 10,505.18 |
| 2304-hot-32m-2 | 98,737 | 1,184,118 | 1,097,598 | 819 | 145 | 1,321,063 | 20.49 | 11,004.80 |
| 2304-hot-64m-2 | 13,977 | 167,724 | 86,460 | 4,076 | 10 | 225,165 | 3.49 | 0.04 |

## Cleaning trigger

The experimental `--ring-start-pct` option takes an integer from 75 to 95. It applies only with `--ring` and defaults to 75. It controls when automatic reclamation starts and when a slice can stop early. An explicit `TOWER.CHECKPOINT` can still request a full traversal. INFO reports the configured value in `ring_start_pct`. The setting is local to the process. Reopening with a different threshold leaves the on-disk format unchanged.

The trigger is the ceiling of the percentage of usable data pages after five emergency pages for relocation and wrap. On small devices the owner clamps the trigger so a maximum-sized single append fits immediately below it. The [tests](../tests/crash.cpp) check both limits, early stopping and a reopen at the default setting. The [option tests](../tests/ops.py) check that invalid combinations fail before creating database files.

The [trigger comparison](results/docker-gate.jsonl) kept the 32 MiB device and the same workload. Within each distribution it used 75%, 94%, 94% and 75% in that order. On this geometry the two settings start at 6,139 and 7,694 pages. The later setting lets obsolete records accumulate while keeping room for 160 additional three-page SETs at the trigger, before allowing for work in progress. Both settings retain the same deletion and relocation reserves and both durability barriers.

The later trigger reduced the number of maintenance publications by more than half in all four comparisons. **Uniform GET P99 fell to 34.8–43.3 ms. Hot GET P99 remained at 1.84–1.94 seconds.** All writes succeeded. The two uniform runs completed 191,868 and 191,960 of 192,000 operations by the deadline. The hot runs needed 1.62–1.68 seconds to drain and had as few as 156 free pages at maintenance entry. Neither setting met the 250 µs target. The default stays at 75% pending measurements across other populations and burst sizes.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-75-1 | 10,703,863.8 | 10,888,413.2 | 10,703,863.8 | 28,878 | 0 | 101,307 | 8,458 | 119.61 |
| 2304-uniform-94-1 | 43,253.8 | 76,283.9 | 43,647.0 | 28,878 | 0 | 191,960 | 15,996 | 61.09 |
| 2304-uniform-94-2 | 34,799.6 | 57,081.9 | 35,192.8 | 28,878 | 0 | 191,868 | 15,990 | 61.35 |
| 2304-uniform-75-2 | 11,475,615.7 | 11,676,942.3 | 11,492,393.0 | 28,878 | 0 | 94,423 | 8,193 | 123.26 |
| 2304-hot-75-1 | 10,502,537.2 | 10,682,239.6 | 10,502,537.2 | 28,878 | 0 | 102,811 | 8,543 | 118.37 |
| 2304-hot-94-1 | 1,935,671.3 | 2,013,265.9 | 1,933,574.1 | 28,878 | 0 | 168,700 | 14,034 | 71.02 |
| 2304-hot-94-2 | 1,835,008.0 | 2,006,974.5 | 1,835,008.0 | 28,878 | 0 | 169,502 | 14,097 | 70.97 |
| 2304-hot-75-2 | 10,838,081.5 | 11,022,630.9 | 10,838,081.5 | 28,878 | 0 | 100,714 | 8,409 | 120.17 |

| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-75-1 | 98,568 | 1,182,006 | 1,095,429 | 939 | 145 | 1,318,725 | 20.46 | 10,701.45 |
| 2304-uniform-94-1 | 36,236 | 434,832 | 348,975 | 477 | 54 | 509,939 | 7.91 | 3.23 |
| 2304-uniform-94-2 | 36,200 | 434,400 | 348,546 | 483 | 53 | 509,474 | 7.90 | 7.50 |
| 2304-uniform-75-2 | 98,645 | 1,182,996 | 1,096,386 | 945 | 145 | 1,319,759 | 20.47 | 11,433.71 |
| 2304-hot-75-1 | 98,637 | 1,182,852 | 1,096,332 | 813 | 145 | 1,319,697 | 20.47 | 10,473.80 |
| 2304-hot-94-1 | 48,036 | 576,432 | 490,578 | 159 | 71 | 663,342 | 10.29 | 1,680.84 |
| 2304-hot-94-2 | 47,966 | 575,592 | 489,738 | 156 | 71 | 662,432 | 10.28 | 1,619.55 |
| 2304-hot-75-2 | 98,691 | 1,183,647 | 1,097,187 | 819 | 145 | 1,320,606 | 20.49 | 10,833.57 |

## What to test next

A four-extent limit bounds record work per turn. It does not bound the time spent on synchronous source reads, live-record relocation and two flushes. The [R2 review](redpanda.md#r2-and-towerdb) suggests isolating the execution policy and testing publication order separately. The next comparison should let the owner service ready replies while background transfers are outstanding. Before testing performance, check a crash or disconnect at every transfer, a foreground overwrite of a pending source and reuse of a page with a delayed completion. Keep all source pages protected through the final flush.

## Reproduce

Follow the [SPDK fixture prerequisites](fill.md#reproduce). The size series uses the default trigger. The gate series changes the trigger on a fixed 32 MiB namespace. Both use a fresh target per trial. Run the containers sequentially.

```sh
for series in size gate; do
    out=$(mktemp -d)
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh "$series"
    python3 -B ci/fill_report.py "$out" --ring "$series" --save "$out/summary.jsonl"
    python3 -B ci/fill_report.py "docs/results/docker-$series.jsonl" --ring "$series"
done
```

The [report](../ci/fill_report.py) balances every write and retired page, including premature wrap on 64 MiB and exact wrap on 32 MiB. The [tests](../tests/fill_results.py) also reject altered trigger settings and mismatched counters.
