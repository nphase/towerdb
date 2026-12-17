# Checkpoint progress with a sparse index

The [offline recovery drill](operations.md#export-validation) exposed a repeatable pressure case. On a single 64 MiB NVMe/TCP namespace, an 8,192-key capacity creates 10,240 index positions. Only 512 were live. With a four-position checkpoint budget and three-page writes, the remaining space in the source bank could run out before the owner scanned the index. The engine reserved the last page for a tombstone and refused writes until the switch. Each of three initial runs hit 22 refusals.

## Bounded scan

In the default mode (`scan`), empty positions count against the same window as live records. With `--async-checkpoint --skip-empty` (`skip`), the [owner](../src/engine.cpp) first advances the cursor over at most 64 consecutive vacant positions or tombstones. It leaves at least one position in the normal window so the final scan still publishes through the same two flushes. The window remains limited to four positions with work budgets and eight otherwise. The new option adds at most 64 index probes and no additional DMA slots per window.

The owner cannot yield between skipping and publishing the planned window bounds. A later insert behind this cursor has to be mirrored into the destination even if its slot was empty when skipped. A change in the pending window follows the [usual mirroring rules](mirrors.md). Reaching a location earlier can increase the number of subsequent mirrored updates. The single-shard INFO counter `checkpoint_skipped_slots` counts advanced positions across all attempts, including abandoned copies.

## Write burst

The [burst test](../tests/spdk_export.py) writes six versions of 512 binary 256-byte keys and 8 KiB values through one connection. It pipelines 32 commands at a time with work budgets, deferred mirroring and asynchronous reads and writes. It retries only explicit capacity refusals, after 25 ms. Burst ms covers 3,072 successful SETs and includes retries. The reported page counts also include initialization, one deletion, one expiry update and the bank switch. All four runs killed the server and checked each key on both the recovered source and a restored file server.

| Run | Refusals | Burst ms | Min free | Skipped | Mirrored | Deferred | Shadow pages | Page writes |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| scan-1 | 22 | 325.21 | 1 | 0 | 131 | 551 | 1,926 | 14,222 |
| skip-1 | 0 | 284.13 | 16 | 8,467 | 335 | 342 | 2,541 | 14,837 |
| skip-2 | 0 | 296.57 | 31 | 8,467 | 329 | 343 | 2,523 | 14,819 |
| scan-2 | 22 | 320.91 | 1 | 0 | 163 | 519 | 2,025 | 14,321 |

Both skip runs avoided capacity refusals. The source retained just 16 and 31 pages of 8,191, equivalent to five and ten further three-page SETs after retaining one page for deletion. Total engine page writes rose from 28,543 to 29,656 across the two matched runs, a 3.9% increase. Shadow pages alone rose from 3,951 to 5,064. The [four passes](results/docker-burst.jsonl) cover this particular burst. The [sustained high-fill comparison](scan.md) uses the same fixed scan budgets at 84.4% live bank occupancy.

## Recovery

* [Reactor tests](../tests/reactor.cpp) hold a checkpoint read open after skipping both a never-used slot and a tombstone. They insert into both slots, delete and reinsert, and update a key ahead of the plan. Recovery is checked before and after the switch, with and without selective mirroring and reserved memory. An empty bank must publish in bounded steps.
* [Crash tests](../tests/crash.cpp) shift a pending read window by one and mutate its last position together with the next position. All 846 additional simulated interruptions, including 594 after acknowledgment, and 36 completions preserved the expected state. This exercises torn writes and reuse.
* The [cross-runtime test](../tests/runtime_copy.py) passed under Linux ARM64. Native and Seastar each switched twice and acknowledged 72 changes before a process kill during a later copy. The test switched runtimes on each reopen, comparing 7,168 keys. It used delayed RAM-backed SPDK reads. Physical power loss remains untested.
* The [multicore test](../tests/spdk_group.py) passed with two and four native owners on separate 512 MiB RAM targets. Each pass verified 192,000 replies with no rejected commands, then wrote a final marker on each shard and killed the server. All 4,096 keys per pass matched after reopening. Two owners recorded four switches and 97,993 forwarded commands. Four owners recorded eight switches and 145,933 forwards. Each layout passed 1,200 Redis comparisons and 60 expiry checks.

## Mixed workload

Both series used one pinned native owner, a fresh 192 MiB RAM-backed SPDK NVMe/TCP target, a 4 MiB cache, 4,096 live keys and 16 authenticated clients on loopback. The 85/15 stream used 8 KiB values. The hot workload sent 90% to 128 keys. Every pass used durable per-command publication, asynchronous checkpoint reads and deferred mirroring. This matches the earlier [mirroring comparison](mirrors.md#matched-trials) with an eight-position copy window. The separate burst test used a four-position window.

Cost runs scheduled 32,000 requests/s for four seconds and steady runs scheduled 4,500/s for eight seconds. Latencies are µs from scheduled arrival except GET RTT, which starts at dispatch. P99.9 covers GETs. In window counts requests completed by the schedule deadline. Ops/s includes drain. CPU is server process time per operation including preload. The second table in each series balances 4 KiB engine page writes. Min free is the smallest source headroom at a successful bank switch. Engine WA divides page bytes by foreground value bytes, including preload.

### First series

All [16 trials](results/docker-checkpoint-sparse.jsonl) wrote complete results and verified the reopened keys. The shell exited with a parse error after the last result because the mounted runner changed during execution. The analyzer validated each record and the entire order. A fresh container repeated the full series with the runner held fixed.

| Run | GET P99 | P99.9 | SET P99 | GET RTT P99 | In window | Ops/s | CPU µs/op | Switches |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| cost-uniform-clean-scan-1 | 557,842.4 | 596,639.7 | 563,085.3 | 353.8 | 114,477 | 28,544 | 37.09 | 7 |
| cost-uniform-clean-skip-1 | 599,785.5 | 675,282.9 | 603,979.8 | 365.6 | 114,593 | 28,286 | 36.64 | 7 |
| cost-uniform-clean-skip-2 | 480,772.1 | 535,822.3 | 485,490.7 | 318.0 | 118,078 | 29,253 | 35.58 | 7 |
| cost-uniform-clean-scan-2 | 1,090,519.0 | 1,138,753.5 | 1,094,713.3 | 610.3 | 99,881 | 25,507 | 40.58 | 7 |
| cost-hot-clean-scan-1 | 1,904,214.0 | 1,918,894.1 | 1,904,214.0 | 4,030.5 | 71,052 | 22,210 | 46.33 | 7 |
| cost-hot-clean-skip-1 | 206,831.6 | 261,881.9 | 209,715.2 | 3,100.7 | 124,027 | 31,119 | 33.08 | 7 |
| cost-hot-clean-skip-2 | 208,404.5 | 239,337.5 | 210,763.8 | 3,022.8 | 124,099 | 31,247 | 33.16 | 7 |
| cost-hot-clean-scan-2 | 226,230.3 | 288,358.4 | 239,075.3 | 2,936.8 | 124,836 | 30,692 | 33.76 | 7 |
| steady-uniform-clean-scan-1 | 322.6 | 909.3 | 425.5 | 190.0 | 36,000 | 4,500 | 66.84 | 2 |
| steady-uniform-clean-skip-1 | 461.8 | 3,858.4 | 561.2 | 254.5 | 36,000 | 4,500 | 66.84 | 2 |
| steady-uniform-clean-skip-2 | 2,506.8 | 8,093.7 | 4,464.6 | 1,079.3 | 35,982 | 4,496 | 79.81 | 2 |
| steady-uniform-clean-scan-2 | 2,240.5 | 6,545.4 | 4,784.1 | 1,091.6 | 36,000 | 4,500 | 81.55 | 2 |
| steady-hot-clean-scan-1 | 281.6 | 698.4 | 447.5 | 185.3 | 36,000 | 4,500 | 56.36 | 2 |
| steady-hot-clean-skip-1 | 260.4 | 456.7 | 394.8 | 169.2 | 36,000 | 4,500 | 54.62 | 2 |
| steady-hot-clean-skip-2 | 285.7 | 3,702.8 | 474.6 | 186.9 | 36,000 | 4,500 | 55.37 | 2 |
| steady-hot-clean-scan-2 | 312.8 | 1,536.0 | 546.8 | 213.2 | 36,000 | 4,500 | 57.86 | 2 |

| Run | Copied | Mirrored | Deferred | Skipped | Shadow pages | Retired | Published | Min free | Page writes | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| cost-uniform-clean-scan-1 | 28,666 | 4,120 | 4,455 | 0 | 98,358 | 154,749 | 98,358 | 2,318 | 191,309 | 4.12× |
| cost-uniform-clean-skip-1 | 28,665 | 3,722 | 3,627 | 12,901 | 97,161 | 151,071 | 97,161 | 2,993 | 190,112 | 4.09× |
| cost-uniform-clean-skip-2 | 28,669 | 3,714 | 3,635 | 12,901 | 97,149 | 151,071 | 97,149 | 2,993 | 190,100 | 4.09× |
| cost-uniform-clean-scan-2 | 28,662 | 4,185 | 4,430 | 0 | 98,541 | 154,869 | 98,541 | 2,315 | 191,492 | 4.12× |
| cost-hot-clean-scan-1 | 28,663 | 4,239 | 4,384 | 0 | 98,706 | 154,893 | 98,706 | 2,333 | 191,657 | 4.12× |
| cost-hot-clean-skip-1 | 28,667 | 3,671 | 3,676 | 12,901 | 97,014 | 151,065 | 97,014 | 2,993 | 189,965 | 4.09× |
| cost-hot-clean-skip-2 | 28,668 | 3,700 | 3,647 | 12,901 | 97,104 | 151,065 | 97,104 | 2,993 | 190,055 | 4.09× |
| cost-hot-clean-scan-2 | 28,665 | 4,208 | 4,389 | 0 | 98,619 | 154,815 | 98,619 | 2,342 | 191,570 | 4.12× |
| steady-uniform-clean-scan-1 | 8,192 | 111 | 106 | 0 | 24,909 | 37,515 | 24,909 | 5,792 | 62,739 | 3.32× |
| steady-uniform-clean-skip-1 | 8,192 | 107 | 106 | 3,686 | 24,897 | 37,503 | 24,897 | 5,807 | 62,727 | 3.32× |
| steady-uniform-clean-skip-2 | 8,192 | 156 | 177 | 3,686 | 25,044 | 37,863 | 25,044 | 5,627 | 62,874 | 3.32× |
| steady-uniform-clean-scan-2 | 8,192 | 118 | 135 | 0 | 24,930 | 37,623 | 24,930 | 5,681 | 62,760 | 3.32× |
| steady-hot-clean-scan-1 | 8,192 | 102 | 116 | 0 | 24,882 | 37,518 | 24,882 | 5,798 | 62,712 | 3.32× |
| steady-hot-clean-skip-1 | 8,192 | 94 | 113 | 3,686 | 24,858 | 37,485 | 24,858 | 5,813 | 62,688 | 3.31× |
| steady-hot-clean-skip-2 | 8,192 | 95 | 114 | 3,686 | 24,861 | 37,491 | 24,861 | 5,807 | 62,691 | 3.31× |
| steady-hot-clean-scan-2 | 8,192 | 110 | 120 | 0 | 24,906 | 37,554 | 24,906 | 5,729 | 62,736 | 3.32× |

### Clean repeat

The [second series](results/docker-checkpoint-sparse-repeat.jsonl) used a fresh container and output directory. The full script exited successfully.

| Run | GET P99 | P99.9 | SET P99 | GET RTT P99 | In window | Ops/s | CPU µs/op | Switches |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| cost-uniform-clean-scan-1 | 493,879.3 | 549,453.8 | 497,549.3 | 342.0 | 115,892 | 28,834 | 36.03 | 7 |
| cost-uniform-clean-skip-1 | 590,348.3 | 631,242.8 | 592,445.4 | 333.8 | 115,227 | 28,541 | 36.41 | 7 |
| cost-uniform-clean-skip-2 | 662,700.0 | 763,363.3 | 675,282.9 | 395.8 | 117,795 | 27,369 | 37.70 | 7 |
| cost-uniform-clean-scan-2 | 729,808.9 | 768,606.2 | 734,003.2 | 448.5 | 109,798 | 27,497 | 38.08 | 7 |
| cost-hot-clean-scan-1 | 141,819.9 | 163,577.9 | 143,130.6 | 2,826.2 | 126,705 | 31,515 | 32.85 | 6 |
| cost-hot-clean-skip-1 | 119,537.7 | 139,984.9 | 121,503.7 | 2,949.1 | 126,217 | 31,643 | 32.48 | 7 |
| cost-hot-clean-skip-2 | 120,062.0 | 139,984.9 | 122,290.2 | 3,006.5 | 125,314 | 31,446 | 32.63 | 7 |
| cost-hot-clean-scan-2 | 112,459.8 | 144,703.5 | 115,081.2 | 2,875.4 | 126,167 | 31,360 | 33.01 | 6 |
| steady-uniform-clean-scan-1 | 277.5 | 551.9 | 413.7 | 186.4 | 36,000 | 4,500 | 68.59 | 2 |
| steady-uniform-clean-skip-1 | 3,248.1 | 8,552.4 | 4,980.7 | 1,812.5 | 35,990 | 4,499 | 82.80 | 2 |
| steady-uniform-clean-skip-2 | 92,012.5 | 124,256.3 | 98,566.1 | 3,153.9 | 35,999 | 4,500 | 96.27 | 2 |
| steady-uniform-clean-scan-2 | 3,366.9 | 16,433.2 | 8,716.3 | 729.1 | 36,000 | 4,500 | 73.82 | 2 |
| steady-hot-clean-scan-1 | 327.2 | 7,807.0 | 544.8 | 205.8 | 36,000 | 4,500 | 57.36 | 2 |
| steady-hot-clean-skip-1 | 506.9 | 20,512.8 | 959.5 | 246.8 | 36,000 | 4,500 | 57.61 | 2 |
| steady-hot-clean-skip-2 | 284.2 | 725.0 | 416.3 | 195.8 | 36,000 | 4,500 | 56.61 | 2 |
| steady-hot-clean-scan-2 | 297.5 | 1,503.2 | 440.8 | 203.8 | 35,999 | 4,500 | 56.61 | 2 |

| Run | Copied | Mirrored | Deferred | Skipped | Shadow pages | Retired | Published | Min free | Page writes | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| cost-uniform-clean-scan-1 | 28,666 | 4,161 | 4,440 | 0 | 98,481 | 154,827 | 98,481 | 2,312 | 191,432 | 4.12× |
| cost-uniform-clean-skip-1 | 28,666 | 3,712 | 3,637 | 12,901 | 97,134 | 151,071 | 97,134 | 2,993 | 190,085 | 4.09× |
| cost-uniform-clean-skip-2 | 28,667 | 3,723 | 3,626 | 12,901 | 97,170 | 151,071 | 97,170 | 2,993 | 190,121 | 4.09× |
| cost-uniform-clean-scan-2 | 28,660 | 4,129 | 4,449 | 0 | 98,367 | 154,758 | 98,367 | 2,312 | 191,318 | 4.12× |
| cost-hot-clean-scan-1 | 28,200 | 4,215 | 4,391 | 0 | 97,245 | 133,362 | 85,134 | 2,336 | 190,195 | 4.09× |
| cost-hot-clean-skip-1 | 28,668 | 3,652 | 3,688 | 12,901 | 96,960 | 151,044 | 96,960 | 2,993 | 189,911 | 4.09× |
| cost-hot-clean-skip-2 | 28,666 | 3,645 | 3,708 | 12,901 | 96,933 | 151,083 | 96,933 | 2,984 | 189,884 | 4.09× |
| cost-hot-clean-scan-2 | 28,659 | 4,231 | 4,392 | 0 | 98,670 | 133,413 | 85,185 | 2,324 | 191,620 | 4.12× |
| steady-uniform-clean-scan-1 | 8,191 | 110 | 106 | 0 | 24,903 | 37,512 | 24,903 | 5,795 | 62,733 | 3.32× |
| steady-uniform-clean-skip-1 | 8,192 | 109 | 113 | 3,686 | 24,903 | 37,530 | 24,903 | 5,780 | 62,733 | 3.32× |
| steady-uniform-clean-skip-2 | 8,192 | 155 | 216 | 3,686 | 25,041 | 37,977 | 25,041 | 5,471 | 62,871 | 3.32× |
| steady-uniform-clean-scan-2 | 8,192 | 119 | 110 | 0 | 24,933 | 37,551 | 24,933 | 5,777 | 62,763 | 3.32× |
| steady-hot-clean-scan-1 | 8,192 | 106 | 116 | 0 | 24,894 | 37,530 | 24,894 | 5,792 | 62,724 | 3.32× |
| steady-hot-clean-skip-1 | 8,192 | 100 | 115 | 3,686 | 24,876 | 37,509 | 24,876 | 5,792 | 62,706 | 3.32× |
| steady-hot-clean-skip-2 | 8,192 | 110 | 116 | 3,686 | 24,906 | 37,542 | 24,906 | 5,786 | 62,736 | 3.32× |
| steady-hot-clean-scan-2 | 8,192 | 104 | 117 | 0 | 24,888 | 37,527 | 24,888 | 5,777 | 62,718 | 3.32× |

## Decision

**Keep the bounded scan opt-in.** In all eight pairs at 32,000/s, the new policy reached the switch with more source space left. Minimum remaining space ranged from 2,984 to 2,993 pages with skipping and 2,312 to 2,342 without. Aggregate engine page writes at that rate fell 0.68%. At 4,500/s the two policies wrote within 0.03% of each other. Physical NAND wear remains unmeasured.

The scan reduced scheduled GET P99 in eight of sixteen comparisons, six of eight with hot keys and two of eight with uniform keys. Pairs match workload, rate, series and repeat number. None of the 32 runs met 250 µs. The best was 260.4 µs. The second steady uniform skip run in the clean repeat reached 92.01 ms. A reliable GET latency gain remains unproven.

In total, both series checked 2,624,000 timed replies including 2,430,128 before their scheduled deadlines. There were 142 bank switches, zero rejected commands and 131,072 values checked after reopening. The loopback setup, small working set, identical timed values per key and virtual CPUs limit the conclusions. Follow up with sustained high live fill, measured destination probe and append times, and a range of burst sizes. A successful switch with only a few records of space remaining is a narrow margin.

## Reproduce

The [runner](../ci/stall.sh) uses disposable RAM targets. Use the [SPDK image](../ci/Dockerfile) with CPUs 0 through 7 available. Keep the checkout fixed throughout each run. Repeat with a fresh output directory for each series.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" towerdb-spdk bash /src/ci/stall.sh burst > "$out/burst.log"
grep '^BURST ' "$out/burst.log" | cut -c7- > "$out/burst.jsonl"
python3 -B ci/pressure_report.py "$out/burst.jsonl" --suite burst
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh sparse
python3 -B ci/pressure_report.py "$out" --suite sparse --save "$out/summary.jsonl"
```

Use CPUs 0 through 11 for the multicore test. With the [Seastar image](runtime.md), run the delayed recovery comparison separately.

```sh
docker run --rm --network none -v "$PWD:/src:ro" towerdb-spdk bash /src/ci/stall.sh owners-sparse
docker run --rm --network none -v "$PWD:/src:ro" towerdb-seastar bash /src/ci/stall.sh runtime-sparse
```

The [report](../ci/pressure_report.py) checks operation counts, write and bank accounting, read depth, completion windows, configured policy and reopened values. The [report tests](../tests/request_trace.py) reject changed counters and compare the tables here with the saved data.
