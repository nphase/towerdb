# Giving a queued SET one automatic cleanup turn

**Keep `--yield-reclaim` off by default.** It reduced median SET queue time in both recorded pairs. Scheduled GET p99 worsened in three of the four full-minute pairs. All ten trials accepted every scheduled operation, including 218,700 durable SETs, and completed 320,000 checks across 20 cold scans. None met 250 µs GET p99.

The [earlier queue measurements](set-layout.md#matching-requests-and-storage-callbacks) placed over half the cumulative waiting behind earlier replies inside server queues. The server already gives foreground work a turn after completing a cleanup slice. Here we test whether it helps to let a queued write group go first when another slice becomes eligible.

A [second test with hot keys and a protected cache](versioned-priority.md) varied write priority with independent reads enabled in both arms. Both policies passed three of four minutes. No default changed.

## Scheduling rule

The [reactor](../src/reactor.hpp) implements `--yield-reclaim` on native and single-shard Seastar. The option defaults off. It requires `--async-reclaim` and `--work-budgets`. With more than one SET per group it also requires `--pace-groups`.

1. Wait until the writer and outstanding reads have drained. At an eligible automatic cleaner turn, look only at the queue head. A plain unconditional SET can qualify. A GET, query, timed SET or conditional mutation cannot. The usual reply handoff still runs first. Recheck eligibility on the following poll.
2. Keep the cleaner's turn for explicit work, a due 10 ms tick, pending budgeted expiry or low space. Check room for a maximum-sized record and include the early cleaning allowance for small source extents. Group followers still pass the ordinary pacing check. Per-owner limits and the foreground reserve stay in force.
3. Allow at most one extra foreground group before a successful cleaner publication. Spend the turn at dispatch, even if the request later fails. Only completing a retirement restores the allowance. Ordinary foreground turns after a slice, expiry and optional page pacing still run independently. The grant limit places no bound on elapsed time or the total number of SETs between cleanup operations.
4. Keep both durable barriers and the same disk format. An accepted mutation still runs if its client disconnects. INFO reports `yield_reclaim` and, when enabled, `ring_reclaim_yields` or `reactor_I_ring_reclaim_yields` for owner I. A grant counts once regardless of how many SETs share that publication.

## Recovery tests

The [fault model](../tests/crash.cpp) starts with 23 records and three accepted 8 KiB overwrites. The first crosses the 75% threshold. The second takes a cleaner turn. The third either shares its publication or waits until retirement. Interrupt each I/O boundary at 13 torn-write prefix lengths. Drop volatile state, reopen and check every record. An acknowledged overwrite must survive. An unacknowledged one may survive whole. A shared pair must recover together, and no later group may survive without its predecessor.

| SET limit | Simulated interruptions | After first ACK | After priority ACK | Recovery errors |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 312 | 260 | 208 | 0 |
| 2 | 273 | 221 | 156 | 0 |

The [reactor tests](../tests/reactor.cpp) hold cleaner reads open, advance virtual timers through a handoff, check expiry and explicit checkpoints, and verify ordering around conditional writes, timed SETs, dependent reads and a disconnect. A deliberately full log refuses the final overwrite to protect its reserve. The previous value survives restart.

The [idle check](../ci/cleaning_idle.py) uses a single shard, page pacing and 1,023 live 8 KiB records. It makes no client requests until the controller accounts for a complete lap. [Both Linux runtimes](results/docker-yield-idle.jsonl) finished 256 retirements for both separate and combined source reads. No grant occurred. Each test killed the processes and read back 1,023 values on a cold open with no verification writes.

## Controlled workload

The [driver](../ci/live_churn_trial.py) restored the same logical backup on new controller sets before each trial within a series. N used ordinary scheduling. Y added only the priority rule. Four native owners used four file-backed NVMe/TCP namespaces on one SPDK target poller. Cleanup started at 75% with four extents per slice, combined relocation writes, packing and scaled pressure checks. Runs used the ordinary two-page descriptor layout, no value cache, separate source reads and no page pacing.

Two client workers in the same Linux VM scheduled 3,000 operations/s over 20 ordered mutual TLS connections. The mix was 85% GET and 15% durable SET with eight-byte keys, 8 KiB values and selected 100 ms expirations. Each minute overwrote all 16,000 keys and revisited 11,000. Foreground data alone exceeded one full log per owner. The [first recovery](settled-cleaning.md) followed idle cleanup and expiry. The [second](quiet-pass.md) followed an interrupted or completed explicit pass. Each cold scan verified every value or expected absence with the trigger at 95% and zero controller writes. Process loss here exercises software restart. Physical power loss, NAND wear and independent replacement hardware remain untested.

The tables report scheduled p99 including prior waits, GET round trips starting at send, GETs at or above 250 µs, GETs due before the prior reply, backlog at second boundaries and time to finish past the last scheduled second. The first idle sample includes observation overhead. Cleaner command counts include source reads, relocation writes, descriptors and both flushes. The write ratio divides controller bytes through settlement by timed key and value bytes. Pass commits count recovered generations during the separate explicit pass.

## Reading the timing tables

Each [recorded trial](../ci/set_queue.py) matches every SET to the owner and storage callbacks for its publication. The owner queue runs from local admission or remote inbox removal to issue. Count zero-duration waits and grouped SETs individually. The queue tables show the median, p99 and number waiting at least 250 µs for each operation.

For each [reply chain](queue-origins.md), replay a command starting at the later of its scheduled time and the previous replayed reply on that connection. Keep its recorded duration from that point in the original run through verified reply, less the selected stage. Rank the resulting GET latencies again. The exact p99 uses the recorded nanoseconds, while the workload summary reports the upper histogram edge clipped to the maximum.

- **Half SET queue** subtracts half of each SET's owner queue, rounding the reduction down. **No SET queue** subtracts all of it.
- **No SET publication** removes the SET interval from submission through the ready reply, including both barriers. **No SET service** removes its entire duration after the prior wait. These are diagnostic calculations only.
- **Neither queue** removes both GET and SET owner queues. **No prior wait** independently scores each GET without waiting for its predecessor. These cases remove different intervals.

All other durations remain fixed in replay. In a running system, earlier arrivals change grouping, contention, cleanup and expiry. The replay cannot predict the benefit of a scheduler change. The final table divides cumulative time behind earlier replies by all GETs. Owner queue includes the portions overlapping background commands and other SET publications on that owner. Own SET counts publication commands for the earlier SET itself. The 47 ms counts use elapsed time from scheduled arrival.

## Pilot with an interrupted checkpoint

The [three-second pilot](results/reclaim-reads/yield-pilot) exercised all four owners and granted 97 priority turns. Median SET queue time fell by 262 µs. Its p99 increased by 5 ms, and scheduled GET p99 more than doubled. Neither trial had a GET lasting 47 ms.

| Run | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Waiting GETs | Peak backlog | Drain ms | First idle sample ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-N | 6.783 | 3.867 | 15.942 | 6,263 | 452 | 9 | 10.232 | 1,226.3 |
| 2-Y | 15.204 | 4.260 | 27.034 | 6,122 | 538 | 7 | 5.873 | 1,125.9 |

| Run | Cleaner commits | Yields | Reads | Writes | Flushes | Pages retired | Pages moved | All flushes | Write ratio | Pass commits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-N | 3,059 | 0 | 12,235 | 3,060 | 6,118 | 36,695 | 34,077 | 8,676 | 15.745 | 4 |
| 2-Y | 3,067 | 97 | 12,267 | 3,070 | 6,134 | 36,787 | 34,170 | 8,698 | 15.783 | 4 |

| Run | Pages per commit | Flushes per 1,000 retired | Commands per 1,000 retired | Moved / retired | Commands per SET |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1-N | 12.00 | 166.7 | 666.9 | 92.87% | 18.13 |
| 2-Y | 11.99 | 166.7 | 667.0 | 92.89% | 18.18 |

| Run | SET p50 µs | SET p99 µs | SET ≥250 µs | GET p50 µs | GET p99 µs | GET ≥250 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-N | 1,437.6 | 11,252.6 | 989 | 0.4 | 1,559.9 | 267 |
| 2-Y | 1,175.6 | 16,255.6 | 946 | 0.4 | 1,503.6 | 238 |

| Run | Exact p99 ms | Half SET queue | No SET queue | No SET publication | No SET service | Neither queue | No prior wait |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-N | 6.775 | 4.432 | 4.081 | 4.689 | 3.933 | 3.486 | 3.875 |
| 2-Y | 15.188 | 9.162 | 6.518 | 8.559 | 4.849 | 3.857 | 4.285 |

| Run | Wait µs | Owner queue µs | Background µs | Of which flushes µs | Other SET µs | Own SET µs | GETs ≥47 ms | Of those ≥80% behind replies |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-N | 160.0 | 31.8 | 22.2 | 13.8 | 3.9 | 109.4 | 0 | 0 |
| 2-Y | 414.2 | 128.6 | 57.5 | 38.8 | 35.9 | 206.8 | 0 | 0 |

## Recorded minutes with completed checkpoints

In the [four recorded minutes](results/reclaim-reads/yield-joined), Y gave writes 4,950 extra turns. Median SET queue time fell in both pairs, while scheduled GET p99 rose in both. The first Y run had a slightly better GET round trip than its control. A larger backlog still put its scheduled p99 over 300 ms.

**The 46.8 ms local control.** The trace has an exact GET p99 of 46.742 ms. Removing SET owner waits in replay brings it to 8.412 ms. Removing only the SET publication interval leaves 25.086 ms. Removing every prior reply wait still leaves 3.635 ms. This isolates a source of delay on this fixture. The [original cloud minute](ssd-waits.md) used different devices, a second host and 16,000 operations/s. Its seven bursts lack the per-request timestamps needed to repeat this calculation.

Across 612,000 scheduled GETs, 11,855 took at least 47 ms. Of those, 11,612 spent at least 80% of the time behind earlier replies. Only 96 had a round trip reaching 47 ms. Removing both owner queues reduces the 47 ms count by 92% in replay, but **466,060 GETs still miss 250 µs**. Queue management alone cannot close the gap if the other timings hold.

| Run | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Waiting GETs | Peak backlog | Drain ms | First idle sample ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-Y | 306.184 | 3.584 | 319.816 | 119,933 | 9,567 | 987 | 1.108 | 401.9 |
| 2-N | 46.793 | 3.617 | 59.507 | 119,673 | 10,264 | 39 | 4.786 | 430.5 |
| 3-N | 103.547 | 3.899 | 118.358 | 120,981 | 12,078 | 359 | 3.195 | 433.5 |
| 4-Y | 412.090 | 5.448 | 426.246 | 122,687 | 13,893 | 1,396 | 3.344 | 401.8 |

| Run | Cleaner commits | Yields | Reads | Writes | Flushes | Pages retired | Pages moved | All flushes | Write ratio | Pass commits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-Y | 46,352 | 2,493 | 185,382 | 46,314 | 92,704 | 553,042 | 471,873 | 143,862 | 11.590 | 4,150 |
| 2-N | 47,708 | 0 | 190,819 | 47,681 | 95,416 | 569,365 | 488,202 | 145,806 | 11.910 | 4,150 |
| 3-N | 48,428 | 0 | 193,683 | 48,409 | 96,856 | 577,925 | 496,761 | 146,402 | 12.074 | 4,148 |
| 4-Y | 40,469 | 2,457 | 161,850 | 40,381 | 80,938 | 482,541 | 401,370 | 131,386 | 10.171 | 4,158 |

| Run | Pages per commit | Flushes per 1,000 retired | Commands per 1,000 retired | Moved / retired | Commands per SET |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1-Y | 11.93 | 167.6 | 670.4 | 85.32% | 13.73 |
| 2-N | 11.93 | 167.6 | 670.3 | 85.74% | 14.13 |
| 3-N | 11.93 | 167.6 | 670.3 | 85.96% | 14.35 |
| 4-Y | 11.92 | 167.7 | 670.7 | 83.18% | 11.99 |

| Run | SET p50 µs | SET p99 µs | SET ≥250 µs | GET p50 µs | GET p99 µs | GET ≥250 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-Y | 1,407.0 | 15,264.4 | 21,409 | 0.4 | 1,234.8 | 4,505 |
| 2-N | 1,585.5 | 18,594.8 | 21,355 | 0.4 | 1,268.2 | 4,199 |
| 3-N | 1,785.3 | 18,411.4 | 22,257 | 0.4 | 1,372.2 | 4,467 |
| 4-Y | 1,458.6 | 21,385.8 | 20,829 | 0.5 | 1,592.6 | 4,888 |

| Run | Exact p99 ms | Half SET queue | No SET queue | No SET publication | No SET service | Neither queue | No prior wait |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-Y | 305.774 | 119.020 | 14.996 | 149.986 | 5.421 | 3.768 | 3.597 |
| 2-N | 46.742 | 19.471 | 8.412 | 25.086 | 4.951 | 3.824 | 3.635 |
| 3-N | 103.530 | 42.791 | 17.565 | 47.383 | 7.152 | 5.911 | 3.951 |
| 4-Y | 412.028 | 189.819 | 29.656 | 271.306 | 11.420 | 7.499 | 5.608 |

| Run | Wait µs | Owner queue µs | Background µs | Of which flushes µs | Other SET µs | Own SET µs | GETs ≥47 ms | Of those ≥80% behind replies |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-Y | 6,060.5 | 3,536.1 | 1,299.5 | 661.9 | 1,410.2 | 1,131.3 | 3,324 | 3,275 |
| 2-N | 1,230.7 | 625.6 | 249.5 | 129.3 | 187.3 | 296.2 | 1,522 | 1,444 |
| 3-N | 2,400.1 | 1,286.1 | 536.0 | 257.1 | 433.0 | 553.8 | 2,670 | 2,596 |
| 4-Y | 9,300.0 | 5,498.8 | 2,540.2 | 1,490.0 | 1,678.4 | 1,557.9 | 4,339 | 4,297 |

| Replay across recorded minutes | GETs ≥47 ms | GETs ≥250 µs |
| --- | ---: | ---: |
| Measured | 11,855 | 483,274 |
| Half SET queue | 6,805 | 477,483 |
| No SET queue | 3,335 | 474,802 |
| No SET publication | 7,759 | 476,972 |
| No SET service | 1,447 | 473,868 |
| Neither owner queue | 955 | 466,060 |
| No prior wait | 99 | 473,326 |

## Minutes without request recording

With [request recording disabled](results/reclaim-reads/yield-minute), Y granted 4,911 priority turns. It improved scheduled GET p99 from 704 to 80 ms in one pair and raised it from 23 to 138 ms in the other. The two controls alone differed by a factor of 30. The trials used fresh exports between series and ran at different times in a shared VM. These comparisons cannot separate timing overhead from changes in load on the host. Repeat on dedicated hosts before choosing a scheduling policy. In [twelve later uncached SSD traces](lane-replay.md#which-wait-matters-more-on-the-virtual-ssd), removing the part of SET queue time that overlapped other foreground work helped GET p99 more than removing the part that overlapped cleaning alone. The grant can change only a subset of cleaner turns.

| Run | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Waiting GETs | Peak backlog | Drain ms | First idle sample ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-N | 703.594 | 8.110 | 714.080 | 129,857 | 27,011 | 1,895 | 0.000 | 890.8 |
| 2-Y | 79.954 | 3.441 | 91.226 | 119,668 | 8,224 | 191 | 3.344 | 445.8 |
| 3-Y | 137.626 | 3.305 | 152.568 | 117,726 | 7,476 | 491 | 2.486 | 458.5 |
| 4-N | 23.200 | 3.322 | 36.438 | 117,344 | 7,577 | 287 | 1.830 | 423.8 |

| Run | Cleaner commits | Yields | Reads | Writes | Flushes | Pages retired | Pages moved | All flushes | Write ratio | Pass commits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-N | 39,778 | 0 | 159,100 | 39,706 | 79,556 | 474,236 | 393,072 | 126,352 | 9.970 | 7 |
| 2-Y | 49,017 | 2,487 | 196,054 | 48,987 | 98,034 | 585,054 | 503,886 | 149,692 | 12.237 | 4 |
| 3-Y | 46,290 | 2,424 | 185,140 | 46,254 | 92,580 | 552,352 | 471,183 | 144,742 | 11.586 | 6 |
| 4-N | 48,794 | 0 | 195,155 | 48,765 | 97,588 | 582,361 | 501,195 | 148,878 | 12.179 | 9 |

| Run | Pages per commit | Flushes per 1,000 retired | Commands per 1,000 retired | Moved / retired | Commands per SET |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1-N | 11.92 | 167.8 | 670.8 | 82.89% | 11.78 |
| 2-Y | 11.94 | 167.6 | 670.2 | 86.13% | 14.52 |
| 3-Y | 11.93 | 167.6 | 670.3 | 85.30% | 13.71 |
| 4-N | 11.94 | 167.6 | 670.2 | 86.06% | 14.46 |

## Reproduce

From the repository root, use the [allocator image](allocator.md#reproduce) with twelve guest CPUs and space for the original, exported and installed images and timing logs. The scripts use private files in containers without external networking. Use one disposable container per series to release SPDK tracing allocations after process kills.

```sh
set -eu
out=$(mktemp -d)
run_yield_fixture() {
  docker run --rm --network none --shm-size=1g -v "$PWD:/src:ro" -v "$out:/out" \
    -w /out/build towerdb-allocator bash -ec '
      export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
      export PATH=/opt/spdk/scripts:$PATH
      exec "$@"
    ' fixture "$@"
}
run_yield_fixture cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
run_yield_fixture cmake --build . -j3 --target towerd towerd_seastar towerctl latency route_counts
run_yield_fixture python3 -B /src/ci/cleaning_idle.py --pace-reclaim --compare-reads --yield-reclaim
run_yield_fixture python3 -B /src/ci/live_churn_trial.py /out/pilot --count 16000 --seconds 3 \
  --compare-reclaim-yield NY --reopen-pct 95 --settle-cleaning --post-cleanup cut --join-publications
run_yield_fixture python3 -B /src/ci/live_churn_trial.py /out/joined --count 16000 --seconds 60 \
  --compare-reclaim-yield YNNY --reopen-pct 95 --settle-cleaning --post-cleanup full --join-publications
run_yield_fixture python3 -B /src/ci/live_churn_trial.py /out/minute --count 16000 --seconds 60 \
  --compare-reclaim-yield NYYN --reopen-pct 95 --settle-cleaning --post-cleanup cut
for trial in pilot joined
do
  python3 -B ci/set_queue.py "$out/$trial"/[1-4]-* > "$out/$trial/queue.jsonl"
done
python3 -B ci/reclaim_width_report.py "$out/pilot" NY cut
python3 -B ci/reclaim_width_report.py "$out/joined" YNNY full
python3 -B ci/reclaim_width_report.py "$out/minute" NYYN cut
```

The [report](../ci/reclaim_width_report.py) checks logical image hashes, unique replacement identities, per-owner recovery generations, target write and flush counts, page balances, both recovery scans and the queue summaries. Only the aggregate timing records and their input hashes are published. Retain the raw client and owner recordings from a new run to repeat the offline join. Replay the published checks with `python3 -B tests/yield_reclaim_results.py`. Run the fault cases with `ctest --test-dir build -R '^(reactor|crash)$' --output-on-failure` after building the tests.
