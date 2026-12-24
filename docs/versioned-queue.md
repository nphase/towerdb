# Can independent GETs drain the owner queue?

**Keep the default scheduling policy.** On untraced 85/15 traffic the first pair favored `--resume-gets maintenance` by a wide margin, 12.8 ms versus 86.5 ms scheduled GET p99. Reversing the order favored the default, 87.2 ms versus 119.3 ms. Both traced pairs favored advancing GETs on that metric. Every minute missed 250 µs. With the option enabled, more individual seconds missed the target in all four pairs.

The benchmark matched and verified 6,526,464 GETs and accepted all 1,153,536 scheduled durable SETs. The eight cold reopens checked 65,536 full payloads after process loss. Every value matched. Recovery wrote zero bytes. All measurements used one shared machine and RAM-backed SPDK targets.

## Scheduled latency

P99 starts at scheduled arrival and includes all delayed work. Reply p99 starts at the first send attempt. A late GET takes at least 250 µs. A second misses when more than 1% of its scheduled GETs are late. Unfinished counts all commands still outstanding or unsent at the end of the minute. The client drains them before verification.

| Run | Policy | Traced | GET p99 ms | Reply p99 µs | SET p99 ms | Late GETs | Seconds missed | Unfinished | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | default | no | 86.508 | 264.2 | 101.188 | 18,279 | 10 | 0 | 0.000 |
| 2 | advance | no | 12.763 | 188.4 | 13.746 | 16,365 | 11 | 0 | 0.000 |
| 3 | advance | yes | 260.047 | 248.3 | 263.455 | 27,066 | 19 | 0 | 0.000 |
| 4 | default | yes | 294.650 | 371.2 | 293.077 | 27,552 | 17 | 1 | 0.010 |
| 5 | default | yes | 152.830 | 274.9 | 161.219 | 20,386 | 15 | 0 | 0.000 |
| 6 | advance | yes | 37.290 | 252.9 | 37.356 | 20,637 | 17 | 0 | 0.000 |
| 7 | advance | no | 119.276 | 308.2 | 119.669 | 28,324 | 21 | 1 | 0.007 |
| 8 | default | no | 87.163 | 423.4 | 103.940 | 27,356 | 19 | 196 | 9.289 |

Across the four minutes per policy, the number of late GETs fell from 93,573 to 92,392, while the number of missed seconds rose from 61 to 68 out of 240. In the second traced pair, advancing GETs reduced p99 from 152.8 to 37.3 ms even as the late count increased. Each minute permits only 8,158 late GETs.

The five seconds with the most misses in each run contained 75.85% of all late GETs across the eight runs. The worst second moved between runs with the same arrivals. The median column takes the lower middle of the 60 per-second GET p99 estimates. The service target still uses every GET.

| Run | GET p99.9 ms | Median second p99 µs | Most misses in second | Misses in that second | Misses in top five seconds | Share of misses |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 320.864 | 175.9 | 52 | 7,702 | 14,721 | 80.54% |
| 2 | 150.995 | 94.7 | 46 | 5,543 | 13,165 | 80.45% |
| 3 | 528.482 | 131.6 | 38 | 11,061 | 20,260 | 74.85% |
| 4 | 512.229 | 186.6 | 31 | 12,788 | 22,110 | 80.25% |
| 5 | 422.052 | 193.3 | 23 | 8,476 | 15,753 | 77.27% |
| 6 | 251.920 | 139.0 | 15 | 8,847 | 15,042 | 72.89% |
| 7 | 373.293 | 155.4 | 7 | 9,680 | 20,205 | 71.34% |
| 8 | 380.109 | 186.1 | 1 | 11,668 | 19,800 | 72.38% |

## Which reads advanced?

Only the enabled runs expose these counters. The first three columns are distinct categories. Of 97,320 GETs counted, 93,822 (96.41%) were new arrivals admitted during a foreground SET while maintenance was due. Only 1,505 came from the queue during cleaning and 1,993 from the queue during a SET. The scan columns count additional entries inspected behind a blocked head. The two passed-head columns are subsets of the queued categories. Together they account for 1,192 GETs, or 0.037% of all reads in the four enabled runs. The changes to incoming reads matter when interpreting the overall policy.

| Run | During cleaning | Incoming during SET | Queued during SET | Scanned during cleaning | Passed head during cleaning | Scanned during SET | Passed head during SET |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2 | 318 | 21,796 | 375 | 1,725 | 201 | 423 | 58 |
| 3 | 483 | 23,932 | 524 | 5,147 | 272 | 2,320 | 93 |
| 6 | 299 | 23,397 | 511 | 2,558 | 167 | 984 | 63 |
| 7 | 405 | 24,697 | 583 | 5,559 | 241 | 2,180 | 97 |

### Storage cost

Cleaning continued throughout the comparison. The target read and write counters cover preload through settlement. The counts include 1,132,369 cleaner commits across the eight runs. Pages copied are 4 KiB pages moved by the cleaner. Target bytes measure logical I/O on this fixture. They cannot measure physical NAND wear.

| Run | GET reads | Overwrite probes | Cleaner commits | Pages copied | Target read ops | Target MiB written | Flushes | Verified on restart |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 114,061 | 20,008 | 141,618 | 1,272,702 | 280,085 | 7901.12 | 585,666 | 8,192 |
| 2 | 114,116 | 19,937 | 141,541 | 1,271,781 | 279,980 | 7895.53 | 584,644 | 8,192 |
| 3 | 114,319 | 19,911 | 141,437 | 1,270,530 | 280,226 | 7888.31 | 583,452 | 8,192 |
| 4 | 114,435 | 19,935 | 141,610 | 1,272,609 | 280,531 | 7898.89 | 584,708 | 8,192 |
| 5 | 113,936 | 19,901 | 141,627 | 1,272,810 | 279,913 | 7901.24 | 585,510 | 8,192 |
| 6 | 114,133 | 19,985 | 141,509 | 1,271,394 | 280,044 | 7894.06 | 584,668 | 8,192 |
| 7 | 114,145 | 19,873 | 141,426 | 1,270,398 | 279,945 | 7887.93 | 583,518 | 8,192 |
| 8 | 114,591 | 20,051 | 141,601 | 1,272,501 | 280,625 | 7899.56 | 585,268 | 8,192 |

## Which work coincided with a queued request?

Each wait starts at owner dequeue, or at admission on a local socket. It ends at issue. The inbox before dequeue, the request's own storage I/O and time waiting for the previous reply on the connection all fall outside this interval. A queued request can span several phases. The percentages use total request time waiting on the destination owner. Two stalled requests contribute two waits even if they overlap in wall time.

- **Cleaner load** includes planning and fetching source pages. **Drain** extends from the last source completion until the owner can move old records. **Stage** covers preparing the relocation. **Cleaner commit** runs from staging through completion of that maintenance slice.
- **Foreground SET** covers data submission through readiness, including the descriptor and both flushes. Group members that share an interval count once. **Probe** covers the observed asynchronous check of an old record before an overwrite.
- **Other** is the remaining wait. It can include earlier GETs, CPU scheduling delays or other unobserved work. An overlap is evidence of concurrent work. It does not establish why an individual GET could not advance.

GET in band is the subset whose first send attempt through verification took at least 250 µs and less than 5 ms. This preserves the [earlier analysis](versioned-pair.md#replies-from-250-µs-up-to-5-ms) of ordinary delays that feed a backlog.

| Run | Requests | Queue s | Cleaner load | Drain | Stage | Cleaner commit | Foreground SET | Probe | Other |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | GET | 1.354 | 3.49% | 0.03% | 0.11% | 3.42% | 63.18% | 1.16% | 28.62% |
| 3 | GET in band | 0.331 | 5.71% | 0.03% | 0.26% | 4.88% | 36.44% | 3.93% | 48.74% |
| 3 | SET | 7.437 | 10.94% | 0.52% | 3.49% | 59.12% | 21.74% | 0.50% | 3.69% |
| 4 | GET | 13.945 | 19.47% | 0.25% | 4.61% | 36.35% | 31.94% | 0.52% | 6.86% |
| 4 | GET in band | 5.061 | 18.83% | 0.54% | 4.97% | 41.36% | 29.86% | 0.36% | 4.08% |
| 4 | SET | 5.905 | 17.30% | 0.44% | 4.12% | 51.65% | 15.78% | 0.60% | 10.11% |
| 5 | GET | 8.432 | 18.31% | 0.17% | 6.67% | 41.46% | 27.69% | 0.40% | 5.30% |
| 5 | GET in band | 3.387 | 16.35% | 0.36% | 5.61% | 42.79% | 29.91% | 0.55% | 4.43% |
| 5 | SET | 3.876 | 13.18% | 0.19% | 5.03% | 54.12% | 19.49% | 0.56% | 7.43% |
| 6 | GET | 0.458 | 5.61% | 0.02% | 0.03% | 6.06% | 26.33% | 5.79% | 56.16% |
| 6 | GET in band | 0.151 | 6.53% | 0.04% | 0.07% | 5.20% | 39.02% | 11.03% | 38.10% |
| 6 | SET | 4.869 | 12.70% | 0.51% | 4.42% | 53.94% | 22.43% | 1.86% | 4.13% |

In the two default runs, about 65% of the GET queue time in that band coincided with cleaning. Advancing independent GETs brought the share to 11–12% and sharply reduced the absolute time. The queue time for SETs went up in both pairs. The cleaner commit alone coincided with more than half the queued SET time in every traced run.

| Run | Requests | Count | Queue ≥250 µs | Cleaning | Foreground SET | Probe | Other |
|---|---:|---:|---:|---:|---:|---:|---:|
| 3 | GET | 815,808 | 323 | 34 | 131 | 11 | 126 |
| 3 | GET in band | 7,747 | 292 | 23 | 115 | 10 | 119 |
| 3 | SET | 144,192 | 2,951 | 2,356 | 947 | 28 | 119 |
| 4 | GET | 815,808 | 5,656 | 4,263 | 2,032 | 22 | 209 |
| 4 | GET in band | 10,533 | 5,335 | 3,976 | 1,761 | 6 | 115 |
| 4 | SET | 144,192 | 2,684 | 2,261 | 627 | 12 | 167 |
| 5 | GET | 815,808 | 4,167 | 2,916 | 1,368 | 20 | 122 |
| 5 | GET in band | 8,417 | 3,936 | 2,716 | 1,191 | 9 | 90 |
| 5 | SET | 144,192 | 1,970 | 1,566 | 445 | 10 | 103 |
| 6 | GET | 815,808 | 156 | 11 | 63 | 6 | 52 |
| 6 | GET in band | 7,960 | 137 | 9 | 50 | 5 | 50 |
| 6 | SET | 144,192 | 2,132 | 1,601 | 671 | 19 | 76 |

Each component count above uses its own 250 µs threshold. The components can overlap on a single request. Across equal numbers of arrivals, advancing independent GETs reduced GET queue waits of at least 250 µs by **95.12%**, from 9,823 to 479. SET waits at that threshold rose **9.22%**, from 4,654 to 5,083. Scheduled GET misses fell only **0.49%**, from 47,938 to 47,703. That difference shows why a large improvement inside an owner needs an end-to-end check.

## What could removing a source of waiting change?

Keep every command and arrival in order on each socket. Subtract the indicated portion of its own queue interval, clipping at the reply duration, and recompute when the next command can start. Apply the same rule to GETs and SETs. Count GETs reaching each threshold, including the entire drain. This preserves earlier delays that still exist after the subtraction. It holds other costs fixed and ignores changes in contention. These are sensitivity tests of the recorded schedules. They do not predict the speedup from a code change. No cleaning removes all four cleaner phases from queue time only. No cleaner commit removes only the last one. No queue and No foreground SET must match the two corresponding replays computed independently from the request log.

| Run | Threshold | Observed | No cleaning | No cleaner commit | No foreground SET | No probe | No other | No queue |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | 250 µs | 27,066 | 22,847 | 23,670 | 24,865 | 27,014 | 26,649 | 20,395 |
| 3 | 47.186 ms | 13,362 | 9,329 | 9,867 | 11,153 | 13,326 | 13,192 | 7,381 |
| 4 | 250 µs | 27,552 | 17,986 | 21,503 | 22,832 | 27,458 | 26,414 | 11,674 |
| 4 | 47.186 ms | 14,927 | 6,432 | 9,159 | 9,713 | 14,816 | 13,653 | 1,231 |
| 5 | 250 µs | 20,386 | 14,891 | 16,672 | 17,787 | 20,345 | 19,968 | 11,649 |
| 5 | 47.186 ms | 10,884 | 6,969 | 8,087 | 8,710 | 10,837 | 10,523 | 4,915 |
| 6 | 250 µs | 20,637 | 18,426 | 18,965 | 19,664 | 20,534 | 20,428 | 17,249 |
| 6 | 47.186 ms | 7,862 | 5,481 | 5,987 | 6,865 | 7,747 | 7,770 | 4,532 |

The next replay changes just one type of command at a time. All counts are GETs. Any benefit from shortening a SET wait has to reach a later GET on that same connection.

| Run | Threshold | Observed | No GET queue | No SET queue | No GET wait during cleaning | No SET wait during cleaning |
|---|---:|---:|---:|---:|---:|---:|
| 3 | 250 µs | 27,066 | 25,941 | 21,484 | 26,989 | 22,932 |
| 3 | 47.186 ms | 13,362 | 12,319 | 8,236 | 13,323 | 9,367 |
| 4 | 250 µs | 27,552 | 15,463 | 23,686 | 20,739 | 24,790 |
| 4 | 47.186 ms | 14,927 | 4,127 | 10,161 | 8,954 | 11,635 |
| 5 | 250 µs | 20,386 | 13,855 | 18,279 | 16,346 | 18,958 |
| 5 | 47.186 ms | 10,884 | 6,644 | 8,628 | 8,260 | 9,355 |
| 6 | 250 µs | 20,637 | 20,392 | 17,517 | 20,600 | 18,463 |
| 6 | 47.186 ms | 7,862 | 7,731 | 4,651 | 7,828 | 5,505 |

**The larger source of delay switches from queued GETs to queued SETs.** In the two default traces, removing GET queue time eliminated 18,620 scheduled misses in replay. Removing SET queue time eliminated 5,973. With the option enabled those figures were 1,370 and 8,702. In each enabled trace, taking out only the time SETs spent queued during cleaning had more effect than eliminating all GET queue time. Across those traces that one change eliminated 6,308 misses at 250 µs and 6,352 at 47.186 ms. Some reads can drop below 47.186 ms while remaining above 250 µs.

**Next test.** Hold read admission and the free-space reserve fixed. Test `--yield-reclaim` on this skewed schedule with the protected cache. It [helped queued writes but worsened scheduled GET p99 in three of four pairs](yield-reclaim.md) on a different workload. Measure whether this reduces the time later GETs wait on their connections without starving reclamation or increasing write refusals. Keep both barriers, check all final versions, and include repeated untraced controls. Even removing all observed owner queue time from every exchange left too many misses in every trace. Separate client and storage hosts remain essential to explain residual delays and to test whether the pattern transfers to the [original virtual SSD workload](remote-ssd.md#what-caused-the-47-ms-tail).

## How to read the comparison

The [driver](../ci/versioned_queue.py) runs inside one isolated Linux VM on a shared Mac. It uses a native four-owner server, the same Linux client throughout and no published ports. Each 60-second schedule has 16,000 arrivals/s on 16 persistent mutual TLS connections with two polling workers. Each connection owns all versions of its keys. The exact sequence contains 815,808 GETs and 144,192 durable SETs. The 256-byte keys and 8 KiB values follow the [versioned workload](versioned-pair.md#eight-one-minute-schedules). The hot set contains 512 of 8,192 keys and receives 90% of the draws. This is a small, skewed, partially cached working set.

Each run uses a fresh 128 MiB of temporary RAM behind four NVMe/TCP controllers on one SPDK target. The protected cache totals 16 MiB for 96 MiB of live extents. The trigger is 93%. Owners run on CPUs 2, 4, 6 and 8, the target on CPU 1 and the client workers on CPUs 10 and 11. The guest CPU numbers do not guarantee physical isolation. The client preloads version zero. It then numbers each SET by scheduled slot and compares the whole GET payload against the last acknowledged version for that key.

The default leaves [resuming queued reads](independent-gets.md#reading-during-maintenance) off. Advance sets `--resume-gets maintenance`. It can issue eligible GETs during cleaning and foreground publication, including a bounded search behind a blocked queue head. A mutation that may affect a read still blocks it. The mode uses a read depth of eight and inspects at most 15 additional entries per publication or cleaning slice. Ordinary asynchronous overwrite checks remain enabled in both policies. Neither policy enables the extra scan during probes. The option also affects incoming reads during publication, so this comparison cannot isolate the effect of a behind-head search by itself.

The second half reverses the order of the first. Compare neighboring pairs within each recording mode. Untraced minutes use the ordinary server with NVMe command counters. Traced minutes use the request recorder on the test server plus the owner timeline, which replaces those counters. The client records socket visits and transfers only in the traced runs. Use the untraced pairs to judge latency and the traces to locate waits. Tracing consumes CPU and memory. Each run starts fresh, and a small number of pauses can dominate cumulative queue time.

After the client drains and cleaning settles, we stop the server with SIGKILL, restart the target, reopen the same files without a cache and verify every final payload using an independent schedule replay. These runs check acknowledged versions after process loss. They leave hardware power interruption, physical media wear and full population open. [Seastar remains a single-owner comparison](protect-cache.md). A multicore runtime choice needs equivalent hardware results.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with at least 12 guest CPUs. Keep about 1.2 GiB free for the raw request, owner and client files in addition to the build. The directory is private. No storage devices or host network access are needed.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash -ec '
    cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/build -j3 --target towerd towerd_expiry latency
  '
docker run --rm --init --network none --shm-size=2g \
  -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
  -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
  towerdb-allocator python3 -B /src/ci/versioned_queue.py /out/input
python3 -B ci/versioned_queue_report.py --pack "$out/input" "$out/results"
```

The [reporter](../ci/versioned_queue_report.py) checks the request and completion markers, groups shared publications, verifies that the cleaner and foreground phases are disjoint, and checks every queue duration against the [independent endpoint calculation](versioned-pair.md#what-the-clocks-measure). Read totals must match the target. Every foreground or cleaner publication must have both flush completions. The [archive](results/versioned-queue) retains the summaries, raw input hashes, executable hashes, example exchanges and counts per scheduled second. Replaying individual commands requires the raw files. Reproduce the tables and check the archive with these commands.

```sh
python3 -B ci/versioned_queue_report.py
python3 -B tests/versioned_queue.py
```
