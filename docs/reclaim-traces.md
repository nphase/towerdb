# Following a GET through asynchronous cleaning

**The main opportunity is to shorten the relocation write interval.** In four wall-clock runs, 76.9% of late GET queue time overlapped reclamation. Relocation writes accounted for 51.7% of that overlap. They were also the largest contributor in both sets of runs with CPU samples. The [follow-up](coalesce.md) compares separate and contiguous submissions. They do not measure raw device latency.

## Measurement boundaries

The [native owner](../src/reactor.hpp) records one row per asynchronous reclamation publication after the first marked request. Each row identifies the owner, generation, number of extra slices already started in the current turn, pages retired and pages moved. It records wall time on a monotonic clock and optionally the owner's thread CPU clock. Add `--trace-capacity` to the [asynchronous circular log options](async-reclaim.md#ordering-and-resource-bounds) on the single-owner server and use the matching client mode. Add `--trace-reclaim-cpu` on the server for CPU samples. Leave both flags off when measuring uninstrumented performance.

The [recorder](../src/request_trace.hpp) preallocates 65,536 reclamation rows in ordinary tracing or 262,144 with capacity tracing. It only reserves this space when tracing the asynchronous cleaner. It reads the clocks at phase changes. A poll without progress adds no row. The server emits `RECLAIM` rows, a `RECLAIM_END` count and the existing overflow indicator on orderly shutdown. These rows cover elapsed time from planning to retirement. The existing `MAINT` timer only surrounds an invocation of maintenance and can end as soon as the owner submits a read. Adding the two series would double count work.

| Interval | Begins | Ends |
|---|---|---|
| plan | Owner selects the slice | Source submissions complete |
| source | Last submission | Last source consumed, including copies into owned buffers |
| drain | Sources available | Earlier GET plans drained |
| stage | Owner has exclusive use of the index | Decoding, liveness checks, staging and first write or flush submission complete |
| data | A relocation write has been submitted | Its completion and submission of the next write or first flush |
| flush | First flush submitted | Alternate descriptor submitted |
| descriptor | Descriptor submitted | Final flush submitted |
| final | Final flush submitted | Completion, generation update and retirement |

These are owner-observed intervals. They include time in other foreground work, socket polls and scheduling while a request is outstanding. The device does not report its own service time here. The owner also spends CPU polling an outstanding command. Each CPU sample follows its wall sample, so an individual CPU delta can slightly exceed its wall delta. A zero CPU column in the raw log means CPU sampling was disabled for that run.

## Joining requests

The [report](../ci/reclaim_report.py) pairs requests by connection and sequence in the same Linux clock namespace. A late GET takes at least 250 µs from scheduled arrival to client verification. The first table of late requests assigns each to its largest interval. Prior reply measures how long the connection was still busy past the scheduled arrival. Other dispatch covers the remaining delay before the client starts sending. To admission includes transport, parsing and scheduling before the owner admits the request. Queue ends when the owner issues the GET. Prepare, read and encode cover work up to submission, observation of the read and preparation of the reply. An inline GET records the entire execution in prepare. Output and return split the time after the reply is ready at the earlier of server send completion and client verification.

For the worst scheduled GET, the report walks backward on the same connection until the preceding reply arrived before the next request was due. That first command is a place to investigate. Its largest interval need not explain the whole chain.

The queue table sums time for each late GET separately. Several clients can wait during one wall interval. Cleaner overlap and foreground SET overlap are disjoint because each owner has one writer. Other queue time includes waiting for a turn between publications. Poll gap overlap counts only time in intervals of at least 250 µs between returning from a socket poll and entering the next one. This can overlap queue time. The stage table sums the corresponding intervals across all traced runs in the group. CPU at max belongs to the same observation as the maximum wall time.

## Controls and detailed tracing

The [first comparison](results/docker-span.jsonl) used the [same 32 MiB workload](async-reclaim.md#paired-load-at-844-physical-fill) with the latest bounded cleaner. Each distribution ran plain, traced, traced and plain. Traced runs measured both clocks. Every trial scheduled 192,000 authenticated requests with 256-byte keys and 8 KiB values. Untraced runs ended with SIGKILL. Traced runs shut down cleanly to dump the log. All checked every one of the 2,304 keys on restart. The client reused each key's payload. The [separate versioned checks](async-reclaim.md#recovery) detect stale values. The first two tables in each comparison use µs for request percentiles and ms for drain.


All eight runs accepted every write. In the four traced runs 364,917 GETs reached or exceeded 250 µs. Waiting for the previous reply was the largest single interval in 309,754 of them. The largest interval for the first command in all four worst chains was the server queue. The client and server traces together show how an early delay can affect thousands of later scheduled arrivals.

The instrumentation changed load on the owner. It spent 51.43 CPU seconds over the four traced trials versus 47.30 over their controls, including preload and client reporting before INFO. Three traced GET P99s were higher than their controls. The hot control in the second pair was slower, at 548 ms. Do not use traced percentiles as a proxy for uninstrumented service.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-plain-1 | 6,144.0 | 14,401.5 | 8,601.6 | 28,878 | 0 | 191,998 | 16,000 | 59.55 |
| 2304-uniform-trace-1 | 1,098,907.6 | 1,161,822.2 | 1,098,907.6 | 28,878 | 0 | 179,632 | 15,106 | 64.85 |
| 2304-uniform-trace-2 | 272,105.5 | 312,475.6 | 277,348.4 | 28,878 | 0 | 191,997 | 16,000 | 60.83 |
| 2304-uniform-plain-2 | 4,415.5 | 10,551.3 | 6,381.6 | 28,878 | 0 | 191,999 | 16,000 | 58.88 |
| 2304-hot-plain-1 | 16,760.8 | 37,945.3 | 20,086.8 | 28,878 | 0 | 191,999 | 16,000 | 61.81 |
| 2304-hot-trace-1 | 2,776,629.2 | 2,894,069.8 | 2,776,629.2 | 28,878 | 0 | 171,927 | 12,923 | 76.79 |
| 2304-hot-trace-2 | 98,828.3 | 116,916.2 | 103,153.7 | 28,878 | 0 | 191,998 | 16,000 | 62.22 |
| 2304-hot-plain-2 | 548,405.2 | 568,328.2 | 550,502.4 | 28,878 | 0 | 189,896 | 15,826 | 63.20 |

| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-plain-1 | 36,095 | 433,140 | 347,286 | 321 | 53 | 508,109 | 7.88 | 0.06 |
| 2304-uniform-trace-1 | 36,237 | 434,844 | 348,990 | 327 | 54 | 509,955 | 7.91 | 710.01 |
| 2304-uniform-trace-2 | 36,227 | 434,724 | 348,870 | 333 | 54 | 509,825 | 7.91 | 0.17 |
| 2304-uniform-plain-2 | 36,099 | 433,188 | 347,334 | 336 | 53 | 508,161 | 7.88 | 0.06 |
| 2304-hot-plain-1 | 45,508 | 545,886 | 460,032 | 66 | 67 | 630,268 | 9.78 | 0.04 |
| 2304-hot-trace-1 | 45,135 | 541,347 | 455,493 | 57 | 67 | 625,356 | 9.70 | 2,857.73 |
| 2304-hot-trace-2 | 44,018 | 527,970 | 442,116 | 63 | 65 | 610,862 | 9.48 | 0.22 |
| 2304-hot-plain-2 | 42,764 | 512,910 | 427,056 | 69 | 63 | 594,548 | 9.22 | 132.02 |

| Case | Source reads | Data writes | GETs admitted | GETs ready | Inline GETs | Extra slices | Early | Limit hits |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-plain-1 | 144,380 | 115,762 | 102,604 | 97,106 | 121 | 0 | 0 | 0 |
| 2304-uniform-trace-1 | 144,948 | 116,330 | 113,424 | 106,762 | 128 | 0 | 0 | 0 |
| 2304-uniform-trace-2 | 144,908 | 116,290 | 109,667 | 103,328 | 128 | 0 | 0 | 0 |
| 2304-uniform-plain-2 | 144,396 | 115,778 | 100,273 | 94,896 | 102 | 0 | 0 | 0 |
| 2304-hot-plain-1 | 181,962 | 153,344 | 125,957 | 119,954 | 43 | 435 | 435 | 0 |
| 2304-hot-trace-1 | 180,449 | 151,831 | 126,001 | 119,827 | 34 | 423 | 423 | 0 |
| 2304-hot-trace-2 | 175,990 | 147,372 | 128,856 | 123,021 | 35 | 395 | 395 | 0 |
| 2304-hot-plain-2 | 170,970 | 142,352 | 125,870 | 118,695 | 33 | 451 | 451 | 0 |

| Case | Late GETs | Prior reply | Other dispatch | To admission | Queue | Prepare | Read | Encode | Output | Return |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-trace-1 | 114,286 | 104,269 | 370 | 144 | 9,111 | 0 | 161 | 0 | 28 | 203 |
| uniform-trace-2 | 87,505 | 73,843 | 191 | 81 | 13,175 | 0 | 71 | 0 | 16 | 128 |
| hot-trace-1 | 80,237 | 64,778 | 44 | 5 | 15,375 | 0 | 15 | 0 | 4 | 16 |
| hot-trace-2 | 82,889 | 66,864 | 97 | 11 | 15,860 | 0 | 21 | 0 | 1 | 35 |

| Case | Late queue ms | Cleaner ms | Foreground SET ms | Other ms | Worst GET ms | Earlier replies | First command | Largest interval |
|---|---:|---:|---:|---:|---:|---:|---|---|
| uniform-trace-1 | 57,588.4 | 41,191.7 | 13,080.4 | 3,316.2 | 1,173.7 | 2,728 | SET | queue |
| uniform-trace-2 | 40,705.9 | 29,788.5 | 8,598.3 | 2,319.1 | 333.7 | 980 | GET | queue |
| hot-trace-1 | 54,605.9 | 41,583.2 | 10,247.5 | 2,775.1 | 2,939.1 | 2,274 | GET | queue |
| hot-trace-2 | 38,220.3 | 29,258.6 | 7,271.2 | 1,690.5 | 127.0 | 325 | GET | queue |

| Stage | Calls | Wall ms | Owner CPU ms | At least 250 µs | Max µs | CPU at max µs | Queue overlap ms | Poll gap overlap ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| plan | 161,617 | 200.6 | 184.5 | 7 | 18,511.4 | 18,516.8 | 836.1 | 23.6 |
| source | 161,617 | 6,200.6 | 6,215.4 | 434 | 19,108.0 | 19,109.0 | 24,526.7 | 133.8 |
| drain | 161,617 | 780.7 | 768.5 | 62 | 8,317.9 | 8,317.6 | 3,052.0 | 28.8 |
| stage | 161,617 | 3,409.8 | 3,426.1 | 82 | 6,986.1 | 6,992.6 | 12,735.5 | 63.6 |
| data | 531,823 | 18,773.6 | 18,763.5 | 1,380 | 33,276.2 | 33,277.7 | 72,574.5 | 417.8 |
| flush | 161,617 | 2,353.0 | 2,349.8 | 124 | 31,411.8 | 31,411.6 | 9,247.4 | 65.0 |
| descriptor | 161,617 | 2,509.3 | 2,509.2 | 139 | 10,931.1 | 10,933.0 | 9,880.8 | 46.8 |
| final | 161,617 | 2,262.6 | 2,261.7 | 122 | 14,328.0 | 14,328.4 | 8,969.2 | 53.8 |

## Cost of reading the CPU clock

The [second series](results/docker-tick.jsonl) kept tracing enabled throughout. Each distribution used wall, CPU, CPU and wall in that order. Both variants captured every cleaner boundary. Only CPU took a thread-clock sample at each boundary. Wall-only runs used 46.24 CPU seconds in aggregate versus 46.97 with CPU sampling. All four CPU-timed GET P99s exceeded the matching wall-only results. The difference varied widely. Short runs in a VM cannot isolate all causes of variability, and CPU sampling remains optional.

The four wall-only trials had 153,600 late GETs out of 652,488. Queue time was the largest interval for 77,173 and a preceding reply dominated 75,938. Only 94 had their own read as the largest interval. In the four CPU trials, 259,513 GETs were late. A preceding reply dominated 194,696. Reclamation overlapped 75.3% of queue time for late GETs in these CPU trials, and data writes accounted for 51.1% of that overlap.

The final two phase tables below separate runs with thread CPU samples from wall-only runs. A dash means no CPU sample was collected.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-wall-1 | 4,677.6 | 13,778.9 | 7,987.2 | 28,878 | 0 | 191,910 | 15,991 | 57.74 |
| 2304-uniform-cpu-1 | 506,986.5 | 534,773.8 | 508,559.4 | 28,878 | 0 | 191,996 | 15,999 | 59.80 |
| 2304-uniform-cpu-2 | 3,219.5 | 10,321.9 | 5,783.6 | 28,878 | 0 | 191,998 | 16,000 | 57.95 |
| 2304-uniform-wall-2 | 1,761.3 | 4,108.3 | 3,137.5 | 28,878 | 0 | 191,998 | 16,000 | 57.08 |
| 2304-hot-wall-1 | 9,289.7 | 33,685.5 | 13,041.7 | 28,878 | 0 | 191,996 | 15,999 | 61.76 |
| 2304-hot-cpu-1 | 211,550.2 | 244,318.2 | 215,482.4 | 28,878 | 0 | 191,994 | 15,999 | 62.07 |
| 2304-hot-cpu-2 | 14,368.8 | 38,273.0 | 17,662.0 | 28,878 | 0 | 191,996 | 15,999 | 61.91 |
| 2304-hot-wall-2 | 7,102.5 | 30,343.2 | 9,977.9 | 28,878 | 0 | 191,997 | 16,000 | 61.40 |

| Case | GC commits | Pages retired | Data pages copied or mirrored | Min free pages | Wraps | Pages written | WA | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-wall-1 | 36,089 | 433,068 | 347,214 | 363 | 53 | 508,031 | 7.88 | 6.41 |
| 2304-uniform-cpu-1 | 36,280 | 435,360 | 349,503 | 336 | 54 | 510,511 | 7.92 | 0.57 |
| 2304-uniform-cpu-2 | 36,097 | 433,164 | 347,307 | 330 | 53 | 508,132 | 7.88 | 0.06 |
| 2304-uniform-wall-2 | 36,136 | 433,632 | 347,772 | 342 | 53 | 508,636 | 7.89 | 0.17 |
| 2304-hot-wall-1 | 45,766 | 548,952 | 463,098 | 78 | 67 | 633,592 | 9.83 | 0.57 |
| 2304-hot-cpu-1 | 44,443 | 533,022 | 447,165 | 66 | 66 | 616,336 | 9.56 | 0.93 |
| 2304-hot-cpu-2 | 45,354 | 544,008 | 458,154 | 66 | 67 | 628,236 | 9.75 | 0.52 |
| 2304-hot-wall-2 | 46,280 | 555,213 | 469,359 | 75 | 68 | 640,367 | 9.93 | 0.33 |

| Case | Source reads | Data writes | GETs admitted | GETs ready | Inline GETs | Extra slices | Early | Limit hits |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-wall-1 | 144,356 | 115,738 | 96,655 | 91,065 | 91 | 0 | 0 | 0 |
| 2304-uniform-cpu-1 | 145,120 | 116,501 | 104,890 | 98,237 | 127 | 0 | 0 | 0 |
| 2304-uniform-cpu-2 | 144,388 | 115,769 | 98,610 | 92,625 | 120 | 0 | 0 | 0 |
| 2304-uniform-wall-2 | 144,544 | 115,924 | 92,878 | 87,216 | 106 | 0 | 0 | 0 |
| 2304-hot-wall-1 | 182,984 | 154,366 | 125,883 | 119,672 | 33 | 406 | 406 | 0 |
| 2304-hot-cpu-1 | 177,674 | 149,055 | 128,024 | 122,259 | 45 | 428 | 428 | 0 |
| 2304-hot-cpu-2 | 181,336 | 152,718 | 128,065 | 122,060 | 41 | 400 | 400 | 0 |
| 2304-hot-wall-2 | 185,071 | 156,453 | 123,736 | 117,180 | 49 | 371 | 371 | 0 |

| Case | Late GETs | Prior reply | Other dispatch | To admission | Queue | Prepare | Read | Encode | Output | Return |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-wall-1 | 32,631 | 13,754 | 92 | 26 | 18,681 | 0 | 32 | 0 | 4 | 42 |
| uniform-cpu-1 | 86,832 | 75,577 | 27 | 8 | 11,186 | 0 | 16 | 0 | 3 | 15 |
| uniform-cpu-2 | 32,664 | 13,489 | 76 | 41 | 18,984 | 0 | 25 | 0 | 19 | 30 |
| uniform-wall-2 | 26,307 | 7,706 | 36 | 22 | 18,492 | 0 | 26 | 0 | 4 | 21 |
| hot-wall-1 | 50,510 | 30,351 | 43 | 24 | 20,058 | 0 | 24 | 0 | 3 | 7 |
| hot-cpu-1 | 83,923 | 68,829 | 45 | 19 | 14,978 | 0 | 23 | 0 | 5 | 24 |
| hot-cpu-2 | 56,094 | 36,801 | 51 | 19 | 19,198 | 0 | 11 | 0 | 7 | 7 |
| hot-wall-2 | 44,152 | 24,127 | 31 | 17 | 19,942 | 0 | 12 | 0 | 4 | 19 |

| Case | Late queue ms | Cleaner ms | Foreground SET ms | Other ms | Worst GET ms | Earlier replies | First command | Largest interval |
|---|---:|---:|---:|---:|---:|---:|---|---|
| uniform-wall-1 | 13,725.7 | 10,433.2 | 2,777.4 | 515.1 | 30.6 | 72 | SET | queue |
| uniform-cpu-1 | 41,734.7 | 30,204.4 | 9,108.9 | 2,421.5 | 546.4 | 595 | SET | queue |
| uniform-cpu-2 | 13,870.5 | 10,575.0 | 2,783.3 | 512.3 | 22.5 | 55 | SET | queue |
| uniform-wall-2 | 11,073.4 | 8,464.7 | 2,225.6 | 383.1 | 11.0 | 12 | SET | queue |
| hot-wall-1 | 23,023.1 | 17,760.6 | 4,391.7 | 870.8 | 48.3 | 22 | SET | queue |
| hot-cpu-1 | 39,474.1 | 30,338.3 | 7,394.5 | 1,741.3 | 252.9 | 700 | GET | queue |
| hot-cpu-2 | 25,328.4 | 19,580.7 | 4,767.0 | 980.7 | 48.7 | 27 | SET | queue |
| hot-wall-2 | 20,035.3 | 15,499.3 | 3,816.6 | 719.4 | 45.9 | 20 | SET | queue |

| Stage | Calls | Wall ms | Owner CPU ms | At least 250 µs | Max µs | CPU at max µs | Queue overlap ms | Poll gap overlap ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| plan | 162,174 | 162.7 | 149.7 | 2 | 377.4 | 378.8 | 443.4 | 0.9 |
| source | 162,174 | 5,515.7 | 5,526.6 | 75 | 5,985.7 | 6,007.6 | 15,548.4 | 12.3 |
| drain | 162,174 | 618.6 | 608.4 | 15 | 15,929.8 | 15,930.5 | 1,876.6 | 19.7 |
| stage | 162,174 | 3,289.8 | 3,305.7 | 12 | 753.2 | 753.9 | 8,769.8 | 7.4 |
| data | 534,043 | 16,695.7 | 16,680.3 | 238 | 32,820.1 | 32,811.0 | 46,341.5 | 83.4 |
| flush | 162,174 | 2,067.2 | 2,061.1 | 19 | 4,031.8 | 37.6 | 5,789.3 | 6.6 |
| descriptor | 162,174 | 2,263.4 | 2,263.0 | 27 | 3,715.7 | 3,696.8 | 6,335.7 | 13.5 |
| final | 162,174 | 2,004.9 | 2,004.7 | 16 | 2,092.6 | 2,094.6 | 5,593.6 | 6.0 |

| Stage | Calls | Wall ms | Owner CPU ms | At least 250 µs | Max µs | CPU at max µs | Queue overlap ms | Poll gap overlap ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| plan | 164,271 | 82.0 | – | 0 | 88.4 | – | 130.0 | 0.0 |
| source | 164,271 | 5,328.4 | – | 2 | 431.4 | – | 9,029.6 | 0.0 |
| drain | 164,271 | 456.9 | – | 3 | 953.2 | – | 909.5 | 0.0 |
| stage | 164,271 | 3,231.7 | – | 0 | 227.0 | – | 5,177.9 | 0.0 |
| data | 542,481 | 16,100.4 | – | 25 | 738.2 | – | 26,980.1 | 1.8 |
| flush | 164,271 | 1,960.9 | – | 3 | 654.6 | – | 3,234.6 | 0.5 |
| descriptor | 164,271 | 2,156.1 | – | 1 | 378.4 | – | 3,541.5 | 0.4 |
| final | 164,271 | 1,911.6 | – | 1 | 269.3 | – | 3,154.6 | 0.2 |

## Reproduce

Use the [isolated fixture](ring.md#reproduce) with a fresh output directory for each series. The [checks](../tests/reclaim_results.py) reject missing rows, impossible times, incorrect page and operation counts, conflicting generations and damaged aggregates. Retained summaries omit the raw client and server logs. To verify the original joins or inspect individual intervals, collect new raw logs with the commands below.

```sh
for series in span tick; do
    out=$(mktemp -d)
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh "$series"
    args=()
    if [ "$series" = tick ]; then args+=(--tick); fi
    python3 -B ci/reclaim_report.py "${args[@]}" "$out" --save "$out/summary.jsonl"
    python3 -B ci/reclaim_report.py "docs/results/docker-$series.jsonl"
done
python3 -B tests/reclaim_results.py
```
