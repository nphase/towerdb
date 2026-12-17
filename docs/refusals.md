# When a high-fill bank stops accepting writes

**All 69,313 refused SETs found one free page in the active bank while a checkpoint was in progress.** TowerDB reserves that page for a deletion. Every SET in this test needs three data pages. The [earlier comparison](scan.md) counted refusals. Here the client and server agree on the exact outcome, connection and sequence of each of 1,536,000 scheduled operations.

## Experiment

The [fixture](../ci/fill_trial.py) repeats the same eight runs with tracing enabled. One pinned native owner serves a new RAM-backed SPDK NVMe/TCP namespace in a Linux ARM64 VM. Each 64 MiB namespace holds two banks of 8,191 pages each plus commit pages. The 2,304 binary 256-byte keys and 8 KiB values occupy 84.4% of one bank. Sixteen authenticated loopback connections issue 16,000 scheduled operations per second for 12 seconds. The client uses the same 85/15 stream in both distributions. Hot puts 90% of operations on 128 keys. Reads bypass the engine cache.

Window scans four index positions per checkpoint batch. Skip first passes up to 64 vacant positions. Both use a 50% step, deferred mirroring, asynchronous source reads, synchronous destination appends and both durable publication barriers for accepted SETs. These are separate runs with extra timing and logging overhead. They cannot reconstruct the onset of the earlier untraced delays.

## Observations

- Across 231,024 scheduled writes, 30.0% were explicitly refused. All 1,304,976 GETs succeeded. No queue rejection or checkpoint abort was recorded. Skipping vacant positions reduced refusals from 36,980 to 32,333. Both policies still failed admission. No trial met the scheduled GET P99 target of less than 250 µs.
- There were 428 observed periods when another maximum-size SET could not fit. The first refusal in each period preceded the next bank switch or the final observed response by a combined 28.478 seconds out of 96 seconds of scheduled load. The longest period was 592 ms. Three periods were still open at the end. No successful SET started publication between the first refusal and the next switch or end of observation.
- Across 128 connections the first request to occupy the next scheduled arrival was a GET on 95, an accepted SET on 30 and a refused SET on three. Dispatch was the largest component for 69 of these first delays, server time for 58 and the time after the server send for one. The workload is mostly reads. These counts describe the first missed arrivals and do not assign fault to the underlying operation.
- Of 387,287 GETs scheduled during observed full periods, 24,582 took at least 250 µs (6.35%). Of 917,689 scheduled at other times, 43,851 did (4.78%). In five of eight individual runs a smaller fraction of reads was late during observed full periods. The second uniform window run had 10,895 late GETs in those periods. Results vary considerably across runs, and the pooled fractions hide that variation.
- The system completed 438 switches including preload and the time before INFO. The timed client intervals contained 425 switches. Graceful shutdown flushed the traces. All 18,432 expected values matched on reopen. Each timed key uses a fixed payload. A [separate versioned recovery drill](operations.md#checking-versions-across-spdk-export-and-restore) checks for stale overwrites after process loss.

The default policy remains unchanged. The [next comparison](appends.md) isolates checkpoint destination writes. Keep the two barriers, check for canceled or stale writes before reusing a bank and compare untraced runs for successful throughput, amplification and tail latency. The observations here also justify separate measurements of client scheduling and time spent servicing sockets on dedicated cores.

## Reading the tables

Latency starts at scheduled arrival and is reported in µs. Good ops/s includes drain. CPU is server time per attempt including preload. The [page accounting](fill.md#test-design) includes preload and both banks. Full periods begin at the first refusal's ready timestamp and end after the maintenance slice that switches banks, clipped at the last client response. They exclude unobserved time between running out of space and the first refusal. The last table groups GETs by scheduled time, even if a previous request delayed transmission.

Each connection has one outstanding request and a 1 ms interval between scheduled arrivals. Peak wait measures how late a prior response was relative to the next scheduled arrival. Start walks back from the peak to the first request in that uninterrupted sequence of delays. It shows the operation and its longest measured interval. Dispatch ends when the client starts sending. Before covers the time until server admission. Server runs through the server send, clipped at client completion. After covers the remaining time until the client verified the response. These intervals share one local monotonic clock.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-window-1 | 3,166.2 | 18,907.1 | 8,503.3 | 19,525 | 9,353 | 182,645 | 15,221 | 57.85 |
| 2304-uniform-skip-1 | 2,682.9 | 14,024.7 | 2,990.1 | 20,177 | 8,701 | 183,297 | 15,275 | 57.59 |
| 2304-uniform-skip-2 | 19,497.0 | 48,889.9 | 27,197.4 | 20,470 | 8,408 | 183,591 | 15,299 | 56.46 |
| 2304-uniform-window-2 | 373,293.1 | 407,896.1 | 358,613.0 | 19,297 | 9,581 | 182,418 | 15,202 | 56.41 |
| 2304-hot-window-1 | 383.5 | 32,047.1 | 505.9 | 20,132 | 8,746 | 183,252 | 15,271 | 56.10 |
| 2304-hot-skip-1 | 346.1 | 1,454.1 | 580.6 | 21,212 | 7,666 | 184,334 | 15,361 | 55.74 |
| 2304-hot-skip-2 | 710.7 | 26,804.2 | 537.6 | 21,320 | 7,558 | 184,441 | 15,370 | 55.94 |
| 2304-hot-window-2 | 184,811.5 | 212,074.5 | 192,413.7 | 19,578 | 9,300 | 182,699 | 15,225 | 56.66 |

| Case | Switches | Aborts | Min free pages | SETs left | Skipped | Source reads | Mirrored | Deferred | Shadow pages | Total pages written | WA |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-window-1 | 52 | 0 | 1 | 0 | 0 | 119,786 | 2,261 | 7,746 | 366,132 | 453,500 | 10.05 |
| 2304-uniform-skip-1 | 54 | 0 | 1 | 0 | 268,698 | 124,390 | 2,578 | 7,696 | 380,892 | 470,870 | 10.13 |
| 2304-uniform-skip-2 | 55 | 0 | 1 | 0 | 273,673 | 126,694 | 2,646 | 7,818 | 387,993 | 479,144 | 10.18 |
| 2304-uniform-window-2 | 52 | 0 | 1 | 0 | 0 | 119,786 | 2,510 | 7,377 | 366,888 | 453,344 | 10.15 |
| 2304-hot-window-1 | 55 | 0 | 1 | 0 | 0 | 126,698 | 2,764 | 7,478 | 388,377 | 478,176 | 10.31 |
| 2304-hot-skip-1 | 58 | 0 | 1 | 0 | 288,598 | 133,608 | 3,146 | 7,701 | 410,244 | 504,366 | 10.37 |
| 2304-hot-skip-2 | 59 | 0 | 1 | 0 | 293,573 | 135,912 | 3,244 | 7,574 | 417,459 | 512,014 | 10.48 |
| 2304-hot-window-2 | 53 | 0 | 1 | 0 | 0 | 122,090 | 2,646 | 7,383 | 374,196 | 461,777 | 10.21 |

| Case | Dispatch P99 µs | RTT P99 µs | GETs blocked | Share of total GET time blocked | Drain ms |
|---|---:|---:|---:|---:|---:|
| 2304-uniform-window-1 | 2,416.6 | 849.9 | 3,732 | 44.256% | 0.02 |
| 2304-uniform-skip-1 | 1,783.8 | 905.2 | 3,846 | 34.445% | 0.10 |
| 2304-uniform-skip-2 | 18,579.5 | 594.9 | 3,222 | 76.661% | 0.03 |
| 2304-uniform-window-2 | 372,768.8 | 947.2 | 11,992 | 99.088% | 0.05 |
| 2304-hot-window-1 | 75.4 | 312.3 | 1,206 | 59.886% | 0.06 |
| 2304-hot-skip-1 | 67.6 | 317.4 | 282 | 1.899% | 0.00 |
| 2304-hot-skip-2 | 145.7 | 479.2 | 1,528 | 57.949% | 0.06 |
| 2304-hot-window-2 | 184,025.1 | 818.2 | 8,314 | 97.515% | 0.11 |

| Case | Refused while copying | One page left | Periods | Open at end | Full ms | Longest ms | GET / SET / refused first | Peak wait ms | Start |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 2304-uniform-window-1 | 9,353 | 9,353 | 51 | 1 | 3,902.9 | 125.8 | 8 / 5 / 3 | 27.0 | GET dispatch |
| 2304-uniform-skip-1 | 8,701 | 8,701 | 53 | 0 | 3,638.1 | 146.9 | 10 / 6 / 0 | 18.4 | SET dispatch |
| 2304-uniform-skip-2 | 8,408 | 8,408 | 54 | 0 | 3,442.9 | 123.3 | 13 / 3 / 0 | 58.2 | GET server |
| 2304-uniform-window-2 | 9,581 | 9,581 | 51 | 0 | 3,998.0 | 592.0 | 13 / 3 / 0 | 415.3 | GET dispatch |
| 2304-hot-window-1 | 8,746 | 8,746 | 53 | 0 | 3,557.5 | 103.7 | 13 / 3 / 0 | 34.6 | GET after |
| 2304-hot-skip-1 | 7,666 | 7,666 | 57 | 1 | 3,184.7 | 67.8 | 13 / 3 / 0 | 4.3 | GET dispatch |
| 2304-hot-skip-2 | 7,558 | 7,558 | 57 | 0 | 3,128.6 | 180.4 | 13 / 3 / 0 | 29.2 | GET server |
| 2304-hot-window-2 | 9,300 | 9,300 | 52 | 1 | 3,625.6 | 266.7 | 12 / 4 / 0 | 217.3 | GET server |

| Case | GET during full | Late | Late % | Other GET | Late | Late % |
|---|---:|---:|---:|---:|---:|---:|
| 2304-uniform-window-1 | 53,151 | 2,829 | 5.32% | 109,971 | 9,578 | 8.71% |
| 2304-uniform-skip-1 | 49,599 | 4,640 | 9.36% | 113,523 | 8,199 | 7.22% |
| 2304-uniform-skip-2 | 46,807 | 798 | 1.70% | 116,315 | 6,635 | 5.70% |
| 2304-uniform-window-2 | 54,281 | 10,895 | 20.07% | 108,841 | 2,870 | 2.64% |
| 2304-hot-window-1 | 48,304 | 494 | 1.02% | 114,818 | 2,404 | 2.09% |
| 2304-hot-skip-1 | 43,337 | 159 | 0.37% | 119,785 | 3,329 | 2.78% |
| 2304-hot-skip-2 | 42,544 | 1,760 | 4.14% | 120,578 | 3,177 | 2.63% |
| 2304-hot-window-2 | 49,264 | 3,007 | 6.10% | 113,858 | 7,659 | 6.73% |

## Reproduce

Use the [SPDK image and CPU allocation](fill.md#reproduce). The [report](../ci/refusal_report.py) checks for missing or duplicate events, inconsistent outcomes, invalid publication sequences, impossible free space, trace overflow and mismatched totals. Each run checks cumulative values, both banks, generation counts and the recovered data. The [retained summaries](results/docker-refusals.jsonl) omit the raw event streams.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh mark
python3 -B ci/refusal_report.py "$out" --save "$out/summary.jsonl"
python3 -B ci/refusal_report.py docs/results/docker-refusals.jsonl
```

Use `--trace-capacity` on both the single-reactor server and the local latency client for this experiment. The client enables the [strict capacity checks](fill.md#test-design) and requires IPv4 loopback. A verified refusal yields exit code 3 after drain. The server buffers up to 262,144 requests, 65,536 long gaps and 524,288 maintenance intervals. A FULL row records the connection lane, sequence, free pages and whether the engine was copying. The client and server both label an unsuccessful capacity-limited SET as REFUSED. The [socket test](../tests/request_trace.py) also fills a 15-page file bank with four maximum-size records and confirms a fifth cannot consume the deletion reserve. This test exercises both native and Seastar request tracing. The eight load trials use the native server.
