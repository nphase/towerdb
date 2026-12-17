# Skipping vacant positions with a nearly full bank

The [earlier burst](sparse.md#write-burst) with 512 live keys avoided refusals when the checkpoint cursor could pass empty positions ahead of each copy window. The [checkpoint timing comparison](step.md) still refused many writes with 2,304 live keys, even when starting the copy earlier. Here we keep the 50% step fixed and measure the scan alone.

The [fixture](../ci/fill_trial.py) and [error accounting](fill.md#test-design) are unchanged. Each run uses a single native owner on a new 64 MiB RAM-backed SPDK NVMe/TCP namespace. There are 2,304 binary 256-byte keys with 8 KiB values. Each record takes three pages. Live records occupy 84.4% of one bank, but just 22.5% of the 10,240 index positions. Each client run uses 16 authenticated sockets and the same 85/15 mix for 12 seconds at 16,000 scheduled operations/s. Hot directs 90% to 128 keys.

Each block runs window, skip, skip and window. Window scans four positions per slice. Skip first passes up to 64 consecutive vacant positions and then scans the same bounded window. Both use deferred mirrors and asynchronous reads. Every accepted SET requires its own data flush, descriptor update and final flush.

## Results

Latency starts at scheduled arrival and is reported in µs for successful requests. In window counts successful replies by the deadline. Good ops/s includes drain. CPU is server time per attempt with preload. Skipped counts index positions passed ahead of the window. Source reads counts checkpoint device reads. SETs left subtracts the deletion reserve from minimum free space at publication and counts how many more three-page appends would fit. WA is the ratio of engine bytes written to logical bytes of successful SETs, including preload.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-window-1 | 233.7 | 452.1 | 402.4 | 21,035 | 7,843 | 184,156 | 15,346 | 55.33 |
| 2304-uniform-skip-1 | 303.1 | 4,018.2 | 522.2 | 22,251 | 6,627 | 185,371 | 15,448 | 54.97 |
| 2304-uniform-skip-2 | 295.9 | 1,175.6 | 508.4 | 21,925 | 6,953 | 185,046 | 15,420 | 54.81 |
| 2304-uniform-window-2 | 261.4 | 883.7 | 460.8 | 21,078 | 7,800 | 184,198 | 15,350 | 55.27 |
| 2304-hot-window-1 | 256.5 | 801.8 | 454.1 | 21,040 | 7,838 | 184,161 | 15,347 | 55.17 |
| 2304-hot-skip-1 | 314.4 | 703.5 | 544.8 | 22,096 | 6,782 | 185,217 | 15,435 | 54.81 |
| 2304-hot-skip-2 | 5,846,859.8 | 5,888,802.8 | 5,779,750.9 | 15,172 | 13,706 | 107,902 | 11,326 | 77.97 |
| 2304-hot-window-2 | 551,551.0 | 566,231.0 | 453,509.1 | 12,395 | 16,483 | 175,514 | 14,626 | 64.18 |

| Case | Switches | Aborts | Min free pages | SETs left | Skipped | Source reads | Mirrored | Deferred | Shadow pages | Total pages written | WA |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-window-1 | 56 | 0 | 1 | 0 | 0 | 131,244 | 2,904 | 7,858 | 402,435 | 495,847 | 10.28 |
| 2304-uniform-skip-1 | 61 | 0 | 1 | 0 | 303,523 | 140,520 | 3,387 | 7,983 | 431,709 | 529,990 | 10.44 |
| 2304-uniform-skip-2 | 59 | 0 | 1 | 0 | 298,003 | 137,946 | 3,287 | 7,912 | 423,684 | 520,659 | 10.39 |
| 2304-uniform-window-2 | 57 | 0 | 1 | 0 | 0 | 131,306 | 2,895 | 7,867 | 402,597 | 496,182 | 10.26 |
| 2304-hot-window-1 | 57 | 0 | 1 | 0 | 0 | 132,531 | 3,168 | 7,539 | 407,079 | 500,512 | 10.37 |
| 2304-hot-skip-1 | 60 | 0 | 1 | 0 | 302,159 | 139,851 | 3,463 | 7,797 | 429,927 | 527,587 | 10.46 |
| 2304-hot-skip-2 | 41 | 0 | 1 | 0 | 204,023 | 94,440 | 1,908 | 5,924 | 289,038 | 358,983 | 9.94 |
| 2304-hot-window-2 | 33 | 0 | 1 | 0 | 0 | 76,008 | 1,307 | 5,139 | 231,939 | 290,768 | 9.57 |

| Case | Dispatch P99 µs | RTT P99 µs | GETs blocked | Share of total GET time blocked | Drain ms |
|---|---:|---:|---:|---:|---:|
| 2304-uniform-window-1 | 70.4 | 205.3 | 6 | 0.003% | 0.02 |
| 2304-uniform-skip-1 | 72.2 | 264.2 | 296 | 7.229% | 0.03 |
| 2304-uniform-skip-2 | 72.2 | 267.3 | 183 | 2.556% | 0.07 |
| 2304-uniform-window-2 | 73.5 | 225.0 | 152 | 2.708% | 0.04 |
| 2304-hot-window-1 | 71.6 | 224.0 | 127 | 1.090% | 0.02 |
| 2304-hot-skip-1 | 71.6 | 283.1 | 117 | 0.649% | 0.01 |
| 2304-hot-skip-2 | 5,846,859.8 | 5,906.4 | 76,841 | 99.961% | 3,742.33 |
| 2304-hot-window-2 | 550,502.4 | 3,526.7 | 69,916 | 99.419% | 0.17 |

## What changed

- All four skip runs refused fewer SETs than their corresponding controls. The total fell from 39,964 to 34,068 of 115,512 scheduled writes per policy. Switches rose from 203 to 221. Aggregate engine write amplification rose from 10.18× to 10.34×.
- All four skip runs had higher GET P99. The fastest control had a 233.7 µs GET P99 while refusing 7,843 writes. The last reserved page was reached under both policies. Leave skipping off by default.
- In the last two hot passes, GET P99 reached 5.85 s with skipping and 552 ms without it. Each connection waits for its prior verified response. Blocked time counts just the portion of a GET's wait for dispatch that overlaps this prior request. It accounted for more than 99% of cumulative scheduled GET time in each of those two runs. RTT P99 also rose, to 5.91 ms and 3.53 ms. The timestamps do not identify what first delayed each connection. Independent percentiles are never subtracted to estimate blocked time.
- The eight passes recorded 1,461,968 successes, 74,032 capacity errors, no queue rejections, no checkpoint aborts and 424 switches. The server and client agreed on every run's refusal count. After killing and reopening all eight servers, the test verified 18,432 keys. This is a process restart drill on loopback with a surviving SPDK RAM target.

The [paired repeat](refusals.md) records each refusal and the first missed arrival on every connection. The next storage change worth testing is to keep synchronous destination writes from blocking socket service. A change must still protect bank reuse, checksum failures and both publication barriers. Pair stage traces with any repeat of the large hot-key delays.

## Reproduce

Use the [SPDK image and CPU allocation](fill.md#reproduce) from the high-fill experiment. The [saved results](results/docker-scan.jsonl) include successful and refused samples and both hot outliers.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh scan
python3 -B ci/fill_report.py "$out" --scan --save "$out/summary.jsonl"
python3 -B ci/fill_report.py docs/results/docker-scan.jsonl --scan
```
