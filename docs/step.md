# Checkpoint timing on an already crowded bank

The [maximum-record test](fill.md) showed that a bank with 84.4% live occupancy ran out of space for SETs before the copy finished. The first cleaning threshold is 75%. After a successful switch, the replacement bank can already be above that threshold. Immediately recopying unchanged data would produce writes even when the server is idle.

## Trigger

The [engine](../src/engine.cpp) waits for new data to use part of the free space in that case. The new `--checkpoint-step-pct` option controls the fraction. The default 50 preserves the original half-space delay. The range is 1 through 50, with a minimum advance of one page. For example, with 1,200 free pages, the default waits for 600 more pages of appends, about 200 maximum-size SETs. A setting of 10 waits for 120 pages, about 40 SETs. Both continue to reserve a page for deletion on the active bank.

The option applies after a switch at or above the threshold. It leaves the first automatic trigger, manual requests, copy budget, publication sequence and disk format unchanged. The delay is local to the running engine. Reopening a crowded bank can trigger cleaning again. INFO exposes `checkpoint_step_pct` for both workers and reactors.

## Experiment

Each policy gets two uniform and two hot-key passes at 16,000 scheduled operations/s for 12 seconds. The [fixture](../ci/fill_trial.py) uses 2,304 binary 256-byte keys, 8 KiB values, a 64 MiB RAM-backed NVMe/TCP namespace, durable publication, one native reactor, 16 authenticated clients and the same 85/15 schedule as the [live-fill trial](fill.md#test-design). Deferred mirrors, work budgets and asynchronous checkpoint reads stay on. The step order is 50, 25, 10, 10, 25, 50. Every run checks the client refusal count against INFO and reopens after a process kill.

The last two case fields identify the step percentage and pass. Latency columns in µs start at scheduled arrival and include successful commands only. Good ops/s excludes refused SETs and includes drain. CPU is server time per attempt including preload. Min free is measured at successful switches. SETs left subtracts the deletion reserve. WA is the engine bytes written per logical byte of successful SETs, including metadata and preload.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-50-1 | 233.2 | 435.7 | 402.9 | 21,030 | 7,848 | 184,149 | 15,346 | 55.07 |
| 2304-uniform-25-1 | 305.2 | 633.9 | 514.6 | 22,627 | 6,251 | 185,748 | 15,479 | 58.88 |
| 2304-uniform-10-1 | 107,741.2 | 125,435.9 | 1,041.4 | 23,130 | 5,748 | 186,251 | 15,521 | 61.60 |
| 2304-uniform-10-2 | 315.4 | 588.8 | 506.4 | 23,886 | 4,992 | 187,007 | 15,584 | 61.35 |
| 2304-uniform-25-2 | 293.4 | 2,306.0 | 510.0 | 22,797 | 6,081 | 185,916 | 15,493 | 58.88 |
| 2304-uniform-50-2 | 252.9 | 975.9 | 460.8 | 21,061 | 7,817 | 184,182 | 15,349 | 55.33 |
| 2304-hot-50-1 | 42,139.6 | 64,159.7 | 441.3 | 20,429 | 8,449 | 183,550 | 15,296 | 55.38 |
| 2304-hot-25-1 | 278.5 | 494.1 | 462.8 | 22,668 | 6,210 | 185,790 | 15,482 | 58.88 |
| 2304-hot-10-1 | 297.0 | 575.5 | 485.4 | 23,908 | 4,970 | 187,028 | 15,586 | 61.35 |
| 2304-hot-10-2 | 359.9 | 5,365.8 | 553.0 | 23,548 | 5,330 | 186,669 | 15,556 | 61.35 |
| 2304-hot-25-2 | 136,839.2 | 170,917.9 | 719.9 | 22,182 | 6,696 | 184,923 | 15,429 | 58.98 |
| 2304-hot-50-2 | 246.3 | 579.6 | 431.1 | 21,220 | 7,658 | 184,342 | 15,362 | 55.07 |

| Case | Switches | Aborts | Min free pages | SETs left | Mirrored | Deferred | Shadow pages | Total pages written | WA |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-50-1 | 56 | 0 | 1 | 0 | 2,893 | 7,862 | 402,405 | 495,797 | 10.28 |
| 2304-uniform-25-1 | 68 | 0 | 1 | 0 | 6,065 | 11,112 | 488,130 | 587,922 | 11.41 |
| 2304-uniform-10-1 | 75 | 0 | 1 | 0 | 8,231 | 12,805 | 543,006 | 644,817 | 12.26 |
| 2304-uniform-10-2 | 76 | 0 | 1 | 0 | 8,494 | 13,225 | 556,641 | 661,477 | 12.22 |
| 2304-uniform-25-2 | 68 | 0 | 1 | 0 | 6,102 | 11,196 | 494,232 | 594,704 | 11.46 |
| 2304-uniform-50-2 | 56 | 0 | 1 | 0 | 2,880 | 7,893 | 400,473 | 493,989 | 10.23 |
| 2304-hot-50-1 | 56 | 0 | 1 | 0 | 3,085 | 7,365 | 396,249 | 487,237 | 10.37 |
| 2304-hot-25-1 | 69 | 0 | 1 | 0 | 6,525 | 10,651 | 499,695 | 599,652 | 11.62 |
| 2304-hot-10-1 | 79 | 0 | 1 | 0 | 9,411 | 12,343 | 574,203 | 679,130 | 12.53 |
| 2304-hot-10-2 | 77 | 0 | 1 | 0 | 9,063 | 12,340 | 564,354 | 667,839 | 12.50 |
| 2304-hot-25-2 | 67 | 0 | 1 | 0 | 6,438 | 10,429 | 488,214 | 586,225 | 11.58 |
| 2304-hot-50-2 | 57 | 0 | 1 | 0 | 3,147 | 7,705 | 409,830 | 503,983 | 10.36 |

## Tradeoff

| Step | SETs refused out of 115,512 | Refusal rate | Switches | Aggregate WA |
|---:|---:|---:|---:|---:|
| 50% | 31,772 | 27.5% | 225 | 10.31× |
| 25% | 25,238 | 21.8% | 272 | 11.52× |
| 10% | 21,040 | 18.2% | 307 | 12.38× |

Switching from 50% to 10% reduced refusals by 33.8% and increased aggregate engine write amplification by 20.1%. Every policy reached the last reserved page. No aborted destination copies or queue rejections occurred. The server and client agreed on all 78,050 refusals. There were 2,225,950 successful timed requests.

Keep 50% as the default. The other steps still refused more than one in six scheduled SETs and used more CPU and page writes. Each setting also had one pass above 40 ms GET P99. Neither of the two runs with sub-250 µs GET P99 accepted all writes. The next comparison should reduce how long the copy takes while holding the step fixed. The [sparse scan](sparse.md) and destination I/O are separate variables to measure.

## Recovery

All 27,648 values matched after killing and restarting the server across these twelve trials. The [engine test](../tests/engine.cpp) checks the first trigger, exact page progression, one-page minimum and idle behavior over three switches at four settings. The [fault test](../tests/crash.cpp) exercises bank reuse at 24 of 31 live pages. It preloads six one-page and six three-page extents, publishes a first copy, then commits the exact number of overwrites needed to start the next copy. Across three settings, nine torn-write lengths and fifteen interruption boundaries, 405 simulated cuts and 27 completions recovered all twelve values with the default step. These checks cover ordering in the simulator and process recovery on the RAM target. Physical power loss remains untested.

## Reproduce

Use the [same SPDK image and CPU allocation](fill.md#reproduce) as the first comparison. The [retained rows](results/docker-step.jsonl) include the setting and server-side count on every pass.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh step
python3 -B ci/fill_report.py "$out" --step --save "$out/summary.jsonl"
python3 -B ci/fill_report.py docs/results/docker-step.jsonl --step
```
