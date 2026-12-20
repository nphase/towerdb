# Which command started the queue?

**Queues starting with SET accounted for 94.69% of GET waiting across 12 uncached cloud minutes.** Giving the first exchange in each queue zero duration for its followers removed 98.61% of cumulative waiting in replay. Yet even after removing **all** waiting for prior replies, 8,969,978 of 9,792,000 GETs still missed 250 µs. The uncached service time needs a separate improvement.

The [original 47.25 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) has no individual client timings. The [surviving records](ssd-staging.md#before-the-write-reached-its-owner) show two SETs already more than 50 ms late before the client could send them. The measurements here come from **later** runs. They show how to isolate the first delay in a repeat. They cannot identify the original trigger.

## What changes in replay

A connection allows one exchange at a time. An exchange starts a new queue if its preceding reply finished by its due time. Keep that first command until a reply again finishes by the next due time. This can cross any number of reporting windows. For each command define

```text
ready   = max(scheduled arrival, previous verified reply)
wait    = ready − scheduled arrival
service = verified reply − ready
```

Service includes client dispatch after the connection is free, the round trip, and verification. A GET can have a long service time even with no prior reply outstanding. Only GETs contribute to the wait totals below. They count once each, including on misses. Time adds across requests and can exceed the elapsed minute.

- **First exchange removed** gives the queue's first command a replay finish equal to its scheduled time. Keep its own measured GET latency when scoring that GET. For each subsequent command, take the later of its scheduled time and the previous replay finish, then add its measured service. Keep the original queue boundary even when the replay empties sooner.
- **No prior waiting** scores each GET at its own measured service. All waiting inside the server and other measured costs remain.
- Both calculations hold future service fixed. They cannot predict how a real change to request timing would affect writes, batching, expiry, scheduling or device contention. Neither changes admission or the durability guarantee.

The [recordings](results/queue-origins.jsonl) cover 17,280,000 exchanges over persistent mutual TLS, including 14 remote virtual SSD minutes and four local VM minutes. Each minute scheduled 16,000 commands per second, 85% GETs and 15% durable SETs on 20 connections. The recorder ran offline on the saved files. The tables combine counts and durations across each group. Percentile ranges are the minimum and maximum of individual minutes. No percentiles were averaged.

| Recordings in file order | Minutes | GET wait, s | Wait in queues starting with SET | Wait left after removing first | Observed GET p99, µs | First removed, µs | No prior waiting, µs |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1–6, [maintenance](maintenance-queue.md) and [write timing](ssd-commands.md) | 6 | 180.338 | 94.98% | 1.42% | 1,794.0–1,845.2 | 593.9–624.6 | 587.8–614.4 |
| 7 and 10, [two pages](descriptor-rotation.md) | 2 | 48.029 | 94.55% | 1.53% | 1,521.7–1,546.2 | 749.6–756.7 | 742.4–749.6 |
| 8 and 9, [512 pages](descriptor-rotation.md) | 2 | 9.565 | 91.48% | 0.67% | 800.8–816.1 | 702.5–709.6 | 701.4–708.6 |
| 11 and 14, [cache disabled](resident-reads.md) | 2 | 8.360 | 92.90% | 0.65% | 743.4–775.2 | 665.6–676.9 | 665.6–676.9 |
| 12 and 13, [fully resident](resident-reads.md) | 2 | 0.050 | 27.53% | 0% | 227.1–235.8 | 227.1–235.8 | 227.1–235.8 |
| 15–18, [shared local VM](host-progress.md) | 4 | 18,893.245 | 24.77% | 97.03% | 139,198.5–445,644.8 | 131,989.5–433,061.9 | 779.3–1,151.0 |

On the 12 uncached cloud runs there were 332,613 GETs waiting for a previous reply. Of 246.291 cumulative seconds waiting, 233.218 s were in queues started by SET. Measured misses numbered 8,987,921. The first replay left 8,970,156 and the second 8,969,978. In the shared VM, shortening the first exchange left **97% of waiting intact**. Several commands within a single queue could stop making progress. The two environments require different follow-up tests.

## Storage writes during the first exchange

The [client and server join](../ci/queue_origins.py) matches connection and sequence, keeping the two clocks separate. For recordings 1–6, 66.58% of GET waiting occurred in queues where the first command spent a majority of its elapsed time waiting for issue on the storage owner. Another 28.07% began with a command spending a majority in the descriptor stage. These are shares of **waiting attributed to the queue's first command**. They are not percentages of device utilization or time spent directly inside a stage.

The [callback comparison](../ci/queue_writes.py) goes further in recordings 5–14. The SPDK recorder kept writes lasting at least 250 µs. On the first command's owner, intersect each earlier descriptor submission through callback with time from local entry or remote dequeue to issue. Count the command's own descriptor from submission through callback, clipped to issue or later. Match each callback to a foreground group or a cleaning or expiry slice using its server timestamps. Shared write groups count once. Never count work on a different owner. A slow interval may include time until the next completion check.

Require the sum of those non-overlapping intervals, **shortened by 5%**, to exceed half of the first command's entire scheduled latency. Credit that queue's subsequent GET waiting to the dominant type. Combined means the sum qualifies but no individual type does. The last column independently repeats the test using only writes with no gap of 50 µs or greater between completion checks. It overlaps the other columns.

| Recording | Descriptor positions | Own SET | Previous SET | Cleaning | Expiry | Combined | Frequent checks only |
|---|---:|---:|---:|---:|---:|---:|---:|
| 5, write timing | 2 | 28.0605% | 18.5575% | 28.1694% | 1.3761% | 4.7054% | 80.3316% |
| 6, write timing | 2 | 27.5483% | 18.8315% | 27.9146% | 1.3640% | 5.1456% | 80.4556% |
| 7, rotation trial 1 | 2 | 14.5485% | 3.8441% | 12.9737% | 0.4172% | 11.6307% | 43.1707% |
| 8, rotation trial 2 | 512 | 0% | 0% | 0% | 0% | 0% | 0% |
| 9, rotation trial 5 | 512 | 0.0029% | 0% | 0% | 0% | 0% | 0.0029% |
| 10, rotation trial 6 | 2 | 15.6705% | 5.5682% | 13.4493% | 0.7687% | 11.2507% | 46.4346% |

Compare **7 with 8** and **9 with 10**. Recording 9 retained 142,897 ns of qualifying GET waiting out of 4,944,835,679 ns. The other four later cache comparisons had no qualifying waiting. The roughly 80% shares for 5 and 6 are a separate experiment. The observed reduction in wait with rotation supports an independent physical comparison using both barriers. Power-cut validation of rotated sets is still required. For the residual GET cost, measure [owner delay, handoffs, the actual read and response](read-path-budget.md) on a working set larger than RAM.

The [per-descriptor replay](descriptor-impact.md) clips callbacks at 250 µs, follows their overlap across clients and checks how far shortening the first exchange can propagate. Both writes and cleanup affected multiple connections.

The [per-exchange count](commit-chain.md) separates SETs that encountered one slow descriptor from SETs that encountered several. It also checks how much waiting remains after shortening only the first callback.

## Live check

The same recorder ran during four [early overwrite checks](early-probes.md#scheduled-8515-workload) with a 120 µs read delay on an isolated SPDK NVMe/TCP RAM target. The Linux VM shared its host with other work, including replay on saved recordings. These are functional checks of the recorder, ordering and recovery. No dedicated scheduling or physical NVMe was available. All 3,840,000 commands completed, including 576,000 writes. All 31,280 final key states matched after four server kills and cold reopens with the storage process powered. Each run reused the same 7,820-key schedule. All 240 seconds missed the target.

The three p99 columns are milliseconds. The last columns refer to the read with the largest wait for an earlier reply. Earlier count includes the first exchange through the one immediately preceding that read. Longest service excludes time waiting on an earlier reply.

| Mode | GET p99 | First removed | No prior waiting | Earlier count | First service, ms | Longest earlier service, ms | Peak wait, ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Drain 1 | 161.481 | 151.781 | 1.702 | 610 | GET 2.034 | SET 123.558 | 242.141 |
| Early 1 | 183.239 | 168.821 | 1.108 | 107 | GET 15.807 | SET 68.620 | 338.518 |
| Early 2 | 18.874 | 13.664 | 1.253 | 26 | GET 6.383 | SET 49.700 | 174.058 |
| Drain 2 | 244.580 | 195.035 | 1.321 | 176 | SET 91.166 | SET 94.163 | 362.296 |

For example, the first queue above started at slot 772,313 on connection 13, the longest earlier exchange was slot 772,433, and slot 784,513 waited 242.141 ms. The queue crossed the one-second window boundary. The [four summaries](results/docker-queue-origins.jsonl) retain all three witnesses, the client ledger digest and the queue file digest. Results changed direction between pairs. Keep early probes off by default.

## Recording and checking a run

For a completed streaming log without this recording, [bound the p99 using aggregate counters](ssd-waits.md) with `tools/stream_check.py --wait-bounds`. That calculation can bound the effect of removing all prior waits. It cannot identify which command started a queue.

Pass `--queue-origins FILE` immediately after the window option in an existing `latency --churn-ms` command. The new file must not exist. The normal client output and reply verification are unchanged. The reporter consumes measurements already produced by the client. There are no additional clock samples or socket requests. With `--windows` or `--windows-gaps`, reporting runs after the last reply. With `--windows-stream`, the reporter flushes one group of rows before publishing each completed window. A slow output device can slow reporting. Queue overflow or write failure fails the run. Budget file space and keep recording off for matched controls.

For [separate hosts](remote-ssd.md#procedure), add `--queue-origins "$NEW_DIRECTORY"` to the **client** invocation of `ci/cycle_wire.py`. Use a fresh directory whose parent exists. The client checks every scheduled second, counts, waiting time and GET p99 against its normal report. It also recomputes the operation, due time and physical connection for each recorded event from its slot. For split streams, the checker uses the scheduled key to identify the connection. Each refusal must match the client ledger by second and connection. A recorded SET marked as refused must match the exact slot. It retains files named for each trial on that host. Keep them alongside the matching server reports. No new fields travel on the control connection.

The [recorder](../tools/queue_origins.hpp) uses one fixed-size state per physical connection and three fixed histograms for the whole run. The **additional** storage in memory does not grow with duration. Streaming remains the choice for long runs. The JSONL output grows by one row per connection per second, plus one final summary. The four live files were 372–415 KiB each. An interrupted or rejected run must never be treated as a successful benchmark solely because its file exists.

- Each second uses one-based window numbers and zero-based lane numbers. Counts separate successful SETs, refused SETs and GETs. `blocked` counts GETs with positive wait. `wait` and `replay_wait` are cumulative nanoseconds. `set_wait` counts time in queues started by a successful SET. `late`, `replay_late` and `solo_late` use the exact 250,000 ns threshold.
- `peak` is empty if no GET waited. Otherwise it gives the number of earlier exchanges, remaining wait in replay, first exchange, longest earlier service and the GET with maximum wait. Ties keep the earliest. Each exchange gives slot, operation (G, S or R for a refused SET), due, ready, dispatch and finish, all times in nanoseconds from the client start. Slot and lane are distinct when 40 or 60 sockets split the 20 logical streams. A peak identifies the queue to investigate. The file does not retain every intervening request.
- Require the last summary row and a successful workload, ledger and recovery check. The summary contains the second count, connection count, GET count and the three histogram p99s in nanoseconds. For full server attribution preserve the request and owner recordings. They are separate from this client file.

### Reproduce

From a configured build, check the saved evidence with

```sh
cmake --build build --target latency queue_replay
python3 -B tests/queue_origin_results.py ./build/queue_replay
python3 -B ci/queue_origins.py --results docs/results/queue-origins.jsonl
python3 -B ci/queue_trial_report.py --results docs/results/docker-queue-origins.jsonl
```

For a single complete 20-connection client recording with individual CLIENT rows, pass the exact rate and duration. For the private collection, use folders 1 through 18 in the order of the [trace list](../ci/exchange_bounds.py). Each contains `client`, `requests.bin` and, for trials with recorded callbacks, `observers.bin`. The collector verifies hashes, reconciles each window, and checks replay independently. The independent method bounds time saved by the smallest measured wait since the first exchange. It recomputes both percentiles by sorting the results.

```sh
./build/queue_replay 16000 60 queue.jsonl < client
python3 -B ci/queue_origins.py --collect "$RAW" > summaries.jsonl
cmp summaries.jsonl docs/results/queue-origins.jsonl
```

To repeat the live check, follow the [isolated Docker setup](early-probes.md#reproduce) with a fresh output directory and private loopback. Run from a writable Linux build directory.

```sh
TOWER_QUEUE_ORIGINS=1 bash /src/ci/stall.sh early-delay
python3 -B /src/ci/queue_trial_report.py --collect /out > /out/summary.jsonl
python3 -B /src/ci/queue_trial_report.py --results /out/summary.jsonl --logs /out
```

In the same isolated image, build `towerd`, `latency`, `latency_scratch` and `queue_replay`. Run [the integration test](../tests/queue_wire.py) with `python3 -B /src/tests/queue_wire.py`. Each six-second pass starts a fresh four-owner file server on loopback port 6502 with mutual TLS and AUTH.

- The client runner verified 96,000 commands, rejected a changed window and refused to replace a prior recording.
- Three more passes used `--windows-gaps`, `--windows-local` and `--windows`. The client saved the live report and printed all 288,000 individual exchanges. Replaying those exchanges reproduced all 360 connection windows and three summaries byte for byte. Enable owner tracing on the server for this comparison. Without it, the server rejects the trace command before the timed traffic starts.

These are client checks. They contribute no storage recovery trials. Changing the first recorded GET to a SET in a copy of one local minute initially passed the check against window totals. The schedule check now rejects that edit. Rechecking all 18 replays and four live captures left the published results unchanged.

The [stream tests](../tests/stream_client.py) cover refusal, delayed completion across seconds and 20, 40 and 60 connections. The [replay tests](../tests/queue_origin_results.py) reschedule each history independently and check ties, truncation, duplicate input, overwrite protection, timing boundaries and callback attribution.
