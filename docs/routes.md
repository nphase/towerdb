# Tracking requests between reactors

The [first multicore comparison](owners.md) found a long wait behind preceding replies on the same connection. The [group trace](../src/request_trace.hpp) follows both the socket and the storage command. It asks which part of the first blocking request was slow and how much of the later latency was inherited from earlier replies.

## Collection

Use `--trace-owners` on both the native `towerd --reactor --shards N` server and the `latency` client. Put it first on the client. This mode requires at least two owners and a loopback client. Use an isolated test with both processes in the **same monotonic clock domain**. A loopback address alone cannot establish that condition through a proxy. Use [relative intervals](stalls.md) for experiments on separate hosts.

Each authenticated timed connection claims one of 64 lane numbers for the life of the process. The preload connection has no lane. Every traced GET and SET reserves one row at the origin. Posting the job through the [inbox](../src/reactor_group.hpp) transfers the row pointer with the owned command. The storage owner finishes its timestamps before fulfilling the reply promise. The socket owner can then record receipt and the final send. Connection state and response buffers remain local to the socket owner. The [server](../src/server.cpp) holds the shared log until every worker has joined. Timed keys, values, secrets and socket addresses never appear in the trace.

This diagnostic reserves up to 262,144 request records, 65,536 gaps between polls and 65,536 maintenance intervals across the process. Preallocation keeps row addresses stable. Shared counters, extra clock calls and the larger memory footprint can affect dispatch and completion. The previous single-reactor trace keeps its 65,536 operation limit. Graceful shutdown writes both the request records and transfer metadata to standard output. Discard overflowed, incomplete or unpaired traces. Process-kill checks use the separate [recovery fixture](owners.md#forwarding-and-publication).

## Reading the timestamps

One connection allows one outstanding operation. A new arrival can fall behind its predecessor, then the following arrivals can inherit that delay even after individual round trips return to normal. At 32,000 operations/s and 16 connections, consecutive scheduled arrivals on a given lane are 500 µs apart. The client GET objective is stricter at 250 µs. A GET can miss its deadline and still leave the next slot free.

The [analyzer](../ci/route_report.py) retains the first GET at or over budget, the first GET or SET occupying the next slot, and the start of the chain with the largest inherited wait on **each** lane. The start of a chain has no predecessor still in flight at its own scheduled arrival. The analyzer checks these intervals for every traced request.

| Stage | Measured interval |
|---|---|
| Blocked | Scheduled arrival until the previous verified reply if still pending |
| Pacing | Remaining time before the client starts the request |
| Admit | Client request start through arrival at server dispatch, including socket and parsing time |
| Post | Admission to insertion under the destination inbox lock |
| Inbox | Posted job to removal under the destination lock |
| Queue | Storage owner handoff to issue, or admission to issue for a local operation |
| Prepare | Issue to submission including any wait for a free slot |
| Data | Submission until observed data completion, including owner scheduling and polling |
| Flush, descriptor, final flush | The three remaining steps of asynchronous SET publication |
| Decode | GET data completion to reply readiness |
| Release | Reply readiness until the storage owner starts fulfilling the promise |
| Return | From that handoff until the socket owner obtains the reply |
| Send | From receipt or local readiness to the final send return, clipped at client completion |
| Client | Remaining time until client verification |

Post, inbox, release and return are zero on local requests. Each request must balance from scheduled arrival to client verification. A successful send can deliver the bytes before the system call returns. Clipping avoids charging the overlap twice. The interval labeled data includes any delay in observing a completion. Separate percentiles cannot be added. The analyzer also intersects selected requests with owner-local gaps between polls and checkpoint work. Those overlaps are diagnostic and are excluded from the sum.

## Trial design

The [runner](../ci/route_trial.py) creates a fresh 512 MiB RAM-backed SPDK NVMe/TCP namespace in an ARM64 Linux Docker VM for each pass. The target uses CPU 1. Two owners use CPUs 2 and 4. Four add 6 and 8. The 16 authenticated clients use CPUs 10 and 11 or CPUs 3, 5, 10 and 11. Linux schedules the client threads within the mask. Traced and untraced runs follow a reversed order for each workload. Accepted connection placement can vary because the owners share a listener.

The workload matches the [previous trials](owners.md#scheduled-arrivals). It uses 4,096 numbered keys, 8 KiB values, durable writes, a seeded 85/15 mix and no page cache. Hot sends 90% to 128 keys. Every pass uses the same work budgets, grouped writes and asynchronous checkpoint options. After the six-second schedule the runner overwrites one value per owner with distinct bytes, stops the server gracefully, reopens it without tracing or write grouping and compares every value. Server ticks include preload and process setup after startup. For traced runs they also include activity during client trace emission. They are unsuitable for comparing per-request CPU cost across tracing modes.

## Results

All times in the tables are µs. GET and SET P99 start at the scheduled arrival. Dispatch P99 and round trip P99 cover GETs. In window counts verified responses by the scheduled deadline. Achieved rate includes time to drain late requests. The second table reports P99 stages for forwarded GETs. Its last two columns describe the largest stage in each indicated request on the lane with the greatest inherited wait.

| Owners | Mix | Trace | Client CPUs | Pass | GET P99 | SET P99 | Dispatch P99 | RTT P99 | In window | Ops/s |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 | uniform | trace | 2 | 1 | 2,326.5 | 2,678.8 | 1,931.3 | 547.8 | 191,994 | 31,999 |
| 2 | uniform | plain | 4 | 1 | 42,467.3 | 42,729.5 | 42,074.1 | 939.0 | 191,996 | 31,999 |
| 2 | uniform | trace | 4 | 1 | 15,368.2 | 16,105.5 | 14,942.2 | 1,020.9 | 191,994 | 31,999 |
| 2 | uniform | plain | 2 | 1 | 467,664.9 | 468,713.5 | 467,140.6 | 1,849.3 | 191,989 | 31,997 |
| 2 | uniform | plain | 2 | 2 | 1,730,150.4 | 1,730,150.4 | 1,728,053.2 | 4,300.8 | 183,786 | 30,914 |
| 2 | uniform | trace | 4 | 2 | 3,944.4 | 4,390.9 | 3,551.2 | 653.3 | 191,991 | 31,998 |
| 2 | uniform | plain | 4 | 2 | 318,242.8 | 318,242.8 | 317,718.5 | 925.7 | 191,995 | 31,999 |
| 2 | uniform | trace | 2 | 2 | 25,231.4 | 25,526.3 | 24,805.4 | 953.3 | 191,997 | 32,000 |
| 2 | hot | trace | 2 | 1 | 14,696.4 | 15,630.3 | 14,286.8 | 883.7 | 191,990 | 31,998 |
| 2 | hot | plain | 4 | 1 | 727,711.7 | 727,711.7 | 726,663.2 | 2,240.5 | 176,513 | 28,480 |
| 2 | hot | trace | 4 | 1 | 206,831.6 | 207,618.0 | 206,307.3 | 1,394.7 | 191,995 | 31,999 |
| 2 | hot | plain | 2 | 1 | 5,750.8 | 6,045.7 | 5,324.8 | 744.4 | 191,989 | 31,999 |
| 2 | hot | plain | 2 | 2 | 37,158.9 | 38,076.4 | 36,831.2 | 1,065.0 | 191,872 | 31,967 |
| 2 | hot | trace | 4 | 2 | 29,130.8 | 29,098.0 | 28,737.5 | 1,126.4 | 191,995 | 31,999 |
| 2 | hot | plain | 4 | 2 | 48,889.9 | 49,479.7 | 48,496.6 | 1,134.6 | 191,996 | 32,000 |
| 2 | hot | trace | 2 | 2 | 6,414.3 | 7,020.5 | 5,980.2 | 846.8 | 191,996 | 32,000 |
| 4 | uniform | trace | 2 | 1 | 417,333.2 | 417,333.2 | 417,333.2 | 1,421.3 | 191,993 | 31,999 |
| 4 | uniform | plain | 4 | 1 | 9,470.0 | 10,797.1 | 9,044.0 | 616.4 | 191,993 | 31,997 |
| 4 | uniform | trace | 4 | 1 | 165,937.2 | 167,510.0 | 165,675.0 | 1,282.0 | 191,995 | 31,999 |
| 4 | uniform | plain | 2 | 1 | 8,765.4 | 8,945.7 | 8,314.9 | 745.5 | 191,995 | 31,999 |
| 4 | uniform | plain | 2 | 2 | 4,554.8 | 4,415.5 | 4,075.5 | 489.5 | 191,995 | 31,999 |
| 4 | uniform | trace | 4 | 2 | 36,175.9 | 36,962.3 | 35,717.1 | 987.1 | 191,994 | 31,999 |
| 4 | uniform | plain | 4 | 2 | 52,166.7 | 53,477.4 | 51,773.4 | 1,206.3 | 191,991 | 31,999 |
| 4 | uniform | trace | 2 | 2 | 374,341.6 | 375,390.2 | 373,817.3 | 1,439.7 | 191,980 | 31,997 |
| 4 | hot | trace | 2 | 1 | 256,901.1 | 256,639.0 | 256,376.8 | 1,560.6 | 187,672 | 31,639 |
| 4 | hot | plain | 4 | 1 | 16,564.2 | 17,727.5 | 16,121.9 | 867.3 | 191,987 | 31,997 |
| 4 | hot | trace | 4 | 1 | 409,468.9 | 410,517.5 | 408,944.6 | 2,146.3 | 191,995 | 31,999 |
| 4 | hot | plain | 2 | 1 | 3,451,912.2 | 3,451,912.2 | 3,451,912.2 | 7,274.5 | 176,088 | 20,383 |
| 4 | hot | plain | 2 | 2 | 14,532.6 | 15,712.3 | 14,057.5 | 793.6 | 191,994 | 31,999 |
| 4 | hot | trace | 4 | 2 | 324,010.0 | 324,534.3 | 323,485.7 | 1,806.3 | 191,994 | 31,999 |
| 4 | hot | plain | 4 | 2 | 2,592,079.9 | 2,592,079.9 | 2,592,079.9 | 4,792.3 | 135,853 | 22,650 |
| 4 | hot | trace | 2 | 2 | 529,006.6 | 528,482.3 | 528,482.3 | 2,424.8 | 191,995 | 31,999 |

| Case | Connections per core | Forwarded GETs | Inbox | Owner queue | Data | Return | Send | First blocker | Peak chain start |
|---|---|---:|---:|---:|---:|---:|---:|---|---|
| 2-uniform-trace-2-1 | 9 / 7 | 80,913 | 107.8 | 292.5 | 122.4 | 97.0 | 27.6 | remote GET pacing 4,732.9 | remote GET admit 6,344.3 |
| 2-uniform-trace-4-1 | 4 / 12 | 82,135 | 126.1 | 560.2 | 157.2 | 128.3 | 40.9 | local SET queue 162.5 | local GET queue 586.8 |
| 2-uniform-trace-4-2 | 5 / 11 | 81,827 | 115.2 | 363.9 | 135.5 | 105.1 | 37.0 | remote GET pacing 324.0 | remote GET inbox 194.4 |
| 2-uniform-trace-2-2 | 4 / 12 | 82,564 | 122.3 | 476.5 | 162.0 | 120.6 | 31.6 | local GET pacing 2,250.8 | remote GET admit 324.8 |
| 2-hot-trace-2-1 | 10 / 6 | 81,397 | 134.6 | 594.0 | 177.5 | 116.8 | 35.5 | remote GET pacing 3,435.2 | remote SET release 352.0 |
| 2-hot-trace-4-1 | 11 / 5 | 81,453 | 186.8 | 901.9 | 232.5 | 178.4 | 49.5 | remote SET return 920.1 | local GET admit 774.3 |
| 2-hot-trace-4-2 | 6 / 10 | 81,779 | 149.1 | 814.5 | 182.8 | 139.8 | 47.0 | local SET pacing 221.1 | local GET queue 860.1 |
| 2-hot-trace-2-2 | 8 / 8 | 81,639 | 148.2 | 523.2 | 172.8 | 125.4 | 34.2 | remote GET pacing 4,690.9 | remote GET queue 2,741.5 |
| 4-uniform-trace-2-1 | 1 / 2 / 13 / 0 | 122,020 | 275.9 | 354.8 | 264.8 | 222.4 | 44.6 | remote SET pacing 1,976.5 | local GET client 3,658.0 |
| 4-uniform-trace-4-1 | 4 / 6 / 1 / 5 | 122,592 | 224.1 | 526.0 | 233.9 | 198.4 | 59.5 | remote SET pacing 2,697.5 | remote GET admit 255.4 |
| 4-uniform-trace-4-2 | 9 / 0 / 5 / 2 | 121,586 | 220.6 | 339.0 | 193.6 | 196.2 | 57.0 | remote GET pacing 2,111.0 | remote GET pacing 4,699.5 |
| 4-uniform-trace-2-2 | 5 / 0 / 7 / 4 | 122,190 | 288.8 | 520.8 | 287.0 | 245.6 | 55.0 | local GET pacing 14,692.5 | local GET pacing 14,692.5 |
| 4-hot-trace-2-1 | 8 / 4 / 2 / 2 | 121,390 | 301.2 | 522.7 | 286.9 | 255.4 | 56.4 | remote GET pacing 2,106.7 | remote GET client 693.2 |
| 4-hot-trace-4-1 | 0 / 3 / 2 / 11 | 120,122 | 460.2 | 870.5 | 352.8 | 356.5 | 78.9 | remote GET admit 66,294.8 | remote GET admit 66,294.8 |
| 4-hot-trace-4-2 | 0 / 9 / 4 / 3 | 125,986 | 368.5 | 724.0 | 355.7 | 328.6 | 78.5 | remote GET admit 1,484.1 | remote GET admit 1,484.1 |
| 4-hot-trace-2-2 | 5 / 7 / 2 / 2 | 123,430 | 526.6 | 707.6 | 469.4 | 452.8 | 73.8 | remote SET pacing 4,115.7 | local GET client 799.3 |

## What blocked the next arrival

Across [32 retained trials](results/docker-routes.jsonl) all 6,144,000 timed replies matched and 6,043,602 completed within the six-second windows. There were 184 checkpoint switches, zero rejections and 131,072 matching values on reopen. Every trial exceeded the 250 µs scheduled GET P99 objective. The 16 traced trials matched 3,072,000 requests, including 1,922,143 transfers. In 6,675 requests the client finished before the server returned from the final send.

* The first blocking reply on each of 256 lanes was a GET on 203 and a SET on 53. Client pacing was the largest single interval on 192. This includes client thread scheduling, request preparation and waking from sleep.
* At the start of the chain with the largest inherited wait on each lane, the largest stage was the storage owner's command queue on 57 lanes, client time after send on 55, pacing on 54, time before admission on 29 and observed data I/O on 23. The destination inbox led on 19 and the return handoff on 10. The other nine split across preparation, descriptor, release and send.
* Ten of those 256 chain starts overlapped at least 250 µs of checkpoint work during inbox wait, owner service and return combined. Ninety-two overlapped at least 250 µs of active poll gaps there. These categories can overlap each other. Intersections do not establish which task delayed the request.
* Inherited waits account for 99.2% of summed local GET latency and 99.3% of forwarded GET latency. These sums weight a long backlog heavily. Across the four-owner traces, as many as 13 of the 16 connections landed on one core. Five of eight four-owner passes left a core with no timed connections.

The untraced two-owner uniform passes improved with four client CPUs in both trial orders. Both hot repeats moved the other way. The four-owner hot controls reached **3.45 seconds** and **2.59 seconds** GET P99 in separate passes. The [connection placement control](accept.md) rotates the listener and checks for delays after the first scheduled second. Preserve the client schedule, keep both publication barriers, and retain every pass. Dedicated hardware and a separate client host are still needed.

## Reproduce

Use the [SPDK image](../ci/Dockerfile) with CPUs 0 through 11 available. Allow about 2 GiB for raw trace logs. The loopback runner passes through no host devices. Analysis reads one trial at a time. The saved summaries include every lane's selected events and the distributions by operation and route.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh routes
python3 -B ci/route_report.py "$out" --save "$out/summary.jsonl"
python3 -B ci/route_report.py docs/results/docker-routes.jsonl
```
