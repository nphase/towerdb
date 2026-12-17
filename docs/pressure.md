# Checkpoint activity during overload

## What changed when the same writes triggered cleaning

**Prioritize reducing synchronous checkpoint work on the owner.** In all eight matched comparisons, scheduled GET P99 was higher on the smaller namespace. Without tracing, uniform GET P99 reached 80.1 and 84.5 ms during cleaning, against 29.4 and 0.19 ms in the controls. The hot workload reached 72.1 and 74.4 ms against 2.33 and 0.56 ms. Even the controls varied too much to claim the 250 µs target. One fast pass can hide a slow repeat.

During the four traced cleaning trials the owner spent 385–403 ms inside checkpoint slices across roughly two seconds of traffic. Those intervals overlapped 17.8–21.2% of cumulative GET round-trip time in uniform traffic and 33.6–33.8% with a hot set. These are simultaneous intervals. A client can also be waiting on its own CPU, sockets or a device completion during that time. Overlap alone cannot assign all of that time to copying.

The [trace join](../ci/stall_report.py) follows the largest backlog on any one connection back to the first reply that missed the next scheduled arrival in that chain. The first uniform cleaning chain began with a SET whose round trip overlapped 2.34 ms of checkpoint work. Both hot chains began with GETs overlapping 2.16 and 1.35 ms of that work. The worst uniform backlog reached 212 ms in the other pass. Its first GET spent 643 µs after the server send and had zero checkpoint overlap. A single cause does not explain all four stalls.

The [asynchronous checkpoint experiment](async-checkpoint.md) follows up on these observations with separate read slots, paired measurements and recovery tests. A read that was current at submission can be stale by completion. Before copying, check that the source bank and indexed location are still current, preserve foreground mutations in the destination and drain outstanding plans before reusing a bank. Keep the two durable barriers and [interruption tests](operations.md#checkpoint-interruption-and-extent-reuse).

## Matched trials

Each fresh Linux ARM64 Docker target held either 512 MiB (**roomy**) or 192 MiB (**clean**) of SPDK RAM storage. The former stayed below the cleaning threshold. The latter switched banks three or four times. Target capacity and storage pressure changed together. Neither trial models physical flash. Both used the same authenticated loopback client, native inline reactor, depth eight, 4 MiB cache, asynchronous writes and durable replies as the [budget comparison](scheduling.md). This comparison omitted the TTL keys to isolate copying. The CPU assignment was 0 for the owner, 1 for the target and 6–7 for clients.

Each run preloaded 4,096 values of 8 KiB. Sixteen connections issued 64,000 scheduled operations at 32,000/s over two seconds with one outstanding per connection. The seeded 85/15 stream contained 54,418 GETs and 9,582 SETs. Hot chose 128 keys for 90% of operations. The two-second window fits the existing 65,536-request trace limit. Every run used a fresh server and target. The order reversed within each workload with and without tracing.

All 1,024,000 replies verified. There were 1,016,374 by the scheduled deadline, zero rejections and 31 bank switches. Each restart checked the 4,096 full values, which encode key identity and reuse the same bytes across writes. Separate [crash tests](operations.md#independent-acknowledgment-ledger) distinguish versions. The [saved results](results/docker-pressure.jsonl) include the onset of the largest backlog for each traced run.

GET and SET times in µs start at scheduled arrival except GET RTT, which starts at send. P99.9 is for GET. Ops/s includes drain. CPU is server process time per operation, including preload. In window counts verified replies by the deadline.

| Run | GET P99 | P99.9 | SET P99 | GET RTT P99 | In window | Ops/s | CPU µs/op | Switches | Copy ms | GET RTT overlap | Poll gap overlap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| plain-uniform-roomy-1 | 29,392.9 | 40,042.5 | 31,031.3 | 524.3 | 63,995 | 31,996 | 30.25 | 0 | — | — | — |
| plain-uniform-clean-1 | 80,085.0 | 93,716.5 | 82,575.4 | 304.1 | 63,005 | 31,306 | 30.69 | 4 | — | — | — |
| plain-uniform-clean-2 | 84,541.4 | 93,847.6 | 87,687.2 | 337.9 | 63,006 | 31,311 | 30.84 | 3 | — | — | — |
| plain-uniform-roomy-2 | 189.7 | 3,981.3 | 473.1 | 131.8 | 63,997 | 31,999 | 27.31 | 0 | — | — | — |
| plain-hot-roomy-1 | 2,334.7 | 5,136.4 | 3,575.8 | 239.4 | 63,999 | 31,999 | 24.38 | 0 | — | — | — |
| plain-hot-clean-1 | 72,089.6 | 92,930.0 | 73,662.5 | 2,895.9 | 63,916 | 31,975 | 28.34 | 4 | — | — | — |
| plain-hot-clean-2 | 74,448.9 | 91,095.0 | 76,677.1 | 2,994.2 | 62,788 | 31,671 | 28.49 | 4 | — | — | — |
| plain-hot-roomy-2 | 560.1 | 2,166.8 | 1,503.2 | 204.8 | 63,998 | 31,999 | 26.73 | 0 | — | — | — |
| trace-uniform-roomy-1 | 231.2 | 3,059.7 | 556.0 | 160.8 | 63,998 | 32,000 | 27.75 | 0 | 0.0 | 0.0% | 0.0% |
| trace-uniform-clean-1 | 79,953.9 | 93,061.1 | 83,099.6 | 311.8 | 62,928 | 31,293 | 31.28 | 4 | 384.9 | 21.2% | 79.3% |
| trace-uniform-clean-2 | 189,792.3 | 208,928.8 | 192,675.8 | 442.9 | 61,771 | 30,450 | 32.75 | 4 | 392.8 | 17.8% | 21.3% |
| trace-uniform-roomy-2 | 1,407.0 | 4,849.7 | 2,797.6 | 200.2 | 63,997 | 31,998 | 27.90 | 0 | 0.0 | 0.0% | 0.0% |
| trace-hot-roomy-1 | 308.2 | 4,554.8 | 911.4 | 140.0 | 63,997 | 31,999 | 24.08 | 0 | 0.0 | 0.0% | 0.0% |
| trace-hot-clean-1 | 73,531.4 | 87,687.2 | 74,448.9 | 2,981.9 | 63,382 | 31,854 | 28.64 | 4 | 403.2 | 33.6% | 72.9% |
| trace-hot-clean-2 | 70,123.5 | 81,395.7 | 70,516.7 | 2,846.7 | 63,599 | 31,905 | 28.34 | 4 | 398.1 | 33.8% | 81.8% |
| trace-hot-roomy-2 | 452.6 | 1,591.3 | 1,103.9 | 210.4 | 63,998 | 31,999 | 23.94 | 0 | 0.0 | 0.0% | 0.0% |

## Trace accounting

The [reactor](../src/reactor.hpp) records the monotonic start and end of maintenance after draining outstanding work. Each record also reports whether copying was active or due and whether the bank switched. This includes device service and commit time within the slice. The [bounded log](../src/request_trace.hpp) starts recording slices at the first timed request. A missing trailer, lost entry or overflow invalidates the run. Tracing is off by default.

The [analyzer](../ci/pressure_report.py) pairs all 512,000 traced requests. Only use this calculation in one monotonic clock domain. Copy ms sums checkpoint slices within the client workload through drain. GET RTT overlap adds each GET's intersection with those slices and divides by the sum of all GET round trips. Concurrent GETs each contribute their own time. Poll gap overlap divides the intersecting duration by total time in gaps of at least 250 µs between returning from a socket poll and entering the next one. It excludes time asleep in poll. The dashes on plain runs indicate that interval recording was disabled.

## Reproduce

Use the [SPDK image](../ci/Dockerfile) with a fresh output directory and eight available CPUs. No hardware devices are passed through.

```sh
docker build --target spdk -t towerdb-spdk - < ci/Dockerfile
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh pressure
python3 -B ci/pressure_report.py "$out"
python3 -B ci/pressure_report.py docs/results/docker-pressure.jsonl
```
