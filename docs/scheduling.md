# Work budgets during expiry and cleaning

## Policy

The [native reactor](../src/reactor.hpp) can wait inline for a slot, [yield after a batch of reads](stalls.md#yielding-between-read-batches), or use `--work-budgets`. The third policy builds on yielding. It allows up to four GETs or metadata queries and one engine command group between calls to `advance()`. The same counters cover queued commands, new arrivals, cache hits and misses. A SET group still follows the configured group limit, one here. Commands that use the general engine path, including MGET, count as an engine group. Connection commands like AUTH bypass these budgets.

Each checkpoint slice processes at most four index positions or reset regions, including the first slice. Ordinary expiry retains its 32-step scan. A barrier or a synchronous device read can still occupy a whole pass. This is a fixed count experiment inspired by [R2](redpanda.md#applying-r2-to-the-client-latency-budget). It leaves the dependency checks, FIFO queue, DMA depth, publication barriers and reply order in place.

## Comparison

Linux ARM64 in Docker, authenticated loopback TCP, one pinned native server on CPU 0, a 192 MiB SPDK RAM target on CPU 1 and 16 client connections on CPUs 6–7. The server had a 4 MiB cache, depth eight, asynchronous data writes and durable acknowledgment. Each pass started from a fresh target and loaded 4,096 keys with 8 KiB values. Sixteen additional keys with two-second TTLs were set immediately before preload. INFO checked their removal by the end of the run. The [virtual clock tests](../tests/reactor.cpp) separately require expiry progress while reads keep arriving on a device that completes the newest read first. They also check budget resets, disconnects, shutdown, versioned updates and recovery.

The 85/15 client offered 32,000 requests/s for four seconds in the **overload** (uniform) and **skewed** cases. It offered 4,500/s for eight seconds in **uniform** and **hot**. Both skewed and hot select 128 keys for 90% of operations. The second round reverses the order within each case. The runs used no request tracing. The Docker host was shared and a local test build overlapped part of the high-rate series. These short trials measure transient backlog and cleaning. They cannot establish a sustained production rate or physical drive latency.

All latency columns are in µs. Read and SET times start at the scheduled arrival. GET RTT starts when the client begins the request. Blocked is the share of **total** scheduled GET time spent waiting for the same connection's previous reply. It is a ratio of sums across all GETs. In window counts verified replies by the deadline. Ops/s includes drain time. CPU covers server process time during preload and timed work divided by both operation counts. Switches are completed checkpoints.

| Mix | Server | Read P99 | P99.9 | SET P99 | GET RTT P99 | Blocked | In window | Ops/s | CPU µs/op | Peak MiB | Switches |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| overload | inline 1 | 157,286.4 | 182,190.1 | 158,859.3 | 599.0 | 99.71% | 126,456 | 31,479 | 32.02 | 31.3 | 8 |
| overload | yield 1 | 336,592.9 | 363,331.6 | 338,165.8 | 2,482.2 | 99.68% | 120,790 | 30,364 | 32.93 | 31.3 | 8 |
| overload | budget 1 | 330,825.7 | 341,835.8 | 330,301.4 | 2,187.3 | 99.58% | 118,337 | 30,041 | 35.28 | 31.3 | 7 |
| overload | budget 2 | 93,716.5 | 113,377.3 | 94,240.8 | 1,554.4 | 98.86% | 127,445 | 31,776 | 31.64 | 31.2 | 7 |
| overload | yield 2 | 180,617.2 | 206,307.3 | 181,141.5 | 2,285.6 | 99.39% | 126,176 | 31,704 | 32.10 | 31.1 | 8 |
| overload | inline 2 | 111,542.3 | 132,775.9 | 114,032.6 | 621.6 | 99.62% | 126,368 | 31,452 | 31.64 | 31.1 | 8 |
| skewed | inline 1 | 83,755.0 | 100,007.9 | 85,852.2 | 3,084.3 | 99.30% | 127,998 | 32,000 | 28.31 | 31.1 | 8 |
| skewed | yield 1 | 137,363.5 | 150,732.8 | 138,412.0 | 2,359.3 | 99.30% | 127,998 | 32,000 | 29.75 | 31.1 | 8 |
| skewed | budget 1 | 67,371.0 | 78,250.0 | 67,502.1 | 1,435.6 | 98.34% | 127,994 | 31,998 | 28.62 | 31.1 | 8 |
| skewed | budget 2 | 102,367.2 | 114,688.0 | 104,595.5 | 1,579.0 | 98.75% | 127,998 | 32,000 | 28.84 | 31.1 | 8 |
| skewed | yield 2 | 147,849.2 | 162,005.0 | 148,897.8 | 2,064.4 | 99.07% | 127,998 | 32,000 | 28.77 | 31.1 | 8 |
| skewed | inline 2 | 76,415.0 | 90,570.8 | 78,512.1 | 2,834.4 | 99.15% | 127,999 | 32,000 | 27.56 | 31.2 | 8 |
| uniform | inline 1 | 11,010.0 | 40,435.7 | 12,976.1 | 1,099.8 | 53.36% | 36,000 | 4,500 | 58.86 | 31.1 | 2 |
| uniform | yield 1 | 385.5 | 1,157.1 | 626.7 | 257.5 | 0.00% | 36,000 | 4,500 | 53.12 | 31.2 | 2 |
| uniform | budget 1 | 373.2 | 7,823.4 | 561.2 | 235.3 | 6.42% | 36,000 | 4,500 | 52.62 | 31.1 | 2 |
| uniform | budget 2 | 308.7 | 2,900.0 | 430.1 | 191.7 | 0.87% | 36,000 | 4,500 | 51.13 | 31.0 | 2 |
| uniform | yield 2 | 266.8 | 1,593.3 | 416.3 | 155.4 | 0.26% | 36,000 | 4,500 | 47.89 | 31.1 | 2 |
| uniform | inline 2 | 329.2 | 16,334.8 | 427.5 | 223.7 | 17.33% | 36,000 | 4,500 | 47.64 | 31.1 | 2 |
| hot | inline 1 | 29,491.2 | 60,031.0 | 38,797.3 | 471.0 | 76.19% | 36,000 | 4,500 | 45.89 | 31.1 | 2 |
| hot | yield 1 | 370.7 | 3,571.7 | 632.8 | 231.7 | 1.27% | 36,000 | 4,500 | 43.40 | 31.1 | 2 |
| hot | budget 1 | 410.6 | 2,252.8 | 768.0 | 237.1 | 0.40% | 36,000 | 4,500 | 45.14 | 31.0 | 2 |
| hot | budget 2 | 241.7 | 911.4 | 398.3 | 131.3 | 0.17% | 36,000 | 4,500 | 41.40 | 31.0 | 2 |
| hot | yield 2 | 261.1 | 549.9 | 459.8 | 152.1 | 0.00% | 36,000 | 4,500 | 42.40 | 31.1 | 2 |
| hot | inline 2 | 650.2 | 2,367.5 | 1,146.9 | 401.9 | 0.21% | 36,000 | 4,500 | 48.63 | 31.1 | 2 |

## Results

**Keep inline waits as the default.** Fixed budgets beat inline GET P99 in both lower-rate hot passes. Only one of the 24 trials met the 250 µs target, with 241.7 µs on that hot repeat against 410.6 µs in the first pass. Across the two 32,000/s workloads the order reversed. Under uniform overload the two budget passes completed seven checkpoints each compared with eight for both other policies.

Waiting for a previous reply on the same connection accounted for 99.54% of aggregate scheduled GET time under uniform overload and 99.04% under skewed overload. The numbers combine the six trials in each case by adding their blocked times and dividing by total GET time. They show how one delay can propagate to later arrivals. They cannot identify the original operation that fell behind. Before changing policy, replay the onset of a backlog with paired timestamps, measure service time by class and vary the number of connections at a fixed offered rate.

All 1,968,000 timed replies verified, with 1,945,557 inside the arrival windows and zero rejections. Maintenance removed all 384 extra keys and every trial switched banks at least twice. After each graceful shutdown the default server reopened the target and checked all 4,096 full values, for 98,304 comparisons. Values encode key identity and repeated writes use the same bytes. To distinguish write versions after a crash, use the [independent witness](operations.md#independent-acknowledgment-ledger). The [raw counters](results/docker-schedule.jsonl) include the work limits, budget stops and drain times.

The [checkpoint comparison](pressure.md) uses paired timestamps during overload and repeats each request stream on a larger target where the same writes do not trigger copying.

## Reproduce

Use the [SPDK image](../ci/Dockerfile) and a fresh output directory with eight available Linux CPUs. No hardware devices are passed into the container.

```sh
docker build --target spdk -t towerdb-spdk - < ci/Dockerfile
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh schedule
python3 -B ci/runtime_report.py --schedule "$out"
python3 -B ci/runtime_report.py --schedule docs/results/docker-schedule.jsonl
```
