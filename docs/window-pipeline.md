# Bounded pipelines under continuous updates

**Keep serial dispatch as the baseline.** Allowing four or sixteen outstanding commands per connection improved scheduled GET p99 in one order and worsened it in the other. Even the fastest minute reached 180.093 ms against the 250 µs target. Both depths increased the p99 time from the first send attempt to a verified reply in both orders.

All eight minutes accepted all **1,153,040 durable SETs** and checked **6,526,960 GETs**. Of those GETs, 232,645 reached 250 µs. Across the same runs, 189,285 would still reach the deadline after subtracting the measured wait for a free slot. These trials use one shared VM and RAM-backed storage. They test how the client queues work under load. They cannot identify the first stall in the [remote PCIe trace](remote-ssd.md#what-caused-the-47-ms-tail).

## What changed when the client sent earlier

| Run | Peak | Overlapped | GET p99 ms | Send p99 ms | Reply p99 µs | Late GETs | Missed s | Peak backlog |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| serial | 1 | 0 | 238.289 | 237.502 | 417.3 | 30,965 | 27 | 4,324 |
| one | 1 | 0 | 191.365 | 190.579 | 349.2 | 24,952 | 24 | 1,161 |
| four | 4 | 29,513 | 390.595 | 386.925 | 2764.8 | 34,963 | 25 | 8,924 |
| sixteen | 16 | 17,000 | 180.093 | 164.102 | 7536.6 | 24,248 | 27 | 2,120 |
| sixteen2 | 16 | 29,841 | 460.849 | 445.121 | 9977.9 | 35,530 | 26 | 10,613 |
| four2 | 4 | 20,308 | 290.456 | 286.786 | 1830.9 | 25,401 | 24 | 3,632 |
| one2 | 1 | 0 | 244.318 | 243.532 | 367.1 | 26,121 | 29 | 1,804 |
| serial2 | 1 | 0 | 342.884 | 342.360 | 400.4 | 30,465 | 28 | 4,125 |

With four slots, scheduled p99 rose from 238.289 to 390.595 ms in the forward order and fell from 342.884 to 290.456 ms in reverse. With sixteen, it fell to 180.093 ms and rose to 460.849 ms. Across both orders, depth four reduced the number of late GETs by 1.7% and depth sixteen reduced it by 2.7% relative to serial.

Depth one reduced late GETs by **16.9%** while allowing no overlap at all. It also had lower scheduled p99 in both orders. The worker loops differ, and the controls ran at different times on a shared host. Repeat the two single-command loops on separate hosts with client CPU accounting before attributing that difference to the code.

## How the comparison works

Each full [run](../ci/sparse_epoch_trial.py) starts cold with 1,048,576 persistent records. Every key is 256 bytes. Each aligned group of 128 IDs has 112 values of 128 bytes, 15 of 512 bytes and one of 8 KiB. Two polling workers drive 16 persistent authenticated mutual TLS connections. In each timed minute one clock spans three 20-second intervals at 16,000 commands/s. Each command has an 85% chance of a GET. The same draws produce 815,870 GETs and 144,130 durable SETs in every complete minute. The allowance is 8,158 GETs reaching 250 µs.

The client, four native TowerDB owners and a single SPDK NVMe/TCP target ran in one ARM64 Linux VM. Each of the four RAM-backed namespaces has 45,056 pages. We used the [separate publication control](shared-pages.md#matched-runs) with packed appends and record packing during cleanup, a 90% trigger, the word index, no value cache and groups of up to eight SETs. Cleanup and foreground groups commit separately. The same two binaries served all nine runs. The settings repeat in reverse order, with a suffix of 2 on each repeat.

### What a slot measures

[The client](../tools/request_pipeline.hpp) gives each connection a ring of 1–16 slots. It can start sending only when a command is due and a slot is free. A partial write keeps its buffer. Replies retire in order after verification. No slot is shared by two workers. Serial uses the existing client loop. Depth one exercises the ring while allowing the same single outstanding command. **Overlapped** counts sends started with an earlier reply unconsumed. Peak counts outstanding commands on the busiest socket. A server [executes one command per connection at a time](server.md). Sending early can leave work waiting at the socket while an earlier command finishes.

For a GET due at time *t* with a window of *d*, the slot wait is the positive part of the completion time of the command *d* places earlier on that socket minus *t*. The first *d* commands have no slot wait. The worker records release time on each slot. The reporter independently reconstructs it from verified replies using only the last *d* completions per socket. A second's backlog counts every command due by the cutoff without a verified reply then, including unsent commands. Peak backlog is the maximum at those 60 cutoffs.

Scheduled GET latency runs from due time through byte verification. Send delay ends at the first send attempt. Reply time includes everything from that attempt through verification. Percentiles for the two parts can describe different requests. The tables show histogram upper bounds and exact miss counts. The [archived windows](results/window-pipeline) are the source for backlog. We regenerated the first depth-one and depth-four peak backlog summaries from those windows after fixing a name collision with peak outstanding commands per socket.

## Where GETs waited

| Run | Waited | Late only with wait | Still late | Late reply | ≥80% waiting | Wait ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|
| serial | 20,342 | 11,902 | 19,063 | 18,357 | 7,876 | 8,088 |
| one | 15,453 | 9,019 | 15,933 | 15,416 | 7,883 | 8,086 |
| four | 23,524 | 291 | 34,672 | 34,325 | 7,049 | 12,680 |
| sixteen | 13,042 | 0 | 24,248 | 24,024 | 2,344 | 6,590 |
| sixteen2 | 23,369 | 0 | 35,530 | 35,111 | 4,167 | 13,131 |
| four2 | 16,430 | 244 | 25,157 | 24,901 | 7,124 | 7,912 |
| one2 | 16,752 | 9,982 | 16,139 | 15,670 | 7,920 | 8,335 |
| serial2 | 19,706 | 11,922 | 18,543 | 18,056 | 7,947 | 9,819 |

**Waited** counts GETs whose ring slot was busy when due. **Late only with wait** counts GETs that fall below 250 µs if we subtract just that wait from the measured latency. **Still late** keeps all other dispatch time and the full reply interval. **Late reply** counts GETs taking at least 250 µs after the first send attempt alone. These last two columns overlap. A real concurrency change also changes queueing after send.

The final columns use the [same lower bounds as the shared-page test](shared-pages.md) applied to slot release. The first counts how many of the slowest 8,158 GETs spent at least 80% of their time waiting for the slot. The second counts GETs of any rank spending at least the lower edge of the original SSD p99 bucket waiting for a slot.

Across eight minutes, at least **74,641 GETs** spent 47.186 ms or longer waiting for a free slot. Meanwhile **185,860 GETs** took at least 250 µs in the reply interval alone. These populations can overlap.

With four slots only 291 and 244 GETs, respectively, missed the deadline solely because the slot was busy. With sixteen slots the count was zero in both runs. A long slot wait can still dominate the slowest requests even though avoiding it alone would leave the same GETs late. The reply interval includes client polling, transport, earlier commands queued on the same connection, server work and verification.

### Could a short burst explain the result?

| Run | Excess after 3 s removed | Minimum s removed | Excess without slot wait | Minimum s without wait |
|---|---:|---:|---:|---:|
| serial | 1,878 | 5 | 1,007 | 5 |
| one | 864 | 5 | 409 | 4 |
| four | 1,661 | 5 | 1,646 | 5 |
| sixteen | 717 | 5 | 717 | 5 |
| sixteen2 | 2,388 | 8 | 2,388 | 8 |
| four2 | -426 | 3 | -428 | 3 |
| one2 | 1,326 | 6 | 729 | 5 |
| serial2 | 1,998 | 7 | 1,653 | 6 |

In seven of eight minutes the remaining GETs would still miss the target even if we could discard the three most damaging seconds, chosen with hindsight. The exception was the second depth-four run. The same seven runs would fail if we also subtracted slot waits and reselected the three seconds. All reported p99s retain every second.

For each second compute 100 times the number of late GETs minus the total GET count. A nonpositive sum over the retained seconds meets the target. Discarding the largest terms first yields the smallest possible sum for a given number of seconds removed, even when the GET count varies. **Excess** is the remaining late count minus the integer allowance for that remaining population. Negative means spare allowance. **Minimum** is the fewest whole seconds that would have to disappear for the rest to pass. This diagnostic allows nonconsecutive seconds and holds the other observations fixed.

## Controller traffic

| Run | SET pages | SET commits | Relocated | Cleanups | Bytes | B/value B |
|---|---:|---:|---:|---:|---:|---:|
| serial | 142,774 | 140,441 | 2,360,320 | 559,634 | 13,120,180,224 | 386.26× |
| one | 143,129 | 140,821 | 2,337,109 | 554,499 | 13,007,085,568 | 382.93× |
| four | 142,510 | 140,170 | 2,309,664 | 548,200 | 12,863,668,224 | 378.71× |
| sixteen | 143,099 | 140,779 | 2,326,243 | 552,028 | 12,952,162,304 | 381.31× |
| sixteen2 | 142,564 | 140,244 | 2,385,762 | 565,326 | 13,246,038,016 | 389.97× |
| four2 | 143,101 | 140,781 | 2,328,099 | 552,467 | 12,961,579,008 | 381.59× |
| one2 | 143,151 | 140,818 | 2,350,361 | 557,456 | 13,073,555,456 | 384.89× |
| serial2 | 142,826 | 140,495 | 2,303,138 | 546,803 | 12,833,841,152 | 377.83× |

The [accounting check](../ci/shared_page_report.py) regenerates per-owner writes and reconciles the foreground data pages, relocated data pages and one descriptor per foreground group or cleanup with controller bytes after preload through idle. It requires two matching idle snapshots and checks the recovered generation and page count for every owner. The denominator is the payload bytes of all accepted timed SETs. The range was 377.83 to 389.97 controller bytes per updated value byte. All four client settings incurred high relocation costs. Controller traffic is only one input to a drive wear estimate.

## Process loss and recovery

| Run | Replies | SETs | Unresolved | Pending SETs | Old IDs | New IDs | Checked | Reopen writes B |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| serial | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| one | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| four | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| sixteen | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| sixteen2 | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| four2 | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| one2 | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| serial2 | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| cut | 1,008,115 | 151,224 | 256 | 42 | 42 | 0 | 1,048,576 | 0 |

The [driver](../ci/sparse_epoch_trial.py) killed the server and shut down the target after each complete run reached idle. On a new target it reopened the same four images with a 95% cleanup trigger and checked all 1,048,576 records. All nine restarts together verified **9,437,184 values** across repeated populations and left every image unchanged.

In the ninth run the client entered a fourth interval with 16 slots per connection. After the window for second 63 the driver stopped the writer for 40 ms and killed it. All 256 slots held unresolved commands. The 42 SETs affected 42 distinct IDs. Each retained its last acknowledged value. The [client record](results/window-pipeline/cut/epochs) distinguishes outstanding commands from slots prepared for later dispatch. Only the eight complete minutes contribute latency results.

### Which writes can survive

The [continuous schedule](continuous.md#how-the-surviving-client-works) predicts values from the request order. Each socket owns disjoint IDs. A slot carries its own expected value even when the SET supplying it still awaits a reply. A refusal or unexpected value invalidates the trial. Only verified replies update the confirmed history. Format 3 records depth, per-socket confirmed and attempted counts, a checksum over the ordered attempts, and whether the final send was still in progress. An unsent prepared command is excluded. Serial histories keep format 2.

The [replay tool](../tools/continuous.py) regenerates each command from the plan. It checks the confirmed and unresolved sequences separately, even if they span intervals. After restart the [verifier](../tools/sparse_epochs.py) checks every value, absence of expiry and the total population. For an unresolved key, the old value is its last confirmed version. A new value must be an exact attempted version. Across all such keys on a socket, the recovered versions must agree with some prefix of that socket's unresolved writes.

For example, given writes A1, B2 and A3, the only permitted results are both old, A1 with old B, A1 with B2, or A3 with B2. A3 with old B would pass separate key checks and violates the connection order. Repeated updates count as separate writes even if only the final value survives. The cold result records each affected ID with its attempted version or zero for the last confirmed state. Replay checks these observations against the original attempts. The final values alone cannot establish that every overwritten version independently reached storage.

The ledger requires the client to survive long enough to seal the stream. A process kill exercises restart from the same retained image. Use the [independent witness](operations.md#independent-acknowledgment-ledger) and independently powered storage for hardware power-loss validation.

### Unread replies across runtimes

| Writer | Reader | Sockets | Candidates | Delivered | Changed IDs | Checked | Reopen writes B |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native | Seastar | 17 | 272 | 136 | 31 | 34 | 0 |
| Seastar | Native | 17 | 272 | 136 | 31 | 34 | 0 |

The [controlled test](../ci/window_prefix_trial.py) used one active SPDK namespace and 17 sockets. Each socket had a candidate sequence of sixteen SETs alternating between two keys. The fixture deliberately delivered a different prefix on each socket, from all sixteen writes down to zero, and never consumed the SET replies. An independent observer checked visibility and publication counts before killing the writer. The other runtime reopened the image and the verifier considered all sixteen candidate writes per socket.

Every recovered prefix matched the delivered length in both directions. Each run published 136 writes affecting 31 IDs. The three untouched IDs retained their previous values. The [evidence](results/window-pipeline/prefixes.jsonl) includes every observed version. This is a controlled check of ordered recovery. The unread writes were visible before the stop. Runtime speed and survival across physical power loss require separate measurements.

## Reproduce

To run against a dedicated endpoint, add `--pipeline-depth 4` to the [continuous write command](continuous.md#run-on-a-dedicated-fixture). Use a fresh empty database. Audit and verification take their depth from the journal. On a loss of connection, exit 4 with complete prefixes permits recovery checks only. No percentile is reported for an interrupted stream.

To replay the [saved results](results/window-pipeline) without a device, run the following from the repository root.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_footprint latency towerd
python3 -B ci/window_pipeline_report.py build/packed_footprint
ctest --test-dir build -R '^(window_pipeline|continuous|request_pipeline|sparse_epochs)$' --output-on-failure
```

To reproduce the comparison locally, use the [isolated build instructions](sparse-epochs.md#reproduce-the-interruption) through the definition of `run_epoch_trial`. Keep the fresh output directory. Run these trials one at a time. The small cross-runtime test uses one native and one Seastar executable from the same source.

```sh
for name in serial one four sixteen sixteen2 four2 one2 serial2
do
    case "$name" in
        serial*) run_epoch_trial "$name" --continuous --drain --page-policy separate; continue ;;
        one*) depth=1 ;;
        four*) depth=4 ;;
        sixteen*) depth=16 ;;
    esac
    run_epoch_trial "$name" --continuous --drain --page-policy separate --pipeline-depth "$depth"
done
run_epoch_trial cut --continuous --page-policy separate --pipeline-depth 16

docker run --rm --network none --memory=4000m --memory-swap=4000m \
    -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator bash -ec '
      cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
      cmake --build /out/build -j2 --target towerd_seastar
    '
docker run --rm --init --network none --shm-size=2g --memory=3900m --memory-swap=3900m \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -w /bin-test \
    -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib -e PYTHONPATH=/src/ci:/src/tests:/src/tools \
    towerdb-allocator python3 -B /src/ci/window_prefix_trial.py > "$out/prefixes.jsonl"
python3 -B ci/window_pipeline_report.py build/packed_footprint --folder "$out"
```
