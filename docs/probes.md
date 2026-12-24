# Asynchronous overwrite checks

Keep `--async-probes` off by default. In eight untraced comparisons the new path lowered client GET P99 three times. It was faster on both four-owner uniform passes and slower on both four-owner hot passes. No pass met the 250 µs scheduled-arrival target. The median of the eight run-level GET P99s rose from 291.3 to 348.9 µs. Each of the eight run-level percentiles contributes equally to that median.

## What changes

The [active-pass measurements](work.md) showed the cost of checking an old key before SET. A matching index fingerprint still requires comparing the complete key and validating the old record's CRC32C. For an eligible unconditional SET the [reactor](../src/reactor.hpp) can now submit that read then return to the sockets. This requires the durable SPDK path with `--async-writes` and `--overlap-reads` at depth two or higher.

1. Drain earlier foreground reads unless [early checks](early-probes.md) are enabled. Check the first candidate in cache or use the last foreground DMA slot. A miss with no candidate follows the normal insert path. The eight optional checkpoint slots stay separate.
2. Keep the command arguments on the owner. Block conflicting commands and bank changes. While the read is outstanding, allow up to depth minus one independent GET device reads, checking queued dependencies and the existing scheduling budgets. This is a cumulative limit for the probe, even if GETs finish quickly. A due maintenance slice can prevent admission sooner under work budgets.
3. Check the extent, checksum and whole key using the [GET decoder](../src/engine.cpp). Keep only the verified address after releasing the buffer. Wait for any independent reads before modifying the index. Recheck the first candidate's address and fence the owner on a mismatch. A fingerprint collision takes the normal lookup path. An unconditional SET can replace an expired value.
4. Stage the update and any eligible queued followers. Followers use synchronous verification unless [parallel checks](#parallel-checks-for-queued-overwrites) are enabled. Conditional writes and multi-key commands still use the ordinary synchronous path. The same data flush, descriptor write and final flush precede success. A disconnect drops the reply and preserves the accepted write. Shutdown drains outstanding probes.

By default this path covers plain SET. Either `--ttl-probes` or `--async-ttl-sets` [extends the experiment](backlog.md#separating-the-two-ttl-options) to include unconditional SET with a single valid EX or PX option. The earlier trials below used plain SET. For a [timed overwrite](cycle.md), the owner validates the expiration before the read and computes the absolute deadline when staging the update. A slow probe leaves the requested TTL intact at staging. Time spent waiting for publication can still consume some or all of it before the client receives the ACK. A timed SET never joins a plain SET group or takes followers.

With `--async-probes` alone there is one outstanding probe per owner. The feature adds no read slots, disk fields or persistent key cache. INFO reports the option and per-owner counts described in the [server guide](server.md). The publishing flag covers the initial probe too.

## Parallel checks for queued overwrites

A slow storage command can block work on the whole owner. In the [20-socket repeat](socket-count.md), 9,201 of 27,000 durable SETs joined earlier writers. An overwrite joining an existing group can require its own read of up to three pages. The original implementation waits for that read inside the owner loop.

The optional `--group-probes` experiment uses spare foreground read slots while the first plain SET is checking a cold record. It requires `--async-probes`, `--group-sets` above one and a read depth of at least three. Keep it off by default. The [four-owner comparison](group-probes.md) had mixed latency results and an earlier interrupted run.

1. The leader uses the last slot. The [owner](../src/reactor.hpp) checks the queue in order and submits from the top of the remaining slot range. It stops before an intervening operation, repeated key or missing candidate. It can extend the prefix when more plain SETs arrive before the leader read completes.
2. Independent GETs use slots from zero upwards. The owner leaves at least one slot for them. The count of GETs already issued against this probe bounds further admissions even after completion. Depth eight permits at most six follower checks. The group limit stays at eight.
3. Each completion can arrive in either order relative to the leader. Validate the extent, CRC32C and full key, then release the DMA buffer. Only the candidate address survives. No record can be staged until all probes and outstanding GETs have returned.
4. Stage eligible SETs in queue order. Confirm that the first candidate still has the verified address. A collision, changed candidate or unplanned follower takes the ordinary lookup. The existing space and pacing checks can stop the group early. A check alone never creates a write or an acknowledgment. Both flushes still precede success.

The optional [deferred follower path](followers.md) stops group formation before an unchecked candidate could cause an ordinary record lookup. The next leader can start an asynchronous read after the prior publication. A genuine collision can still require a synchronous lookup as leader. Use `--defer-follower-probes` only with `--group-probes` on a durable ring.

The [tests](../tests/reactor.cpp) force synchronous transfers to fail on the covered path, reverse completion order, detach writers, hold a dependent GET and exercise cold and cached fingerprint collisions. They inject unsuccessful, short and corrupt reads and failures at each publication step. The [SPDK socket test](../tests/runtime_probe.py) holds device reads for 250 ms on native and Seastar. A missing-key GET finished while both SETs were waiting. Each server used one leader read and one follower read, published once and observed the new value on a dependent connection. Both opposite-runtime reopens matched. The Seastar stall detector reported up to 234 ms in the synchronous MGET used to check the prior values. Its stack went through `Engine::multi_get`, `Device::gather` and `Nvme::gather_uncached`. The subsequent [asynchronous MGET comparison](async-mget.md) measures the effect of returning to the socket loop between groups of reads.

## Correctness

The [reactor tests](../tests/reactor.cpp) force both read completion orders, reuse a disconnected reply target, advance the maintenance deadline, check a binary 256-byte key with an expired 8 KiB value and alternate cache hits and misses. They test equal fingerprints, grouped writes and a dependent GET. Read errors, short buffers, a corrupted second page and submission or completion failure at each of the four publication steps must leave the writer and dependent reader without a success reply. Two additional 10,000-command churn runs compare values and deletions with a separate version history and verify reopening.

The [power-loss simulator](../tests/crash.cpp) holds two checkpoint reads while an overwrite runs. It crosses two bank-allocation policies and nine tear lengths with 24 interruption boundaries. All 432 simulated cuts passed, including 270 after acknowledgment, plus 18 uninterrupted runs. Another 90 traces cover a grouped pair of SETs, including probe submission and completion and a cold dependent read after publication. Each group recovers together. The simulated device cannot establish physical persistence.

The [delayed-device test](../tests/runtime_probe.py) holds device reads for 250 ms with work budgets off. A missing-key GET must return during verification. A separate cold GET must enter the device queue during the probe and a same-key GET must return the new value. The native and Seastar servers each drain a disconnected writer on shutdown and reopen with the other runtime.

The [cross-runtime recovery test](../tests/runtime_copy.py) also killed each runtime after 72 acknowledged changes during checkpointing. Two completed switches per runtime and both reopens passed 7,168 key checks. The [multicore crash test](../tests/spdk_group.py) killed two- and four-owner processes after new marker writes, then checked 4,096 values in each reopened namespace, followed by 1,200 Redis differential commands and 60 expiry checks per configuration. These use a surviving RAM-backed target. They establish process recovery only. Seastar used its fallback stall detector and the container denied real-time timer priority.

## Measurements

The [fixture](../ci/route_trial.py) keeps the same [rotated placement, CPU map, target, client and durability settings](work.md#measurements) in both arms. Every run starts with a fresh RAM-backed 512 MiB SPDK NVMe/TCP namespace in a local Linux ARM64 VM. Each owner has depth eight, a group limit of eight, work budgets, deferred mirrors, asynchronous checkpoint reads and no cache. Six seconds of 85/15 GET/SET traffic at 32,000 scheduled operations/s use 16 authenticated clients and 4,096 keys with 8 KiB values. Hot traffic sends 90% to 128 keys. Each block runs two reversed pairs without tracing, then a traced run of each policy in fixed order.

The 24 trials verified 4,608,000 timed replies with zero rejections, 138 bank switches and 98,304 values checked after restart. Each owner also receives a distinct final marker before restart. The [analyzer](../ci/probe_report.py) checks that the counts for preloading, group leaders and queued followers explain every SET. In the experimental arm every timed group leader must have issued one probe. The overlap count must fit both the GET count and the slot budget on that owner.

GET and SET times in µs start at scheduled arrival. Dispatch and RTT are separate GET P99s. In window counts replies by the six-second deadline. Ops/s includes drain. Server CPU includes preload. Overlap counts GET device reads issued during a probe. Joined counts SETs sharing an earlier leader's publication. Switches counts completed checkpoints across owners.

| Case | GET P99 | GET P99.9 | SET P99 | GET dispatch | GET RTT | In window | Ops/s | CPU µs/op | Probes | Overlap | Joined | Switches |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sync-2-uniform-plain-1 | 292.9 | 667.6 | 519.7 | 85.8 | 255.0 | 191,997 | 31,999 | 43.40 | 0 | 0 | 904 | 4 |
| probe-2-uniform-plain-1 | 321.0 | 957.4 | 529.4 | 89.9 | 272.4 | 191,997 | 32,000 | 43.65 | 26,854 | 7,551 | 2,024 | 4 |
| probe-2-uniform-plain-2 | 342.5 | 1,292.3 | 579.6 | 98.0 | 270.3 | 191,998 | 32,000 | 43.14 | 26,896 | 7,585 | 1,982 | 4 |
| sync-2-uniform-plain-2 | 255.5 | 497.2 | 443.9 | 79.6 | 224.0 | 191,996 | 32,000 | 42.79 | 0 | 0 | 813 | 4 |
| sync-2-uniform-trace-1 | 2,986.0 | 15,810.6 | 3,694.6 | 2,547.7 | 483.3 | 191,996 | 31,999 | 46.00 | 0 | 0 | 1,333 | 4 |
| probe-2-uniform-trace-1 | 321.0 | 728.1 | 533.5 | 82.6 | 278.5 | 191,994 | 31,999 | 45.03 | 26,751 | 7,692 | 2,127 | 4 |
| sync-2-hot-plain-1 | 284.2 | 1,753.1 | 477.2 | 85.4 | 237.1 | 191,995 | 31,999 | 42.73 | 0 | 0 | 847 | 4 |
| probe-2-hot-plain-1 | 281.6 | 999.4 | 486.4 | 87.8 | 239.4 | 191,996 | 32,000 | 42.89 | 26,954 | 7,060 | 1,924 | 4 |
| probe-2-hot-plain-2 | 415.7 | 2,086.9 | 690.2 | 107.8 | 290.3 | 191,996 | 31,999 | 43.19 | 26,845 | 7,268 | 2,033 | 4 |
| sync-2-hot-plain-2 | 289.8 | 1,304.6 | 496.6 | 83.5 | 249.9 | 191,996 | 32,000 | 42.94 | 0 | 0 | 843 | 4 |
| sync-2-hot-trace-1 | 318.0 | 852.0 | 543.7 | 83.8 | 268.8 | 191,994 | 32,000 | 44.82 | 0 | 0 | 972 | 4 |
| probe-2-hot-trace-1 | 2,523.1 | 6,717.4 | 3,031.0 | 2,078.7 | 649.2 | 191,996 | 31,999 | 46.20 | 26,538 | 8,455 | 2,340 | 4 |
| sync-4-uniform-plain-1 | 128,450.6 | 142,082.0 | 127,664.1 | 128,057.3 | 620.5 | 189,423 | 31,453 | 64.76 | 0 | 0 | 552 | 8 |
| probe-4-uniform-plain-1 | 315.9 | 5,079.0 | 501.8 | 111.7 | 236.3 | 191,995 | 31,999 | 60.23 | 27,860 | 4,568 | 1,018 | 8 |
| probe-4-uniform-plain-2 | 489.0 | 2,904.1 | 821.2 | 166.4 | 322.6 | 191,993 | 31,999 | 61.50 | 27,777 | 4,762 | 1,101 | 8 |
| sync-4-uniform-plain-2 | 1,384.4 | 20,152.3 | 1,986.6 | 1,007.6 | 321.0 | 191,995 | 31,999 | 60.99 | 0 | 0 | 384 | 8 |
| sync-4-uniform-trace-1 | 349.2 | 3,637.2 | 536.6 | 112.0 | 262.1 | 191,995 | 31,999 | 63.95 | 0 | 0 | 338 | 8 |
| probe-4-uniform-trace-1 | 274.9 | 1,384.4 | 427.5 | 102.4 | 234.2 | 191,996 | 31,999 | 63.85 | 27,787 | 4,623 | 1,091 | 8 |
| sync-4-hot-plain-1 | 326.1 | 1,767.4 | 550.9 | 107.4 | 264.7 | 191,996 | 31,999 | 61.65 | 0 | 0 | 320 | 7 |
| probe-4-hot-plain-1 | 141,295.6 | 162,267.1 | 142,606.3 | 140,771.3 | 675.8 | 191,995 | 31,999 | 65.02 | 27,299 | 5,336 | 1,579 | 7 |
| probe-4-hot-plain-2 | 355.3 | 1,876.0 | 568.3 | 113.0 | 269.3 | 191,996 | 31,999 | 60.02 | 27,820 | 4,510 | 1,058 | 7 |
| sync-4-hot-plain-2 | 274.4 | 671.7 | 434.2 | 102.7 | 234.0 | 191,996 | 31,999 | 59.51 | 0 | 0 | 273 | 7 |
| sync-4-hot-trace-1 | 284.7 | 826.4 | 432.1 | 102.5 | 239.4 | 191,996 | 32,000 | 63.44 | 0 | 0 | 283 | 7 |
| probe-4-hot-trace-1 | 396.8 | 3,203.1 | 591.9 | 122.8 | 297.0 | 191,995 | 31,999 | 64.56 | 27,781 | 4,780 | 1,097 | 7 |

| Traced run | Gaps | Longest ms | Source probe ms | In gaps ms | Progress ms | SET prepare µs | GET queue µs | Late GETs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| sync-2-uniform | 30 | 1.12 | 459.25 | 2.39 | 2,321.26 | 23.27 | 11.02 | 7,880 |
| probe-2-uniform | 0 | 0.00 | 66.87 | 0.00 | 2,437.40 | 27.31 | 5.58 | 3,099 |
| sync-2-hot | 4 | 0.31 | 423.65 | 0.10 | 2,240.06 | 21.36 | 5.10 | 3,054 |
| probe-2-hot | 7 | 0.52 | 71.61 | 0.00 | 2,521.06 | 29.65 | 17.10 | 9,793 |
| sync-4-uniform | 22 | 2.52 | 508.89 | 3.91 | 2,739.35 | 24.18 | 1.51 | 4,797 |
| probe-4-uniform | 3 | 0.33 | 55.63 | 0.00 | 2,973.71 | 27.85 | 1.52 | 3,096 |
| sync-4-hot | 11 | 0.64 | 490.88 | 0.26 | 2,705.47 | 23.56 | 1.73 | 3,332 |
| probe-4-hot | 15 | 0.43 | 56.16 | 0.47 | 3,020.63 | 28.72 | 2.32 | 5,996 |

The second table counts gaps of at least 250 µs outside socket polls. A zero longest gap means none reached the threshold. In gaps counts source probe time within those gaps. SET prepare is the mean from issue to publication submission. GET queue is mean owner wait after local admission or dequeue. Late GETs took at least 250 µs from scheduled arrival.

- Across the twelve experimental runs, 74,190 GET reads overlapped 327,162 probes. More SETs joined existing groups, 19,374 versus 7,862 in the controls. Both arms completed the same number of bank switches.
- Across four traces per arm, time charged to source probes dropped from 1,882.7 to 250.3 ms. This measures synchronous lookup and verification work. Asynchronous device waits can now span several polls and their completion handling counts under progress. Progress time rose from 10,006.1 to 10,952.8 ms. Mean SET preparation increased in all four traced comparisons.
- Untraced four-owner GET P99 exceeded 100 ms once per policy. Both runs show large dispatch delays. Neither has a paired trace that can establish the cause. The asynchronous path demonstrably frees the socket loop in the delayed-device test, but increasing GET overlap can also postpone each writer and change its group size. Measure those two effects independently before any rollout.

## Reproduce

Use the [SPDK image](nvme.md) for measurements and the [Seastar image](runtime.md) for the cross-runtime checks. Both use a disposable target inside a container. No host device is needed.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh probes
python3 -B ci/probe_report.py "$out" --save "$out/summary.jsonl"
python3 -B ci/probe_report.py docs/results/docker-probes.jsonl
docker run --rm --network none -v "$PWD:/src:ro" towerdb-seastar bash /src/ci/stall.sh runtime-probes
```

[Retained summaries](results/docker-probes.jsonl) include the traced stage distributions, per-owner totals and the two untraced outliers.
