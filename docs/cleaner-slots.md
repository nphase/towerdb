# Limiting simultaneous cleaning on one controller

**Leave the limit disabled.** In both comparisons with an added 100 µs read delay, the limit coincided with more time spent cleaning on three or four owners, worse client GET p99 and fewer late GETs. The two pairs without added delay saw only six deferrals in the limited runs. They tell us little about the benefit of limiting overlap. In the [three-VM follow-up](isolated-hosts.md), the two untraced baselines met the minute-wide GET deadline and both untraced limited runs missed it.

## What changes

In the [remote queue traces](qpair-clock.md#cleaning-on-other-owners), the long-read rate rose from 0.84–0.98% with no peer cleaning to 1.99–2.20% with peer cleaning after matching owner, value size and second. This experiment asks whether coordinating automatic cleaning between four native owners can reduce simultaneous work on one controller.

Only the diagnostic Linux SPDK server `towerd_polls` accepts `--scratch-cleaner-delay-us N`. Omitting the option leaves scheduling unchanged. It requires the four-owner scratch fixture, durable asynchronous cleaning, one controller, and no other cleaner pacing policy. The native production server and the single-shard Seastar experiment keep their existing behavior.

A [shared counter](../tests/cleaner_slots.hpp) tracks slices from before submitting source reads until after the second flush. An owner tries one atomic reservation when it sees fewer than two active slices. A lost race or a full pair causes the owner to return to the reactor without taking a DMA buffer or staging a mutation. The owner can serve clients and try again on a later pass. Each owner keeps its own deadline. Retrying never moves it forward.

The delay bounds how long this policy can **choose** to defer. A preempted thread or a busy publisher can still run late. On its first eligible attempt at or after the deadline, an owner can start even if two other slices remain active. The same applies immediately to an explicit checkpoint, pending expiry, space pressure or a continuation helping a queued write. Forced starts count toward active work. The regular cleaner reserve, publication order, expiry rules and both flushes are unchanged.

The [deterministic tests](../tests/cleaner_slots.cpp) hold two slots and check the instant before and at the deadline, release under contention, and a pressure bypass while a third owner waits. They check foreground GET and durable SET completion, both explicit and pressure-driven starts, reservation through the final flush, and every value after reopen. Four additional threads contend without advancing their clocks, so the two-slot limit must hold when no bypass is possible.

The interruption test acknowledges a foreground overwrite while the cleaner waits. It then stops the first relocation at each of 14 submission and completion boundaries after either a peer releases its reservation or the deadline expires. For an in-flight write the test also reopens images with one byte, 512 bytes, all but the last byte and the full write applied. It includes one completed control per path. All 4,760 key checks across 70 simulated images passed. This model checks prefixes of individual writes. It does not simulate a physical power cut.

## Controlled runs

On December 24, 2026 we ran eight independent 12-second trials in a local Linux container. Each used a fresh RAM-backed SPDK NVMe/TCP target, four native owners, eight read slots per owner, early overwrite checks and no cache. Twenty serial mutual TLS connections on two client workers offered 8,000 requests/s. Each trial started with 58,000 mixed-size keys and issued 81,600 GETs and 14,400 durable SETs. All used the same 85/15 schedule with expiry and both flushes. The target, server and client shared the host.

Trials 1–4 had no injected delay. Trials 5–8 added 100 µs to every target read, including cleaner reads, with SPDK `bdev_delay`. Both groups ran the same order, with two runs using a 250 µs wait between unrestricted controls. The delay was introduced to increase overlap after the first comparison showed few deferrals. Compare 1 with 2, 4 with 3, 5 with 6 and 8 with 7. These are local tests of scheduling behavior. The [remote virtual SSD trials](qpair-clock.md) used a different workload and no injected delay.

**Wait** is the configured maximum deferral. **Slices** counts completed cleaning intervals. **Deferred** counts first deferrals, **Timed out** counts starts that bypassed contention at the deadline and **Urgent** counts starts that bypassed contention for correctness or progress. **Min free pages** is the lowest reported by any owner. **3+ owners** is measured wall time with at least three owners cleaning between the first server admission and last send. A zero rounded to two decimal places can hide intervals shorter than 5 µs.

Client latency starts at scheduled arrival. The whole-run budget is 816 late GETs and the one-second budget is 68. Peak backlog counts requests still outstanding at the busiest one-second boundary. The two tables come from [the recorded summaries](results/pipeline/polls-cleaners.jsonl).

| Trial | Read delay µs | Wait µs | Slices | Deferred | Timed out | Urgent | Min free pages | 3+ owners ms | Read p99 µs | GET p99 µs | Late GETs | SET p99 µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0 | 0 | 12,827 | 0 | 0 | 0 | 2,054 | 278.77 | 1,219.3 | 267,649.0 | 9,981 | 267,911.2 |
| 2 | 0 | 250 | 12,971 | 4 | 0 | 0 | 2,291 | 0.00 | 68.8 | 236.0 | 717 | 421.9 |
| 3 | 0 | 250 | 12,978 | 2 | 0 | 0 | 2,293 | 0.00 | 77.1 | 298.0 | 1,078 | 484.4 |
| 4 | 0 | 0 | 12,977 | 0 | 0 | 0 | 2,293 | 0.31 | 107.5 | 382.0 | 1,548 | 608.3 |
| 5 | 100 | 0 | 12,951 | 0 | 0 | 0 | 2,271 | 3.95 | 600.5 | 9,011.2 | 9,065 | 10,682.4 |
| 6 | 100 | 250 | 12,892 | 494 | 250 | 34 | 2,062 | 110.45 | 760.7 | 220,987.4 | 8,885 | 222,560.3 |
| 7 | 100 | 250 | 12,697 | 1,574 | 765 | 347 | 2,100 | 595.53 | 4,066.0 | 258,474.0 | 34,360 | 259,522.6 |
| 8 | 100 | 0 | 12,750 | 0 | 0 | 0 | 2,220 | 382.26 | 2,870.6 | 144,703.5 | 43,550 | 145,489.9 |

| Trial | Peak backlog | Dispatch p99 µs | RTT p99 µs | Max poll gap µs | Worst GET second µs | Seconds passing |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 849 | 265,814.0 | 2,932.7 | 48,799.8 | 339,738.6 | 4 |
| 2 | 0 | 10.3 | 222.7 | 4,211.2 | 2,089.0 | 9 |
| 3 | 0 | 10.4 | 285.7 | 705.1 | 729.1 | 6 |
| 4 | 0 | 8.5 | 343.6 | 1,516.4 | 1,302.5 | 3 |
| 5 | 1 | 6,766.6 | 1,464.3 | 13,450.2 | 37,027.8 | 0 |
| 6 | 1,490 | 219,414.5 | 2,297.9 | 21,810.8 | 289,407.0 | 0 |
| 7 | 1,308 | 256,376.8 | 9,338.9 | 21,904.5 | 319,815.7 | 0 |
| 8 | 24 | 142,606.3 | 6,553.6 | 54,022.1 | 199,753.7 | 0 |

## What we learned

All 115,200 SETs were accepted, including 7,200 with 100 ms expiry. The clients verified 652,800 GET replies. After replies drained we killed the server, reopened the same target with the limit and cache disabled and checked every value, absence and remaining TTL. All 464,000 checks passed. These eight restarts used a simulated storage target and are separate from the [guarded PCIe results](remote-ssd.md#recovery-coverage).

Without injected delay, trial 2 was the only full run to meet the latency goal. Its worst second still reached 2.09 ms. Trial 1 had 849 outstanding requests at one second boundary. Its client dispatch p99 was 265.8 ms and its round trip p99 was 2.93 ms. This shows how much a queue can amplify a short stall. The distributions have different ranks and cannot be added to reconstruct a single exchange. This local run does not identify the cause of the [earlier remote stall](remote-ssd.md#what-caused-the-47-ms-tail).

With 100 µs added, trials 6 and 7 together deferred 2,068 slices. The deadline allowed 1,015 starts under contention and urgent work allowed another 381. A fixed wait cannot prevent simultaneous work beyond the deadline. Three or more owners cleaned together for 110.45 and 595.53 ms, versus 3.95 and 382.26 ms in the corresponding controls. All four delayed trials missed every one-second target.

The paired comparisons give no reason to roll this policy out. In the delayed group the longest gaps between completion checks reached 13–54 ms. A shared host can delay the SPDK target, load generator and several owners together. The results cannot distinguish the effect of the limit from changes in host scheduling. Before tuning this wait, separate the target and load generator from the owners and measure whether the initiating delays occur on the target, in the client or during host preemption.

## Reproduction

The unit test runs on the ordinary build.

```sh
cmake --build build --target cleaner_slot_tests
ctest --test-dir build -R '^cleaner_slots$' --output-on-failure
python3 -B ci/qpair_report.py --cleaners
```

For new measurements use the [isolated local SPDK build](publish-gets.md) with `towerd_polls` and `latency_scratch`. Run the following from its build directory in a network-isolated container. Set `OUT` to a fresh output directory on a writable mount. Each run creates its own temporary target and verifies the stopped image before it exits.

```sh
set -eu
for i in 0 1 2 3 4 5 6 7
do
    python3 -B /src/ci/qpair_calibrate.py "$OUT" "$i" --cleaners
done
for folder in "$OUT"/[0-7]/cycle-*
do
    python3 -B /src/ci/qpair_report.py --cleaners --collect "$folder"
done > "$OUT/comparison.jsonl"
python3 -B /src/ci/qpair_report.py --cleaners --results "$OUT/comparison.jsonl"
```

The [replay checks](../tests/pipe_replay.py) verify the schedule, counters, read delay, deadlines, recovery model and both tables. The raw trace is needed to rebuild the summaries.
