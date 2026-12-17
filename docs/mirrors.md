# Selective checkpoint mirroring

## When a second append can wait

The [asynchronous checkpoint trials](async-checkpoint.md#accounting-for-checkpoint-writes) showed high write amplification when the owner could accept more updates during copying. `--defer-mirrors` requires `--async-checkpoint` and changes which records go into the destination immediately. The authoritative bank still receives every accepted change with both publication barriers. The flag is optional. INFO reports the mode in `defer_mirrors` and the number of foreground record changes left for the scan in `checkpoint_deferred_records`.

The [owner](../src/engine.cpp) tracks the end of the planned read window as well as the current cursor. Its decisions depend on the position in the **source** index.

| Position | Action | Reason |
|---|---|---|
| Behind the copy cursor | Mirror the mutation | The scan has already passed this position. |
| Inside the pending window, including empty slots | Mirror the mutation | A completion can already contain older bytes. The engine skips changed locations when it consumes that window. |
| Ahead of every planned position | Update only the source | The later scan will read the current value or see the tombstone. |

This depends on a [fixed index](../src/index.hpp) that leaves each live key in its slot until deletion. Deleting a key behind the cursor clears its destination entry, even if an insertion later lands in front. Deleting a key ahead and reinserting it behind the cursor mirrors the insertion. Relocating live entries, resizing or replacing the index requires revisiting this rule. Destination failure discards that copy attempt and its window. Starting a new checkpoint resets both positions.

The [bounded scan experiment](sparse.md) moves the cursor across empty positions before submitting the next window. It uses the same behind-cursor rule if an insert reuses an empty slot.

## Validation

The [TLA+ model](../model/CopyMirror.tla) follows one logical key through two source positions. It explores plans, read completions, updates, deletes and reinsertion at either position, with up to four mutations. TLC found 440 distinct states and checked that a finished destination agrees with the active key. A reachability test requires a move, a change during a pending read and a deferred change. Four negative controls omit pending mirrors, omit mirrors behind the cursor, omit deletes or apply stale data. All four violated the invariant. The [CI script](../ci/publication-model.sh) also checks the separate publication and bank reuse models. This bounded model abstracts device I/O, expiry and other keys.

The [reactor tests](../tests/reactor.cpp) force two keys to collide at positions 7 and 8, then at 19 and 0 across wraparound. After both deletions, the later key takes the first tombstone. Another key occupies a previously empty position in the pending window. Both memory policies must recover the expected keys through two switches. A temporary variant that used only the cursor and ignored the pending window failed the collision test at its first deferred-count check. Two further runs check 10,000 mixed operations each against version histories with cache eviction.

The [crash suite](../tests/crash.cpp) exercised selective mirroring across 2,196 simulated interruptions and 144 successful completions. That includes 720 cuts with an in-flight batch, 630 before and after the cursor with repeated checkpoint requests and 846 across an MSET or DEL changing positions 7 and 8 together. The paired cases require both old values or both changes before acknowledgment and both changes afterward. They include 594 cuts after acknowledgment. The [delayed SPDK test](../tests/runtime_copy.py) also passed 7,168 key checks with this option, killing the native and Seastar owners in turn during the third checkpoint after observing pending reads. The RAM target stayed up. This tests process loss.

## Matched trials

The [runner](../ci/pressure.py) used the same Linux ARM64 Docker fixture as the [asynchronous read comparison](async-checkpoint.md#experiment-design). Both configurations enable asynchronous checkpoint reads, depth eight, durable acknowledgment and a 4 MiB cache. **async** mirrors every foreground change during a copy. **defer** mirrors only changes behind or inside the planned window. Every run used a fresh 192 MiB RAM target, 4,096 preloaded 8 KiB values, authenticated loopback TCP and 16 connections. Hot directs 90% of operations to 128 keys. The order reverses in each group. All passes ran without request tracing.

**Retain full mirroring as the default.** Across both twelve-second hot passes, deferral reduced total engine page writes by 11.72%. The minimum free space at a switch increased from 2,336–2,498 pages to 2,981–3,005 pages. Scheduled GET P99 improved on both passes. The large difference between 7.23 and 362.28 ms in the full-mirroring runs shows the variability of the fixture.

On the twelve-second uniform passes the saving was 0.71%. Full mirroring wrote about 26,000 mirrored records and copied about 79,000. Deferral wrote about 13,000 mirrored records but copied about 90,000. All four runs switched 22 times. GET P99 was worse on both deferred passes. None of the eight 4,500/s passes met 250 µs, including the hot controls. The earlier sub-250 µs hot result did not repeat.

The [24 saved passes](results/docker-checkpoint-mirrors.jsonl) cover 4,384,000 verified replies, 4,379,337 within the arrival windows, zero rejections, 259 switches and 58,201 deferred changes. Graceful reopen verified 98,304 complete values. Timed writes use identical bytes per key. The separate recovery tests distinguish versions.

Cost offers 32,000/s over four seconds, steady offers 4,500/s for eight seconds and long offers 32,000/s for twelve seconds. GET and SET latencies in µs begin at scheduled arrival, except GET RTT P99 which begins at send. P99.9 is for GET. Ops/s includes drain. CPU is server time per operation including preload. In window counts verified replies by the deadline. The three interval columns show dashes because tracing was disabled.

The [report](../ci/pressure_report.py) balances foreground, destination and descriptor page writes against the engine counters. Copied and mirrored count destination appends. Deferred counts source changes left for a later scan. Multiple deferred updates to the same position can reduce to a single copy. Min free is the smallest source headroom at a successful switch in 4 KiB pages. Engine WA divides page bytes written by foreground value bytes. These measurements do not establish device-level amplification, physical drive endurance or a remote P99.

| Run | GET P99 | P99.9 | SET P99 | GET RTT P99 | In window | Ops/s | CPU µs/op | Switches | Copy ms | GET RTT overlap | Poll gap overlap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| cost-uniform-clean-async-1 | 42,336.3 | 69,861.4 | 45,875.2 | 202.2 | 127,999 | 32,000 | 29.15 | 7 | — | — | — |
| cost-uniform-clean-defer-1 | 6,807.6 | 16,285.7 | 9,338.9 | 191.2 | 127,998 | 31,999 | 28.46 | 7 | — | — | — |
| cost-uniform-clean-defer-2 | 5,685.2 | 10,567.7 | 7,618.6 | 196.4 | 127,997 | 32,000 | 28.46 | 7 | — | — | — |
| cost-uniform-clean-async-2 | 9,977.9 | 19,660.8 | 12,255.2 | 190.2 | 127,999 | 32,000 | 28.69 | 7 | — | — | — |
| cost-hot-clean-async-1 | 2,695.2 | 6,012.9 | 4,194.3 | 231.2 | 127,999 | 32,000 | 26.19 | 8 | — | — | — |
| cost-hot-clean-defer-1 | 5,505.0 | 12,173.3 | 7,200.8 | 214.3 | 128,000 | 32,000 | 25.51 | 7 | — | — | — |
| cost-hot-clean-defer-2 | 1,146.9 | 3,821.6 | 2,293.8 | 197.9 | 127,999 | 32,000 | 25.44 | 7 | — | — | — |
| cost-hot-clean-async-2 | 445,644.8 | 468,189.2 | 449,314.8 | 2,095.1 | 124,080 | 31,330 | 29.30 | 8 | — | — | — |
| steady-uniform-clean-async-1 | 363.5 | 535.6 | 425.5 | 132.4 | 36,000 | 4,500 | 45.64 | 2 | — | — | — |
| steady-uniform-clean-defer-1 | 389.1 | 5,849.1 | 469.5 | 159.2 | 36,000 | 4,500 | 46.89 | 2 | — | — | — |
| steady-uniform-clean-defer-2 | 356.4 | 793.6 | 410.1 | 130.9 | 36,000 | 4,500 | 46.39 | 2 | — | — | — |
| steady-uniform-clean-async-2 | 357.9 | 431.1 | 416.8 | 124.4 | 36,000 | 4,500 | 46.14 | 2 | — | — | — |
| steady-hot-clean-async-1 | 349.7 | 1,134.6 | 472.6 | 143.1 | 36,000 | 4,500 | 41.90 | 2 | — | — | — |
| steady-hot-clean-defer-1 | 350.2 | 5,955.6 | 468.0 | 141.6 | 35,969 | 4,496 | 40.40 | 2 | — | — | — |
| steady-hot-clean-defer-2 | 312.8 | 532.5 | 390.7 | 119.6 | 36,000 | 4,500 | 39.90 | 2 | — | — | — |
| steady-hot-clean-async-2 | 352.3 | 1,534.0 | 418.8 | 116.2 | 35,999 | 4,500 | 38.16 | 2 | — | — | — |
| long-uniform-clean-async-1 | 8,749.1 | 17,072.1 | 10,731.5 | 189.7 | 383,997 | 32,000 | 28.29 | 22 | — | — | — |
| long-uniform-clean-defer-1 | 14,172.2 | 30,081.0 | 16,220.2 | 206.8 | 383,998 | 32,000 | 28.19 | 22 | — | — | — |
| long-uniform-clean-defer-2 | 141,295.6 | 189,268.0 | 144,965.6 | 215.6 | 383,999 | 32,000 | 28.40 | 22 | — | — | — |
| long-uniform-clean-async-2 | 8,994.8 | 18,612.2 | 11,255.8 | 190.2 | 383,999 | 32,000 | 28.11 | 22 | — | — | — |
| long-hot-clean-async-1 | 7,233.5 | 17,760.3 | 9,027.6 | 510.5 | 383,973 | 31,996 | 26.28 | 25 | — | — | — |
| long-hot-clean-defer-1 | 1,935.4 | 11,305.0 | 3,465.2 | 193.0 | 383,983 | 31,998 | 25.25 | 23 | — | — | — |
| long-hot-clean-defer-2 | 1,550.3 | 4,423.7 | 2,834.4 | 196.6 | 383,992 | 31,999 | 25.38 | 23 | — | — | — |
| long-hot-clean-async-2 | 362,283.0 | 395,837.4 | 363,331.6 | 1,480.7 | 383,357 | 31,941 | 27.21 | 26 | — | — | — |

| Run | Copied | Mirrored | Deferred | Shadow pages | Retired | Published | Min free | Page writes | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| cost-uniform-clean-async-1 | 25,051 | 8,179 | 0 | 99,690 | 153,561 | 99,690 | 2,324 | 192,641 | 4.15× |
| cost-uniform-clean-defer-1 | 28,666 | 4,036 | 3,547 | 98,106 | 151,773 | 98,106 | 2,705 | 191,057 | 4.11× |
| cost-uniform-clean-defer-2 | 28,666 | 3,999 | 3,534 | 97,995 | 151,623 | 97,995 | 2,618 | 190,946 | 4.11× |
| cost-uniform-clean-async-2 | 25,046 | 8,248 | 0 | 99,882 | 153,768 | 99,882 | 2,312 | 192,833 | 4.15× |
| cost-hot-clean-async-1 | 31,535 | 8,155 | 0 | 119,070 | 171,921 | 119,070 | 2,675 | 212,022 | 4.56× |
| cost-hot-clean-defer-1 | 28,667 | 3,475 | 3,128 | 96,426 | 148,833 | 96,426 | 2,957 | 189,377 | 4.08× |
| cost-hot-clean-defer-2 | 28,671 | 3,361 | 3,102 | 96,096 | 148,413 | 96,096 | 3,164 | 189,047 | 4.07× |
| cost-hot-clean-async-2 | 31,460 | 9,403 | 0 | 122,589 | 175,665 | 122,589 | 2,336 | 215,541 | 4.64× |
| steady-uniform-clean-async-1 | 8,121 | 144 | 0 | 24,795 | 37,296 | 24,795 | 5,915 | 62,625 | 3.31× |
| steady-uniform-clean-defer-1 | 8,192 | 79 | 74 | 24,813 | 37,323 | 24,813 | 5,912 | 62,643 | 3.31× |
| steady-uniform-clean-defer-2 | 8,192 | 74 | 75 | 24,798 | 37,311 | 24,798 | 5,912 | 62,628 | 3.31× |
| steady-uniform-clean-async-2 | 8,111 | 161 | 0 | 24,816 | 37,347 | 24,816 | 5,882 | 62,646 | 3.31× |
| steady-hot-clean-async-1 | 8,112 | 177 | 0 | 24,867 | 37,395 | 24,867 | 5,873 | 62,697 | 3.31× |
| steady-hot-clean-defer-1 | 8,192 | 78 | 78 | 24,810 | 37,332 | 24,810 | 5,903 | 62,640 | 3.31× |
| steady-hot-clean-defer-2 | 8,192 | 77 | 75 | 24,807 | 37,320 | 24,807 | 5,891 | 62,637 | 3.31× |
| steady-hot-clean-async-2 | 8,120 | 150 | 0 | 24,810 | 37,314 | 24,810 | 5,912 | 62,640 | 3.31× |
| long-uniform-clean-async-1 | 78,617 | 25,859 | 0 | 313,428 | 483,081 | 313,428 | 2,369 | 561,370 | 4.53× |
| long-uniform-clean-defer-1 | 90,098 | 12,897 | 11,568 | 308,985 | 478,899 | 308,985 | 2,348 | 556,927 | 4.49× |
| long-uniform-clean-defer-2 | 90,091 | 13,077 | 11,911 | 309,504 | 480,468 | 309,504 | 2,315 | 557,446 | 4.50× |
| long-uniform-clean-async-2 | 78,665 | 25,661 | 0 | 312,978 | 482,487 | 312,978 | 2,375 | 560,920 | 4.53× |
| long-hot-clean-async-1 | 102,220 | 27,296 | 0 | 388,548 | 540,528 | 375,180 | 2,498 | 636,493 | 5.13× |
| long-hot-clean-defer-1 | 94,192 | 10,857 | 10,545 | 315,147 | 488,142 | 315,147 | 3,005 | 563,090 | 4.54× |
| long-hot-clean-defer-2 | 94,200 | 11,081 | 10,564 | 315,843 | 488,871 | 315,843 | 2,981 | 563,786 | 4.55× |
| long-hot-clean-async-2 | 102,355 | 28,318 | 0 | 392,019 | 564,186 | 392,019 | 2,336 | 639,965 | 5.16× |

## Reproduce

Use the [SPDK image](../ci/Dockerfile) with CPUs 0 through 7 available. A [Seastar image](runtime.md#reproduce) is needed for the separate process kill test. Both commands use synthetic targets with no hardware devices passed through.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh mirrors
python3 -B ci/pressure_report.py --suite mirrors "$out"
python3 -B ci/pressure_report.py --suite mirrors docs/results/docker-checkpoint-mirrors.jsonl
docker run --rm --network none -v "$PWD:/src:ro" towerdb-seastar bash /src/ci/stall.sh runtime-mirrors
```
