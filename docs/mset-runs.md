# Fewer data writes per conditional insert

**Use `--coalesce-mset` as an opt-in for initial loads.** In four matched pairs of [SPDK runs](results/docker-mset-runs.jsonl), each load of 65,560 full values took 10.3–13.0 seconds with combining and 16.1–28.8 seconds without it. The controllers received 62.5% fewer write commands and exactly the same bytes. This is a load-time result. The [85/15 latency test](status.md) sends individual SETs, which take a separate path.

## What changes

The [loader](live-capacity.md#conditional-batches) already uses one MSETNX for up to seven 8 KiB values on one owner. With durable asynchronous writes, each of those full records normally requires a separate three-page data command. The [writer](../src/io.hpp) can now send up to four consecutive extents together using a single 48 KiB buffer per owner. A full seven-record command becomes writes of 48 KiB and 36 KiB. At the end of the circular log the writer starts a new run, skipping any gap.

The server still flushes data, writes one 4 KiB descriptor, flushes again and only then acknowledges. Neither command boundaries nor media format change. A conflict on MSETNX returns zero and stages no values. The same optimization applies to owner-local MSET replacements. No extra requests wait to fill a batch. The existing [SET grouping option](set-runs.md) remains independent.

## Counting an uninterrupted load

The [counter](../tools/insert_counts.cpp) scanned every eight-byte little-endian ID from zero through 99,999,999,999 for [4 owners](results/insert-counts-4.json) and again for [64 owners](results/insert-counts-64.json). The high 16 bits of the hash select a partition, then the partition modulo the owner count selects the destination. In each 65,536-key checkpoint, eight workers take turns owning batches of 16 IDs. Each worker drains an unfinished group per owner at the checkpoint. Six counting threads divided whole checkpoints. Both checksums and every owner population matched the [independent routing scan](results/routes-100b.json).

For a group of size 1–4 count one data write, for 5–7 count two. Count one descriptor per publication and one per fresh owner. The tables exclude flushes and count writes at the controller interface. The first table models a clean single pass with no retries, wrap or cleaning. The second shows the [smaller live range](results/insert-counts-live.json).

| Owners | Publications | Data writes | All writes | Controller bytes |
|---:|---:|---:|---:|---:|
| 4 | 14,306,638,473 | 28,585,376,872 | 42,892,015,349 | 1,287,399,991,201,792 |
| 64 | 14,620,541,909 | 28,794,635,317 | 43,415,177,290 | 1,288,685,739,921,408 |

| Target CPUs | Coalesce | Data writes | All writes | Load s | Keys/s | Verify s |
|---:|:---|---:|---:|---:|---:|---:|
| 1 | off | 65,560 | 74,950 | 16.116 | 4,068 | 6.828 |
| 1 | on | 18,744 | 28,134 | 10.315 | 6,356 | 6.217 |
| 4 | on | 18,744 | 28,134 | 11.668 | 5,619 | 7.216 |
| 4 | off | 65,560 | 74,950 | 20.916 | 3,134 | 7.882 |
| 4 | off | 65,560 | 74,950 | 19.422 | 3,375 | 9.222 |
| 4 | on | 18,744 | 28,134 | 12.140 | 5,401 | 8.017 |
| 1 | on | 18,744 | 28,134 | 12.976 | 5,053 | 6.235 |
| 1 | off | 65,560 | 74,950 | 28.787 | 2,277 | 6.448 |

At 64 owners this predicts 71,205,364,683 fewer data writes than uncombined MSETNX. The two flushes per group still cost 29,241,083,818 flush commands during loading. The [earlier byte savings](route-capacity.md#initial-write-volume-with-conditional-batches) come from sharing descriptors with MSETNX. Combining data does not change those bytes or the [space needed](route-capacity.md#initial-load-sizing) for live records. The scan materialized no values and measured no drive endurance or fill time at 100 billion keys.

## What ran on SPDK

Each [trial](../ci/mset_trial.py) used the same population and server binary on four fresh file-backed NVMe/TCP controllers in a single Linux VM. The clients used native mutual TLS and Redis AUTH. The eight workers loaded the last 65,560 IDs below 100 billion with 8 KiB values. The final checkpoint held just 24 keys. Each controller had 65,912 pages, sized for the busiest owner at the 75% cleaning threshold. We reversed the order and varied target poller count. The server and target shared the guest with the clients.

Each load completed 9,386 publications, wrote 844,062,720 bytes and had zero refusals or cleaning checkpoints. We killed both server and storage target, reopened the four images with combining off, and checked every value and its persistent TTL, 524,480 checks overall. Verification wrote zero bytes. The [report](../ci/mset_report.py) matches the loader, server generations, logical extents, data submissions, SPDK write counts and bytes separately for every owner. Load time includes the loader's work and journal updates. Verify time excludes startup. Timing varied within each configuration. The repeatable result is the drop in command count.

## Interrupting a load

In the [restart drill](results/docker-mset-resume.jsonl), the loader had committed the first 65,536 IDs to its journal. We killed the client during the second checkpoint, allowed accepted requests to drain, then killed the server and the storage target. The reopened server held 98,380 records. Resume verified and reused the 32,844 records beyond the journal cursor, then wrote only the 163,764 missing records. We restarted both processes again with combining disabled and checked all 262,144 full values and TTLs. The busiest owner used its full 65,774-key limit.

| Stage | Keys on open | Keys at end | Journal keys | Open s | Client s | Server RSS MiB at end | Device bytes written |
|---|---:|---:|---:|---:|---:|---:|---:|
| load | 0 | 98,380 | 65,536 | 6.047 | 15.441 | 36.3 | 1,266,528,256 |
| resume | 98,380 | 262,144 | 262,144 | 1.624 | 40.672 | 42.6 | 2,108,309,504 |
| verify | 262,144 | 262,144 | 262,144 | 2.827 | 28.982 | 43.4 | 0 |

Both loading stages together account for 262,144 three-page extents, 74,929 data writes and 37,499 publications. The extra four descriptors initialized the controllers. The [validator](../ci/resume_report.py) checks per-owner key deltas against data extents, commands, descriptor counts and bytes. It rejects a successful resume that simply rewrote the uncheckpointed records.

## What survives an interrupted publication

On a separate [delayed SPDK RAM target](../tests/runtime_mset.py) we submitted seven 256-byte binary keys with 8 KiB values. Each completion waited 100 ms. We sampled the backing device below the delay and sent SIGKILL with the client still waiting. Both native and Seastar wrote both MSETNX inserts and MSET replacements. The other runtime always reopened with combining and caching disabled.

| Cut | Backing pages written | Reply received | Recovered on this powered target |
|---|---:|---|---|
| First data command | 12 | No | All old or all absent |
| Second data command | 21 | No | All old or all absent |
| Descriptor reached backing device | 22 | No | All seven new |
| After success | 22 | Yes | All seven new |

All [16 cases](results/docker-mset-cuts.jsonl) checked the entire history, including absent keys. In the acknowledged cases a conflicting MSETNX wrote nothing. An unacknowledged request can still be present after recovery. The client needs to reconcile uncertain outcomes before retrying.

The [fault model](../tests/crash.cpp) separately covers 468 histories with 18 persisted prefix lengths, with and without a wrap, starting from inserts and replacements. The [reactor tests](../tests/reactor.cpp) inject submission and completion errors with connected and detached clients. They cover dependent GETs waiting for publication, independent GETs completing early, a legal 63-pair request, duplicate keys, conflicts and key-limit refusal. Process loss on a powered target and simulated torn writes leave the [physical power-cut gate](validation.md) open.

## Mixed traffic after loading

The [one-minute check](results/docker-mset-churn.txt) used 16,000 full values, 20 connections, no server data cache, a 75% cleaning trigger and 3,000 requests/s. Four loader workers used 4,096-key checkpoints. The coalesced preload accounted for 4,592 data writes, 2,312 publications and four initial descriptors. Those counters stayed fixed during 153,000 GETs and 27,000 individual durable SETs. Every write succeeded. All four owners acknowledged enough data to cover a full log span before the deadline. Two requests finished in the 2.79 ms drain.

After killing both processes and reopening with a 95% cleaning trigger, the [complete scan](results/docker-mset-churn.json) matched 15,001 persistent records and 999 expired keys. The controllers reported six pages written during the reopened phase. The mixed run permits background maintenance. The separate initial-load verification above required zero writes.

**Scheduled GET p99 was 338.69 ms.** All 60 seconds missed the 250 µs target. The p99 before dispatch was 335.02 ms and round-trip p99 was 3.82 ms. These are separate distributions. The two consecutive seconds with the largest combined wait for prior replies show the backlog growing and draining.

| Second | GET p99 ms | Before dispatch p99 ms | Round trip p99 ms | Backlog at end |
|---:|---:|---:|---:|---:|
| 53 | 572.52 | 570.43 | 62.72 | 1,172 |
| 54 | 452.46 | 449.31 | 14.11 | 4 |

These two seconds account for 92.2% of total GET wait for earlier replies on the same connection. That wait accounts for 99.93% of cumulative GET dispatch delay. Measured round trips alone reached the deadline for 119,171 GETs.

Even eliminating dispatch delay while holding round trips constant would exceed the allowance of 1,530 late GETs. The stream locates the queue and quantifies its cost. It cannot identify the initiating device or server stall. This is one local recovery workload without a matched latency control. The [remote 47 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) remains a separate measurement.

## Restoring both layouts after turnover

In a [second minute](results/mset-restore/stream.txt), the 27,000 acknowledged writes again covered a full log span on every owner. We killed both processes and exported the stopped set before reopening it online. Each of two installations used four new blank file-backed namespaces and new identities. One used the [ordinary layout](results/mset-restore/O/verified.json), the other used [512 extra pages per owner](results/mset-restore/R/verified.json) for descriptor rotation. A second export from each replacement matched the original four logical image digests and commit summaries. The [source](results/mset-restore/verified.json) ran last.

| Layout | Installed bytes | Index entries before expiry | Entries after | Bytes on reopen |
|---|---:|---:|---:|---:|
| Source | 0 | 15,004 | 15,001 | 24,576 |
| Ordinary | 202,813,440 | 15,004 | 15,001 | 24,576 |
| Rotated | 202,829,824 | 15,004 | 15,001 | 24,576 |

All three openings verified the same 15,001 persistent values and 999 expirations. The [offline audit](../ci/mset_restore.py) bracketed each online check with read-only replay. It counted one expiry deletion on owner 2 and two on owner 3. Each increased that owner's generation and occupied pages by one. Each wrote a tombstone page and a descriptor page. These six pages account for every byte written during each reopening. There were no cleaning checkpoints or refusals. This reproduces the byte distribution of the earlier mixed run. Only the repeat had offline observations.

The second minute overlapped the local regression suite. Its scheduled GET p99 reached 7.424 seconds. This run tests the restore procedure under backlog. All controllers shared one VM and underlying storage. Independent hardware, power-loss behavior and sustained latency remain open.

## Repeating the workload from a clean build

The [repeat](results/mset-repeat/) used a fresh build directory and the reproduction commands below. The [eight new loads](results/mset-repeat/runs.jsonl) matched the original per-controller counts. Combining took 11.46–14.22 seconds and the controls took 22.98–27.68 seconds. All 524,480 restart checks and [16 process cuts](results/mset-repeat/cuts.jsonl) passed. The [interrupted load](results/mset-repeat/resume.jsonl) reused 32,921 records beyond the journal and wrote 163,687. Both runs verified every one of the 262,144 records.

The first minute in each pair uses a fresh initial load, runs mixed traffic, then reopens the source. The second uses another fresh load, runs the same schedule, then exports a backup and restores two layouts. The [repeat’s first](results/mset-repeat/mixed/stream.txt) and [second](results/mset-repeat/replacements/stream.txt) minutes ran without the concurrent local regression suite. Every trial had 153,000 reads and 27,000 acknowledged writes after draining. Peak backlog is the largest unfinished count sampled at a one-second boundary. The [report](../ci/mset_repeat.py) uses each connection’s completion count and the rotating 85/15 schedule to separate reads and writes by the deadline.

| Minute | GET p99 ms | Peak backlog | Seconds ending ≥3,000 behind | GETs by 60 s | SETs by 60 s | Remaining | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Original 1 | 338.69 | 1,172 | 0 | 153,000 | 26,998 | 2 | 2.79 |
| Original 2 | 7,423.92 | 21,694 | 30 | 153,000 | 27,000 | 0 | 0.00 |
| Repeat 1 | 338.69 | 925 | 0 | 152,994 | 26,997 | 9 | 8.20 |
| Repeat 2 | 9,395.24 | 23,017 | 56 | 133,442 | 23,541 | 23,017 | 8,732.78 |

The worst run acknowledged 23,541 SETs by the deadline. The remaining 3,459 SETs and 19,558 GETs finished during the next 8.73 seconds. Even the slowest owner had already covered a full log span by 60 seconds. A turnover check alone would miss this backlog. The [source](results/mset-repeat/replacements/verified.json) and both [ordinary](results/mset-repeat/replacements/O/verified.json) and [rotated](results/mset-repeat/replacements/R/verified.json) replacements passed all 48,000 checks. All expirations had already been removed from the index, so reopening wrote zero pages.

The larger tail appeared in the second minute of both pairs. Export starts after the timed client finishes. The workload has a fixed order, different populations of values and shared virtual storage. It cannot establish what caused the stalls. A follow-up should vary run order and record storage command timing during the buildup.

The [target comparison](flush-target.md) repeats this mixed workload with identical copies of the loaded files. It measures the time the storage thread spends issuing syncs and checks whether reads can complete while a sync is pending.

## Reproduce

The tables above use checked-in results. Generate them and run the independent small-range checks from the repository root.

```sh
cmake -S . -B build
cmake --build build --target insert_counts
python3 -B ci/mset_report.py
python3 -B ci/mset_restore.py
python3 -B ci/mset_repeat.py
python3 -B ci/resume_report.py docs/results/docker-mset-resume.jsonl
python3 -B tests/mset_runs.py ./build/insert_counts
python3 -B tools/stream_check.py --deadlines docs/results/docker-mset-churn.txt
```

To repeat the scans, redirect each JSON result to a new file. The last argument sets counting threads independently of the simulated loader workers.

```sh
./build/insert_counts 0 100000000000 4 8 65536 6
./build/insert_counts 0 100000000000 64 8 65536 6
./build/insert_counts 99999934440 65560 4 8 65536 2
```

Use the [allocator image](allocator.md#reproduce) on an isolated Linux guest with twelve CPUs and at least 10 GiB available for the temporary images and build. The comparison, interruption and mixed runs use files in the disposable container. The cut suite uses RAM. No host device is exposed. Keep fresh output separate from the archived results.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  -w /out/build towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH PYTHONPATH=/src/ci:/src/tests:/src/tools
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j3 --target route_counts towerd towerctl latency
    python3 -B /src/ci/mset_trial.py /out/runs.jsonl
    python3 -B /src/ci/mset_resume.py /out/resume.jsonl
    python3 -B /src/ci/live_churn_trial.py /out/mixed --coalesce-mset --reopen-pct 95
    python3 -B /src/ci/live_churn_trial.py /out/replacements --coalesce-mset --reopen-pct 95 --restore-sets
    bash /src/ci/stall.sh runtime-mset > /out/cuts.log 2>&1'
sed -n 's/^MSET_RESULT //p' "$out/cuts.log" > "$out/cuts.jsonl"
python3 -B ci/mset_report.py "$out"
python3 -B ci/mset_restore.py "$out/replacements"
python3 -B ci/mset_repeat.py "$out"
python3 -B ci/resume_report.py "$out/resume.jsonl"
python3 -B tools/stream_check.py --deadlines "$out/mixed/stream.txt"
```
