# Asynchronous writes into the next bank

## Decision

**Keep synchronous destination writes as the default.** The asynchronous path let owners submit 503,814 GET reads while draining 992,554 checkpoint extents. It reduced scheduled GET P99 in six of eight matched comparisons. All four uniform comparisons improved, while hot-key latency got worse in both first-series pairs and better in both repeat pairs. With asynchronous writes enabled, hot GET P99 ranged from 386 µs to 229 ms. SET P99 improved in four of eight pairs.

Both policies left the active bank with just the deletion reserve. The [steady-state lower bound](performance.md#minimum-cleaning-rate-at-844-live-fill) is 9.78× for this layout. Out of 231,024 scheduled writes per policy, synchronous appends refused 74,565 (32.28%) and asynchronous appends refused 70,478 (30.51%). Aggregate engine write amplification was 10.15× and 10.16× respectively. The only run under 250 µs GET P99 was a synchronous hot run with 8,303 refusals. The [paired traces](refusals.md) show how to isolate the periods in which a maximum-size SET cannot fit.

Across sixteen untraced runs, 2,926,957 operations succeeded and 145,043 writes were refused. There were 847 bank switches, no aborted copies and no queue rejections. All 36,864 expected payloads matched after process restart. The latency client repeats each key's payload. See the separate version check below. These short virtualized tests do not establish sustainable throughput, remote service latency or physical power-loss safety.

## What the owner does

The optional `--async-appends` flag needs [asynchronous checkpoint reads](async-checkpoint.md) and their existing SPDK, read-depth and durable publication settings. The native and Seastar servers share the same [reactor](../src/reactor.hpp). Disk layout, active index and acknowledgment rules are unchanged.

1. The owner checks the identity of the checkpoint and each planned source address. The [engine](../src/engine.cpp) applies a non-final window to the unpublished destination index. It keeps sealed extents alive in the same vector used for foreground writes. Full-key comparisons can read staged bytes.
2. The [writer](../src/io.hpp) submits one extent at a time through the existing DMA buffer. Only the destination bank is writable. Up to eight positions and one partial page from the previous window can contribute at most nine extents, each bounded at three 4 KiB pages. Work budgets halve the position count. With maximum-sized records and four positions the measured peak was four extents.
3. Independent GETs may read the authoritative bank. A pending mutation still gates dependent reads. At most one read depth of new GET device reads can enter during this batch. The owner polls completions, updates the page cache and releases staged storage before another mutation, maintenance pass, switch or reuse can run. Even an aborted destination drains all submitted work. Shutdown waits for transfers. Submission or completion errors fence the owner.
4. Shadow completion does not issue a descriptor, advance the generation or acknowledge a client. The final window and any maintenance called inline before a command remain synchronous. Both barriers still surround descriptor publication. Destination key checks, foreground mirroring and the final switch can still delay a socket poll.

INFO exposes the flag in `async_appends`. The accepting reactor reports `append_batches`, `append_extents`, the maximum extent count in `append_peak` and foreground device reads submitted during those writes in `gets_during_append`. These counts measure submissions. They cannot establish that the GET finished before the write. When enabled on multiple owners, use `reactor_I_append_extents` and `reactor_I_gets_during_append`. The per-owner publishing flag includes this period of exclusive access to the writer.

## Correctness

The [reactor tests](../tests/reactor.cpp) hold the first transfer of a four-extent batch with an overwrite and a dependent GET queued. Two independent reads finish. A third waits for progress. Separate runs interrupt each of four submissions and completions, disconnect the writer during shutdown, reject incompatible publication attempts and compare two 10,000-command churn runs against a version history with cache eviction.

An additional case deliberately changes packing order. Four small and large record pairs fit in twelve pages. Copying all large records first would require sixteen pages in a fifteen-page bank. The engine aborts after staging a two-page extent. The test pauses that transfer, queues deletion and a new checkpoint, and ensures both wait for the transfer. Reopening must recover the seven surviving keys. The test runs with both reserved and freshly allocated indexes.

The [fault model](../tests/crash.cpp) exercises paired updates and deletes across the copy cursor, out-of-order source completions, two bank switches, nine retained byte lengths and both allocation policies. With and without vacant-slot skipping, it covers 1,692 interruptions, 1,188 after acknowledgment, and 72 completions. All restarts verified the paired mutation, the unrelated value and the latest required state.

### Recovery under load

The [recovery runs](results/docker-appends-recovery.txt) are separate from the performance comparison. On a delayed SPDK target, the [native and Seastar owners](../tests/runtime_copy.py) each completed two switches and 72 acknowledged changes before a process kill during a third copy. Each opened the other's data. All 7,168 key checks passed in each series. Seastar used its timer fallback in the unprivileged container and could not enable real-time scheduling.

The [versioned drill](operations.md#checking-versions-across-spdk-export-and-restore) with asynchronous appends recorded 12,800 SETs across 222 switches on one, two and four owners. Every owner submitted asynchronous destination writes. All 6,400 latest values matched on the original namespace after a kill, on a separate file restore and again after repairing and reopening the file copy. All three stale versions were rejected. Export wrote and unmapped zero bytes on each source.

The first [multicore checks](../tests/spdk_group.py) overlapped another SPDK fixture pinned to some of the same CPUs. Two owners completed all 192,000 scheduled operations, but only 25,543 by the deadline. GET P99 reached 54.0 seconds. With four owners a client request failed, invalidating the run. The server then exceeded the 12-second shutdown limit. The earlier client recorded no further reason for the failure. CPU contention is plausible. This run cannot distinguish starvation from a storage or scheduling defect.

A second run isolated the multicore checks from the other fixtures. Each width completed 192,000 requests at an offered 32,000/s, including 191,995 in the six-second window. GET P99 was 92.0 ms with two owners and 27.7 ms with four. Both reopened 4,096 values including a version marker per owner after SIGKILL and passed 1,200 Redis differential commands and 60 expiry checks. The [updated client](fill.md#test-design) distinguishes plain TCP receive timeouts, premature close and mismatched reply bytes. The [controlled repeat](contention.md) isolates CPU sharing at the target, owner and client.

## Performance

The [fixture](../ci/fill_trial.py) holds [high-fill settings](scan.md) constant at the default 50% step with four-position scans, deferred mirrors, no empty-slot skipping and synchronous overwrite checks. A single pinned native reactor serves sixteen authenticated clients on a 64 MiB Linux ARM64 RAM-backed NVMe/TCP namespace. Each trial preloads 2,304 binary 256-byte keys with 8 KiB values at 84.4% live fill. The client schedules 16,000 operations/s for twelve seconds with the same 85/15 stream. Hot directs 90% to 128 keys. Every trial uses a new namespace, stops the server with SIGKILL and verifies the population and payloads after reopening.

Each series uses the order sync, async, async, sync within each distribution. The first series completed and verified all eight cases. Editing the shell driver during the run caused a trailing parse error after the last result. All eight records passed the [independent accounting checks](../ci/fill_report.py). The repeat used a fixed script in a fresh directory, checked the script against its original and exited successfully. Between series the server gained per-owner counters used only with multiple reactors.

Latency in µs starts at scheduled arrival. Good operations/s includes drain. CPU is server time per attempt including preload. Write amplification divides all engine writes by encoded bytes of successful SETs, including preload. Separate latency percentiles cannot be subtracted.

### First series

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 66,846.7 | 96,206.8 | 2,641.9 | 20,163 | 8,715 | 183,284 | 15,274 | 55.58 |
| 2304-uniform-async-1 | 252.4 | 6,217.7 | 479.2 | 20,985 | 7,893 | 184,107 | 15,342 | 55.27 |
| 2304-uniform-async-2 | 360.4 | 16,252.9 | 472.6 | 20,601 | 8,277 | 183,722 | 15,310 | 55.69 |
| 2304-uniform-sync-2 | 7,241.7 | 27,557.9 | 3,772.4 | 18,986 | 9,892 | 182,106 | 15,176 | 57.54 |
| 2304-hot-sync-1 | 353.3 | 5,685.2 | 559.1 | 20,253 | 8,625 | 183,374 | 15,281 | 56.20 |
| 2304-hot-async-1 | 228,851.7 | 267,124.7 | 40,632.3 | 20,086 | 8,792 | 183,207 | 15,267 | 56.15 |
| 2304-hot-async-2 | 38,928.4 | 78,643.2 | 55,902.2 | 20,738 | 8,140 | 183,859 | 15,322 | 55.33 |
| 2304-hot-sync-2 | 247.3 | 546.8 | 439.3 | 20,575 | 8,303 | 183,696 | 15,308 | 55.69 |

| Case | Switches | Aborts | Min free pages | SETs left | Mirrored | Deferred | Shadow pages | Total pages written | WA |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 54 | 0 | 1 | 0 | 2,612 | 7,643 | 381,018 | 470,940 | 10.14 |
| 2304-uniform-async-1 | 56 | 0 | 1 | 0 | 2,812 | 7,872 | 398,511 | 491,723 | 10.21 |
| 2304-uniform-async-2 | 55 | 0 | 1 | 0 | 2,610 | 7,863 | 387,924 | 479,599 | 10.13 |
| 2304-uniform-sync-2 | 50 | 0 | 1 | 0 | 2,158 | 7,487 | 357,120 | 442,330 | 10.05 |
| 2304-hot-sync-1 | 55 | 0 | 1 | 0 | 2,833 | 7,534 | 388,590 | 478,873 | 10.27 |
| 2304-hot-async-1 | 54 | 0 | 1 | 0 | 2,840 | 7,391 | 386,973 | 476,587 | 10.30 |
| 2304-hot-async-2 | 56 | 0 | 1 | 0 | 2,939 | 7,584 | 395,823 | 488,047 | 10.25 |
| 2304-hot-sync-2 | 56 | 0 | 1 | 0 | 2,953 | 7,567 | 395,856 | 487,428 | 10.31 |

| Case | Batches | Extents | Max batch | GETs during append | GET dispatch P99 µs | GET RTT P99 µs | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 0 | 0 | 0 | 0 | 65,929.2 | 805.9 | 0.02 |
| 2304-uniform-async-1 | 87,980 | 129,969 | 4 | 62,512 | 80.6 | 208.1 | 0.00 |
| 2304-uniform-async-2 | 85,735 | 126,643 | 4 | 63,065 | 92.7 | 270.3 | 0.00 |
| 2304-uniform-sync-2 | 0 | 0 | 0 | 0 | 6,266.9 | 1,120.3 | 0.03 |
| 2304-hot-sync-1 | 0 | 0 | 0 | 0 | 70.8 | 306.7 | 0.07 |
| 2304-hot-async-1 | 85,368 | 126,097 | 4 | 62,732 | 227,803.1 | 873.5 | 0.04 |
| 2304-hot-async-2 | 87,292 | 128,946 | 4 | 63,426 | 38,076.4 | 388.1 | 0.04 |
| 2304-hot-sync-2 | 0 | 0 | 0 | 0 | 50.9 | 223.5 | 0.01 |

### Repeat

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 7,782.4 | 30,670.8 | 1,650.7 | 19,700 | 9,178 | 182,819 | 15,235 | 57.69 |
| 2304-uniform-async-1 | 2,070.5 | 23,527.4 | 7,626.8 | 20,256 | 8,622 | 183,377 | 15,281 | 56.41 |
| 2304-uniform-async-2 | 67,239.9 | 88,735.7 | 76,939.3 | 17,218 | 11,660 | 180,336 | 15,028 | 58.41 |
| 2304-uniform-sync-2 | 125,435.9 | 161,218.6 | 49,479.7 | 17,564 | 11,314 | 180,684 | 15,057 | 58.16 |
| 2304-hot-sync-1 | 106,823.7 | 144,441.3 | 121,241.6 | 19,813 | 9,065 | 182,932 | 15,244 | 56.41 |
| 2304-hot-async-1 | 386.0 | 5,308.4 | 581.6 | 20,446 | 8,432 | 183,565 | 15,297 | 55.79 |
| 2304-hot-async-2 | 16,564.2 | 35,913.7 | 21,561.3 | 20,216 | 8,662 | 183,338 | 15,278 | 56.20 |
| 2304-hot-sync-2 | 182,190.1 | 202,899.5 | 45,875.2 | 19,405 | 9,473 | 182,526 | 15,211 | 56.10 |

| Case | Switches | Aborts | Min free pages | SETs left | Mirrored | Deferred | Shadow pages | Total pages written | WA |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 52 | 0 | 1 | 0 | 2,319 | 7,692 | 372,840 | 460,908 | 10.13 |
| 2304-uniform-async-1 | 54 | 0 | 1 | 0 | 2,478 | 7,847 | 380,613 | 470,907 | 10.10 |
| 2304-uniform-async-2 | 45 | 0 | 1 | 0 | 1,805 | 6,960 | 318,963 | 397,096 | 9.84 |
| 2304-uniform-sync-2 | 46 | 0 | 1 | 0 | 1,989 | 6,994 | 330,084 | 409,602 | 9.97 |
| 2304-hot-sync-1 | 53 | 0 | 1 | 0 | 2,656 | 7,425 | 376,968 | 465,489 | 10.18 |
| 2304-hot-async-1 | 55 | 0 | 1 | 0 | 2,807 | 7,567 | 388,521 | 479,576 | 10.20 |
| 2304-hot-async-2 | 54 | 0 | 1 | 0 | 2,688 | 7,597 | 384,558 | 474,692 | 10.20 |
| 2304-hot-sync-2 | 52 | 0 | 1 | 0 | 2,545 | 7,326 | 366,993 | 453,881 | 10.11 |

| Case | Batches | Extents | Max batch | GETs during append | GET dispatch P99 µs | GET RTT P99 µs | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2304-uniform-sync-1 | 0 | 0 | 0 | 0 | 6,783.0 | 510.0 | 0.07 |
| 2304-uniform-async-1 | 84,174 | 124,339 | 4 | 63,844 | 1,263.6 | 414.7 | 0.06 |
| 2304-uniform-async-2 | 70,714 | 104,471 | 4 | 60,848 | 66,322.4 | 1,744.9 | 0.37 |
| 2304-uniform-sync-2 | 0 | 0 | 0 | 0 | 124,518.4 | 2,068.5 | 0.05 |
| 2304-hot-sync-1 | 0 | 0 | 0 | 0 | 105,775.1 | 565.2 | 0.13 |
| 2304-hot-async-1 | 85,735 | 126,645 | 4 | 63,408 | 81.5 | 292.4 | 0.07 |
| 2304-hot-async-2 | 84,918 | 125,444 | 4 | 63,979 | 15,761.4 | 503.8 | 0.00 |
| 2304-hot-sync-2 | 0 | 0 | 0 | 0 | 181,141.5 | 1,014.8 | 0.03 |

## Reproduce

Follow the [SPDK image and CPU allocation](fill.md#reproduce). Use a new output directory for each series. The [first series](results/docker-dest.jsonl) and the [repeat](results/docker-dest-repeat.jsonl) retain client latency summaries, page counts, generation and restart checks.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh dest
python3 -B ci/fill_report.py "$out" --dest --save "$out/summary.jsonl"
python3 -B ci/fill_report.py docs/results/docker-dest.jsonl --dest
python3 -B ci/fill_report.py docs/results/docker-dest-repeat.jsonl --dest
docker run --rm --network none -v "$PWD:/src:ro" towerdb-spdk bash /src/ci/stall.sh witness-appends
docker run --rm --network none -v "$PWD:/src:ro" towerdb-seastar bash /src/ci/stall.sh runtime-appends
```
