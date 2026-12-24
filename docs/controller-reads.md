# Why another controller's flush can delay a GET

**On the shared file-backed target, synchronous file flushes overlapped 80.8% of the time from issuing a read to target completion.** Across four runs, 63,684 of 80,988 storage-backed GETs overlapped at least one flush on a different controller. The [target](../ci/read_target.c) handles all four controllers on one thread. During a blocking file sync it cannot accept a new read or deliver another completion.

This explains a large part of the waiting in this **local SPDK NVMe/TCP fixture**. The [original 47.25 ms remote tail](remote-ssd.md#what-caused-the-47-ms-tail) used a different storage path. These timings cannot establish its cause. Keep both durability barriers and the current production settings. The first comparison on separate target threads gave mixed results during cleaning.

## Protocol

The [driver](../ci/set_read_trial.py) reuses the [500-connection workload](rate-sweep.md#method) on an ARM64 Linux Docker guest. Each trial offers 8,000 commands/s for three seconds across two client pollers, with 20,400 GETs, 3,600 SETs, 8 KiB values and 225 short TTLs. The native, uncached server uses four owners and four 16,516-page namespaces. The client permits at most 16 outstanding commands per destination. Each SET group permits eight members, coalesces data commands and waits for both barriers. Within each series we restore the same four images from a 16,000-key load, check their hashes and replay the same logical mutations. Seeds differ across series.

- **B** starts cleaning at 75%. **C** uses the [92% control](rate-sweep.md#isolating-cleaning) with enough space for the entire schedule. We verify that B cleans and C does not.
- **T** records client, owner and target timestamps. **U** runs the ordinary binaries without those recordings. **D** is a positive control, delaying every 256th read at the target by at least 350 µs. This includes requests outside foreground GETs. We exclude D and the pilot from the timing totals.
- GET p99 includes all scheduled arrivals through verified replies, including the drain. A GET taking at least 250 µs is late. Unfinished counts requests still outstanding at three seconds, including those awaiting dispatch. Timely SETs counts acknowledgments verified by then. The per-stage columns are p99s for reads with an actual storage command. The percentiles do not add.

## Matching four controllers

In the [pilot](results/controller-reads/pilot) all four owners used queue number 1. The test target resolves each request's subsystem and encodes its zero-based controller number in the upper bits of the queue field. Version 2 reserves 16 queue numbers per controller and rejects unknown subsystem names. Version 1 retains the [single-controller format](read-timing.md#matching-commands-and-polls).

The [replay](../ci/set_read_report.py) matches socket and sequence, owner, controller, queue, command ID, first sector and length. It requires one unused execution inside the read's lifetime and a contiguous slice of the owner's actual polls. Reusing a command ID while its previous command is still open fails validation. Delayed foreground GETs numbered 79 in the pilot, 82 in the first full series and 74 in the second. Every selected target interval covered at least 350 µs.

1. **To target** starts at the initiator's issue marker and ends when the transport calls target execution. This includes submission and waiting for the target thread.
2. **Target** covers execution to the target's completion call. It includes time waiting for the target to process the file I/O result.
3. **Next poll** ends at the first recorded owner poll start after target completion. If the callback arrived inside a poll that had already started, the intervening wait is zero.
4. **Delivery** runs to the initiator callback. **Consume** runs from the callback to the server's data-complete timestamp.

All endpoints share one monotonic clock. The server marks the start of its data interval just after submission. To reconcile with the earlier deadline analysis we count only crossings that fall inside that original interval.

## Shared thread

Across the eight T runs, 161,973 GETs issued a read. The issue-to-target interval alone reached 250 µs on 90,475 reads. At least ten owner poll starts occurred before target execution on 90,165 of those reads. Target execution itself reached 250 µs on 56,863 reads. These sets can overlap.

By target completion, 128,745 reads had already spent 250 µs since issue. Across all 161,973 reads, only 663 spent at least 250 µs between target completion and consumption, including 106 with a wait of that length for the next poll. More frequent polling on the database owner has limited scope to fix these waits.

### Read timing

| Run | GET p99 ms | Late GETs | Unfinished | Timely SETs | Reads | To target µs | Target µs | Next poll µs | Delivery µs | Consume µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 01-CT | 60.16 | 18,636 | 19 | 3,589 | 20,251 | 2285.5 | 1954.7 | 66.0 | 134.5 | 17.6 |
| 02-BT | 297.80 | 19,842 | 1,198 | 3,431 | 20,239 | 1964.2 | 1816.3 | 49.9 | 93.3 | 17.8 |
| 03-BU | 254.02 | 19,855 | 753 | 3,469 | — | — | — | — | — | — |
| 04-CU | 1629.49 | 19,356 | 9,668 | 2,161 | — | — | — | — | — | — |
| 05-CU | 79.56 | 19,227 | 93 | 3,573 | — | — | — | — | — | — |
| 06-BU | 554.70 | 19,899 | 1,393 | 3,387 | — | — | — | — | — | — |
| 07-BT | 876.61 | 20,218 | 2,658 | 3,206 | 20,246 | 2040.9 | 1977.2 | 61.7 | 129.2 | 21.2 |
| 08-CT | 553.65 | 19,033 | 2,626 | 3,220 | 20,249 | 3018.5 | 2974.1 | 119.5 | 163.5 | 26.7 |
| 09-CD | 28.61 | 18,775 | 19 | 3,592 | 20,250 | 2483.4 | 2017.2 | 83.8 | 192.8 | 19.0 |

### Read and flush timing

| Run | GET p99 ms | Late GETs | Unfinished | Timely SETs | Reads | To target µs | Target µs | Next poll µs | Delivery µs | Consume µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 01-CT | 15.97 | 18,457 | 35 | 3,588 | 20,251 | 2160.5 | 1984.0 | 67.3 | 125.6 | 17.3 |
| 02-BT | 941.62 | 20,196 | 3,762 | 3,032 | 20,241 | 2272.8 | 2042.8 | 63.3 | 109.8 | 19.2 |
| 03-BU | 913.31 | 20,225 | 3,547 | 3,079 | — | — | — | — | — | — |
| 04-CU | 27.69 | 18,475 | 25 | 3,585 | — | — | — | — | — | — |
| 05-CU | 189.01 | 19,928 | 930 | 3,450 | — | — | — | — | — | — |
| 06-BU | 819.99 | 19,979 | 3,026 | 3,150 | — | — | — | — | — | — |
| 07-BT | 1075.84 | 20,110 | 4,576 | 2,925 | 20,245 | 2364.7 | 2143.8 | 69.4 | 137.5 | 21.2 |
| 08-CT | 68.68 | 19,407 | 5 | 3,596 | 20,251 | 2410.1 | 1987.6 | 91.2 | 151.2 | 23.7 |
| 09-CD | 166.20 | 18,985 | 33 | 3,583 | 20,251 | 2240.8 | 1943.5 | 83.6 | 132.7 | 20.8 |

Large stalls occurred without tracing. In the first series C reached 1,629.49 ms with cleaning deferred and tracing off. Deferring work can help, but it does not rule out a backlog.

## Synchronous flushes

The AIO backend in the test image calls `fsync` synchronously. The second build records entry and exit of the real call only on the executing thread inside an NVMe FLUSH. It requires one successful call inside each recorded FLUSH, checks command order, and preserves the same two durability barriers. Neither recorder is linked into the production server.

| Run | Reads | File syncs | Syncs ≥250 µs | Reads overlapping another controller's sync | Share of time in any sync |
|---|---:|---:|---:|---:|---:|
| [01-CT](results/controller-reads/sync/01-CT/path.json) | 20,251 | 5,632 | 3,350 | 15,232 | 80.4% |
| [02-BT](results/controller-reads/sync/02-BT/path.json) | 20,241 | 7,662 | 4,068 | 16,299 | 82.0% |
| [07-BT](results/controller-reads/sync/07-BT/path.json) | 20,245 | 7,650 | 4,085 | 16,425 | 81.9% |
| [08-CT](results/controller-reads/sync/08-CT/path.json) | 20,251 | 5,057 | 3,038 | 15,728 | 78.9% |

We intersect each read's issue-to-target-completion interval with the disjoint file sync intervals. Of 62.616 seconds summed across reads, 32.344 seconds overlapped a sync before target execution and 18.252 seconds during target execution. Other controllers accounted for 37.975 seconds. Concurrent reads can overlap the same call, so these numbers describe request time. They cannot predict the savings from a different backend.

Of 30,810 GETs whose 250 µs deadline fell between command issue and target completion, 24,722 crossed it during a file sync. In 17,762 cases (57.7%), that sync belonged to another controller. This count uses the initiator issue marker, slightly before the server's data interval. It excludes GETs whose deadline passed while waiting to send or in an earlier server stage.

A [follow-up experiment](flush-target.md) changes the file sync itself while retaining one target thread. It records the issuing interval and completion separately, with submission and completion failures at each durability barrier.

## One thread per controller

This [untraced comparison](results/controller-reads/cores) alternates a shared target thread (S) and four target threads (F). A separate [queue check](../ci/nvme_activity.py) verifies actual placement using SPDK statistics, including one I/O queue per thread on CPUs 1, 3, 5 and 7 for F. The four owner CPUs and two client CPUs stay fixed. Mean device times use the file backend's own statistics, including background I/O between opening the populated store and stopping the timed server.

| Run | GET p99 ms | Late GETs | Unfinished | Timely SETs | Mean device read µs | Mean device write µs |
|---|---:|---:|---:|---:|---:|---:|
| 01-BS | 636.49 | 20,091 | 1,878 | 3,322 | 176.3 | 276.8 |
| 02-BF | 1826.62 | 20,228 | 8,450 | 2,349 | 329.5 | 414.0 |
| 03-CF | 6.98 | 16,825 | 44 | 3,591 | 157.5 | 193.9 |
| 04-CS | 770.70 | 20,121 | 4,025 | 3,009 | 231.3 | 540.7 |
| 05-CS | 88.47 | 18,857 | 13 | 3,596 | 177.1 | 334.5 |
| 06-CF | 8.80 | 16,416 | 10 | 3,595 | 167.6 | 254.4 |
| 07-BF | 164.36 | 19,517 | 85 | 3,572 | 165.2 | 257.1 |
| 08-BS | 3292.53 | 20,050 | 8,667 | 2,329 | 255.0 | 530.6 |

With cleaning deferred, F lowered GET p99 in both orders and reduced late GETs from 38,978 to 33,241. With cleaning active, one pair got worse and one got better. These trials also change the number of active CPUs. They cannot establish how much changing thread placement alone would help a dedicated physical controller. The next hardware comparison needs independent client and storage resources and enough time to force repeated log reuse.

## Recovery and reproduction

All 28 runs, including the pilot and positive controls, completed 672,000 requests. All 100,800 durable SETs were acknowledged, 90,183 by the scheduled deadline. All 448,000 value and expiry checks passed after losing the server and target processes. The [offline audit](rate-sweep.md#accounting-for-cold-writes) accounted for 67 expiry deletions and 536 KiB of cold writes. The guest remained powered. No run passed the GET goal.

Use the [allocator image](allocator.md#reproduce) with at least 12 Linux guest CPUs. The [script](../ci/set_read_path.sh) builds both targets and creates the disposable controllers inside the isolated guest. Add `--pilot` after the script name for a shorter check of both recorder builds.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/set_read_path.sh
```

Rebuild the tables from the [archive](results/controller-reads) without SPDK.

```sh
python3 -B ci/set_read_report.py docs/results/controller-reads/base --markdown
python3 -B ci/set_read_report.py docs/results/controller-reads/sync --fsync --markdown
python3 -B ci/set_read_report.py docs/results/controller-reads/cores --placement --markdown
python3 -B tests/set_read_path.py
```

Every run retains the client stream and recovery receipt. Traced runs include derived measurements. The [test](../tests/set_read_path.py) also rebuilds the first sync profile from the retained raw recordings. Use `--replay` on a fresh series with all recordings to rebuild every profile. Omit `--markdown` for JSON lines.
