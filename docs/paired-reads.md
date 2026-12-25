# GET latency during paired reads

**Keep `--async-mget` off by default.** With storage deliberately delayed, both native and Seastar could answer another client before the paired read completed. Under encrypted 85/15 traffic, all four trials missed the 250 µs scheduled GET p99 goal. The best result was 2.576 ms. The second asynchronous run was over 150 times slower.

## What changed

The [sparse verifier](sparse-scan.md) asks for up to seven values and their remaining lifetimes on one owner using [`TOWER.MGETPTTL`](server.md#reading-a-value-and-its-remaining-lifetime). Previously that command waited synchronously even with `--async-mget`. It now uses the [same scheduling limits as MGET](async-mget.md#request-ordering) on a sealed index.

- One owner records the time once. Each value and expiry come from the same verified record. A key expiring between the first and last completion retains its original remaining lifetime. Missing or already expired keys get the negotiated null and `-2`. Persistent keys get `-1`.
- At depth eight, a seven-key call can reserve seven slots. At least one slot remains available to other GETs. Equal cold extents can share a transfer. Values and expiry replies are copied before the device reuses that memory. A later duplicate can reuse the encoded pair.
- Writes, other arrays and maintenance wait for the complete array. The server can continue with independent GETs subject to its ordering and work limits. Always stop writers for a full recovery audit. Separate calls have separate snapshots.
- `INFO` counts asynchronously started arrays in `mgets` and the paired subset in `mget_paired`. The counters use the `reactor_N_` prefix with multiple owners. A disconnected client can still count as a start.

## Delayed storage

The [test](../tests/runtime_mget.py) sent a seven-key command and waited about 40 ms before issuing a missing-key GET on a second socket. Every target read carried a 250 ms delay. A third socket queued a SET and a following GET. The array had to return the old bytes and the follower had to return the acknowledged update. All four arrays took at least 250 ms.

| Runtime | Inline miss | Async miss |
|---|---:|---:|
| Native | 205.168 ms | 56.25 µs |
| Seastar | 205.172 ms | 104.50 µs |

These [individual observations](results/paired-reads/delay.txt) check progress. They provide no estimate of p99. An earlier run measured 142 µs and 109 µs for the two asynchronous misses. An edit to the running test script caused a shell error at exit, so the table uses a complete rerun. That run also passed [forwarded RESP3, client resets, SIGKILL, recovery and encrypted pipelines](../tests/owner_mget.py) on two native owners.

## Four encrypted load trials

On each fresh RAM-backed SPDK NVMe/TCP target, four native owners served 20 mutually authenticated TLS clients at 16,000 scheduled operations per second for 12 seconds. Those clients sent 163,200 GETs and 28,800 durable SETs per trial against 7,820 keys. A separate encrypted connection issued 100 paired commands per second, rotating owners and checking seven stable 8 KiB values and seven persistent lifetimes per command. This extra traffic is outside the 85/15 counts. Both paths used the same handshake limit, scheduling budgets and disabled page cache.

| Path | GET p99 ms | Dispatch p99 ms | Round trip p99 ms | Late GETs | Blocked time | Array p99 ms | GETs during arrays | Refused SETs | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 159.384 | 158.597 | 2.126 | 23,448 | 96.3% | 51.040 | 0 | 0 | 7,820 |
| Async | 2.576 | 1.626 | 0.545 | 5,139 | 53.2% | 5.337 | 273 | 0 | 7,820 |
| Async | 405.275 | 404.226 | 4.211 | 51,749 | 98.8% | 178.987 | 465 | 0 | 7,820 |
| Inline | 622.854 | 621.806 | 2.294 | 30,133 | 99.6% | 471.008 | 0 | 0 | 7,820 |

The [schedule and counters](results/paired-reads/load.jsonl) show 738 GET admissions while asynchronous arrays held the owner. The second asynchronous run had a lower p99 than its inline control and **21,616 more late GETs**. A late GET takes at least 250 µs from its scheduled arrival. The dispatch and round trip percentiles cover different requests and cannot be added. Blocked time is the share of aggregate scheduled GET time spent waiting for a preceding reply on that socket.

Three runs spent over 96% of their cumulative GET time behind previous replies. This explains how delays can spread through the workload. Even the smallest round trip p99 exceeded 250 µs. These four runs do not identify what started the original [47 ms tail](remote-reply-slots.md#checking-the-original-47-ms-tail). Repeat with independent physical hosts and trace the first delayed exchange before recommending a change.

## When an owner can still answer another client

Across these four runs **at least 23,018 GETs waited 47.185920 ms or longer just for the previous reply on their connection**. The threshold is the lower edge of the [original virtual SSD p99 bin](remote-ssd.md#what-caused-the-47-ms-tail). These observations come from the new local trials. The original minute used another machine and did not have the extra array client.

| Run | Minimum GETs waiting ≥47.185920 ms | Late on RTT alone | Residual p99 low ms | Residual p99 high ms |
|---|---:|---:|---:|---:|
| 1 | 1,628 | 13,308 | 2.121728 | 11.078635 |
| 2 | 0 | 3,180 | 0.543744 | 2.150399 |
| 3 | 9,118 | 27,712 | 4.202496 | 18.891378 |
| 4 | 12,272 | 14,182 | 2.289664 | 11.793786 |

The [wait calculation](../ci/poll_report.py) uses the recorded late counts, waiting time, and latency ranks to bound the number of long waits. In run 2 the maximum GET took 22.927 ms, so no GET could have reached the threshold. The [residual interval](../ci/pcie_wait.py) bounds p99 after subtracting only the previous-reply wait from each observed GET. It keeps dispatch after release and the full round trip. It does not predict the effect of pipelining. **58,382 GETs took at least 250 µs on the round trip alone.** Every run still fails the target under that subtraction.

The companion client used the same monotonic clock and start time. At the three boundaries below, each owner completed at least one array while foreground GETs were already stuck behind a previous reply. The largest queue affected at least 17 of the 20 sockets. A single socket stall or a continuous freeze of the entire guest cannot account for that whole interval. Shorter stalls and delayed recovery from them remain possible.

| Run | Second | Backlog | Interval ms | Arrays by owner | Queued GETs ≥ | Sockets ≥ |
|---|---:|---:|---:|---:|---:|---:|
| 3 | 4 | 4,189 | 47.185920 | 1/2/2/1 | 2,884 | 11 |
| 3 | 8 | 3,199 | 47.185920 | 1/1/2/1 | 2,043 | 16 |
| 4 | 4 | 9,377 | 95.616832 | 1/1/1/1 | 6,634 | 17 |

Only boundaries with a positive lower bound appear. The array counts follow owner order 0 through 3. The counts cover complete calls from immediately before issuing the command to after checking its response. A queued GET was due before the interval started and its preceding reply was still outstanding at the end. It need not have reached the server.

### Deriving the lower bounds

1. End the interval at a scheduled second boundary. Start at the earlier of 47.185920 ms before that boundary and the start of the fourth most recent completed array. The four serial calls rotate through every owner.
2. From the unfinished count, subtract every command unfinished at the previous boundary, all slots scheduled in the interval and one possible leading command per socket. Each remaining command had an unfinished predecessor. Using only arrivals from the current second avoids counting them in two rows.
3. The qualifying commands form a contiguous stretch on each affected socket. All 20 phases of the schedule have at least `floor(17 × n / 20)` GETs in any stretch of `n` commands. Allow each socket up to 19/20 of a GET in rounding loss. For run 4, removing 1 earlier command, 1,529 recent arrivals and 20 possible leaders from 9,377 leaves 7,827 commands. At least 6,634 were GETs.
4. Every such GET has age above the interval length and below the maximum GET latency for its arrival second. Count how many 1.25 ms slots on one socket can fit in that range. At most 17 of each 20 can be GETs. Even allowing every remaining partial slot to be a GET gives a minimum of 17 sockets in run 4.

The [regression test](../tests/paired_reads_archive.py) checks all phases of the actual schedule and compares the bounds against explicit queues of different sizes, including a call starting exactly on a slot boundary.

## Recovery after a live interruption

A separate [drill](../ci/sparse_epoch_trial.py) used four RAM-backed controller images, 16 encrypted connections, depth 16, 256-byte keys and mixed 128-byte, 512-byte and 8 KiB values. The server died during the continuous 85/15 schedule. The target restarted over the same files. Four fresh server processes then read each population with 32 native verifier workers. Each pass had to match the same owner state and recovery decisions. The workload processes had exited before verification.

- The [65,536-key pilot](results/paired-reads/pilot/result.json) recorded 112,050 replies and 16,792 acknowledged SETs. The 37 unresolved SETs retained their previous values.
- The [1,048,576-key run](results/paired-reads/full/result.json) recorded 1,008,051 replies and 151,215 acknowledged SETs covering 140,850 changed keys. Of the 256 commands still in flight, 39 were SETs. All 39 retained their previous values. Both paths checked every key and expiry, read identical images and issued zero writes on reopen.

| Run | Path | Open s | Scan s | Audit s | Batches | Reads | Bytes read |
|---|---:|---:|---:|---:|---:|---:|---:|
| pilot | Inline | 0.224 | 0.218 | 0.414 | 9,387 | 57,796 | 236,732,416 |
| pilot | Async | 0.221 | 0.254 | 0.486 | 9,387 | 56,829 | 236,965,888 |
| pilot | Async | 0.224 | 0.181 | 0.377 | 9,387 | 56,829 | 236,965,888 |
| pilot | Inline | 0.223 | 0.328 | 0.545 | 9,387 | 57,796 | 236,732,416 |
| full | Inline | 0.534 | 2.856 | 4.795 | 149,842 | 893,167 | 3,658,436,608 |
| full | Async | 0.539 | 2.792 | 4.698 | 149,849 | 878,417 | 3,665,113,088 |
| full | Async | 0.536 | 2.494 | 4.406 | 149,850 | 878,414 | 3,665,100,800 |
| full | Inline | 0.543 | 3.449 | 5.430 | 149,851 | 893,351 | 3,659,190,272 |

Open measures server startup. Scan includes resolving uncertain keys with separate GET and PTTL calls. Audit adds client ledger replay. The last two columns cover only the scan. The target had already issued three reads totaling 40,960 bytes on each controller before the first server started. The [report](../ci/paired_reads_report.py) reconciles that baseline, all four cold opens and all four scans with final device totals.

Workers claim blocks dynamically and can finish with different partial batches. Both asynchronous passes on the larger image used about 1.7% fewer read commands and about 0.2% more bytes. Inline reads gather unique pages. The asynchronous path can read a multi-page record in one command but shares only matching extents. Partially overlapping ranges can therefore reread pages.

The first million-key drill, before the target baseline was recorded, took 3.054 and 2.851 seconds inline and 2.887 and 3.979 seconds asynchronously. That run recovered 151,211 acknowledged SETs and retained the previous values for 41 pending keys. The speed advantage in the table did not repeat consistently. These are process interruptions on virtual storage. Physical power loss, required drive capacity, 100 billion live records and sustained SSD wear still need separate tests.

## Reproduce

Run the [offline Linux image](allocator.md#reproduce) with at least 13 guest CPUs. Keep the working directory and output mount separate. The fixture creates disposable devices in the guest and requires isolated networking.

```sh
set -eu
out=$(mktemp -d)
for suite in runtime-mget mget-paired; do
    docker run --rm --init --network none --shm-size=2g --memory=3900m --memory-swap=3900m \
      -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
      -e PYTHONPATH=/src/ci:/src/tests:/src/tools towerdb-allocator bash /src/ci/stall.sh "$suite"
done
docker run --rm --network none --memory=3900m --memory-swap=3900m \
    -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator \
    cmake --build /out/build --target live_verify
run_paired_scan() {
    name=$1
    shift
    docker run --rm --init --network none --shm-size=2g --memory=3900m --memory-swap=3900m \
      -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
      -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib towerdb-allocator \
      python3 -B /src/ci/sparse_epoch_trial.py "/out/$name" --continuous --page-policy separate \
      --reclaim-window pages --pipeline-depth 16 --paired-scans "$@"
}
run_paired_scan pilot --pilot
run_paired_scan full
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_footprint async_mget_tests
python3 -B ci/paired_reads_report.py build/packed_footprint --folder "$out" --logs "$out"
ctest --test-dir build -R '^(async_mget|paired_reads_archive)$' --output-on-failure
```

The last command checks the [simulator](../tests/async_mget.cpp) and [archived evidence](../tests/paired_reads_archive.py). The simulator covers the largest signed RESP lifetime and overflow, invalid arguments, injected storage faults, collisions, and duplicate replies across windows.
