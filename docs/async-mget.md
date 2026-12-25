# Serving GETs during an owner-local MGET

**Keep `--async-mget` disabled by default.** The option prevented an unrelated GET from waiting for a delayed MGET on both native and Seastar. Under concurrent encrypted traffic, [eight runs with matched admission limits](#matched-admission-and-stall-timing) all missed the 250 µs scheduled GET p99 target. Waiting for the preceding reply on a connection dominated the worst runs.

## Request ordering

The switch covers both `MGET` and [`TOWER.MGETPTTL`](paired-reads.md). Paired reads have a seven-key cap. They append each remaining lifetime to the corresponding value before releasing the storage slot.

Enable this experiment on an SPDK reactor with durable acknowledgment, `--overlap-reads`, `--read-depth` of at least two and either `--yield-reads` or `--work-budgets`. The native server supports one or more owners. The Seastar adapter supports one. The server still rejects arrays that cross owners.

- The [reactor](../src/reactor.hpp) lets earlier reads and publications drain before starting a valid MGET. It samples wall time once. Writes, other arrays and maintenance wait until it has encoded the full reply. Thus later keys in the array retain the same expiry boundary as the first key.
- The [array reader](../src/async_mget.hpp) reserves up to eight high slots, capped by the number of keys and the configured depth minus one. The remaining low slots permit independent GETs. Each such DMA submission consumes one credit for the life of this array. Hits and index misses need no DMA. Once credits are exhausted further GETs queue. The earlier queued-key and work limits still apply.
- One window covers at most twice the reserved slots, up to 16 arguments. Keys in the same window that need the same cold block range share a transfer. Repeated keys in later windows reuse the previously encoded answer. There can be several rounds of reads if the window contains more distinct cold extents than available slots. Another round starts after the older submissions drain.
- Each candidate must pass length, CRC32C and full binary key checks. A fingerprint collision continues at the [next candidate](../src/engine.cpp) without a synchronous read. Replies are owned strings before the DMA slot is released. Missing values use the negotiated RESP version. The socket receives one ordered array after every member is ready.
- A disconnect detaches the local reply. Already submitted reads drain before reuse. A forwarded request may complete on the remote owner after the originating socket closes. Device errors fence the owner. No partial array can reach the client.

`INFO` exposes `async_mget`. When enabled it also reports `mgets` (both kinds of array started), `mget_paired` (the `TOWER.MGETPTTL` subset), `mget_reads` (DMA submissions), `mget_shared` (shared cold transfers or previous-window replies), `mget_collisions` (candidate mismatches) and `gets_during_mget` (single GET admissions during the array). Grouped reactors use the `reactor_N_` prefix. `async_gets` still counts single GET transfers. `publishing` includes the array while it prevents mutations.

[Adding `--sector-gets`](array-sectors.md) on an uncached reactor lets keys sharing a cold extent contribute to one sector-aligned read. `mget_read_bytes` tracks submitted bytes, `mget_trimmed_reads` counts shorter transfers and `mget_bytes_saved` gives their reduction relative to full pages. Both switches default to off.

## Delayed device

The [socket comparison](../tests/runtime_mget.py) imposed a 250 ms read delay on an SPDK RAM target with caching off. Each client sent a missing-key GET about 40 ms after an MGET on a different connection. A third connection pipelined an overwrite and a GET. The array had to return the previous value in every position and the subsequent GET had to return the overwrite. Both paths reopened the same storage after changing runtimes.

The [timing records](results/docker-mget-delay.txt) give the runtime, async flag, number of arguments excluding the verb, elapsed miss time in nanoseconds and elapsed array time in nanoseconds. These are individual measurements on the same VM.

| Runtime | Inline miss range | Async miss range | Async MGET with 4 distinct cold keys | Async MGET with 8 distinct cold keys |
|---|---:|---:|---:|---:|
| Native | 200.1–207.7 ms | 61.4–113.0 µs | 250.4 ms | 500.4 ms |
| Seastar | 200.3–207.7 ms | 97.5–169.8 µs | 250.4 ms | 500.4 ms |

At depth eight, a maximum of seven array transfers can proceed at once. The eighth distinct cold key costs a second device wait. Inline MGET completed that case in about 250 ms on both runtimes. The option trades some array latency for progress on other connections.

In a [two-owner test](../tests/owner_mget.py) with a 50 ms delay, an independent cold GET finished in 50.12 ms while a forwarded MGET was still outstanding. It also checked a fragmented binary request, RESP3 nulls, pipelining, cross-owner rejection, a connection reset and an acknowledged update followed by SIGKILL. The default path verified 18 values and one absence after restart. A further reopen checked an encrypted pipeline including 127 full-size values.

## Concurrent encrypted traffic

The [driver](../ci/mget_trial.py) used four native owners on CPUs 2, 4, 6 and 8, a RAM-backed 64 MiB NVMe/TCP namespace on CPU 1, mutual TLS, AUTH, durable writes, no cache and packed reclamation at 93%. The 20 persistent connections on CPUs 10 and 11 issued 16,000 commands per second for 12 seconds. The 7,820 records mix 8, 64 and 256-byte keys and 1, 4 and 8 KiB values. Each run includes 163,200 GETs, 28,800 SETs and expiry at 100 ms on selected writes.

A separate authenticated connection on CPU 3 scheduled one MGET every 10 ms, rotating owners. Each read 16 distinct 8 KiB values. The [ledger](../ci/mget_report.py) selects keys that never change during that schedule. The client compared all bytes and the response order. This adds 1,200 arrays to each 85/15 workload and changes the total traffic mix. We keep this comparison separate from the [single-key latency register](validation.md#recent-latency-and-capacity-checks).

**Correction to the original comparison.** The driver mistook names starting with `cycle-nativeinlinearray` for a handshake experiment. Inline runs set `--mtls-pending 32`. Async runs inherited the [default](../src/reactor_group.hpp) of 512. Only the inline runs recorded the pending limit and handshake counters. Both paths accepted all 22 expected connections after setup, including preload. The results describe those observations but cannot isolate the effect of async MGET.

The [eight runs](results/docker-mget-load.jsonl) used the same server and benchmark binaries. Each block reversed the order within a pair. The second block also reversed the starting mode. Latencies start at scheduled arrival and end after verification. MGET p99 uses the 1,188th sorted observation out of 1,200. Its time includes Python scheduling, encoding and verification. Late GETs took at least 250 µs. A missed second had more than 136 late GETs out of 13,600.

| Path | GET p99 µs | Late GETs | Missed seconds | SET p99 µs | MGET p99 µs | GETs admitted during arrays | Refused SETs | Checked after restart |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 214.3 | 1,322 | 1 | 306.7 | 4,904.6 | 0 | 0 | 7,820 |
| Async | 128.3 | 730 | 1 | 272.4 | 5,241.4 | 642 | 0 | 7,820 |
| Async | 86.5 | 201 | 0 | 191.7 | 5,158.2 | 636 | 0 | 7,820 |
| Inline | 599.0 | 3,020 | 1 | 1,159.2 | 5,116.9 | 0 | 0 | 7,820 |
| Async | 2,621,440.0 | 63,416 | 12 | 2,625,634.3 | 2,341,242.6 | 920 | 0 | 7,820 |
| Inline | 39,452.7 | 25,416 | 12 | 39,714.8 | 16,963.3 | 0 | 0 | 7,820 |
| Inline | 234,356.7 | 34,969 | 12 | 235,929.6 | 79,087.8 | 0 | 0 | 7,820 |
| Async | 36,700.2 | 8,812 | 6 | 37,158.9 | 13,135.2 | 749 | 0 | 7,820 |

The first block recorded 931 late GETs with async arrays and 4,342 inline. In the second block both paths missed the goal in both runs. In run five the backlog reached 35,700 commands at a one-second boundary. Scheduled GET p99 reached 2.62 s while send-to-reply p99 reached 3.95 ms. More than 99% of cumulative GET latency was spent waiting for the preceding operation on the same connection. Separately, MGET delay before calling redis-py reached 2.33 s at p99. From entry into redis-py to full verification the p99 was 59.58 ms. These percentiles are separate distributions.

In that run the first array to miss its 10 ms interval was due 560 ms after the start. The client called redis-py 0.65 ms late and took another 15.98 ms to receive and verify the result. The calls due at 780 and 790 ms took 449.77 and 405.80 ms respectively, on owners 2 and 3. The next request was already 1.17 s behind. That connection had only one request outstanding, so a long call delayed subsequent requests across owners. This observation leaves the cause of the initial stall open. It includes client work, transport, waiting on the owner and storage.

Every run accepted all writes. The driver killed the server, reopened the namespace and checked each final value or expected absence. In total the companion connection verified 153,600 values. The experiment exercised the server and client on a shared host. It cannot establish remote p99 or physical power-loss safety.

## Matched admission and stall timing

The [eight repeats](results/docker-mget-matched.jsonl) kept the same arrivals and stable keys. Both paths now set the pending handshake limit to 32. Each recorded 22 completed handshakes and 22 authenticated sessions, zero refusals, zero abandonments and no pending connections at the final sample. We repeated the four configurations in reverse order. Every server was killed and reopened. All 230,400 SETs succeeded and all 153,600 array values and 62,560 final key states matched.

**None met the GET goal.** In each untraced run, waiting for the prior verified reply accounted for more than 99% of cumulative GET latency. Run 7 took another 14.10 seconds to finish after the 12-second schedule. Run 8 reached 106,058 outstanding scheduled operations at a one-second boundary. The guest shared a busy host. The untraced runs came first and last, and the traced repeats also varied considerably. This ordering leaves tracing overhead confounded with changes in host load. The traced target uses a separate test executable.

| Run | MGET | Traced | GET p99 µs | GET RTT p99 µs | Late GETs | MGET p99 µs | GET time behind prior reply | Refused SETs | Checked |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | Async | No | 2,088,763.4 | 11,108.4 | 162,384 | 159,533.0 | 99.83% | 0 | 7,820 |
| 2 | Inline | No | 6,702,497.8 | 16,367.6 | 162,831 | 2,439,756.6 | 99.95% | 0 | 7,820 |
| 3 | Inline | Yes | 93,716.5 | 5,095.4 | 75,905 | 18,917.9 | 90.91% | 0 | 7,820 |
| 4 | Async | Yes | 88,080.4 | 3,637.2 | 50,859 | 28,518.8 | 89.34% | 0 | 7,820 |
| 5 | Async | Yes | 1,482.8 | 576.5 | 5,300 | 6,138.5 | 29.78% | 0 | 7,820 |
| 6 | Inline | Yes | 567.3 | 491.0 | 5,134 | 6,305.3 | 8.43% | 0 | 7,820 |
| 7 | Inline | No | 13,740,539.9 | 36,634.6 | 101,104 | 7,646,906.4 | 99.96% | 0 | 7,820 |
| 8 | Async | No | 8,002,732.0 | 23,298.0 | 163,198 | 3,619,692.7 | 99.97% | 0 | 7,820 |

| Run | First stall | Owner | Ready ms | Before send ms | Call ms | Array CPU ms | Owner phase ms | Owner I/O ms | Target gap ms |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | GET | 0 | 19.125 | 0.000 | 5.912 | – | 0.000 | 0.000 | 0.682 |
| 3 | MGET | 0 | 0.000 | 11.984 | 1.595 | 0.717 | 0.000 | 0.000 | 0.266 |
| 4 | GET | 2 | 0.062 | 9.055 | 0.213 | – | 0.000 | 0.000 | 0.000 |
| 4 | MGET | 3 | 150.000 | 7.224 | 3.401 | 0.505 | 0.000 | 0.000 | 0.380 |
| 5 | SET | 2 | 449.250 | 0.000 | 6.316 | – | 0.000 | 0.000 | 2.635 |
| 5 | MGET | 2 | 4580.000 | 6.598 | 7.447 | 1.209 | 0.000 | 0.000 | 1.773 |
| 6 | SET | 1 | 0.000 | 9.137 | 0.375 | – | 0.107 | 0.000 | 0.000 |
| 6 | MGET | 0 | 0.000 | 9.179 | 1.697 | 0.570 | 0.000 | 0.000 | 0.000 |

| Run | Slow exchanges | Before send ≥5 ms | Of those, first on socket | Call ≥5 ms | Owner phase | Owner I/O | Target | None of the three |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | 2,377 | 11 | 0 | 2,316 | 300 | 734 | 625 | 1,385 |
| 4 | 1,167 | 12 | 10 | 1,085 | 247 | 345 | 292 | 589 |
| 5 | 94 | 0 | 0 | 80 | 7 | 19 | 14 | 54 |
| 6 | 20 | 20 | 20 | 0 | 0 | 0 | 0 | 0 |

### Reading the timing tables

The [report](../ci/mget_watch.py) checks the original per-request client times against the operation sequence, dispatch totals, completions, late GETs in each second and final ledger. The published rows include relative times for the slow exchanges, call CPU samples, owner and target observations and hashes of the complete client traces. The detailed trace covers four runs, or 768,000 single-key requests. All timestamps use the same guest monotonic clock.

- Ready is the later of scheduled arrival and the previous verified reply on the same connection. The first stall is the earliest ready time with at least 5 ms remaining until verification for a single command or 10 ms for an array. This removes time already spent queued. The first table keeps that wait in GET p99.
- Before send ends when the polling client starts request processing or the array driver calls redis-py. Call includes client processing and verification. Array CPU measures that Python thread around the call. The connection landed on owner 2 in all eight runs. The owner column identifies the destination determined by the key.
- The first-stall table reports the longest overlap during the call with a recorded [destination owner phase or storage operation](owner-watch.md#reading-the-owner-data) of at least 5 ms, or a [target poll gap](target-watch.md) of at least 250 µs. A zero means no recorded overlap. The counter table requires 5 ms of continuous overlap after send. Overlapping storage commands count as one continuous interval. Columns can overlap. An operation on the same owner can belong to a different request.

In run 6 all 20 sockets started at least 5 ms late. In run 4 this affected 10 sockets. Even excluding the first request on every socket, some calls were slow. In runs 3 and 5 the first slow single commands spent most of their time after dispatch. Neither overlapped a recorded long phase or storage command on its destination owner. Across runs 3–6, 2,028 of 3,481 calls lasting at least 5 ms had no 5 ms overlap with any of the three measured activities. Shorter delays, other owners, client scheduling and transport remain possible contributors.

These observations localize individual waits in new runs. The earlier 2.62 s run lacks the traces needed to identify its initiating event. Repeat with independent client and storage hosts and interleave traced and untraced trials before making a scheduling change.

## Reproduce

The [simulator](../tests/async_mget.cpp) compares 192 MGET and 192 paired arrays against the synchronous implementation at depths 2, 3, 4, 5, 8 and 16. It also checks duplicate and packed records, warm and cold fingerprint collisions, CRC and short-read failures, time passing during a batch, disconnection, queue dependencies, shutdown and both log layouts.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target async_mget_tests
ctest --test-dir build -R '^(async_mget|mget_results)$' --output-on-failure
```

Use the [allocator image](allocator.md#reproduce) with at least twelve CPUs. Run each comparison in isolation. The disposable NVMe/TCP target is confined to the container.

```sh
set -eu
out=$(mktemp -d)
for suite in runtime-mget mget-load; do
  docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
    towerdb-allocator bash /src/ci/stall.sh "$suite"
done
python3 -B ci/mget_watch.py --collect "$out" > "$out/results.jsonl"
python3 -B ci/mget_watch.py "$out/results.jsonl" --logs "$out"
python3 -B ci/mget_report.py docs/results/docker-mget-load.jsonl
```
