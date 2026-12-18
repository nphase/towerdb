# Serving GETs during an owner-local MGET

**Keep `--async-mget` disabled by default.** The option prevented an unrelated GET from waiting for a delayed MGET on both native and Seastar. Under encrypted load the first two pairs favored the new path. A second series included a 2.62 s GET p99 with the option enabled. Across all four runs per mode, the new path had 73,159 late GETs against 64,727 inline.

## Request ordering

Enable this experiment on an SPDK reactor with durable acknowledgment, `--overlap-reads`, `--read-depth` of at least two and either `--yield-reads` or `--work-budgets`. The native server supports one or more owners. The Seastar adapter supports one. The server still rejects arrays that cross owners.

- The [reactor](../src/reactor.hpp) lets earlier reads and publications drain before starting a valid MGET. It samples wall time once. Writes, other arrays and maintenance wait until it has encoded the full reply. Thus later keys in the array retain the same expiry boundary as the first key.
- The [array reader](../src/async_mget.hpp) reserves up to eight high slots, capped by the number of keys and the configured depth minus one. The remaining low slots permit independent GETs. Each such DMA submission consumes one credit for the life of this array. Hits and index misses need no DMA. Once credits are exhausted further GETs queue. The earlier queued-key and work limits still apply.
- One window covers at most twice the reserved slots, up to 16 arguments. Keys in the same window that need the same cold block range share a transfer. Repeated keys in later windows reuse the previously encoded answer. There can be several rounds of reads if the window contains more distinct cold extents than available slots. Another round starts after the older submissions drain.
- Each candidate must pass length, CRC32C and full binary key checks. A fingerprint collision continues at the [next candidate](../src/engine.cpp) without a synchronous read. Replies are owned strings before the DMA slot is released. Missing values use the negotiated RESP version. The socket receives one ordered array after every member is ready.
- A disconnect detaches the local reply. Already submitted reads drain before reuse. A forwarded request may complete on the remote owner after the originating socket closes. Device errors fence the owner. No partial array can reach the client.

`INFO` exposes `async_mget`. When enabled it also reports `mgets` (commands started), `mget_reads` (DMA submissions), `mget_shared` (shared cold transfers or previous-window replies), `mget_collisions` (candidate mismatches) and `gets_during_mget` (single GET admissions during the array). Grouped reactors use the `reactor_N_` prefix. `async_gets` still counts single GET transfers. `publishing` includes the array while it prevents mutations.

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

## Reproduce

The [simulator](../tests/async_mget.cpp) compares 192 arrays against the synchronous implementation at depths 2, 3, 4, 5, 8 and 16. It also checks duplicate and packed records, warm and cold fingerprint collisions, CRC and short-read failures, time passing during a batch, disconnection, queue dependencies, shutdown and both log layouts.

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
python3 -B ci/mget_report.py --collect "$out" > "$out/results.jsonl"
python3 -B ci/mget_report.py "$out/results.jsonl" --logs "$out"
```
