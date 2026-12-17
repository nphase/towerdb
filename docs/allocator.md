# Reply ownership and allocator cost

**Keep the platform allocator and leave `--reuse-replies` off by default.** Reusing empty socket buffers removed about 79% of the bytes freed on a different thread in the diagnostic runs. The latency results varied widely, even on repetitions of the same configuration. Only **1 of 32** uninstrumented runs accepted every write and delivered GET p99 under 250 µs. That was a uniform run at 241.9 µs. All 16 runs that directed 90% of operations to a single key missed the target.

The client completed **6,143,996 of 6,144,000** scheduled operations. Two runs refused two SETs each. All four refusals were on the hot owner (CPU 4) in the first second, with glibc and reuse in one run and mimalloc without reuse in the other. The 147,456 post-restart value checks passed. In 19 runs the client's p99 delay before sending already exceeded 250 µs. The two worst runs had GET p99 of 270 and 350 ms with dispatch p99 of 269 and 350 ms. These percentiles cannot be subtracted to isolate the time inside TowerDB. The [earlier controls](progress.md) show why a separate client and dedicated CPUs are important.

## Ownership

A Redis socket belongs to the owner that accepted it. A different owner may have to read the key. Normally that owner allocates a string to encode the bulk reply, sends it through a promise and leaves the socket owner to free it. The next GET can create the same allocation again.

With [`--reuse-replies`](server.md#multicore-nvme-reactors), the [inbox](../src/reactor_group.hpp) takes ownership of an empty string after admitting a remote GET. Its capacity must be between 64 and 16,384 bytes. A queued SET, a rejected command, a large retained MGET buffer or even one unsent byte prevents a transfer. The [server](../src/server.cpp) moves the string to stable reply storage and returns it through the existing promise. Disconnecting discards the future. The incoming request owns the buffer until it resolves, independent of socket descriptor reuse. The reactor still copies the RESP payload out of DMA memory before releasing the slot.

INFO counts transfers as `reactor_N_reply_loans` at the receiving owner. This measures a transfer, even if the buffer later needs to grow. Both arms include the empty string member in each forwarded job. This isolates lending within the same build. The [unit test](../tests/reactor.cpp) checks allocation identity through the complete round trip, rejection at a full inbox, unsent data and an abandoned future. The [socket test](../tests/reply_loans.py) checks 256-byte binary keys, 8 KiB values, RESP2 and RESP3 misses, a split frame, ordered pipeline replies, disconnect during a delayed read, reconnect and restart with the option disabled.

## Capacity

The [driver](../ci/allocator_trial.py) started fresh four-owner servers with an empty circular log, zero cached pages and indexed expiry. Configured keys are the sum of four equal per-owner limits. The primary index uses 12 bytes for each of `k + ceil(k/4)` slots per owner. The [expiry hierarchy](expiry.md#capacity-cost) adds an eight-byte minimum for each 256 slots, then one per 64 children up to the root. RSS comes from Linux `VmRSS` after startup and INFO. Extra bytes per key subtract the 8,192-key control for the same allocator and divide by additional configured keys. Page accounting, library mappings and allocator retention affect these snapshots.

**First batch**

| Allocator | Configured keys | Index + expiry MiB | RSS MiB | Extra RSS B/key |
|---|---:|---:|---:|---:|
| glibc | 8,192 | 0.12 | 27.63 | — |
| glibc | 10,000,000 | 143.43 | 170.97 | 15.043 |
| glibc | 100,000,000 | 1434.30 | 1461.83 | 15.040 |
| mimalloc | 8,192 | 0.12 | 50.92 | — |
| mimalloc | 10,000,000 | 143.43 | 194.93 | 15.112 |
| mimalloc | 100,000,000 | 1434.30 | 1483.70 | 15.025 |

**Repeat**

| Allocator | Configured keys | Index + expiry MiB | RSS MiB | Extra RSS B/key |
|---|---:|---:|---:|---:|
| glibc | 8,192 | 0.12 | 27.64 | — |
| glibc | 10,000,000 | 143.43 | 170.97 | 15.041 |
| glibc | 100,000,000 | 1434.30 | 1461.83 | 15.040 |
| mimalloc | 8,192 | 0.12 | 50.93 | — |
| mimalloc | 10,000,000 | 143.43 | 194.93 | 15.112 |
| mimalloc | 100,000,000 | 1434.30 | 1481.77 | 15.005 |

This measures resident metadata up to 100 million configured keys with **zero records stored**. A 64 MiB namespace could never hold that many full-size values. [Routing all 100 billion IDs](route-capacity.md), [resident slots on two machines](experiments.md#concurrent-100-billion-entry-index-check) and [full-size expiry arrays](expiry.md#full-size-deadline-arrays) answer separate questions. Testing the whole service still requires live values, room for updates, recovery checks and sustained client traffic on a single node.

## Allocation diagnostics

The optional Linux [meter](../tools/alloc_meter.cpp) replaces global C++ new and delete in a separate executable. A header holds the requesting thread's identity, requested size and base pointer. Each thread gets a unique counter row for its lifetime, with a limit of 256 thread identities per process. INFO takes relaxed snapshots around preloading and the mixed workload. The delta includes the cost of observing the server and background work. Requested bytes exclude meter headers. The meter misses direct C allocations, DMA buffers and any private pools that bypass C++ new. The header changes size classes, so these rows are excluded from the latency and RSS comparison.

A normal libstdc++ allocation for an 8 KiB bulk reply requests 8,202 bytes including RESP framing and the trailing NUL. The exact size is a proxy. Other objects can request that size, and a reply that grows an existing string can request a different size. Cross-thread MiB sums requested bytes for objects freed by a different thread across **all** sizes. It measures cumulative traffic. RSS measures resident memory at one instant.

**First batch**

| Run | Reused | C++ allocations | Cross-thread frees | Cross-thread MiB | 8,202 B allocations | 8,202 B cross-thread frees |
|---|---:|---:|---:|---:|---:|---:|
| uniform-glibc-base | 0 | 18,699,544 | 479,389 | 1214.3 | 122,418 | 122,413 |
| uniform-glibc-reuse | 122,400 | 22,879,461 | 357,135 | 257.2 | 71 | 49 |
| uniform-mimalloc-reuse | 122,400 | 19,101,297 | 356,921 | 257.0 | 48 | 32 |
| uniform-mimalloc-base | 0 | 21,714,207 | 479,374 | 1214.3 | 122,425 | 122,413 |
| skew-glibc-base | 0 | 16,797,633 | 479,255 | 1214.2 | 122,501 | 122,495 |
| skew-glibc-reuse | 122,483 | 16,573,180 | 356,720 | 256.2 | 20 | 12 |
| skew-mimalloc-reuse | 122,483 | 15,708,216 | 356,724 | 256.2 | 25 | 12 |
| skew-mimalloc-base | 0 | 15,883,270 | 479,233 | 1214.2 | 122,499 | 122,495 |

**Repeat**

| Run | Reused | C++ allocations | Cross-thread frees | Cross-thread MiB | 8,202 B allocations | 8,202 B cross-thread frees |
|---|---:|---:|---:|---:|---:|---:|
| uniform-glibc-base | 0 | 16,693,764 | 479,269 | 1214.3 | 122,421 | 122,413 |
| uniform-glibc-reuse | 122,400 | 17,058,166 | 356,936 | 257.1 | 52 | 37 |
| uniform-mimalloc-reuse | 122,400 | 16,998,811 | 356,812 | 257.0 | 39 | 29 |
| uniform-mimalloc-base | 0 | 15,990,390 | 479,261 | 1214.3 | 122,423 | 122,413 |
| skew-glibc-base | 0 | 16,055,830 | 479,186 | 1214.2 | 122,500 | 122,495 |
| skew-glibc-reuse | 122,483 | 16,877,277 | 356,740 | 256.2 | 24 | 12 |
| skew-mimalloc-reuse | 122,483 | 15,651,319 | 356,720 | 256.2 | 20 | 12 |
| skew-mimalloc-base | 0 | 15,286,516 | 479,177 | 1214.2 | 122,499 | 122,495 |

An owner handled about 151,000 of the 163,122 reads under skew, compared with about 40,000 per owner for uniform traffic. Most of the remaining cross-thread frees are for other sizes. Reuse does not remove all allocations. In the first glibc uniform comparison, total C++ allocation count grew despite the drop in large cross-thread frees. The number of event loop iterations also varies across runs.

## Client latency

Each run uses a fresh 64 MiB RAM-backed SPDK NVMe/TCP namespace in an ARM64 Linux Docker VM. The target uses CPU 1, the native server uses 2, 4, 6 and 8, the driver uses 9 and the two polling client workers use 10 and 11. The server alone uses the platform allocator (glibc 2.39) or preloads mimalloc 2.1.2. The driver checks the library mapping and the meter checks where malloc resolves. There is no mimalloc dependency in the normal build.

Each of 16 authenticated connections waits for its previous reply. The absolute schedule offers 16,000 operations/s for 12 seconds with 163,122 GETs and 28,878 SETs. Uniform runs choose from 4,608 keys. Skew directs 90% of operations to key zero and distributes the remainder over the other 4,607 keys. The [client](../tools/latency.cpp) verifies replies. Every key is 256 bytes and every value is 8 KiB. Storage starts at about 84.4% live occupancy after preload. Durable SETs, groups up to eight, a 94% cleaning trigger, queued reads during publication and asynchronous reclamation stay fixed. Each distribution uses the same four configurations followed by their reverse order.

CPU seconds cover all four server threads across client launch, preload, the timed stream and drain. Peak is process `VmHWM`. RSS Δ compares the post-drain server with its idle reading. In 12 s counts successes by the original deadline. The percentiles include responses after that deadline and start at scheduled arrival. Refused counts rejected SETs. The [validator](../ci/allocator_report.py) checks each second of arrivals, response totals, owner populations, writes, publication generations and recovery. No meter is linked in these runs.

**First batch**

| Run | Reused | GET p99 µs | GET p99.9 ms | SET p99 µs | CPU s | Peak MiB | RSS Δ MiB | In 12 s | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-glibc-base-1 | 0 | 14,581.8 | 52.43 | 18,055.2 | 48.71 | 29.7 | +2.0 | 191,999 | 0 |
| uniform-glibc-reuse-1 | 122,400 | 37,027.8 | 58.13 | 36,700.2 | 48.30 | 29.7 | +2.1 | 191,999 | 0 |
| uniform-mimalloc-reuse-1 | 122,400 | 1,116.2 | 8.02 | 1,720.3 | 48.78 | 59.4 | +5.4 | 191,999 | 0 |
| uniform-mimalloc-base-1 | 0 | 121,372.7 | 154.40 | 124,125.2 | 48.90 | 58.9 | +3.4 | 192,000 | 0 |
| uniform-mimalloc-base-2 | 0 | 8,552.4 | 26.41 | 8,978.4 | 48.47 | 58.9 | +3.5 | 191,998 | 0 |
| uniform-mimalloc-reuse-2 | 122,400 | 241.9 | 1.11 | 514.0 | 48.99 | 59.4 | +5.9 | 192,000 | 0 |
| uniform-glibc-reuse-2 | 122,400 | 460.3 | 2.16 | 970.8 | 48.89 | 29.6 | +1.9 | 191,999 | 0 |
| uniform-glibc-base-2 | 0 | 6,062.1 | 24.08 | 8,208.4 | 48.74 | 29.7 | +2.1 | 191,555 | 0 |
| skew-glibc-base-1 | 0 | 1,691.6 | 12.35 | 1,959.9 | 48.73 | 29.6 | +1.8 | 192,000 | 0 |
| skew-glibc-reuse-1 | 122,483 | 296.4 | 1.40 | 440.3 | 48.94 | 29.4 | +1.7 | 192,000 | 0 |
| skew-mimalloc-reuse-1 | 122,483 | 279.6 | 1.89 | 415.7 | 48.94 | 58.9 | +4.9 | 192,000 | 0 |
| skew-mimalloc-base-1 | 0 | 297.5 | 2.77 | 446.0 | 48.94 | 58.9 | +3.5 | 192,000 | 0 |
| skew-mimalloc-base-2 | 0 | 83,623.9 | 112.46 | 85,327.9 | 47.68 | 58.9 | +3.2 | 192,000 | 0 |
| skew-mimalloc-reuse-2 | 122,483 | 2,252.8 | 9.34 | 2,986.0 | 48.58 | 58.9 | +4.8 | 192,000 | 0 |
| skew-glibc-reuse-2 | 122,483 | 497.2 | 2.32 | 686.1 | 48.87 | 29.4 | +1.7 | 192,000 | 0 |
| skew-glibc-base-2 | 0 | 547.8 | 4.43 | 776.2 | 48.84 | 29.6 | +1.8 | 192,000 | 0 |

**Repeat**

| Run | Reused | GET p99 µs | GET p99.9 ms | SET p99 µs | CPU s | Peak MiB | RSS Δ MiB | In 12 s | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-glibc-base-1 | 0 | 2,347.0 | 16.97 | 3,305.5 | 48.67 | 29.6 | +2.0 | 192,000 | 0 |
| uniform-glibc-reuse-1 | 122,400 | 59,506.7 | 103.42 | 64,946.2 | 48.77 | 29.6 | +2.0 | 191,999 | 0 |
| uniform-mimalloc-reuse-1 | 122,400 | 500.7 | 13.62 | 908.3 | 48.87 | 59.4 | +5.4 | 192,000 | 0 |
| uniform-mimalloc-base-1 | 0 | 259.1 | 1.40 | 558.1 | 48.93 | 58.9 | +3.5 | 192,000 | 0 |
| uniform-mimalloc-base-2 | 0 | 25,821.2 | 81.26 | 39,256.1 | 48.73 | 58.9 | +3.3 | 192,000 | 0 |
| uniform-mimalloc-reuse-2 | 122,400 | 78,250.0 | 146.01 | 80,085.0 | 48.49 | 59.4 | +4.4 | 192,000 | 0 |
| uniform-glibc-reuse-2 | 122,400 | 650.2 | 10.22 | 1,169.4 | 48.87 | 29.6 | +1.9 | 192,000 | 0 |
| uniform-glibc-base-2 | 0 | 630.8 | 11.17 | 1,039.4 | 48.83 | 29.6 | +1.9 | 191,999 | 0 |
| skew-glibc-base-1 | 0 | 110,231.6 | 133.82 | 112,984.1 | 45.57 | 29.7 | +1.8 | 192,000 | 0 |
| skew-glibc-reuse-1 | 122,483 | 194,773.0 | 223.08 | 198,443.0 | 46.33 | 29.4 | +1.8 | 192,000 | 0 |
| skew-mimalloc-reuse-1 | 122,483 | 12,779.5 | 26.48 | 12,992.5 | 48.03 | 58.9 | +4.0 | 192,000 | 0 |
| skew-mimalloc-base-1 | 0 | 270,008.3 | 308.28 | 271,056.9 | 45.54 | 58.9 | +3.2 | 191,778 | 2 |
| skew-mimalloc-base-2 | 0 | 782.3 | 5.55 | 965.6 | 48.81 | 58.9 | +3.3 | 192,000 | 0 |
| skew-mimalloc-reuse-2 | 122,483 | 516.1 | 2.98 | 700.4 | 48.84 | 58.9 | +4.3 | 192,000 | 0 |
| skew-glibc-reuse-2 | 122,481 | 350,224.4 | 392.17 | 352,321.5 | 44.85 | 29.8 | +2.1 | 190,858 | 2 |
| skew-glibc-base-2 | 0 | 1,361.9 | 9.19 | 1,587.2 | 48.70 | 29.5 | +1.8 | 192,000 | 0 |

After each mixed run the driver writes one distinct marker per owner, kills the server and reopens the same namespace with the ordinary binary and platform allocator. It checks all 4,608 values. Timed overwrites repeat a key's original value. The [version-changing workload](queue-recovery.md) provides the separate stale-write test. The RAM target survives the server process, so none of these restarts tests a physical power interruption.

## Evidence

[First batch](results/docker-allocator.jsonl) and [repeat](results/docker-allocator-repeat.jsonl) each contain six idle controls, eight instrumented runs and sixteen timed runs. The first shell driver reported an unbound variable after the last result had been written and verified. Its script changed on disk while the shell was running. All 30 cases passed independent replay. The full repeat used an unchanged script. It also retained the per-owner count of GETs completed inline during cleaning, and the meter explicitly handles nonthrowing new and delete. The first batch retained asynchronous submissions and verified client replies without the inline counts.

## Polling while a read is outstanding

The two mixed batches above used the original native poll loop. It constructed a new vector for the listener and notification pipe each turn, then grew it to fit the connected sockets. The native server now reserves space once per owner for 512 clients plus two descriptors and rebuilds the list in place each turn. The reserve costs 4,112 bytes per owner with eight-byte poll descriptors. The set of sockets, ready flags, timeouts and admission limit are unchanged.

The [focused regression test](../tests/poll_alloc.py) holds each of eight sequential uncached GETs for 50 ms on a single SPDK owner. An INFO snapshot on either side counts C++ allocations during the GETs, including monitoring overhead. The [progress trace](progress.md) counts reactor passes over the whole run, including startup traffic and shutdown. Those intervals differ slightly.

| Native loop | Reactor passes | C++ allocations | Bytes requested | Frees |
|---|---:|---:|---:|---:|
| Original | 133,636 | 267,221 | 6,433,256 | 267,220 |
| Retained vector | 129,797 | 185 | 24,392 | 184 |

Both processes returned all eight expected values in 50.19–50.34 ms each. The [recorded samples](results/docker-poll-alloc.jsonl) show that the allocations tracked busy polling in the original loop and nearly disappeared when storage was retained. The imposed delay dominates the end-to-end time. This test makes no claim about GET p99 under mixed traffic. The [meter unit test](../tests/alloc_meter.cpp) also checks alignment, zero-size allocation, local frees and the size and thread identity of a remote free under both libraries.

### Mixed traffic after the poll change

The [eight additional trials](results/docker-allocator-poll.jsonl) used the same scheduled workload and the platform allocator. Each distribution ran with reply reuse off, on, on and off. The retained vector was enabled throughout. All 36,864 post-restart values were checked.

| Run | Reused | GET p99 µs | GET p99.9 ms | SET p99 µs | CPU s | Peak MiB | RSS Δ MiB | In 12 s | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-glibc-base-poll1 | 0 | 96,206.8 | 146.01 | 96,206.8 | 48.45 | 29.7 | +2.0 | 192,000 | 0 |
| uniform-glibc-reuse-poll1 | 122,400 | 12,075.0 | 26.35 | 12,959.7 | 48.34 | 29.7 | +2.0 | 191,997 | 0 |
| uniform-glibc-reuse-poll2 | 122,400 | 10,043.4 | 33.52 | 11,780.1 | 48.14 | 29.6 | +2.0 | 192,000 | 0 |
| uniform-glibc-base-poll2 | 0 | 1,591.3 | 9.04 | 2,261.0 | 48.75 | 29.6 | +2.0 | 192,000 | 0 |
| skew-glibc-base-poll1 | 0 | 3,137.5 | 9.26 | 3,252.2 | 48.45 | 29.6 | +1.8 | 191,995 | 0 |
| skew-glibc-reuse-poll1 | 122,483 | 96,206.8 | 127.53 | 98,697.2 | 47.02 | 29.4 | +1.8 | 191,995 | 0 |
| skew-glibc-reuse-poll2 | 122,483 | 2,158.6 | 17.27 | 2,678.8 | 48.68 | 29.4 | +1.7 | 192,000 | 0 |
| skew-glibc-base-poll2 | 0 | 133,562.4 | 157.55 | 134,217.7 | 44.88 | 29.6 | +1.8 | 191,989 | 0 |

All 1,536,000 requests succeeded. Twenty-four finished after the deadline, with a maximum drain of 0.513 ms. None of the eight runs met the 250 µs scheduled GET p99 goal. The best reached 1.59 ms and the slowest reached 133.56 ms. Even the interval between sending the request and receiving its reply exceeded 600 µs at p99 in every run. Improving client dispatch alone would leave a large gap.

The mixed results were collected after both original batches. They cannot isolate the effect of this change from variation in VM scheduling. Keep the bounded descriptor storage for its measured reduction in allocations. Repeat on dedicated hardware with separate client and server hosts before attributing a latency change to it.

## Reproduce

Build the [Seastar fixture](runtime.md#reproduce) first. Use a disposable Linux Docker VM with at least twelve logical CPUs. These experiments run the native server. Use a new output directory for each batch. No host device is required.

```sh
docker build -t towerdb-allocator - < ci/allocator.Dockerfile
out=$(mktemp -d)
for suite in footprint alloc-meter alloc-timed reply-loans poll-alloc alloc-poll; do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
        towerdb-allocator bash /src/ci/stall.sh "$suite" || exit 1
done
python3 -B ci/allocator_report.py "$out" --save "$out/allocator.jsonl"
python3 -B ci/allocator_report.py --poll "$out" --save "$out/poll.jsonl"
```

Replay the archived tables and corruption checks without Docker using `python3 -B tests/allocator_results.py`.
