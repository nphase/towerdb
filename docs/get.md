# GET buffer lifetime and latency

**Borrowing pages eliminated three allocations per warmed GET in the isolated benchmark. The client tests did not establish a repeatable P99 improvement.** The reactor still owns outgoing bytes until the socket accepts them. This change applies to the experimental SPDK reactor with read depth greater than one. The default configuration, on-disk format and durable write barriers are unchanged.

## What changed

Previously a completed read or full cache hit produced a contiguous string of one to three pages. Decoding materialized a key and value, then RESP encoding built a separate reply. A socket with earlier replies pending could require another append.

The [reactor](../src/reactor.hpp) now validates a candidate in its [DMA slot](../src/nvme.cpp) or [page cache](storage.md#optional-page-cache). It streams CRC32C over the fragments, checks the entire binary key and evaluates expiry using the lookup timestamp. The value goes directly into the connection’s output. A cold read can still populate the cache. A fingerprint collision uses the existing full probe and an owned result. An index miss, an unsealed record, MGET and depth one follow the existing lookup paths.

A scope guard releases the completed slot even if validation fails. A disconnected peer has no output destination. The [reactor tests](../tests/reactor.cpp) overwrite released buffers and cover an empty value, a header ending at the page boundary, keys and checksums crossing boundaries, two colliding keys, corrupt payloads, and three-page values. In the [SPDK socket test](../tests/nvme.py), a client delayed reading 512 pipelined 8 KiB replies while another client verified different values. All replies arrived intact. This check exercises backpressure without assuming a specific number of short sends.

## Dispatch and encoding

The [microbenchmark](../tools/get_bench.cpp) used Apple Clang 21 on ARM64 with optimization enabled. It alternated builds in old, new, new, old order. Each cell reports the two passes in [execution order](results/get-allocations.txt). Each pass used 16 eight-byte keys, 1,024 warm-up operations and 100,000 measured GETs per case. Every binary reply was checked outside the latency timer. The benchmark checks the submission count so a cache miss cannot silently become a hit.

| Value | Source | Old P99 ns | New P99 ns | Old requested bytes per GET | New requested bytes per GET |
|---|---|---:|---:|---:|---:|
| 128 B | Ready completion | 417 / 416 | 208 / 209 | 4,392 | 0 |
| 128 B | Cache | 334 / 333 | 167 / 167 | 4,392 | 0 |
| 8 KiB | Ready completion | 2,459 / 2,459 | 1,751 / 1,667 | 28,712 | 0 |
| 8 KiB | Cache | 2,543 / 2,543 | 1,751 / 1,791 | 28,712 | 0 |

An in-memory device provides already available bytes. Timing starts at dispatch and ends when RESP output is ready. Allocation counts cover ordinary C++ `operator new` calls over the entire measured loop. Reusing the output capacity and short keys matters. The first reply, larger replies, queued commands, parsing, long keys and collisions can require allocations in real traffic.

For these records the old path explicitly copied an extent, an eight-byte key and the value twice. That totals 4,360 B or 28,680 B of logical data movement per GET. The new path copies 128 B or 8,192 B into the reply. These are counts from the code, excluding framing, library internals, cache installation and socket sends. Allocator request sizes above were measured independently. Hardware cycle and memory traffic counters remain unmeasured.

A [Linux ARM64 cross-check](results/linux-get-allocations.txt) with GCC 13.3 also measured three allocations before and zero after. Both Linux builds used portable CRC32C. Their 8 KiB P99 ranges overlapped. This led to the [checksum selection experiment](#linux-arm64-checksum-selection) below.

## Client measurements

The trials used an isolated Linux ARM64 Docker environment, loopback TCP and a fresh 512 MiB RAM-backed SPDK NVMe/TCP namespace. The [script](../ci/get-comparison.sh) compared the server from `28cc18f` to the server code introduced in `45678f2` with 16 client connections, a 4 MiB cache, depth eight, durable acknowledgments, read overlap and asynchronous data writes. GET profiling was disabled. The target used CPU 1, the server could use CPUs 0–3 and the client used CPUs 6–7. They share virtualized resources. The virtual machine can delay both server and load generator. Some early runs overlapped local test activity.

The [client](../tools/latency.cpp) preloaded 4,096 keys with 8 KiB values and scheduled an 85/15 GET/SET mix for eight seconds. Uniform traffic covered the entire working set. Hot traffic directed 90% of operations to 128 keys. Every reply was verified. The server acknowledged a durable commit per SET, including preload. The reported server vCPU averages include preload and exclude the client and target. No trial triggered a checkpoint. Physical storage latency, sudden power loss and a 100-billion-key working set remain untested here.

All latency columns below are **milliseconds**. None of the 32 buffer-lifetime trials met the 0.250 ms GET P99 target. The later [ARM64 trials](#arm64-client-trials) are a separate comparison. GET P99 and P99.9 and SET P99 start at the scheduled arrival. Dispatch P99 and round-trip P99 are separate GET distributions and cannot be added to reconstruct P99. In-window throughput and drain time use the [load counters](performance.md#reading-the-client-load-counters).

### First comparison at 4,500 requests per second

The [first comparison](results/docker-get-initial.txt) predates the load counters. All 36,000 requests per trial completed eventually. The achieved rate inside each window is unknown. The largest GET P99 was 5.43 seconds on the new build. Dispatch P99 alone reached 5.43 seconds in that run.

| Keys | Build | GET P99 | P99.9 | Dispatch P99 | RTT P99 | SET P99 | vCPU | In-window ops/s | Drain ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | old | 21.987 | 41.943 | 21.103 | 5.202 | 33.227 | 0.464 | — | — |
| uniform | new | 5427.429 | 5628.756 | 5427.429 | 23.069 | 5452.595 | 0.592 | — | — |
| uniform | new | 1480.589 | 1589.641 | 1478.492 | 15.073 | 1486.881 | 0.457 | — | — |
| uniform | old | 3.121 | 7.635 | 0.491 | 2.777 | 4.235 | 0.404 | — | — |
| hot | old | 14.090 | 46.793 | 12.485 | 3.031 | 21.332 | 0.404 | — | — |
| hot | new | 9.421 | 23.069 | 7.283 | 3.514 | 16.089 | 0.430 | — | — |
| hot | new | 8.069 | 16.482 | 5.382 | 3.789 | 12.403 | 0.399 | — | — |
| hot | old | 3.998 | 9.830 | 1.919 | 3.052 | 6.898 | 0.423 | — | — |

### Reversed order at 4,500 requests per second

The [reversed comparison](results/docker-get-repeat.txt) included the new load counters. All eight trials reported complete client and server results. Editing the running harness caused a shell error after the last result. The following comparison reran the finalized script to completion.

| Keys | Build | GET P99 | P99.9 | Dispatch P99 | RTT P99 | SET P99 | vCPU | In-window ops/s | Drain ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | new | 67.109 | 101.450 | 66.126 | 2.712 | 76.939 | 0.445 | 4499.875 | 0.000295 |
| uniform | old | 950.010 | 1005.584 | 948.961 | 9.617 | 969.933 | 0.642 | 4499.750 | 0.390546 |
| uniform | old | 30.081 | 56.164 | 28.377 | 4.432 | 40.567 | 0.582 | 4499.750 | 0.647711 |
| uniform | new | 10.289 | 25.887 | 8.339 | 3.609 | 16.237 | 0.464 | 4499.875 | 0.026420 |
| hot | new | 325.059 | 368.050 | 322.961 | 7.029 | 331.350 | 0.480 | 4499.875 | 0.000795 |
| hot | old | 69.337 | 103.023 | 66.847 | 5.104 | 73.925 | 0.510 | 4499.750 | 0.514337 |
| hot | old | 15.401 | 38.732 | 12.730 | 3.146 | 21.889 | 0.392 | 4499.875 | 0.000379 |
| hot | new | 2.961 | 7.070 | 0.498 | 2.576 | 4.481 | 0.363 | 4499.875 | 0.078170 |

### Final comparison at 4,500 requests per second

The [complete run](results/docker-get-final.txt) used the same two workload distributions. Each high-rate trial verified 30,639 GETs and 5,361 SETs.

| Keys | Build | GET P99 | P99.9 | Dispatch P99 | RTT P99 | SET P99 | vCPU | In-window ops/s | Drain ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | new | 4.022 | 10.813 | 1.479 | 3.285 | 7.119 | 0.450 | 4499.875 | 0.280296 |
| uniform | old | 6.029 | 25.199 | 3.940 | 3.609 | 13.681 | 0.468 | 4499.000 | 1.579545 |
| uniform | old | 3.662 | 9.830 | 0.935 | 3.092 | 6.504 | 0.438 | 4499.875 | 0.066545 |
| uniform | new | 450.888 | 511.181 | 449.839 | 5.210 | 470.286 | 0.505 | 4499.250 | 2.922754 |
| hot | new | 28.049 | 60.752 | 26.640 | 2.851 | 40.894 | 0.375 | 4499.875 | 0.139545 |
| hot | old | 1157.628 | 1289.748 | 1155.531 | 14.238 | 1138.754 | 0.573 | 4499.875 | 0.015504 |
| hot | old | 3.301 | 14.680 | 0.956 | 2.585 | 4.678 | 0.291 | 4499.875 | 0.430588 |
| hot | new | 54.460 | 74.318 | 51.839 | 7.487 | 65.667 | 0.412 | 4499.750 | 0.846045 |

### Final comparison at 1,000 requests per second

Each lower-rate trial verified 6,757 GETs and 1,243 SETs with the same 16 connections.

| Keys | Build | GET P99 | P99.9 | Dispatch P99 | RTT P99 | SET P99 | vCPU | In-window ops/s | Drain ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | new | 2.859 | 7.848 | 1.303 | 1.737 | 3.449 | 0.182 | 1000.000 | 0.000000 |
| uniform | old | 3.191 | 5.923 | 1.035 | 2.499 | 3.334 | 0.136 | 1000.000 | 0.000000 |
| uniform | old | 98.697 | 153.879 | 85.197 | 8.389 | 153.354 | 0.170 | 1000.000 | 0.000000 |
| uniform | new | 3.351 | 21.037 | 1.214 | 3.072 | 3.310 | 0.133 | 1000.000 | 0.000000 |
| hot | new | 4.915 | 17.465 | 2.220 | 3.715 | 6.398 | 0.131 | 1000.000 | 0.000000 |
| hot | old | 13.681 | 32.211 | 5.571 | 7.512 | 22.774 | 0.145 | 999.875 | 0.073421 |
| hot | old | 3.203 | 11.010 | 1.427 | 2.707 | 3.400 | 0.122 | 1000.000 | 0.000000 |
| hot | new | 76.939 | 142.344 | 66.716 | 4.268 | 93.192 | 0.164 | 1000.000 | 0.000000 |

### Interpretation

Across the 32 trials the client verified 928,000 timed replies with zero server rejections. Neither build consistently won across both orders and workloads. For example, the new build had much higher uniform GET P99 on both initial passes and lower P99 on both reversed passes. The host could recover from a large delay before the end of the schedule. In one final hot-set trial on the old build, 35,999 replies arrived in the eight-second window while GET P99 reached 1,158 ms.

Keep the optimization scoped to the concurrent reactor. The next comparison needs an independent load generator, isolated CPU placement and a working set larger than cache, with the same durability boundary. Record dispatch delay, server progress and retransmissions alongside latency before changing any networking defaults.

## Linux ARM64 checksum selection

The Linux VM exposed the ARM CRC32 extension. With baseline ARMv8-A compiler flags the old code used a portable table because the compiler did not define `__ARM_FEATURE_CRC32`. The new build checks `getauxval(AT_HWCAP)` once and uses a function compiled with the CRC target only if `HWCAP_CRC32` is set. This leaves generic builds usable on older CPUs. The checksum bytes and disk format are identical. Check `hardware_crc32c` in INFO.

The [Linux test](../ci/arm-crc.sh) compiles for the ARMv8-A baseline and repeats the test with the CRC flag masked through a linker wrapper. Both implementations match known vectors and the portable result at every length from 0 to 8,468 bytes, including an incremental split. All [8 KiB checksum timings](results/arm-crc.txt) used 20,000 iterations per implementation and produced digest `3932347665`.

| Compiler | Portable mean ns | Selected mean ns | Selected with CRC masked, mean ns |
|---|---:|---:|---:|
| GCC 13.3 | 14,921 | 742 | 14,998 |
| Clang 18.1 | 15,165 | 743 | 14,861 |

The [Linux GET microbenchmark](results/arm-crc-get.txt) held the borrowed-page implementation fixed and compared `0a94c8f` to runtime CRC detection. The portable and accelerated builds each used zero ordinary heap allocations in the warmed loop. These intervals include virtual CPU scheduling. A container build overlapped part of the test.

| Value | Source | Portable P99 ns | Accelerated P99 ns |
|---|---|---:|---:|
| 128 B | Ready completion | 500 / 916 | 167 / 208 |
| 128 B | Cache | 500 / 875 | 125 / 125 |
| 8 KiB | Ready completion | 26,399 / 46,911 | 1,917 / 1,417 |
| 8 KiB | Cache | 30,943 / 28,799 | 1,751 / 1,833 |

### ARM64 client trials

The [eight additional trials](results/docker-arm-crc.txt) used the same 4,500 requests/s setup described above. Old means the portable build at `0a94c8f`, new means runtime CRC selection. INFO reported hardware acceleration off for each old trial and on for each new trial. All latency columns are in milliseconds. Server CPU excludes the client and the RAM device.

| Keys | Build | GET P99 | P99.9 | Dispatch P99 | RTT P99 | SET P99 | vCPU | In-window ops/s | Drain ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | new | 0.385 | 6.095 | 0.208 | 0.240 | 0.538 | 0.202 | 4500.000 | 0.000000 |
| uniform | old | 11.354 | 28.541 | 9.322 | 1.456 | 22.348 | 0.345 | 4500.000 | 0.000000 |
| uniform | old | 0.358 | 2.007 | 0.195 | 0.190 | 0.512 | 0.291 | 4500.000 | 0.000000 |
| uniform | new | 0.318 | 9.699 | 0.180 | 0.198 | 0.435 | 0.202 | 4500.000 | 0.000000 |
| hot | new | 0.234 | 0.466 | 0.157 | 0.112 | 0.338 | 0.158 | 4500.000 | 0.000000 |
| hot | old | 0.227 | 0.352 | 0.141 | 0.119 | 0.351 | 0.238 | 4500.000 | 0.000000 |
| hot | old | 0.224 | 0.350 | 0.136 | 0.125 | 0.338 | 0.244 | 4500.000 | 0.000000 |
| hot | new | 0.507 | 4.186 | 0.226 | 0.300 | 0.801 | 0.198 | 4500.000 | 0.000000 |

Across eight trials, the client verified 288,000 scheduled operations within their windows, with zero rejections. Server CPU usage was lower with accelerated CRC32C in each pair. The uniform runs used 0.202 vCPU each, compared with 0.345 and 0.291 vCPU for the portable build. Uniform GET P99 improved on both passes. Hot-set P99 increased on both passes. One accelerated trial and both portable hot-set trials came in under 250 µs. The second accelerated hot-set trial also had a higher RTT P99 and more dispatch delay. These results support the CPU saving on this host. They do not establish a general client latency improvement.

Run `CXX=g++ bash ci/arm-crc.sh` and `CXX=clang++ bash ci/arm-crc.sh` on Linux ARM64 for the CPU tests. For the client comparison, follow the reproduction commands below with `0a94c8f` as the archive revision and only `4500` as the rate. To compare the microbenchmarks, use that same archive and omit `-DTOWER_OWNED_READS` for both builds.

## Reproduction

Build the [SPDK image](storage.md#reproduce-the-linux-integration-test) and use a Docker VM with at least eight virtual CPUs. Run from the repository root with Git history available. To reproduce the original allocation comparison, use the tree at `0a94c8f` for the new build. Later Linux ARM64 builds also change checksum selection. The comparison creates disposable RAM devices and never mounts a host disk as a storage device. The client now reports the load counters in either trial order.

```bash
base=$(mktemp -d)
git archive 28cc18f | tar -xf - -C "$base"
docker run --rm --network none -v "$PWD:/src:ro" -v "$base:/before:ro" \
    towerdb-spdk bash /src/ci/get-comparison.sh 4500 1000 > "$base/run.log" 2>&1
python3 -B ci/get_report.py "$base/run.log" 4500 1000
```

Add `--original-first` before the rates in the shell command and to the Python command to invert the order. The [report tool](../ci/get_report.py) checks the workload, client totals, cache accounting, durable commits and rejections before printing Markdown. Its `--legacy` option reads the first archived comparison without load counters.

To compare dispatch and encoding on the same host, reuse the archive above. The macro selects the original completion contract in the benchmark driver only.

```bash
for version in original current; do
    dir="$base"
    flag=-DTOWER_OWNED_READS
    if [ "$version" = current ]; then dir=.; flag=; fi
    c++ -std=c++23 -O3 -DNDEBUG -pthread $flag -I"$dir/src" tools/get_bench.cpp \
        "$dir"/src/{engine,store,sim_device,resp,io}.cpp -o "$base/$version"
done
for version in original current current original; do
    echo "$version"
    "$base/$version"
done
```
