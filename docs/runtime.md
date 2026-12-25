# Comparing a Seastar shard with the native reactor

[Four interrupted SPDK images](live-interruption.md#cross-runtime-spdk-recovery) reopened successfully with both runtimes. The checks cover interrupted 85/15 traffic, expiry and cleanup on a single owner. These recovery results leave the runtime latency decision open.

The [expiry comparison](expiry.md#replacement-writes-scheduled-at-100-ms) checks how many replacement SETs each runtime can admit while serving scheduled 85/15 traffic at a full index.

The [paired trials of asynchronous expiry](async-expiry.md#paired-trials) use the same storage reactor with both socket implementations, including a reverse-order repeat.

In a [one-minute comparison with queue polling traces](progress.md), one Seastar run without cleaning achieved 167 µs scheduled GET p99. Its repeat reached 10.75 ms. The first Seastar run with cleaning refused 19 SETs. Keep native as the default until the result is repeatable with a separate client and a physical device.

## What runs on each core

The optional `towerd_seastar` executable uses [Seastar 25.05](https://github.com/scylladb/seastar/tree/8df8212e53577e1d8477a5c901457cd61d88afc7) for scheduling and Linux TCP with epoll. A single pinned shard accepts authenticated connections on 127.0.0.1. Each connection runs a coroutine. It reads a bounded frame, submits one command, waits for its result and flushes the reply before processing another command from that connection. A gate keeps the shard alive while connections drain. The 513th simultaneous client is refused. Seastar's own DPDK backend is disabled. SPDK still uses DPDK for its environment. Both use the system allocator in this build.

The [adapter](../src/seastar_runtime.hpp) integrates the existing [storage reactor](../src/reactor.hpp) with a Seastar poller. It checks the queue pair on the owning shard, resumes only ready clients and allows sleep when storage is idle, with a timer for maintenance and periodic publication. The experiment uses a 100 µs task quota and a zero idle polling window. It depends on [Seastar's internal polling API](https://github.com/scylladb/seastar/blob/8df8212e53577e1d8477a5c901457cd61d88afc7/include/seastar/core/internal/poll.hh). Recheck this API before changing Seastar versions.

A [cross-runtime file test](ring-cache.md#recovery-coverage) verifies the optional log-order cache after multiple wraps. Both processes can reopen the other's log with the cache disabled after a forced stop.

Both binaries share [command dispatch and storage startup](../src/server.cpp), RESP, the index, the page cache, checksums, SPDK DMA buffers, read slots and both durable commit barriers. They differ in socket polling, scheduling, buffering, reply and connection lifetimes. The native path can accumulate several replies before a send. The Seastar path flushes each one. The benchmark has one request outstanding per connection. Synchronous engine work can still delay either event loop. This experiment accepts a single `--reactor` and rejects native `--poll-us` and `--profile-get`. The usual `towerd` build and defaults are unchanged.

The [asynchronous MGET test](async-mget.md#delayed-device) checks progress on both runtimes with a 250 ms target delay and verifies the next overwrite after switching runtimes.

## Measurements

The [runner](../ci/runtime_trial.py) creates a new fixture for each pass inside an ARM64 Linux Docker VM. A RAM-backed SPDK NVMe/TCP target runs on CPU 1. The server runs on CPU 0 with one queue pair, depth eight, a 4 MiB cache, asynchronous data writes and overlapping independent GETs. SETs publish individually. Sixteen authenticated client connections share CPUs 6–7. Direct TCP is restricted to loopback in a container without external networking. Mutual TLS is tested separately. The container lacks real-time scheduling privileges and the Seastar stall detector fell back to a POSIX timer.

Each workload runs native, Seastar, Seastar, native. Tracing is disabled. PING and cached 8 KiB GETs over 128 keys serve as controls. Uniform and hot runs use 4,096 keys, 8 KiB values and a seeded 85/15 mix. Hot sends 90% to 128 keys. Clean repeats uniform traffic with a 192 MiB namespace instead of 512 MiB. Those five workloads schedule 4,500 operations/s for eight seconds. Overload uses the smaller namespace with 32,000 scheduled operations/s for four seconds. The client checks every reply. After each graceful stop, the other binary reopens the same namespace without initialization and checks the key count and every value. Timed replacements use the same bytes as preload, so use the version-changing tests below for write ordering.

Read is PING for the first four passes and GET elsewhere. Latencies in µs run from scheduled arrival to verified reply. In window counts all operations, including SETs. Ops/s includes drain time. CPU is server user plus system time divided by timed commands plus preload SETs. It includes connection setup, authentication and the client's 300 ms start delay. It excludes server startup and recovery. Peak is process VmHWM before recovery, which excludes memory outside the process. Switches counts completed checkpoint bank changes.

| Mix | Server | Read P99 | P99.9 | SET P99 | In window | Ops/s | CPU µs/op | Peak MiB | Switches |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| ping | native 1 | 4,120.6 | 14,221.3 | — | 35,996 | 4,500 | 42.50 | 30.6 | 0 |
| ping | seastar 1 | 13,877.2 | 39,911.4 | — | 35,998 | 4,500 | 47.78 | 39.8 | 0 |
| ping | seastar 2 | 6,414.3 | 9,764.9 | — | 35,997 | 4,499 | 47.78 | 39.8 | 0 |
| ping | native 2 | 16,252.9 | 26,574.8 | — | 35,997 | 4,500 | 37.50 | 30.6 | 0 |
| cache | native 1 | 9,961.5 | 25,264.1 | — | 35,983 | 4,496 | 48.16 | 30.8 | 0 |
| cache | seastar 1 | 17,006.6 | 47,382.5 | — | 35,995 | 4,499 | 60.06 | 40.0 | 0 |
| cache | seastar 2 | 94,896.1 | 117,964.8 | — | 35,985 | 4,496 | 67.54 | 39.9 | 0 |
| cache | native 2 | 7,725.1 | 28,180.5 | — | 35,978 | 4,499 | 51.76 | 30.8 | 0 |
| uniform | native 1 | 53,215.2 | 84,148.2 | 57,671.7 | 35,984 | 4,499 | 116.22 | 31.1 | 0 |
| uniform | seastar 1 | 6,193.2 | 10,338.3 | 7,692.3 | 35,999 | 4,500 | 141.91 | 40.3 | 0 |
| uniform | seastar 2 | 7,249.9 | 15,155.2 | 7,692.3 | 35,998 | 4,500 | 124.45 | 40.3 | 0 |
| uniform | native 2 | 39,714.8 | 63,176.7 | 45,744.1 | 35,994 | 4,499 | 124.45 | 31.0 | 0 |
| hot | native 1 | 11,583.5 | 28,835.8 | 14,598.1 | 35,998 | 4,499 | 109.49 | 31.1 | 0 |
| hot | seastar 1 | 2,408.4 | 13,287.4 | 2,973.7 | 35,999 | 4,500 | 62.85 | 40.4 | 0 |
| hot | seastar 2 | 2,134.0 | 10,698.8 | 2,400.3 | 36,000 | 4,500 | 54.12 | 40.3 | 0 |
| hot | native 2 | 3,092.5 | 9,060.4 | 4,186.1 | 36,000 | 4,500 | 52.87 | 31.1 | 0 |
| clean | native 1 | 1,122.3 | 3,440.6 | 1,679.4 | 36,000 | 4,500 | 70.08 | 31.3 | 2 |
| clean | seastar 1 | 388.6 | 671.7 | 541.7 | 36,000 | 4,500 | 61.10 | 40.1 | 2 |
| clean | seastar 2 | 461.8 | 1,341.4 | 648.2 | 36,000 | 4,500 | 53.87 | 40.1 | 2 |
| clean | native 2 | 288.3 | 553.0 | 386.0 | 36,000 | 4,500 | 47.64 | 31.2 | 2 |
| overload | native 1 | 2,550,136.8 | 2,680,160.3 | 2,562,719.7 | 83,324 | 19,415 | 50.12 | 31.4 | 8 |
| overload | seastar 1 | 240,386.0 | 264,503.3 | 242,221.1 | 126,126 | 31,007 | 33.38 | 40.5 | 8 |
| overload | seastar 2 | 299,368.4 | 319,291.4 | 303,038.5 | 124,454 | 30,113 | 34.52 | 40.5 | 8 |
| overload | native 2 | 352,845.8 | 398,458.9 | 355,467.3 | 124,383 | 30,672 | 33.69 | 31.4 | 8 |

## Decision

**Keep the native server as the default.** Seastar had lower scheduled GET P99 on both uniform passes (6.19 and 7.25 ms against 53.22 and 39.71 ms), on both hot passes and under overload. The same advantage did not hold for PING, the cache control or cleaning. The fastest cleaning pass was native at 288.3 µs. Every pass exceeded the 250 µs target. Peak process RSS was about 9 MiB higher with Seastar. CPU cost varied by workload.

All 1,232,000 responses verified. Of these, 1,178,188 finished within the arrival windows. The [saved results](results/docker-runtime.jsonl) cover 66,048 value comparisons after reopening across runtimes. All cleaning passes switched banks twice and all overload passes switched eight times. The worst native overload pass drained for 2.59 seconds. Even the best Seastar overload run still had 1,874 requests outstanding at the deadline.

Both approaches preserved progress under this load. The PING variance and high client dispatch delays make the size of the runtime effect uncertain. No claim follows about remote clients, physical NVMe or the source of those delays. The [native multicore experiment](owners.md) exercises the existing inbox and owner model. Repeat on dedicated hardware with separate client CPUs and the same controls before selecting a production runtime. The optional code adds one coroutine per connection, a poller tied to a specific Seastar API and explicit coordination between reactor and DPDK startup.

The [Linux and macOS client comparison](desktop-path.md) repeated both orders with mixed-width records, durable writes and mutual TLS at the proxy. The macOS runs favored different servers on repeat. Each server successfully reopened the other's data after a forced stop. The next comparison needs independent hosts and a physical target.

## Recovery and lifecycle tests

The [ordered recovery test](window-pipeline.md#which-writes-can-survive) exercises all 17 possible prefixes of a 16-write batch. Each runtime writes a fresh image that the other runtime checks after a forced stop. The test includes repeated overwrites and leaves the writers' replies unread.

[One full cleanup lap](page-reclaim.md#one-full-lap-on-each-runtime) needed 95 commits with the four-extent limit and 32 with the twelve-page limit on both native and Seastar. Both reopened the other runtime’s log with all 377 records intact and zero writes. With 127 full 8 KiB values, both policies needed 32 commits and produced identical image hashes on both runtimes. The guest used timer fallback for Seastar. This test covers compatibility and command counts only.

The [versioned queue tests](queue-recovery.md) exercise both GET admission policies on a single Seastar shard with a 94% cleaning trigger, grouped durable writes and optional group pacing. After SIGKILL, the native server checks every version on the original namespace and the restored files. These are separate from the timed trials above.

An initial comparison stopped after four PING trials and the first native cache trial. The Seastar recovery process crashed during termination. The symbolized stack showed Seastar's signal trampoline on the DPDK interrupt thread. That thread has no Seastar reactor. The fix blocks SIGINT and SIGTERM before starting either runtime's helpers and registers [Seastar's signal handlers](https://github.com/scylladb/seastar/blob/8df8212e53577e1d8477a5c901457cd61d88afc7/src/core/reactor.cc) on the owner after opening storage. The [signal test](../tests/runtime_signals.py) alternates both signals with open and closed connections, changes a maximum-size binary record on every pass and checks the next reopen. The runner checks helper signal masks through /proc. The measurements above cover a new complete series after the fix.

The [socket checks](../tests/runtime_files.py) cover fragmented maximum-sized requests, a half-close, malformed input, a stalled reader reset, a periodic write followed by process kill, idle expiry, checkpoint progress and 512 connected clients. The [delayed completion test](../tests/runtime_order.py) holds each SPDK write completion for 300 ms. An independent GET completed during data submission while the dependent GET and the writer waited. A second accepted writer disconnected during publication. SIGTERM drained the work and the native server recovered the updated pair. The suite also passed 1,200 Redis differential commands, tracing, mutual TLS, AUTH, invalid credential checks and the independent acknowledgment witness. A repeat with [MSETNX](server.md#atomic-conditional-inserts) passed seven additional comparisons covering conditional batches and dependent replies, the 60 expiry boundary comparisons, delayed publication and 32 SPDK signal/recovery cycles. This container used epoll and the POSIX timer fallback without real-time scheduling. The [four-owner load comparison](live-capacity.md#measuring-conditional-inserts) used native reactors. These are software recovery checks. Physical power loss remains untested.

The [idle cleanup check](cleaning.md#idle-progress) enables a 4 ms pause between automatic slices. Both the native poll loop and the Seastar timer completed all 256 publications without a client wakeup. Each image recovered 1,023 maximum-sized values after termination of both the server and target.

## Reproduce

Build from the repository root. The test image pins the Seastar tag and checks the commit. The tests need eight available Linux CPUs numbered 0–7. Keep the fixture isolated with no host devices. Build commands write only to container storage. Each run needs a fresh writable output directory.

```sh
docker build --target spdk -t towerdb-spdk - < ci/Dockerfile
docker build -t towerdb-seastar - < ci/seastar.Dockerfile
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh runtime-test
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh runtime
python3 -B ci/runtime_report.py "$out"
python3 -B ci/runtime_report.py docs/results/docker-runtime.jsonl
```

For the short SPDK smoke test alone, replace `runtime-test` with `runtime-smoke`. To compile separately in the image, configure with `-DTOWER_SPDK=ON -DTOWER_SEASTAR=ON` and build `towerd_seastar`. Keep the library and application allocator settings matched.
