# Combining circular log reads

**Keep this option off by default.** Combining source reads reduces the number of submitted commands. The first tests did not establish a repeatable improvement in GET p99. The [write policy](coalesce.md) is independent.

## What changes

Use `--coalesce-reclaim-reads` with `--async-reclaim` on a [durable SPDK reactor](async-reclaim.md). The [reactor](../src/reactor.hpp) checks the original three-page units in the cache. It joins adjacent misses into a single read of at most twelve pages, splitting at a cache hit or physical wrap. Expiry reads, SET probes and regular GETs use their original limits. The same code runs under the native and Seastar schedulers.

The [NVMe adapter](../src/nvme.cpp) already allocates eight 12 KiB maintenance buffers per owner. The [slot tracker](../src/nvme_reads.hpp) reserves up to four adjacent buffers and registers one completion at the first slot. A pending transfer cannot overlap an existing reservation, consume a foreground slot or cross the owner's device slice. The configured foreground read depth stays available. A short completion fails before copying any part of that run into the cache.

Once all source reads complete, the owner decodes the original sources in circular order. A low-address completion can arrive before the high-address one without moving the head. The four-extent retirement budget, record checksums, publication order and both flushes stay the same.

For each owner, `ring_async_reads` counts SPDK submissions and `ring_async_reads_saved` counts additional logical reads they cover. Add the counters to recover the number of cache misses that would have used separate submissions for the same windows. Use `reactor_I_` before each name on a multi-owner server. During traffic a submitted read can be ahead of the published cleaner count. The transport can split a submission internally. Check controller counters separately.

## Idle comparison

The [idle test](../ci/cleaning_idle.py) loads 1,023 records with full 8 KiB values on one file-backed SPDK NVMe/TCP controller. A final SET crosses the 75% trigger. With a 4 ms pause between automatic relocations the cleaner must complete a full pass without any further client commands. The harness observes target counters and later reopens the storage after killing both processes.

| Runtime | Read submissions at target, separate | Combined | Data pages read in each pass | Pages written including load | Verified per restart |
|---|---:|---:|---:|---:|---:|
| Native | 1,023 | 256 | 3,069 | 6,542 | 1,023 |
| Seastar | 1,023 | 256 | 3,069 | 6,542 | 1,023 |

All [four runs](results/reclaim-reads/idle.jsonl) published 256 cleanup slices. The target reported 767 fewer reads per pass. The polling interval and deliberate pauses make this a test of progress and command count. It cannot resolve small differences in completion time.

## Timed comparison

The [runner](../ci/live_churn_trial.py) creates a checkpointed range of full 8 KiB values ending at ID 99,999,999,999. It kills the server and target after loading, then restores fresh copies of the four controller files for each trial. The copies must match the initial SHA-256 hashes. The target uses one poller. The native server uses four owners with zero value cache, the 75% cleaning trigger, combined relocation writes and durable acknowledgments. The client uses two CPUs, twenty persistent mutual TLS connections and the [85/15 schedule](live-churn.md) with 100 ms deadlines. The client, server and file-backed SPDK target share a Linux ARM64 VM. Each trial ends with SIGKILL of both processes and a full scan after reopening at a 95% trigger. The machine stays powered.

In the three-second pilot, the [combined run](results/reclaim-reads/pilot/1-B/verified.json) issued 641 cleaner reads and covered 1,923 additional source requests. The [separate run](results/reclaim-reads/pilot/2-A/verified.json) issued 2,560 reads. They finished 638 and 637 cleanup publications respectively. GET p99 was 211.81 ms combined and 117.31 ms separate. Both verified 15,913 persistent values and 87 expected expiries after restart.

The pilot had 374 unfinished requests with combined reads at three seconds and 161 with separate reads. They took 205.26 ms and 88.36 ms respectively to drain. The effective rates including that time were 2,808 and 2,914 operations/s against 3,000 offered.

An initial attempt to repeat the comparison with one million values stopped during the baseline load after a five-second socket read timeout. No timed requests had started. The runner now logs each completed chunk and allows 60 seconds for the offline loader's socket reads. The scheduled arrivals and latency budget are unchanged.

If a load, timed run or restart verifier exits unsuccessfully, the runner first records the failed phase and elapsed seconds in `failure.jsonl` in that phase's output directory. It then samples INFO on the control connection and records available per-owner key, publication, pending request and refusal counters or the error class if INFO fails. This snapshot describes a later instant. Use it alongside the [loader diagnostic](live-capacity.md#conditional-batches) and any partial stream. A failed trial cannot pass the comparison checker.

### Reading the counters

The [report](../ci/reclaim_reads_report.py) counts client backlog at one-second boundaries. The effective rate divides all completed operations by the scheduled duration plus any time needed to finish outstanding replies. GET and SET percentiles include that delay. Traffic starts after the client reads every value with MGET and checks each deadline with PTTL.

Target counters cover the interval from the end of startup through termination. This includes both preflight reads for every record, the timed phase, any drain and background work through process loss. The preflight does no client writes. The controller write ratio divides all bytes written in this interval by the number of accepted SETs times 8,200 bytes for the key and value. It includes metadata, expiry and relocation. The initial load and restart scan have their own counters. Measuring physical NAND wear still needs [drive telemetry](operations.md#measuring-controller-and-media-writes).

## Validation

[Reactor tests](../tests/reactor.cpp) cover a cached source between disk reads, out-of-order completion across a wrap at the largest supported address, slot overlap, read corruption, truncated data, publication failures and recovery. The [fault model](../tests/crash.cpp) exercised 8,025 simulated interruptions using combined reads, packed relocation and combined writes. Those included 2,865 after acknowledging the atomic foreground update. Recovery had to preserve that update after acknowledgment and never return a partial group.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with twelve guest CPUs. Temporary storage stays in the disposable container. The two benchmark cases are A for separate reads and B for combined reads. Use `ABBA` or `BAAB` to repeat in reverse order.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j4 --target towerd towerd_seastar latency route_counts
    python3 -B /src/ci/cleaning_idle.py --compare-reads > /out/idle.jsonl
    python3 -B /src/ci/live_churn_trial.py /out/pilot --seconds 3 --compare-reads BA --reopen-pct 95'
python3 -B ci/reclaim_reads_report.py "$out/pilot" BA
```

The [report checker](../ci/reclaim_reads_report.py) matches the initial images, load distribution, startup reads, schedule fingerprint and recovery totals. It validates each stream, including missed deadlines and refused requests. [Tests](../tests/reclaim_reads.py) change controller counts, hashes, expiry totals, publication counts and client records to ensure bad comparisons fail.
