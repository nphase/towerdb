# Combining circular log reads

**Keep this option off by default.** Combining source reads reduces the number of submitted commands. The [remote comparison](#paired-results) improved GET p99 in three of four pairs and increased the overall fraction missing 250 µs. The [write policy](coalesce.md) and [page-based scheduling](reclaim-pacing.md) are independent.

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

### One million full values

Each run completed all 153,000 GETs and 27,000 durable SETs with zero storage refusals. **Both missed the 250 µs scheduled GET p99 goal in every second.** This is one ordered pair on a shared VM. It shows an overloaded client schedule with both settings. It cannot establish a causal difference between them.

| Read policy | GET p99 | GET p99.9 | SET p99 | GET round trip p99 | Late GETs | Unfinished at 60 s | Drain | Effective ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [Combined first](results/reclaim-reads/million/1-B/stream.txt) | 25.334 s | 26.240 s | 25.367 s | 53.02 ms | 149,134 | 50,108 | 25.716 s | 2,100 |
| [Separate second](results/reclaim-reads/million/2-A/stream.txt) | 14.730 s | 15.821 s | 14.747 s | 46.92 ms | 152,962 | 19,615 | 4.486 s | 2,791 |

Each connection sends its next command only after the previous reply. In both runs, waiting for that earlier reply accounted for more than 99.99% of cumulative GET dispatch delay. Dispatch p99 alone reached the same histogram bucket as scheduled GET p99. Even the round trip exceeded 250 µs at p99. This explains how the backlog accumulated. Finding the origin of the slow exchanges still requires independent client, server and storage measurements.

| Read policy | Cleanup publications | Cleaner reads | Reads saved in those windows | Target reads including preflight | Controller bytes written | Controller write ratio | Reopen | Check all IDs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [Combined](results/reclaim-reads/million/1-B/verified.json) | 16,054 | 16,057 | 48,171 | 4,197,626 | 1,243,160,576 | 5.615× | 10.17 s | 133.87 s |
| [Separate](results/reclaim-reads/million/2-A/verified.json) | 14,808 | 59,248 | 0 | 4,240,821 | 1,171,443,712 | 5.291× | 9.56 s | 139.71 s |

The combined run issued one submission per four source requests. It also spent longer draining and published 1,246 more cleanup slices, so the two rows reflect different amounts of background work. Both restarts verified **998,311 persistent values and 1,689 expected expiries**. The target counters recorded zero additional writes during both recovery scans. The 95% reopen setting kept automatic cleaning above the observed occupancy.

### Short comparison without cleaning

Six three-second runs used a fresh common baseline of 16,000 keys. The first pair used separate then combined reads. Two controls followed with separate reads and an 81% trigger, then the original pair in reverse order. Every run completed 7,650 GETs and 1,350 durable SETs, then verified 15,913 surviving values and 87 expiries after restart.

| Run | Trigger | Cleaner reads | Cleanup publications | GET p99 | GET round trip p99 | Late GETs | Unfinished at 3 s | Controller write ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [1 · Separate](results/reclaim-reads/control/1-A/verified.json) | 75% | 2,468 | 614 | 732.95 ms | 47.05 ms | 7,449 | 1,329 | 4.67× |
| [2 · Combined](results/reclaim-reads/control/2-B/verified.json) | 75% | 528 | 525 | 347.08 ms | 34.80 ms | 7,502 | 90 | 4.26× |
| [3 · Control](results/reclaim-reads/control/3-C/verified.json) | 81% | 0 | 0 | 6.98 ms | 4.42 ms | 6,796 | 5 | 2.02× |
| [4 · Control](results/reclaim-reads/control/4-C/verified.json) | 81% | 0 | 0 | 5.64 ms | 4.11 ms | 6,700 | 5 | 2.02× |
| [5 · Combined](results/reclaim-reads/control/5-B/verified.json) | 75% | 853 | 850 | 60.82 ms | 14.76 ms | 7,073 | 91 | 5.79× |
| [6 · Separate](results/reclaim-reads/control/6-A/verified.json) | 75% | 2,604 | 648 | 101.45 ms | 18.64 ms | 7,282 | 93 | 4.84× |

Neither control issued a cleaner request. Both finished with much smaller queues and fewer controller writes than the four active runs. Even the faster control missed 250 µs by over 20× at p99. Combined reads had lower p99 than separate reads in these two short pairs. The earlier pilot and million-key pair went the other way. Keep both optimizations experimental. The controls defer space reclamation, so they cannot establish steady-state performance.

### Interrupted minute at 200,000 keys

A six-run comparison stopped in the third trial. The planned order was CBAABC. The [control](results/reclaim-reads/interrupted/1-C/verified.json) at 86% and the [combined trial](results/reclaim-reads/interrupted/2-B/verified.json) at 75% each checked all 200,000 final states, with 1,689 expected expiries. The first trial finished all requests in the minute and reached 4.645 ms GET p99. The second needed 3.968 extra seconds to drain 8,823 requests and reached 3.968 **seconds** GET p99. Neither met the deadline. The interrupted series is excluded from the comparison totals.

The [separate-read trial](results/reclaim-reads/interrupted/3-A/stream.txt) reached 40,986 unfinished requests at 51 seconds, the last complete window. The [first client failure](results/reclaim-reads/interrupted/3-A/error.txt) was a TCP receive timeout on lane 8, sequence 7,960. The zero-based slot was 159,207, a non-expiring SET due 53.069 seconds after the scheduled start. The [C++ schedule test](../tests/churn.cpp) and [reverse lookup](../tests/reclaim_reads.py) identify key 99,999,858,827 on owner 3.

The [control connection](results/reclaim-reads/interrupted/3-A/failure.jsonl) then received INFO in 43.9 ms. Owner 3 still reported two requests in flight. Owners 0, 2 and 3 reported pending publication work. There were no recorded storage refusals. The failed stream has no final ledger or recovery result. We cannot tell whether that SET became durable, whether the socket had a reply waiting, or what caused the initial slowdown. A TCP receive timeout means the polling worker observed at least five seconds without transferring a byte on this request. It checks the timeout before trying the socket again.

The [client](../tools/latency_connection.hpp) now reports the largest gap between visits to that connection since the last successful transfer, elapsed time without progress, unsent request bytes and remaining expected reply bytes on a polling timeout. For a live request it adds the synthetic ID, owner and dispatch delay. It reuses timestamps already collected on each poll. The five-second limit and failure behavior stay the same. [Clock tests](../tests/churn.cpp) cover a five-second pause and repeated checks with no progress. The [socket test](../tests/fill_client.py) deliberately withholds the SET reply and verifies that the client closes without retrying.

For future live SET polling timeouts the runner now checks the single uncertain ID [after process loss](../tools/uncertain_set.py). It takes the failure snapshot, kills the server and target, and reopens those images at 95%. It checks the ID against the lane, sequence, routing hash and original journal before reading. After waiting out the 100 ms TTL it compares all 8 KiB and PTTL with the previous and attempted versions. It issues no corrective writes.

The `unconfirmed.json` report gives the polling counters and, if the check finished, one of `attempted`, `previous`, `absent_after_ttl` or `unexpected`. Absence can be ambiguous when either version expires. A matched value proves only what was visible after restart. The client never confirmed that SET and the trial always fails. The original interrupted trial predates this check and its scratch images were discarded. Run `python3 -B /src/ci/uncertain_set_trial.py` inside the same disposable fixture to [inject a lost reply](../ci/uncertain_set_trial.py) after a real SET. The test matched the attempted value after restarting both processes and required the absence of a full verification report.

#### The control's hidden backlog

The [control stream](results/reclaim-reads/interrupted/1-C/stream.txt) showed at most four unfinished requests at any one-second boundary. The 2,550 GETs scheduled in second 41 had 74,300,415,711 ns of combined dispatch delay and a maximum latency of 191,871,143 ns. Those waits fit inside 1,191,871,143 ns. At least **63 GETs** must have been waiting to be sent simultaneously. The [timing calculation](stream.md#measuring-a-backlog-between-samples) counts work waiting on the client as well as requests sent to the server.

### One-minute controls at 200,000 keys

The repeat used fresh images, the polling timeout diagnostics, the same six-run order and the original five-second timeout. Each run offered 3,000 operations/s, completed all 153,000 GETs and 27,000 durable SETs, then verified 198,311 persistent values and 1,689 expected expiries after killing and restarting both processes. **All 360 one-second windows missed 250 µs GET p99.** No TCP timeouts recurred. The failed series above remains separate.

| Run | Cleanup publications | GET p99 ms | GET round trip p99 ms | Late GETs | Peak at boundaries | Unfinished at 60 s | Drain ms | Controller write ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [1 · Control](results/reclaim-reads/minute/1-C/verified.json) | 0 | 3.367 | 1.956 | 54,192 | 4 | 0 | 0 | 2.058× |
| [2 · Combined](results/reclaim-reads/minute/2-B/verified.json) | 35,596 | 3,577.741 | 24.216 | 140,632 | 11,107 | 630 | 321.513 | 9.784× |
| [3 · Separate](results/reclaim-reads/minute/3-A/verified.json) | 49,418 | 2,952.790 | 10.600 | 131,298 | 8,560 | 2 | 5.458 | 12.978× |
| [4 · Separate](results/reclaim-reads/minute/4-A/verified.json) | 16,610 | 16,844.325 | 41.419 | 152,249 | 48,304 | 46,029 | 11,456.356 | 5.535× |
| [5 · Combined](results/reclaim-reads/minute/5-B/verified.json) | 17,500 | 12,801.016 | 42.009 | 151,647 | 27,034 | 27,034 | 12,364.712 | 5.731× |
| [6 · Control](results/reclaim-reads/minute/6-C/verified.json) | 0 | 517.472 | 7.889 | 67,637 | 1,821 | 0 | 0 | 2.032× |

The 86% controls needed no automatic cleanup. The [first](results/reclaim-reads/minute/1-C/stream.txt) had at least 35 GETs waiting together despite a peak boundary count of four. The [last](results/reclaim-reads/minute/6-C/stream.txt) accumulated 1,821 unfinished requests and cleared them before the minute ended. Both controls had lower p99 than every run at 75%. Separate reads were faster in the first pair and combined reads in the second. The controls themselves varied by more than 150×. A stable remote baseline is needed to choose a policy.

The active runs wrote 5.5–13 times the accepted key and value bytes. Run 3 published nearly three times as many cleanup slices as run 4 with the same settings. This short workload starts from a recently loaded log and captures different amounts of background progress. For wear comparisons, measure physical media writes over full cleaning cycles.

### Reading the counters

The [report](../ci/reclaim_reads_report.py) counts client backlog at one-second boundaries. The effective rate divides all completed operations by the scheduled duration plus any time needed to finish outstanding replies. GET and SET percentiles include that delay. Traffic starts after the client reads every value with MGET and checks each deadline with PTTL.

Target counters cover the interval from the end of startup through termination. This includes both preflight reads for every record, the timed phase, any drain and background work through process loss. The preflight does no client writes. The controller write ratio divides all bytes written in this interval by the number of accepted SETs times 8,200 bytes for the key and value. It includes metadata, expiry and relocation. The initial load and restart scan have their own counters. Measuring physical NAND wear still needs [drive telemetry](operations.md#measuring-controller-and-media-writes).

### Predicting when cleaning could start

The [projection](../ci/reclaim_reads_report.py) walks the scheduled SETs in arrival order, reconstructs the eight-byte ID for each and applies the same routing hash as the server. Each owner starts with three pages per value. Charge another three pages per overwrite and one page per expiring SET at its scheduled arrival. Real requests can be delayed, expiry takes time and several tombstones can share a page. This gives an upper bound on occupancy up to the first cleanup and a lower bound on when that cleanup is possible. It does not time the cleaner itself.

The million-key run had 1,004,384 pages per owner and a trigger at 753,283 pages. The table gives the earliest possible cleanup time for each owner and the upper bound on pages if no cleaning occurs.

| Owner | Initial records | Scheduled SETs | Expiring SETs | Earliest possible cleanup | Maximum pages without cleaning |
|---|---:|---:|---:|---:|---:|
| 0 | 249,708 | 6,728 | 389 | 12.133 s | 769,697 |
| 1 | 249,292 | 6,676 | 411 | 15.928 s | 768,315 |
| 2 | 249,970 | 6,791 | 434 | 9.427 s | 770,717 |
| 3 | 251,030 | 6,805 | 455 | 0.523 s | 773,960 |

At eight seconds, the combined run already had 545 outstanding requests and the separate run had 2,818. Only owner 3 could have crossed its trigger by then. A 78% trigger was sufficient to prevent automatic cleaning through the same schedule in [two later controls](million-controls.md). The repeat used a different VM and fresh starting images.

For a control, the runner finds the lowest whole percentage from 75 through 95 whose page threshold stays above that upper bound for **every** owner through the entire schedule. It refuses to allocate the controller files if the schedule has no distinct control. Only the automatic trigger changes relative to the separate-read case. The checker requires the measured setting, zero cleaner reads and publications, and the same original images, client schedule and recovered states. The calculated percentage applies only to that finite schedule. Continued writes eventually consume the spare space.

## Validation

[Reactor tests](../tests/reactor.cpp) cover a cached source between disk reads, out-of-order completion across a wrap at the largest supported address, slot overlap, read corruption, truncated data, publication failures and recovery. The [fault model](../tests/crash.cpp) exercised 8,025 simulated interruptions using combined reads, packed relocation and combined writes. Those included 2,865 after acknowledging the atomic foreground update. Recovery had to preserve that update after acknowledgment and never return a partial group.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with twelve guest CPUs. Temporary storage stays in the disposable container. The two benchmark cases are A for separate reads and B for combined reads. Use `ABBA` or `BAAB` to repeat in reverse order. Add a no-cleaning control with `ABC`, `CBA`, `ABCCBA` or `CBAABC`. Pass the same order to the checker.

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

To repeat the short control use `--count 16000 --seconds 3 --compare-reads ABCCBA --reopen-pct 95`. Check the saved series with `python3 -B ci/reclaim_reads_report.py docs/results/reclaim-reads/control ABCCBA`.

To repeat the longer controls use `--count 200000 --seconds 60 --compare-reads CBAABC --reopen-pct 95`. Verify the retained series with `python3 -B ci/reclaim_reads_report.py docs/results/reclaim-reads/minute CBAABC`.

For the one-minute pair use `--count 1000000 --seconds 60 --compare-reads BA --reopen-pct 95`. Allow room for the original controller images and the scratch copy, about 33 GB in total. Check the retained results with `python3 -B ci/reclaim_reads_report.py docs/results/reclaim-reads/million BA`.

The [report checker](../ci/reclaim_reads_report.py) matches the initial images, load distribution, startup reads, schedule fingerprint and recovery totals. It validates each stream, including missed deadlines and refused requests. [Tests](../tests/reclaim_reads.py) change controller counts, hashes, expiry totals, publication counts and client records to ensure bad comparisons fail.

## Two-host comparison with rotating descriptors

The [wire driver](../ci/cycle_wire.py) accepts `--pcie-source` for a controlled comparison of separate and combined cleaner source reads. Run `python3 -B ci/cycle_wire.py order --pcie-source` in the Linux fixture. Use the same [guarded PCIe procedure](remote-ssd.md) with a disposable controller. The test-only server reserves distinct slots 106–113. Each slot uses a 512 MiB log and 512 descriptor pages per owner. The driver resets the controller before verification and reopens with separate reads. Recovery checks values and PTTL against the client ledger.

Only the second, third, fifth and eighth runs enable `--coalesce-reclaim-reads`. Both policies keep write packing and combined relocation writes, with no cache, cleaner pacing or probe overlap during cleaner publication. Runs 1, 2, 5 and 6 capture request and publication timings. Compare GET and SET latency, deadline misses, admission, free space, source commands and pages, time spent reading sources and draining GETs. Use `python3 -B ci/maintenance_report.py --source "$raw"` to read a full recording. Compare the counters with [the preceding queue measurements](reclaim-probes.md#what-occupied-the-storage-owners) separately from the matched pairs.

### Paired results

**Keep separate reads as the default.** Combining adjacent source reads cut submissions by about 75% and shortened the source phase in both traced pairs. Scheduled GET p99 rose 16.0% in pair one, then fell 23.7%, 0.5% and 8.0% in the remaining pairs. Across the four minutes per setting the share of GETs missing 250 µs rose from 90.18% to 90.52%. No run or one-second window passed. The best minute still took 736 µs at p99.

On December 23, 2026, [e123c11](https://github.com/nphase/towerdb/commit/e123c116d48813fece6caa4a54764b4bb9fdb08e) ran on a new pair of N2 VMs in us-central1-a. Four native owners on a 16-vCPU server accessed virtual PCIe Local SSD via SPDK. An eight-vCPU client scheduled 16,000 operations/s on 20 private mutual TLS connections. Each adjacent pair used the same instrumentation. Both orders were tested with and without tracing.

The [eight one-minute runs](results/gce-source.jsonl) completed 6,528,000 GETs and 1,152,000 acknowledged durable SETs, including 72,000 timed writes. There were no refusals. After draining replies, each run killed the server with SIGKILL, reset the controller and reopened without initialization. On every first reopen the four owners returned 54,714 persistent values and 3,286 expected absences. All 464,000 key checks included PTTL. This checks the same 58,000 keys repeatedly with storage still powered. It excludes the later [population check](operations.md#independent-acknowledgment-ledger) for unrelated keys.

Latency below starts at scheduled arrival except for client round-trip time (RTT). A late GET took at least 250 µs. Free pages are the lowest reported owner minimum. Across four minutes per policy, time spent waiting for earlier replies on the same connection fell from 25.237 to 21.082 cumulative seconds.

The second table uses the counters sampled after the last reply. Reads can include a turn still in flight at that point. A saved command counts an additional logical source covered by the same submission. In the combined runs, 411,066 submissions covered 1,643,885 logical reads. The separate controls made 1,641,028 submissions. Bytes read rose by 0.17% across the combined runs. Each command refers to an SPDK submission and can be split by the storage stack.

The [stage timings](results/gce-source-timing.jsonl) in the third table use only complete cleaner turns within the observed request interval. Source includes planning and reading the relocation data. Drain waits for earlier foreground reads. Staging and publication follow. Percentiles use exact nearest ranks per turn. Total source time summed over four owners and two minutes per setting fell from 66.426 to 59.011 seconds. Drain time increased from 12.808 to 13.274 seconds. The whole-turn p99 moved in opposite directions across the two pairs.

| Run | Combined | Trace | GET p99 ms | GET RTT p99 ms | SET p99 ms | Late GETs | Min free pages |
|---:|---|---|---:|---:|---:|---:|---:|
| 1 | no | yes | 0.782 | 0.670 | 1.894 | 735,928 | 2,257 |
| 2 | yes | yes | 0.907 | 0.723 | 2.021 | 749,890 | 2,264 |
| 3 | yes | no | 0.736 | 0.657 | 1.802 | 726,718 | 2,262 |
| 4 | no | no | 0.965 | 0.739 | 2.105 | 739,967 | 2,251 |
| 5 | yes | yes | 0.829 | 0.691 | 1.915 | 734,253 | 2,257 |
| 6 | no | yes | 0.834 | 0.690 | 1.942 | 727,140 | 2,253 |
| 7 | no | no | 0.913 | 0.722 | 2.034 | 740,298 | 2,260 |
| 8 | yes | no | 0.841 | 0.697 | 1.927 | 743,848 | 2,260 |

| Run | Turns committed | Source commands | Commands saved | Source MiB | KiB per command | Relocation writes | Pages retired |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 102,662 | 410,670 | 0 | 4,812.3 | 12.00 | 102,071 | 896,050 |
| 2 | 102,634 | 102,664 | 307,894 | 4,811.0 | 47.99 | 102,073 | 895,909 |
| 3 | 102,936 | 102,963 | 308,800 | 4,825.1 | 47.99 | 102,351 | 898,041 |
| 4 | 102,378 | 409,531 | 0 | 4,799.0 | 12.00 | 101,807 | 893,968 |
| 5 | 102,757 | 102,786 | 308,262 | 4,816.7 | 47.99 | 102,215 | 896,786 |
| 6 | 102,678 | 410,731 | 0 | 4,813.0 | 12.00 | 102,112 | 896,213 |
| 7 | 102,519 | 410,096 | 0 | 4,805.6 | 12.00 | 101,976 | 894,974 |
| 8 | 102,623 | 102,653 | 307,863 | 4,810.5 | 47.99 | 102,058 | 895,772 |

| Run | Complete turns | Source p50 µs | Source p99 µs | Source ≥1 ms | Drain p99 µs | Publication p99 µs | Turn p99 µs | Source s | Drain s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 102,657 | 299.3 | 644.4 | 23 | 450.7 | 273.8 | 1,069.0 | 33.132 | 6.340 |
| 2 | 102,627 | 268.8 | 579.1 | 11 | 486.6 | 291.8 | 1,074.4 | 29.562 | 6.801 |
| 5 | 102,749 | 268.1 | 584.4 | 17 | 450.2 | 301.6 | 1,052.6 | 29.449 | 6.473 |
| 6 | 102,672 | 300.6 | 646.3 | 23 | 455.2 | 287.4 | 1,089.0 | 33.294 | 6.468 |

### Did the 47 ms tail recur?

No. Across all 6,528,000 GETs the highest scheduled latency was 9.958 ms. In the [four traced runs](results/gce-source-backlog.jsonl) the longest prior-reply wait came from at most two earlier exchanges. Each connection gets a new request every 1.25 ms. The GET and SET excess columns show the net time those commands used beyond their scheduled spacing in the peak queue. In [the previous recording](reclaim-probes.md#how-the-backlog-grew), one such queue spanned 3,142 earlier commands.

The second table uses the lower edge of the [original 47 ms histogram bin](remote-ssd.md#what-caused-the-47-ms-tail). Subtracting every GET's wait for its previous reply still leaves 2,943,504 of the 3,264,000 traced GETs (90.18%) at or above 250 µs. This retains the time to dispatch once the connection becomes free.

| Run | GET p99 ms | Without prior waits ms | Longest GET wait ms | Earlier commands | Slowest service ms | GET excess ms | SET excess ms |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0.782 | 0.671 | 4.164 | 1 | 5.414 | +0.000 | +4.164 |
| 2 | 0.907 | 0.725 | 6.488 | 1 | 7.738 | +6.488 | +0.000 |
| 5 | 0.829 | 0.693 | 9.655 | 2 | 6.293 | +4.612 | +5.043 |
| 6 | 0.834 | 0.692 | 6.808 | 1 | 8.058 | +0.000 | +6.808 |

| Run | GETs ≥47.186 ms | Prior wait ≥47.186 ms | Remaining ≥47.186 ms | Both | Only the sum | GETs still late at 250 µs after removing prior waits |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0 | 0 | 0 | 0 | 0 | 735,005 |
| 2 | 0 | 0 | 0 | 0 | 0 | 749,086 |
| 5 | 0 | 0 | 0 | 0 | 0 | 733,352 |
| 6 | 0 | 0 | 0 | 0 | 0 | 726,061 |

### Where the owners spent time

The [owner timelines](results/gce-source-exposure.jsonl) partition each pending command's wait by concurrent activity. Mixed intervals have more than one class of work. Simultaneous waits on the same owner count separately. A later read reached the owner after the waiting operation. The [method](reclaim-probes.md#what-occupied-the-storage-owners) counts the union of overlapping work only once per waiting command.

The second table reports scheduled GET p99 in milliseconds after removing the indicated overlaps from each owner wait and recomputing subsequent waits on the same client socket. The third shows cumulative seconds overlapping a phase and the replay p99 in milliseconds after removing just that overlap. These calculations hold all other costs fixed. A live scheduler change could affect batching, device service and subsequent arrivals.

Across the two traced runs per setting, combining reads reduced source overlap from 18.949 to 16.571 cumulative seconds. Total owner waiting changed much less, from 85.720 to 85.085 seconds. Even removing every owner wait from every GET and SET in replay left scheduled GET p99 at 534–565 µs. The [round-trip bounds](get-bounds.md#traces-with-shorter-queues) measure how much time elapsed outside admission through reply readiness.

| Run | Waiting | Total s | Later GETs alone s | Other GETs alone s | SETs alone s | Maintenance alone s | Mixed s | Uncovered s |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | GET | 10.411 | 0.138 | 1.828 | 4.251 | 1.183 | 2.792 | 0.219 |
| 1 | SET | 31.840 | 2.578 | 2.974 | 2.621 | 12.522 | 10.786 | 0.359 |
| 2 | GET | 11.691 | 0.196 | 2.020 | 4.708 | 1.364 | 3.169 | 0.233 |
| 2 | SET | 31.645 | 2.650 | 3.187 | 2.732 | 11.874 | 10.829 | 0.372 |
| 5 | GET | 10.839 | 0.162 | 1.937 | 4.390 | 1.198 | 2.908 | 0.243 |
| 5 | SET | 30.910 | 2.572 | 3.064 | 2.621 | 11.784 | 10.482 | 0.386 |
| 6 | GET | 10.894 | 0.159 | 1.854 | 4.413 | 1.307 | 2.933 | 0.228 |
| 6 | SET | 32.575 | 2.595 | 2.987 | 2.715 | 12.741 | 11.164 | 0.373 |

| Run | Observed | Later GETs alone | GETs alone | SETs alone | Maintenance alone | Any GET | Any SET | Any maintenance | All owner waits removed |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0.782 | 0.752 | 0.718 | 0.698 | 0.683 | 0.624 | 0.662 | 0.650 | 0.534 |
| 2 | 0.907 | 0.859 | 0.819 | 0.788 | 0.753 | 0.675 | 0.732 | 0.695 | 0.565 |
| 5 | 0.829 | 0.795 | 0.757 | 0.737 | 0.714 | 0.647 | 0.690 | 0.672 | 0.549 |
| 6 | 0.834 | 0.797 | 0.764 | 0.743 | 0.708 | 0.649 | 0.696 | 0.665 | 0.551 |

| Run | Source reads | Read drain | Staging | Publication | All expiry |
|---:|---:|---:|---:|---:|---:|
| 1 | 9.342 / 0.692 | 2.698 / 0.743 | 1.169 / 0.770 | 9.332 / 0.714 | 0.880 / 0.773 |
| 2 | 8.444 / 0.776 | 2.931 / 0.851 | 1.159 / 0.890 | 9.395 / 0.801 | 0.984 / 0.895 |
| 5 | 8.127 / 0.732 | 2.651 / 0.790 | 1.191 / 0.814 | 9.361 / 0.749 | 0.936 / 0.817 |
| 6 | 9.607 / 0.723 | 2.770 / 0.790 | 1.232 / 0.818 | 9.603 / 0.750 | 0.926 / 0.822 |

The [slow read analysis](results/gce-source-slow-reads.jsonl) looks only at reads completing in whole server seconds. In four traces there were four reads lasting at least 5 ms, all consistent with GET submission windows in run 5. The 83 ms of overlapping owner waiting accounts for about 0.05% of all owner waiting. The [earlier pair](reclaim-probes.md#could-the-slowest-reads-explain-the-queues) saw 291 such reads. The software and hosts changed between experiments. The difference between host pairs cannot be credited to the read policy.

| Run | ≥5 ms reads | GET only | Probe only | SET staging only | Cleaner only | Expiry only | Multiple | Max poll gap µs | Owner wait during slow reads s | All owner wait s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0.0 | 0.000 | 42.251 |
| 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0.0 | 0.000 | 43.336 |
| 5 | 4 | 4 | 0 | 0 | 0 | 0 | 0 | 126.1 | 0.083 | 41.749 |
| 6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0.0 | 0.000 | 43.469 |

### Checking the tables

```sh
base=docs/results/gce-source
python3 -B ci/source_report.py "$base.jsonl" --timings "$base-timing.jsonl"
python3 -B ci/serial_backlog.py "$base.jsonl" --chains "$base-backlog.jsonl"
python3 -B ci/queue_exposure.py "$base.jsonl" --exposure "$base-exposure.jsonl"
python3 -B ci/slow_read_windows.py "$base.jsonl" --windows "$base-slow-reads.jsonl"
python3 -B tests/source_results.py
```

To regenerate any summary from the raw timestamp files, replace its final option and path with `--recordings "$raw"`. For the connection replay first build `queue_replay` in `build`. The [result checks](../tests/source_results.py) verify the schedule, trace identities, bounds, counts, phase sums and published tables.
