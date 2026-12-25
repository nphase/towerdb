# What TowerDB can learn from Redpanda

**Measure how long the reactor goes without servicing sockets first.** A fast storage completion can still leave an adtech client waiting. In TowerDB's [delayed completion test](operations.md#delayed-write-completion-and-socket-ordering), a read reply was ready in memory while the reactor waited on maintenance. The client saw the reply only after the writer finished.

[Redpanda's performance study](https://www.redpanda.com/blog/what-makes-redpanda-fast) measures replicated log traffic and describes pinned threads, application-managed caching and a development check for blocking work. TowerDB needs random key lookups with a **250 µs scheduled client GET P99**. Even the 500 µs stall threshold in that article exceeds our entire budget. The useful lesson is to detect stalls and identify their cause. The broker benchmark offers no prediction for TowerDB latency.

## What we already have

[Redpanda uses pinned threads and asynchronous messages between cores](https://docs.redpanda.com/streaming/current/get-started/architecture/). TowerDB's [single-shard reactor](server.md#single-shard-reactor) already keeps sockets, index, [page cache](../src/page_cache.hpp) and [NVMe queue pair and DMA buffers](../src/nvme.cpp) under one owner. The [file workers](../src/server.cpp) can distribute keys across cores. The [native multicore SPDK experiment](owners.md) uses one queue pair per pinned owner and includes outstanding remote replies in the admission limit. Each owner has an independent checkpoint. A namespace flush may also cover writes from other owners. The [optional Seastar build](runtime.md) replaces the outer event loop while keeping the SPDK path and Linux TCP.

## R2 and TowerDB

[Redpanda’s R2 article](https://www.redpanda.com/blog/r2-the-engine-of-engines) makes a useful distinction between the execution model and the way a team verifies it. A reactor can own a shard regardless of whether it uses coroutines, which allocator it uses or how it gets completions. TowerDB can test these choices independently. Redpanda reports results for its own workloads. Its SQL scan benchmarks do not predict the P99 of an 8 KiB durable key lookup.

The [physical fill study](ring-density.md) illustrates why a limit on the number of records processed per turn is insufficient. The same four-extent limit, foreground workload and SPDK reactor produced radically different backlogs as the cleaner changed how often it ran. The [asynchronous reclamation experiment](async-reclaim.md) splits a pass at every device wait. It measures how many GET replies become ready during the pass and checks that every retired page stays protected through the final flush. An early version gave a queued write a turn after every pass, including when that write could only fail. The [follow-up](async-reclaim.md#cleaning-through-live-records) measured whether the last pass actually made space. Allowing a bounded amount of extra work only when needed kept the hot runs above the reserve. The mixed latency results still favor measuring each scheduling change independently of the runtime. A [cross-runtime recovery check](ring.md#recovery-tests) keeps the disk contract independent of that scheduling choice.

[Sharing a cleanup publication with a SET](join-cleanup.md) uses the existing owning reactor and a spare maintenance read slot. The owner budgets one extra command, checks its full key before staging and keeps its reply behind the common durability barrier. Count completed SETs separately from publications. A reduction in flushes can coincide with slower replies if a shared SET waits for a large relocation.

[Sharing the SET’s first page](shared-pages.md) used the records already gathered in the same owner turn. It cut controller writes through idle by 8.3% and 6.3% relative to sharing just the commit. Scheduled GET p99 moved in opposite directions when we reversed the order. Keep the existing owner and I/O budgets. Count durable bytes and deadline misses separately.

[Timing the last empty NVMe poll](qpair-clock.md) gives a reason to coordinate owners that share a controller. Long reads became more common as more peers cleaned, even when the owner serving the read had no cleaning in progress at submission. The first [shared cleaner budget](cleaner-slots.md) left foreground reads and durability barriers independent, but its time limit often expired under load. Measure actual overlap as well as the configured limit. A runtime change alone would still put those queues on the same controller. Keep the native and Seastar paths comparable by using the same time boundaries. With a [separate RAM target](isolated-hosts.md), the limit reduced three-way overlap by 71–78% and still missed the deadline in every limited minute. The third cleaner rarely overlapped a late GET. Compare the common read and reply costs at each value width before adding a cross-core scheduling mechanism.

[Pacing automatic reclamation](reclaim-pacing.md) applies that lesson to the amount of storage work during a pass. Each owner counts newly appended pages separately from the pages it relocates. A virtual clock exercises idle progress, expiry and space pressure. The native and Seastar checks use the same persistent layout. The timed client measures the effect of this policy on the native runtime alone. The [queue analysis](live-stalls.md) measures how long the client waits after the first blocking reply has arrived. The [full accounting](settled-cleaning.md) tracks work that continues after the client exits and checks latency after every owner has acknowledged enough new data to fill its log.

[Adjusting the wait when a slice frees no space](reclaim-feedback.md) tests whether an owner can spend less time copying live data while the client is active. A lower commit count at client exit can just mean that more cleanup runs afterwards. Compare both the deadline and the eventual cost, including pressure overrides and a cold read of every key.

The [conditional insert comparison](mset-runs.md) found work the owner can combine immediately. A full seven-value MSETNX already has the bytes for two consecutive writes. Combining them inside the publication cut controller writes by 62.5% with no change in bytes, flush policy or queue admission. Both native and Seastar reopened the other runtime’s interrupted batches. This supports keeping the optimization in the shared writer.

**Check each thread that can block unrelated operations.** A nonblocking client reactor can still depend on a target that stops serving every queue while it calls `fsync`. [Moving the sync off the target thread](flush-target.md) lets it complete reads across owners during a pending flush. It still has to wait for the flush before acknowledging the write. Use [live per-owner counters](server.md#live-nvme-latency-counters) on native and Seastar to distinguish long commands with a polling gap from those with frequent checks.

[Counting blocked publications](publication-gate.md) showed that only 13 of 17,663 probed groups encountered an unchecked follower in the overlap scan. All reads active at submission finished by final flush completion in 1,667 traced groups. On Seastar, a 66 ms stall during the initial MGET disappeared in a repeat with asynchronous MGET. Both runtimes agreed on grouping and recovery.

[Checking queued overwrites in parallel](followers.md) tested whether a blocking record lookup kept the reactor from serving other connections. Preparation p99 improved in all four traced comparisons. Deferring the remaining unchecked lookups produced mixed results, even with an extra read slot. Keep the shared reactor logic available to both native and Seastar and compare the first slow groups on independent storage before changing defaults.

[Moving the first cleaning operation](trigger.md) isolated one effect of work on an individual reactor. Waiting followed that reactor in all eight single-cleaner traces. Counting which stages occupied all 16 permitted requests showed that 84.78% of their weighted time was spent queued on the owner. Independent reads helped in all four pairs with a single cleaner, but only half with all four cleaning. Keep the scheduling options separate from the runtime decision.

[Assigning connections by storage owner](owner-lanes.md) tests whether a slow owner can delay an independent one through the same client socket. The assignment removed cross-owner waiting on the socket but only improved p99 in three of twelve pairs. The measured overlap of long queues with cleanup makes the timing of each owner's first cleanup turn worth testing separately.

[Counting completed requests per connection](turnover.md) measures foreground progress without retaining the timing of every operation. A complete recovery after draining can hide how far an owner fell behind during the run. Require the same per-owner counts by the scheduled deadline when comparing future runtime and cleanup policies.

[Bounding outstanding client commands](pipeline.md) applies the same principle at the socket. A four-command limit reduced late GETs on the Linux loopback path. Increasing it to sixteen shifted more delay into the round trip and left more reads late. Keep the original scheduled arrival when measuring latency and check where each request first crossed its deadline.

[One extra check for completed GETs](get-poll.md) illustrates why a reactor change needs a client measurement. It finished 761,560 GETs before ordinary socket service, yet scheduled GET p99 improved in only three of eight matched comparisons. Keep maintenance and publication on their regular budgets. Count completions separately from deadline misses, and include the time a request waits behind earlier replies.

[Sharing an outstanding read](shared-gets.md) keeps the work local to a single owner and uses its existing request limit. Verify the effect on device traffic separately from the effect on client latency. Both native and Seastar saved reads on a popular key. The four-owner case showed that fewer transfers can still coincide with a large backlog.

[Giving a queued SET group one automatic cleaning turn](yield-reclaim.md) tests foreground priority with a bound on how often it can delay reclamation. Count actual grants, check that cleanup completes during idle periods on native and Seastar, and compare the wait for each operation against time behind prior replies on its connection. Use a matched run without tracing to decide whether to promote the policy.

The [cleanup batch comparison](wide-reclaim.md) tests another scheduling tradeoff. Sharing two durability barriers across more extents can reduce the number of flushes and lengthen the time a queued writer waits. Record both the completed work and the wait for each foreground class before choosing a batch size.

Under [controlled bursts of descriptor delays](cleanup-pulses.md), increasing cleanup work per publication and pacing it by new pages allowed 764 more SET replies to finish across eight fixed intervals. The clients accumulated 83% fewer outstanding GETs. Separately, reusing already fetched source pages cut read traffic on both native and Seastar. Keep measuring client delay alongside device work. The reduction in reads alone gave mixed latency results.

### First application

TowerDB already had simulated storage faults and a fake completion queue. The [reactor](../src/reactor.hpp) now accepts a clock at compile time. Production uses steady time for deadlines and wall time for key expiry. The test clock advances each independently. The [reactor tests](../tests/reactor.cpp) run 128 schedules covering eight poll positions in a data write, flush, descriptor write and final flush, four elapsed times (9, 10, 11 and 500 ms), two read orders and a writer that stays or disconnects.

Each schedule checks that unrelated reads can complete, a dependent read waits, a connected writer gets its acknowledgment only after the final flush, and a disconnected writer’s accepted mutation survives recovery. The tests also check exactly when maintenance runs, whether a GET admitted before expiry still returns its value and how much time the profile attributes to queueing and storage. A separate test moves wall time backward while the periodic flush and maintenance timers advance. To replay, run `ctest --test-dir build -R '^reactor$' --output-on-failure`. Failures identify the varied inputs. This is bounded coverage. The socket loop, OS scheduling, physical device and every possible interleaving remain outside it.

The [owner replay](group-probes.md#replay-on-the-affected-owner) extends this method to the 215,622 requests leading up to a failed expiry check. It changes read completion order, parallel SET verification and wall time independently. In all 12 cases the recovered value and deadline matched. The test can reproduce the symptom with a controlled clock adjustment. We still need the actual owner clock and expiry decision if it recurs.

The [asynchronous expiry tests](async-expiry.md#ordering-and-recovery) use the same split clocks to move wall time backward while the storage queue is stalled. They verify the lifetime of borrowed reads, visibility of changed keys until the publication barrier, and progress on independent GETs. The [paired runs](async-expiry.md#paired-trials) also measure the seconds containing expiry separately from the worst second of each run.

### Checking publication order with TLA+

The [publication model](../model/Publication.tla) abstracts a single durable mutation that writes two data extents. A GET for the changed key waits and an unrelated GET has an active read slot. The storage device can persist each write separately before a flush. The model allows a writer disconnect or a crash between transitions. A completed flush makes preceding writes durable. The earlier descriptor remains valid and points to the old data.

TLC explored **282 distinct states** (721 generated) with the normal rules and found no violation of the four safety invariants. Each deliberately broken variant must produce a counterexample to its corresponding invariant. A separate reachability check requires an execution that acknowledges the mutation, finishes both reads and recovers the new value. The [test runner](../ci/publication-model.sh) fails if any of these checks changes outcome.

| Fault injected into the model | Failure that TLC found | C++ regression coverage |
|---|---|---|
| Omit the data flush | A persisted descriptor can reference missing data | [Two-extent crash cuts](../tests/crash.cpp) |
| Acknowledge before the final flush | Acknowledged data can disappear after a crash | [Publication steps and failure injection](../tests/reactor.cpp) |
| Let the dependent read bypass the writer | A later GET sees the old version | [Queue and overlap tests](../tests/reactor.cpp) |
| Keep a reference to the DMA slot in socket output | Reusing the slot changes the reply | [Buffer overwrite](../tests/reactor.cpp) and [delayed readers](../tests/nvme.py) |

Run `bash ci/publication-model.sh /path/to/tla2tools.jar` with Java and the [TLC jar bundled by the TLA+ project](https://raw.githubusercontent.com/tlaplus/vscode-tlaplus/459623528acb7434ba22a38b56bbcd3cefc22af8/tools/tla2tools.jar). The [GitHub workflow](../.github/workflows/test.yml) verifies a pinned SHA-256 digest before running TLC. The model represents the intended protocol. It does not derive transitions from C++, prove fairness, model sector tears, test multiple concurrent writers, or certify controller behavior. Physical power cuts and replay tests remain necessary.

The v1.8.0 release download changed twice. The earlier pinned asset returned HTTP 404 in [run 379](https://github.com/nphase/towerdb/actions/runs/51656616692). The workflow now uses a fixed [extension repository commit](https://github.com/tlaplus/vscode-tlaplus/tree/459623528acb7434ba22a38b56bbcd3cefc22af8) containing the checker built from [TLA+ revision 30a4862](https://github.com/tlaplus/tlaplus/commit/30a4862fef489d2cd4a29096541cc35727d60897). Its SHA-256 is `c953c663948041f6b198935952233aacc09bef81784c929acb26eae07bedc72c`. On Java 21 the three successful searches reached 282, 252 and 440 distinct states. All 17 negative controls failed the intended invariant. The full check produced the same summary as the previous checker. When changing this dependency verify the file against the upstream Git tree, update the digest and repeat all checks.

### Applying R2 to the client latency budget

The [three-host traces](segments.md#did-the-client-stop-checking-for-replies) measure what happens between reactor passes and client verification. During one delay of at least 6.404 ms after the send marker, the client made over 1,700 read attempts across the exchange and completed 42 other requests during the delay. During a different 11.216 ms exchange at least 11.024 ms elapsed before admission. A shorter reactor budget alone cannot account for all of these delays. Keep native and Seastar comparisons on the same schedule and trace the kernel send and receive queues alongside reactor work.

The [five-minute client measurements](pulse.md) separate time spent waiting on previous replies from new delays. Using one clock for both polling workers and an independent observer lets us test whether they stopped checking for work together. Keep the end-to-end scheduled percentile as the release criterion. Before adding a scheduling policy, check whether the slow path is inside the work that policy controls.

R2 takes completed work from several queues and limits how much runs before the next reactor pass. Its [deficit-weighted round robin scheduler](https://www.redpanda.com/blog/r2-the-engine-of-engines) is worth testing for TowerDB because a cheap cache hit and an 8 KiB durable mutation consume different amounts of work. Track service cost by class, reserve progress for maintenance and measure the longest time until sockets are serviced. A scheduler must keep writes ordered with reads of the same key even when the read queue has credit left.

The [two-host comparison](network.md#two-host-spdk-comparison) gives us two distinct tests. On the hot set, no GET had to wait for the preceding reply on its connection, yet both direct passes reached 314 µs GET P99. Trace the time from socket readiness through reply transmission, including cold reads in the skewed workload. In one uniform run, 10,081 GETs were already due when the previous operation finished. Try to reproduce the first long operation with delayed completions and replay the resulting backlog at several arrival rates. Compare schedulers on both workloads with the same durability barriers. Neither observation establishes that a different scheduler will help.

[Resident reads and response delivery](resident-reads.md#why-the-resident-path-is-faster) put a bound on the benefit of changing the scheduler. With no cache, the measured read I/O p99 already exceeded 250 µs. With all data in cache, owner queue p99 fell below 1 µs, while 8 KiB responses without a lookup still missed the goal twice. Repeat the same delivery control on dedicated hardware when comparing Seastar with the native reactor. Preserve the client schedule, per-core budgets, authentication and both durability barriers.

The [fixed-budget comparison](scheduling.md) tests the simpler case of limiting work by count. It retains the existing command queue and key dependencies. The limits reset each pass. A deficit scheduler would also need a cost model and carry unused credit between passes.

The [queue progress experiment](progress.md) puts a limit on what a work budget can fix. In a native run with no cleaning, a 73.6 ms read included 68.8 ms between checks. The client, storage reactor and an independent timer on separate guest CPUs shared a 67.6 ms gap. A scheduler change can only redistribute work while the reactor runs. Before comparing another scheduling policy, check whether independent clocks still stall on the target machine and measure how quickly the queue recovers.

The [allocator experiment](allocator.md) separates reply ownership from allocator choice. Both allocators saw far fewer large cross-thread frees when socket buffers were reused. The 250 µs target remained inconsistent. Keep the native runtime and platform allocator as defaults, and compare the same ownership policy when evaluating another runtime.

The [reply slot comparison](reply-slots.md) tests a second part of the transfer between cores. The socket owner can reuse a completion object on successive requests to different storage owners. We counted allocations on one build and timed scheduled arrivals on another so the instrumentation would leave the timing comparison unaffected.

### What changed after the replay

The [paired two-host experiment](network.md#two-host-replay-with-paired-traces) separated two problems. At 3,000/s no connection had to wait for a late predecessor, but even the hot run missed 250 µs. At 4,500/s the longest short backlog on each of four traced passes began with a queued SET and a slow descriptor write. The [response controls](network.md#ping-and-cached-get-controls) found PING P99 above 340 µs even when there were no storage operations. Repeat that control with each runtime before attributing an end-to-end gain to storage scheduling. Record the first blocking operation, key distribution and actual in-window completion count alongside each latency histogram.

[Reserving a checkpoint index](operations.md#reserving-checkpoint-memory) made bank initialization much more predictable in the microbenchmark. It also kept two indexes resident and failed to improve client P99 in the small mixed test. For a runtime comparison, hold the memory policy fixed, include startup and compare socket-service gaps through bank switches. Retain the recovery tests for both policies.

The [missed arrival experiment](pause.md) adds a control for scheduling decisions. Fifteen connections kept sending while one paused for 5 ms. On the other connections, 92% of TowerDB backlog chains began with a request spending more time in round trip than dispatch. Five active gaps exceeded 10 ms. None overlapped a recorded checkpoint copying slice. Before changing the scheduler, measure the work inside those gaps, including the drain ahead of a maintenance slice. Keep the 15 unaffected schedules and the existing publication tests when comparing runtime changes.

The [encrypted client experiment](wire.md#how-often-the-client-checked-for-replies) distinguishes an operation that took a long time from its effect on later requests sharing a connection. Most long GET round trips occurred while the client kept checking for a reply. Most blocked late GETs followed an operation with a long gap between checks. Preserve both measurements in a runtime comparison. A single stall can affect many requests.

In the [proxy timing runs](proxy.md#timing-the-proxy-and-the-database), the longest portion of most slow GET round trips lay outside both proxy callbacks. Keep the application, encryption and client configuration fixed when comparing runtimes. In the slowest polling run the largest backlogs began on all 20 connections in just over one millisecond.

The [full-value traces](live-stages.md) put about 54% of cumulative waiting for earlier replies in the owner queue. That includes blocked writes and reads on the same ordered connection. Treat only eligible work as schedulable. Compare each change with an identical arrival stream and a full restart check.

### What to test next

| Decision | TowerDB experiment | Evidence to require |
|---|---|---|
| Scheduling | Compare the existing bounded queue with deficit-weighted round robin between independent reads, eligible writes and maintenance. Account for work in pages or time. Keep dependency checks ahead of scheduling. | Under sustained reads, SET and expiry must make progress. Under compaction, measure the longest gap between socket polls and scheduled GET P99. Avoid copying R2’s work budget without measurement. |
| Correctness | The [checkpoint model and replay](operations.md#checkpoint-interruption-and-extent-reuse) cover overlapping attempts, a bank switch and reuse. The [address checks](storage.md#packed-location-limits) and [expiry limits](server.md#expiry-limits) cover the largest bank and timestamp overflow. | No early ACK, stale dependent read or reuse of a live extent. Show that changing a barrier or ownership check breaks the test. The current schedules cover a finite set of cases. |
| Memory | Separate shard ownership from allocator choice. Repeat the [platform allocator and mimalloc comparison](allocator.md) on dedicated hosts. Preserve DMA ownership and the cache budget. | Measure peak RSS and bytes per key alongside P99. At 100B keys even one extra byte per key costs 100 GB. The warmed short-key GET already avoids ordinary heap allocation. |
| Errors | Distinguish invalid requests, backpressure, transient transport failures and uncertain writes. Try typed results at the submission boundary. | A failed device completion still fences the owner. A timeout after submission must never turn into a successful ACK or a blind retry of a counter. |
| Runtime | Keep the SPDK queue pair. Use the same acceptance tests and benchmark to compare a Seastar shard with the existing reactor. | Measure tail latency, CPU, peak memory, overload behavior and recovery. No framework change follows from R2 alone. |

### Connection ownership and TLS

In the [native TLS experiment](native-tls.md), the owner that accepts the socket performs the handshake, decrypts requests, sends work to storage owners and encrypts the ordered replies. The SSL state never crosses cores. This removes a loopback connection and the proxy scheduling step. It also brings handshake and record processing onto storage CPUs. A slow reader must leave other sockets and storage completions free to progress. A comparison against Seastar should keep TLS placement identical on both sides.

The [connection turnover experiment](admission.md) measured about 500 µs of server CPU per new TLS session. With 100 new sessions per second the median one-second GET p99 on established connections rose to about 248 µs. A shared pending limit protects connection slots during slow admissions. The [comparison with one dedicated proxy CPU](admission.md#comparing-tls-placement) put the established TLS sessions behind the same polling worker as the new ones. The proxy delivered 10.37% of GETs late during connection turnover. Native TLS delivered 1.95% late. Keep the fast path distributed across owners while testing how to isolate expensive admissions.

### Measuring persistence at both ends

The [descriptor experiment](descriptor-fua.md) counts flushes at the target and compares them with generations found during an independent restart. A shorter command sequence can still leave the client queued behind an earlier reply. Measure both from the same workload, including delayed delivery after the persistence operation has already completed. Keep GET deadlines tied to scheduled arrivals.

### Bounding work on a fingerprint collision

The [dense index test](dense-index.md) measures memory, probe distance and extra NVMe reads separately. Keeping fewer free slots saved memory while increasing the length of unsuccessful searches. A read can use the existing per-slot count to rule out any later match. A writer must still find space. During a replay or a live update the owner maintains that count without coordinating with other owners.

A [shorter in-memory fingerprint](compact-index.md) makes the cost of false matches measurable. Following a cold mismatch with a synchronous lookup used to fetch the same extent twice. An owner can now submit the next sealed candidate after releasing its current read buffer, leaving the reactor free to service sockets between completions. Both the native reactor and Seastar passed the same forced collision, expiry, overwrite and restart sequence. The mixed runs use the native server. They do not compare runtime throughput.

## Seastar comparison

[Seastar](https://github.com/scylladb/seastar) provides a C++ runtime organized around [shard ownership and message passing](https://seastar.io/shared-nothing/). TowerDB's [multicore file test](server.md#multicore-file-reactors) gives a concrete baseline for the same ownership rule. The current cross-owner path uses a locked bounded inbox, a future and a pipe. Each file owner can still block on storage. The [single-shard comparison](runtime.md) now measures both schedulers with the same SPDK queue pair, engine, TCP workload and acknowledgment policy.

Seastar improved both uniform and hot GET P99 passes in the local test. The PING, cache and cleaning controls showed no consistent advantage, and both runtimes missed the target. An early Seastar shutdown crash also exposed an interaction with DPDK signal handling. Keep the native default, retain the signal and ordering checks and repeat on dedicated hardware before scaling the experiment to multiple SPDK owners.

## Experiments in order

### 1. Find time spent away from sockets

[The four-owner experiment](owner-watch.md) times the intervals between socket service, storage progress, inbox handling and polling. It compares simultaneous gaps across both sides of the encrypted connection and measures how often the owner checks outstanding NVMe commands. A long storage command can include time when the owner could not check for a completed reply.

[Redpanda's buffer design notes](https://www.redpanda.com/blog/tpc-buffers) explain how blocking a pinned thread delays its network poller. In [TowerDB's reactor](../src/reactor.hpp), a full read queue can poll for a free slot, mutations drain earlier reads and maintenance can perform synchronous I/O.

Add opt-in timing around those three waits and around active passes of the [socket loop](../src/server.cpp). Exclude idle sleep in `poll`. Count passes exceeding 25, 50, 100 and 250 µs and record the longest wait by cause. In the [load generator](../tools/latency.cpp), retain paired dispatch delay and round-trip time for the same late GETs. Separate P99s cannot be added or subtracted to attribute delay.

The [per-owner breakdown](work.md) found no synchronous foreground drains during eight local traces. Full-key checks on overwrites led 14 of 55 slow passes. The [asynchronous overwrite experiment](probes.md) tests whether returning to the socket loop while waiting for those reads improves client latency. Both native and Seastar share the storage state machine.

If slot waits dominate, compare the current loop with deferring the blocked GET until a slot frees. Keep the queue bounded, preserve the order of conflicting operations and check that later writers and cleaning still progress. Use the delayed device to test reply order and an uninstrumented run to measure latency.

The [storage target trials](target-watch.md) found long commands even when owners checked for completion frequently. Many coincided with long gaps on the target reactor itself. Measure both ends of a queue before changing its depth or the owner work budget. The reporter now also reconstructs a lower bound on outstanding requests from connections with slow replies.

[Measuring send, receive and dispatch](packed-path.md#target-polling) on the 4.2-million-key workload connected each long pause to an individual storage request. In two local runs, long polling steps covered 70.9% and 73.9% of the wait from send return to receive entry. Most of that overlap was outside the polling call. In a [follow-up with clocks inside the target](packed-work.md), 45 of 67 intervals lasting at least 5 ms were in Linux read submission. A reactor that checks its budget between calls can still stall during a single call. Time the submission itself before deciding how much work to admit per turn. Switching the database runtime would leave the separate SPDK target in place.

### 2. Calibrate read concurrency and cache size together

[Redpanda measures device IOPS and bandwidth](https://docs.redpanda.com/streaming/current/manage/io-optimization/) before choosing I/O settings. For TowerDB, sweep read depths 2, 4, 8, 16 and 32 at a fixed offered load on the same disposable PCIe device. Repeat with the cache disabled, a 4 MiB cache and a 64 MiB cache. Hold durable acknowledgment and read overlap settings fixed. Record slot waits, device reads per GET, hot and cold P99, SET P99 and CPU time per completed request.

Choose the smallest depth that meets the tail target at the required rate. If none meets it, publish the tradeoff. The [earlier virtual PCIe test](performance.md#what-the-repeat-showed) saw opposite effects from overlap with and without caching. Recheck on the current build before changing defaults. Avoid applying filesystem tunings to the raw SPDK namespace.

### 3. Remove intermediate copies on GET

[Redpanda's iobuf](https://www.redpanda.com/blog/tpc-buffers) shares views of owned buffer fragments. TowerDB now borrows [NVMe completions](../src/nvme.cpp) and cache pages during [record validation](../src/engine.cpp). The reactor copies each value fragment directly into the [connection’s RESP output](../src/resp.cpp). The slot is free before the socket send. [Boundary and reuse tests](../tests/reactor.cpp) overwrite released buffers and check split keys, split CRCs, empty values, collisions, disconnects and cache eviction. [Socket tests](../tests/nvme.py) stall a reader while other clients reuse the slots. The [comparison](get.md) found lower allocation counts and encoding latency. Client P99 varied across trials, including when the build order changed.

### 4. Batch only if writers actually queue

[Redpanda's producer batching study](https://www.redpanda.com/blog/batch-tuning-redpanda-performance-part-1) shows how queue pressure affects useful batch sizes. At 4,500 requests/s and 15% writes, the mean write interval is about 1.48 ms. Adding a timer to collect writes risks spending the latency budget waiting for an empty batch.

[TowerDB tested groups of up to eight already queued SETs](stalls.md#sharing-publication-between-queued-sets) without a timer. The two barriers remained in place, each changed key remained fenced, and 54 additional interruption cases checked recovery. Grouping eliminated only 423 of 68,390 potential timed publications and had inconsistent effects on read latency. Keep single-command publication as the SPDK default. Reconsider grouping for a workload with higher concurrent write demand and repeat under the same durability contract.

[Reusing the records already in each publication](append-packing.md) saved 36.38% of initial data pages without a batching timer. Counting both bytes and I/Os mattered. Load commands rose 7.54% and startup load times moved in opposite directions across the two pairs. At 6,553,600 keys the cleaner copied 28.18 pages per net page freed. Measure spare capacity through several cleaning cycles before trading it for more records.

[Moving individual records within the same four-source limit](record-packing.md) showed why we count useful work per turn. None of the 949,011 splits in two full runs immediately shrank the remaining group by a page. The new layout still reduced copies per page freed from about 23 to 16. Count traffic until the cleaner is idle and check scheduled latency separately. The second trial was faster in each pair regardless of policy. Native and Seastar read each other's output after process loss.

[Holding the policy fixed while varying spare space](spare-space.md) cut writes by 35–36% with the larger logs, yet scheduled GET p99 increased in both pairs. Only 226 of 11,052 gaps between polls lasting at least 250 µs included a retirement.

[Measuring the owner between polls](gap-cpu.md) showed why a work budget needs an independent measure of progress. Linux charged at least 90% of elapsed time to the thread in 274 of 276 long gaps. In 112 of those, both client workers and a separate clock observer also stopped reporting progress for most of the gap. Repeat on independent hosts before tuning reactor budgets or changing runtimes. Track submission, completion checks and target execution for the same request.

[The sparse workload client](sparse-acks.md#how-the-client-checks-acknowledgments) gives each socket a separate preallocated table and sorts only after the run. At 8,650,752 keys this kept a minute's acknowledgment table to 15.36 MB. The live run still missed the GET target with cleaning idle. Account for the client queue separately from reply time when evaluating storage or reactor changes.

[The recovery verifier](sparse-scan.md) separates work by storage owner and bounds both key generation and the response size. A worker handles up to 4,096 consecutive IDs at once and sends seven keys at most per paired read. Separate measurements for controller traffic and elapsed time show how much work batching removes before adding connections.

[Bounded work on the server](paired-reads.md) let native and Seastar answer another client while a paired read waited for storage. A separate credit for that client preserves progress. The writer still waits for the array snapshot, and traffic queued behind a previous reply still counts toward scheduled latency. Keep both measures when testing a scheduler change.

[Shortening the reads within each batch](array-sectors.md) saved 56.4% of the transferred bytes on a million-key audit without changing the number of device commands. The same design worked on native and Seastar. Count device work and latency separately. The fastest live run reached 154 µs GET p99 overall, yet 401 GETs missed the deadline in its first second.

[Carrying versions across intervals](sparse-epochs.md) keeps the SQLite lookup and ledger updates outside timed client work. The tradeoff is a pause between intervals while the client prepares the next schedule. The [continuous follow-up](continuous.md) precomputes versions and uses one 4 KiB buffer per connection. It measures read stalls and includes waiting for earlier replies across boundaries. This makes a finite schedule possible with fixed client buffers. It requires scratch space proportional to the total command count and invalidates the run on any refused write.

[Bounded client pipelines](window-pipeline.md) test the effect of moving the queue. A free slot lets another command reach the socket, while the server continues to execute commands in connection order. At depth sixteen, subtracting the time waiting for the slot left every late GET above the deadline in both runs. Keep the queue bounded, retain scheduled latency and compare the whole path before adding concurrency or changing the server runtime.

[Cleaning by page count](page-reclaim.md) tests how much useful work a reactor can finish within one I/O buffer. Limiting pages alone could allow twelve pages full of tiny records to delay foreground service. A separate cap on records keeps the previous worst case. The new policy halved controller writes in both orders. Scheduled GET p99 changed direction on repeat. Measure the time to the next socket poll as well as bytes per commit before changing the default.

[Packing within one cleanup](window-pack.md) tests a related tradeoff. A reactor can spend more CPU before submitting a write to reduce future I/O. The alternative layout has a fixed input limit, and an ordered fallback when that work cannot save a page. Measure writes through idle and scheduled GET p99 separately. Both the native and Seastar owners have to reopen each other's images.

[Measuring each step of NVMe polling](nvme-poll.md) makes the distinction between CPU consumption and elapsed time concrete. A reactor stopped during an earlier poll can report a slow poll even when the target completed the request long before the reactor resumed. Count those intervals separately from the time to consume a ready result.

## Decision rule

Use the [85/15 workload](performance.md#hot-and-cold-get-workload) with 8 KiB values, durable writes and verified responses. Reverse trial order, repeat with uniform traffic and a working set larger than cache, and include checkpoint activity. Report scheduled GET P99 and P99.9, SET P99, achieved rate, rejections and CPU cost together. Keep changes experimental if a gain disappears on reversal, drops requests, delays maintenance indefinitely or weakens acknowledged-write recovery. RAM-backed tests establish ordering. Physical NVMe latency and power-loss behavior require separate validation.
