# TowerDB

TowerDB is an experimental, [source-available](#license) key-value store for latency-sensitive adtech workloads. The goal is a Redis-compatible network service that competes with Aerospike on **cost per billion live records at a fixed client P99**.

**Experimental server.** Run a [loopback Redis-compatible service](docs/server.md) backed by checksummed files. [Private network clients](docs/network.md) can connect with mutual TLS and Redis AUTH through HAProxy or directly to the [experimental native listener](docs/native-tls.md). Linux builds optionally use [SPDK](docs/storage.md). Recovery and TTL are implemented. The simulator remains a separate in-memory test model. Do not use this prototype as the only copy of production data.

See the [project update](docs/status.md) for all eight phases, the 100B-key capacity gap and the remote latency results. The [validation register](docs/validation.md#project-status) links the tests behind each claim.

**Single-host index capacity.** One VM held [100 billion routed entries and the full expiry hierarchy](docs/word-index.md) in 841.58 GiB of arrays. A second pass checked every record location. The experimental eight-byte layout used synthetic addresses at this scale. The [largest population recovered with full 8 KiB values](docs/live-capacity.md#one-million-full-values) is one million. [Routing all 100 billion 256-byte keys](docs/append-packing.md#sizing-100-billion-mixed-records) puts the initial storage requirement at 79.36 TB with packed batches, 236-byte mean values and a 75% cleaning threshold. Sustained updates need more space.

**Live capacity.** [10,000,000 mixed records](docs/ten-million.md) passed four recovery scans after 151,214 acknowledged writes on RAM-backed SPDK. That is 0.01% of the 100 billion key goal. Every one of the 63 complete seconds missed the GET latency target at high occupancy.

In an earlier run, [9,437,184 mixed records](docs/sparse-scan.md) passed both the native and Python recovery scans after 151,217 acknowledged SETs and a process interruption on RAM-backed SPDK. Four native verification workers took 42.1 seconds and Python took 568.9 seconds. The interrupted workload supplies no full-minute p99. The earlier [run with 8,650,752 mixed records](docs/sparse-acks.md) reached 983.564 ms scheduled GET p99 at 16,000 operations/s even without cleaning. The client can now [track changes across a 100 billion key range](docs/sparse-acks.md#how-the-client-checks-acknowledgments) in a bounded run. Full-size storage and recovery remain untested.

[Tracking updates across intervals](docs/sparse-epochs.md) preserved the latest versions after 655,988 acknowledged SETs, at least 67 log lengths retired on every owner and a server interruption. All 1,048,576 records passed recovery. Scheduled GET p99 missed 250 µs in all three completed 90-second intervals.

[One continuous 270-second test](docs/continuous.md) completed 4,320,000 commands and recovered all 1,048,576 records. Scheduled GET p99 was 405.799 ms. Waiting for earlier replies amplified four bursts that began 60 seconds apart. Even outside those bursts, late reads exceeded the budget.

[Sharing a short SET’s page with live records during cleanup](docs/shared-pages.md) reduced controller writes by 8.3% and 6.3% compared with sharing the commit alone. Scheduled GET p99 improved once and worsened once. The option remains off by default.

[Eight continuous pipeline runs](docs/window-pipeline.md) accepted 1,153,040 durable writes at one million keys. Allowing four or sixteen outstanding commands per connection improved scheduled GET p99 once and worsened it once. Even the fastest run reached 180.093 ms. Keep serial dispatch as the benchmark baseline.

[Limiting cleanup by pages](docs/page-reclaim.md) cut controller writes by 50.9% and 50.6% across two one-million-key comparisons. Scheduled GET p99 improved in the first comparison and worsened in the second. The option stays off by default.

[Reordering live records inside one cleanup](docs/window-pack.md) cut controller writes by another 22.7% and 18.7% in two comparisons with 16 outstanding requests per connection. All four restarts verified 1,048,576 keys. GET p99 rose in both pairs. Keep `--pack-reclaim-window` off for latency-sensitive workloads.

**Space pressure.** [All 6,553,600 mixed records](docs/append-packing.md) survived a restart of TowerDB and its RAM-backed target after 144,192 durable writes and 12 log wraps. Packing cut initial data pages by 36.38% at equal key counts. The 6.55 million key run cost 390.79 controller bytes per updated value byte and reached 1,018 ms scheduled GET p99. Packing remains opt-in.

[Moving individual records during cleaning](docs/record-packing.md) cut controller writes after loading by 25.1% and 27.3% at 4,194,304 keys. All four restarts passed. The faster policy for GET p99 changed when we reversed test order.

[More room for cleanup](docs/spare-space.md) reduced controller writes after loading by 35–36% across two comparisons. Each owner retired at least four log lengths. All four restarts passed. Scheduled GET p99 was higher with more room in both pairs.

[Timing the owners between socket polls](docs/gap-cpu.md) showed that 81.7% of storage commands taking at least 250 µs had frequent completion checks. Among commands taking at least 5 ms, that share fell to 15.4%. In two local replays, removing the longest check gaps still left enough late GETs to miss the 250 µs target.

**Latency under load.** [Two mixed-value runs](docs/packed-capacity.md) each recovered **4,194,304 live 256-byte keys**. All 288,384 timed writes succeeded, but GET p99 was 280 and 705 ms at 16,000 operations/s on a shared VM. In [four follow-up traces](docs/packed-timing.md), 99.7% of GETs reaching 47.186 ms had waited that long for the preceding reply on their connection. After [all four logs reused space](docs/packed-wrap.md), every value still matched, but cleanup accounted for 80.6% of controller writes after preload. The [NVMe/TCP follow-up](docs/packed-path.md) traces the same read from issue through send, receive and target execution. The [target timing study](docs/packed-work.md) separates Linux read submission from SPDK execution and reply delivery.

**Remote latency.** On a [compact pair of VMs](docs/pipeline-hosts.md), four untraced four-minute runs at 16,000 commands/s achieved 120–122 µs scheduled GET p99 and accepted all 2,304,000 SETs. All 960 individual seconds passed. The cache covered the full 512 MiB log. On a [fresh virtual SSD pair without caching](docs/probe-hosts.md), letting reads and verified overwrites proceed together improved GET p99 from 591–610 to 501–514 µs. In [four further traces](docs/qpair-clock.md), the queue still returned zero completions after 250 µs for most slow reads. All 149 uncached one-minute trials across the [remote SSD tests](docs/remote-ssd.md#did-tcp-retransmit-during-the-seven-bursts) missed the 250 µs target.

**Independent RAM target.** With no TowerDB cache and 8,000 commands/s, the [three-VM comparison](docs/isolated-hosts.md) reached 246.0 and 249.3 µs scheduled GET p99 in the two untraced baselines. The 8 KiB GETs missed 250 µs in both. Even the passing 249.3 µs minute contained a second at 16.5 ms. The target used SPDK NVMe/TCP backed by RAM.

**TCP segment size.** In [eight further uncached minutes](docs/segments.md) on three fresh VMs, larger segments reduced deadline misses in every pair. The two untraced pairs disagreed on p99. All eight minutes missed the target at 267–304 µs. All 576,000 SETs succeeded and 464,000 key checks passed across eight process restarts. The storage target remained powered.

**PCIe recovery warning.** After a [forced UIO restart](docs/remote-ssd.md#failed-recovery-on-direct-reattachment) on a virtual controller, [15 acknowledged values were absent from the captured region](docs/ssd-image.md). After process loss, fence the device and reset the dedicated controller before SPDK attachment. Disable unattended restarts on this path. [All 185 controlled restarts](docs/remote-ssd.md#recovery-coverage) passed on virtual NVMe. Physical power loss remains untested.

[Interrupting writes on a powered local target](docs/publication-cuts.md) passed 928,000 key checks across 16 restarts. [Crashing during cleanup](docs/relocation-cuts.md) added 580,000 key checks across ten restarts. Physical power-loss testing remains open.

[The latest remote SSD comparison](docs/remote-tcp.md) reproduced the long tail. In the 76.7 ms p99 run, 11,757 scheduled GETs reached 47.186 ms. No GET round trip took that long. In the 3.48 s p99 cached run, all four storage owners had slow writes outstanding together for 4.35 seconds. Only two of eight minutes passed the 250 µs target. All eight restarts passed.

[Eight more million-key trials](docs/read-interval.md) kept reads flowing for 30 seconds between mixed minutes on a fresh VM. At 3,000/s, 1,199 of 1,200 seconds passed and all eight restarts matched. At a 76% trigger, pacing cut writes after resumption by 30% in both pairs. Read-only GET p99 rose 9–13 µs. Pacing stays optional.

[At 16,000/s on the same VM](docs/read-interval.md#at-16000-operations-per-second), four more million-key runs passed 592 of 600 seconds and all four restarts. At 76%, pacing reduced resumed controller writes by 60.5% but more than doubled read-only GET p99. Each policy missed four seconds. The slowest GET was 1.31 ms on this RAM target.

On [a different VM at 16,000/s](docs/read-duty.md#one-million-keys-at-16000-operations-per-second), only 8 of 600 seconds passed. All four million-key restarts matched. Spacing cleanup during reads lowered read-only p99 in both pairs, but neither spaced run confirmed idle before writes resumed. Keep this option off. At 16,000 keys, [moving the load generator off an owner's guest core](docs/read-duty.md#through-repeated-log-turnover) lowered GET p99 in both high-rate pairs. The better placement still missed 94 of 120 seconds after the first log turnover.

[With pinned client workers](docs/live-payloads.md#one-million-keys), every one-second window passed at 16,000/s on another VM with a RAM-backed target. The trials covered 600 seconds with one million keys and 560 seconds with repeated 16,000-key turnover. Preparing values ahead lowered million-key GET p99 from 141–144 µs to 134–139 µs, but 331 GETs crossed 250 µs versus 157 inline. Inline remains the default.

[Four stopped images and four restores from interrupted traffic](docs/live-interruption.md#cross-runtime-spdk-recovery) passed full checks on both native and Seastar. An additional high-fill restore passed its value scan but failed the check for unexpected writes because cleanup started during recovery. Inspect stopped images before opening the server.

[Fourteen million-key trials](docs/validation.md#project-status) on one VM with RAM-backed NVMe/TCP passed all 1,320 one-second GET p99 windows at 3,000 requests/s. All 594,000 durable SETs succeeded. Fourteen process restarts verified one million key states each. At a [76% cleanup trigger](docs/cleanup-room.md#adding-idle-drain-at-76), page pacing with idle drain reduced controller writes by 37.8% in both pairs and lowered GET p99 to 119–132 µs. It still wrote 23.1 bytes per incoming SET byte. Remote SSD latency and NAND wear remain open.

[Ten earlier trials with one million keys each](docs/million-controls.md) on one VM with RAM-backed SPDK storage passed all ten million restart checks. Eight minutes and 500 of 600 seconds met 250 µs GET p99. Pacing reduced controller writes during traffic by about 94% but left more cleanup pending and worsened GET p99 in both pairs.

[Combining queued SET writes](docs/set-runs.md) saved 2,561 data submissions in two local runs. GET p99 improved in one pair and regressed in the other. In the earlier remote slowdown all four owners first stalled on individual SET writes. The option stays off by default.

[Reusing replies across storage owners](docs/remote-reply-slots.md) raised scheduled GET p99 in three of four matched pairs on separate VMs. The eight trials reached **270–279 µs cached and 679–697 µs uncached**. All 464,000 recovery checks passed. A [206.9 ms SET](docs/remote-reply-slots.md#checking-the-original-47-ms-tail) kept at least 108 later GETs waiting for 47 ms or more.

[Eight uncached SSD trials](docs/paired-ssd.md) measured 552–611 µs GET p99 with rotating commit metadata and 1.81–1.92 ms with two fixed pages. All eight missed the 250 µs target.

## Run locally

Use CMake 3.20+, a C++23 compiler and Python 3 for the network tests. The default build targets Linux and macOS. SPDK and Raft are optional.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure
mkdir -p build/demo
./build/towerd --file build/demo/db --port 6380 --durability durable
```

Try these commands from a second shell with redis-cli installed.

```sh
redis-cli -p 6380 SET profile:42 active EX 60
redis-cli -p 6380 GET profile:42
redis-cli -p 6380 INFO
```

See the [validation register](docs/validation.md) for all eight engineering phases and their remaining limits. The in-memory microbenchmark is available separately as `./build/tower_bench 1000000 1000000 128` (keys, operations and value bytes).

See the [engineering task list](TODO.md) and [lessons from Redpanda](docs/redpanda.md) for the Seastar, SPDK and networking experiments.

## Latest experiments

[On a second pair of cloud hosts](docs/delivery-cache.md), **seven of eight response-only probes exceeded 250 µs p99** without any database lookup. Cached GET p99 was 285–316 µs and uncached GET p99 was 643–2,818 µs. All eight cold restarts passed. The latency target still needs repeatable results across hosts.

[Four earlier remote SSD trials](docs/resident-reads.md) reached **224–241 µs scheduled GET p99** with all data in cache, active cleaning, native mutual TLS and durable writes. The four uncached trials reached 743–1,286 µs. All eight passed cold restart checks. Each minute scheduled 16,000 commands/s at 85% reads across 58,000 keys. The cache occupied 512 MiB for a 512 MiB test log. [Reducing it to 496 MiB](docs/resident-reads.md#when-the-cache-is-smaller-than-the-log) raised GET p99 to 365–369 µs on the same hosts. Three one-second windows in the cached runs missed 250 µs. The experimental layout remains test-only.

[Virtual NVMe on a separate server](docs/ssd-space.md#connection-count-results) reached **531–544 µs scheduled GET p99** with 60 mutual TLS connections and enough space to avoid cleaning for one minute. With cleaning active the same workload reached 1.27–1.37 ms. All eight connection trials recovered their final key states after forced restarts and controlled resets. [The earlier 47 ms result](docs/remote-ssd.md#what-caused-the-47-ms-tail) included long waits for prior replies. The trigger of its seven bursts remains unresolved. In [four subsequent traces](docs/maintenance-queue.md#ssd-comparison), the slowest 1% of GETs spent 70–72% of their time waiting for earlier SETs on the same connection.

The [paired request replay](docs/live-pair.md) now tracks a late GET back through earlier requests on the same connection and checks server timing for each one. Six local runs recovered every expected key state. All 96 one-second windows missed the latency goal. In [one burst](docs/live-pair.md#recording-target-polling-gaps), a single GET queued for 963 ms on the server while target polling gaps spanned 948 ms of the wait. [Replaying all six captures](docs/live-pair.md#how-much-can-shorter-queues-recover) with instantaneous replies still left five above 250 µs GET p99 from client dispatch delays.

In the [original 47.25 ms virtual SSD run](docs/ssd-waits.md), subtracting waits for earlier replies leaves GET p99 between **0.935 and 4.673 ms** with other times held fixed. The round trip alone took at least 250 µs on 92.5% of GETs. The client counters show how the queues amplified delays. The trigger for the seven bursts remains unresolved.

[Replaying the original routing counters](docs/ssd-routes.md) shows that at least 317 local and 4,080 forwarded GETs had already waited 30 ms before sending. In [16 local routing trials](docs/owner-sockets.md), sending directly to the key owner lowered p99 for mixed sizes at 3,000/s and raised it with 8 KiB values and active cleaning. All 760,000 restart checks passed. None of the 16 runs met the latency target.

In [16 isolated NVMe trials](docs/write-order.md), slow writes followed repeated use of two pages in either write position. Rotating the second write through 512 pages brought its p99 to 63–65 µs with both flushes intact. These are storage command times. In [eight remote database trials](docs/descriptor-rotation.md), the experimental layout cut scheduled GET p99 from 1.52–1.65 ms to 801–828 µs. All eight recovered after forced stops. With rotation, 96.22% of GETs still missed 250 µs. The [end-to-end GET analysis](docs/read-path-budget.md) points to read I/O and response delivery.

[Separate Linux VMs](docs/remote-tls.md) reached **236.3 and 239.4 µs scheduled GET p99** with 20 persistent native TLS connections at 16,000 commands/s. Both runs accepted every write. The 8 KiB class reached 250.4 and 254.2 µs. With 100 extra authenticated sessions per second, [a separate handshake CPU](docs/remote-tls.md#moving-handshakes-off-the-storage-owners) reached **231.4 and 236.0 µs** versus 643.1 and 632.8 µs inline. The 7,820-record test used RAM-backed SPDK NVMe/TCP.

[Asynchronous MGET](docs/async-mget.md) kept independent reads moving on native and Seastar during delayed storage reads. In [eight encrypted load runs with matched connection limits](docs/async-mget.md#matched-admission-and-stall-timing), all 230,400 writes succeeded and all 62,560 final key states matched after restart. Every run missed the GET latency target. Keep the option off by default.

[Paired value and expiry reads](docs/paired-reads.md) now use the same optional scheduler. All four untraced encrypted 85/15 trials missed the 250 µs GET p99 target. In [four traced repeats](docs/paired-reads.md#replaying-all-768000-foreground-requests), one passed overall and none passed every second. The default stays synchronous.

[Reading only the sectors needed for a batch](docs/array-sectors.md) cut the million-key recovery check from 3.66 GB to 1.60 GB with the same 877,451 device commands. Native and Seastar both passed forced restarts. Under encrypted load, all four short runs missed the 250 µs GET p99 target in at least one second.

[Reading past a blocked queue head](docs/independent-gets.md) let unrelated GETs finish during a stalled commit on native and Seastar. Four one-minute native TLS runs reached 62.0–81.5 µs GET p99 with zero refusals. Only 32 of 1,632,000 reads in the two enabled runs used this option. It remains off by default.

[Reading beyond a blocked request during an overwrite check](docs/probe-scan.md) let 945 additional GETs start early in two one-minute runs. Scheduled GET p99 improved in both pairs, but the number of GETs missing 250 µs rose in both. All 64,000 restart checks and eight additional process-loss tests passed. The option stays off by default.

[Parallel checks for grouped overwrites](docs/group-probes.md) reused 627 of 631 reads. GET p99 improved in one pair and regressed in another. An earlier incomplete run failed a client expiry check. The option remains off by default.

[Comparing native and Seastar across the Docker Desktop network](docs/desktop-path.md) verified 32,800 key states after reopening with the opposite runtime. One of eight trials met the latency goal. The [exact deadline counts](docs/deadlines.md) also show how a five-minute pass can include several consecutive seconds of late reads.

[One million mixed-size keys](docs/file-cycle.md) sustained 180,000 scheduled operations over one minute with 27,000 durable writes and no refusals. After killing TowerDB and its file-backed NVMe/TCP target, the checker verified 998,331 live values and 1,669 expiries. **GET p99 reached 32.93 ms** at 3,000 operations/s. All 60 seconds exceeded the 250 µs goal. The client, server and target shared one VM.

[Replaying all 100 billion IDs](docs/live-churn.md#checking-each-owner) puts the 72-hour minimum for writing one full log per owner at **3,429,800 commands/s** with 64 owners, 8 KiB values and the 85/15 mix. This is a scheduling calculation. The [live deadline test](docs/turnover.md) checks actual acknowledgments on a much smaller population. With [20, 40 and 60 connections](docs/turnover.md#splitting-the-live-workload-across-connections), all 4,800 restart checks passed and every run missed the write deadline on the shared VM.

[Timed updates on a completed capacity load](docs/live-churn.md) now use bounded client memory and verify every ID after restart. At one million full 8 KiB values, all 27,000 durable writes succeeded. After killing and restarting both the database and storage target, the checker verified 998,311 persistent records and 1,689 expected expiries. Scheduled GET p99 was 109.58 ms on four file-backed controllers. All 60 windows missed the goal.

[Conditional inserts](docs/live-capacity.md#measuring-conditional-inserts) loaded 16,384 full values 2.7–2.9× faster with 21.3% fewer controller bytes in two local comparisons. Use `--msetnx` with the checkpointed loader to group up to seven full-size values per owner. The default remains SET NX.

[Concurrent reads during recovery](docs/replay-depth.md) are available with `--replay-depth 2` through `8` on SPDK reactors. Native and Seastar each recovered 65,536 full-size records after the other runtime was killed during replay. The default remains one pending scan read per owner.

[Recovery at one million records](docs/live-capacity.md#million-record-recovery-comparison) took 17–19 seconds with bounded read-ahead and 72–78 seconds with the prior scan. The same four file-backed SPDK controllers served each run. All four restarts verified every value. Both paths read the same 12.288 GB. The new path issued 95.3% fewer read commands.

[One million live records](docs/live-capacity.md#one-million-full-values) passed verification after a resumable load on four file-backed SPDK controllers. The first restart recovered 98,318 records. The loader verified those values, added 901,682 records and checked all 8.192 GB of payload after the second restart. This covers 0.001% of the 100B target. The OS and physical storage stayed powered.

[Resumable loading](docs/live-capacity.md#resumable-initial-loads) checked an interrupted population on four file-backed SPDK controllers. The first restart recovered 6,169 keys with 4,096 recorded in the journal. The client verified existing bytes before filling the gaps. The second restart verified all 16,384 records. The [first million-key attempt](docs/live-capacity.md#incomplete-million-key-pilot) stopped after a socket timeout and is excluded from successful loads.

[Two connection saturation tests](docs/admission.md#saturating-the-pending-limit) filled all 32 pending slots in 24 bursts. The server closed 768 excess connections and accepted every scheduled write. GET p99 on established sockets was **103.4 and 101.6 µs**. Seven individual seconds missed the target. These bursts admitted fewer new sessions per minute than the sustained comparison.

[Moving native handshakes to a dedicated CPU](docs/admission.md#isolating-native-handshakes) improved full-run GET p99 in one of four pairs at 100 new sessions per second. In the [repeat](docs/admission.md#timing-the-repeat), late reads fell in the first pair and rose in the second. Both configurations missed the target. Inline handshakes remain the default.

[Comparing TLS placement during connection turnover](docs/admission.md#comparing-tls-placement) measured **475–806 µs GET p99** with native TLS and **6.41–6.73 ms** through a dedicated polling proxy at 100 new sessions per second. Eight one-minute runs, including persistent controls, accepted 7.68 million commands and verified the expected state after every restart. All missed the 250 µs goal on this shared VM.

[New TLS connections during reclamation](docs/admission.md) raised scheduled GET p99 to **1.25–1.72 ms** in two one-minute runs with 100 new sessions per second. The two persistent-connection controls reached **300–421 µs**. All 3.84 million commands succeeded. All four restarts recovered the expected state. The new shared limit on unauthenticated connections bounds concurrency while the cost of each handshake still falls on the accepting owner.

[Timing the storage target and moving the client reporter](docs/target-watch.md) produced **35.32 and 3.91 ms GET p99** in two more encrypted five-minute runs with 300,000 records. Both missed the goal and recovered every expected value or expiry. In the second run the busiest one-second boundary showed 27 outstanding requests. The order of verified replies proves at least 4,261 were outstanding during a shorter spike.

[Timing four storage owners and three client threads](docs/owner-watch.md) during a five-minute encrypted repeat with 300,000 records measured **267.8 µs GET p99** and **135.79 ms p99.9**. The run accepted all 4.8 million requests and verified every value or expiry after restart. Fourteen pauses overlapped on all seven threads. The largest share of the measured backlog followed exchanges without that kind of shared pause.

Use [`--nvme-poll-stats`](docs/nvme-poll.md) to separate time in submission, completion checks and the delay until the owner consumes a callback. In six controlled server stops one earlier poll took most of the command time. Pausing only the storage target produced no such majority in six trials.

[Direct mutual TLS](docs/native-tls.md) measured **114.9 µs GET p99** at 16,000 commands per second in a five-minute run. A separate polling proxy measured **226.3 µs**. Both completed all 4.8 million commands, including 720,000 durable writes, and recovered the same state. The native path exceeded the target in 19 individual seconds and a short run reached 27.95 ms GET p99. With [300,000 mixed-size records on four controllers](docs/native-tls.md#larger-working-set), all 4.8 million requests succeeded and GET p99 reached **632.8 µs**. Both containers shared one VM and the storage target used RAM. Separate-host and physical SSD measurements remain open.

[Replaying delayed commit writes](docs/descriptor-pulses.md) produced 60–66 ms scheduled GET p99 during the eight-second test window with writes delayed in bursts, versus 1.71 ms when spaced apart. Both tests requested the same delays. This demonstrates how a queue like the original can form. The original trigger remains unknown.

[Batching and pacing cleanup](docs/cleanup-pulses.md) brought GET p99 during the same injected delays from 60–61 ms to 17–20 ms. Across the two runs, GETs taking at least 47.186 ms in those windows fell from 4,995 to two. The 250 µs target remains open.

[Tracing the writer behind each delay](docs/publication-classes.md) exposed two queues in the stress test. SETs waited behind earlier commits on the server, then GETs waited behind previous replies on the same connection. Removing the first wait in replay left one of 5,316 GETs above 47.186 ms. The injected delays were more concentrated than in ten later SSD recordings.

[Replaying the recorded SSD spacing](docs/descriptor-timeline.md) produced 0.531–0.691 ms GET p99. All 1,523,200 GETs in the replay windows stayed below 47.186 ms. A later slowdown began after every connection had caught up. Its full-run p99 was 139.723 ms.

[Tracing both client workers and all four owners](docs/guest-period.md) reproduced a long local queue without injecting a storage delay. In one run all six threads and an independent clock went quiet together 31 times for at least 1 ms. The original cloud capture lacks those measurements.

[Matching 1,558,824 GETs to the storage target](docs/read-timing.md) separated target execution, completion polling and delivery in the Linux RAM fixture. Four trials centered on predicted delays reached 31–137 ms GET p99. All four offset by 30 seconds reached 559–575 µs. Every restart passed.

[Tracing SET waits through cleanup](docs/queue-clock.md) showed why fewer cleanup commits alone cannot explain the tail. With both batch sizes and both server builds, eight runs centered on guest slowdowns reached 69–231 ms GET p99. All eight offset by 30 seconds stayed at 611–937 µs.

[The original SSD capture](docs/socket-returns.md) shows that the client checked one blocked connection at least 60 times while a later GET waited. At least 28 checks occurred after 20 ms. The two-host test can now retain each request’s longest gap between checks.

[Extending socket polling](docs/arrival-clocks.md) from 250 µs to 10 ms improved round-trip p99 in all four pairs away from the periodic guest slowdown. Scheduled GET p99 rose in each pair. The longer setting used more server CPU and more than doubled the count already late at dispatch.

[Read progress during slow writes](docs/descriptor-progress.md) rules out a continuous controller-wide stop throughout the first delayed descriptor in 2,597 four-owner episodes. GETs completed while all four descriptors were outstanding in 2,545 episodes. The original 47 ms run did not record these callbacks.

[Tracing a delayed write across connections](docs/descriptor-impact.md) found a single descriptor overlapping queues on 12 of 20 sockets in two later virtual SSD runs. The diagnostic server now separates slow data and descriptor writes on native and Seastar.

[The final burst in the 47 ms SSD incident](docs/ssd-waves.md) included two distinct slowdowns. On eight connections GET latency and prior-reply wait both rose, fell and rose again by at least 20 ms per change, allowing 5% clock variation. The original trigger remains unknown.

[Sector-aligned GETs](docs/sector-gets.md) cut target read bytes by 24.8% with maximum-size records and 512-byte sectors. All ten matched pairs improved scheduled GET p99 on that setup. Even the fastest missed 250 µs. The option remains off by default.

[Sharing in-flight GETs](docs/shared-gets.md) saved 66–67% of GET transfers with one hot key and a simulated 120 µs read delay on four owners. Savings fell to about 0.1% for uniform traffic. Tail latency varied widely, so sharing stays off by default.

[Replaying 14 virtual SSD minutes](docs/lane-replay.md#which-wait-matters-more-on-the-virtual-ssd) separates GET queue time from SET queue and publication time. With both owner queues removed, 91.1% of uncached GETs still missed 250 µs. [Giving queued SETs one automatic cleanup turn](docs/yield-reclaim.md) raised scheduled GET p99 in three of four local minute pairs. All 320,000 recovery checks passed. The option remains off.

[Increasing the cleanup batch from four to seven extents](docs/wide-reclaim.md) reduced flushes per page retired by about 43%. Both pairs without tracing had higher GET p99. The default stays at four. The recovery tests checked 320,000 key states on file-backed NVMe/TCP.

[Experimental rotating descriptors for NVMe sets](docs/rotated-set.md) preserve both durability barriers. The new layout reserves 2 MiB per owner and supports offline migration and rollback via normal ring backups. Recovery tests covered 10,000 durable SETs and four process kills on file-backed NVMe/TCP. A [four-controller comparison](docs/set-layout.md) checked 512,000 key states across two restarts per trial. Both layouts recovered correctly on this fixture and missed the latency goal. The two-page layout remains the default.

[One server can now use multiple NVMe controllers](docs/nvme-set.md). With four RAM-backed NVMe/TCP controllers, the largest capacity trial admitted and recovered **261,224 live 8 KiB values**. Separate 85/15 trials exercised two controllers, killed the server and restored onto four replacement controllers. A slow run reached 104.86 ms GET p99. Physical SSD tests and the full 100B live population remain open.

[Two live capacity checks](docs/live-capacity.md) recovered all **65,133 acknowledged 8 KiB values** after server process loss. Each load filled one of four owners first, leaving 73 and 314 key positions unused on the others. The two ranges come from opposite ends of the 100B ID space. They were loaded separately on a RAM-backed SPDK target. The largest population was 32,687 records.

[An independent observer on a spare client CPU](docs/pulse.md) found that the worst second in each of ten minutes overlapped the same wall-clock interval. The ordinary proxy still had **60,388 late reads outside the affected windows**, enough to miss the p99 goal. Encrypted GET p99 was 394.8 µs with ordinary waits and 312.3 µs with polling. Both runs used the same Linux VM and a RAM-backed SPDK target.

[Two five-minute encrypted runs](docs/stream.md) at 16,000 commands/s missed the 250 µs target. GET p99 reached **374.34 ms with polling** and **646.1 µs with ordinary waits**. A backlog formed in the last minute of the polling run. All 9.6 million commands completed and 15,640 recovery checks passed. The [streaming client](docs/operations.md#versioned-72-hour-workload) kept peak resident memory near 67 MiB in each run on a single Linux VM.

[Polling on the proxy](docs/proxy.md) brought encrypted GET p99 to **121–126 µs** in two one-minute runs with one dedicated proxy CPU at 16,000 operations/s. All four polling runs across one and two workers met the p99 target and accepted all writes. GET p99.9 reached 19.4 ms. This was an isolated virtual network on one Linux VM. The [polling profile](docs/network.md#dedicated-proxy-cpu) is opt-in. In separate [six-second diagnostic runs](docs/proxy.md#timing-the-proxy-and-the-database), one polling pass reached 42.99 ms GET p99 when all 20 connections fell behind. Its repeat reached 193.5 µs. [PING and cached reads](docs/proxy.md#client-and-proxy-combinations) met the 250 µs target more often with a polling client and the ordinary waiting proxy.

The [polling client supports mutual TLS](docs/wire.md). At 16,000 operations/s with 85% reads, four native owners and rotating expiry, scheduled GET p99 across an internal container bridge measured **161–184 µs in six-second runs** and **251–282 µs in one-minute runs**. [Measuring gaps between client checks](docs/wire.md#how-often-the-client-checked-for-replies) gave 288–331 µs over a minute. All four longer encrypted runs missed the 250 µs target. All 1,299,600 writes across the 24 network trials succeeded, and all 187,680 key checks after process loss passed. These tests use one Linux VM and a RAM-backed target. See the [separate-host results](docs/network.md#two-host-spdk-comparison) for the cloud measurements.

[Deleting or expiring a quarter of the keys per turn](docs/ring-churn.md) eventually made every missing-key lookup scan all 5,120 index slots. The circular log now clears an unused slot once no lookup needs to pass through it. In the last turn, miss P99 fell to **294 slots**. Each slot still occupies 12 bytes. The [10-million-entry comparison](docs/ring-churn.md#ten-million-resident-entries) measures the additional bookkeeping on shorter runs.

The opt-in [circular log](docs/ring.md) accepted all **231,024 scheduled writes** across eight local SPDK runs with maximum-size records. The two-bank controls refused 115,672. Engine write amplification averaged 3.03× with the circular log. At 16,000 operations/s, GET P99 ranged from 447 µs to 23.9 ms. At 32,000/s the owner fell behind. The default format is unchanged.

[Protecting frequently read pages](docs/protect-cache.md) cut storage reads for GETs by 46–47% on a skewed, encrypted 85/15 workload with one sixth of the live data cached. All 576,768 SETs completed within their minutes. All four runs exceeded 250 µs scheduled GET p99, so the policy remains opt-in.

[Four follow-up minutes](docs/queue-onset.md) traced every request on the same versioned workload. In 613 of 680 queues that reached 47.186 ms, several smaller delays accumulated before the first crossing. All 32,768 final values matched after restart. The original virtual SSD incident lacks a complete trace.

[Matching both ends of 4.8 million commands](docs/versioned-pair.md) found that 99.68% of GETs reaching 47.186 ms in the two 16,000/s Linux client runs had already spent that long waiting for the previous reply. Removing owner queue time in replay cut 250 µs misses by 40.84%. All eight measured minutes missed the target. All 65,536 cold value checks passed.

[Letting independent GETs run during cleaning and writes](docs/versioned-queue.md) reduced GET queue waits of at least 250 µs by 95.12% across two traced pairs. Scheduled GET misses fell only 0.49% in those traces. Untraced p99 improved in one pair and worsened in the other. The option remains off.

[Giving SETs priority before cleanup](docs/versioned-priority.md) helped one untraced pair and hurt the other. Both policies passed three of four minutes. A [continuous 4.32 million command run](docs/versioned-stream.md) reached 274.9 µs GET p99 with zero refusals. Waiting for the prior reply on a connection put 21,139 reads over the deadline. All 8,192 keys matched on cold restart. Shorter single-owner trials recovered every key in both directions between native and Seastar. These trials used RAM-backed SPDK storage on a shared machine.

[Shifting the start time](docs/versioned-pulse.md) moved the largest GET delays to the predicted wall-clock intervals. In all five intervals both client workers paused at the same time as a clock-only observer. Other delays persisted. This narrows the explanation on the local VM. The original 47 ms cloud SSD result remains open.

A [four-owner write timing experiment](docs/commit-timing.md) matched 647,740 durable SETs to their publications. GET p99 was 61.1 ms with timing and 53.3 ms on the ordinary binaries. Removing prior reply waits left 286–287 µs. Both runs verified all 8,192 keys on cold restart. Separating submission, TCP delivery and target scheduling remains open.

[Larger NVMe/TCP capsules](docs/capsule-timing.md) carried 12 KiB data writes in the initial command and shortened mean data write time to the initiator callback by 22–26% on loopback. GET p99 still missed the target in all eight one-minute runs. The ordinary client results varied enough to leave the default unchanged.

[Optional prefix retirement](docs/trim-prefix.md) avoided all cleanup commits during paced, ordered overwrites on native and Seastar. In mixed 85/15 traffic it saved 2.5% of target reads and about 0.6% of bytes written through full cleanup. All four minutes missed 250 µs GET p99. The map would add 93.14 GiB to the 100 billion key plan.

[Maximum-size records at high fill](docs/fill.md) exposed **66,368 refused writes out of 231,024** at 84.4% live bank occupancy on a RAM-backed SPDK target. Three runs beat the 250 µs GET P99 threshold while refusing writes. Monitor `storage_refusals` and `rejected_commands`. The [`key_limit_refusals` subset](docs/route-capacity.md#expired-keys-and-replacement-writes) identifies full indexes, including slots still occupied by expired records. [Starting the next copy earlier](docs/step.md) improved admission at a cost in write amplification. [Skipping empty slots](docs/scan.md) tests the scan cost separately. The [100B sizing model](docs/performance.md#headroom-at-maximum-record-size) accounts for both banks.

[Doubling physical live fill](docs/ring-density.md) from 42.2% to 84.4% exposed multi-second queues. At 84.4%, raising the cleaning trigger to 94% reduced uniform GET P99 to 35–43 ms. Hot traffic still took 1.62–1.68 seconds to drain. The [engine-only density sweep](docs/ring.md#physical-occupancy) checks refusal and recovery separately.

[Asynchronous reclamation](docs/async-reclaim.md#cleaning-through-live-records) accepted all 115,512 scheduled writes in four recent runs at 84.4% physical live fill. The first implementation refused 278 hot writes. Letting the cleaner do extra work when it freed no pages kept the hot runs above the reserve. Hot GET P99 reached 27.5 and 262 ms, down from 1.47–1.67 s in the synchronous controls. Uniform results varied from 4.3 to 302 ms. The experiment stays off by default.

[Reclamation traces](docs/reclaim-traces.md) show that 76.9% of late GET queue time overlapped cleaning in four wall-clock runs. Relocation writes accounted for 51.7% of the overlap. Sampling owner CPU time at every phase increased late requests, so it remains optional.

[Time-based cleanup pacing](docs/cleaner-duty.md#two-host-results) lowered SET p99 in four pairs. The fraction of GETs missing 250 µs rose from 45.01% to 47.85% across the runs. Pacing stays off by default.

[Starting a queued SET check during a cleaner flush](docs/reclaim-probes.md#two-host-results) reduced scheduled GET p99 in three pairs. In the fourth, it rose from 33.7 to 253.8 ms. The feature stays off by default. A second cold scan checked both values and expiration status for all 464,000 key states.

[Pacing cleanup by page count](docs/reclaim-pacing.md) remains experimental. [Measuring writes until the server settled](docs/settled-cleaning.md) showed 46–47% lower controller write volume with pacing in two pairs at 16,000 keys and only 2.3% lower write volume in one pair at 200,000 keys. GET p99 reached 8.88 seconds with pacing and 17.92 seconds by default in the larger pair. Both recovered all expected records and expiries.

[Full checkpoints after cleanup](docs/quiet-pass.md) wrote 10.9 bytes per byte freed at 16,000 keys and 75.2 at 200,000 keys. All 16 cold verification scans passed, including restarts during a checkpoint. [Per-shard checkpoint requests](docs/server.md#checkpoint-commands) are off by default.

[Combining adjacent cleaner reads](docs/reclaim-reads.md) reduced target reads from 1,023 to 256 on both native and Seastar in an idle cleanup test. In a [million-key comparison](docs/reclaim-reads.md#one-million-full-values), both restarts passed but the client fell behind at 3,000 operations/s. Scheduled GET p99 reached 25.33 seconds combined and 14.73 seconds separate. The option remains off by default.

[Combining adjacent relocation writes](docs/coalesce.md) cut the number of SPDK data submissions for those extents by 70%. All 231,024 scheduled writes succeeded across eight untraced runs. Uniform GET P99 reached **773–833 µs** and hot GET P99 was **6.0–6.2 ms** in the combined runs. One hot control was faster, and hot write amplification rose. The option remains off by default.

[Read queues at 84.4% occupancy](docs/read-queue.md) overlapped with cleaning for 69–71% of the time late GETs spent waiting on their owner. Resuming queued reads during cleaning reduced scheduled GET P99 in all four untraced pairs, while P99.9 worsened in three. A further experiment let independent reads proceed while a commit held up cleaning. **All 40 runs accepted every write. The best scheduled GET P99 was 258.6 µs.** Both settings remain opt-in.

In separate [versioned pipeline tests](docs/queue-recovery.md), all 24 crashes recovered the expected values on the original namespace and restored files. Ending write groups earlier near the reserve reduced refusals from 192 to 10 across 344,064 overwrite attempts per setting. The tests covered one and four native owners and one Seastar shard on a RAM target.

[Four matched million-key trials](docs/cleaning.md#matched-trials) accepted all 720,000 requests and verified every final key state after process loss. Each missed the latency target before the first possible cleanup. In [four further runs without owner timing](docs/target-cores.md#without-owner-timing), four target cores reduced the total number of late GETs by 33.4% versus one core. On repeat, GET p99 reached 4.77 seconds on one core and 5.23 seconds on four.

[Splitting the same workload across more connections](docs/socket-count.md) reduced late reads by 10.1% across two million-key trials at 60 sockets compared with 20. The fastest GET p99 was 2.74 ms, and the same setting reached 1.70 seconds on repeat. All 172,800 scheduled writes across both population sizes succeeded.

In [1003 local SPDK trials](docs/validation.md#recent-latency-and-capacity-checks), 129 met the 250 µs GET p99 target with every write accepted. Those passes include five of [twelve one-minute runs](docs/progress.md) at 16,000 requests/s. Four native owners passed all four runs at **177–247 µs GET p99** with no refusals. GET p99.9 reached 35.7–91.1 ms. Seastar reached 167 µs without cleaning, then 10.75 ms in the repeat. The one-minute progress comparisons used loopback and RAM-backed NVMe/TCP.

[Starting cleanup earlier for a hot shard](docs/prefix.md) eliminated four refused writes per 320-write burst on both native and Seastar reactors. The two scaled 85/15 hot-key runs reached 537 and 547 µs GET p99. All eight timed runs missed 250 µs. [Mixed-size bursts](docs/prefix.md#mixed-record-sizes) avoided refusals with extent counting at both 90% and 93%. The option remains experimental.

[Scheduled independent reads](docs/independent.md) used 17 GET connections and three dedicated writers on one owner with mixed record sizes. At 16,000 operations/s, 22 of 24 runs met the 250 µs GET p99 target and accepted all writes. The scaled 93% setting averaged 26.5% fewer engine pages written than 90%. GET p99.9 reached 23.63 ms in one run.

[Opt-in packing during cleaning](docs/packing.md) lowered average engine page writes by 56.9% in a separate eight-run comparison at 93%. All 1,536,000 scheduled requests succeeded. SET p99 improved in all four pairs. GET p99 was higher in three pairs. This measures the engine on a RAM target. Physical drive wear remains unmeasured. In [separate mixed-size file tests](docs/packing.md#overwrites-and-expiry-across-the-whole-population), packing accepted every write through 97% initial fill and refused five at 99%.

[Four owners reading and updating the same population](docs/cycle.md) passed both thresholds in five of 24 runs. Packing avoided refusals in all 12 packed runs. All 177,280 key checks passed after process loss. In the [alternating comparison](docs/cycle.md#alternating-revisions), extending asynchronous verification and cleaning to expiring writes reduced refusals but worsened scheduled GET p99 in all four pairs. The extensions default off.

[Tracing the first request in each socket backlog](docs/backlog.md) exposed long waits for extra cleaning on the fullest owner. Packing live records eliminated refusals in all six packed trials at 98.8–99.2% estimated initial fill. Five met the latency goal. One recorded 818 µs GET p99. [New INFO counters](docs/backlog.md#counters-without-tracing) measure the cleaning intervals without enabling request traces. A separate [99% fill replay](docs/packing.md#replaying-the-five-refusals) reproduced five refused writes with synchronous cleaning. Both runs with asynchronous cleaning and packing accepted all five.

[Reusing empty socket buffers](docs/allocator.md) cut the volume of memory freed on another thread by about 79% in instrumented runs. One of 32 timing trials met the GET p99 goal with no refused writes. With [retained poll storage](docs/allocator.md#mixed-traffic-after-the-poll-change), all 1,536,000 requests succeeded but all eight runs exceeded 250 µs. The default allocator and reply policy remain unchanged.

Among the first 404 trials, all 49 passes used four owners. Eight passed at [low occupancy](docs/wide.md) and 41 passed at [84.4% live occupancy](docs/write-delays.md). At 32,000 requests/s, [two polling client workers](docs/client-pacing.md) passed eight of eight short untraced comparisons. All eight one-minute runs at 32,000/s missed the latency goal despite accepting every operation. [Independent CPU measurements](docs/client-pacing.md#guest-cpu-observations) show recurring gaps in the guest. At 84.4% physical occupancy the initial four-owner circular log trials accepted every scheduled write with 406–480 µs GET P99. [Follow-up runs](docs/wide.md#group-size-under-storage-pressure) showed longer delays and [write-only bursts](docs/wide.md#versioned-crash-and-restore) exposed refusals. Seven other runs reached the latency target while refusing writes. [Paired request traces](docs/refusals.md) show when the bank filled. [Asynchronous destination writes](docs/appends.md) improved six of eight latency comparisons but still refused 30.5% of writes at high fill. The default remains synchronous.

In the [four-owner CPU sharing trials](docs/contention.md), the isolated controls measured **257–259 µs GET P99** at 32,000 scheduled operations/s. Adding busy workers to the target, first owner and client CPUs pushed P99 to 29–31 seconds. All twelve runs verified every reply and shut down cleanly. The earlier failed request remains unexplained.

[Per-owner timing](docs/work.md) identified blocking key checks during SET. [Asynchronous overwrite verification](docs/probes.md) let unrelated GETs run during those checks, but lowered GET P99 in just three of eight untraced comparisons. It remains optional. Both the native and Seastar runtimes recovered disconnected writes on the delayed SPDK fixture.

[Two-host controls](docs/network.md#ping-and-cached-get-controls) measured **345–348 µs PING P99** and **373 µs cached 8 KiB GET P99** over private TCP with mutual TLS. All 216,000 responses verified with zero storage reads. The authenticated route alone needs improvement to reach the 250 µs target.

[Seastar versus the native SPDK reactor](docs/runtime.md) verified 1,232,000 responses across 24 local passes. Seastar improved uniform and hot GET P99 but had mixed results in the controls. Both exceeded 250 µs. The optional target leaves the native server unchanged.

[Two-host replay](docs/network.md#two-host-replay-with-paired-traces) verified 352,000 responses. At 4,500 ops/s, untraced uniform GET P99 was **735–804 µs** and hot GET P99 was **567–586 µs**. All four high-rate traces showed a queued SET with a slow descriptor write at the start of the largest short backlog. The previous multi-second stall did not recur.

[High-fill endurance](docs/operations.md#high-fill-endurance-and-bank-reuse) measured 4.76× engine write amplification at 50% initial fill and 12.00× at 80% with maximum-size records. Twenty cold reopens verified all key states. [Offline NVMe snapshots](docs/operations.md#measuring-controller-and-media-writes) can compare host and media writes on drives that expose both counters. [Checkpoint fault tests](docs/operations.md#checkpoint-interruption-and-extent-reuse) cover 1,224 simulated interruptions and 144 successful completions across bank switches, repeated requests and reuse.

[Multicore file reactors](docs/server.md#multicore-file-reactors) now serve Redis connections and execute storage commands on pinned Linux cores. The tests cover cross-core pipelines, 800 contended increments, process loss, 1,200 Redis differential commands and mutual TLS. The native [multicore SPDK experiment](docs/owners.md) also supports one fixed region per owner on a single namespace. Two and four owners recovered acknowledged changes after process kills on RAM-backed NVMe/TCP. The 250 µs GET P99 target remains unproven.

[Paired request traces](docs/stalls.md) follow individual GETs and SETs from scheduled arrival through both durability barriers and socket output. The 312,000-operation local comparison found delays before send, during publication and in the server queue. Changing the client's wake time produced inconsistent results.

[Two-host SPDK trials](docs/network.md#two-host-spdk-comparison) measured **561 and 653 µs GET P99** with a hot set, mutual TLS and durable writes at 4,500 requests/s. Uniform access produced 1.78 ms on one pass and a 4.09 s P99 on the other as requests backed up. The 250 µs goal remains open. [Replay tests and a TLA+ model](docs/redpanda.md#r2-and-towerdb) now check ordering, recovery and buffer reuse before further scheduling changes.

[Linux ARM64 checksum selection](docs/get.md#linux-arm64-checksum-selection) reduced the mean 8 KiB CRC32C time from about 15 µs to 0.74 µs in a Docker VM. Server CPU fell in all four paired comparisons. With hardware CRC enabled, scheduled GET P99 was 318–385 µs for uniform traffic and 234–507 µs for a hot set at 4,500 requests/s. The hot-set control had lower P99 on both passes. The 250 µs target remains open.

[Borrowing GET pages](docs/get.md) reduced ordinary heap allocations from three to zero per warmed lookup in an isolated benchmark with short keys. The 8 KiB dispatch and encoding P99 fell from 2.46–2.54 µs to 1.67–1.79 µs. The [network trials](docs/get.md#client-measurements) showed no repeatable client P99 improvement. The latency client now reports how many replies arrived within the schedule and how long the rest took to drain.

[Asynchronous SPDK data writes](docs/performance.md#asynchronous-data-writes-and-reactor-stalls) let unrelated GETs finish during the initial write. The [delayed device test](docs/operations.md#asynchronous-data-writes) confirmed reply ordering and recovery. Three local NVMe/TCP comparisons showed inconsistent P99 effects, so `--async-writes` stays off by default. The [paired client timings](docs/performance.md#where-late-gets-spent-time) show how dispatch and round-trip time combine on individual late GETs.

[Queued SPDK commands](docs/operations.md#queued-commands-and-socket-progress) let independent reads pass a waiting writer and dependent reads on other sockets. With an artificial 500 ms completion delay per write, two unrelated reads arrived after **500 ms** instead of **2,001 ms** in an eight-client ordering test. The [bounded queue](docs/server.md#overlapping-durable-spdk-commits) is part of the opt-in reactor with durable read overlap. The [local NVMe/TCP comparison](docs/performance.md#local-nvmetcp-run-with-queued-commands) verified 352,000 timed responses and saw mixed P99 results. The virtual PCIe measurements below predate this change.

[GETs during durable SPDK commits](docs/performance.md#durable-spdk-publication-comparison) measured **290 and 314 µs client GET P99** with read overlap enabled, compared with **1,249 and 2,216 µs** with it disabled. Both passes used a 64 MiB cache, 4,500 scheduled requests/sec, 8 KiB values and 85/15 traffic on one virtual NVMe device. Hot GETs reached 227 and 240 µs. Without a cache, overlap increased GET P99 by 39% and 11% at the same rate. Overall GET P99 missed the 250 µs target. [Read overlap](docs/server.md#overlapping-durable-spdk-commits) stays opt-in. The [capacity model](docs/performance.md#capacity-with-one-durable-set-per-commit) accounts for page padding and the two storage banks at 100 billion keys.

[Hot and cold GETs on virtual PCIe NVMe](docs/performance.md#virtual-pcie-cache-comparison) measured **278–288 µs overall GET P99** with a 64 MiB page cache at 4,500 scheduled requests/sec. That was 47–48% lower than uncached in the same experiment. Hot GETs reached 201–235 µs and cold GETs reached 424–458 µs. The synthetic workload directed 90% of operations to 128 of 4,096 keys with an 85/15 mix, 8 KiB values and durable writes. SET P99 varied across passes. [The reactor](docs/server.md#single-shard-reactor) now supports caching at all read depths. A [longer NVMe/TCP test](docs/nvme.md#nvmetcp-keep-alives) also exposed a controller timeout that is now covered by idle and sustained tests.

[Concurrent SPDK reads](docs/performance.md#single-shard-spdk-reactor-comparison) measured **593–806 µs client GET P99** at 4,500 scheduled operations/sec across two VMs, with one virtual NVMe shard, 8 KiB values and durable writes. At 1,000 requests/sec, GET P99 was **303–395 µs**. These short loopback tests used the opt-in [single-shard reactor](docs/server.md#single-shard-reactor) with eight read slots and no extra socket polling. After the worker stalled in one control run, an [independent repeat](docs/performance.md#independent-repeat) measured 60–62% lower GET P99 for the reactor at the higher rate. [Crash and recovery checks](docs/operations.md#single-shard-reactor-recovery) cover concurrent reads and writes to the same key.

[SPDK on a virtual PCIe NVMe controller](docs/nvme.md#google-cloud-virtual-pcie-results) measured **229 and 232 µs engine GET P99** for 8 KiB values. Linux O_DIRECT measured 251 and 254 µs against the same raw namespace. With concurrent durable writes and four TCP loopback clients, SPDK measured **399–412 µs client GET P99** at 1,000 scheduled operations/sec. The end-to-end target remains 250 µs. This Google Cloud test verified guest kernel bypass on a Local SSD. Physical power-loss behavior remains untested.

[Sixteen uncached trials](docs/performance.md#uncached-get-latency-breakdown) traced the GET path on a Google Cloud Local SSD. Backend reads alone took at least 250 µs on **7.1% of profiled 8 KiB GETs**. With profiling off, a 5 ms polling window used about 14–15 times as much server CPU and improved GET P99 in only one of two passes. Both [GET profiling and polling](docs/server.md#get-timing-and-polling) default to off. [Raw measurements](docs/results/gce-profile.txt)

[Uncached durable file trials](docs/performance.md#uncached-durable-reads-and-writes) measured **408–420 µs GET P99 and 768–791 µs SET P99** at 3,000 scheduled operations/sec with 8 KiB values. Both `--prefill` and `--overlap-reads` were enabled. These short Linux O_DIRECT tests used a Google Cloud Local SSD, four loopback clients and a 4,096-key population. The 250 µs uncached GET target remains open. Both options are off by default. See the [startup and scheduling tradeoffs](docs/server.md#options-and-semantics).

[Hardware CRC32C and optional page cache](docs/performance.md#hardware-checksums-and-the-page-cache) produced durable GET P99s of 176 and 193 µs with a fully warm 24 MiB cache per shard. With caching disabled the same build measured 409 and 431 µs. The trials used 4,096 keys, 8 KiB values and 1,000 scheduled operations/sec on loopback. Durable SET P99 remained around 3 ms. See [TTL sweep and endurance results](docs/operations.md#cache-and-expiration-regression-tests) for separate checks on idle reads and recovery.

[8 KiB direct I/O trials](docs/performance.md#direct-io-with-8-kib-values) on a Google Cloud Local SSD produced durable GET P99s of 414 and 411 µs at 1,000 scheduled operations/sec. Both exceed the 250 µs target. The server read zero pages in the two-second idle windows with no TTLs. The same VM recovered 768 acknowledged mutations across three process kills.

[Three million loopback requests](docs/performance.md#background-periodic-publication) at 5,000 ops/sec produced a 143 µs GET P99 over ten minutes in periodic mode. The test used 1,000 hot keys and included 32 checkpoints. Durable mode measured 3.13 ms GET P99 in a separate short run. Periodic replies can precede persistence. See the [flush interval comparison](docs/performance.md#small-writes-and-flush-intervals) for the corresponding wear tradeoff.

[Serving GETs while expiry reads are pending](docs/async-expiry.md) reduced an unrelated GET miss from 384–391 ms to 120–168 µs on a RAM target with an artificial 50 ms delay per read. Both runtimes completed the miss and a cold GET during the expiry read phase. The 85/15 trials still showed large stalls, including a 2.22-second GET P99 on one native owner. The option remains experimental.

[Expiry at a full index](docs/expiry.md) with 16,384 maximum-size records took 840–1,314 ms to release the last of 360 expired slots under load on four owners. With `--ring --expiry-budget 8`, release took 45–63 ms. Engine page writes rose 1.4–2.1%. In [separate runs scheduling replacement writes at 100 ms](docs/expiry.md#replacement-writes-scheduled-at-100-ms), the default sweep refused 2,017 of 2,160 first attempts on four owners. Each opt-in budget accepted all 2,160. GET P99.9 still reached 24.7 ms in one run. The deadline index remains optional.

An earlier [100-billion-entry index test](docs/experiments.md#concurrent-100-billion-entry-index-check) used **1.50 TB** across two VMs. Both workers held their full ranges simultaneously for 530 seconds and verified every ID. This is index-only evidence. A [routing scan of the same 100 billion IDs](docs/route-capacity.md) found that equal key limits based on the mean would leave 83,032 keys without space on four owners. The [capacity loader](docs/live-capacity.md#checking-a-planned-population-against-the-live-server) can now reject that limit before sending any writes. A separate [full-size expiry test](docs/expiry.md#full-size-deadline-arrays) checked every deadline region in the four- and 64-owner layouts using 3.97 GB of arrays per run. Full payloads and peak restart memory on one node remain untested at this scale.

[One billion resident index keys](docs/experiments.md#fully-resident-linux-run) used 15 GB of slots on Linux. Uniform P99 was 650 ns for linear probing. This measures the index alone. [Raw CSV](docs/results/resident-1b.csv)

[Compare the two index layouts and reproduce the fault tests](docs/experiments.md). The partitioned benchmark processed one billion distinct keys per layout with up to 62.5 million resident at once. [Raw CSV](docs/results/partitioned-1b.csv)

[Cloud client latency](docs/performance.md#initial-client-measurements) is measured separately from index latency. [Offline operations](docs/operations.md) describes the 10M-operation reclamation test.

## Project guide

- [Start the server](docs/server.md) covers the supported Redis subset and durability settings.
- [Persistent storage](docs/storage.md) covers the commit protocol, file format and optional NVMe backend.
- [Replicated service](docs/cluster.md) covers three Linux voters, elections, snapshot transfer and network isolation tests.
- [Verification and recovery](docs/operations.md) covers [concurrent group checks after interruption](docs/operations.md#concurrent-group-witness), offline verification, [multi-shard backup and restore](docs/operations.md#offline-shard-set-backup-and-restore), [offline SPDK export to files](docs/operations.md#offline-spdk-export), [restore to replacement NVMe](docs/replacement.md), fuzzing and upgrade drills.
- [Prototype and recovery model](docs/prototype.md) covers the API, binary layout, invariants, tests and a reproducible measurement.
- [Architecture](docs/architecture.md) covers NVMe bypass, partitions, indexing alternatives, durability, expiry, scheduling and recovery.
- [Capacity and performance](docs/performance.md) sizes 100 billion records and defines the benchmark against Aerospike.
- [Protocol and roadmap](docs/roadmap.md) describes the Redis subset, deployment, cluster scope, engineering estimates and open decisions.
- [Contributing](CONTRIBUTING.md) explains how to test changes.

## Target workload

| Property | Design input or proposed objective |
|---|---|
| Population | 100 billion live keys, single node first |
| Operations | 85% reads, 15% writes |
| Binary keys and values | 0–256 bytes and 0–8 KiB |
| Priority | Minimum client-observed P99 at sustained load |
| Durability | Configurable acknowledgement boundary |
| Proposed index budget | ≤16 bytes per live key including slack |
| Proposed client GET P99 | <250 µs on a local datacenter network |

These are goals. See the experiment and storage guides for measured results and their limits.

## License

Wilfried Schobeiri licenses TowerDB under the [Business Source License 1.1](LICENSE) (SPDX `BUSL-1.1`). You can use TowerDB in production, including as the database behind your application. The additional grant excludes offering TowerDB or a modified version as a managed database service to third parties.

Each version becomes available under the [Apache License 2.0](LICENSES/Apache-2.0.txt) four years after its first public distribution under BUSL-1.1. Until then, that version is source-available. The [full license](LICENSE) governs. Earlier versions distributed under Apache 2.0 retain their original terms. Third-party dependencies retain their own licenses.
