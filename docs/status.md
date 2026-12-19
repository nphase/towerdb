# TowerDB project update

**Single-node alpha, December 2026.** TowerDB serves Redis clients on a private network. Use a separate copy of the data for evaluation. In the [first remote PCIe test](remote-ssd.md#failed-recovery-on-direct-reattachment), recovery failed after process loss. Three of four shards contained misplaced commit metadata. With the guard and an operator reset, [all 57 subsequent restarts](remote-ssd.md#recovery-coverage) passed. With [512 MiB of cache for a 512 MiB test log](resident-reads.md), four remote minutes met the aggregate GET latency goal. No uncached virtual SSD minute has passed. Three things still determine whether it can serve the intended adtech workload in production.

- **Latency.** Keep client GET p99 below 250 µs from scheduled arrival to verified reply, with the 85% read and 15% write mix and every write accepted. Count time spent waiting behind earlier requests. Test this repeatedly from another host.
- **Capacity.** Load 100 billion live records on one host. Include expiry, churn, space for cleaning, a restart and an independent check of the values.
- **Durability.** Verify acknowledged writes across physical power cuts, measure SSD wear through a 72-hour run and restore onto independent hardware.

## What the results mean

| Question | Strongest evidence | Decision |
|---|---|---|
| Can a remote bidder depend on 250 µs GET p99? | [Two remote native TLS trials](remote-tls.md) reached 236.3 and 239.4 µs. With 100 new sessions/s, a handshake worker held p99 at 231.4 and 236.0 µs. Both comparisons used a RAM target. The [initial virtual PCIe trial](remote-ssd.md#what-caused-the-47-ms-tail) reached 47.25 ms. With cleaning active and [a fully resident test log](resident-reads.md), four minutes reached 224–241 µs. The uncached controls reached 743–1,286 µs. | Keep native C++ reactors, SPDK, Linux TCP and persistent connections. Validate on a larger working set and physical storage. |
| Can it hold 100 billion records? | The [index test](experiments.md#concurrent-100-billion-entry-index-check) split the entries across two hosts. The [full-record test](live-churn.md) checked one million 8 KiB values on one host. | Size the index, expiry and log for the actual record distribution. The verified live population is 0.001% of the target. |
| Can it recover acknowledged writes? | The [fault model](reclaim-reads.md#validation) covered 8,025 simulated interruptions. On virtual PCIe, [resetting between process loss and SPDK reattachment](remote-ssd.md) preserved the expected state in 3,306,000 checks across 57 forced restarts, including 20 on an experimental layout. Direct reattachment corrupted data before the guard was added. | Use the [independent ledger](operations.md#independent-acknowledgment-ledger) for physical power cuts before trusting the durability guarantee. |
| Is Seastar the next production runtime? | [One of eight shared-machine trials](desktop-path.md) met the latency goal. Both runtimes reopened the other runtime's data. | Keep Seastar available for single-shard comparisons. Repeat on dedicated hardware before moving the multicore server. |

**Remote GET costs.** In [two paired virtual SSD traces](read-path-budget.md), subtracting client dispatch, the owner queue and cross-core handoffs from each read left p99 at 408–410 µs. The data stage averaged 133 µs across GETs. In a [matched read and response test](resident-reads.md#why-the-resident-path-is-faster), caching all data eliminated read I/O and lowered owner queue p99 from 280–292 µs to under 1 µs. Even a response of the same size without a lookup took 225–249 µs at p99. The [connection replay](lane-replay.md) separates earlier SET delays from current GET costs. The [longest round trip in each of 840 seconds](stall-chains.md#where-round-trips-stalled) shows a further delay outside the measured server interval. With everything cached, 15 of 23 millisecond peaks spent most of their time before server admission and seven after send completion, allowing for 5% clock-rate error.

**The original 47 ms p99.** [The failed SSD capture](ssd-staging.md) preserved expiration timestamps for all 300 timed writes during the last burst window. Four writes had already missed their schedules by at least 47 ms before submitting their own data writes. All four owners made progress while one of these writes was delayed. This rules out a continuous 47 ms server-wide freeze between the observed markers, assuming no clock steps and up to 5% clock-rate variation.

At 57.752 seconds, [at least 157 scheduled GETs](ssd-staging.md#how-many-connections-were-behind-at-the-same-instant) had waited 250 µs for earlier writes on eight connections across both client threads. The conditional reconstruction using record order raises that count to 498 on all 20 connections about 63 µs later.

**Where waiting accumulated.** In [four local endpoint recordings](socket-endpoints.md), 11,625 of 11,749 GETs reaching the original 47.186 ms threshold spent at least 80% of their time waiting for earlier replies. In the slowest minute, transfers between cores and time in the owner queue accounted for 50.3% of the slowest reads' wait. Eight local process restarts verified 464,000 key states across repeated runs. This fixture uses file-backed NVMe/TCP and a shared kernel. The [four follow-up restarts](worker-gaps.md) also passed. In one of those minutes GET p99 reached 43.84 ms even with all reads served without storage submissions. The client and server slowed down together. The trigger of the seven remote bursts remains open.

In [four further local minutes](host-progress.md), a probe on the physical host recorded progress during 14 intervals where both client threads and all four owners slowed together with no server milestone or echo timestamp from a separate Linux CPU. The conclusion assumes no clock steps and up to 5% rate variation. These local delays do not establish what started the original remote incident.

**Cache placement.** With [log-order placement](ring-cache.md) and 496 MiB for a 512 MiB log, two local minutes eliminated every storage read after startup. Both had worse scheduled GET p99 than the physical-order controls. The setting is optional. Native and Seastar each recovered the other's file after process loss and log wrap.

**Full-value latency.** At 200,000 keys, [tracing the first reply in each queue](live-stalls.md) showed fewer queues with cleaning paced by page growth. The queues that formed were more costly. Scheduled GET p99 reached **98.17 ms with pacing and 8.86 ms by default**. In the paced run, 93% of cumulative time waiting for preceding replies occurred after the first reply in the queue. Both trials missed 250 µs in all 60 seconds. The [full trace](live-stages.md) puts 54% of cumulative waiting for earlier replies in the owner queue. The [maintenance experiment](independent-gets.md#reading-during-maintenance) advanced 7,475 GETs across two minutes. Its latency advantage reversed in the repeat.

**Storage cost.** After [waiting for cleanup to finish](settled-cleaning.md), pacing reduced controller writes by 46–47% in two pairs that updated all 16,000 keys. The 200,000-key pair changed only 13.5% of the population and saved 2.3%. GET p99 reached **8.88 seconds with pacing and 17.92 seconds by default** in that pair. Both recovered every value and expected expiry. Keep pacing optional.

In the [earlier comparison](reclaim-pacing.md#one-minute-at-200000-keys), pacing reduced GET p99 to 5.04 and 8.90 ms at 200,000 keys. The later runs failed to reproduce those times. The server previously stopped soon after the client exited. The newer test observes the work that continues after traffic, then restarts the server and checks the full population.

The [million-key file-backed comparison](reclaim-reads.md#one-million-full-values) completed every operation, but the client queue grew through much of the minute in both runs. The [matched MGET tests](async-mget.md#matched-admission-and-stall-timing) show how a single delayed reply can stall later arrivals on its connection. That is why the client measures from scheduled arrival and keeps requests that finish after the measurement window.

## What works today

The [Redis interface](server.md#supported-subset) handles binary keys through 256 bytes and values through 8 KiB. It includes GET, SET, conditional writes including [MSETNX](server.md#atomic-conditional-inserts), expiry, counters and pipelining. Multi-key operations require the same storage owner. Collections, transactions, scripting and Redis Cluster are outside the current subset. [Native TLS](native-tls.md) and [HAProxy](network.md) both support mutual TLS and Redis AUTH. The default listener is local.

A [four-controller interruption test](operations.md#four-controller-interruption-results) checked 672 key states after concurrent conditional inserts, overwrites and deletes. Each run lost two replies at the ledger. The checker required whole groups to survive together. Both processes were killed while the machine stayed powered.

The [durability setting](server.md) selects when clients get a reply. Durable mode waits for both storage barriers. Periodic and buffered modes allow acknowledged writes to be lost. The experimental circular log currently requires durable mode.

The [Business Source License 1.1](../LICENSE) allows production use except offering TowerDB as a managed database service to others. Each version changes to Apache 2.0 after four years.

## Where the eight phases stand

The [initial model](experiments.md#device-fault-model) supplies deterministic fault injection for the eight engineering phases. The [validation register](validation.md#evidence-by-milestone) links the tests and measurements behind each row.

| Phase | Working today | Evidence still needed |
|---|---|---|
| M1 · Index | Billion-key benchmarks and a two-host test of 100 billion index entries. All 100 billion IDs routed. [One million live values verified](live-capacity.md#one-million-full-values). [The loader can check live limits](live-capacity.md#checking-a-planned-population-against-the-live-server). [Timed updates and restart on the same capacity fixture](live-churn.md). | Full live payloads on one host with measured memory use and recovery. |
| M2 · NVMe | SPDK reads and writes, DMA buffers, NVMe/TCP and virtual PCIe comparison with direct I/O. | Physical PCIe drives under sustained traffic. |
| M3 · Network | Pinned owners, multiple controllers, RESP, Redis comparisons, AUTH, mutual TLS and [remote multicore tests](remote-tls.md) with connection turnover. | Repeat with physical storage and sustained turnover. |
| M4 · Space and expiry | TTL, asynchronous expiry and reclamation, circular log, packing, high-fill tests, [cleanup pacing](reclaim-pacing.md), [combined cleaner reads](reclaim-reads.md) and [offline drive counters](operations.md#measuring-controller-and-media-writes). | Sustainable write admission and physical NAND wear at steady state. |
| M5 · Recovery | Group commit, checkpoints, [780 simulated cuts during log reuse](reclaim-pacing.md#idle-progress-and-recovery), [lost batch replies](live-capacity.md#conditional-batches), [read-only NVMe replay](operations.md#inspecting-a-stopped-nvme-database) and full-value checks after process loss. | The [controlled PCIe restart schedule](remote-ssd.md#recovery-coverage) passed. Test physical power interruption under acknowledged writes. |
| M6 · Latency | Bounded scheduling, [owner diagnostics](owner-watch.md) and [sub-250 µs remote runs](remote-tls.md) on a small RAM target and [four passing minutes](resident-reads.md) on a fully cached experimental SSD log. | Sustain remote p99 under 250 µs with all writes accepted at realistic occupancy. |
| M7 · Operations | Fuzzing, upgrade checks, backup and restore, interruption tests, cross-kernel recovery in CI and [eight virtual PCIe backups restored to another VM](remote-ssd.md#cold-restore-on-a-separate-kernel). | Long soak, physical replacement drill and security review. |
| M8 · Clustering | [Fixed three-voter Raft prototype](cluster.md) with leader loss and rejoin tests. | Independent replication groups, safe rebalancing and secure membership changes. Each voter currently holds every record. |

One [earlier four-owner test](appends.md#recovery-under-load) reported a failed request and exceeded the 12-second shutdown limit while another fixture shared its CPUs. Isolated runs and [controlled shutdown tests](contention.md#shutdown-during-a-write) completed. The original cause remains open.

## How to read the latency results

The five-minute [native TLS measurements](native-tls.md) used 20 persistent connections and 16,000 commands per second. The client and server shared one Linux VM and the NVMe/TCP targets used RAM. Each schedule covered 4.08 million GETs and 720,000 durable SETs.

| Environment | Working set | Scheduled GET p99 |
|---|---|---:|
| Native TLS, one controller | 7,820 mixed-width records | 114.9 µs |
| Polling TLS proxy, one controller | 7,820 mixed-width records | 226.3 µs |
| Native TLS, four controllers | 300,000 mixed-width records | 632.8 µs |
| [Instrumented repeat](owner-watch.md), four controllers | 300,000 mixed-width records | 267.8 µs |
| [Target timing, shared reporter](target-watch.md#shared-reporter) | 300,000 mixed-width records | 35.32 ms |
| [Target timing, dedicated reporter](target-watch.md#dedicated-reporter) | 300,000 mixed-width records | 3.91 ms |
| [Separate VMs with native TLS](remote-tls.md), 16,000 commands/s, one minute | 7,820 mixed-width records | 236.3 and 239.4 µs |
| [Same test plus 100 new sessions/s](remote-tls.md) | 7,820 mixed-width records | 638.0 and 658.4 µs |
| [Separate handshake CPU with 100 new sessions/s](remote-tls.md#moving-handshakes-off-the-storage-owners) | 7,820 mixed-width records | 231.4 and 236.0 µs |
| [Virtual PCIe and native TLS](remote-ssd.md), 16,000 commands/s, recovery failed | 58,000 mixed-width records | 47.25 ms |
| [Virtual PCIe with controlled resets](remote-ssd.md#guarded-restarts-on-eight-regions), 16,000 commands/s | 58,000 mixed-width records | 2.02–7.91 ms |
| [Virtual PCIe with cleaning and expiry measured](maintenance-queue.md#ssd-comparison), 20 connections, 16,000 commands/s | 58,000 mixed-width records | 1.77–1.84 ms across eight minutes |
| [Descriptor rotation with 20 connections](descriptor-rotation.md), 16,000 commands/s | 58,000 mixed-width records, with cleaning | 1.52–1.65 ms on two pages, 801–828 µs on 512 pages |
| [512 rotating descriptors and native TLS](resident-reads.md), 16,000 commands/s | 58,000 mixed-width records, with cleaning | 743–1,286 µs uncached, 224–241 µs fully cached |
| [Partial cache and active cleaning](resident-reads.md#when-the-cache-is-smaller-than-the-log), 16,000 commands/s | Same 512 MiB data area | 492–573 µs at 256 MiB, 365–369 µs at 496 MiB |
| [Virtual PCIe with 60 connections](ssd-space.md#connection-count-results), 16,000 commands/s | 58,000 mixed-width records | 1.27–1.37 ms with cleaning, 531–544 µs without |
| [Virtual PCIe log size controls](ssd-space.md#matched-results-on-virtual-nvme), 16,000 commands/s | 58,000 mixed-width records | 1.97–2.04 ms with cleaning, 666–674 µs without |
| [Two hosts with proxy TLS](network.md#two-host-spdk-comparison), 4,500 commands/s | Hot keys, separate experiment | 561.2 and 653.3 µs |

On the [remote VMs](remote-tls.md#moving-handshakes-off-the-storage-owners), adding a handshake CPU during turnover cut late GETs from 80,014 to 7,602 across equal loads. Missed seconds fell from 120 to 2. The 8 KiB class reached 245.0 and 251.1 µs. Across both remote schedules all 15,360,000 commands completed, including 2,304,000 durable SETs. Post-restart checks verified 125,120 key states. Use a spare CPU for handshakes in the next high-turnover evaluation.

The small five-minute native run still had 19 seconds where p99 reached or exceeded 250 µs. Its [longest streak](deadlines.md) lasted four seconds and its worst second had 2,411 late reads out of 13,600. A single whole-run percentile can obscure stalls that matter during a bidding deadline. The [target timing trials](target-watch.md) also exposed queues that built and drained between one-second samples. The earlier remote test used a different workload and route. The [matched two-host test](remote-tls.md) measured both TLS paths with the same schedule.

The local [connection turnover test](admission.md) ran four one-minute trials at 16,000 commands per second on the smaller native TLS setup. With 20 persistent connections, GET p99 reached **300–421 µs**. Adding 100 fresh authenticated connections per second raised it to **1.25–1.72 ms**. All 576,000 durable writes succeeded. After each server kill, all 7,820 values or expected expiries matched. Use persistent connections for evaluation. A [second comparison](admission.md#comparing-tls-placement) disabled native handshake profiling and repeated both routes in reverse order. With 100 new sessions per second, native TLS reached **475–806 µs**. A dedicated polling proxy reached **6.41–6.73 ms**. Both missed the goal. The proxy missed in every second with turnover.

In [two short burst tests](admission.md#saturating-the-pending-limit) 768 excess connection attempts were closed at the configured limit. All four owners continued reading, publishing and cleaning. GET p99 on established connections reached **103.4 and 101.6 µs**. These runs handled fewer new sessions per minute than the sustained trials.

With [a dedicated CPU for native handshakes](admission.md#isolating-native-handshakes), late reads fell from 33,029 to 26,438 across two one-minute runs per configuration with 100 new sessions per second. The first pair's GET p99 rose from 1,071 to 2,079 µs, while the repeat fell from 684 to 554 µs. Both configurations missed the target during turnover. A [second series](admission.md#timing-the-repeat) reversed the aggregate late-read result. The worker had 33,912 late GETs during turnover compared with 31,601 inline. In all eight repeat runs, the window with the most late reads overlapped the same second of the wall-clock minute. Over three quarters of late reads fell outside the overlapping windows. Keep the worker optional. See the [independent-host comparison](remote-tls.md).

The [full-value capacity trial](live-churn.md) used 1,000,000 eight-byte IDs and 8 KiB values throughout. Over one minute, all 27,000 durable writes succeeded. **Scheduled GET p99 reached 109.58 ms** and the round trip alone reached 11.85 ms at p99. All 60 windows missed the deadline. After the server and storage target were killed, the checker verified 998,311 persistent values and 1,689 expected expiries. The [coverage calculation](live-churn.md#how-much-of-the-population-changes) shows why even a 72-hour, 16,000-command/s run cannot exercise the entire 100-billion-key population through updates. It would touch 0.62208% of the IDs with SET.

In the [same-image comparison with full values](reclaim-reads.md#one-million-full-values), both one-minute runs completed all 54,000 durable writes between them and each verified one million key states after restarting both processes. GET p99 reached **25.33 seconds with combined cleaner reads and 14.73 seconds with separate reads**. The first run still had 50,108 unfinished requests at 60 seconds and needed another 25.72 seconds to drain. Keep combined reads off by default. These are overload results on shared virtual hardware.

In [six shorter tests](reclaim-reads.md#short-comparison-without-cleaning) at 16,000 keys, GET p99 reached 5.64–6.98 ms without cleaning and 60.82–732.95 ms with cleaning. Deferring work until after the trial still missed the deadline. The next storage experiment needs both a foreground-only control and sustained cleaning under load.

One [200,000-key trial](reclaim-reads.md#interrupted-minute-at-200000-keys) stopped on a SET receive timeout after 51 complete windows. The server reported no storage refusals when sampled later. The final state of that write is unknown. The preceding run with cleaning deferred verified all key states, but [one-second backlog samples](stream.md#measuring-a-backlog-between-samples) missed a burst of at least 63 waiting GETs.

The [six-run repeat](reclaim-reads.md#one-minute-controls-at-200000-keys) verified 1.2 million final key states across restarts. All 162,000 durable writes succeeded. The two controls without cleaning reached 3.37 and 517.47 ms GET p99. With cleaning active, p99 ranged from 2.95 to 16.84 seconds. Neither read setting won both pairs. Keep separate reads as the default.

In the [million-key mixed-width file-backed run](file-cycle.md), all 153,000 GETs and 27,000 durable SETs completed at 3,000 operations per second. **GET p99 was 32.93 ms**, with 145,178 reads taking at least 250 µs. Every one-second window missed the target. Restart verification matched 998,331 live records and 1,669 expected expiries. The client, server and four storage namespaces shared one VM. File-backed and RAM-backed trials differ in rate, population, duration and storage.

Repeating the [same million-key arrivals from identical images](cleaning.md#matched-trials) gave GET p99 between **5.161 ms and 23.119 seconds**. The slowest run had 40,230 unfinished requests at 60 seconds. It took another 23.64 seconds to finish, for an effective 2,152 commands/s against 3,000 offered. Both runs without cleaning wrote fewer bytes, but all four missed the latency goal even in the first 20 seconds, before cleaning could begin. The client verified every reply and all four populations after process loss.

A [4 ms pause between automatic cleanup operations](cleaning.md#testing-a-4-ms-pause) remains off by default. Both native and Seastar finished a full pass during idle time. All four million-key runs with traffic missed the latency goal.

In a [million-key run with storage timing](cleaning.md#timing-storage-commands) and zero cleaning, GET p99 reached **331.35 ms**. Of 135,181 storage reads lasting at least 250 µs, only 211 had a gap of that length between completion checks. The next storage comparison should isolate the target and transport before increasing polling frequency. The counts cover storage commands. A single GET can require several commands.

Giving [each controller its own target poller](target-cores.md) reduced late GETs from 139,594 to 83,446 across two instrumented million-key runs per configuration. GET p99 remained above 2.5 ms in both four-core runs. [Without owner timing](target-cores.md#without-owner-timing), four cores again reduced the number of late reads, from 223,756 to 148,920. The first pair improved from 21.365 ms to 3.555 ms. On repeat, four cores had a higher p99 at 5.234 seconds versus 4.773 seconds on one. All four runs accepted every write and verified all values or expirations after restart.

The [persistent connection comparison](socket-count.md) kept each scheduled arrival fixed. At one million keys, GET p99 fell from 38.01 ms at 20 sockets to 2.74 ms at 60 on the first pass. The reverse pass reached 1.70 seconds at 60 sockets. With 40 it reached 59.31 ms and with 20 it reached 2.86 seconds. All nine runs, including the three small pilots, accepted every write and verified all 6,048,000 key states after restart.

In the [grouped overwrite comparison](group-probes.md), checking queued SETs in parallel lowered GET p99 in only one pair. An earlier run failed an expiry check. The four instrumented runs verified every final value or absence. A [replay of 215,622 requests](group-probes.md#replay-on-the-affected-owner) reproduced the symptom in both modes when the simulated wall clock advanced an extra 4 ms. A [later clock measurement](independent-gets.md#clock-samples-and-expiry) found intervals short enough to trigger the same client warning while the deadline was correct. The original cause remains open. Keep `--group-probes` off by default.

A separate [encrypted MGET comparison](async-mget.md#concurrent-encrypted-traffic) added 100 arrays per second to the 16,000 commands per second. The first series used different handshake limits. The [eight matched repeats](async-mget.md#matched-admission-and-stall-timing) accepted 230,400 SETs and verified all 62,560 final states. None met the GET goal. In each untraced run, over 99% of total GET latency was spent waiting for a prior reply on the same socket. In two traced runs, the first slow single request started about 9 ms late. In the other two, most of its delay followed dispatch. Keep the default inline path pending independent-host tests.

In the [independent GET comparison](independent-gets.md), all four one-minute runs met the aggregate goal. Seven one-second windows still missed it. During a deliberately delayed commit, GETs on unrelated keys finished about 400 ms sooner on native and Seastar. Under ordinary mixed traffic the option advanced only 32 reads across two minutes. Keep it experimental.

Across [725 local SPDK trials](validation.md#recent-latency-and-capacity-checks), 129 met both the GET latency and write acceptance goals. These runs differ in duration, load, routing and experimental settings. The count describes coverage and cannot predict a production success rate.

In the [single-shard runtime comparison](desktop-path.md), Seastar reached 325 and 219 µs with a Linux client. Native reached 353 and 667 µs. Only one of the eight trials met the goal. Each server reopened the other runtime's data after process loss. The Linux client, macOS client and RAM target shared one physical machine.

## What the capacity tests prove

In [two paired million-record restarts](live-capacity.md#million-record-recovery-comparison), bounded read-ahead cut open time from 78.346 to 19.097 seconds and from 71.931 to 16.968 seconds. All 8.192 GB of payload matched after every restart. The controllers served 93,769 startup read commands instead of 2,000,016. This result measures file-backed SPDK recovery inside a running VM.

On a fresh 16,384-record population, [grouping conditional inserts](live-capacity.md#measuring-conditional-inserts) reduced commits from 16,384 to 2,398 and bytes written by 21.3%. The four runs checked every full-size value after restart. Grouping changes initial write traffic. The per-record footprint stays the same.

The [first successful million-key trial](live-capacity.md#one-million-full-values) recovered 98,318 keys on its first restart. The loader finished the population and verified **one million full 8 KiB values** after a second restart of the database and storage service. Four disposable files backed the NVMe/TCP namespaces. The [earlier RAM-backed test](nvme-set.md#live-capacity) recovered 261,224 such values. The RAM-backed mixed-size trials covered 300,000 records. A [file-backed run](file-cycle.md) has since verified a million mixed-size keys after churn and expiry. The [index check](experiments.md#concurrent-100-billion-entry-index-check) and [routing scan](route-capacity.md) address different questions from these live trials.

At 100 billion keys the current [four-owner sizing model](route-capacity.md#initial-load-sizing) calls for about 1.50 TB of index and expiry memory before cache, DMA and other process overhead. If every value is 8 KiB, the default 75% cleaning trigger implies about 1.64 PB of namespace capacity at initial load. Actual size distributions and churn matter to a cost comparison with Aerospike.

At 16,000 commands/s, the [planned 72-hour test](live-churn.md#can-the-schedule-turn-over-every-log) updates just 0.62208% of 100 billion records. Writing enough new data to fill every owner's log in 72 hours would require at least 3,429,380 commands/s at the same mix and maximum value size, before accounting for routing imbalance.

## Next engineering decisions

1. In [four new traces](maintenance-queue.md#ssd-comparison), about 38–39% of SET queue time overlapped cleaning after excluding foreground work. Page pacing gave no repeatable p99 improvement. In [two more minutes of tagged writes](ssd-commands.md), 99.7% of writes lasting at least 250 µs targeted descriptor pages. All four owners often received those completions within 50 µs of each other. In a [storage-only crossover](write-order.md), slow writes followed reuse of two pages in either position. With both writes using two pages, scheduled pair p99 reached 43.5 and 50.3 ms. In [four matched pairs](descriptor-rotation.md), rotating descriptors through 512 pages per owner reduced scheduled GET p99 by 47–50% while retaining both durable barriers. All 480 seconds still missed the goal. [Increasing the connection count](ssd-space.md#connection-count-results) reduced blocked time by 68–83%. Even with 60 connections and no cleaning, GET p99 reached 531–544 µs. Separate storage, client and network costs on a dedicated host before changing runtimes. Repeat through log turnover.
2. Keep SPDK, native C++ reactors and Linux TCP for that comparison. [Seastar](runtime.md) remains an experimental single-shard option. Its 167 µs run reached 10.75 ms on repeat. [Redpanda's approach](redpanda.md) informs bounded work, per-core ownership and timing each part of the request. Revisit DPDK networking if the measurements identify a network bottleneck.
3. Scale live records and validate physical storage before making a cost or production claim. Use the [operations procedures](operations.md) and [engineering task list](../TODO.md) to track the hardware checks. Distributed capacity comes later.
