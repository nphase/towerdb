# Remote TLS on a disposable PCIe SSD

The `pcie` schedule repeats the [handshake worker experiment](remote-tls.md) with a bigger working set and a guest PCIe controller. Two things change at once, so a difference between the two experiments cannot be attributed to storage alone. Compare worker and inline trials **within** a schedule. The timings include client backlog, network round trips and reply validation.

## Recovery coverage

**All 185 guarded virtual SSD trials recovered the expected state.** They include 177 one-minute runs, four shorter traces and four four-minute controls on fifteen pairs of Linux VMs. The first 37 used the original layout. The next eight [compared two and 512 descriptor pages](descriptor-rotation.md). The following 12 [varied the cache budget](resident-reads.md) on the experimental layout and reopened with the cache disabled. Another eight [paired client checks with both flushes](paired-ssd.md) in a new layout comparison. Eight more [repeated the full-cache comparison with client and server socket timings](delivery-cache.md). Eight [measured time-based cleaner pacing](cleaner-duty.md#two-host-results) without a cache. Another eight [overlapped SET checks with cleanup](reclaim-probes.md#two-host-results) in four matched pairs. Eight [compared separate and combined cleaner source reads](reclaim-reads.md#paired-results). Eight [tested reusable replies with and without a resident log](remote-reply-slots.md). Eight [measured both TCP endpoints and untraced controls](remote-tcp.md). Forty [compared serial and pipelined requests on two pairs](pipeline-hosts.md). The [four longer trials](pipeline-hosts.md#four-minute-results-without-tracing) ran with a full cache and no individual traces. Twenty [compared GET progress during SET verification](probe-hosts.md) with the cache disabled. Eight [compared read polling and cleaning](qpair-clock.md) on another pair. The original failed restart is excluded. In each trial the server drained replies, lost the process to SIGKILL and reopened after an operator-controlled reset. The guest kernel and virtual SSD survived. One comparison needed a second verification pass after an error in the Python checker. In another trial, an unrecognized trace name delayed the first verification until the parser was fixed. The table counts only completed value comparisons.

| Evidence | Forced stops | Scheduled commands | Durable SETs | Key checks after restart |
|---|---:|---:|---:|---:|
| [TLS placement and turnover](#guarded-restarts-on-eight-regions) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| [Log size and short traces](ssd-space.md#matched-results-on-virtual-nvme) | 8 | 4,864,000 | 729,600 | 464,000 |
| [Connection counts](ssd-space.md#connection-count-results) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| [Full-minute trace](ssd-space.md#which-requests-held-up-the-most-reads) | 1 | 960,000 | 144,000 | 58,000 |
| [Cleaning, expiry and pacing](maintenance-queue.md#ssd-comparison) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| [Descriptor and data write timing](ssd-commands.md) | 4 | 3,840,000 | 576,000 | 232,000 |
| [Two vs 512 descriptor pages](descriptor-rotation.md) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| [Resident and uncached reads](resident-reads.md#virtual-ssd-results) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| [Partial cache](resident-reads.md#when-the-cache-is-smaller-than-the-log) | 4 | 3,840,000 | 576,000 | 232,000 |
| [Client polling and publication timing](paired-ssd.md) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| [Client and server delivery timing](delivery-cache.md) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| [Time-based cleaning](cleaner-duty.md#two-host-results) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| [Queued SET checks](reclaim-probes.md#two-host-results) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| [Combined cleaner reads](reclaim-reads.md#paired-results) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| [Reusable replies](remote-reply-slots.md) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| [TCP counters at both endpoints](remote-tcp.md) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| [Two-host pipeline comparisons](pipeline-hosts.md) | 40 | 28,800,000 | 4,320,000 | 2,320,000 |
| [Four-minute controls](pipeline-hosts.md#four-minute-results-without-tracing) | 4 | 15,360,000 | 2,304,000 | 232,000 |
| [GET progress during SET verification](probe-hosts.md) | 20 | 19,200,000 | 2,880,000 | 1,160,000 |
| [Read completion polling and cleaning](qpair-clock.md) | 8 | 7,680,000 | 1,152,000 | 464,000 |
| Total | 185 | 176,704,000 | 26,505,600 | 10,730,000 |

Every trial used 58,000 keys and checked the final values and expected absences. A [second cold scan of the eight queued SET trials](reclaim-probes.md#second-recovery-scan) also checked each key’s PTTL to catch surviving values with an unexpected deadline. The table counts those slots once. The combined read, reusable reply, TCP, pipeline, GET scheduling and read polling comparisons included PTTL on the first restart. There were no refusals. **1,647 of 11,644 scheduled seconds met the latency target.** The original four full-cache trials passed 237 seconds. The first four full-cache repeats passed 21 seconds. The four in the reply comparison passed another 12. Two partial-cache trials passed one second each. The TCP controls and traces passed 175 more seconds. The four compact, fully cached runs passed all 240 seconds. Ten of the 24 one-minute full-cache runs passed at the run level. The four longer full-cache trials passed all 960 seconds. No other cache size passed. The totals exclude preload and synthetic response probes. The [cross-host restore](#cold-restore-on-a-separate-kernel) added another 1,856,000 key checks on file copies. These counts describe repeated checks of the same population. The tests do not establish capacity at 100 billion records or durability through loss of power.

In the [new paired recording](paired-ssd.md), rotating the commit descriptor lowered GET p99 in all four matched pairs. Shortening descriptor callbacks in replay changed p99 on the two-page layout. Shortening either flush separately left it unchanged. The largest individual GET in these eight trials spent at least 14.59 ms before server admission.

## Failed recovery on direct reattachment

**Do not reconnect SPDK directly to a UIO controller after process loss.** Fence every writer and every namespace sharing the controller. Have the operator reset the whole controller and reestablish exclusive ownership before verification. Disable automatic restarts that skip this step. Recovery on the test host returned the controller to Linux `nvme`, waited for device discovery, rechecked identity and assignment, then rebound it to `uio_pci_generic`. This procedure requires a dedicated, unmounted controller. A reset cannot repair data already overwritten.

On December 18, 2026 the [initial run](results/gce-pcie-failure.json) used [285ffda](https://github.com/nphase/towerdb/commit/285ffdac296f2c5dae0accdbcbee21bfe7494749), SPDK v25.05, Ubuntu 24.04 with Linux `7.0.0-1021-gcp` and an N2 virtual NVMe controller in `us-central1-a`. The server and client used 16 and 8 vCPUs. Inline TLS with persistent connections completed 960,000 scheduled operations, including 144,000 durable SETs with zero refusals. Scheduled GET p99 was 47.25 ms. After SIGKILL and direct reattachment, startup stopped with `invalid record`. Treat the run as **failed**. The first schedule stopped at this point.

Of 816,000 GETs, **762,359 (93.43%)** reached or exceeded 250 µs. Every one-second window missed the target. For 693,712 reads, the round trip alone reached or exceeded the budget while dispatch stayed below it. The long tail also included waiting for prior replies. Dispatch p99 was 46.53 ms and round-trip p99 was 935.94 µs. Each percentile ranks requests separately. Adding them would misstate end-to-end latency. The trial used persistent connections throughout, so new TLS sessions cannot account for the stalls.

After the error, a read-only capture of the first 512 MiB test region showed copies of each affected shard's newest 4 KiB descriptor in data pages. There were 0, 7, 13 and 11 exact copies respectively, excluding the two descriptor slots. Both descriptor slots were identical on each affected shard. The result file includes the capture digest, per-owner descriptor digests, duplicate page offsets and client measurements. The version digest is the client's expectation. **No recovered data was credited.**

The [full image audit](ssd-image.md) checked all 54,714 expected non-expiring versions. Fifteen acknowledged values were absent throughout the captured region. Another 35 survived only on retired pages. The image was taken after the failed restart, so it cannot date the damage. All 15 absent writes were scheduled at least 923 ms after every GET in the original p99 bin or above had finished.

Each [control](results/gce-uio-controls.txt) used a fresh region, four owners, 4,096 serial durable writes of 8 KiB and no cleaning pressure. All four initial commit generations contribute to the total of 4,100. Each scan line gives slot, owner, the two generations, count of data pages beginning with slice magic and first and last matching page numbers. Some tests read back all 4,096 values before stopping. A read pass changes the in-flight and recent request history.

| Slot | Reads before stop | Stop | First attachment | Outcome |
|---:|---|---|---|---|
| 2 | All | Clean | SPDK | All values matched |
| 3 | All | SIGKILL | SPDK | All values matched |
| 4 | All | SIGKILL | Linux | No misplaced descriptors in scan |
| 5 | None | Clean | SPDK | All values matched |
| 6 | None | SIGKILL | SPDK | Invalid record, 39 misplaced descriptors |
| 7 | None | SIGKILL | Linux | Clean scan, all values matched after returning to SPDK |
| 8 | None | SIGKILL | Linux | Clean scan, all values matched after returning to SPDK |

The failure depends on the restart path in these trials. This evidence does not establish which controller, driver or queue operation overwrote the pages. A successful read pass before the kill is insufficient as a mitigation.

The [Linux startup check](../src/nvme_attach.hpp) reads [PCI resource 0](https://docs.kernel.org/PCI/sysfs-pci.html) before initializing SPDK. On UIO, it checks the controller class and [NVMe registers](https://spdk.io/doc/structspdk__nvme__registers.html) for enable, ready, fatal and shutdown status. Even with enable, ready and fatal clear, it refuses shutdown in progress and an unrecognized shutdown state. The [SPDK 25.05 definitions](https://github.com/spdk/spdk/blob/v25.05/include/spdk/nvme_spec.h#L152-L178) put the two-bit shutdown field at bits 3 and 2 of CSTS. The [Linux test](../tests/device.cpp) covers all 32 low-five-bit patterns with the controller disabled and enabled on both UIO drivers, using synthetic registers. The archive cannot establish the controller state at the original reattachment. The server and offline tools share this check. They fail closed on missing access or unsafe state. VFIO uses its own device isolation. The test did not cover VFIO. Prefer [SPDK's recommended VFIO setup with IOMMU](https://spdk.io/doc/system_configuration.html) where available.

On slot 8 a further 4,096 overwrites changed every value before SIGKILL. The patched offline verifier refused attachment with CC `0x460001` and CSTS `0x1`. Both registers remained unchanged. After the Linux rebind, CC was zero and CSTS was `0x8`. The four generations were 2,011, 2,011, 2,139 and 2,035. All 4,096 updated values matched. This is a startup guard. It cannot provide exclusive ownership by itself or certify the controller after a power cut.

## What caused the 47 ms tail

[A later local replay](paired-reads.md#replaying-all-768000-foreground-requests) shows how the queue can grow from shorter delays. One GET waited 224.386 ms behind 91 earlier commands. The longest of those commands took 24.945 ms after its connection was available. These traces came from a separate RAM-backed fixture and cannot establish which event triggered the original remote slowdown.

In a [continuous mixed comparison](poll-policy.md#how-much-of-the-tail-came-before-send), at least 5,551 GETs waited for earlier replies for the full 47.186 ms threshold before send. The two spinning controls account for at least 404. RTT alone forced at least 370 one-second misses of the 250 µs target. These are lower bounds from a separate local workload. They cannot identify the cause of the original PCIe incident.

A [later local reproduction](attempt-cpu.md#a-long-queue-while-writes-were-quiet) recorded 109 GETs reaching the original bin floor in a read-only interval with unchanged publication counters. All 109 overlapped simultaneous gaps in both client workers and the separate storage poller. This is another way to reach the threshold. The original two-host run lacked this evidence.

[Subtracting the time spent waiting for previous replies](ssd-waits.md) from every GET puts the original p99 between 0.935 and 4.673 ms with all other measured intervals fixed. At least 754,936 of the 816,000 GETs would still miss 250 µs. The initiating event remains unknown.

In [one later cached minute](remote-reply-slots.md#checking-the-original-47-ms-tail) the slowest SET took 206.936 ms from scheduled arrival. At least 108 following GETs had waited through the original 47.186 ms bin floor before its acknowledgment. The GETs behind that SET accounted for at least 85.82% of all prior-reply wait. That minute still had a much lower GET p99 of 278.5 µs. The data do not identify what first delayed that SET.

[Four later uncached traces](reclaim-probes.md#how-the-backlog-grew) recorded 397,719 reads reaching the same 47.186 ms threshold. In 394,680 of them, the prior reply alone had already consumed that much time. In each longest queue, earlier SETs added more delay than earlier GETs could recover. The largest individual exchange in any of those queues took less than 20 ms.

[Reconstructing the connection owners](ssd-routes.md) from the 21 accepts and all 764,238 forwards puts at least 317 local and 4,080 forwarded GETs at 30 ms of waiting before sending. In the last burst, five local GETs had reached the p99 bin floor while earlier SETs were still waiting to stage, allowing 5% clock variation. Earlier forwarded work could still have delayed the queue.

[Replaying the same total added write delay in different orders](descriptor-pulses.md) produced queues this long with four local owners, 20 clients and the original SET grouping policy. Even the longest single requested delay was under 3.51 ms. Spacing the delays apart avoided the long queues in the matched comparison. This identifies a sufficient mechanism in a RAM-backed fixture. The cloud incident has no per-command trace to establish whether it happened there.

[Changing cleanup width and pacing](cleanup-pulses.md#work-completed-before-the-holds-ended) reduced the number of pending GETs in that controlled replay by 83% at 240 ms into the bursts. The same change let the clients verify 764 more SET replies across eight such intervals.

[Classifying every delayed commit](publication-classes.md) showed SETs waiting behind earlier commits could drive the backlog in this test. The requested artificial waits of at least 250 µs added 237.517 ms per owner in less than a second. In [ten subsequent SSD traces](publication-classes.md#how-hard-was-the-injection) the busiest owner accumulated at most 121.114 ms in a second from slow descriptor writes. [Preserving the actual spacing](descriptor-timeline.md) kept GET p99 between 0.531 and 0.691 ms during replay. One later slowdown produced 6,212 GETs over the threshold after the connections had caught up. Correlate client and server progress before attributing an entire trial's tail to a storage event.

[Repeating the local test without added holds](guest-period.md) reproduced 4,684 Linux GETs reaching the same threshold. All were scheduled within a two-second window that contained 31 gaps of at least 1 ms across four owners, two client workers and a spare CPU. The guest also showed recurring gaps without any storage workload. The seven bursts on the two cloud machines still require independent evidence.

[Following the GETs through the RAM target](read-timing.md#replaying-shorter-stages) found 10,207 reads reaching 47.186 ms in ten instrumented schedules. All were due in predicted minute windows. On the worst of those runs, even removing complete GET storage commands in a per-connection replay still left 83.49 ms p99. Do not extrapolate those target service times to the virtual PCIe controller.

The [SET queue clock](queue-clock.md) separates cleanup from publication of earlier writes, probes and read drains in the local fixture. Its replay accounts for shared pauses once, including when several SETs are waiting on one owner. The first virtual SSD minute did not record those clocks.

In [2,597 groups of delayed descriptors across four owners](descriptor-progress.md) a GET started and completed its storage read within the middle half of every first write. This rules out a complete stop throughout those later writes. The earlier capture lacked the required callback timestamps.

In two [later minutes with individual callbacks](descriptor-impact.md), a single write lasting under 3 ms coincided with the start of queues on 12 connections. In both, capping earlier writes in the owner queue helped scheduled GET p99 more in replay than capping only a SET's own descriptor. Both durability flushes retained their measured durations.

In the [four two-page minutes with write callbacks](commit-chain.md), a SET overlapping several slow descriptor writes started the queue for 71 of the 97 GETs waiting at least 5 ms. The same pattern accounted for just 5.1% of all queued GETs in those runs.

In [12 later uncached minutes](queue-origins.md), queues starting with a SET accounted for 94.69% of cumulative GET waiting. In two of those minutes, slow descriptor writes with frequent completion checks covered most of the first command's time in queues responsible for 80% of waiting. The matched rotation controls in a separate experiment showed 43–46% on two pages and less than 0.003% on 512 pages.

[Two slowdowns inside the final burst](ssd-waves.md) affected the same eight connections. Both scheduled GET latency and waiting for earlier replies rose, fell and rose again by at least 20 ms each time, allowing 5% clock variation. All eight first slow reads finished at least 91.302 ms before any of the second eight was due. A single underlying problem could persist while the connections made partial progress.

During one delayed SET in the last burst, [at least 123 other requests started and finished](ssd-progress.md#five-connections-give-a-direct-count), including 16 writes. Its client thread completed 46 of those exchanges. This count requires only marker order. With 5% clock-rate allowance, the same thread could not have gone more than 46.5 ms without a verified reply within this wait. The evidence allows shorter pauses and does not identify what first delayed each connection.

In the last burst, [two SETs on different connections](ssd-staging.md#before-the-write-reached-its-owner) had already waited **50.26 and 51.30 ms** for earlier replies before the client could send them. Five scheduled GETs behind those writes had crossed the p99 bin floor by then. These lower bounds use expiry markers with a continuous server clock and 5% rate allowance. They identify delays inherited by those operations. The request that started each queue remains unknown.

The [original expiration records](ssd-staging.md) show that four SETs in the final burst were already at least 47 ms late **before their own data writes**. Five later-scheduled commands on other connections reached staging ahead of one delayed by at least 60.05 ms. They span all four owners. The longest possible staging-free interval between the first and last observed markers was 43.158 ms, allowing 5% clock-rate variation and no wall-clock steps. One whole-server freeze lasting 47 ms cannot explain this part of the run. The records do not distinguish earlier storage delays, owner queues or client and network pauses.

A later [storage-only experiment](write-order.md#how-millisecond-writes-created-a-50-ms-queue) reproduced a queue of comparable duration by repeatedly overwriting two pages per write position. The slowest pair required 6.93 ms of service in a run where scheduled p99 reached 50.29 ms. This demonstrates a mechanism that could explain the earlier backlog. The original run did not record the timing needed to identify the trigger.

The [failed trial](results/gce-pcie-failure.json) recorded latency **before** the restart. The client schedules 16,000 commands per second over 20 persistent connections. Each connection gets a request every 1.25 ms and waits for the previous reply to be checked before sending the next one. A slow exchange can therefore delay many subsequent requests. Those requests still count from their original due times. Neither repeated handshakes nor retransmissions appear in this run.

The [client](../tools/latency.cpp) separates waiting for earlier replies from all other dispatch time. Waiting accounted for 99.81% of cumulative dispatch delay on late GETs. That total alone cannot say which delays affected the slowest requests. The [window calculation](../ci/pcie_tail.py) gives a conservative lower bound on the same requests, without adding or subtracting percentiles.

At least **6,933 of the slowest 8,160 GETs** spent at least 80% of their elapsed time waiting for earlier replies. The p99 bin starts at 47,185,920 ns.

| Scheduled second | GET p99 ms | Dispatch p99 ms | RTT p99 ms | Longest GET ms | Blocked GET time s | Other dispatch s | Backlog at end |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 | 76.284 | 75.629 | 4.440 | 91.470 | 229.557 | 0.113 | 28 |
| 11 | 70.386 | 69.861 | 3.359 | 86.679 | 166.784 | 0.110 | 5 |
| 21 | 68.289 | 67.633 | 4.653 | 80.690 | 153.352 | 0.102 | 5 |
| 30 | 59.179 | 58.589 | 1.286 | 74.881 | 64.036 | 0.053 | 827 |
| 31 | 48.693 | 47.972 | 2.380 | 54.434 | 80.537 | 0.084 | 6 |
| 40 | 58.393 | 57.672 | 3.506 | 71.110 | 117.894 | 0.096 | 5 |
| 49 | 95.551 | 94.896 | 3.973 | 110.538 | 221.720 | 0.108 | 6 |
| 58 | 58.065 | 57.410 | 3.318 | 67.760 | 126.239 | 0.084 | 542 |
| 59 | 36.700 | 36.176 | 0.927 | 49.250 | 23.308 | 0.045 | 5 |

| End of second | Due and unfinished | Connections | With work >20 ms old | With work >40 ms old | With work >47 ms old |
|---:|---:|---:|---:|---:|---:|
| 2 | 28 | 1 | 0 | 0 | 0 |
| 30 | 827 | 14 | 12 | 7 | 4 |
| 58 | 542 | 10 | 6 | 0 | 0 |

The second table gives **lower bounds** at boundaries where backlog exceeded the connection count. At 30 seconds, at least 14 of 20 connections had unfinished work. At least seven had an operation scheduled more than 40 ms earlier. This rules out a backlog confined to one socket. The data cannot distinguish a slow shared owner, pauses on either host or a delay lower in the storage or network stack.

Each connection has a fixed order. Walk backwards from the last due request on that connection until its age reaches the recorded maximum latency, using that scheduled second's ceiling for GETs and the full-run ceiling for SETs. That command and all earlier ones must have completed. To bound how many connections have old work, first assign as many recent requests as possible to **every** connection. Fit the remaining backlog on the fewest possible connections by filling the largest remaining capacities first.

The [connection replay](lane-replay.md) uses later runs with per-request timings. It reconstructs the effect of speeding up an earlier request on every later exchange in that connection, including the time until a queue drains. In the [fourteen later two-host recordings](lane-replay.md#which-wait-matters-more-on-the-virtual-ssd), removing SET waits on the owner helped GET p99 more than removing publication time on uncached runs. Removing both GET and SET owner queues still left 91.1% of uncached GETs over the deadline.

Only these nine seconds contained a GET long enough to reach the p99 bin. They form seven clusters starting in seconds 2, 11, 21, 30, 40, 49 and 58. They account for 97.7% of all blocked GET time. No other second contained a GET over 7.32 ms. The backlog at a one-second boundary can miss an entire spike. Blocked time adds concurrent waits and can exceed wall time. This pattern did not recur at the same cadence in the eight guarded trials.

For each eligible second, allow **every** GET above that second's RTT p99 to be an exception, at most 136 of 13,600. Any remaining GET in the slowest 1% with less than 80% of its time blocked needs more than one fifth of the p99 bin floor in RTT plus other dispatch time. Subtract the window's RTT ceiling for those remaining requests and divide the entire other-dispatch budget by the minimum cost of an exception. Also cap the candidates using that second's scheduled p99 and p99.9. Even granting all these exceptions, at most 1,227 of the 8,160 requests could have spent less than 80% of their time blocked.

Run `python3 -B ci/pcie_tail.py docs/results/gce-pcie-failure.json` to reproduce the table. The calculation identifies how stalls propagated. All four owners reported zero log reserve limit hits. The longest recorded run of extra cleaner slices lasted 5.82 ms. These counters cover only one part of cleaning. They cannot exclude time queued behind routine cleaning or publication. The first run did not capture individual server stages or polling gaps. Neither the trigger of those seven bursts nor a physical drive fault can be inferred from those windows. The [paired controls](ssd-space.md) examine the cost of cleaning and durable writes on a fresh pair of VMs.

In [15 matching repeat minutes](maintenance-queue.md#ssd-comparison), no GET reached the original p99 bin. The new traces identify the commit descriptor write and SET queue as major contributors to recurrent delays. Those timings cannot establish what started the original seven bursts. A [reconstruction of the slowest GET](stall-chains.md) covers 14 of the later remote minutes. A separate local run captured a 55.5 ms cached GET delayed by 12 earlier exchanges on its connection. In [four subsequent local endpoint recordings](socket-endpoints.md), 98.9% of GETs reaching the original bin floor spent at least 80% of their time waiting behind earlier replies. A [later local trial](worker-gaps.md) reached 43.84 ms p99, with 99.54% of elapsed time for the slowest 1% of GETs spent waiting for previous replies. The shared VM showed simultaneous delays on both client workers and all storage owners. The local runs did not reproduce the original seven-burst pattern.

The [timing comparison across all 14 remote traces](exchange-bounds.md) separates earlier SET work from the current GET. A repeated delay near 5.008 seconds cannot have overlapped all seven original bursts, even allowing skipped cycles.

[Before sending a GET](ssd-waits.md#before-the-client-sent-the-get), p99 delay reached at least 46.465 ms. Among the 8,161 GETs at or above the dispatch p99 rank, at least 8,039 spent 40 ms or longer waiting for an earlier reply. All three size classes and misses had a dispatch p99 above 45 ms. These ranks use the client clock alone.

### How many commands were ahead when each GET was due?

**The 99th percentile was between 36 and 38 earlier commands on the same connection.** At least 8,161 GETs arrived behind 36 or more unverified replies. Each of those GETs had at least five earlier SETs that the client had yet to send. An earlier GET still needed at least 935.920 µs to finish before the client could send even the first of those writes. This was a serial workload. Only one command per connection could be on the wire.

The [calculation](../ci/arrival_depth.py) uses the [original client counters](results/gce-pcie-failure.json), the [scheduled rotation](../tools/mixed_records.hpp) and the [histogram](../src/histogram.hpp). Count an earlier command from its scheduled arrival until the client verifies its reply. An exact tie with the next arrival counts as finished. For each incoming GET, also measure the time until the command **d positions back** on that connection finished. Use zero if it had already finished or never existed.

| Rank | Minimum GET count | Earlier commands | 1 back, ms | 4 back, ms | 16 back, ms | 36 back, ms |
|---|---:|---:|---:|---:|---:|---:|
| p99 | 8,161 | 36–38 | 44.685920–47.251455 | 40.935920–43.501455 | 25.935920–28.501455 | 0.935920–3.501455 |
| p99.9 | 817 | 60–62 | 74.701408–77.332479 | 70.951408–73.582479 | 55.951408–58.582479 | 30.951408–33.582479 |
| p99.99 | 82 | 80–81 | 98.556512–101.187583 | 94.806512–97.437583 | 79.806512–82.437583 | 54.806512–57.437583 |

Each cell bounds a separate percentile over all 816,000 GETs. The minimum count applies to each lower bound independently. For example, the p99 time until the fourth prior reply was 40.936–43.501 ms. The sixteenth prior reply still took 25.936–28.501 ms at p99. These are properties of the original completion order. [Actually sending multiple commands](pipeline.md) can change those completion times, so the intervals cannot predict the benefit of a larger pipeline.

**Lower bound.** The nearest p99 rank is 807,840. Including that rank, at least 8,161 GETs took at least 47.185920 ms. Pair each with the 31st following GET on its connection. The 17 GETs in each repeating 20-command rotation place that successor 36 or 37 slots later. Each pair has a different endpoint. Even 37 slots take only 46.25 ms. A missing endpoint would require the initial GET to finish at least 0.935920 ms after the scheduled end, exceeding the recorded 0.262185 ms drain. At each endpoint's due time the initial GET and everything between them remained unfinished. That includes 31 GETs and five or six SETs. All the SETs follow the unfinished GET.

**Upper bound.** If 39 earlier commands were still unfinished, the 33rd previous GET would be among them. It was due 38 or 39 slots earlier. Its elapsed time would exceed 47.5 ms, above the 47.251455 ms p99 ceiling. At most 8,160 GETs exceeded that ceiling. Matching each arrival to a distinct earlier GET limits the number of arrivals with 39 or more outstanding commands to 8,160.

**Time to an earlier reply.** For the fourth prior command, match the slow GETs to their fourth following GET, four or five slots later. That leaves at least 47.185920 − 5 × 1.25 = 40.935920 ms. For the other direction the third previous GET was three or four slots earlier. It finished no sooner than the fourth prior command. A remaining wait above 47.251455 − 3 × 1.25 = 43.501455 ms would require a distinct GET above the p99 ceiling. The same two arguments apply at each rank and distance. If the recorded drain could hide the matched successor, the calculation uses zero for that time's lower bound.

Run `python3 -B ci/arrival_depth.py` to reproduce the table. The [checks](../tests/arrival_depth.py) cover every rotation, ties, pauses and incomplete final queues. They also compare the bounds with [direct measurements](pipeline.md#counting-commands-ahead-at-arrival) in 32 separate runs. The original run had no per-request trace. It cannot tell which exchange started each burst.

### Which GETs waited the entire 47 ms before send?

**At least 1,060 GETs in the original SSD minute spent 47,185,920 ns or more behind earlier replies before their own send.** This lower bound uses only the [original counters](results/gce-pcie-failure.json) and the fixed serial schedule. It counts distinct following GETs. Their own RTT adds more latency. The result establishes propagation on the client connection. It does not identify which earlier operation first slowed down.

| Scheduled seconds | Distinct next GETs | Additional GETs | Minimum total |
|---|---:|---:|---:|
| 2 | 137 | 18 | 155 |
| 11 | 137 | 14 | 151 |
| 21 | 137 | 12 | 149 |
| 30–31 | 151 | 2 | 153 |
| 40 | 137 | 5 | 142 |
| 49 | 137 | 31 | 168 |
| 58–59 | 137 | 5 | 142 |

Each connection had an arrival every 1.25 ms. No two consecutive commands on the same connection were SETs. A GET lasting at least 49,685,920 ns therefore forced the next GET on that connection to wait at least the full 47,185,920 ns, even with an intervening SET. Two different GETs cannot have the same immediate GET successor.

For each second of 13,600 GETs, take the first applicable guarantee. If the p99 bin floor reached 49,685,920 ns, mark at least 137 reads including the nearest rank. Otherwise try the p99.9 floor for 14 reads, then the maximum for one. Seconds 30 and 31 contribute 137 and 14 respectively. A guaranteed successor must exist because the final drain took only 262,185 ns. If the schedule had ended before its arrival, the earlier GET would still have needed at least 47,185,920 ns after the cutoff.

To count additional GETs, take the last marked GET in the last marked second of a burst. For example, in second 49 the p99 floor guarantees at least 38 following arrivals before the remaining wait drops below the threshold. Across all possible starting positions in the 20-command rotation there are at least 32 GETs among them. Only the first could already be counted as an immediate successor. This gives 31 additional reads. Every counted GET had an elapsed time at least as large as its prior wait, so none could cross a separating second whose maximum GET latency was below the threshold. Grouping consecutive qualifying seconds prevents double counting.

Run `python3 -B ci/pcie_tail.py docs/results/gce-pcie-failure.json --successors` to reproduce the table. The [tests](../tests/cache_paths_results.py) check the guarantee against individual exchanges and reject an excessive drain.

### How many slow GETs were already ahead?

**At least 4,622 of the 8,160 slowest GETs still had at least 35.935920 ms to wait for an earlier GET in that same slowest 1% when they became due.** At least 4,603 had two such reads ahead with at least 22.185920 ms until even the earlier of the two finished. This puts a lower bound on how much the slow reads clustered on individual connections. It uses only the original client counters and schedule.

“Ahead” includes scheduled requests that were themselves waiting for earlier replies. Only one request per connection could be on the wire. The times below overlap. They measure time until an earlier reply was verified, which can include a SET, a client pause or a delay on the server. They do not measure GET service in isolation.

| Slots | Earlier tail GETs | Wait at least ms | Base charge ms | Full charge ms | Tail GETs at least |
|---:|---:|---:|---:|---:|---:|
| 9 | 1 | 35.935920 | 44.685920 | 284.051440 | 4,622 |
| 20 | 1 | 22.185920 | 44.685920 | 567.160640 | 6,539 |
| 20 | 2 | 22.185920 | 88.121840 | 567.160640 | 4,603 |
| 20 | 3 | 22.185920 | 130.307760 | 567.160640 | 2,274 |
| 37 | 1 | 0.935920 | 44.685920 | 714.013520 | 6,895 |
| 37 | 2 | 0.935920 | 88.121840 | 714.013520 | 5,438 |
| 37 | 3 | 0.935920 | 130.307760 | 714.013520 | 3,755 |
| 37 | 4 | 0.935920 | 171.243680 | 714.013520 | 1,806 |

**Why a minimum follows from the total wait.** Take the slowest 8,160 GETs and call them tail reads. Each lasted at least the bin floor F of 47,185,920 ns. A following GET on the same connection at distance i slots had to wait at least F − i × 1,250,000 ns for prior replies. Keep SETs in the slot count and add only GET waits. All distances in the table fit before the schedule ends. Otherwise the earlier read would have to complete at least 935,920 ns beyond the end, exceeding the measured 262,185 ns drain.

For the first row, start at every tail read. Count the following GET waits up to and including the next tail read or through nine slots, whichever is earlier. These ranges of following GETs are disjoint. Each includes at least one GET within two slots, costing at least 44.685920 ms. With no next tail read in range the nine slots cost at least 284.051440 ms. Both minima allow each starting GET the most favorable position in the repeating 85/15 schedule.

Even assigning the **entire** 1,211,594,931,129 ns of GET waiting to these ranges, at most 3,538 can pay the larger cost. So at least 4,622 starts have a next tail read within nine slots. Each has a different endpoint. At that endpoint's due time, the earlier read still needed at least 47.185920 − 9 × 1.25 = 35.935920 ms to finish.

For k earlier reads, stop at the kth following tail read or the listed slot limit. Each range includes at least k GETs. Each GET contributes to at most k ranges. Compute the base charge B from the first k GETs and the full charge A from all GETs up to the limit, minimizing each separately over the 17 starting GET positions. With n tail reads and W total waiting, at most `floor((k × W − n × B) / (A − B))` starts can lack a kth tail successor in range. Subtract this count from n. Rows overlap and cannot be summed.

Run `python3 -B ci/pcie_tail.py docs/results/gce-pcie-failure.json --pending` to reproduce the table. The [tests](../tests/cache_paths_results.py) check the final-drain boundary and compare the minima with directly counted earlier replies on synthetic schedules. Six [local minutes with full timing](expiry-decisions.md#counting-earlier-slow-reads) provided a separate check. This calculation establishes that many tail reads arrived in the same queues. The original measurements do not identify the first slow exchange in each queue.

### How much waiting had accumulated before a SET reply?

**At least 2,346 of the slowest 8,160 GETs had already exceeded 47.251455 ms before the client verified the preceding SET reply.** That is 28.75% of the slowest 1%. Across all GETs, at least **736.574 of 1,211.595 cumulative seconds** of waiting for earlier replies had accrued by that point. At least **295.484 seconds** had accrued even before the client began sending the SET. The earlier interval is included in the later one. The original controller recovery failure and server wall clock play no part in this calculation.

The [original client](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/tools/latency.cpp#L663-L686) scheduled a command every 1.25 ms per connection and waited for each reply before the next send. The [operation pattern](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/tools/mixed_records.hpp) puts five or six consecutive GETs after each SET. Use only the first five. They belong to exactly one SET each. A GET due k positions after a SET has waited at least `max(0, T − k × 1.25 ms)` by a SET milestone T measured from the SET due time. For k greater than one the intervening GETs can only add to the delay.

All columns below give lower bounds. The send columns cover the 1,441 SETs guaranteed by the dispatch p99 rank. The ACK columns use independent constraints across all SETs. The two sets of reads need not coincide. ACK here means the client verified the reply.

| Following GET | Wait by SET send, ms per read | Reads at that bound | Cumulative wait by send, s | Cumulative wait by ACK, s | Beyond GET p99 by ACK |
|---|---:|---:|---:|---:|---:|
| 1 | 43.511088 | 1,441 | 62.699 | 207.779 | 1,441 |
| 2 | 42.261088 | 1,441 | 60.898 | 177.546 | 245 |
| 3 | 41.011088 | 1,441 | 59.096 | 147.314 | 220 |
| 4 | 39.761088 | 1,441 | 57.295 | 117.082 | 220 |
| 5 | 38.511088 | 1,441 | 55.494 | 86.850 | 220 |
| Total |  | 7,205 | 295.484 | 736.574 | 2,346 |

**Before dispatch.** Of 144,000 SETs, at least 1,441 reached the [histogram bin floor](../src/histogram.hpp) of 44.761088 ms before send. Their fifth following GET had already waited at least 38.511088 ms. All five must exist because the last reply came just 0.262185 ms after the schedule ended. A SET with a missing fifth successor would have finished within 6.512185 ms of its due time. The 7,205 reads include some that may fall below the p99 threshold.

**Cumulative waiting by ACK.** The SETs took 340.468228708 cumulative seconds from schedule through verified reply. At least 72,000 finished within 0.592895 ms. At most 24,185 exceeded 1.25 ms. The client counted 24,182 immediately following GETs blocked by a SET, and only three connections could end with a SET. To bound waiting at distance k, deduct at most 0.592895 ms for each of the first 72,000 SETs in latency order, 1.25 ms for each of the next 47,815 and k × 1.25 ms for each remaining SET. These deductions cap the part before the GET was due. The last k ticks each contain three SETs without a successor at that distance. Deduct another 0.262185 ms for each of those 3k missing GETs.

**Beyond the GET p99 ceiling.** At least 1,441 SETs took 48.955392 ms or more through ACK, enough to put their first GET past 47.251455 ms. At least 145 SETs took 79.036416 ms or more, enough for all five. To find additional SETs without counting any twice, use only seconds where that latter latency was impossible. A SET cannot take longer than 1.25 ms plus the largest GET latency in its scheduled second or the next, allowing the last drain for missing reads. This excludes 79.036416 ms in seconds 30, 31, 40 and 58. Their own SET p99 values guarantee 25 SETs each long enough for the second GET to cross the threshold. In seconds 30, 40 and 58 all five crossed it for those SETs. That gives 245 second GETs and 220 each in positions three through five.

[Twelve local runs with per-request timings](expiry-decisions.md#checking-the-original-queue-calculations) checked the calculations against individual sends and replies. Six runs met the SET timing assumptions and all 120 applicable bounds held. The [queue replay](expiry-decisions.md#where-the-queue-began) also found that the longest earlier exchange behind each minute’s peak GET wait always came after the queue started.

These are delays already present at a particular point in the queue. The original counters cannot split the time before SET dispatch between earlier replies and other client delays. Faster service of that SET cannot recover time already lost before send. Run `python3 -B ci/pcie_tail.py docs/results/gce-pcie-failure.json --sets` to reproduce the bounds. The [test](../tests/cache_paths_results.py) checks them against individual command times in simulated schedules with pauses and incomplete final groups.

### How much waiting could a single pause explain?

**Less than 30% of the waiting in the seven bursts could occur directly inside one pause per connection per burst.** The remaining 833.857 seconds or more accumulated while other exchanges were outstanding or in gaps between exchanges. A single incident could still have started a longer backlog. These data show the importance of how quickly each connection caught up afterward.

A pause here means a continuous interval during which the client verified no reply on that connection. It can cover a slow SET, a GET, a scheduling gap or a combination. For each of the 20 connections, choose the most damaging such interval separately in each burst. They can start and end at different times across connections. Count only overlap between the pause and GETs waiting for earlier replies. A read's own round trip is excluded.

| Scheduled seconds | Longest GET ms | All waiting s | One pause per connection, s | Direct share at most | GETs at 80% of bin floor, at most |
|---|---:|---:|---:|---:|---:|
| 2 | 91.470 | 229.557 | 58.552 | 25.51% | 740 |
| 11 | 86.679 | 166.784 | 52.640 | 31.56% | 680 |
| 21 | 80.690 | 153.352 | 45.723 | 29.82% | 600 |
| 30–31 | 74.881 | 144.573 | 39.478 | 27.31% | 520 |
| 40 | 71.110 | 117.894 | 35.663 | 30.25% | 460 |
| 49 | 110.538 | 221.720 | 85.067 | 38.37% | 1,020 |
| 58–59 | 67.760 | 149.547 | 32.445 | 21.70% | 440 |
| All | | 1,183.426 | 349.568 | 29.54% | 4,460 |

These are upper bounds rounded for display. Time sums the waits of concurrent requests. To see the bound, take the earliest scheduled GET in the burst whose wait overlaps the chosen pause. It cannot finish until that pause ends. The time from its due date to the end of the pause therefore cannot exceed the longest observed GET in the burst. Call that maximum M. The GET scheduled k slots later can contribute at most `max(0, M − k × 1.25 ms)`. Count every intervening slot in k, including SETs. Sum only GET contributions. Try all 20 possible starting positions of the repeating operation sequence and allow each connection the most favorable result. Adjacent selected seconds count as one burst.

The last column counts how many GETs could lose at least 37,748,736 ns inside the chosen pauses. This is 80% of the original p99 bin floor. At least 6,933 of the slowest reads spent that long waiting, but the pauses alone could account for that much time on at most 4,460. **At least 2,473 of those tail reads needed additional waiting outside the selected intervals**, even with the most favorable choice of one interval per connection per burst.

Run `python3 -B ci/pcie_tail.py docs/results/gce-pcie-failure.json --pauses` to reproduce this table. The [test](../tests/cache_paths_results.py) replays pauses at different points on all 20 connections, including pauses that begin with an existing queue, and checks the ceiling against direct overlap. These limits say nothing about the identity of the initiating event.

### Did TCP retransmit during the seven bursts?

**Both hosts recorded zero retransmitted TCP segments across the original run.** The [client measurement](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/ci/cycle_wire.py#L63-L79) covered 79.479 seconds including preload and the entire 60-second schedule. The [server measurement](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/ci/cycle_wire.py#L200-L228) covered 80.525 seconds including the control exchange. Each took the difference in [Linux TCP RetransSegs](https://github.com/nphase/towerdb/blob/285ffdac296f2c5dae0accdbcbee21bfe7494749/ci/network_trial.py#L35-L38) on its own kernel. With continuous counters, a TCP retransmission cannot explain the original delay.

Of the 185 guarded trials, 15 had an individual GET at or above the original 47.185920 ms bin floor. One [worker trial](results/gce-cycle-pcie.jsonl) had zero retransmissions at both ends. Eight came from the same [queued SET comparison](reclaim-probes.md#how-the-backlog-grew), including seven minutes with p99 that high. The [reply reuse comparison](remote-reply-slots.md#checking-the-original-47-ms-tail) had one retransmission on the client in a cached minute. Four [TCP trials](remote-tcp.md) reached the original floor at p99. The worst had no measured retransmissions on either host. One [4,000/s minute](pipeline-hosts.md#one-connection-stalled-for-208-ms) included a 208 ms GET with one retransmission on each host.

| Runs | Count | Client Δ | Server Δ | Highest GET p99 ms | Longest GET ms | Max ≥ original floor | p99 ≥ original floor |
|---|---:|---:|---:|---:|---:|---:|---:|
| Original | 1 | 0 | 0 | 47.251 | 110.538 | 1 | 1 |
| Guarded, both zero | 51 | 0 | 0 | 3477.078 | 3955.417 | 2 | 1 |
| Guarded, either positive | 134 | 91 | 442 | 566.231 | 786.046 | 13 | 10 |

| Rate/s | Cache MiB | Minutes | Scheduled p99 passed | RTT p99 passed | Fewest RTT misses | Best 1 KiB RTT p99 µs | Best 4 KiB | Best 8 KiB |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 4,000 | 0 | 8 | 0 | 0 | 59,555 | 274.9 | 332.3 | 367.6 |
| 8,000 | 0 | 8 | 0 | 0 | 83,980 | 290.3 | 345.1 | 387.1 |
| 16,000 | 0 | 133 | 0 | 0 | 200,572 | 396.8 | 458.2 | 519.7 |
| 16,000 | 256 | 2 | 0 | 0 | 410,690 | 415.7 | 478.7 | 517.6 |
| 16,000 | 496 | 2 | 0 | 0 | 28,863 | 291.3 | 347.6 | 398.8 |
| 16,000 | 512 | 24 | 10 | 11 | 330 | 108.4 | 117.9 | 127.5 |

The first table includes four short traces and four four-minute runs. The deltas sum each host's counter changes across runs. They cover all TCP traffic in the measured network namespace. An increase can include unrelated traffic or preload. A zero delta cannot exclude network queueing, delayed acknowledgments, socket scheduling or a guest pause. The runs vary in workload, host pair and storage layout. A retransmission count alone cannot identify which connection stalled or whether that affected the tail.

**The round trip alone missed in 166 of the 167 one-minute runs that failed the scheduled target.** Each of the 177 complete one-minute trials allowed 1% of GETs to reach 250 µs. This allows 2,040, 4,080 and 8,160 misses at 4,000, 8,000 and 16,000 commands/s respectively. The [untraced cached TCP control](remote-tcp.md) had 7,406 late round trips and 9,696 late scheduled GETs. The closest RTT miss at the highest rate had [11,046 late round trips](remote-reply-slots.md#client-latency). In every uncached run even the 1 KiB class missed 250 µs from dispatch through reply verification. The last three columns show the best RTT p99 per class, which can come from different runs.

Earlier replies amplified long delays, including the [new single-connection burst](pipeline-hosts.md#one-connection-stalled-for-208-ms). Removing pre-dispatch time while holding each round trip fixed leaves 138 misses at the run level. The [compact pair](pipeline-hosts.md#compact-placement) cut time outside the server, exposing the contribution of both storage reads and owner queueing.

Reproduce with `python3 -B ci/pcie_tail.py docs/results/gce-pcie-failure.json --tcp`. The [socket clocks](arrival-clocks.md) measured client and server progress on a later shared guest. They cannot reconstruct missing timestamps on this pair of hosts.

## Guarded restarts on eight regions

On December 19, 2026 [25b8dfe](https://github.com/nphase/towerdb/commit/25b8dfe9c5093489f4c077f61aad5436302bfc20) passed **eight of eight** forced restarts on a fresh N2 pair with the same VM sizes, guest kernel, SPDK version and zone as the failed test. The disposable controller exposed two 375 GiB namespaces. The operating system used a separate SCSI disk. The server used UIO and only the first test namespace. Each time, SIGKILL left CC at `0x460001` and CSTS at `0x1`. The operator hook returned the controller to Linux and rechecked ownership before rebinding it to UIO. It observed CC zero and CSTS `0x8` before reattachment in every trial.

The [eight runs](results/gce-cycle-pcie.jsonl) completed 7,680,000 scheduled operations, including 1,152,000 durable SETs with zero refusals. Each independent replay checked 54,714 live values and 3,286 expected absences, for **464,000 key checks** in total. Later writes supersede earlier ones. Checking the final state cannot show that every intermediate version would survive arbitrary loss of power. The rebind took 267–280 ms and startup through the first checks took another 1.03–1.04 s. The virtual health log reported zero host writes despite the workload. It cannot establish physical write amplification or endurance.

**Latency still fails.** Every one of the 480 one-second windows missed 250 µs. Persistent inline TLS repeated at 2.12 and 2.13 ms GET p99. With 100 new sessions per second the worker was slightly faster in both orders, but the worst run was a worker trial without session turnover. The same worker setting went from 7.91 to 2.02 ms on repeat. The original 47.25 ms did not recur here. The reset occurs after the timing window and cannot explain the difference. See the [space and timing experiment](ssd-space.md) for a control with the same 58,000 keys and room to avoid cleaning.

Reproduce the following tables from the repository root. Each pass has 60 scheduled seconds. The write ratio compares engine bytes with client key and value bytes, including preload. The final two tables aggregate deadline counts across both passes and list storage measurements per region, respectively.

```bash
python3 -B ci/wire_report.py --pcie --separate-kernels --results docs/results/gce-cycle-pcie.jsonl
```

| TLS | New/s | Pass | GET p99 µs | GET p99.9 ms | Median second p99 µs | SET p99 µs | Late GETs | Seconds over | Refused | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 0 | 1 | 2,121.7 | 4.13 | 1,785.9 | 3,764.2 | 784,397 | 60 | 0 | 58,000 |
| Worker | 0 | 1 | 7,913.5 | 40.11 | 1,986.6 | 9,928.7 | 784,913 | 60 | 0 | 58,000 |
| Worker | 100 | 1 | 2,240.5 | 4.64 | 1,894.4 | 3,870.7 | 784,365 | 60 | 0 | 58,000 |
| Inline | 100 | 1 | 2,404.4 | 5.37 | 2,063.4 | 4,022.3 | 783,339 | 60 | 0 | 58,000 |
| Inline | 100 | 2 | 2,207.7 | 4.06 | 2,068.5 | 3,813.4 | 781,900 | 60 | 0 | 58,000 |
| Worker | 100 | 2 | 2,113.5 | 4.00 | 1,976.3 | 3,751.9 | 784,143 | 60 | 0 | 58,000 |
| Worker | 0 | 2 | 2,019.3 | 4.68 | 1,868.8 | 3,665.9 | 781,812 | 60 | 0 | 58,000 |
| Inline | 0 | 2 | 2,125.8 | 4.83 | 1,887.2 | 3,764.2 | 784,868 | 60 | 0 | 58,000 |

| TLS | New/s | Pass | DB cores | Accepted | Handed back | Most late GETs in one second | Second | GET p99 then (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 0 | 1 | 3.33 | 21 | 0 | 13,544 | 1 | 1.52 |
| Worker | 0 | 1 | 3.32 | 21 | 21 | 13,549 | 1 | 0.78 |
| Worker | 100 | 1 | 3.34 | 6,021 | 6,021 | 13,530 | 1 | 1.00 |
| Inline | 100 | 1 | 3.27 | 6,021 | 0 | 13,482 | 1 | 1.12 |
| Inline | 100 | 2 | 3.30 | 6,021 | 0 | 13,466 | 2 | 2.69 |
| Worker | 100 | 2 | 3.36 | 6,021 | 6,021 | 13,529 | 1 | 0.98 |
| Worker | 0 | 2 | 3.26 | 21 | 21 | 13,490 | 2 | 2.80 |
| Inline | 0 | 2 | 3.28 | 21 | 0 | 13,532 | 1 | 1.16 |

| TLS | Pass | New sessions | Dispatch p99 ms | Start to AUTH p99 ms | Scheduled to AUTH p99 ms | Worst ms | Over 10 ms | AUTH in window |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Worker | 1 | 6,000 | 0.106 | 2.955 | 3.039 | 6.081 | 0 | 6,000 |
| Inline | 1 | 6,000 | 0.112 | 2.999 | 3.078 | 6.048 | 0 | 6,000 |
| Inline | 2 | 6,000 | 0.110 | 3.000 | 3.084 | 5.515 | 0 | 6,000 |
| Worker | 2 | 6,000 | 0.108 | 3.059 | 3.158 | 7.735 | 0 | 6,000 |

| TLS | New/s | Pass | Start s | Widest sample µs | Clock change µs | Worst window overlaps | Late inside | Late outside | Outside as % of all GETs |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|
| Inline | 0 | 1 | 10.380 | 2.08 | 0.09 | No | 26,909 | 757,488 | 92.83% |
| Worker | 0 | 1 | 43.983 | 1.67 | 0.32 | No | 26,093 | 758,820 | 92.99% |
| Worker | 100 | 1 | 19.522 | 1.45 | 0.06 | No | 25,711 | 758,654 | 92.97% |
| Inline | 100 | 1 | 54.919 | 1.59 | 0.20 | No | 26,186 | 757,153 | 92.79% |
| Inline | 100 | 2 | 29.063 | 1.35 | 0.03 | No | 25,816 | 756,084 | 92.66% |
| Worker | 100 | 2 | 3.942 | 1.52 | 0.19 | No | 26,561 | 757,582 | 92.84% |
| Worker | 0 | 2 | 39.825 | 1.56 | 0.25 | No | 25,883 | 755,929 | 92.64% |
| Inline | 0 | 2 | 14.836 | 1.26 | 0.06 | No | 25,745 | 759,123 | 93.03% |

| TLS | New/s | Pass | 1 KiB p99 µs | 4 KiB p99 µs | 8 KiB p99 µs | Hit p99 µs | Miss p99 µs | Worst second p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 0 | 1 | 2,101.2 | 2,113.5 | 2,150.4 | 2,129.9 | 1,808.4 | 5,193.7 |
| Worker | 0 | 1 | 7,634.9 | 7,790.6 | 8,257.5 | 8,110.1 | 3,821.6 | 53,542.9 |
| Worker | 100 | 1 | 2,228.2 | 2,228.2 | 2,273.3 | 2,248.7 | 2,037.8 | 8,683.5 |
| Inline | 100 | 1 | 2,375.7 | 2,404.4 | 2,441.2 | 2,420.7 | 2,072.6 | 8,601.6 |
| Inline | 100 | 2 | 2,191.4 | 2,207.7 | 2,228.2 | 2,215.9 | 1,933.3 | 4,161.5 |
| Worker | 100 | 2 | 2,093.1 | 2,113.5 | 2,142.2 | 2,121.7 | 1,869.8 | 5,357.6 |
| Worker | 0 | 2 | 1,996.8 | 2,019.3 | 2,031.6 | 2,025.5 | 1,732.6 | 10,862.6 |
| Inline | 0 | 2 | 2,078.7 | 2,142.2 | 2,158.6 | 2,142.2 | 1,785.9 | 11,829.2 |

| TLS | New/s | Pass | Exact GET p99 met | Missed seconds | Longest streak (s) | Most late GETs in a second |
|---|---:|---:|---|---:|---:|---:|
| Inline | 0 | 1 | No | 60 | 60 | 13,544 |
| Worker | 0 | 1 | No | 60 | 60 | 13,549 |
| Worker | 100 | 1 | No | 60 | 60 | 13,530 |
| Inline | 100 | 1 | No | 60 | 60 | 13,482 |
| Inline | 100 | 2 | No | 60 | 60 | 13,466 |
| Worker | 100 | 2 | No | 60 | 60 | 13,529 |
| Worker | 0 | 2 | No | 60 | 60 | 13,490 |
| Inline | 0 | 2 | No | 60 | 60 | 13,532 |

| TLS | New/s | GETs | Dispatch only | RTT only | Both | Combined | Total late | Waited for prior reply | Exact missed seconds |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Inline | 0 | 1,632,000 | 2,107 | 1,505,839 | 60,237 | 1,082 | 1,569,265 | 80,172 | 120 |
| Worker | 0 | 1,632,000 | 2,434 | 1,492,619 | 69,913 | 1,759 | 1,566,725 | 89,800 | 120 |
| Worker | 100 | 1,632,000 | 2,309 | 1,501,946 | 62,820 | 1,433 | 1,568,508 | 83,628 | 120 |
| Inline | 100 | 1,632,000 | 2,774 | 1,489,058 | 70,509 | 2,898 | 1,565,239 | 94,866 | 120 |

| Slot | TLS | New/s | Client MiB | Engine MiB written | Write ratio | Cleaner commits | Peak backlog | Drain ms | Rebind ms | Reopen ms |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Inline | 0 | 876.35 | 5,145.10 | 5.87 | 102,389 | 20 | 0.508 | 269.7 | 1,033.1 |
| 2 | Worker | 0 | 876.35 | 5,135.27 | 5.86 | 102,182 | 521 | 0.498 | 273.7 | 1,036.9 |
| 3 | Worker | 100 | 876.35 | 5,144.98 | 5.87 | 102,413 | 26 | 0.273 | 266.8 | 1,037.4 |
| 4 | Inline | 100 | 876.35 | 5,129.91 | 5.85 | 102,073 | 18 | 0.332 | 280.2 | 1,035.4 |
| 5 | Inline | 100 | 876.35 | 5,133.17 | 5.86 | 102,134 | 15 | 0.338 | 280.1 | 1,033.2 |
| 6 | Worker | 100 | 876.35 | 5,149.66 | 5.88 | 102,514 | 19 | 0.256 | 277.7 | 1,037.1 |
| 7 | Worker | 0 | 876.35 | 5,148.88 | 5.88 | 102,461 | 36 | 0.241 | 280.1 | 1,034.4 |
| 8 | Inline | 0 | 876.35 | 5,144.23 | 5.87 | 102,336 | 17 | 0.786 | 268.9 | 1,036.8 |

## Procedure

On the client, optionally pass [`--queue-origins "$NEW_DIRECTORY"`](queue-origins.md#recording-and-checking-a-run) to `cycle_wire.py` to retain the first command in the worst queue on each connection per second. Collect these files on the client even when full server tracing is off.

Use two isolated Linux hosts and the [private mTLS setup](admission.md#separate-linux-hosts). Restrict server ports 6502 and 6590 to the client. Include the server private IP in its certificate. Set `TOWER_PASSWORD` on both hosts. Use the same revision of the repository, Linux SPDK with huge pages on the server and OpenSSL plus Python with redis-py on both. The client needs guest CPUs 0, 1 and 3. The server uses 2, 4, 6 and 8 for owners, 5 for the optional handshake worker and 9 for orchestration.

**This writes raw NVMe blocks. Use a newly provisioned, disposable, blank SSD dedicated to this test.** Check the device identity, size, mount status, partitions, signatures and holders before assigning the single test controller to SPDK. Keep the operating system on another device. Record the test controller's serial and PCI address before binding. Never use a drive with data to preserve.

Build the explicit `towerd_scratch` target in a release build with `TOWER_SPDK=ON` on the server. It is excluded from default builds. Build `latency` on the client. Run each side from its build directory with `ROOT` set to the absolute repository path, `SERVER` set to the private server IPv4 address and `PKI` set to that host's credentials directory.

Set `REBIND` to an absolute path to a trusted local executable supplied by the test operator. It receives the PCI address as its only argument after SIGKILL, with `TOWER_SCRATCH_SERIAL` in its environment. It must reclaim the controller, check all namespaces and restore the dedicated SPDK binding. A nonzero exit or a 60-second timeout stops the schedule. The server never resets hardware automatically. Validate this procedure on the specific disposable host before proceeding.

```bash
# Client
python3 -B "$ROOT/ci/cycle_wire.py" client "$SERVER" "$PKI" --pcie --separate-kernels
```

```bash
# Server, with SERIAL and BDF from the verified disposable controller
export TOWER_SCRATCH_SERIAL="${SERIAL:?}"
OUT=$(mktemp -d)
for trial in $(python3 -B "$ROOT/ci/cycle_wire.py" order --pcie); do
    mkdir "$OUT/$trial" || exit 1
    python3 -B "$ROOT/ci/cycle_wire.py" server "$SERVER" "$PKI" "$OUT/$trial" \
        --pcie --separate-kernels --scratch-pci "${BDF:?}" --scratch-rebind "${REBIND:?}" || exit 1
done
python3 -B "$ROOT/ci/wire_report.py" --pcie --separate-kernels --collect "$OUT" > pcie.jsonl
python3 -B "$ROOT/ci/wire_report.py" --pcie --separate-kernels --results pcie.jsonl
```

The [test-only region selector](../tests/scratch.hpp) checks the serial and namespace size at attach. Each trial has a distinct 512 MiB region in namespace 1. Slot one starts 512 MiB into the drive, slot eight ends at 4.5 GiB. Initialization checks **every page** of the selected region for zeros. It refuses to erase or reuse a region. The [isolation test](../tests/scratch_nvme.py) runs against an SPDK file target with guard pages, without PCIe access. Each region holds four contiguous 128 MiB shards. The normal server has no region selector.

Each trial preloads 58,000 mixed records, then runs 20 persistent connections for 60 seconds at 16,000 commands per second. The mix is 85% GET and 15% durable SET with 100 ms expiry on one in sixteen SETs. Keys are 8, 64 or 256 bytes with 1, 4 or 8 KiB values. Value caching is disabled. Compare persistent connections alone and 100 additional authenticated sessions per second, each with inline and dedicated handshake processing. Repeat in reverse order. A successful latency trial needs GET p99 below 250 µs from scheduled arrival and no refusals. Keep all trials, including misses.

After each trial kill the process, reopen its region without initialization and compare all expected values and expirations against a separate replay. Keep the per-owner counts. The elapsed reopen interval includes process startup, controller attachment, recovery, connection establishment and the first status checks. It excludes the full value comparison. This tests process loss with storage still attached. Power cuts and physical endurance require independent tests.

## Cold restore on a separate kernel

The [maintenance comparison](maintenance-queue.md#ssd-comparison) repeated the drill on a second pair of VMs after all timed commands completed. The [eight additional images](results/gce-maintenance-restored.jsonl) passed 928,000 checks across two opens and 32 post-restore writes. Use the same backup and restore commands below with the maintenance schedule and the additional option `--pcie-maintenance` on both invocations of the Python driver. Each backup uses its own named region from slots 26–33. Only the restored file copies receive test mutations.

On December 19, 2026 the [eight restored images](results/gce-pcie-restored.jsonl) passed **928,000 key checks**. The source exported all 32 shards after the forced restart schedule. A separate VM checked the archive and source receipt, restored each image to fresh files and compared all 58,000 expected values and absences. For each image the recipient then acknowledged four new durable SETs, killed the process and checked all keys again, including all 32 new values across the eight images. No source region was modified by these SETs.

Each 512 MiB export took 9.01–9.46 seconds and each file restore took 5.63–7.89 seconds, excluding transfer, startup and the full comparisons. The source receipt SHA-256 was `00f06d7dbd98a7cd76bf4da7542e5f33745e3222cec8a0be065de08628ed6966`. The [regression test](../tests/cycle_results.py) checks this digest, the two distinct kernel identities, the image manifests, generation totals, version digests and key counts against the first schedule. Raw backups and credentials stay outside the repository.

The [cold restore check](../ci/pcie_restore.py) works with the eight verified 512 MiB regions. Stop every writer and fence the test controller. Before any attachment after an abnormal exit, follow the [UIO restart procedure](#failed-recovery-on-direct-reattachment). On the source, run this from the build directory with the original scratch serial exported. The export path reads the test regions through SPDK and writes standalone backup files in a new private directory on a separate disk.

```bash
python3 -B "$ROOT/ci/pcie_restore.py" ./towerd_scratch ./towerctl_scratch \
    pcie.jsonl "$BUNDLE" --pci "$BDF"
```

Record the receipt digest from standard output. Transfer the bundle, the original schedule and the digest over authenticated channels to another Linux machine. The destination requires the normal file-backed server and verifier. Pass the original digest as EXPECTED. Never generate the expected digest from the received files.

```bash
python3 -B "$ROOT/ci/pcie_restore.py" ./towerd ./towerctl \
    pcie.jsonl "$BUNDLE" --expected "$EXPECTED" > restored.jsonl
```

The receipt binds each slot to its own backup manifest and shard generations. The destination requires a different running kernel. The [snapshot tool](../tools/snapshot.py) independently verifies each image before it can be opened. For each backup, start a new four-owner file server and compare all expected values and absences with the scheduled versions. Overwrite one key per owner with a fresh marker, require four acknowledgements, send SIGKILL and check the whole population a second time. No test mutations touch the source controller. The export and restore intervals cover the snapshot tool and verification, excluding transfer, server startup and value comparison.

This test covers moving a stopped guest PCIe database to a file-backed service on another kernel. Physical controller replacement, recovery after a building power interruption and failover under concurrent writes require separate evidence.
