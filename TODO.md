# TowerDB engineering tasks

See the [roadmap](docs/roadmap.md) for milestones and the [validation register](docs/validation.md) for what has been tested. The [Redpanda review](docs/redpanda.md) explains the performance experiments.

## Reactor and networking

Keep [SPDK](https://spdk.io/doc/nvme.html) for NVMe and Linux TCP for Redis clients during the runtime comparison. SPDK already uses [DPDK for its default environment](https://spdk.io/doc/porting.html). Using DPDK for client networking is a separate decision.

- [x] [Run pinned multicore file reactors](docs/server.md#multicore-file-reactors) with bounded forwarding, crash recovery and Redis compatibility checks.
- [x] [Compare one Seastar shard with the native SPDK reactor](docs/runtime.md) on loopback. Keep the native default. Both exceeded the latency budget.
- [x] [Run pinned native SPDK groups with one queue pair per owner](docs/owners.md). Compare one, two and four owners and check recovery under each layout.
- [x] [Trace the first late reply per connection](docs/routes.md) during the [multicore repeats](docs/owners.md). Measure time in each inbox, time on the owning reactor and time waiting for the originating socket. Vary client CPU allocation separately.
- [x] [Compare shared and rotating socket acceptance](docs/accept.md) with the same keys, owner count and client CPUs. Distinguish the first arrival from later backlog.
- [x] [Compare paced loopback with authenticated in-memory Redis](docs/pause.md). Measure thread CPU across long gaps and recovery from a missed arrival under continuous load.
- [x] [Attribute active gaps on loopback](docs/work.md) to storage progress, inbox handling, socket work and synchronous drains.
- [x] [Compare asynchronous overwrite reads](docs/probes.md) with full-key verification and bounded admission during the read.
- [x] [Start SET verification during an earlier read](docs/early-probes.md) with a reserved slot, full-key verification and the existing publication gate. Test native and Seastar, including process loss.
- [ ] Repeat early checks on independent storage and client hosts. Compare the first delayed read on each connection, grouped write counts and scheduled latency during sustained cleaning.
- [x] [Test four owners with controlled CPU contention](docs/contention.md), including reply timing, disconnect and shutdown.
- [x] [Compare polling and adaptive notification](docs/wide.md) on four owners with 256-byte keys and 8 KiB values. Retain the slow trials and reconcile storage refusals by owner.
- [x] [Check versioned writes and unread responses](docs/wide.md#versioned-crash-and-restore) on the original SPDK namespace and restored files. Compare bounded SET groups near the circular log reserve.
- [x] [Trace the first late reply at high occupancy](docs/read-queue.md#where-reads-wait) with the same four-owner workload. Separate client dispatch, cross-owner delay and cleaner publications.
- [x] [Test bounded GET progress during cleaning and foreground commits](docs/read-queue.md) against the original queue policy with ordered reads, disconnected clients and restart checks.
- [x] [Verify versioned GETs and SETs](docs/queue-recovery.md) on native and Seastar reactors under storage pressure, including unresolved replies and offline restore.
- [x] [Compare 90% and 94% triggers](docs/queue-recovery.md#earlier-cleaning-and-write-cost) with version-changing mixed pipelines and check page writes against relocation counts.
- [x] [Trace remaining foreground write delays and vary client CPU placement](docs/write-delays.md). Check scheduled P99 and P99.9 before changing any default.
- [x] [Compare client timer margins](docs/write-delays.md#client-timer-margin) with the same absolute schedule and pacing policy.
- [x] [Separate client wakeups from previous replies](docs/client-pacing.md#client-timing) and compare two polling workers with the sleeping client at the same offered rate.
- [x] [Measure full minutes and sweep offered rates](docs/client-pacing.md#one-minute-runs). Record outstanding requests at second boundaries and retain slow runs.
- [x] [Compare the longest exchanges with CPU time and independent guest scheduling gaps](docs/client-pacing.md#guest-cpu-observations). Repeat with no database or storage I/O.
- [x] [Compare progress across the client, reactor and SPDK queue](docs/progress.md) with and without cleaning on native and Seastar. Check the diagnostics against independent device delays and a paused server.
- [x] [Trace client and owner timings during full-value updates](docs/live-stalls.md). Distinguish the first blocking reply from the rest of the queue.
- [x] [Attribute GET waiting across subsequent replies](docs/live-stages.md) using client, owner, durable publication and target poller timestamps.
- [ ] Repeat the full stage comparison with matched uninstrumented controls and independent storage. Measure how much queued time is eligible to bypass safely.
- [ ] Investigate the [SET receive timeout at 200,000 keys](docs/reclaim-reads.md#interrupted-minute-at-200000-keys). Compare gaps between client socket checks with owner and target timing and verify the unconfirmed write independently.
- [ ] Identify the cause of the [earlier failed request and shutdown timeout](docs/appends.md#recovery-under-load). Preserve the first client failure and pending publications if it recurs.
- [ ] Repeat the [independent timing control](docs/client-pacing.md#timing-without-towerdb) and sustained runs on dedicated CPUs and a separate client. Repeat the [one-minute comparison](docs/progress.md) with and without cleaning, including untraced controls. Keep the client's scheduled arrival clock separate from host-local queue measurements.
- [x] [Compare native and Seastar with clients on Linux and macOS](docs/desktop-path.md). Recover each committed log in the opposite runtime and account for writes during expiry and cleaning.
- [ ] Repeat the Seastar comparison on dedicated CPUs with a physical NVMe target before choosing a production multicore runtime. Preserve ordering, shutdown, recovery, bounded admission and background progress.
- [x] [Compare direct TCP, local mutual TLS and two-host mutual TLS](docs/network.md#two-host-spdk-comparison) on the same SPDK server with verified replies. Retain all trials, including the uniform run with a multi-second backlog.
- [x] [Pair client and server request traces](docs/stalls.md) across a rate sweep. Record both publication barriers, dispatch lateness and gaps between socket polls.
- [x] [Separate proxy and TLS costs](docs/stalls.md#separating-proxy-and-tls-costs) on loopback. Compare backend queue counts with paired stalls on direct TCP.
- [x] [Replay both workloads between VMs](docs/network.md#two-host-replay-with-paired-traces) and identify the first blocking SET in each high-rate trace. The earlier multi-second backlog remains unexplained.
- [x] [Compare PING, cached 8-byte GETs and cached 8 KiB GETs](docs/network.md#ping-and-cached-get-controls) over the same authenticated two-host route. Even PING exceeded 250 µs at P99.
- [x] [Measure time before admission and after send on loopback](docs/stalls.md#timing-both-sides-of-the-reactor) with authenticated direct TCP, a local proxy and mutual TLS.
- [x] [Compare two TLS polling workers with the blocking driver](docs/wire.md#ping-and-cached-reads) and verify versioned four-owner traffic over an internal bridge.
- [x] [Measure how often the client checks pending connections](docs/wire.md#how-often-the-client-checked-for-replies) and associate blocked GETs with the first operation in each backlog.
- [x] [Compare one and two dedicated HAProxy workers](docs/proxy.md) with and without busy polling, keeping mutual TLS and the same client schedule.
- [x] [Pair client and server requests with proxy callbacks](docs/proxy.md#timing-the-proxy-and-the-database) on one VM. Retain the slow runs and count the backlogs associated with each first request.
- [x] [Compare both client and proxy policies](docs/proxy.md#client-and-proxy-combinations) on a private bridge. Verify the dedicated proxy setting in the two-host runner.
- [x] [Stream scheduled windows](docs/stream.md) across the entire versioned load. Check a multi-minute run beyond the request-history limit and compare final versions with an independent reverse scan.
- [x] [Compare both client workers with an independent observer](docs/pulse.md) on a spare CPU, test controlled client and server stops, and measure slow reads outside the recurring clock interval.
- [x] [Terminate mutual TLS on each native connection owner](docs/native-tls.md) and compare with a polling proxy. Preserve certificate checks, AUTH and the durable acknowledgment boundary.
- [x] [Verify native TLS during reclamation on four controllers](docs/native-tls.md#larger-working-set). Compare controller write counters and check every version and expiry after process loss.
- [x] [Compare storage owner progress with client scheduling](docs/owner-watch.md) through an encrypted five-minute trial, including an independent calibration and recording after server process loss.
- [x] [Compare storage target progress and client reporter placement](docs/target-watch.md) against server and client gaps. Calibrate with the target stopped independently of the server.
- [x] [Measure connection turnover during active reads and reclamation](docs/admission.md). Check handshake CPU, admission delays, the shared pending limit and recovery.
- [x] [Compare native TLS and a dedicated polling proxy](docs/admission.md#comparing-tls-placement) at 100 new sessions/s with the same authentication, durable workload and persistent controls.
- [x] [Saturate the pending limit during sustained traffic](docs/admission.md#saturating-the-pending-limit) with partial handshakes and connections awaiting AUTH. Verify slot release, accepted writes, recovery and latency on established clients.
- [x] [Compare native handshakes inline and on an extra CPU](docs/admission.md#isolating-native-handshakes). Keep the original socket owners and validate the TLS handoff, pending limit, authentication, process recovery and shutdown with partial handshakes.
- [x] [Fill the global client limit with the handshake worker enabled](docs/native-tls.md#reproduction-and-tests). Exercise the final available socket, existing durable operations, excess connection refusal and slot reuse.
- [x] [Compare both native handshake placements and polling HAProxy on independent kernels](docs/remote-tls.md). Repeat in both orders and retain every missed deadline.
- [x] Repeat the [58,000-key virtual PCIe comparison](docs/remote-ssd.md#guarded-restarts-on-eight-regions) on fresh regions with the UIO startup guard and operator-controlled reset. Verify every acknowledged value or expected expiry after each forced stop.
- [x] [Compare cleaning with a larger log](docs/ssd-space.md#matched-results-on-virtual-nvme) using identical client schedules. Attribute prior-reply waits and match client and server durations for each request.
- [x] [Compare 20 and 60 connections over private TLS](docs/ssd-space.md#connection-count-results) on the same virtual SSD with and without cleaning. Check the per-key connection assignment, scheduled p99, round trips and blocked time.
- [x] [Match a minute of client and server requests](docs/ssd-space.md#which-requests-held-up-the-most-reads) on the virtual PCIe fixture, then identify the earlier exchange that occupied the connection during the most subsequent GET waiting time each second.
- [x] [Intersect owner queues with foreground work and grouped publication](docs/ssd-space.md#what-ran-while-sets-were-queued) on the same host clock, checking all five paired recordings.
- [x] [Measure cleaning and expiry while SETs wait](docs/maintenance-queue.md#ssd-comparison). Capture client polling gaps and owner progress for four full minutes, compare four controls in both orders and bound the share of the slowest reads spent behind SET stages.
- [x] [Separate descriptor command completion](docs/ssd-commands.md) from the surrounding reactor work and data writes. Keep both durable barriers and compare with uninstrumented runs.
- [x] [Record every write and flush during a live workload](docs/publication-trace.md). Match foreground publications to both barriers, check per-second totals and measure overlap with the slowest reads through restart.
- [ ] Repeat the complete command recording on independent hosts. Compare intervals with frequent completion checks against those containing polling gaps, including the first delayed writes before the backlog.
- [x] [Calculate the time remaining on each GET](docs/read-path-budget.md) after removing dispatch, queue, handoff and read intervals. Reconcile all 1,632,000 reads against the original client timing and width counts.
- [x] [Compare cache disabled and a measured cache budget](docs/resident-reads.md) on the same virtual SSD workload. Report hits, allocation, 8 KiB reads, durable admission, p99 and the cost of sending replies on local and forwarded paths.
- [x] [Test smaller cache budgets](docs/resident-reads.md#when-the-cache-is-smaller-than-the-log) on the same SSD and compare the number of GETs reaching storage with the exact latency deadline counts.
- [x] [Compare log-order cache placement with physical placement](docs/ring-cache.md) at two memory budgets. Check publication failures, process loss and a cold reopen on the other runtime.
- [ ] Repeat log-order cache tests on separate hosts with physical NVMe. Include skew, a working set larger than RAM and recovery before the cache fills.
- [x] [Tag each GET locally](docs/stall-chains.md#which-gets-missed-the-deadline) as cached, issued to storage or handled without a plan. Reconcile scheduled p99 and exact late counts by path, with uninstrumented controls at each cache size.
- [x] [Bound how much of the original waiting could fit inside one pause](docs/remote-ssd.md#how-much-waiting-could-a-single-pause-explain) on each connection. Check the bound against the client schedule across all 20 lanes.
- [x] [Recover sparse staging timestamps from the original SSD capture](docs/ssd-staging.md). Verify the scheduled values and deadlines, bound prior-reply waits and check whether other owners made progress during the last burst.
- [x] [Bound client dispatch and storage owner entry](docs/ssd-staging.md#before-the-write-reached-its-owner) in the final SSD burst. Separate evidence from expiry timestamps and conditional evidence from the original append order.
- [x] [Count concurrent overdue GETs in the original SSD capture](docs/ssd-staging.md#how-many-connections-were-behind-at-the-same-instant) across both client polling threads.
- [x] [Reconstruct the longest scheduled GET](docs/stall-chains.md) on 14 recorded remote minutes and two local repeats. Check the first and last exchange in each delay and match client and server measurements for all 840 remote one-second RTT maxima.
- [x] [Time socket readiness, TLS calls and owner handoffs](docs/socket-endpoints.md) on one Linux clock with a response-only control. Separate earlier exchanges from each delayed GET.
- [x] [Locate client polling gaps](docs/worker-gaps.md) on the timeline of each thread, including progress on other sockets and all four owners. Compare runs with and without worker recording.
- [x] [Compare simultaneous client and owner delays with independent host and guest progress](docs/host-progress.md) in both orders with two controls.
- [x] [Bound client and server contributions for all 14 two-host SSD recordings](docs/exchange-bounds.md). Check the clock model against shared-clock trials and compare recurring delays with the seven original bursts.
- [ ] Repeat on dedicated hosts. Measure progress outside the guest alongside endpoint-local timings and uninstrumented controls. Check the original and rotated descriptor layouts under the same load.
- [ ] Repeat tagged partial-cache reads on independent hosts. Measure access skew and working sets larger than memory.
- [x] [Swap address reuse and write order](docs/write-order.md) in a separate storage fixture. All sixteen trials kept both barriers and verified every page after a clean detach. Replaying shorter writes removed the long queues in the calculation.
- [x] [Find the shortest measured sequences that can build 47 ms of latency](docs/write-bursts.md). Check simultaneous writes on all owners and replay identical service durations in different orders.
- [x] [Compare repeated address patterns at burst onset](docs/write-onsets.md) against possible combinations of completed writes in the original SSD capture.
- [x] [Change rate, starting addresses and per-owner offsets independently](docs/phase-controls.md) in a local storage fixture. Check recurring slowdowns against CPU-only controls with and without host observations.
- [x] [Compare guest CPU time with thread progress](docs/phase-controls.md#does-linux-see-a-thread-switch-during-the-pause) in three predicted windows. Check thread switches, container throttling and sleep and compute controls.
- [ ] Repeat those controls on a dedicated PCIe fixture. Track CPU progress independently during time windows without storage requests. Check whether slow writes follow elapsed time, operation count or physical alignment.
- [x] [Test a 512-page descriptor rotation](docs/descriptor-rotation.md) after interrupted publications, slot wrap, foreign metadata and process loss. Compare with a two-page control at equal data capacity under remote mTLS.
- [x] [Define an opt-in format for rotated NVMe sets](docs/rotated-set.md), verify conversion and rollback through the existing backup format and test interrupted installation and publication.
- [ ] Repeat descriptor placement on independent physical drives and validate acknowledged writes across power interruption. Compare two-page and rotated sets at equal logical capacity. Retain the [original burst windows](docs/remote-ssd.md#what-caused-the-47-ms-tail) until the trigger can be reproduced.
- [ ] Repeat with physical NVMe and a larger working set. Check the 8 KiB class, worst second and exact deadline counts during sustained turnover with and without a spare handshake CPU.
- [x] [Check exact p99 deadline counts](docs/deadlines.md) and consecutive misses across the five-minute runs. Distinguish histogram rounding from actual late reads.
- [ ] Repeat [five-minute encrypted trials](docs/stream.md) with a separate client and physical storage. Record host-local scheduling pauses, first late requests, queue depth and recovery after each pass. Repeat the [reporter placement comparison](docs/target-watch.md) there.
- [ ] Separate client scheduling and proxy processing on the private two-host route. Use host-local intervals. Test closer host placement separately with the same authentication and TLS.
- [x] [Check queued SET overwrites in parallel](docs/probes.md#parallel-checks-for-queued-overwrites) using bounded DMA slots. Preserve independent reads, ordering, both barriers and restart checks on native and Seastar.
- [x] [Replay the first 215,622 requests on the affected owner](docs/group-probes.md#replay-on-the-affected-owner). Check both read orders, clock adjustments and the payload and deadline after reopening.
- [ ] Isolate the [premature expiry at key 3,351](docs/group-probes.md#interrupted-comparison). Preserve the SET and GET clock intervals, owner expiry decision and recovered record if it recurs.
- [x] [Read past a blocked queue head during a durable commit](docs/independent-gets.md). Enforce dependency and work limits, inject commit faults, test native and Seastar, and measure use under encrypted load.
- [x] [Check queued reads during maintenance](docs/independent-gets.md#reading-during-maintenance), including expiry rollback, a detached writer and a full-value comparison in both orders.
- [x] [Yield during owner-local MGET](docs/async-mget.md). Check ordering, collisions, TTL, independent reads, disconnects, cross-runtime restart and encrypted load with a separate array client.
- [x] [Repeat the encrypted array schedule](docs/async-mget.md#matched-admission-and-stall-timing) with matched TLS limits. Compare client, owner and target timing with untraced runs. The original 2.62 s run lacks a per-request trace.
- [ ] Separate client startup delays from sustained stalls on dedicated hosts. Interleave traced and untraced runs. Keep startup and backlogged GETs in the reported p99.
- [x] [Compare bounded groups of queued SETs](docs/stalls.md#sharing-publication-between-queued-sets) with individual publication, retaining both flushes and crash recovery checks.
- [ ] **Evaluate [DPDK networking](https://doc.dpdk.org/guides/prog_guide/ethdev/ethdev.html) only if the two-host measurements show a network bottleneck.** Compare a userspace TCP implementation with tuned Linux TCP on the same hosts. Require Redis client compatibility, equivalent transport security and a repeatable end-to-end benefit that justifies dedicated cores and NIC ownership.

## Reactor reliability

- [x] [Handle native shutdown outside asynchronous signal handlers](docs/server.md#shutdown-signals) and verify prior acknowledgments across worker, single-reactor and group restarts.

- [x] Drive reactor deadlines and expiry from independent virtual clocks. Replay 128 commit and completion schedules and check recovery. See the [R2 review](docs/redpanda.md#r2-and-towerdb).
- [x] Check [durable publication, dependent reads and reply lifetime](docs/redpanda.md#checking-publication-order-with-tla) in a bounded TLA+ model with fault controls.
- [x] [Model bank switching and reuse](docs/operations.md#checkpoint-interruption-and-extent-reuse) and replay 1,368 cases with and without overlapping checkpoint requests.
- [x] [Compare bounded read batches with inline waits](docs/stalls.md#yielding-between-read-batches) during mixed traffic and cleaning. Keep the experimental option off by default.
- [x] [Compare work budgets against both policies](docs/scheduling.md) under sustained demand. Check out-of-order read completions and expiry progress.
- [x] [Compare high-rate backlog with and without checkpoint activity](docs/pressure.md) and pair client delays with maintenance intervals.
- [x] [Compare asynchronous checkpoint reads](docs/async-checkpoint.md) against synchronous slices at both target sizes. Test foreground mutations, shadow abandonment, bank reuse and recovery.
- [x] [Compare full and selective mirroring](docs/mirrors.md), check collisions, paired updates and deletes during checkpoint reads, and account for destination writes and minimum source headroom.
- [x] [Compare bounded scans of vacant index positions](docs/sparse.md) with the normal checkpoint cursor during a repeatable burst and the 85/15 workload.
- [x] [Separate destination probes, appends and publication](docs/work.md) during asynchronous copying.
- [x] [Measure full and deferred mirroring at two live fill levels](docs/fill.md) with 256-byte keys, 8 KiB values and explicit capacity error counts.
- [x] [Check the latest acknowledged overwrite](docs/operations.md#checking-versions-across-spdk-export-and-restore) across high-fill SPDK restart, file restore and deliberate rollback of one key.
- [x] [Compare smaller steps between checkpoints](docs/step.md) with unchanged publication barriers and per-command storage error counts.
- [x] [Test skipping empty slots during high live fill](docs/scan.md) at the default checkpoint step.
- [x] [Trace high-fill refusals and the first missed arrival per connection](docs/refusals.md) with free pages and bank switch times.
- [x] [Compare asynchronous destination writes](docs/appends.md) with the synchronous baseline and test reuse after a partially staged batch exhausts the destination.
- [x] [Compare smaller reclamation units with whole-bank copying](docs/ring.md) on the same device under sustained load and bursts. Check admission, write amplification, tail latency and recovery.
- [x] [Compare 42.2% and 84.4% physical occupancy](docs/ring-density.md) with the same network workload, then vary the cleaning trigger on the smaller device.
- [x] [Overlap GETs with circular-log reclamation](docs/async-reclaim.md). Preserve the final flush before reuse and check scheduled GET P99, refusal counts and drain time together.
- [x] [Give a queued SET a bounded wait at the relocation reserve](docs/async-reclaim.md#waiting-for-space) and test refusal when all records are live.
- [x] [Test earlier cleaning under pressure](docs/async-reclaim.md#cleaning-through-live-records). Account for extra waits and any remaining refusals.
- [x] [Trace scheduled GET outliers through asynchronous reclamation](docs/reclaim-traces.md). Compare observed completion intervals, active work and client scheduling with and without CPU samples.
- [x] [Pace automatic cleaning by newly appended pages](docs/reclaim-pacing.md). Check idle progress on native and Seastar and compare controller writes, queueing and restart on matching full-value images.
- [x] [Measure writes after the client exits](docs/settled-cleaning.md) until automatic cleaning and expiry settle. Include a sustained load larger than the log and measure latency after turnover.
- [ ] Compare an explicit complete quiet lap after the automatic threshold stops cleaning. Account for the residual stale pages on identical images. Repeat high-fill and sustained tests on dedicated hardware before choosing a default.
- [x] [Compare separate and combined cleaner reads on identical million-key images](docs/reclaim-reads.md#one-million-full-values). Include backlog, drain time, controller writes and full recovery.
- [ ] Repeat the million-key comparison in both orders with the [calculated no-cleaning control](docs/reclaim-reads.md#predicting-when-cleaning-could-start). Keep the same files, arrivals and durability. Check storage latency independently from client scheduling.
- [x] [Combine adjacent cleaner reads](docs/reclaim-reads.md), reuse reserved DMA slots and exercise physical wrap, cache holes, interruption and recovery on the native and Seastar paths.
- [x] [Compare adjacent relocation writes in one transfer with separate submissions](docs/coalesce.md). Retain the same recovery protocol and measure scheduled GET P99, errors and write cost.
- [x] [Check the circular cleaner across eight physical fill levels](docs/ring.md#physical-occupancy). Restore progress after a mutation behind the scan cursor and reserve space for a full relocation pass.
- [x] [Measure admission and index probes through repeated delete and expiry cycles](docs/ring-churn.md) at a fixed population. Verify the same keys after restart.
- [x] [Check admission during network deletes and expiry](docs/route-capacity.md#expired-keys-and-replacement-writes) with automatic cleaning and replacement keys on the same owners. Count refusals by cause and verify recovery.
- [x] [Compare expired misses and time to release slots](docs/expiry.md) on 16,384 maximum-sized records with repeated skewed bursts, concurrent cleaning, three budgets and a Seastar comparison.
- [x] [Schedule replacement writes 100 ms after expiry](docs/expiry.md#replacement-writes-scheduled-at-100-ms) on the RAM target and check per-owner refusals, foreground tails, retries and recovery.
- [x] [Overlap expiry DMA and durable tombstone publication with GETs](docs/async-expiry.md) in both runtimes. Verify cold and cached reads, clock rollback, crash recovery and offline restore.
- [ ] Measure expiry under sustained near-capacity churn on physical NVMe. Compare bounded synchronous expiry with overlapped candidate reads, including miss P99, page writes and replacement refusals at a fixed deadline.
- [ ] Measure the cost of each work class and the gap between socket polls on dedicated hardware before testing a deficit scheduler.
- [x] [Compare up-front checkpoint memory and incremental reset](docs/operations.md#reserving-checkpoint-memory) with allocation on demand.
- [x] [Bound scheduled turnover for 100 billion keys](docs/live-churn.md#can-the-schedule-turn-over-every-log) from the routing histogram. Cross-check the smaller workloads against the exact per-owner schedule.
- [x] [Count hash routing for 100 billion IDs](docs/route-capacity.md), size equal slices and verify admission and recovery on small live reactors.
- [x] [Load and verify bounded ranges of live 8 KiB values](docs/live-capacity.md) through four-owner SPDK restart. Cross-check both ends of the 100B population and test refusals at the predicted limit.
- [x] [Use multiple NVMe controllers on one host](docs/nvme-set.md). Bind owners to persistent device identities. Refuse missing, duplicated and reordered members before writing. Verify export and restore on RAM-backed targets.
- [ ] Test the multi-controller PCIe path on independently powered physical devices, including device removal, misconfiguration, interrupted installation, long idle connections and an offline replacement drill.
- [x] [Resume interrupted capacity loads](docs/live-capacity.md#resumable-initial-loads) from a checksummed journal. Check prior values, reject foreign keys and verify the full population after reopening.
- [x] [Resume a million full-sized records](docs/live-capacity.md#one-million-full-values) through client, server and NVMe/TCP target interruption. Verify all bytes, controller write counts and generations.
- [x] [Read consecutive committed pages during recovery](docs/storage.md#bounded-recovery-reads). Test both layouts, partial records, wrap gaps and corrupt data while preserving the original validation and publication order.
- [x] [Group initial inserts by owner](docs/live-capacity.md#conditional-batches) using MSETNX. Preserve existing keys on conflict, compare with Redis and reconcile partially acknowledged chunks after a crash.
- [x] [Compare restart cost for a million full values](docs/live-capacity.md#million-record-recovery-comparison). Reverse run order, verify the same population and reconcile all four devices before issuing verification reads.
- [x] [Compare full-size grouped inserts and individual requests](docs/live-capacity.md#measuring-conditional-inserts). Reconcile per-owner device writes, reopened values and publication counts against an independent routing calculation.
- [x] [Verify one million mixed-size keys after an 85/15 schedule](docs/file-cycle.md) with 100 ms expiry, four file-backed SPDK controllers, encrypted connections and abrupt process loss.
- [x] [Reconcile concurrent INFO reports](docs/file-cycle.md#storage-traffic-and-recovery) with the same per-owner sample for totals and details. Retain the original discrepancy and compare both builds.
- [x] [Test an optional pause after automatic relocation](docs/cleaning.md#idle-progress) with frozen-clock coverage for urgent work and an idle restart drill for the native and Seastar pollers.
- [x] [Compare one and four NVMe/TCP target pollers](docs/target-cores.md) on identical images. Verify actual I/O queue placement, barrier counts and recovery.
- [x] [Repeat in both orders without owner timing](docs/target-cores.md#without-owner-timing). Compare scheduled arrivals, dispatch, round trip and backlog, including drain time.
- [x] [Split each of 20 logical client streams by key](docs/stream.md#comparing-independent-keys-on-more-connections) to measure socket waiting without changing the schedule or reordering a key. Verify each connection against the expected requests.
- [x] [Compare 20, 40 and 60 persistent connections](docs/socket-count.md) on the same million-key images, with both orders, per-connection counts and complete restart checks.
- [ ] Repeat the target comparison with an isolated storage host and independent load client. Retain per-device write and flush measurements alongside client backlog to investigate multi-second stalls.
- [x] [Count storage commands lasting at least 250 µs](docs/cleaning.md#timing-storage-commands) and separate those with long completion-check gaps. Check every owner against its 5 ms event log.
- [x] Test [4 ms pauses between cleanup operations under traffic](docs/cleaning.md#testing-a-4-ms-pause) on identical images in both orders. Verify all key states after process loss.
- [x] Compare the [million-key schedule](docs/cleaning.md#matched-trials) with and without cleaning. Keep the data and storage geometry fixed. Collect storage completion and socket polling intervals, dispatch time and end-to-end tails.
- [x] [Check the routed population against live key and page limits](docs/live-capacity.md#checking-a-planned-population-against-the-live-server) before a load and compare owner counts after recovery.
- [x] [Run timed traffic on the checkpointed capacity population](docs/live-churn.md) and verify every ID after process loss without keeping per-key client state. Check both 16,000 and one million full values.
- [ ] Load all 100 billion records on one host, compare the live distribution with the routing histogram, restart and verify every value. Measure resident memory, hardware capacity, steady-state admission and latency separately.
- [x] [Allocate all expiry metadata](docs/expiry.md#full-size-deadline-arrays) for both the four- and 64-owner layouts from the 100 billion ID scan and verify deadlines and resident memory.
- [x] [Reproduce refusals behind a long run of live records](docs/prefix.md) and compare scaled cleaning on native and Seastar. Check versions and publication faults.
- [x] [Compare mixed record sizes](docs/prefix.md#mixed-record-sizes) at equal occupied pages with 90% and 94% triggers. Count remaining extents, compare group sizes and reconcile versions on native and Seastar.
- [x] [Schedule independent mixed-size reads](docs/independent.md) while three writers update hot keys on native and Seastar. Check versions and page counts at 90%, 93% and 94%.
- [x] [Pack live records within one cleaner slice](docs/packing.md) and check read and write costs, crash recovery and two-owner restore.
- [x] [Compare mixed-size overwrites and expiry across all keys](docs/packing.md#overwrites-and-expiry-across-the-whole-population) at six starting fill levels. Check every refusal and reopen.
- [x] Measure [scheduled latency during updates and expiry with packing](docs/backlog.md) and [replay the five early refusals at 99%](docs/packing.md#replaying-the-five-refusals) under bounded SPDK reclamation.
- [x] [Verify four-owner reads after updates and expiry](docs/cycle.md), including exact refusals, version replay and recovery after process loss at two fill levels.
- [x] [Compare asynchronous overwrite verification and bounded cleaning for SET EX and PX](docs/cycle.md#expiring-writes-under-pressure) under pressure.
- [x] [Trace the first exchange in each socket backlog](docs/backlog.md), isolate the overwrite read and extra cleaner wait, and measure the latter without tracing.
- [ ] Repeat the [packing comparison](docs/backlog.md#packing-at-two-fill-levels) and [TTL options](docs/backlog.md#separating-the-two-ttl-options) on dedicated hosts. Record remote p99, handoff delays, refusals, cleaning intervals and device writes.
- [x] [Collect offline controller health and endurance counters](docs/operations.md#measuring-controller-and-media-writes). Reject replaced devices and unavailable media evidence in qualification mode.
- [ ] Measure steady-state wear with mixed record sizes on physical NVMe. Verify the tradeoff between relocation cost and admission at 90%, 93% and 94%.
- [x] [Compare glibc and mimalloc under shard imbalance](docs/allocator.md). Measure RSS, bytes per configured key, cross-thread frees, reply reuse and scheduled latency.
- [x] [Reuse the native poll descriptor array](docs/allocator.md#polling-while-a-read-is-outstanding) and check C++ allocations while a GET is waiting for delayed storage.
- [ ] Repeat the allocator comparison on dedicated CPUs with a separate client and a larger working set. Measure full-process RSS with live keys and during recovery. Keep the allocator and the reply policy independent.

## Backup and recovery

- [x] [Verify a stopped SPDK database without exporting it](docs/operations.md#inspecting-a-stopped-nvme-database). Reject corrupt records, changed commits and misplaced keys before printing any owner results.

- [x] [Verify concurrent owner-local MSETNX, MSET and DEL](docs/operations.md#concurrent-group-witness) across server loss with a separate ledger, lost replies and torn-group rejection.

- [x] [Restore verified backups onto blank replacement SPDK namespaces](docs/replacement.md). Test one, two and four owners, interrupted publication, repeated installation, wrong serials, wrapped data and durable updates after restart.
- [x] [Restore eight stopped PCIe databases on a separate guest](docs/remote-ssd.md#cold-restore-on-a-separate-kernel). Validate every version and expiry, mutate the file copies and verify all keys again after process loss.
- [ ] Repeat on an independently powered replacement SSD. Verify exports and acknowledged writes across physical power interruptions with the client and ledger outside the fault domain. Measure restore duration and device writes at scale.

## Measurement protocol

Start with the 85/15 workload and 8 KiB values. Keep the durable acknowledgment boundary fixed. Repeat with a hot set and a working set larger than cache. Reverse trial order and publish all passes with response checks, offered and achieved load, errors and CPU use. Confirm any latency gain without profiling. The client GET P99 target is under 250 µs.
