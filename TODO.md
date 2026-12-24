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
- [x] [Cache exact keys for overwrites](docs/overwrite-cache.md) under a per-owner limit. Check collisions, expiry, eviction, durable ordering, process loss and both runtimes. Compare with an uncached control during cleaning.
- [ ] Measure a partially resident overwrite key set with a separate client and physical NVMe. Sweep key popularity and compare time waiting on the same connection, storage reads, GET service and scheduled p99 at equal memory cost.
- [x] [Resume queued GETs during an outstanding overwrite check](docs/probe-queue.md). Preserve barriers, the owner read limit, group ordering and progress on maintenance. Compare native and Seastar, including cold reopens.
- [x] [Publish verified overwrites while unrelated GETs are outstanding](docs/publish-gets.md). Check torn writes, group atomicity, collisions, recovery, native and Seastar reply ordering and scheduled latency.
- [ ] Repeat overlapping publication on separate physical client and storage hosts. Measure progress gaps at the first late exchange, both flush times, outstanding read lengths and subsequent lane waits at equal offered load.
- [x] [Capture the owner’s clock and stored deadlines at SET and GET](docs/expiry-decisions.md). Verify the timing bounds, preserve incomplete-run evidence and reconcile the four exported images against server replies.
- [x] [Look past a blocked GET or plain SET during an overwrite check](docs/probe-scan.md) with a bounded search. Test both runtimes, forwarded requests, grouped faults and both orders of the 85/15 comparison.
- [x] [Compare GET progress during SET checks on two hosts](docs/probe-hosts.md) with recording enabled and disabled. Check GET and SET service, drain, worst seconds, first late reads, grouped writes and recovery.
- [ ] If the expiry discrepancy for [key 1,504](docs/probe-queue.md#an-interrupted-control-and-a-clock-change) recurs, record the owner clock at SET staging and GET decision alongside the client brackets and offline export.
- [x] [Separate long reads from concurrent SETs on virtual NVMe](docs/qpair-clock.md). Compare queued and early checks on separate hosts. Capture the last empty completion poll, callback, per-owner cleaning and untraced controls.
- [x] [Test a soft limit of two concurrent automatic cleaners](docs/cleaner-slots.md) on a local controller. Bound the delay, allow immediate work under space pressure and measure progress, free pages, refusals, GET deadlines and cold recovery in both orders.
- [x] [Run on independent target, client and database VMs](docs/isolated-hosts.md). Check every over-limit interval for a timeout or urgent start. Record the first failed attempt, retry count, maximum retry gap, thread CPU time and actual cleaning interval.
- [x] [Export existing client samples after untraced controls](docs/isolated-hosts.md#keeping-client-arrival-records-on-controls). Trace the largest prior-reply wait in each recorded second to the first exchange on that connection and check the clock bounds.
- [x] [Compare two TCP segment sizes](docs/segments.md) with individual arrivals on every control. Match client progress, Linux receive timestamps and application send markers to the first delayed exchange. Reconcile target writes with the engine after initialization.
- [ ] Measure both hosts’ scheduling gaps, per-flow transmit and receive queues, overwrite probes and both flush intervals on dedicated physical NVMe. Retain client arrival output on all controls.
- [ ] [Separate long reads from concurrent SETs](docs/probe-hosts.md#why-the-uncached-reads-still-miss) on dedicated physical NVMe. Compare baseline and early checks with a separate client. Measure submission, last empty poll, observed completion and overlapping cleaning on each owner. Include untraced controls and preserve both durability barriers.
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
- [x] [Repeat the complete command recording on independent hosts](docs/paired-ssd.md#which-step-holds-up-a-reply). Compare intervals with frequent completion checks against those containing polling gaps, including the first delayed writes before the backlog.
- [x] [Calculate the time remaining on each GET](docs/read-path-budget.md) after removing dispatch, queue, handoff and read intervals. Reconcile all 1,632,000 reads against the original client timing and width counts.
- [x] [Compare cache disabled and a measured cache budget](docs/resident-reads.md) on the same virtual SSD workload. Report hits, allocation, 8 KiB reads, durable admission, p99 and the cost of sending replies on local and forwarded paths.
- [x] [Test smaller cache budgets](docs/resident-reads.md#when-the-cache-is-smaller-than-the-log) on the same SSD and compare the number of GETs reaching storage with the exact latency deadline counts.
- [x] [Compare log-order cache placement with physical placement](docs/ring-cache.md) at two memory budgets. Check publication failures, process loss and a cold reopen on the other runtime.
- [ ] Repeat log-order cache tests on separate hosts with physical NVMe. Include skew, a working set larger than RAM and recovery before the cache fills.
- [x] [Tag each GET locally](docs/stall-chains.md#which-gets-missed-the-deadline) as cached, issued to storage or handled without a plan. Reconcile scheduled p99 and exact late counts by path, with uninstrumented controls at each cache size.
- [x] [Bound how much of the original waiting could fit inside one pause](docs/remote-ssd.md#how-much-waiting-could-a-single-pause-explain) on each connection. Check the bound against the client schedule across all 20 lanes.
- [x] [Recover sparse staging timestamps from the original SSD capture](docs/ssd-staging.md). Verify the scheduled values and deadlines, bound prior-reply waits and check whether other owners made progress during the last burst.
- [x] [Bound client dispatch and storage owner entry](docs/ssd-staging.md#before-the-write-reached-its-owner) in the final SSD burst. Separate evidence from expiry timestamps and conditional evidence from the original append order.
- [x] [Reconstruct the original SSD socket placements](docs/ssd-routes.md) from acceptance and forwarding counters. Bound delays before sending on both routes and check against the surviving expiry timestamps.
- [x] [Route each request to its key's owner](docs/owner-sockets.md) while preserving the original 20 serial streams. Verify server forwarding counters, repeat with a control at the same connection count and check recovery after log turnover.
- [x] Repeat the [reply slot experiment on separate VMs](docs/remote-reply-slots.md) at equal TLS socket placement and load. Compare server CPU per forwarded command, scheduled GET p99 and outstanding work at each second boundary.
- [x] [Measure retransmission counters on both ends](docs/reply-tcp.md) of traced TLS requests. Keep the final open interval per connection separate. Verify the recovered values and expiry status after two local process kills.
- [x] [Compare TCP counters on separate hosts](docs/remote-tcp.md) with four traced minutes, four controls and guarded recovery. Measure the overlap between slow writes and GETs waiting on preceding replies.
- [x] [Combine adjacent writes within a queued SET group](docs/set-runs.md). Check wrapping, both flushes, interrupted 48 KiB transfers, cross-runtime reopens and the opportunity in the remote traces.
- [x] [Compare descriptor FUA with a second explicit flush](docs/descriptor-fua.md). Check ordering, recovery after submission and completion failures, shared SETs, cleaning and deadline behavior. Capture the pending command during a simulated missing reply.
- [ ] Repeat both publication modes on direct PCIe with a separate client and power interruption equipment. Include ordinary and rotated descriptors. Reproduce the [five-second SET timeout](docs/descriptor-fua.md#the-interrupted-control) with command ages on every owner and independent host progress timestamps.

- [x] [Expose pending commands and long callbacks in INFO](docs/server.md#live-nvme-latency-counters) for native and Seastar reactors. Compare per-owner counts with a separate SPDK target and observe an outstanding command during a controlled pause.
- [x] [Compare inline and asynchronous file syncs](docs/flush-target.md) on one SPDK target thread. Retain both barriers, inject submission and completion errors, and verify acknowledged values on the stock target.

- [ ] Repeat the [four-owner slowdown](docs/remote-tcp.md#the-storage-path-during-the-bursts) with independent physical controllers. Keep the 85/15 schedule, both durability barriers and untraced controls. Record command overlap and completion-check gaps on each controller.
- [ ] Capture the start of the [206.9 ms SET backlog](docs/remote-reply-slots.md#checking-the-original-47-ms-tail) if it recurs. Record per-socket retransmission timing at each endpoint, client progress and the first pending storage request. Compare with untraced controls.
- [x] [Keep PING on the authenticated socket owner](docs/reply-slots.md#a-stalled-shard-and-ping). Exercise binary echo payloads and a stopped storage target.
- [x] [Reuse the completion object for forwarded replies](docs/reply-slots.md). Check changes of storage owner, disconnects during delayed reads, Redis compatibility, allocation counts, scheduled latency and recovery.
- [x] [Test a bounded opportunity to send ready replies earlier](docs/socket-replies.md) on local and forwarded connections. Check ordered replies, durable writes, recovery and cleaner progress.
- [x] [Separate scanning futures, collecting replies and sending before poll](docs/reply-pass.md) with a fixed TLS connection count, matched arrivals and cold recovery on a shared host.
- [ ] Repeat the reply checks on independent hosts. Hold the connection count and arrivals fixed. Compare poll gaps, inbox depth, time per ready reply and scheduled GET p99. Include uninstrumented controls and longer runs.
- [ ] Repeat mixed and direct socket placement with isolated remote clients and dedicated physical NVMe. Record the first delayed request, owner wake-up, read completion and response delivery together.
- [x] [Bound the original GET p99 after subtracting waits for earlier replies](docs/ssd-waits.md) and check the bounds on 18 independent recordings.
- [x] [Count completed exchanges during the final SSD delay](docs/ssd-progress.md). Bound time without replies on the affected thread and connection. Validate against complete client and owner timings from 12 workloads.
- [x] [Count concurrent overdue GETs in the original SSD capture](docs/ssd-staging.md#how-many-connections-were-behind-at-the-same-instant) across both client polling threads.
- [x] [Record the first exchange and longest earlier service](docs/queue-origins.md) before the most blocked GET on each connection each second. Reconcile replay with client windows, storage callbacks and four cold recoveries.
- [x] [Compare four and seven extents per automatic cleanup publication](docs/wide-reclaim.md). Measure background overlap, actual controller writes and scheduled latency at equal occupancy. Test recovery during wrap and idle progress on native and Seastar.
- [x] [Separate the effect of SET and GET queue time on 14 remote SSD recordings](docs/lane-replay.md#which-wait-matters-more-on-the-virtual-ssd). Recompute the client backlog after subtracting each stage and reconcile the earlier replay.
- [x] [Give one queued SET group priority over automatic cleaning](docs/yield-reclaim.md). Compare both orders with and without timing. Replay owner queue and publication delays separately and check recovery around the granted turn.
- [ ] Repeat queue recording on independent physical NVMe with both descriptor placements. Measure uncached GET service after separating prior-reply waits and correlate early owner delays with cleanup.
- [x] [Reconstruct the longest scheduled GET](docs/stall-chains.md) on 14 recorded remote minutes and two local repeats. Check the first and last exchange in each delay and match client and server measurements for all 840 remote one-second RTT maxima.
- [x] [Time socket readiness, TLS calls and owner handoffs](docs/socket-endpoints.md) on one Linux clock with a response-only control. Separate earlier exchanges from each delayed GET.
- [x] [Locate client polling gaps](docs/worker-gaps.md) on the timeline of each thread, including progress on other sockets and all four owners. Compare runs with and without worker recording.
- [x] [Compare simultaneous client and owner delays with independent host and guest progress](docs/host-progress.md) in both orders with two controls.
- [x] [Bound client and server contributions for all 14 two-host SSD recordings](docs/exchange-bounds.md). Check the clock model against shared-clock trials and compare recurring delays with the seven original bursts.
- [ ] Repeat on dedicated hosts. Measure progress outside the guest alongside endpoint-local timings and uninstrumented controls. Check the original and rotated descriptor layouts under the same load.
- [ ] Repeat tagged partial-cache reads on independent hosts. Measure access skew and working sets larger than memory.
- [x] [Swap address reuse and write order](docs/write-order.md) in a separate storage fixture. All sixteen trials kept both barriers and verified every page after a clean detach. Replaying shorter writes removed the long queues in the calculation.
- [x] [Bound the delay before SET dispatch and acknowledgment in the original 47 ms run](docs/remote-ssd.md#how-much-waiting-had-accumulated-before-a-set-reply) from client counters alone. Verify the bounds on schedules with known pauses, including the last requests in each run.
- [x] [Find the shortest measured sequences that can build 47 ms of latency](docs/write-bursts.md). Check simultaneous writes on all owners and replay identical service durations in different orders.
- [x] [Compare repeated address patterns at burst onset](docs/write-onsets.md) against possible combinations of completed writes in the original SSD capture.
- [x] [Change rate, starting addresses and per-owner offsets independently](docs/phase-controls.md) in a local storage fixture. Check recurring slowdowns against CPU-only controls with and without host observations.
- [x] [Compare guest CPU time with thread progress](docs/phase-controls.md#does-linux-see-a-thread-switch-during-the-pause) in three predicted windows. Check thread switches, container throttling and sleep and compute controls.
- [ ] Repeat those controls on a dedicated PCIe fixture. Track CPU progress independently during time windows without storage requests. Check whether slow writes follow elapsed time, operation count or physical alignment.
- [x] [Test a 512-page descriptor rotation](docs/descriptor-rotation.md) after interrupted publications, slot wrap, foreign metadata and process loss. Compare with a two-page control at equal data capacity under remote mTLS.
- [x] [Define an opt-in format for rotated NVMe sets](docs/rotated-set.md), verify conversion and rollback through the existing backup format and test interrupted installation and publication.
- [x] [Compare controller layouts through log turnover](docs/set-layout.md) on equal-size logical images. Reopen twice, interrupt checkpoints and reconcile request timings with completed writes, barriers and controller totals.
- [x] [Check physical capacity before loading a set](docs/route-capacity.md#physical-capacity-of-controller-sets) and reject missing space for descriptor rotation before sending data.
- [ ] Repeat descriptor placement on independent physical drives and validate acknowledged writes across power interruption. Compare two-page and rotated sets at equal logical capacity. Retain the [original burst windows](docs/remote-ssd.md#what-caused-the-47-ms-tail) until the trigger can be reproduced.
- [ ] Repeat with physical NVMe and a larger working set. Check the 8 KiB class, worst second and exact deadline counts during sustained turnover with and without a spare handshake CPU.
- [x] [Check exact p99 deadline counts](docs/deadlines.md) and consecutive misses across the five-minute runs. Distinguish histogram rounding from actual late reads.
- [ ] Repeat [five-minute encrypted trials](docs/stream.md) with a separate client and physical storage. Record host-local scheduling pauses, first late requests, queue depth and recovery after each pass. Repeat the [reporter placement comparison](docs/target-watch.md) there.
- [ ] Separate client scheduling and proxy processing on the private two-host route. Use host-local intervals. Test closer host placement separately with the same authentication and TLS.
- [x] [Check queued SET overwrites in parallel](docs/probes.md#parallel-checks-for-queued-overwrites) using bounded DMA slots. Preserve independent reads, ordering, both barriers and restart checks on native and Seastar.
- [x] [Compare serial, parallel and deferred follower checks](docs/followers.md) with matched traces and different read depths. Verify interrupted groups and native and Seastar recovery in both directions.
- [x] [Measure how often active readers delay a verified group](docs/publication-gate.md) with an unchecked SET waiting behind it. Check disconnected readers, same-key reads and faults at both flushes.
- [x] [Replay the first 215,622 requests on the affected owner](docs/group-probes.md#replay-on-the-affected-owner). Check both read orders, clock adjustments and the payload and deadline after reopening.
- [ ] Isolate the [premature expiry at key 3,351](docs/group-probes.md#interrupted-comparison). Preserve the SET and GET clock intervals, owner expiry decision and recovered record if it recurs.
- [x] [Read past a blocked queue head during a durable commit](docs/independent-gets.md). Enforce dependency and work limits, inject commit faults, test native and Seastar, and measure use under encrypted load.
- [x] [Check queued reads during maintenance](docs/independent-gets.md#reading-during-maintenance), including expiry rollback, a detached writer and a full-value comparison in both orders.
- [x] [Check read and flush progress during simultaneous delayed descriptors](docs/descriptor-progress.md). Reconcile the original four-owner timings with client queues. Expose read completions and longest silence on the same queue pair during late descriptors on native and Seastar.
- [x] [Measure cleanup work during identical descriptor delays](docs/cleanup-pulses.md). Count verified writes and pending reads before any owner can finish a burst. Check read reuse with faults, target counters and cross-runtime restarts.
- [ ] Repeat the four- and seven-extent comparison at the same offered rate on the two-page and rotated layouts with a separate client and physical NVMe. Capture each descriptor and both flushes. Preserve client and server expiry times if the [key 642 failure](docs/cleanup-pulses.md#interrupted-comparison) recurs.
- [x] [Trace the writer behind each delayed commit](docs/publication-classes.md). Measure time queued before a SET versus its own descriptor and bound rolling totals from shutdown logs.
- [x] [Replay the recorded four-owner SSD timing](docs/descriptor-timeline.md). Compare the two-page and 512-page traces, preserve gaps and keep the client arrival rate fixed.
- [x] [Compare both client kernels](docs/guest-period.md) with thread CPU time, socket polling and server progress. Check the predicted gaps without a database. The [key 7,494 warning](docs/publication-classes.md#recovery-and-expiry) did not recur.
- [x] [Compare request and callback intervals](docs/guest-period.md#did-the-owner-check-for-a-completion) on the same owner. Split reply delays by handoff, send and client verification.
- [x] [Match GETs to NVMe/TCP target intervals and completion polls](docs/read-timing.md) in the guest. Compare scheduled arrivals inside and outside preselected windows and repeat with the ordinary binaries.
- [x] [Track why an owner leaves a SET queued](docs/queue-clock.md) on each turn. Account for overwrite probes, cleaning, expiry, grouped publication and short turns without a publication. Keep the durable barriers and verify recovery.
- [x] [Locate the first deadline crossing in the 60,965 remaining late GETs](docs/queue-clock.md#which-stage-crossed-250-µs-after-replay). Replay each shortened connection and preserve the original schedule.
- [x] [Split dispatch to admission](docs/arrival-clocks.md) alongside the SET queue clock. Separate client write, socket observation, TLS read and parsing. Compare both polling orders with ordinary server and client controls.
- [x] [Count visits to a delayed connection](docs/socket-returns.md) during the original SSD backlog and later two-host round trips. Cross-check with recorded TLS calls and retain exact per-request polling gaps in new traces.
- [x] [Count repeated descriptor delays within one SET](docs/commit-chain.md) and compare the impact of the first write with all the slow writes before a queue.
- [x] [Join client polling gaps and all publication callbacks](docs/reply-gaps.md) on the four local rotation arms and replay post-to-dequeue waits in the ten archived cloud traces.
- [x] [Match the client’s longest gap per request with server admission and descriptor completions](docs/paired-ssd.md) in two-host SSD rotation trials. Keep the untraced controls and reset before reopening.
- [x] [Pair the client send and socket counters with server poll and TLS times](docs/request-delivery.md) and check all 960,000 exchanges against the request log. Validate both forced restarts locally.
- [x] [Measure the client write, server poll, TLS read, readiness and reply](docs/delivery-cache.md) with per-connection TCP counters for eight matched cache and response-control trials. Trace the queue ahead of the worst scheduled GET.
- [x] [Check for other readable sockets on the same server thread](docs/cleaner-duty.md#what-happened-on-the-slowest-sockets) during the longest GET round trips. Bound gaps in server time and count shared poll calls once.
- [x] [Bound per-connection backlog at GET arrival in the original SSD minute](docs/remote-ssd.md#how-many-commands-were-ahead-when-each-get-was-due). Check p99 through p99.99 against timestamps from serial and pipelined connections.

- [x] [Send already-due requests on twenty pipelined connections](docs/pipeline.md). Verify lengths of expiry replies, refused writes, per-key versions, occupancy and recovery in both runtime directions. Compare serial, one, four and sixteen on Linux and macOS, then repeat at lower rates.
- [x] [Compare serial and four commands per connection between independent hosts](docs/pipeline-hosts.md) at 4,000, 8,000 and 16,000 operations/s. Keep the original schedule and report backlog, free-connection GETs, deadlines and SET admissions.
- [ ] Repeat the [single-connection stall investigation](docs/pipeline-hosts.md#one-connection-stalled-for-208-ms) with per-connection TCP counters and receive timing at both ends. Separate the interval after the server accepts the reply bytes from client polling. Keep a matched control without request tracing.

- [x] [Test one more GET completion check before socket service](docs/get-poll.md) on native and Seastar. Check durable publication faults, pipelined visibility and cross-runtime recovery. Compare scheduled tail latency on ordinary and traced native builds.
- [ ] Repeat the matched GET completion comparison on independent client and storage hosts. Record the first missed deadline per connection, GET service time, SET queue time and CPU cost alongside every accepted write. Keep the extra check disabled until scheduled GET p99 improves consistently.

- [x] [Compare Linux receive timestamps with entry to and return from the server poll](docs/receive-clock.md). Check TLS byte counts, the clock offset, prior replies, storage intervals and ordinary binaries under the same schedule.
- [ ] Isolate kernel delivery from server poll scheduling for delays like [slot 712,232](docs/paired-ssd.md#the-largest-individual-delays). Repeat the 8 KiB response control on closer host placements.
- [x] [Partition owner waits](docs/delivery-cache.md#which-work-overlapped-the-queue) by earlier and later requests, cleaning and expiry. Include the 17-exchange queue and both cached repeats.
- [x] [Pace automatic cleaning by measured service time](docs/cleaner-duty.md). Check idle progress with native and Seastar, reserve pressure, expiry, explicit checkpoints and interruption during wrap.
- [x] [Compare bounded maintenance turns](docs/cleaner-duty.md#two-host-results) with the current owner scheduler on separate hosts. Preserve durability, expiry, cleaning progress and free-space reserves. Measure queue times, GET and SET p99, refusals and recovery.
- [x] [Share one automatic cleanup publication with a queued SET](docs/join-cleanup.md). Keep the old prefix pinned through the final barrier, check full keys, ordered replies, both runtimes and cold recovery.
- [x] [Measure writes through idle](docs/join-cleanup.md#waiting-for-cleanup-to-finish) for shared and separate SET publications on the local SPDK target. Check live pages copied per page freed, final descriptor generations, controller counters and zero writes during cold verification.

- [ ] Repeat the [shared SET comparison](docs/join-cleanup.md) on dedicated hosts under sustained turnover. Separate time checking the SET from source reads and relocation, count all writes through idle and validate acknowledgments across physical power interruption.

- [x] [Check one queued SET during a cleaner flush](docs/reclaim-probes.md). Test both completion orders and both runtimes. Verify acknowledgments and expiry after recovery and [account for prior exchanges](docs/reclaim-probes.md#how-the-backlog-grew) on the most delayed socket.
- [x] [Partition owner queue time](docs/reclaim-probes.md#what-occupied-the-storage-owners) across concurrent foreground and maintenance work. Check the impact of individual maintenance stages and cross-check the slowest reads against the per-second counters.
- [x] Compare separate and [combined source reads](docs/reclaim-reads.md#paired-results) on independent hosts with rotating commit descriptors. Keep the write policy constant. Check foreground latency, owner queues, read drain time, backlog, refusals and recovery.
- [ ] Repeat the 250 µs and 10 ms socket spin comparison with a separate client host. Keep clocks local to each host. Check the client workers against the independent CPU on their own machine and report scheduled GET p99 with round-trip p99 and CPU cost.
- [ ] Repeat the [SET queue comparison](docs/queue-clock.md#same-workload-at-two-timings) on independent hosts. Monitor an otherwise idle CPU on each machine, correlate owner states with individual descriptor writes and both flushes, and distinguish overlapping waits from a common pause.
- [ ] Repeat target and delivery timing on independent hosts. Join commands by queue, command ID, sector range and reuse order. Bound the clock offset before comparing absolute times. Keep per-host intervals and retain both clocks on any expiry warning.
- [x] [Compare bursts of delayed descriptors with evenly spaced delays](docs/descriptor-pulses.md). Match the total requested time and number of writes held. Check grouping, page pacing, queued SET priority, forced recovery and client waiting against the original 47 ms threshold.
- [ ] Vary cleaning cadence and descriptor reuse independently on dedicated hardware. Capture data writes, both flushes, descriptor times, read demand and same-queue completions, plus competing owners' activity before the first delayed submission.
- [x] [Trace one delayed descriptor across connections](docs/descriptor-impact.md). Replay queue overlaps and the SET's own descriptor separately with both flush durations intact. Report the first slow data and descriptor write per progress window on native and Seastar.
- [x] [Separate two slowdowns within the last SSD burst](docs/ssd-waves.md) using the GETs beside dated SETs. Verify both the wait for earlier replies and total scheduled latency against exact client timings.
- [x] [Bound wait times before GET dispatch by value size and hit status](docs/ssd-waits.md#before-the-client-sent-the-get). Check the dispatch rank and available time outside prior replies against individual synthetic requests.
- [x] [Trim uncached SPDK GETs to sector boundaries](docs/sector-gets.md). Check the target byte counts, cold recovery, concurrent durability barriers and expiration under reclamation. Retain whole pages by default.
- [x] [Recover packed pages with shorter reads enabled](docs/sector-gets.md#restarting-with-sector-reads-enabled). Kill each runtime after a pipelined update and verify the full and partial transfers after switching runtimes.
- [ ] Compare the two read sizes with a separate client and 512-byte logical sectors on physical NVMe. Record the first delayed command, controller timing, GET service and subsequent reply waits, including during reclamation.
- [x] [Share outstanding GET transfers](docs/shared-gets.md) within each owner's read budget. Test disconnected and expired readers, packed records, interruption during publication, native and Seastar restarts and the effect of key popularity on device reads and scheduled latency.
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
- [x] [Adjust growth waits when cleaning frees no pages](docs/reclaim-feedback.md). Bound the adjustment by the remaining work, check native and Seastar recovery and compare both short and sustained traffic through idle.
- [ ] Repeat the [sustained feedback test](docs/reclaim-feedback.md#replacing-the-entire-population-repeatedly) on isolated hosts. Match the first blocked exchange to free space, pressure overrides, queued writes and flush durations. Include untraced controls.
- [x] [Measure writes after the client exits](docs/settled-cleaning.md) until automatic cleaning and expiry settle. Include a sustained load larger than the log and measure latency after turnover.
- [x] [Measure a full quiet pass after automatic cleaning](docs/quiet-pass.md). Account for the remaining stale pages and verify every key after both interrupted and completed passes.
- [ ] Repeat high-fill and sustained tests on dedicated hardware before choosing a default. Record controller writes and drive wear separately.
- [x] [Compare separate and combined cleaner reads on identical million-key images](docs/reclaim-reads.md#one-million-full-values). Include backlog, drain time, controller writes and full recovery.
- [x] [Measure pacing at one million full values](docs/million-controls.md#pacing-cleanup) in both orders. Record the cleanup left at shutdown and verify all four restarts.
- [x] [Repeat the million-key pacing comparison through confirmed idle](docs/idle-drain.md#one-million-keys) on the original 75% trigger. Reconcile post-traffic writes with controller counters and cold restart.
- [x] [Compare all three policies after a full span of foreground SETs](docs/idle-drain.md#foreground-turnover) on every owner. Keep overloaded local controls separate.
- [x] [Compare 75% and 76% on paired million-key images](docs/cleanup-room.md#two-minutes-at-one-million-keys). Count subsequent work once all owners have started cleaning. Separate net space released from pages copied.
- [x] [Combine the 76% trigger with page pacing and a 100 ms idle drain](docs/cleanup-room.md#adding-idle-drain-at-76). Compare GET and SET latency, controller traffic and final stale space in both orders.
- [x] [Measure scheduled GET p99 while automatic cleanup drains](docs/read-interval.md) after the last SET. Keep read traffic running across both the 100 ms idle threshold and the final cleanup slice.
- [x] [Resume mixed traffic after confirmed idle](docs/read-interval.md#one-million-keys-at-75) on each matched million-key image at comparable occupancy. Measure the next minute separately and verify the combined version history after restart.
- [x] [Repeat at 16,000 operations/s](docs/read-interval.md#at-16000-operations-per-second) on one million records. Check how many failed seconds can be explained by direct prior-reply waits.
- [x] [Measure delays between cleanup slices when GETs overlap](docs/read-duty.md) on matched million-key images. Keep the setting disabled by default. Both 50% trials failed the idle requirement.
- [x] [Move the client off a core shared with a storage owner](docs/read-duty.md#checking-client-cpu-placement) and repeat through six spans of foreground SETs. Reconcile per-owner acknowledgment counts with the cold scan.
- [x] [Prepare full live values off the socket workers](docs/live-payloads.md#through-six-log-spans-per-owner) on the same CPU mask. Compare scheduled GET, dispatch and round-trip p99 across four pairs with repeated turnover.
- [x] [Repeat at one million keys with pinned clients](docs/live-payloads.md#one-million-keys) and reconstruct bounds on delayed GETs from per-second and full-run wait counters.
- [x] [Record a bounded window of live requests](docs/live-capture.md) with the original arrival schedule. Verify the preceding replies, poller gaps and per-second latency totals across a restart.
- [x] [Replay the selected seconds under local load](docs/live-capture.md#local-replay-under-load). Keep the failed comparison visible. Quantify the effect of previous replies and overlapping poller gaps on the longest queue.
- [x] [Pair live client and server records](docs/live-pair.md) by lane and sequence with independent clocks. Verify delayed GETs, both SET flushes and scan results on loopback.
- [x] [Intersect server delays with SPDK target polling gaps](docs/live-pair.md#recording-target-polling-gaps) during selected seconds. Bound time off CPU and avoid double-counting grouped publications.
- [x] [Recompute each lane after shortening owner waits](docs/live-pair.md#how-much-can-shorter-queues-recover) and compare with the client and target polling intervals. Keep GET and SET arrival times and allow for independent clocks.
- [ ] Trace [the burst in second 67](docs/live-payloads.md#the-burst-in-second-67) of the million-key runs with an independent client and target. Reverse the middle arms. Include producer and poller progress, owner cleanup, first delayed replies and untraced controls.
- [x] [Separate client preparation and polling gaps](docs/client-cpu.md) and bound worker CPU time in selected live recordings.
- [x] [Verify recovery after a five-second SET timeout](docs/due-sends.md#interrupted-comparison) with bounded sends. Keep the 11 unresolved SETs separate from acknowledged writes.
- [x] [Measure dispatch and progress on pending replies](docs/due-sends.md#two-rejected-comparisons) at the same rate with and without bounded send priority. Count inherited waits and preserve both rejected comparisons.
- [x] [Reverse the policy in all eight positions](docs/due-sends.md#reversing-all-eight-positions). Verify both mixed phases, four untraced controls and all 128,000 restart checks.
- [x] [Record every command through startup and resumption](docs/due-sends.md#recording-all-16-seconds). Reconcile queue origins, earlier replies and target polling gaps in all four complete traces. Keep the comparison rejected when the untraced control misses a boundary.
- [ ] Repeat both eight-run orders on isolated hosts and require every scheduled second to meet the target before changing the default.
- [x] [Bound charged CPU and off-CPU time for each TLS attempt](docs/attempt-cpu.md). Distinguish retries from successful transfers, match overlapping delays across client workers and the target, and compare against unrecorded controls.
- [x] [Count following GETs delayed by the entire original 47 ms](docs/remote-ssd.md#which-gets-waited-the-entire-47-ms-before-send) from scheduled ranks, the one-command window and final drain. Check that each follower is counted once.

- [x] [Measure client CPU with bounded readiness waits](docs/poll-policy.md) during continuous 85/15 traffic. Track retries, late wakes, scheduled p99, delayed sends and restart checks across reversed orders.
- [ ] Repeat the readiness comparison with the client on a dedicated host. Align host scheduler measurements with the first late return and the first delayed command on each socket. Keep the full arrival schedule and recheck every write.

- [ ] Repeat [both TLS attempt orders](docs/attempt-cpu.md#reproduce) on independent client and storage hosts. Measure host scheduling separately from guest thread CPU and keep both controls. Require a repeatable p99 win before changing the client default.
- [ ] Interleave additional placement pairs and compare with a separate client host. Record worker CPU residency and the first slow socket exchange, with a matching run without tracing.
- [ ] Repeat the [failed drain comparison](docs/read-duty.md#one-million-keys-at-16000-operations-per-second) with a client on independent cores and a longer pause. Preserve the 30-second deadline and distinguish eventual completion from on-time cleanup.
- [ ] Trace the first slow dispatch and reply if [second 122 or another burst recurs](docs/read-interval.md#at-16000-operations-per-second). Separate owner and target service from delays in checking for replies and include untraced controls.
- [ ] Repeat the [pause and resume test](docs/read-interval.md#decision) through full log turnover on physical NVMe. Separate client and storage hosts. Record the read-only tail while cleaning, copy volume, resumed admission and NAND wear.
- [x] [Repeat the million-key comparison in both orders](docs/million-controls.md) with the [calculated no-cleaning control](docs/reclaim-reads.md#predicting-when-cleaning-could-start). Keep the same files, arrivals and durability. Check storage latency independently from client scheduling.
- [x] [Combine adjacent cleaner reads](docs/reclaim-reads.md), reuse reserved DMA slots and exercise physical wrap, cache holes, interruption and recovery on the native and Seastar paths.
- [x] [Compare adjacent relocation writes in one transfer with separate submissions](docs/coalesce.md). Retain the same recovery protocol and measure scheduled GET P99, errors and write cost.
- [x] [Release obsolete single-record prefixes during existing commits](docs/trim-prefix.md). Compare ordered and mixed traffic, cost at 100 billion keys, cross-runtime recovery, outstanding readers and publication cuts.
- [x] [Bound cleanup before a large MSET](docs/batch-pressure.md). Check whole-batch admission, crash atomicity and reader progress with and without server pacing on native and Seastar.
- [ ] Test burst admission on physical devices at sustained high occupancy with independent readers, cold keys and multiple writers. Include repeated all-live prefixes longer than the 16-slice budget.

- [x] [Adjust automatic cleaning using indexed pages](docs/headroom.md). Compare two fixed thresholds, include the final full pass and verify recovery with the native and Seastar reactors.
- [x] [Compare the indexed-page trigger with fixed 85% and 90% thresholds](docs/headroom.md#changing-population-and-record-sizes) during repeated changes in population and record sizes.
- [ ] Repeat on physical NVMe. Measure controller writes and NAND wear separately, worst owner admission, scheduled GET p99 and the first request delayed during cleanup.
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
- [x] [Run a live workload over up to 500 TLS sockets](docs/owner-window.md) and bound outstanding requests for each storage owner. Verify acknowledged writes after inbox refusal, time spent waiting for admission and recovery of all keys.
- [x] [Reconstruct per-owner outstanding requests after a disconnect](docs/owner-window.md#which-owner-had-the-outstanding-work). Check the limit with a refused command still holding a permit and reconcile each owner's unresolved SETs against cold recovery.
- [x] [Reproduce full inboxes with and without cleaning](docs/inbox.md). Join each socket's outstanding work to the destination at refusal, verify the cold scan, and compare coalesced data writes at the same owner limit.
- [x] [Replay fixed workloads in both orders](docs/rate-sweep.md) over 500 sockets. Separate late GETs from unsent commands and reconcile controller writes with offline inspection on the cleaning controls.
- [x] [Compare mixed and owner-specific connections](docs/owner-lanes.md) with the same client window. Measure earlier requests’ contributions to GET waiting, match the leading queues to maintenance and recover after a forced timeout.
- [x] [Move the first cleaning threshold across all four owners](docs/trigger.md) with fixed images, schedule and CPU placement. Reverse the order and repeat without tracing. Measure independent GETs during maintenance.
- [x] [Reconstruct delays before the first cleaning operation](docs/trigger.md#what-ran-before-the-threshold). Match client window occupancy to concurrent work on the destination and account for each foreground publication once.
- [ ] Record the first long GET on independent hosts with controller progress and CPU scheduling. Separate group preparation from outstanding reads, completion polling and time off CPU.
- [x] [Match read commands across four controllers](docs/controller-reads.md), time blocking file syncs and test one target thread per controller in both orders with production binaries.

- [ ] Repeat 4,000 and 8,000 commands/s on independent hosts with per-controller read submission, completion and polling intervals. Keep the same bounded client, include untraced controls and run long enough to measure sustained cleaning.
- [ ] Test bounded per-owner admission with separate clients on physical storage. Measure scheduled latency, sustained SETs per owner and end-of-window backlog across the full load. Account for the sum of independent client windows.
- [x] [Split the live range across 20, 40 or 60 sockets](docs/turnover.md#splitting-the-live-workload-across-connections) with the same per-key order and verify acknowledged writes per owner by the scheduled deadline after restart.
- [ ] Run the same live schedule with a dedicated client and separate storage host. Measure client CPU per verified reply, unfinished commands and controller service at fixed load before increasing concurrency again.
- [x] [Check scheduled and drained SETs against live owner counts](docs/turnover.md). Compare both sides of the predicted threshold and measure the controller bytes separately from initial loading.
- [x] [Replay the exact 100 billion ID schedule](docs/live-churn.md#checking-each-owner) for four and 64 owners. Reconcile owner populations after restart and separate acknowledged writes at the deadline from final totals after draining.
- [x] [Fit and look up all 100 billion entries on one host](docs/word-index.md) with production routing and expiry bounds. Check high-address packed records on native C++ and Seastar and cold recovery across layouts.
- [ ] Measure eight-byte slots on separate client and physical storage hosts. Include the packed fraction by key and value size, controller reads on misses, saturation after churn, scheduled GET p99 and memory during recovery.

- [x] [Measure the densest owner's probe paths](docs/dense-index.md) across all 100 billion IDs. Try nine-byte slots, stop read-only misses at a zero crossing count and compare candidate reads, cold reopens and fault behavior.
- [ ] Test the dense index with full-size owner slices on independent hosts. Include tag widths at 10, 12 and 14 bits, a production mix of misses and hits, the busiest owner's memory and the peak during restart. Verify every record under the alternate layout.

- [x] [Compare compact circular indexes](docs/compact-index.md) across 250 million entries, native and Seastar collisions, opposite-width cold scans, simulated power loss and steady 85/15 traffic.
- [ ] Measure compact slot cost on an independent physical SSD with skew and cold misses. Include end-to-end p99, controller reads per lookup and full cold recovery at the same per-owner capacity.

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
- [x] [Combine data writes within MSET and MSETNX](docs/mset-runs.md). Count the 100B-ID load, reconcile per-controller write operations and bytes, interrupt a conditional load, check both runtimes across publication cuts and verify a full turnover after the load.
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
- [x] [Recover interrupted native and Seastar images](docs/live-interruption.md#cross-runtime-spdk-recovery) from both runtimes. Check every published value offline and account for every byte written during expiry.
- [x] [Preserve verified prefixes after a socket timeout](docs/live-interruption.md#socket-timeout-recovery). Fail the benchmark and check outstanding SET outcomes after restarting four SPDK controllers.
- [x] [Verify interrupted live traffic](docs/live-interruption.md) with a surviving client. Reconcile per-connection SET acknowledgments with every recovered ID and account separately for unresolved attempts.
- [x] [Run timed traffic on the checkpointed capacity population](docs/live-churn.md) and verify every ID after process loss without keeping per-key client state. Check both 16,000 and one million full values.
- [x] [Require the exact post-expiry population](docs/live-churn.md#run-on-a-dedicated-test-database) after a full recovery scan. Test a persistent key outside the range and a delayed expiry sweep.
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
- [x] [Reconcile engine writes with the full-value ledger](docs/live-churn.md#engine-writes-during-the-capacity-run), including drain, read-only intervals, expiry and maintenance. Reject counter regressions and missing data or descriptor pages.
- [ ] Measure steady-state wear with mixed record sizes on physical NVMe. Verify the tradeoff between relocation cost and admission at 90%, 93% and 94%.
- [x] [Compare glibc and mimalloc under shard imbalance](docs/allocator.md). Measure RSS, bytes per configured key, cross-thread frees, reply reuse and scheduled latency.
- [x] [Reuse the native poll descriptor array](docs/allocator.md#polling-while-a-read-is-outstanding) and check C++ allocations while a GET is waiting for delayed storage.
- [ ] Repeat the allocator comparison on dedicated CPUs with a separate client and a larger working set. Measure full-process RSS with live keys and during recovery. Keep the allocator and the reply policy independent.

## Backup and recovery

- [x] [Read the value and PTTL from one record](docs/verification.md) during preflight, checkpoint verification and recovery. Match the independent Python reports after a restart and interrupted writes.
- [ ] Size the [full-value scan](docs/verification.md#coverage-and-limits) on a separate verifier host with physical NVMe. Measure read bandwidth, worker CPU, memory and owner queues through a population larger than the caches.

- [x] [Reject unexpected expiry on byte-identical recovered values](docs/operations.md#independent-acknowledgment-ledger). Check unresolved writes, grouped updates, streaming runs, capacity reconciliation and fresh four-owner recovery scans.

- [x] [Interrupt cleanup while moving an acknowledged record](docs/relocation-cuts.md) from the failed image's retired-only list. Check the source and destination against the on-disk descriptor before restart, then verify the full ledger.
- [x] [Interrupt live SETs at five publication boundaries](docs/publication-cuts.md) on both scratch layouts, reconstruct the partial client ledger and verify all 58,000 keys on each reopen.

- [x] [Refuse attachment during UIO controller shutdown](docs/remote-ssd.md#failed-recovery-on-direct-reattachment) and test the shutdown field together with enable, ready and fatal status before SPDK initialization.
- [x] [Compare every non-expiring final version with the failed SSD image](docs/ssd-image.md). Check retired pages, value prefixes, misplaced descriptors and the ordering relative to the seven bursts.

- [x] [Check complete workload values before restarting](docs/offline-live.md) from a completed capacity journal and client stream. Check each logical ID, retained expirations and physical reads against the online results on both runtimes.
- [x] [Verify interrupted writes before starting recovery](docs/offline-cut.md). Match per-socket prefixes and each uncertain SET with the restarted service on one and four virtual SPDK namespaces. Check restored images on native and Seastar.
- [ ] Repeat [stopped interruption verification](docs/offline-cut.md) on direct PCIe. Include physical power interruption, independent client evidence, device identity and write counters before first restart.

- [x] [Verify a stopped SPDK database without exporting it](docs/operations.md#inspecting-a-stopped-nvme-database). Reject corrupt records, changed commits and misplaced keys before printing any owner results.

- [x] [Verify concurrent owner-local MSETNX, MSET and DEL](docs/operations.md#concurrent-group-witness) across server loss with a separate ledger, lost replies and torn-group rejection.

- [x] [Restore verified backups onto blank replacement SPDK namespaces](docs/replacement.md). Test one, two and four owners, interrupted publication, repeated installation, wrong serials, wrapped data and durable updates after restart.
- [x] [Restore eight stopped PCIe databases on a separate guest](docs/remote-ssd.md#cold-restore-on-a-separate-kernel). Validate every version and expiry, mutate the file copies and verify all keys again after process loss.
- [x] [Restore interrupted 85/15 traffic on another virtual namespace](docs/live-interruption.md#restoring-an-interrupted-image-onto-a-blank-namespace). Verify the backup, replacement bytes, re-export and full scans on native and Seastar. Keep the high-fill cleanup failure separate.
- [ ] Repeat on an independently powered replacement SSD. Verify exports and acknowledged writes across physical power interruptions with the client and ledger outside the fault domain. Measure restore duration and device writes at scale.

## Measurement protocol

Start with the 85/15 workload and 8 KiB values. Keep the durable acknowledgment boundary fixed. Repeat with a hot set and a working set larger than cache. Reverse trial order and publish all passes with response checks, offered and achieved load, errors and CPU use. Confirm any latency gain without profiling. The client GET P99 target is under 250 µs.
