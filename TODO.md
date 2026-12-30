# TowerDB engineering tasks

See the [roadmap](docs/roadmap.md) for milestones (M0–M8 alpha exploration, **M9–M16 consolidation, qualification & clustering**) and the [validation register](docs/validation.md) for what has been tested. The [Redpanda review](docs/redpanda.md) explains the performance experiments.

## Consolidation, qualification & clustering milestones (M9–M16)

### M9 — Core engine integrity & anomaly closure
- [x] Reject checksum-valid deletion records, changed expiry flags and changed size classes at live index positions (`src/engine.cpp`: `decode_indexed`, `Engine::load`, `Engine::inspect_get`, `Engine::reclaim`, `Engine::visit_committed`). Covered GET, MGET (sync + async, whole-page + sector), two-bank checkpoint copying and ring cleanup before publication, including packed records and cold reopen (`tests/engine.cpp`, `tests/async_mget.cpp`).
- [x] Root-cause and close intermittent expiry wall-clock skew cases (keys 1,504, 3,351 and 642): replaced raw `system_clock::now()` in expiry scheduling/decisions with process-wide `tower::monotonic_wall_ms()` (`src/expiry.hpp`, wired through `reactor.hpp`, `overlap.hpp`, `server.cpp`, `cluster.cpp`) so NTP/VM wall-clock steps cannot prematurely expire live TTL keys while keeping Unix-epoch deadlines on disk. Verified across 36,000 timed 100 ms TTL writes in the 240 s C3 soak with 0 premature expiries (`docs/m12-qualification.md`).
- [x] Root-cause and fix OpenSSL `SSL_write` `WANT_WRITE` retry bug contributing to single-connection mTLS stalls: enabled `SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER`, tracked pending write retry length in `src/native_tls.hpp`, and flushed pending `Op::write` retries before `collect_reply()`/`parse_ready()` in `src/server.cpp`. Verified via `tests/native_tls.py` and 3.84M live mTLS ops; separately confirmed via `--nvme-poll-stats` that occasional 5-second stalls on GCE virtual NVMe originate inside the virtualized NVMe controller (`docs/m12-qualification.md`).

### M10 — Codebase modularization & experimental pruning
- [x] Extract `Config` and CLI option parsing (`options()`) out of `src/server.cpp` into `src/server_config.hpp` as the first modularization step.
- [x] Split remaining responsibilities of `src/server.cpp` into focused modules (`src/server_config.hpp`, `src/server_worker.hpp`, `src/server_info.hpp`), reducing `src/server.cpp` by 58% (3,180 → 1,342 lines), and replaced the 21-parameter positional `BasicReactor` constructor with a named `ReactorOptions` struct (`src/reactor.hpp`).
- [x] Complete full audit of all 107 CLI flags and 35 `TOWER_*` compile-time diagnostic macros in `docs/flags.md` and execute Wave 1 pruning (removed 10 unreferenced CLI flags + dead `TOWER_FUA_LOOPBACK` macro, bringing the CLI to 97 flags and 34 macros).

### M11 — Repository, CI & documentation hygiene
- [x] Gate static `docs/results/` archive-replay tests behind a CMake option (`TOWER_ARCHIVE_TESTS`, default `ON`) so developers can run the 136 live engine/runtime tests independently from the 116 static archive-replay tests.
- [x] Document archive decoupling options (Git LFS / companion benchmark repo) for the 281 MiB `docs/results/` tree in `docs/results/README.md` (preserving existing Git history and archive-replay tests until an explicit history rewrite or LFS migration is approved).
- [x] Distill `README.md` (64.6 KB → ~7 KB) into a concise architecture, current-defaults, and quickstart entry point while keeping `tests/fill_results.py` passing.

### M12 — Bare-metal NVMe latency & power-loss qualification (cloud phase complete; physical hardware gates remain open)
- [x] Run the corrected build on two isolated Google Cloud hosts (`n2-standard-16` + Local NVMe PCIe and `n2-standard-8`, compact placement in `us-central1-a`) comparing scheduled GET p99 with and without `--nvme-poll-stats` at 16,000 operations/s, 85% reads and 15% durable writes across 6 trials (4 uncached ABBA + 2 cached AB). Verified 348,000/348,000 acknowledged keys + PTTLs after `SIGKILL`, UIO reset, and `--read-only` cold restart (0 recovery writes), audited all poll-stats deltas via `tools/nvme_poll.py`, and confirmed full GCP resource teardown (`docs/m12-qualification.md`).
- [x] Extend two-host SPDK PCIe qualification to GCE C3 Titanium Local NVMe (`c3-standard-8-lssd` + `c3-standard-8`, compact placement): partial-cache sweep (0/128/256/384/512/1,024 MiB), raw NVMe read tail comparison (145.1 µs mean, 0.67% ≥250 µs vs 178 µs / 12.0% on N2), and 240 s sustained soak (3.84M ops, 240/240 windows <250 µs, GET p99 = 91.3 µs, 0 refusals, 58,000/58,000 keys + PTTLs recovered with 0 cold writes) (`docs/m12-qualification.md`).
- [ ] Repeat on separate physical NVMe hardware with independent AC power interruption and an out-of-band acknowledgment ledger. Turnkey harness & runbook ready in `tools/baremetal_qual.py`, `tests/baremetal_qual_test.py`, and `docs/baremetal-runbook.md`; execution requires physical enterprise PLP NVMe + switched PDU hardware.
- [ ] Complete a 72-hour steady-state wear and tail-latency qualification on physical enterprise PLP NVMe drives (`evaluate_wear_gate` ready in `tools/baremetal_qual.py`, `docs/baremetal-runbook.md`) before making any cost or production claim.

### M13 — Full-scale capacity & multi-node path
- [x] Validate live >10M-record `--word-index` scale and `--replay-depth 1` vs `8` cold recovery on stock `towerd` over C3 Titanium Local NVMe: 500k, 2M, and **12,000,000 live mixed-width keys** (`c3-standard-22-lssd`, `97,053 keys/s` load, **`143.8 MiB` total process RSS = `12.57 B/key`**, `8.595 s` cold recovery of 12M keys / 4.04 GB after `SIGKILL` + UIO reset with 0 cold writes) (`docs/m12-qualification.md`). Multi-controller physical NVMe array scaling remains open for dedicated hardware.
- [x] Implement and 3-host benchmark multi-group partitioned Raft replication (`src/cluster_topology.hpp`, `src/peer_tls.hpp`, `src/consensus.h` / `src/consensus.c`, `src/cluster.cpp`): up to 64 independent 3-voter `libraft` groups/node, persistent `<group_dir>/shard_*.db` (`--direct`, `--word-index`, `--cache-mib`), `-MOVED` / `CLUSTER SLOTS`, zero-log-growth leader-lease + `raft_barrier` reads, 3-phase online cross-group slot rebalancing, dynamic voter commands, and **end-to-end client + inter-voter TLS 1.3 mTLS** (`TOWER_PEER_PEM` / `TOWER_PEER_CA`). 3-host GCE benchmark (`n2-standard-4`, 4 groups): **70.4 µs** leader-lease `GET` p99, **2.36 ms** replicated `SET` p50, **280.0 ms** online cross-group rebalance, **893.9 ms** live leader `SIGKILL` failover (`docs/m12-qualification.md`, `docs/replication.md`).
- [x] Evolve production replication design into **Raft Group 0 (control plane) + Unified Circular-Log Primary-Backup (data plane)** ([docs/replication.md](docs/replication.md#production-clustering-architecture-recommendation)) — core engine, Group 0 control plane, CRC16-16384 slots, and runnable `tower_pb` service implemented in **M15** below (live Linux/3-host GCP SPDK NVMe qualification and pinned multi-owner `BasicReactor` integration remain open):
  - [x] Implemented `Group0State` metadata cluster (`src/group0.hpp`: membership, monotonic topology epochs, primary lease bounds, namespace durability policies, declustered `slot → (node, owner_core, isr)` placement, `TWRG0_1` snapshots) wired over `libraft` (`src/consensus.c`) in `tower_pb` (`src/pb_node.cpp`).
  - [x] Added selectable standard **16,384 CRC16 Redis Cluster slots** (`SlotScheme::crc16_16384`, `{hash_tag}`) in `src/cluster_topology.hpp` (`--slot-scheme hash65536|crc16` in `tower_cluster` and `tower_pb`).
  - [x] Implemented epoch-fenced `(epoch, lsn)` Primary-Backup batch replication (`src/primary_backup.hpp`: `TWRPB01`, 1× write amplification over `Engine::Format::ring`, `LeaderLease` local GETs, `QuorumTracker` for `durable` / `periodic` / `async` tiers) and wired it into `tower_pb` (`src/pb_node.cpp`).
  - [x] Replaced data-path Raft snapshots in `tower::repl` with bounded `ReplTailLog` delta catchup for short outages and checksummed `TWRLIVE1` live-record partition streaming (`export_live_partition` / `import_live_partition`) + atomic Group-0 epoch handoff for rebuilds and online rebalancing.

### M14 — Unified SPDK NVMe Multi-Group Raft & Online Rebalance CLI (`towerctl rebalance`)
- [x] Add first-class SPDK NVMe storage backend (`--nvme-pcie`, `--nvme-tcp`, `--nvme-set`, `--shards-per-group 1|2`) directly to `tower_cluster` (`src/cluster.cpp`), retaining dedicated SPDK `Device` slices across `Shard::reset()` / Raft snapshot restores (`Shard::external_device`), servicing `nvme_admin->service()` inside `serve()`, and exposing `storage_backend:nvme|file`, `shards_per_group`, `storage_pages_read`, `storage_pages_written`, `cache_page_hits`, and `cache_page_misses` in `INFO`.
- [x] Implement automated 4-phase online slot rebalancing CLI `towerctl rebalance [--tls CA CERT KEY] [--password PASS] (--key KEY | --slot SLOT) HOST PORT DST_GROUP` (`src/rebalance.hpp`, `tools/ctl.cpp`), supporting plain TCP and OpenSSL TLS 1.3 mTLS + `AUTH`, client-side `SlotTransfer::decode` checksum verification, automatic `-MOVED` redirect following, and `-TRYAGAIN` retries; verified in `tests/cluster_topology.cpp` and `tests/cluster_multigroup.py`.
- [x] Qualify live 3-host SPDK Titanium NVMe multi-group Raft + client/peer TLS 1.3 mTLS + `towerctl rebalance` + `SIGKILL` failover on 4 compact-collocated GCE C3 VMs (3× `c3-standard-4-lssd` + 1× `c3-standard-4`, `us-central1-a`): **63.6 µs** p50 / **78.5 µs** p99 leader-lease `GET` (15,195 ops/s), **2.26 ms** p50 replicated NVMe `SET` (`76` identical 4 KiB pages written on all 3 Titanium SSDs), **213.9 ms** live `towerctl rebalance` over mTLS + `AUTH` (1,000/1,000 keys verified intact), and clean dual-group `SIGKILL` failover (`{0: 1, 1: 3}`). Caught and fixed `PeerTlsBridge::run()` post-erase `pfds` index-shift bug (`src/peer_tls.hpp`) during live failover and added peer-mTLS failover regression coverage to `tests/cluster_multigroup.py` (`docs/m12-qualification.md`, `docs/replication.md`).

### M15 — Raft Group 0 Control Plane, Unified Circular-Log Primary-Backup & CRC16-16384 Slots
- [x] Add selectable Redis Cluster **16,384 CRC16-CCITT (XMODEM)** slots with `{hash_tag}` extraction (`SlotScheme::hash65536` default / `SlotScheme::crc16_16384`, `TWRXFER1`/`TWRXFER2` slot transfers) in `src/cluster_topology.hpp` and expose `--slot-scheme hash65536|crc16` in `tower_cluster` and `tower_pb`.
- [x] Implement the platform-independent **Raft Group 0** metadata state machine (`src/group0.hpp`: `Group0State`, `NodeInfo`, `NamespacePolicyMeta`, `PartitionPlacement`, declustered core-affine placement, `G0.REGISTER` / `HEARTBEAT` / `CONFIGURE_NS` / `INIT_PARTITIONS` / `SET_ISR` / `RENEW_LEASE` / `PROMOTE` / `FAILOVER` / `REBALANCE` / `TOPOLOGY` / `CLUSTER_SLOTS`, and checksummed `TWRG0_1` `snapshot()`/`restore()`); verified under ASan+UBSan in `tests/cluster_topology.cpp`.
- [x] Implement the **Unified Circular-Log Primary-Backup** replication engine (`src/primary_backup.hpp`, `tower::repl`: `TWRPB01` CRC32C+hash frames, 1× write amp over `Engine::Format::ring`, `ReplTier` `durable`/`periodic`/`async` + `QuorumTracker`, epoch-fenced `PartitionReplica` with `LeaderLease` `local_get()`, bounded `ReplTailLog` delta catchup, and snapshot-free `TWRLIVE1` live-record streaming); all 7 suites verified across standard and `--word-index` under ASan+UBSan in `tests/primary_backup.cpp`.
- [x] Implement runnable `tower_pb` service (`src/pb_node.cpp`, `CMakeLists.txt`) combining `libraft` Group 0, per-partition `PartitionReplica` (file or SPDK NVMe), `--config`, `--slot-scheme`, and optional client/peer TLS 1.3 mTLS, alongside the 3-node Linux integration test (`tests/pb_cluster.py`, `pb_cluster`).
- [x] Run Linux `pb_cluster` integration verification under Release + ASan+UBSan (`-DTOWER_RAFT=ON`, Ubuntu 24.04 `n2-standard-4`, `libraft 0.22.0`): Release (2/2) and ASan+UBSan (2/2) passed after fixing page-cache 8-way rounding, batched `g0_replies` aliasing, `pwrite` error checks, and catchup-storm dedup (`4b6a937`).
- [ ] Run live 3-host GCE C3 Titanium SPDK NVMe qualification for `tower_pb` (benchmarking `durable`/`periodic`/`async` latency, 1× NVMe page-write amplification, delta catchup, `G0.REBALANCE`, and `SIGKILL` failover).
- [ ] Embed `tower::repl::PartitionReplica` directly inside the pinned multi-owner SPDK `BasicReactor` hot path (`src/reactor.hpp`) for zero-hop multi-core NVMe replication.

### M16 — TOML Namespace Configuration & Adtech Workload Primitives
- [x] Implement zero-dependency strict TOML namespace configuration (`src/namespace_config.hpp`: `NamespaceTable`, `[namespace.<name>]`, `durability`, `flush_interval_ms`, `default_ttl` with `ms`/`s`/`m`/`h`/`d` suffixes, `<ns>:` prefix matching, line-numbered validation errors) and wire `--config PATH` into `towerd` (`src/server_config.hpp`, `src/server.cpp`, `src/server_info.hpp`: `INFO` summary, `CONFIG GET` `tower-config`/`tower-namespaces`, reactor 3-arg `SET` TTL expansion), `tower_cluster`, and `tower_pb`.
- [x] Implement binary-safe adtech primitives in `src/resp.hpp` / `src/resp.cpp`: `SET KEEPTTL`, `INCRLIMIT`, `GETMETA` (also permitted in `--read-only` mode), `TOUCHTTL`, and optimistic `CAS` backed by relocation- and reopen-stable 64-bit keyed SipHash-2-4 `record_version(value, expires)`; verified under ASan+UBSan in `tests/adtech_primitives.cpp` (`adtech_primitives`).

## Detailed experiment backlog (M0–M8 carryover)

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
- [x] [Measure NVMe polling and callback handoff](docs/nvme-poll.md) on native and Seastar. Delay one target read, hold the server after the target has completed it and reconcile samples with the physical command count.
- [x] [Preserve the client ledger on benchmark timeout](docs/drain-timeout.md). Stop the writer first, recover against confirmed and unresolved commands, and keep the failed performance outcome visible.
- [ ] Complete two pairs with and without detailed polling counters on a quiet machine at 16,000 scheduled requests/s. The first overloaded control ran out of time before it reported the last window.
- [ ] Collect quiet `--nvme-poll-stats` snapshots on dedicated client and storage hosts. Match long polls with time actually scheduled, target progress and the affected request. Compare identical traffic without the additional clocks.
- [x] [Repeat the complete command recording on independent hosts](docs/paired-ssd.md#which-step-holds-up-a-reply). Compare intervals with frequent completion checks against those containing polling gaps, including the first delayed writes before the backlog.
- [x] [Calculate the time remaining on each GET](docs/read-path-budget.md) after removing dispatch, queue, handoff and read intervals. Reconcile all 1,632,000 reads against the original client timing and width counts.
- [x] [Compare cache disabled and a measured cache budget](docs/resident-reads.md) on the same virtual SSD workload. Report hits, allocation, 8 KiB reads, durable admission, p99 and the cost of sending replies on local and forwarded paths.
- [x] [Test smaller cache budgets](docs/resident-reads.md#when-the-cache-is-smaller-than-the-log) on the same SSD and compare the number of GETs reaching storage with the exact latency deadline counts.
- [x] [Compare log-order cache placement with physical placement](docs/ring-cache.md) at two memory budgets. Check publication failures, process loss and a cold reopen on the other runtime.
- [x] [Test segmented cache replacement](docs/protect-cache.md) against ordinary LRU on native and Seastar. Verify versioned hot keys during encrypted traffic and on cold recovery after process loss.
- [x] [Reconstruct the onset of long queues](docs/queue-onset.md) on versioned full-size traffic. Check exact socket history, shorter delays, spare CPU progress and cold restart.
- [x] [Match versioned replies across two kernels on one computer](docs/versioned-pair.md) at 4,000 and 16,000/s. Reconcile every command, preserve the drain and separate owner queues from storage reads and client checks.
- [x] [Separate owner queue time during cleaning, foreground publication and probes](docs/versioned-queue.md) on the versioned schedule. Test bounded service of independent GETs with both durability barriers and untraced controls.
- [x] [Test a queued SET before another cleaner slice](docs/versioned-priority.md) with equal read admission and free-space reserves. Check subsequent GETs, refusals, cleaning and every final version.
- [x] [Stream full-width versioned traffic](docs/versioned-stream.md) past the in-memory trace limit. Replay every arrival, measure GETs still late without the previous reply wait and check the cold population.
- [x] [Shift the start of the 270-second stream](docs/versioned-pulse.md) and check five predicted wall-clock intervals with a separate CPU. Keep every missed deadline and cold recovery check.
- [x] [Identify slow GETs and SETs without a matching polling gap](docs/versioned-pulse.md#what-took-time-without-a-matching-polling-gap) and separate time before sending from time through the verified reply.
- [x] [Match slow SETs to both endpoints in the recorded priority trials](docs/versioned-writers.md). Separate queueing, data, each durability barrier and client response timing. Count subsequent late GETs.
- [x] [Match every SET to target completion and initiator polls](docs/commit-timing.md) on a shifted full-width stream. Keep continuous socket histories and separate client and server clocks.
- [x] [Count GETs still late before dispatch, during the reply or across both intervals](docs/commit-timing.md#which-gets-still-missed) after removing only the prior reply wait. Repeat with the ordinary binaries.
- [x] [Compare 4 KiB and 16 KiB inline NVMe/TCP transfers](docs/capsule-timing.md). Check actual payload placement, submission latency and scheduled deadlines in both orders with regular and timed binaries.
- [ ] Repeat the inline data comparison on independent hosts. Measure buffer memory per queue and client and target progress during the first backlog increase. Keep ordinary controls in both orders.
- [ ] Split time from write submission to target execution across the initiator, TCP receive path and target scheduling. Check when the completion first becomes available to the initiator. Compare against ordinary binaries and retain the separate client clock.
- [ ] Match sub-5 ms reply delays for this schedule to owner readiness, socket writes and client checks across independent hosts. Keep clocks local to each endpoint.
- [ ] Repeat the versioned four-owner comparison on independent hosts with real PCIe storage. Track the slowest arrival seconds, occupancy, cold reads and the cost of a shifting hot set.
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
- [x] [Share a short SET page with relocated records](docs/shared-pages.md) in the same cleanup turn. Verify the SET address at wrap, torn writes, cold recovery and the cost through idle in both trial orders.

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
- [x] [Schedule value and expiry reads together](docs/paired-reads.md). Compare native and Seastar under delay, reverse the encrypted load order, and verify the same interrupted population through four cold starts.
- [x] [Combine packed array reads before choosing sector boundaries](docs/array-sectors.md). Check native and Seastar after process loss, reconcile controller bytes for fixed and parallel scans, and count individual seconds missing the latency target.
- [x] [Match foreground queues to successful reads on all four owners](docs/paired-reads.md#when-an-owner-can-still-answer-another-client). Check minimum waiting GETs and affected socket counts against the serial schedule.
- [x] [Replay all 768,000 requests from four encrypted controls](docs/paired-reads.md#replaying-all-768000-foreground-requests). Check trace hashes, compare exact waits with the bounds and follow the worst queue on each run back to its first exchange.
- [x] [Group all long GET queues by the time of their first crossing](docs/paired-reads.md#five-bursts-across-all-20-sockets). Check all outstanding sockets, progress on the same owner and overlap with the separate array client.
- [ ] Time paired reads with a separate client and physical NVMe. Match the first late independent request to a storage completion and the previous reply on its connection. Repeat with mixed widths and active expiry.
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
- [x] [Load and recover 4,194,304 mixed-size records](docs/packed-capacity.md). Check the final value and expiry of every key, per-size p99 and controller traffic after 85/15 updates.
- [x] [Recover the same population after all owners reuse space](docs/packed-wrap.md). Check split replay, controller writes for copying and commits, and a bound on late reads before the first possible cleaning turn.
- [x] [Compare append packing in both orders](docs/append-packing.md), recover 6,553,600 mixed-width records after log wraps and read packed images across native, Seastar and an earlier native build.
- [x] [Route all 100 billion 256-byte keys](docs/append-packing.md#sizing-100-billion-mixed-records) and count ordinary and packed pages at the actual batch limits. Check the calculation against live counters.
- [x] [Track changed keys with bounded client memory](docs/sparse-acks.md) across the 100 billion ID range. Restart and verify 8,650,752 actual mixed records including updated keys beyond the dense history limit.
- [x] [Stream confirmed versions to parallel recovery workers](docs/sparse-scan.md). Verify values, expiry and ordered pending writes on 9,437,184 mixed keys with an independent reference pass.
- [x] [Load and recover 10 million mixed records](docs/ten-million.md) in the same four images. Measure per-process resident memory, coverage above the previous range, device traffic, log reuse and latency at high occupancy.
- [ ] Measure the mixed-size verifier with independent client and physical storage hosts. Check critical thresholds for read bandwidth and client CPU through a full scan with a journal larger than the SQLite cache.
- [x] [Carry mixed-width versions across sparse schedules](docs/sparse-epochs.md) and check interrupted recovery after more than 4,194,304 commands. Rebuild the independent ledger on disk, bound active history by interval length and resolve each pending SET separately.
- [x] [Keep one arrival clock across three sparse intervals](docs/continuous.md), including backlog and verified per-socket prefixes. Measure preparation, lookups and block reads. Replay from an empty index after server and target process loss.
- [x] [Compare guest and host timing without database traffic](docs/continuous.md#a-control-without-towerdb). Repeat the 2 ms observer alongside continuously polling guest processes.
- [ ] Repeat on independent hosts with a ledger larger than the SQLite cache on disk, a surviving client, physical power loss and controller wear counters. Correlate client and storage stalls across multiple minutes.
- [x] [Vary spare space at 4,194,304 keys](docs/spare-space.md) with fixed cleaning flags, identical clocks and reversed order. Compare copies per page freed, time between socket polls and scheduled GET latency over at least four full passes per owner.
- [x] [Measure thread CPU time between polls](docs/gap-cpu.md) on the four-owner VM. Compare slow replies with owner phases, client pauses and storage check intervals. Repeat in reverse order with controls.
- [ ] Repeat the [owner timing comparison](docs/gap-cpu.md) on dedicated hosts. Follow the same request through submission, target execution and each completion check. Compare guest CPU accounting with independent host scheduling data and include controls without tracing.
- [x] Match slow replies in the [mixed-size run](docs/packed-capacity.md#why-the-queue-matters) to [server and SPDK target clocks](docs/packed-timing.md). Separate time on the socket, on the owning reactor and at the target.
- [x] [Check progress after GET submission](docs/packed-timing.md#what-happened-after-read-submission) across four controllers and the independent CPU observer during long waits.
- [x] [Time NVMe/TCP send, receive and dispatch on one kernel](docs/packed-path.md) with four million live keys. Match the byte offsets at both ends and intersect each wait with target polling steps.
- [x] [Check which controllers had outstanding commands](docs/packed-path.md#which-controllers-had-work-in-progress) when a GET spent at least 5 ms between socket calls during a gap in target activity.
- [x] [Measure target work between polls](docs/packed-work.md) with individual submission, completion, send and receive times. Compare the CPU bound to guest and host progress. Separate read submission, write submission and synchronization.
- [ ] Test the [long read submissions](docs/packed-work.md#which-requests-were-affected) on independent hosts. Pair CPU scheduling evidence with per-call duration, command service, the first blocked request and the next replies. Compare the file-backed target with direct PCIe at equal load and durability.
- [ ] Measure TCP send, target receive and dispatch separately in the [mixed-size comparison](docs/packed-timing.md#what-would-one-faster-stage-change). Use dedicated hosts, local clocks per endpoint and interleaved runs without timing enabled. Check direct PCIe separately.
- [ ] Load all 100 billion records on one host, compare the live distribution with the routing histogram, restart and verify every value. Measure resident memory, hardware capacity, steady-state admission and latency separately.
- [x] [Allocate all expiry metadata](docs/expiry.md#full-size-deadline-arrays) for both the four- and 64-owner layouts from the 100 billion ID scan and verify deadlines and resident memory.
- [x] [Reproduce refusals behind a long run of live records](docs/prefix.md) and compare scaled cleaning on native and Seastar. Check versions and publication faults.
- [x] [Compare mixed record sizes](docs/prefix.md#mixed-record-sizes) at equal occupied pages with 90% and 94% triggers. Count remaining extents, compare group sizes and reconcile versions on native and Seastar.
- [x] [Schedule independent mixed-size reads](docs/independent.md) while three writers update hot keys on native and Seastar. Check versions and page counts at 90%, 93% and 94%.
- [x] [Pack live records within one cleaner slice](docs/packing.md) and check read and write costs, crash recovery and two-owner restore.
- [x] [Compare moving individual records with merging whole groups](docs/record-packing.md) in both orders. Reconcile controller traffic, verify four full restarts and check native and Seastar recovery in both directions.
- [x] [Compare mixed-size overwrites and expiry across all keys](docs/packing.md#overwrites-and-expiry-across-the-whole-population) at six starting fill levels. Check every refusal and reopen.
- [x] Measure [scheduled latency during updates and expiry with packing](docs/backlog.md) and [replay the five early refusals at 99%](docs/packing.md#replaying-the-five-refusals) under bounded SPDK reclamation.
- [x] [Verify four-owner reads after updates and expiry](docs/cycle.md), including exact refusals, version replay and recovery after process loss at two fill levels.
- [x] [Compare asynchronous overwrite verification and bounded cleaning for SET EX and PX](docs/cycle.md#expiring-writes-under-pressure) under pressure.
- [x] [Trace the first exchange in each socket backlog](docs/backlog.md), isolate the overwrite read and extra cleaner wait, and measure the latter without tracing.
- [x] [Replay only slow replies from eleven mixed minutes](docs/reply-floor.md) and separate read and write delays, worker gaps, and waits that can accumulate to 47 ms.
- [ ] Repeat the [packing comparison](docs/backlog.md#packing-at-two-fill-levels) and [TTL options](docs/backlog.md#separating-the-two-ttl-options) on dedicated hosts. Record remote p99, handoff delays, refusals, cleaning intervals and device writes.
- [x] [Collect offline controller health and endurance counters](docs/operations.md#measuring-controller-and-media-writes). Reject replaced devices and unavailable media evidence in qualification mode.
- [x] [Reconcile engine writes with the full-value ledger](docs/live-churn.md#engine-writes-during-the-capacity-run), including drain, read-only intervals, expiry and maintenance. Reject counter regressions and missing data or descriptor pages.
- [ ] Measure steady-state wear with mixed record sizes on physical NVMe. Verify the tradeoff between relocation cost and admission at 90%, 93% and 94%.
- [x] [Compare glibc and mimalloc under shard imbalance](docs/allocator.md). Measure RSS, bytes per configured key, cross-thread frees, reply reuse and scheduled latency.
- [x] [Reuse the native poll descriptor array](docs/allocator.md#polling-while-a-read-is-outstanding) and check C++ allocations while a GET is waiting for delayed storage.
- [ ] Repeat the allocator comparison on dedicated CPUs with a separate client and a larger working set. Measure full-process RSS with live keys and during recovery. Keep the allocator and the reply policy independent.

## Backup and recovery

- [x] [Resume a native recovery scan after client interruption](docs/operations.md#resuming-a-recovery-scan). Bind completed ranges to the same read-only start and expectations, then resolve all uncertain writes again.
- [ ] Interrupt the verifier during a full-scale recovery scan. Record repeated reads, journal overhead, scratch use, total time across attempts and final per-owner counts. Repeat with a fresh journal to compare full coverage.

- [x] [Protect the recovered store during a full network scan](docs/operations.md#read-only-recovery-over-redis). Keep expiry observable, reject writes before routing and check the same server start on each verification connection.
- [ ] Repeat protected recovery with native and Seastar SPDK owners and an independent physical SSD. Include a nearly full log, expired keys, controller write counts and a cold restart while the verifier is running.
- [x] [Overlap committed reads during startup](docs/replay-depth.md). Bound outstanding DMA, preserve replay order, account for the read commands and cross-check interrupted recovery on native and Seastar.
- [ ] Compare depths 1, 2, 4 and 8 on physical controllers after log turnover. Include cold verification, startup memory, the busiest owner's scan time and a process loss while multiple queues are rebuilding.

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

- [x] [Run bounded pipelines across continuous intervals](docs/window-pipeline.md). Keep the original draws, account for slot waits and verify ordered recovery with repeated writes on both native and Seastar.
- [x] [Compare FIFO cleanup by extent count and by page count](docs/page-reclaim.md) using the same read buffer. Check partial records, command counts, cold recovery and tail latency in both orders.
- [x] [Try reordering only the live records in one automatic cleanup](docs/window-pack.md). Keep the same page reserve and retire the same source prefix. Check crash recovery, native and Seastar compatibility, writes through idle and scheduled GET p99 in both orders.
- [ ] Repeat ordered and alternative layouts on dedicated hosts. Record CPU time per cleanup, source and destination page counts, and reply delays by owner. Keep the option off until it shows a repeatable benefit at the latency target.
- [ ] Compare the page limit and the four-extent control on physical NVMe, with identical read reuse settings and fixed key and value distributions. Measure time between socket polls, durable write latency and SSD wear through idle. Include skew, cold reads and a full 8 KiB control.
- [ ] Repeat the same window comparison on separate hosts with physical NVMe. Match the first late send to the earlier reply that released the slot and measure work already queued after send. Require both orders to pass the scheduled GET target before recommending a depth.

Start with the 85/15 workload and 8 KiB values. Keep the durable acknowledgment boundary fixed. Repeat with a hot set and a working set larger than cache. Reverse trial order and publish all passes with response checks, offered and achieved load, errors and CPU use. Confirm any latency gain without profiling. The client GET P99 target is under 250 µs.
