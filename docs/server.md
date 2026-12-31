# Single-node server

For an existing image, [read-only recovery](operations.md#read-only-recovery-over-redis) accepts `--read-only` with durable mode on the worker and reactor paths. It refuses initialization and prefilling, disables automatic cleaning and checkpoints, and expires keys in memory. `GET`, `GETMETA`, `MGET`, `TOWER.MGETPTTL`, `EXISTS`, `TTL`, `PTTL`, connection commands and inspection remain available. Storage commands outside this list return `-READONLY` before routing. This includes conditional writes, counters, deletes, expiry changes and explicit maintenance. `INFO` adds `read_only:1` and `recovery_id`. The same public ID is available through `CONFIG GET tower-recovery-id`. These fields are absent on a writable server.

Run from the root after a release build. Use a new private data directory. Each shard creates a file named PREFIX.SHARD_COUNT.SHARD_ID. Keep the same prefix, page count, shard count and hash implementation on restart. A different shard count selects a different set of files. This is experimental storage. Keep an independent copy of valuable data.

```sh
mkdir -p build/demo
./build/towerd --file build/demo/db --port 6380 --keys 100000 --pages 65536 --shards 1 --durability durable
```

From another shell:

```sh
redis-cli -p 6380 SET profile:42 active EX 60
redis-cli -p 6380 GET profile:42
redis-cli -p 6380 INCR impressions:42
redis-cli -p 6380 INFO
```

The default listener binds only IPv4 loopback. Optional `TOWER_PASSWORD` enables single-password `AUTH`, and `[acl.<username>]` entries in `--config` enable per-namespace ACLs with 2-argument `AUTH <user> <pass>`. Private clients can use [HAProxy](network.md) or the [native mutual TLS listener](native-tls.md), which supports zero-downtime certificate hot-reload via `SIGHUP` or `TOWER.TLS.RELOAD`. Keep it on a trusted host. `SIGTERM` and `SIGINT` drain admitted worker jobs and commit buffered data. Startup locks each file. A device error immediately fences the process.

## Shutdown signals

The native server blocks `SIGINT`, `SIGTERM`, and `SIGHUP` before starting its workers. One additional thread sleeps in `sigwait`: `SIGINT`/`SIGTERM` sets the shared stop flag in ordinary thread context, and `SIGHUP` sets the TLS certificate reload flag so the server atomically reloads `TOWER_SERVER_PEM` / `TOWER_CLIENT_CA` without dropping active connections. Startup errors wake that waiter with a thread-directed signal so an invalid configuration can still exit. The waiter needs no dedicated CPU. Seastar keeps its own reactor signal handling.

An idle native worker server can take a poll interval (up to 100 ms) to notice the flag. Draining admitted work and committing pending writes can take longer. In `--cluster-mode`, `SIGTERM`/`SIGINT` also invokes `ClusterCoordinator::drain_primary_roles()` (up to 800 ms) to stop primary lease renewals and proactively hand off locally owned primary partitions via `G0.REBALANCE` to alive ISR backups before calling `consensus_close()` to tear down `libraft` cleanly (verified in [tests/graceful_handoff.py](../tests/graceful_handoff.py)). Wait for a clean exit before reusing a data directory or namespace. A graceful stop commits buffered changes. Buffered acknowledgments still have no power-loss guarantee.

The change followed a macOS ThreadSanitizer crash during shutdown. The asynchronous handler interrupted an instrumented socket receive and tried to acquire a sanitizer lock again while storing the stop flag. A separate report showed the same stack inside a deallocation. These crashes are distinct from the [unresolved SPDK timeout](appends.md#recovery-under-load).

The [native signal test](../tests/native_signals.py) alternates SIGINT and SIGTERM during traffic. It verifies previously acknowledged values after each reopen in durable, periodic and buffered modes. It exercises the worker pool, a single reactor and, where two CPUs are available, a two-owner group. It also checks startup failure and inherited ignored SIGINT. The original [churn test](../tests/churn_client.py) passed five consecutive times under ThreadSanitizer after the change.

## Options and semantics

- `--bind IPv4` sets the IPv4 address for the plaintext client RESP listener (default `127.0.0.1`). In `--cluster-mode`, if `--bind` is omitted and `--repl-host` is set to a non-loopback IPv4 address, the client listener automatically binds `--repl-host` so remote cluster clients and peers can reach `--port`.
- `--config PATH` loads a TOML [namespace configuration file](#namespace-configuration---config) ([src/namespace_config.hpp](../src/namespace_config.hpp)) defining per-prefix durability tiers, flush intervals, and automatic `default_ttl` policies. `INFO` reports `namespaces:<N>` plus one `namespace_<name>` line per configured namespace, and `CONFIG GET` exposes `tower-config` and `tower-namespaces`.
- `--mtls-bind IPv4` replaces the plaintext listener with [native mutual TLS](native-tls.md) at the selected `--port`. Use an explicit private or loopback address, a dedicated client CA, a server PEM and a nonempty password. INFO reports `native_mtls:1` when active.
- Linux `--handshake-cpu N` assigns TLS handshakes to a [dedicated CPU](native-tls.md#dedicated-handshake-cpu). Supply one additional allowed CPU, `--reactor` and `--mtls-bind`. The accepting owner handles AUTH and commands.
- `--mtls-pending N` bounds concurrent handshakes and connections awaiting AUTH across owners. `--profile-handshakes` adds opt-in CPU and elapsed time counters. Both require `--mtls-bind`. See [pending connections](native-tls.md#pending-connections).
- `--keys` sets maximum indexed keys per shard. `INFO` reports that limit as `key_limit_per_shard`. With multiple shards it reports `reactor_N_keys` for reactors or `worker_N_keys` for file workers. Each shard contributes the same sample to its individual counter and the total `keys`. Owners can publish at different times. Compare [expected survivor counts](live-churn.md#checking-each-owner) after writers stop and expiry settles. A reactor also reports the size of its storage slice as `pages_per_shard` for [live capacity checks](live-capacity.md#checking-a-planned-population-against-the-live-server). Size for the [busiest owner](route-capacity.md) and allow for [expired records awaiting a sweep](route-capacity.md#expired-keys-and-replacement-writes). --pages sets capacity in 4096-byte pages per file. Two banks each hold just under half. See [storage](storage.md).
- `--reserve-checkpoint` allocates both index banks at startup per shard and resets retired slots incrementally. This roughly doubles idle index memory. [The timing comparison](operations.md#reserving-checkpoint-memory) found mixed results. INFO exposes `reserve_checkpoint`. The default is off.
- `--cache-mib N` reserves N MiB of data pages **per shard** after recovery. Omit it or use zero to disable the cache. Four shards with `--cache-mib 24` use 96 MiB of data plus 384 KiB of tags and allocation overhead. Account for the index, checkpoint copy and other process memory separately. The [page cache](storage.md#optional-page-cache) works with the file and SPDK backends. Durability mode still controls acknowledgment.
- With `--ring` and a positive `--cache-mib`, the experimental [`--ring-cache` option](ring-cache.md) assigns cache sets in log order. INFO reports `ring_cache:1` when enabled. The default is physical order. You can change this setting at restart. Recovery always starts cold.
- [`--protect-cache`](protect-cache.md) requires `--ring-cache --async-reclaim`. In each eight-page cache set, hits can protect up to six pages from replacement. Newly installed pages enter the ordinary LRU list. Asynchronous cleanup and expiry scans can use cached data without promoting it. Confirm `protect_cache` in INFO when enabled. The policy is off by default and can be changed on restart.
- `--prefill` writes zeros to every page of a newly created shard file before startup completes. It skips existing files. Size the filesystem for the full allocation of `4096 × pages × shards` bytes and allow for extra startup time and write wear. If prefill fails, inspect the files before retrying. An incomplete shard set or an existing file without a valid commit page fails startup. This file-only option is off by default.
- `--overlap-reads` enables [independent GETs during publication](storage.md#durable-read-overlap) in durable mode. A file worker uses one additional thread per shard. Each native SPDK reactor uses its own queue pair with `--read-depth` from 2 to 32. This experiment is off by default. Write acknowledgments still wait for both barriers.
- --direct requests Linux O_DIRECT. The optional SPDK build supports one explicit --nvme-tcp or --nvme-pcie transport for namespace 1, or [--nvme-set FILE](nvme-set.md) with one namespace per controller. Opening a blank NVMe namespace requires --initialize and reserves the entire device. Never target a drive containing data. These paths bypass file locks and require exclusive ownership.
- --durability durable replies after the current group passes both barriers. periodic defaults to a 10 ms timer that can slip. Set --flush-ms to an integer from 1 through 60000 for periodic mode. A larger interval increases the exposure to lost acknowledgements. This option has no effect in durable and buffered modes. A file-backed shard seals the current extent and publishes it asynchronously using a separate handle. Only one publication per shard can be pending. Later appends occupy fresh pages. A checkpoint, explicit commit or graceful shutdown waits for publication. Non-file devices currently flush on their owner thread. buffered waits for an explicit commit, checkpoint or graceful shutdown. Both relaxed settings can lose acknowledged writes. Group size is at most 64 admitted operations per worker iteration.
- Without `--reactor`, `--shards` starts independent storage threads, pinned on Linux. A single poll loop handles up to 512 clients. Each connection has at most one outstanding command, preserving pipeline order. A full 256-job file worker queue returns BUSY. A client must retry explicitly. The default scheduler uses mutexes, futures, copying and synchronous storage calls per shard. The [single-shard reactor](#single-shard-reactor) supports concurrent SPDK reads. Multiple commands in a pipeline can span commits.
- Limits include 128 arguments, 256-byte keys, 8192-byte values and a 64 KiB per-frame limit. Commands must use RESP bulk-string arrays. Binary data and empty values work. Unrecognized syntax returns errors.

## Multicore file reactors

For an isolated test with two pinned network and storage owners, use the following command on Linux with at least two allowed CPUs.

```sh
mkdir -p build/two
./build/towerd --reactor --shards 2 --file build/two/db --keys 100000 --pages 65536 --durability durable
```

Each reactor owns a file, an index, a cache and a set of accepted sockets. They share one nonblocking listener, which defaults to loopback. On Linux the server pins each reactor to a different allowed logical CPU and rejects insufficient CPU affinity. Other builds provide functional tests without pinning. Changing the number of shards selects different files. The existing worker implementation can open the same files at the same shard count after shutdown.

The accepting reactor keeps the socket, authentication and RESP version. The upper 16 hash bits modulo the shard count determine which reactor executes the command. Local commands stay on the accepting thread. A remote command transfers its owned arguments and a reply promise or reusable slot through a [bounded inbox](../src/reactor_group.hpp). The owner completes the command and wakes the accepting loop via a nonblocking pipe. A single command per connection executes at a time. A disconnect discards the reply without undoing an accepted mutation. The existing CROSSSLOT checks still apply to multi-key requests.

On native multi-reactor servers a valid `PING` or `PING message` is answered by the socket owner after authentication. The optional message is echoed as binary data. A PONG tests that connection and its serving loop. Use a GET for a known key on each shard to test storage availability. A slow command ahead of a PING on the same connection still delays its reply.

The server allows 512 connections across all owners. Each owner admits up to 256 forwarded commands including outstanding replies and dispatches up to 16 per socket pass. A full inbox returns BUSY before execution. SIGTERM stops admission, synchronizes all owners and drains accepted work before final commits. A storage error fences the process. INFO and DBSIZE combine independently refreshed shard counts, so the aggregate can span concurrent changes. During asynchronous durable publication, each owner reports the key count and logical bytes from before staging. Once the final flush completes, those counters include the group even if [cleaning starts immediately](route-capacity.md#counts-at-the-publication-boundary). INFO includes the accepting `reactor_owner`, aggregate `reactor_forwarded` and `reactor_inbox_depth`, and per-owner key, forwarded and Linux CPU counters.

This path supports file storage, optional direct I/O, cache, periodic, durable and buffered writes. A durable mutation commits on its owner before reply. File flushes can stall that owner's other connections. Native [SPDK groups](owners.md) can also overlap reads with durable writes. Request timing still requires a single reactor. The [experimental Seastar executable](runtime.md) supports a single owner and uses the same durable publication path.

The [socket tests](../tests/reactor_group.py) cover binary maximum-size records, pipeline order, changes of scheduler on restart, contention, expiry, socket reuse and recovery after killing the process. The [Redis differential suite](../tests/redis_compat.py) and [mutual TLS test](../tests/tls.py) also accept `--reactor-group` after the binary arguments. The Linux tests were exercised on logical CPUs 2 and 5. CI skips the multicore runs on a runner limited to a single logical CPU.

### Reusing a place for forwarded replies

The optional [`--reply-slots` experiment](reply-slots.md) requires `--reactor` with at least two shards. The accepting reactor allocates one reply slot on a connection's first forwarding attempt. Each accepted command retains its own reference until the storage owner publishes the reply. The connection can use the slot again only after collecting the previous reply. This works with files or SPDK. The separate `--reuse-replies` option controls lending the empty output buffer for SPDK GETs.

INFO reports `reply_slots`. When enabled, `reactor_I_reply_slots` counts allocations by the socket owner since launch, including closed connections and first attempts that met a full inbox. The default uses promises.

### Sending ready replies before poll

The optional [`--early-replies` experiment](socket-replies.md) requires multiple native reactors. It lets a socket owner inspect up to 16 connections and attempt up to four small replies before polling. The early pass never starts work on a new request. INFO exposes `early_replies` and, when enabled, per-owner counts of complete local and forwarded sends, partial sends and failures. The ordinary poll order remains the default.

Use [`--trace-reply-pass control|scan|collect|send`](reply-pass.md) to measure one step at a time on a native server with `--reactor` and two or more shards. Choose one mode per launch and omit `--early-replies`. The trace adds clock reads and publishes per-owner counters in INFO. Only `send` enables early writes. Restart without the flag to restore the usual poll order and disable measurement.

### Empty index positions during checkpoints

The optional [`--skip-empty` experiment](sparse.md) requires `--async-checkpoint`. It lets an owner advance past at most 64 consecutive vacant or deleted positions before planning one asynchronous read window. This can move the copy cursor ahead of more updates and increase destination traffic. INFO includes `skip_empty` and, on one reactor, the cumulative `checkpoint_skipped_slots`. It stays off by default.

### Measuring long stalls

For isolated native multicore runs, [`--trace-owners --trace-cpu`](pause.md) records guest thread CPU time during gaps of at least 250 µs between socket polls. The client can inject one missed arrival with `--pause-us` in loopback tracing modes. Use [`--trace-owners --trace-work`](work.md) for exclusive time by activity on each owner. This also enables the thread CPU clock. Keep all tracing off when measuring uninstrumented performance.

On SPDK reactors, [`--trace-progress`](progress.md) records the longest gap between reactor turns, longest NVMe submission to callback and longest queue poll in each 10 ms bucket. It also tracks checks made while each command is pending. The option is off by default. It adds about 5 MiB per owner plus 80 fixed tickets, clock reads and bookkeeping per outstanding command on each completion poll. It retains the last 16,384 buckets (163.84 s) and emits `PROGRESS`, `WRITE_PROGRESS` and `DESCRIPTOR_READS` lines to stdout on clean shutdown. Redirect output to a file or keep it draining. No key or value bytes are logged.

The [field list](../ci/progress_report.py) starts with the owner and monotonic tick, followed by turns, polls, peak queued requests, peak outstanding commands, read/write/flush callback counts, foreground groups and cleaner publications. Next come the end and duration of the largest turn interval and command, the command type, its check count and largest interval, then the end and duration of the longest poll call. Times are monotonic nanoseconds except for the tick, which counts 10 ms units. Use [the calibration](progress.md#controlled-delay) to distinguish a device delay observed while actively polling from a delay that overlaps an interval without a new poll.

For each bucket with write completions, `WRITE_PROGRESS` emits one row per nonempty class. Fields are owner, tick, class (`B` for data or `D` for a descriptor), completion count, count taking at least 250 µs, delayed count with all check gaps below 50 µs, summed nanoseconds beyond 250 µs, then the end time, duration, check count and longest gap for the earliest submitted delayed write in that class. The last four fields are zero if none were late. A write belongs to the bucket containing its callback. The gaps include time from submission to first check and from last check to callback. Run `python3 -B tools/write_progress.py server.log --owners 4` with the actual number of owners to [summarize the recording](descriptor-impact.md#capture-the-first-slow-write). This adds no clock calls beyond the existing progress trace.

To measure how closely delayed descriptor writes cluster, run `python3 -B tools/write_progress.py server.log --owners 4 --burst-ms 240`. Use a positive multiple of 10 ms. For each owner, `descriptor.burst.lower.ns` and `upper.ns` [bound the largest total duration](publication-classes.md#how-hard-was-the-injection) of writes taking at least 250 µs in any such window. Each bound reports its own command count (`late`) and last included 10 ms tick (`end_tick`, null if empty). The bounds apply to elapsed time. The counts and ticks describe the contributing buckets. Only callbacks in the retained log are covered.

Each bucket with late descriptors also emits [`DESCRIPTOR_READS`](descriptor-progress.md#live-diagnostics). After the owner and tick come five fields.

1. Late descriptors during which at least one read completed.
2. Total qualifying read completions during those descriptors.
3. Late descriptors where the longest interval without a qualifying callback was strictly less than half the descriptor duration (`dense` in the summary).
4. Read count for the earliest submitted late descriptor in this bucket.
5. Longest interval without a qualifying read callback during that same descriptor, in nanoseconds. Include the two end gaps. With no reads this equals the descriptor duration.

Only successful reads submitted strictly after the descriptor on the same queue pair and completed before its callback count. A completion in an earlier bucket stays with the descriptor. This includes reads for background work. On a read callback the recorder checks at most 80 outstanding tickets. It uses no extra clock reads. Add `--require-reads` to the summary command to reject a legacy log missing the extra rows for late descriptors. A silent interval alone cannot tell whether there was any demand for reads.

### Optional listener rotation

With `--async-reclaim --work-budgets`, [`--resume-gets clean`](read-queue.md#reading-during-cleaning) lets the owner resume consecutive GETs at the front of the queue during cleaner I/O. It stops at a mutation or a query such as INFO. The usual per-pass work budget and outstanding read limits apply. The cleaner drains old read plans before relocating records.

[`--resume-gets commit`](read-queue.md#reading-before-cleaning) includes that behavior and lets independent incoming GETs proceed while maintenance waits for an outstanding foreground commit. It allows up to one read depth of extra arrivals per commit, including hits. A key that might change in the pending group or queued work must wait. [`--resume-gets queued`](write-delays.md#serving-independent-queued-gets) also serves independent GETs at the front of the queue during a foreground publication. A GET touching a possible member of that write group must wait. The extra incoming and queued reads share one depth allowance per publication. All four modes preserve the durable ACK boundary. They are experimental and disabled by default. [Versioned pipeline tests](queue-recovery.md) cover clean, commit and [queued](queue-recovery.md#gets-queued-during-publication) with and without group pacing.

[`--resume-gets probes`](probe-queue.md) extends `queued` during SET verification. It also requires `--async-probes`. Only consecutive GETs at the queue head for other keys can join an outstanding probe. Earlier reads, follower checks and the leader consume slots first. A pending maintenance deadline closes admission. By default the writer waits for every admitted read before staging. This mode does no search past a blocked head. INFO reports `queued_probe_gets` as the setting. The counters `ring_queued_probe_gets` and `ring_queued_probe_reads` count resumed commands and the subset that submitted a device read. Prefix counters with `reactor_I_` on multiple owners. The latter count is already included in `gets_during_probe`.

[`--resume-gets probe-scan`](probe-scan.md) extends `probes` by checking up to 15 entries behind a blocked head per overwrite. It stops at a query or any command other than a GET or plain SET. Only GETs independent of the leader, queued mutations and pending publication may advance. The read budget and maintenance deadline still apply. INFO reports both `queued_probe_gets` and `probe_scan`. With scanning enabled, `ring_probe_scan_checks` counts entries inspected behind the head and `ring_probe_scan_gets` counts the GETs advanced there. These GETs are already included in `ring_queued_probe_gets`. Use the `reactor_N_` prefix on multiple owners.

[`--resume-gets independent`](independent-gets.md) extends `queued` with a bounded search behind a blocked queue head during foreground commits. It can pass GETs and unconditional three-argument SETs on other connections. It checks at most 15 additional entries per commit and uses the existing per-pass and per-commit read credits. The search stops at other commands. Both the publishing and queued write filters must rule out a dependency. INFO reports `independent_gets` as the setting, `ring_independent_checks` as the number of entries examined behind the head and `ring_independent_gets` as the number of reads advanced. The two counters appear in independent and maintenance modes, with `reactor_N_` prefixes for multiple owners.

[`--resume-gets maintenance`](independent-gets.md#reading-during-maintenance) extends the same search to asynchronous reclamation and expiry. The source reads and publication of a single slice share one scan window and at most one read depth of advanced GETs. INFO reports the setting as `maintenance_gets`. The `ring_maintenance_checks` and `ring_maintenance_gets` counters appear only in this mode, with `reactor_N_` prefixes for multiple owners.

INFO reports `resume_gets` for all seven modes, `commit_gets` from commit onward and `queued_commit_gets` from queued onward. The corresponding counters are `ring_resumed_gets` (issued from the queue during cleaning), `ring_before_clean_gets` (fresh arrivals admitted during the extra commit window) and `ring_queued_commit_gets` (issued from the queue during a foreground publication). They appear only when enabled and use the `reactor_N_` prefix in a group.

For a circular log with `--async-reclaim` and `--group-sets` above one, [`--pace-groups`](wide.md#group-size-under-storage-pressure) can end a group early near the space reserve. It leaves the next queued write in order for its own turn. INFO exposes `pace_groups` and, when enabled, `ring_paced_groups` on one owner or `reactor_N_ring_paced_groups` on multiple owners. The counter measures decisions to end a group early. The option defaults to off.

[For a queued MSET or MSETNX](batch-pressure.md), the same option checks the page reservation for the whole batch. If space would run out, an eligible cleaner can take up to 16 extra slices before attempting the command once. An active pass can continue below its threshold until the batch fits or the allowance ends. Existing capacity and key limits still apply. Monitor `ring_extra_slices`, `ring_extra_max_ns`, `ring_limit_hits` and `storage_refusals`.

When serving `INFO` in a native reactor group, the server takes one sample per owner for key counts, forwarded requests, refusals, publication counters and pages written. Totals and details reuse the same sample. If a generation changes during sampling or asynchronous cleaning counters disagree, the reader makes up to two further attempts. A paused owner cannot hold up the reply. A [file-backed trial](file-cycle.md) exposed different totals when a cleaner finished while the server was composing a reply. Individual fields can still change during sampling. There is no global snapshot. A [concurrent write test](descriptor-fua.md#a-page-count-discrepancy) checks that per-owner page writes add up to the total. Other counters can advance independently. Use a stopped writer and a verified restart for data integrity checks.

With two or more native reactors, [`--adaptive-wake`](wide.md#adaptive-wakeups) lets a running owner check an atomic flag for work. A sender writes to the pipe only when the owner has armed a blocking poll. This applies to forwarded commands, their replies and listener rotation. INFO reports `adaptive_wake` and, when enabled, `reactor_N_pipe_signals` for the number of pipe notifications attempted for owner N. The flag defaults to off and works with or without `--poll-us`.

With two or more native reactors, [`--rotate-accept`](accept.md) lets them take turns accepting sockets. The default keeps the listener shared. The option changes only which thread accepts a new connection. It can delay connection setup when the selected owner is busy. INFO reports the policy and each reactor's cumulative admitted sockets.

## Multicore NVMe reactors

For two or more controllers see the [set file, initialization and recovery protocol](nvme-set.md). The following describes the original one-controller layout.

On the native server, `--reactor --shards N` with an explicit NVMe transport divides namespace 1 into N fixed, contiguous regions. Every owner has its own queue pair, index, cache and DMA buffers. The [layout, compatibility rules and measurements](owners.md) cover this experiment. **Initialize only on a fresh, disposable, exclusively assigned test namespace.** A group refuses a second initialization. Omit `--initialize` on restart and use exactly the same owner count. The single-shard server and file-based backup tools cannot open this layout. Use [`--trace-owners`](routes.md) on an isolated loopback fixture to trace forwarding and reply delivery.

[`--reuse-replies`](allocator.md) is optional on native SPDK groups of two or more owners. For a forwarded single-key GET, the origin can transfer its empty output buffer to the owner, which returns it with the result. Unsent replies stay on the origin. Transfers require capacity between 64 and 16,384 bytes inclusive. INFO reports `reuse_replies` and, when enabled, `reactor_N_reply_loans` on the receiving owner. This changes neither DMA buffer ownership nor the acknowledgment policy.

[`--pack-appends`](packing.md#packing-new-writes) lets multiple records in a circular log share space without adding a continuation page solely for a short record. This can reduce the pages needed for MSET, MSETNX and grouped SETs. It defaults off, requires `--ring`, and never holds a command to wait for another. INFO reports `pack_appends`. The option can be changed on reopen.

[`--pack-reclaim`](packing.md) lets the circular cleaner merge whole adjacent groups of live records within one slice when that saves a page. It requires `--ring` and defaults off. INFO reports `pack_reclaim` and, when enabled, `ring_packed_pages_saved` for one owner or `reactor_N_ring_packed_pages_saved` for a group. The count increments at publication and includes whole merges, immediate page savings from record splits and any additional savings from window packing. Reopening requires the usual `--ring` flag. Packing can be changed on reopen.

[`--pack-reclaim-records`](packing.md#moving-individual-records) also moves complete leading records into unused space when the entire surviving group cannot fit. It implies `--pack-reclaim` and requires `--ring`. INFO reports `pack_reclaim_records`. When enabled, `ring_repack_splits` counts groups split this way and `ring_repack_shrunk_pages` counts continuation pages removed immediately. Each split removes zero or one such page. Subtract the latter counter and any `ring_window_pages_saved` from `ring_packed_pages_saved` for the number of whole merges in the ordered layout. Use the `reactor_N_` prefix on multicore servers. These counters advance only after durable publication. Compare total controller traffic and scheduled latency separately.

[`--pack-reclaim-window`](window-pack.md) lets automatic cleanup change the order of up to 128 surviving records if it saves at least one more 4 KiB page. It requires `--reclaim-by-page` and implies `--pack-reclaim-records`. It defaults off. Explicit checkpoints and slices sharing a commit with a foreground SET keep their normal order. INFO reports `pack_reclaim_window`. When enabled, `ring_repacked_windows` counts published slices that changed layout and `ring_window_pages_saved` counts the additional pages saved in those slices. The split and shrink counters describe the ordered layout used for comparison. Use the `reactor_N_` prefix for each owner. The option can change on reopen.

[`--scale-reclaim`](prefix.md) expands the early cleaning window according to the number of source pages left to scan. It requires `--async-reclaim` and, for SET groups larger than one, `--pace-groups`. It defaults off. Both runtimes expose `scale_reclaim` and `ring_scaled_slices`. For multiple owners, use `reactor_N_ring_scaled_slices`, `reactor_N_ring_early_slices`, `reactor_N_ring_extra_slices` and `reactor_N_ring_limit_hits` alongside `reactor_N_storage_refusals`. The [window calculation](prefix.md#counting-extents) uses the source extent count and the size of the waiting SET. Single-owner INFO reports sealed circular-log extents in `ring_extents`. The window affects scheduling before admission. It leaves space reserves, maximum work and the disk layout unchanged.

## Single-shard reactor

With the default one shard, `--reactor` runs the socket loop and one storage shard on the same thread. On Linux it pins that thread to the first CPU in its allowed set. Dispatch, command execution and reply handling share a thread, eliminating the worker queue, future and wakeup pipe. Only one command per connection can execute at a time. This mode is off by default. The file reactor uses synchronous commits.

A depth of one uses synchronous I/O with either files or SPDK and supports the optional cache. For a local file experiment in a fresh directory, run the following command.

```sh
mkdir -p build/one
./build/towerd --reactor --file build/one/db --durability durable --profile-get
```

For [parallel startup reads](replay-depth.md), `--replay-depth N` accepts 1 through 8. Depth one is the default. Higher depths require SPDK and `--reactor`. Both native and single-owner Seastar can queue 128 KiB windows in the committed portion of each owner's log, consuming them in order. Reserve N × 128 KiB of extra temporary DMA per owner above depth one. INFO reports `replay_depth` and per-owner `replay_ns`, `replay_windows`, `replay_pages` and `replay_peak` with the `reactor_N_` prefix for groups. These are startup measurements, independent of normal GET concurrency.

With SPDK, `--reactor --read-depth 8` allows up to eight independent GETs in flight across connections. The permitted depth is 1 through 32. All depths support the [page cache](storage.md#optional-page-cache). For example, add `--cache-mib 4` to reserve 4 MiB of data pages for this shard. Each slot reserves three DMA pages (12 KiB) in addition to the normal SPDK scratch area. A depth of eight adds 96 KiB of DMA space. The [NVMe setup](nvme.md) requires exclusive access to an isolated test namespace.

- The reactor checks whether all pages of an indexed GET candidate are cached before reserving a slot. A complete hit can return immediately even with every slot occupied. Any missing page results in one contiguous read for the full candidate. Missing keys and records still in the pending buffer use the regular lookup. The server verifies the record length, checksum and full key. A fingerprint collision triggers a full lookup. Expiry uses the time when the reactor began that lookup.
- At depth 2 or greater the reactor validates the record directly in DMA or cached pages, then appends the value to the connection’s output. A slow socket holds only its own reply bytes. A disconnect still permits validation and a cache fill. A fingerprint collision uses the ordinary full-key probe.
- A cache miss with all slots occupied waits for a completion before scheduling the read. It can complete reads from different connections out of order. A disconnect detaches the destination, while the DMA slot stays occupied until the read finishes.
- The reactor drains outstanding reads before mutations, MGET, maintenance, periodic flushes, explicit commits, checkpoint work and shutdown. An admitted write in durable mode waits for both barriers before the server makes its reply available. Each durable command commits separately. The default path waits synchronously for publication. Writes and checkpoints can delay other clients sharing the thread. Periodic and buffered replies still carry the [documented loss risk](#options-and-semantics).
- While I/O is outstanding the reactor polls for completions and checks sockets without sleeping. When idle it blocks until socket activity or the next maintenance or flush deadline. `--poll-us` optionally extends active polling after socket events. In [one Linux guest comparison](arrival-clocks.md), a 10 ms window used more CPU than 250 µs. It improved round-trip p99 in all four offset pairs while scheduled GET p99 rose in each. Measure both before increasing this setting.

INFO reports `reactor`, `read_depth`, `async_gets` (submitted asynchronous reads), `async_read_peak` (maximum occupied slots) and `async_read_full` (device reads that had to wait for a slot). These counts measure server activity. Device queue occupancy can differ. The counters and histograms accumulate for the server process lifetime.

When `--profile-get` is enabled, queue time includes waiting for a deferred command to resume and waiting for a free slot. For async GETs the storage interval runs from submission through observing completion. Validation, cache installation and encoding count toward execution. It can include work on other sockets and requests. A complete cache hit has zero transfer time. Synchronous collision reads add to the storage interval. Batch and pickup intervals are zero because the socket thread constructs the reply directly. Time waiting for the next socket send is outside this span. Measure client latency independently.

[Deterministic tests](../tests/reactor.cpp) force reverse completion order, slot saturation, disconnect and reuse, expirations, checkpoint changes, invalid data and failures during completion and publication. [SPDK integration tests](../tests/nvme.py) run pipelined binary commands from 24 clients, verify a stalled reader with 4 MiB of pipelined binary values, exercise half-closed sockets and reopen acknowledged writes through the original worker after a process kill. See the [SPDK test instructions](storage.md#reproduce-the-linux-integration-test).

### Overlapping durable SPDK commits

Add `--reactor --read-depth 8 --durability durable --overlap-reads` to a native [SPDK server](nvme.md). The optional page cache works with this mode. The default overlap mode writes data synchronously, then overlaps independent GETs with the two flushes and commit record write. Add `--async-writes` to also overlap the data writes. This experimental flag requires durable SPDK read overlap and defaults to off. One additional 12 KiB DMA buffer serves the asynchronous writes in sequence. A 512-byte bitmap tracks the keys changed by the command. Only one publication per owner can be pending.

By default a write waits for outstanding reads before changing the index. With `--async-writes`, the engine stages the command’s data pages in memory. During the data writes, two flushes and commit-page write, other connections can issue independent GETs, including cache hits, misses and reads of unchanged keys from the device. A GET for any changed key waits for publication, even if the command deleted that key or an old value is still cached. An unrelated key can also wait if its hash selects the same bit. Subsequent engine commands, INFO, DBSIZE, timers that change state and shutdown wait for publication. When maintenance becomes due during publication, the reactor continues servicing sockets. It runs the deferred work after publication and before the next mutation. The issuing connection stays busy until its reply is ready. A disconnect drops the reply and leaves publication running.

INFO reports `storage_refusals` for commands that reached the engine and received `-OOM storage capacity reached`, including key limits and insufficient bank space. The subset `key_limit_refusals` counts commands refused because the owner would exceed `--keys`. If a batch exceeds both the key and page budgets, it counts once in each counter. Multicore reactors expose `reactor_I_storage_refusals` and `reactor_I_key_limit_refusals` by owner. These process-lifetime counters exclude internal group attempts that get retried. They are separate from queue rejections. See the [maximum-record test](fill.md) for a case where admission stayed open while storage refused writes.

When a command needs the pending write, the reactor queues the command and keeps servicing other sockets. The queue holds up to **512 commands**, each bounded by the 64 KiB frame limit. A full queue rejects further commands that need a place with `-BUSY shard queue full` and increments `rejected_commands`. Independent GETs can still proceed. A connection with a queued command cannot start another command. The queue owns the arguments, so an accepted mutation runs even after the client disconnects. Shutdown drains accepted work.

Only an independent single-key GET can bypass queued engine work. Before looking in the cache or index, the reactor checks both the pending write bitmap and a table of 4,096 two-byte counters for queued commands. Each queued engine command other than a valid GET contributes every argument after the verb small enough to be a key. This covers all keys of an MSET, DEL or UNLINK. A short value, an option or a hash collision can delay an unrelated read. Counts are decremented as commands leave the queue. INFO and DBSIZE take their snapshots in queue order.

Each pass resumes up to 16 queued commands in order, stopping when another publication starts. The socket loop has a chance to send the previous acknowledgment before the next queued write. Synchronous index probes, a saturated read queue, maintenance and draining outstanding reads can still delay sockets. See [the eight-connection test](operations.md#queued-commands-and-socket-progress).

### Sharing cleanup with a SET

[`--join-reclaim-set`](join-cleanup.md) is experimental and off by default. It requires `--coalesce-reclaim --async-probes --work-budgets` and the usual durable asynchronous circular configuration. Request and owner traces assume separate publication timelines, so the server rejects those trace options with this experiment. Seven-extent slices and explicit checkpoints remain separate.

Only one plain unconditional SET at the queue head may join a four-extent automatic cleanup. Its overwrite check can use a spare maintenance slot during the source reads. The owner must have space for the SET before retirement and must verify the exact key or establish absence. Other commands retain their normal path. The owner keeps the SET queued through the shared descriptor's persistence barrier, even after a disconnect.

INFO reports `join_reclaim_set`. When enabled, `reclaim_sets` counts completed shared SETs and `reclaim_set_probes` counts additional read submissions for candidate checks. Use the `reactor_I_` prefix for owner I in a group. For a successful plain SET workload, add shared SETs to `async_commits + joined_sets` for the total. Each shared publication is already included in `ring_async_commits`. Its SET is included in the publication's extent and command counts. `ring_relocated_pages` counts only pages moved by cleanup.

[`--pack-reclaim-set`](shared-pages.md) also lets live records share the unused space on a short SET’s first page. It implies `--join-reclaim-set`, `--pack-reclaim-records` and `--pack-reclaim` with the same requirements. The owner keeps the SET at its original address and seals it separately if the next extent would have to wrap. INFO reports `pack_reclaim_set`. When enabled, `ring_packed_sets` counts published SETs that shared space with at least one relocated record. Use `reactor_I_ring_packed_sets` for owner I. This count is a subset of `reclaim_sets`. A split can fill the page without saving an entire page. The option defaults off and can be disabled on reopen.

### Grouping queued SETs

The experimental [`--async-probes`](probes.md) option needs `--async-writes` and uses one existing foreground read slot for an uncached plain SET overwrite. Until the record is verified the owner may admit up to read depth minus one independent GET device reads. A pending maintenance deadline or work budget can stop admission earlier. The counters `probe_reads` and `gets_during_probe` count submitted device reads. The `ttl_probe_reads` counter is the subset of probes for SET with EX or PX. In multicore mode inspect `reactor_I_probe_reads`, `reactor_I_ttl_probe_reads`, `reactor_I_gets_during_probe` and `reactor_I_joined_sets` per owner. The owner's publishing flag includes this initial verification phase. The default is off.

[`--overwrite-cache-mib N`](overwrite-cache.md) reserves up to N MiB per owner for exact keys in the circular log. It defaults to zero and requires `--ring --async-probes`. A match lets SET skip reading the old record to identify the key. GET, expiry, conditional checks and durable publication keep their existing rules. A hit skips the chance to detect damage to the previous copy during that check. The table starts empty on each restart. With the option enabled, INFO reports the per-owner limit `overwrite_cache_mib`, table size `overwrite_cache_bytes` and hits at staging as `overwrite_hits` or `reactor_I_overwrite_hits`. These hits include grouped writes. See the [measurements and limitations](overwrite-cache.md) before enabling it.

[`--reclaim-probes`](reclaim-probes.md) permits an eligible SET to read an old record while a cleaner publication is in flight. It requires `--async-reclaim --async-probes --work-budgets` and defaults off. SET staging still waits for the final cleaner flush. INFO reports `reclaim_probes` and, when enabled, per-owner `reclaim_probe_reads` and `reclaim_probe_ready`.

[`--early-probes`](early-probes.md) lets the next eligible SET start its read-only check in a spare slot before earlier GETs finish. It requires `--async-probes --work-budgets` and defaults off. Staging waits for every outstanding GET unless the publication option below also applies. INFO reports `early_probes`. When enabled, `early_probe_reads` counts early submissions already included in `probe_reads` and `early_probe_cached` counts checks served from cache. Use the `reactor_I_` prefix for these counters on multiple owners.

[`--publish-during-gets`](publish-gets.md) lets a verified SET start durable publication while unrelated GETs still have storage reads outstanding. It defaults off and requires `--ring --async-probes --work-budgets` and their prerequisites. The owner checks full keys, including possible group members and disconnected readers. An unchecked follower, a conflicting key or a second write group in the same read batch waits for the reads to drain. Cleaning and expiry still wait. INFO reports `publish_during_gets`. When enabled, `overlap_publications` counts groups started with reads outstanding and `overlap_readers` sums those reads. The [eligibility scan](publication-gate.md) counts the first unchecked follower in `overlap_unchecked`, the subset with a verified follower ahead of it in `overlap_checked_prefix`, and a key conflict found first in `overlap_conflicts`. These counters count decisions once per scan. Use the `reactor_I_` prefix for each counter on multiple owners.

[`--group-probes`](probes.md#parallel-checks-for-queued-overwrites) allows a plain SET leader to check queued overwrites in parallel. It defaults off and requires `--async-probes`, `--group-sets` above one and `--read-depth` of at least three. One GET slot remains available. Check `group_probes` in INFO. When enabled, `group_probe_reads` counts follower DMA submissions, `group_probe_cached` counts cached checks and `group_probe_joins` counts verified addresses reused during staging. Use the `reactor_I_` prefix on multiple owners. The existing `probe_reads` count covers leaders only. The difference between checks and reuse includes in-flight work and checks abandoned because of collisions or space limits.

[`--defer-follower-probes`](followers.md) requires `--ring --group-probes` and defaults off. When a queued SET would join without a reusable verification and the index has a candidate requiring a full-key check, leave it first in line for the next group. This can avoid a blocking follower read at the cost of another publication. Absent fingerprints and exact overwrite-key cache hits remain eligible. INFO reports `defer_follower_probes`. When enabled, `deferred_follower_probes` counts these decisions, with a `reactor_I_` prefix for each owner in a group.

The experimental [`--async-ttl-sets`](cycle.md#alternating-revisions) switch extends `--async-probes` or `--async-reclaim` to unconditional SET with one valid EX or PX option. At least one of the two options must be active. It defaults off, as the alternating tests saw worse scheduled GET p99 in every pair. The [separate switches](backlog.md#separating-the-two-ttl-options) let you enable just one extension when both underlying paths are active. Use `--ttl-probes` with `--async-probes` for asynchronous overwrite reads and `--ttl-reclaim` with `--async-reclaim` for the extra cleaning wait. INFO reports `ttl_probes` and `ttl_reclaim` individually and sets `async_ttl_sets` if either is active. Timed SETs remain outside plain SET publication groups.

The optional --group-sets N flag accepts 1 through 8. The default of 1 keeps individual publication. Values above 1 require the durable SPDK reactor with --async-writes and --overlap-reads. A waiting SET can include up to N−1 consecutive plain SETs already at the front of the queue. The reactor never delays a request to wait for a group. Reads, state queries, conditional writes and commands with expiry options break the sequence. A capacity failure leaves the command queued for normal error handling.

The experimental [`--coalesce-sets` option](set-runs.md) combines adjacent data extents within an existing SET group. It defaults off and requires `--group-sets` between 2 and 8. It can run independently of `--coalesce-reclaim`. Either option reserves a single 48 KiB publication buffer per owner. Active checkpoint mirrors keep separate writes. The feature changes neither admission nor on-disk layout.

The experimental [`--coalesce-mset` option](mset-runs.md) combines adjacent extents within one owner-local MSET or MSETNX. It defaults off and requires `--ring --async-writes` with durable read overlap. Each data command covers at most four extents or 48 KiB. The writer shares its 48 KiB buffer with the SET and reclaim options. A log wrap splits the run. This option adds no delay to wait for other requests and leaves both flushes in place.

INFO reports `coalesce_mset`. With asynchronous writes, `mset_commits`, `mset_extents`, `mset_pages` and `mset_commands` count completed multi-key publications, logical data extents, 4 KiB data pages and submitted data writes. On multiple owners use `reactor_N_mset_commits`, `reactor_N_mset_extents`, `reactor_N_mset_pages` and `reactor_N_mset_commands`. Sample after draining. A failed MSETNX condition adds zero. Descriptors and flushes are excluded from data counts.

INFO reports `coalesce_sets`. In completed shared SET publications, `group_extents` counts logical data extents after packing records and `group_commands` counts the corresponding data submissions. Subtract the latter from the former for commands avoided. Both exclude singleton publications, descriptor writes and flushes. On multiple owners read `reactor_N_group_extents` and `reactor_N_group_commands` after draining the workload. Live counters can change between reads. The existing `async_data_writes` and `async_data_pages` keep their logical extent and page counts for all foreground publications.

The engine applies members in queue order, including repeated keys, then seals one boundary and waits for both flushes. The pending key bitmap covers all members. No successful reply becomes available until the final flush completes. A disconnect discards only that connection's reply. Clients cannot request atomicity between separate SETs or predict group boundaries. Use a single supported MSET for atomic replacement. Group members' traces share publication completions, so adding their service times would double-count the shared work. See the [fault tests and comparison](stalls.md#sharing-publication-between-queued-sets).

See [the publication sequence](storage.md#durable-read-overlap) and [failure and recovery tests](operations.md#asynchronous-commit-tests). Periodic and buffered modes reject `--overlap-reads`.

### Yielding outstanding reads

The experimental [`--ring` layout](ring.md) requires `--reactor --durability durable`. Use a fresh file or blank test namespace and repeat the flag on reopen, including after restore. It uses neither a shadow index nor bank options. It supports concurrent foreground SPDK writes and reads. Reclamation defaults to synchronous operation. The experimental [`--async-reclaim`](async-reclaim.md) option requires `--ring --async-writes --overlap-reads` with SPDK and read depth 2–32. It lets independent GETs run during source reads, relocation and both barriers. At the space limit, a queued plain SET (also EX or PX with `--ttl-reclaim` or `--async-ttl-sets`) can wait for up to 16 extra cleaner slices before one execution attempt. Up to four of those extra slices can run [before the write would fail](async-reclaim.md#cleaning-through-live-records) when the previous slice released no data pages. Single-owner INFO exposes `ring_extra_slices`, `ring_early_slices`, `ring_early_limit` and `ring_limit_hits`. The optional [`--ring-start-pct` setting](ring-density.md#cleaning-trigger) accepts 75 through 95 and defaults to 75. Higher thresholds leave less room for bursts.

[Cleaning duration counters](backlog.md#counters-without-tracing) are available without request tracing. One run covers consecutive extra slices, starting after the initial cleaning slice and ending when the owner stops taking extra slices. `ring_extra_runs` counts completed runs, `ring_extra_ns` sums their elapsed nanoseconds, `ring_extra_max_ns` records the longest and `ring_extra_ge_250us` counts runs of at least 250 µs. A run can include other work and multiple waiting clients. For multiple owners, use the `reactor_N_` prefix. INFO snapshots may span concurrent changes.

The optional [`--expiry-budget N`](expiry.md) requires `--ring`. It permits 1–32 TTL-bearing record checks per expiry turn, skipping regions whose minimum deadline is still in the future. While work remains due, the reactor can schedule another turn on the next socket pass. The bound applies to record checks and does not include cleaner I/O or publication. INFO reports `expiry_budget` as zero for the default timer sweep. When enabled it also reports `reactor_expiry_interleaves` or `reactor_<id>_expiry_interleaves` for turns between cleaner slices. The option adds a memory-resident deadline tree. You can reopen without it.

[`--async-expiry`](async-expiry.md) requires `--async-reclaim` and `--expiry-budget` from one to eight. It uses the cleaner's DMA slots between publications. Independent GETs can finish while expiry reads or tombstone flushes are pending. A GET for a staged deletion waits for the final flush. The default is off. INFO reports `async_expiry` and, when enabled, per-owner `expiry_reads`, `expiry_commits`, `gets_during_expiry_reads` and `gets_during_expiry_commit` with the prefix `reactor_` or `reactor_<id>_`.

The [`--checkpoint-step-pct` option](step.md) controls how much free space to use between copies when a newly published bank is already at least 75% full. Values 1 through 50 are supported. The default of 50 preserves the previous behavior. INFO reports `checkpoint_step_pct`. A smaller step can increase write amplification. The ordinary first trigger and publication rules are unchanged.

Single-owner INFO reports [`ring_deleted_slots`](ring-churn.md) for the circular index. A deleted slot stays occupied while a live key depends on it or its counter is saturated.

The experimental `--reclaim-pause-us N` allows a pause between automatic cleanup slices after the previous relocation is durable. It requires `--async-reclaim` and accepts 1–10,000 µs. Omit it for the original schedule. `INFO` reports `reclaim_pause_us` (zero when off). The timer frees the writer and DMA slots for other work. Expiry work, the maintenance tick and low space can shorten the pause. The owner uses the maximum record size and remaining source extents for the space check. Extra work at the reserve and explicit checkpoints proceed without waiting. The native poller and Seastar timer round idle waits up to milliseconds. The setting is a scheduling hint. It supplies no bound on completion latency. See the [idle recovery check](cleaning.md#idle-progress).

[`--reclaim-duty-pct P`](cleaner-duty.md) uses the previous cleaner turn's elapsed time to set the next pause, up to 10 ms. It accepts 1 through 99, requires `--async-reclaim` and defaults off. Omit `--reclaim-pause-us` and `--pace-reclaim` when using it. Low space overrides the pause. Explicit checkpoints and due expiry retain their own scheduling.

[`--reclaim-idle-ms N`](reclaim-pacing.md#draining-after-writes-stop) changes the page pacing timer to a write inactivity interval of 1–1,000 ms. Requires `--pace-reclaim`. Off by default. Read-only traffic does not restart the write inactivity timer.

[`--reclaim-read-duty-pct P`](reclaim-pacing.md#spacing-idle-cleanup-during-reads) spaces automatic cleanup after a slice overlaps a GET during the idle drain. Requires `--pace-reclaim --reclaim-idle-ms N`. Accepts 1 through 99 and defaults off.

[`--pace-reclaim`](reclaim-pacing.md) adjusts the interval between automatic cleanup slices to the number of new data pages each owner appends. It requires `--async-reclaim` and excludes `--reclaim-pause-us`. The default is off. At the 75% trigger a full twelve-page retirement normally waits for four new pages. The next slice becomes eligible after 10 ms even without traffic. Explicit passes and low-space work can run immediately. INFO reports `pace_reclaim` and, when enabled, `ring_reclaim_growth`, `ring_reclaim_timer` and `ring_reclaim_pressure`. Prefix the three counters with `reactor_I_` on multi-owner servers.

Use [`--trim-prefix`](trim-prefix.md) with `--ring --durability durable` to release up to eight consecutive obsolete single-record extents during an ordinary commit. A live or packed extent stops the scan. The map costs two bits per data page per owner. Check `prefix_bytes_per_shard` and the `ring_trim_commits`, `ring_trim_extents` and `ring_trim_pages` counters in INFO. Group counters use the `reactor_I_` prefix. It is off by default and can be disabled at restart without a format change. It does not issue device TRIM commands.

Use [`--reclaim-headroom`](headroom.md) with `--ring` to adjust the automatic cleaning threshold from the number of indexed pages. The configured start percentage remains the floor. The option can raise the threshold as far as 90%. This leaves less space for bursts. Check `ring_indexed_pages` and `ring_trigger_pages` on one owner or their `reactor_I_` equivalents on multiple owners. The estimate counts indexed records until they are removed, including expired records awaiting cleanup. The on-disk format and explicit checkpoint behavior are unchanged.

[`--reclaim-feedback`](reclaim-feedback.md) requires `--pace-reclaim`. The option changes the growth wait according to pages freed and room left in the circular log. INFO reports `reclaim_feedback` and, when enabled, the counters `ring_reclaim_extended` and `ring_reclaim_shortened` per owner. Timer and space-pressure overrides still apply. Leave this experiment disabled for normal use.

With multiple owners and `--async-reclaim`, INFO reports `reactor_I_ring_cleanup_pending` while the owner has a publication or source operation in progress, an active pass or a new pass due. It stays set between paced slices. `reactor_I_ring_data_pages` counts occupied data pages excluding wrap padding. `reactor_I_ring_retired_pages`, `reactor_I_ring_relocated_pages` and `reactor_I_ring_wraps` count work since opening. These four measurements refresh between publications. `reactor_I_pages_written` includes descriptor pages since opening. `reactor_I_commit_generations` includes generations from earlier runs. The fields can come from different instants. For [post-traffic checks](settled-cleaning.md), wait for expected expirations, no pending work and stable repeated samples, then compare the counters with the target. A zero pending flag alone does not establish that the log contains only live records.

[`--reuse-reclaim-reads`](cleanup-pulses.md#source-reads) retains unconsumed source pages for the next cleanup slice on the same owner. It requires `--async-reclaim`, defaults off and works with either read grouping policy. Each enabled owner reserves a buffer for 21 pages (84 KiB of content). INFO exposes `reuse_reclaim_reads`. With asynchronous reclamation, `ring_reclaim_read_pages` counts 4 KiB pages submitted for cleaner reads after cache checks. `ring_reclaim_reused_pages` counts pages carried into subsequent plans before cache checks. One page can be carried more than once. Both counters exclude expiry and foreground reads. Use the `reactor_I_` prefix for the counters on multi-owner servers.

[`--coalesce-reclaim-reads`](reclaim-reads.md) combines adjacent uncached source reads during `--async-reclaim`. The maximum transfer is 48 KiB. Cache hits and ring wrap stop each run. This setting defaults off and is independent of the write option below. `ring_async_reads` counts submitted cleaner reads. `ring_async_reads_saved` counts additional source requests covered by those submissions. Use the `reactor_I_` prefix on multi-owner servers.

Use [`--coalesce-reclaim`](coalesce.md) with `--async-reclaim` to submit adjacent relocation extents together. It increases the publication buffer by 36 KiB per owner. The default still submits one write per extent. In INFO, compare `ring_async_writes` with `ring_async_extents` on an idle owner. With multiple owners use the `reactor_I_` prefix.

[`--yield-reclaim`](yield-reclaim.md) allows one queued group of plain SETs to take an automatic cleanup turn. A completed cleanup publication restores that allowance. Due maintenance timers, budgeted expiry, explicit checkpoints and low-space work keep priority. It defaults off and requires `--async-reclaim`, `--work-budgets` and, for grouped SETs, `--pace-groups`. INFO reports `yield_reclaim` and counts grants in `ring_reclaim_yields` when enabled. With multiple owners, use `reactor_I_ring_reclaim_yields`.

[`--wide-reclaim`](wide-reclaim.md) lets automatic cleaning move up to seven extents within one publication when the log has room. It requires `--coalesce-reclaim`. Direct checkpoint requests and low-space slices keep the four-extent limit. Each device command still transfers at most 48 KiB. INFO reports `wide_reclaim` and, when enabled, `ring_wide_commits` after the final flush. On a multi-owner server use `reactor_I_ring_wide_commits`. Leave this option off by default.

[`--reclaim-by-page`](page-reclaim.md) lets automatic cleanup consume up to twelve whole extents from the existing twelve-page read window. Each extent uses one to three pages. The owner also caps the number of records examined and checks the relocation reserve before taking another extent. Explicit checkpoints and slices that include a foreground SET keep their four-extent limit. This option requires `--coalesce-reclaim`, excludes `--wide-reclaim` and defaults off. INFO reports `reclaim_by_page`. When enabled, `ring_page_extended_commits` counts completed commits processing more than four source extents and `ring_page_extra_extents` counts the extents beyond four. Prefix these counters with `reactor_I_` for owner I.

For [multi-owner cleaning traces](read-queue.md#where-reads-wait), use `--trace-owners --trace-capacity` on the native server and `--trace-capacity` on the loopback latency client. This keeps routing data and reserves space for 262,144 requests, 524,288 maintenance intervals, 262,144 reclamation intervals with asynchronous cleaning, and 65,536 long poll gaps. Stop the server gracefully to collect the log.

With asynchronous reclamation, request tracing also captures [cleaner boundaries](reclaim-traces.md). Add `--trace-reclaim-cpu` for thread CPU samples. It requires `--async-reclaim` and one of `--trace-requests`, `--trace-capacity` or `--trace-owners`. Keep these diagnostics off in baseline runs.

The experimental `--async-checkpoint` flag requires `--async-writes`. It reserves eight separate DMA slots for checkpoint reads and returns to the socket loop between submission and completion. See the [limitations, INFO counters and measurements](async-checkpoint.md). With this flag, `--defer-mirrors` can [leave unplanned positions for the scan](mirrors.md). The optional [`--async-appends`](appends.md) allows independent GETs during bounded writes to the next bank. Mutation and bank reuse wait for every submitted write.

The experimental `--yield-reads` option requires `--reactor --overlap-reads`. Once a read batch reaches the configured depth, it drains over successive socket passes. A write waiting for outstanding reads and a due maintenance pass prevent continuous refill. INFO reports `yield_reads`, `reactor_read_yields` (commands held by this rule) and `reactor_maintenance_yields` (new maintenance deferrals with reads outstanding). The [comparison under load](stalls.md#yielding-between-read-batches) found mixed effects. The default still waits for slots inline.

[`--sector-gets`](sector-gets.md) can shorten an ordinary GET to the sectors covering its record. It defaults to off and requires an SPDK reactor with `--read-depth` of at least two and the page cache disabled. Native and single-owner Seastar accept it. Devices with 4 KiB sectors retain full-page transfers. INFO reports `sector_gets`. When enabled, `get_sector_bytes` gives the device sector size, `trimmed_gets` counts shorter submissions and `get_bytes_saved` sums omitted bytes relative to the complete logical pages of those submissions. Use the `reactor_I_` prefix for these three fields with multiple owners. `pages_read` counts logical pages. With `--async-mget`, [array reads](array-sectors.md) can also use shorter transfers. Overwrite checks, inline arrays and maintenance still read full pages.

[`--poll-gets-before-service`](get-poll.md) lets a storage owner with asynchronous GETs in flight check its SPDK queue pair one more time before servicing sockets. It requires `--reactor` and `--read-depth` of at least 2. The default is off. The Seastar experiment makes the check before resuming suspended connections. A check can finish outstanding GETs, including those sharing a read, and submit a follow-up read for a key collision. The ordinary loop retains the write, maintenance and deferred command budgets.

`INFO` reports `poll_gets_before_service`. When enabled, `extra_get_polls` counts additional checks with pending GETs, `useful_get_polls` counts checks that finished at least one logical GET and `extra_get_completions` counts all GETs finished by those checks. The counters include disconnected readers whose storage slots are still outstanding. Multi-owner servers prefix the three counters with `reactor_<id>_`. Shared reads and retries can make logical GET counts differ from the `async_gets` submission count.

[`--share-gets`](shared-gets.md) lets ordinary GETs on separate connections share one outstanding storage read on the same owner. The block and page count must match exactly. When combined with `--sector-gets`, both sector boundaries must also match. Each request still consumes a read slot and gets independent key, expiry and ordering checks. This option defaults to off and requires SPDK, `--reactor` and `--read-depth` of at least two. INFO reports `share_gets`. When enabled, `shared_gets` and `shared_get_pages` count avoided transfers and pages. `async_gets` counts submitted transfers and the depth limit still applies to logical readers. Use the `reactor_I_` prefix for the three per-owner counters on a multi-owner server.

[`--async-mget`](async-mget.md) lets a valid owner-local array yield between bounded reads on native and Seastar. This experimental option is disabled by default. It requires a durable SPDK reactor with `--read-depth` of at least two, `--overlap-reads` and either `--yield-reads` or `--work-budgets`. The owner uses a single expiry timestamp and queues mutations until all results are encoded. At least one slot remains available for independent GETs. An array with more distinct cold extents than available slots may need several I/O rounds.

`INFO` reports `mget_reads` and `mget_read_bytes` for submitted array reads. `mget_trimmed_reads` counts shortened submissions. `mget_bytes_saved` counts bytes omitted from the same commands relative to full pages. The counters cover both `MGET` and `TOWER.MGETPTTL` and have the `reactor_I_` prefix on a multi-owner server. Records sharing a transfer contribute once to its byte count.

`--work-budgets` enables `--yield-reads` and applies [fixed limits per pass](scheduling.md) to new and queued work together. INFO exposes `work_budgets`, `reactor_read_budget_stops` and `reactor_group_budget_stops`. A stop counts a deferral at admission or an attempt to resume a queue head after its allowance ran out. Other dependencies can also block the same command. These counters can overlap with read yields. On a single reactor, `reactor_expired` counts expiry events during maintenance, including checkpoint copying.

## Descriptor Force Unit Access

The experimental `--descriptor-fua` option requires a direct PCIe namespace or PCIe controller set, `--reactor --ring --durability durable --overlap-reads --async-writes` and an appropriate read depth. It defaults off. Both native and Seastar use the same publisher. The server rejects the option for files and NVMe/TCP. A TCP set fails its device check before initialization.

The owner waits for all data writes and the namespace flush. It then issues a descriptor write with Force Unit Access and waits for its successful completion before acknowledging the group. Synchronous publications still use both explicit flushes. `INFO` reports the configured mode in `descriptor_fua`. With [NVMe counters](#live-nvme-latency-counters), the last barrier of a forced publication is included in the descriptor timing and command count.

Keep the default for deployment. The [isolated comparison and fault tests](descriptor-fua.md) used private backing files and a separate test target. There is no physical power-interruption result for this path.

## Compact circular index

Add `--compact-index` to a `--ring` launch to use ten bytes per slot in place of the default twelve. The option is per process and applies to every owner. Restarting with the option removed rebuilds the standard index from the same records. Allow enough RAM for the larger allocation on rollback. No device initialization or data conversion is needed.

For a circular log, the `compact_index` field in `INFO` is 0 or 1. `index_bytes_per_shard` reports the slot allocation for one owner. Multiply by `shards` for the total. Add expiry metadata, caches, network buffers, DMA and process overhead separately. A shorter fingerprint can require extra storage reads. See the [measurements and cold restart tests](compact-index.md) before enabling this option.

## Dense circular index

For a higher load factor, use `--ring --dense-index`. The dense option allocates nine bytes per slot and reserves one extra slot for every six keys, rounding up. The server still enforces the configured per-owner key limit.

In `INFO`, `dense_index` is 1 only for the nine-byte layout. `index_tag_bits` gives the minimum fingerprint width, 32 for the standard layout, 16 for compact, and 8 to 16 for dense depending on the size of one owner's logical log. Check [miss probes and cold reads](dense-index.md) before trading RAM for a higher occupancy. For all four layouts, a read-only lookup can stop after checking a slot with no continuing probe paths. Inserts still require a vacant slot.

## Eight-byte circular index

`--ring --word-index` allocates eight bytes per slot and one extra slot per eight keys, rounding up. Each owner must have fewer than 2³³ data pages after subtracting the two descriptor pages. Choose at most one of `--compact-index`, `--dense-index` and `--word-index`. A restart rebuilds the chosen index from the existing log. Reserve enough memory for the larger layout before rolling back.

When enabled, `INFO` includes `word_index 1` and `index_aligned_tag_bits 16`. Records starting inside a page use `index_tag_bits`, which can fall to eight for large owners. A short tag can force an extra storage read even for a missing key. Review the [capacity and candidate counts](word-index.md) before trying this experimental layout on a latency-sensitive workload.

## Live NVMe latency counters

Add `--nvme-stats` to a durable SPDK reactor to see slow commands in Redis `INFO` while the server is running. This works on a single native or Seastar shard and on native reactor groups. It is off by default. The mode reuses the progress recorder's command slots and cannot share them with `--trace-progress` or `--owner-watch-fd`. It samples a monotonic clock during polling, so keep a separate run with the option off when comparing latency.

`nvme_stats:1` confirms collection. For one owner the prefixes are `nvme_read_`, `nvme_data_`, `nvme_descriptor_` and `nvme_flush_`. In groups prepend `reactor_N_`, with owners numbered from zero. For example, `reactor_3_nvme_flush_pending` counts outstanding flushes for owner 3.

| Suffix | Meaning |
|---|---|
| `commands` | Successful NVMe commands since the recorder started after engine recovery |
| `late` | Commands taking at least 250 µs |
| `late_gap` | Late commands with a gap of at least 250 µs between completion checks |
| `slow` | Commands taking at least 5 ms |
| `slow_gap` | Slow commands with a gap of at least **250 µs** |
| `total_ns`, `max_ns` | Sum and maximum of successful command durations in nanoseconds |
| `pending`, `oldest_ns` | Commands being submitted or awaiting callbacks and the age of the oldest in nanoseconds. Both are zero when idle |

A command starts immediately before submission and ends at its callback. The first and final intervals count toward the largest polling gap. Rejected submissions and failed completions release their slots without incrementing successful totals. Reads include probes and maintenance. `data` counts ordinary write commands, including combined extents. `descriptor` counts metadata writes identified by the NVMe driver. `flush` includes both publication barriers.

Read the same fields before and after a burst in the same process. Subtract the `slow_gap` delta from the `slow` delta to count commands that exceeded 5 ms even though the owner checked for completions at least every 250 µs. A gap can include submission, other reactor work or descheduling. These numbers cannot isolate media latency. Multiple commands may overlap.

An `INFO` response samples live owners independently. Counts, times and outstanding slots can change during that sample. The maximum is cumulative and resets on restart. Inspect a stalled owner through a connection accepted by another owner if possible. An `INFO` command on the stalled owner can queue behind the same operation. The [controlled pause and counter comparison](flush-target.md#checking-live-counters) exercises this path.

### NVMe polling and callback timing

Use [`--nvme-poll-stats`](nvme-poll.md) to break down time on the owner. It implies `--nvme-stats` and reports `nvme_poll_stats` as 1. Both options default off. Recording adds clock reads at submission return, polling return and consumption. For the same four command prefixes the following fields accumulate from startup.

| Suffix | Meaning |
|---|---|
| `submit_ns` | Command start through return from the submission call |
| `outside_ns` | Submission return through the first completion check, plus each interval from a check's return to the start of the next check |
| `prior_polls_ns` | Time inside checks that returned with this command still outstanding |
| `final_poll_ns` | Start of the completing check through the callback timestamp |
| `checks` | Number of checks while this command was outstanding, including the completing check |
| `slow_` before any of the five fields above | The same sum restricted to commands lasting at least 5 ms |
| `slow_submit_half`, `slow_outside_half`, `slow_prior_half`, `slow_final_half` | Slow commands where submission, one interval outside checks, one earlier check or the final interval took strictly more than half of the command time. Each command counts at most once. |
| `untimed` | Successful commands without a complete sequence of submission and polling timestamps |
| `consumed`, `handoff_ns`, `handoff_max_ns` | Count, total and maximum time from the callback timestamp to the owner's first observation of the ready result |
| `handoff_late`, `handoff_slow` | Handoffs taking at least 250 µs or at least 5 ms respectively |

Use quiet endpoints with `pending` and `untimed` both zero and `commands` equal to `consumed`. Subtract additive fields between the endpoints. The first four duration deltas sum to `total_ns`. Handoff begins at that interval's end and includes callback accounting. It ends before processing the result or replying. The maxima are cumulative. During live traffic concurrent updates can straddle an INFO sample.

An earlier poll may complete other commands. One queue check can contribute to multiple pending commands. All intervals include scheduling pauses. A long check can mean the owner stopped running inside the call. These clocks cannot determine the instant hardware finished a command.

## Reactor stall timing

For selected seconds in a long live run, [match the client and owner by request](live-pair.md). The Linux diagnostic option `--request-watch-first-round` selects complete rounds of 20 registered lanes in a sealed request recording. The first round is zero.

For paired timestamps from both ends of a connection, use the [bounded request trace](stalls.md). It can run independently of GET profiling. The [live workload recorder](live-stages.md) combines `--trace-owners` and a separate Linux `--request-watch-fd` to preserve completed request stages through process loss.

With `--reactor --profile-get`, INFO reports cumulative interval counts, maximum nanoseconds and counts at or above 25, 50, 100 and 250 µs. For example, `reactor_active_ge250us` counts long passes and `reactor_active_max_ns` records the longest. Wall time includes descheduling. The following intervals can overlap and should be interpreted separately.

| Prefix | Interval |
|---|---|
| `reactor_active` | One pass from device progress through socket service, excluding the poll loop and any idle sleep inside it |
| `reactor_slot` | Waiting for a free asynchronous read slot |
| `reactor_drain` | Waiting for outstanding reads before a non-GET engine command |
| `reactor_maintenance` | A maintenance call, including draining and any synchronous commit |
| `reactor_command` | Non-GET engine execution through synchronous completion or asynchronous submission, excluding earlier draining and maintenance |

## GET timing and polling

Both options are off by default. INFO always reports `profile_get` and `poll_us`. Neither option changes the durability setting.

- `--profile-get` records valid single-key GET hits and misses whose replies reach the socket thread. It excludes MGET, authentication failures, queue rejections and work abandoned before pickup. It allocates about 1.3 MiB of histograms per process plus a shared trace per in-flight GET. Timing and allocation have overhead. Compare against an uninstrumented run.
- `--poll-us N` accepts 0 through 10,000 microseconds. The network thread uses nonblocking poll after events. Each shard briefly spins after a batch outside the queue lock. A new job, maintenance deadline, periodic flush deadline or shutdown ends the shard wait early. During checkpoint copying the worker proceeds directly to more work. Once idle, threads resume blocking. Repeated work can keep threads busy continuously. On Linux this option also pins the network thread to the next CPU in the allowed set after the shard workers, wrapping if needed. Leave CPU capacity for the client and other work.

Use a separate server for each measurement. The counters and histograms accumulate from process startup. This example overwrites numbered benchmark keys.

```sh
mkdir -p build/profile
./build/towerd --file build/profile/db --shards 4 --pages 32768 --keys 8192 --profile-get
# In another terminal
./build/latency 6380 4 3000 12 4096 8192
redis-cli -p 6380 INFO | grep '^get_'
```

The following intervals describe the default worker. For the reactor, see the [timing differences](#single-shard-reactor). Each stage has `get_STAGE_sum_ns`, `get_STAGE_slow_sum_ns`, `get_STAGE_p50_ns`, `get_STAGE_p99_ns` and `get_STAGE_p999_ns`. Histogram percentiles use approximate upper bounds. The sums use individual measurements in nanoseconds.

| Stage | Interval |
|---|---|
| queue | Before submission through the start of execution, including the shard lock, wakeup and earlier jobs |
| storage | Elapsed time in backend read transfers, including copies and any descheduling inside the call. A cache hit or index miss can take zero transfer time |
| execution | Other command work including record checks and RESP construction |
| batch | End of execution until the worker starts to publish the reply, including any remaining group work and commit wait |
| pickup | Start of reply publication until the socket thread retrieves the result |
| total | Sum of all five intervals for this GET. Request parsing and socket writes fall outside this interval |

`get_samples` counts observations. `get_slow_count` counts server totals at least 250 µs. The slow sums include all five intervals for just those requests, so their ratios describe where those requests spent time. `get_storage_over_budget` counts requests whose backend transfers alone took at least 250 µs. A client can miss its latency target even when the server total is lower.

The load generator prints GET_SUM and SET_SUM in nanoseconds. For each operation type, dispatch time plus RTT equals scheduled elapsed time. With exactly matching GET samples, subtract the server total **sum** from the GET RTT **sum** and divide by the count to obtain mean time outside the server span. That includes client processing, TCP, parsing, response transmission and scheduling. It cannot isolate network transit. Percentiles from separate distributions do not add.

## Supported subset

PING, HELLO 2/3, AUTH, SELECT 0, QUIT, INFO, DBSIZE, CONFIG GET, GET, GETMETA, GETDEL, SET with EX/PX/KEEPTTL and NX/XX, CAS, MGET, MSET, MSETNX, EXISTS, DEL, UNLINK, TTL, PTTL, EXPIRE, PEXPIRE, TOUCHTTL, PERSIST, INCR, INCRBY, DECR, DECRBY and INCRLIMIT. HELLO switches reply encoding. This is a partial Redis interface. There is no transaction, scripting, data structure or RESP3 push support; Redis Cluster routing (`-MOVED` / `CLUSTER SLOTS` with selectable CRC16-16384 slots) lives in `tower_cluster` and `tower_pb` ([replication.md](replication.md)). Multi-key operations require one owner or return CROSSSLOT. Conservative space reservation can reject a batch near capacity. UNLINK uses the same logical tombstone as DEL. The absolute expiry clock is Unix milliseconds.

### Namespace configuration (`--config`)

Pass `--config PATH` to `towerd` (and `tower_cluster` / `tower_pb`) to load a zero-dependency strict TOML namespace policy file ([src/namespace_config.hpp](../src/namespace_config.hpp)):

```toml
[namespace.profiles]
durability = "periodic"
flush_interval_ms = 10
default_ttl = "30d"

[namespace.frequency_caps]
durability = "durable"
default_ttl = "24h"

[namespace.audiences]
durability = "async"
default_ttl = "7d"
```

- **Section format:** `[namespace.<name>]` or `[acl.<username>]`, where `<name>` / `<username>` is 1–64 characters starting with `[A-Za-z0-9_]` followed by `[A-Za-z0-9_-]`. Full-line and inline `#` comments, double-quoted strings, and single-quoted strings are supported.
- **Namespace keys (`[namespace.<name>]`):**
  - `durability`: quoted string in `{"durable", "periodic", "async"}` (default `"durable"`).
  - `flush_interval_ms`: positive 64-bit integer without leading zeros (default `0`).
  - `default_ttl`: quoted positive duration ending with `ms`, `s`, `m`, `h`, or `d` (default `0`, no expiry).
- **Per-namespace ACLs (`[acl.<username>]`):**
  ```toml
  [acl.reader]
  password = "reader-secret"
  namespaces = ["profiles", "audiences"]
  permissions = ["read"]

  [acl.admin]
  password = "admin-secret"
  namespaces = ["*"]
  permissions = ["read", "write", "admin"]
  ```
  - `password` (required): non-empty quoted string.
  - `namespaces` (optional, default `["*"]`): non-empty string array of allowed `<ns>:` key prefixes or `"*"` for all namespaces.
  - `permissions` (alias `commands`, optional, default `["read"]`): non-empty string array containing any combination of `"read"`, `"write"`, and `"admin"`.
  - When `[acl.<username>]` entries are configured, clients authenticate via 2-argument `AUTH <user> <pass>` (legacy 1-argument `AUTH <pass>` remains supported when `TOWER_PASSWORD` is set). Unauthenticated commands return `-NOAUTH Authentication required.`; commands lacking the required permission class or targeting an unauthorized key namespace return `-NOPERM this user has no permissions to run this command or access this key`.
- **Strict validation:** Unknown keys, malformed section headers, duplicate namespaces/users/keys, ACL users missing `password`, unquoted strings, leading-zero/non-positive integers, and duration overflows fail startup with `std::invalid_argument` including the 1-based line number.
- **Key prefix matching:** Keys match `<name>:` (the substring strictly before the first `:`, e.g., `frequency_caps:user42` matches `frequency_caps`; `profiles` without `:` or `:profiles` with an empty prefix do not match).
- **Automatic `default_ttl` application:** When a matched namespace defines `default_ttl`, `SET` applies it automatically whenever no explicit `EX`, `PX`, or `KEEPTTL` is provided (on `--reactor` paths, plain 3-argument `SET` expands to `PX <default_ttl_ms>` before routing so grouped/probed `simple_set` fast paths preserve the TTL). `INCRLIMIT` and `CAS` (with `expected_version = 0`) also apply `default_ttl` on key creation when no explicit `EX`/`PX` is given.
- **Telemetry:** `INFO` always includes `namespaces:<N>` followed by one line per configured namespace:
  ```text
  namespaces:3
  namespace_audiences:durability=async,flush_interval_ms=0,default_ttl_ms=604800000
  namespace_frequency_caps:durability=durable,flush_interval_ms=0,default_ttl_ms=86400000
  namespace_profiles:durability=periodic,flush_interval_ms=10,default_ttl_ms=2592000000
  ```
  `CONFIG GET` exposes `tower-config` (the file path) and `tower-namespaces` (the configured namespace count).

### Adtech workload primitives (`SET KEEPTTL`, `INCRLIMIT`, `GETMETA`, `TOUCHTTL`, `CAS`)

Implemented in [src/resp.cpp](../src/resp.cpp) and verified in [tests/adtech_primitives.cpp](../tests/adtech_primitives.cpp) (`adtech_primitives`):

- **`SET key value [NX | XX] [EX seconds | PX milliseconds | KEEPTTL]`**
  - `KEEPTTL` preserves the existing live key's expiry deadline (if the key is absent or expired, writes with no expiry and does not apply a namespace `default_ttl`). Combining `KEEPTTL` with `EX` or `PX` returns `-ERR syntax error`.

- **`INCRLIMIT key delta limit [EX seconds | PX milliseconds]`**
  - Atomic bounded counter for frequency caps and rate limits. Both `delta` and `limit` must be positive signed 64-bit integers (`> 0`).
  - Reads the current signed 64-bit integer value (`0` if missing/expired; returns `-ERR value is not an integer or out of range` for non-integer values and `-ERR increment or decrement would overflow` on signed 64-bit overflow).
  - If `cur + delta <= limit`: stores `cur + delta` and returns a 3-element integer array `*3`: `[1, new_value, limit - new_value]`. TTL precedence: explicit `EX`/`PX` if supplied, else existing TTL if updating a live key, else matched namespace `default_ttl` on create, else no expiry.
  - If `cur + delta > limit`: leaves the key untouched (does not create a missing key) and returns `*3`: `[0, cur, remaining]`, where `remaining = max(0, limit - cur)`.
  ```sh
  redis-cli -p 6380 INCRLIMIT frequency_caps:user42 1 5 EX 86400
  # 1) (integer) 1   (allowed)
  # 2) (integer) 1   (new value)
  # 3) (integer) 4   (remaining headroom)
  ```

- **`GETMETA key`**
  - Single-lookup value + metadata fetch (also allowed in `--read-only` mode).
  - Returns null (`$-1` in RESP2, `_` in RESP3) if the key is missing or expired.
  - For a live key, returns a 4-element RESP array `*4`: `[<bulk value>, :<pttl_ms>, <bulk version>, :<value_bytes>]`:
    - `pttl_ms`: `-1` if persistent, or remaining milliseconds `>= 0`.
    - `version`: unsigned 64-bit decimal bulk string computed via keyed SipHash-2-4 (`record_version(value, expires)`) over record content and expiry deadline. Guaranteed non-zero for every live record (`"0"` is reserved for absent/expired keys) and stable across circular-log relocation and cold `Engine` reopens.
    - `value_bytes`: exact byte length of `value`.
  ```sh
  redis-cli -p 6380 GETMETA profiles:42
  # 1) "active"
  # 2) (integer) 59812
  # 3) "11498765432109876543"
  # 4) (integer) 6
  ```

- **`TOUCHTTL key (EX seconds | PX milliseconds)`**
  - Atomically refreshes the TTL on an existing live key relative to `monotonic_wall_ms()` while preserving its exact binary payload.
  - Rejects non-positive or invalid durations with `-ERR invalid expire time in touchttl` even when the key does not exist.
  - Returns `:1` if the live key was updated, or `:0` if missing/expired.
  ```sh
  redis-cli -p 6380 TOUCHTTL profiles:42 EX 2592000
  # (integer) 1
  ```

- **`CAS key expected_version new_value [EX seconds | PX milliseconds]`**
  - Optimistic compare-and-swap against the 64-bit version returned by `GETMETA` or a prior `CAS`. `expected_version` must be an unsigned 64-bit decimal integer without leading zeros (except `"0"`, which means **create-if-absent**). `new_value` is limited to 8,192 bytes.
  - If the current live version (`"0"` if absent/expired) equals `expected_version`: writes `new_value` (using explicit `EX`/`PX` if supplied, else preserving the existing TTL on update, else applying matched namespace `default_ttl` on create, else no expiry) and returns `*2`: `[:1, <bulk new_version>]`.
  - On version mismatch: leaves the key untouched and returns `*2`: `[:0, <bulk current_version>]`.
  ```sh
  redis-cli -p 6380 CAS profiles:42 0 '{"tier":"gold"}' EX 3600
  # 1) (integer) 1
  # 2) "9876543210123456789"
  redis-cli -p 6380 CAS profiles:42 9876543210123456789 '{"tier":"platinum"}'
  # 1) (integer) 1
  # 2) "1234567890987654321"
  ```

### Reading a value and its remaining lifetime

`TOWER.MGETPTTL key [key ...]` is a TowerDB extension for [recovery scans](verification.md). It accepts one through seven binary keys on a single owner. The flat array contains the value followed by the PTTL integer for each input in order, including duplicates. A persistent value has PTTL `-1`. Missing and expired keys return a null and `-2`. Other lifetimes are in milliseconds. All pairs use the same time and owner snapshot.

The default path reads synchronously. With [`--async-mget`](paired-reads.md), an eligible command yields between reads and independent GETs can progress while the array waits for storage. Each command uses one snapshot. A full recovery scan still requires a quiescent store because a later batch can see a newer version. The experimental cluster rejects it. Keys on different owners return `CROSSSLOT`. The seven-key limit keeps even a full-width response below 64 KiB. The standard Redis `MGET` and `PTTL` commands keep their existing behavior.

### Atomic conditional inserts

[Redis MSETNX](https://redis.io/docs/latest/commands/msetnx/) accepts one or more key/value pairs. TowerDB returns integer 1 when it inserts all of them. If any key still exists, it returns integer 0 and changes nothing. The owner checks every key at the same command time. An expired key counts as absent. For a repeated absent key the last value wins. Successful writes clear any earlier expiration. All keys must route to the same owner. Both the 128-argument limit and the 64 KiB encoded frame limit apply.

Each successful MSETNX uses the same publication path as MSET. Durable mode waits for both storage barriers before exposing a success reply. A dropped connection can still leave a committed request whose reply was lost. The [checkpointed initial loader](live-capacity.md#conditional-batches) reconciles those keys on restart. A command with no changes issues no new publication on an otherwise clean owner. See the [Redis comparisons](../tests/redis_compat.py), [engine checks](../tests/engine.cpp) and [publication fault tests](../tests/reactor.cpp).

### Expiry limits

SET with EX or PX requires a positive decimal integer. EXPIRE and PEXPIRE delete an existing key for a valid nonpositive duration. A malformed integer, a seconds value that cannot be converted to signed 64-bit milliseconds, or a deadline above 9,223,372,036,854,775,807 ms returns an error and leaves the record unchanged. In particular, EXPIRE with -9223372036854776 seconds must preserve the key. An older build incorrectly deleted it. Expiry arguments with leading zeros or negative zero are rejected.

The [Redis differential suite](../tests/redis_compat.py) checks 60 boundary cases against Redis 7.0.15, including the response class and the surviving bytes. Worker, single-reactor, two-reactor and Seastar runs all passed locally. The [in-process tests](../tests/read_path.cpp) check exact deadlines at the signed limit, simulated clocks beyond it, recovery, TTL rounding and PTTL overflow.

### Checkpoint commands

INFO aggregates worker counters, including logical mutation bytes, written 4 KiB pages, checkpoint counts, commit generations and rejected jobs. DBSIZE is an approximate count across shards. Single-shard `TOWER.COMMIT` forces a commit. Single-shard `TOWER.CHECKPOINT` queues a bank copy or a traversal of the occupied ring and returns before completion.

For a **multi-shard ring** the optional `--allow-shard-checkpoints` switch enables `TOWER.CHECKPOINT routing-key`. The server routes the request like GET. The binary key can be up to 256 bytes and need not exist. Only the selected owner receives the request. Bare maintenance commands and routed commits remain disabled on multiple shards.

- Leave this off for ordinary traffic. Any connected client that passes the configured authentication can request repeated work. If authentication is off, every client can do so. Isolate the server for maintenance. A full pass can rewrite [every live record](quiet-pass.md).
- `+QUEUED` means the owner accepted the request. An active pass can absorb the request and an empty ring has nothing to copy. There is no cross-shard barrier. To cover the whole store, wait for automatic work to settle, stop mutations including expirations and supply one key per owner.
- Check the `allow_shard_checkpoints` field in INFO and take per-owner INFO samples using the `reactor_N_` prefix. With a quiet nonempty owner, record initial `ring_data_pages` and `ring_retired_pages`. Wait until retired pages advance by the original occupancy and `ring_cleanup_pending` clears. Repeat the sample to confirm stability. Fields can change during collection. Reopening resets the retirement counters.

### Runtime counters

INFO reports `hardware_crc32c`, total `cache_mib`, `cache_page_hits` and `cache_page_misses`. The counters refer to data pages, including reads for overwrite checks and maintenance. They exclude replay, metadata and pending records. A partial extent miss charges every page in that transfer as a miss. With the cache disabled, both cache counters remain zero. `pages_read` includes startup and counts pages fetched from the backend. CONFIG GET tower-cache-mib reports the per-shard setting.

With a reactor and a nonzero cache, INFO counts `cached_gets` served from resident extents, `unplanned_gets` that need no read plan (missing keys or records still in memory), and `cached_expiry_sources` copied from cache for expiration. Look for the `reactor_N_` prefix for each owner in a group. For the [resident read trial](resident-reads.md), each owner's GET count equals `async_gets` plus `cached_gets` plus `unplanned_gets`. A GET can also increment `ring_inline_gets` during cleaning. Adding it to those three counters would double count some reads.

With `--overlap-reads`, INFO reports `overlap_reads:1`. The counters accumulate over the server process lifetime.

| Field | Meaning |
|---|---|
| `gets_during_commit` | Independent GETs admitted while publication was pending. A GET may finish afterward. |
| `commit_queue_stops` | File worker groups blocked by an ineligible command, or reactor publications during which at least one new command was deferred. Each publication counts at most once. |
| `reactor_commands_deferred` | Total commands admitted to the reactor queue, including state queries. |
| `reactor_queue_depth` | Commands still waiting when INFO runs, excluding INFO itself and the active publication. |
| `reactor_queue_peak` | Largest observed number of commands waiting since startup. |
| group_sets | Maximum SETs allowed per publication. |
| shared_commits | Successful asynchronous publications containing multiple queued SETs. |
| joined_sets | Additional SETs joining a publication, excluding the first SET in each group. |
| largest_shared_commit | Largest completed group, or zero when no grouping has occurred. |
| `async_commits` | Successful asynchronous reactor publications, including writes whose clients disconnected. Excludes synchronous maintenance. |
| `async_writes` | Whether the experimental asynchronous data stage is enabled. |
| `async_data_writes` | Foreground data extents in asynchronous commits, including full extents written to the checkpoint bank. Excludes commit records and background work. |
| `async_data_pages` | Number of 4 KiB pages in those extents. Each extent has one to three pages. |
| `reactor_gets_completed_during_data` | Subset of GET replies prepared during a commit while the reactor was still waiting for a data extent to complete. |
| `reactor_gets_completed_during_commit` | GET replies prepared for a connected client before the reactor observed the final commit completion. Socket delivery can happen later. |

## Cluster mode (`--cluster-mode`)

`towerd` can run as a clustered node with an embedded Group 0 control plane ([src/cluster_coord.hpp](../src/cluster_coord.hpp)) and stock Redis Cluster client compatibility ([replication.md](replication.md#8-unified-group-0-control-plane-autonomous-failover-n-node-scaling--chaos-qualification-in-towerd-m19)).

### Cluster CLI flags

`--cluster-mode` requires `--reactor`, `--ring`, `--repl-node-id ID`, `--repl-listen IP:PORT`, and at least one of `--g0-voters` or `--g0-voter-id`.

| Flag | Default | Meaning |
|---|---|---|
| `--cluster-mode` | off | Enable embedded Group 0 coordination, autonomous failover, and Redis Cluster routing. Defaults `--repl-role` to `backup` and `--repl-lease-ms` to `--g0-lease-ms` unless explicitly set. |
| `--repl-node-id ID` | `0` (off) | Positive unique node ID (`1..N`). Nodes `4..N` without `--g0-voter-id` join as data-only nodes. |
| `--repl-listen IP:PORT` | — | Inter-node TCP / TLS 1.3 mTLS replication listener (`ReplTransport`). |
| `--repl-host IP` | `127.0.0.1` | Advertised host address registered in Group 0 (`G0.REGISTER`); also used as the client listener bind address in `--cluster-mode` when `--bind` is omitted. |
| `--bind IPv4` | `127.0.0.1` | Explicit IPv4 bind address for the plaintext client RESP listener. |
| `--g0-voters ID=IP:PORT,...` | — | Client-port endpoints of Group 0 voter nodes (required on data-only nodes and multi-node clusters). |
| `--g0-voter-id ID` | `0` | Assigns this node a Group 0 voter role (`0` = data-only node). |
| `--g0-raft-peers ID=IP:PORT,...` | — | 3-voter `libraft` peer addresses (`ID` in `1..3`) when built with `-DTOWER_RAFT=ON`. When omitted, the lowest-ID voter runs an embedded single-coordinator Group 0 using the same `Group0State` + `G0.*` protocol. |
| `--g0-dir PATH` | `/tmp/towerd-g0-<id>` | Persistent directory for `libraft` Group 0 state. |
| `--g0-partitions N` | `--shards` | Partition count initialized via `G0.INIT_PARTITIONS` (`1..64`, cannot exceed `--shards`). |
| `--g0-rf N` | `3` | Replication factor (`1..64`); auto-initializes partitions once `N` alive nodes register. |
| `--slot-scheme crc16\|hash65536` | `crc16` | Hash slot scheme (`crc16` / `crc16_16384` for standard 16,384 Redis Cluster CRC16 slots with `{hash_tag}`, or `hash65536`). |
| `--auto-failover` / `--no-auto-failover` | enabled | Enable or disable autonomous `G0.SWEEP_DEAD` + lease-fenced `G0.FAILOVER` on the Group 0 leader. |
| `--g0-heartbeat-ms MS` | `100` | Node heartbeat interval (`1..60000` ms). |
| `--g0-timeout-ms MS` | `600` | Heartbeat silence threshold before `G0.SWEEP_DEAD` marks a node dead (`1..300000` ms). |
| `--g0-lease-ms MS` | `500` | Primary `LeaderLease` duration (`50..30000` ms). |

### Redis Cluster commands & replica reads

In `--cluster-mode`, `towerd` serves standard Redis Cluster discovery and routing commands:

- **`CLUSTER SLOTS`:** Returns the RESP2 slot-range array mapping `[start_slot, end_slot, [primary_host, primary_port, primary_id], [replica_host, replica_port, replica_id], ...]`.
- **`CLUSTER NODES`:** Returns the standard newline-delimited `CLUSTER NODES` bulk string with deterministic 40-hex-character node IDs, `host:client_port@repl_port`, flags (`myself`, `master`/`slave`, `fail`), master ID (`-` for primaries), last heartbeat timestamp, `topology_epoch`, link state (`connected`/`disconnected`), and owned slot ranges.
- **`CLUSTER INFO`:** Returns `cluster_state:ok|fail`, `cluster_slots_assigned`, `cluster_slots_ok`, `cluster_slots_pfail`, `cluster_slots_fail`, `cluster_known_nodes`, `cluster_size`, `cluster_current_epoch`, and `cluster_my_epoch`.
- **`CLUSTER KEYSLOT <key>`:** Returns the integer hash slot of `<key>` under the active `--slot-scheme` (honoring `{hash_tag}` in `crc16` mode).
- **`CLUSTER MYID`:** Returns this node's 40-hex-character cluster ID.
- **`READONLY` / `READWRITE`:** Per-connection toggle (`+OK`). After `READONLY`, read-only keyed commands (`GET`, `MGET`, `GETMETA`, `EXISTS`, `TTL`, `PTTL`) directed at a node that holds a replica of the key's partition are served locally instead of redirecting; writes still redirect to the primary. `READWRITE` restores strict primary routing.
- **`COMMAND`, `COMMAND COUNT`, `COMMAND DOCS`:** Returns TowerDB's 26-command Redis command table (`name`, `arity`, `flags`, `first_key`, `last_key`, `step`) covering core KV, AdTech primitives (`INCRLIMIT`, `GETMETA`, `TOUCHTTL`, `CAS`), and cluster commands so stock `redis-py` `RedisCluster` clients resolve key positions automatically. `COMMAND COUNT` returns `:26`; `COMMAND DOCS` returns an empty RESP2 array (`*0`) or RESP3 map (`%0`).

### `-MOVED`, `-TRYAGAIN` & `-CROSSSLOT` routing

- Keyed commands compute `slot = slot_of(key, slot_scheme)` and look up `partition_of_slot(slot)` in the latest `Group0State` snapshot.
- Multi-key commands (`MGET`, `MSET`, `MSETNX`, `DEL`, `UNLINK`, `TOWER.MGETPTTL`) whose keys hash to different slots return `-CROSSSLOT Keys in request don't hash to the same slot` (use matching `{hash_tag}` braces to co-locate keys).
- When this node is not the partition's primary (and the request is not an eligible `READONLY` replica read):
  - If the partition's primary is alive in Group 0, `towerd` returns **`-MOVED <slot> <primary_host>:<primary_port>`**.
  - If topology is not yet initialized or the partition's primary is dead/failing over, `towerd` returns **`-TRYAGAIN Partition temporarily unavailable`**.

### `INFO` `# Cluster` fields

When `--cluster-mode` is active, `INFO` appends a `# Cluster` section:

| Field | Meaning |
|---|---|
| `cluster_enabled` | Always `1` when `--cluster-mode` is enabled. |
| `cluster_node_id` | This node's `--repl-node-id`. |
| `cluster_g0_voter` | This node's `--g0-voter-id` (`0` for data-only nodes). |
| `cluster_g0_leader` | `1` if this node is currently the Group 0 leader, `0` otherwise. |
| `cluster_g0_raft` | `1` when backed by multi-voter `libraft` (`--g0-raft-peers`), `0` in embedded single-coordinator mode. |
| `cluster_auto_failover` | `1` if autonomous failover is enabled, `0` if disabled (`--no-auto-failover`). |
| `cluster_topology_epoch` | Current monotonic Group 0 `topology_epoch`. |
| `cluster_known_nodes` | Number of nodes registered in `Group0State`. |
| `cluster_partitions` | Number of initialized partitions in `Group0State`. |
| `cluster_slot_scheme` | Active slot scheme (`crc16_16384` or `hash65536`). |

### Operational tooling (`towerctl`, TLS hot-reload, online backup/restore, Prometheus `/metrics`, `deploy/` kit, CI & fuzzing)

- **Cluster admin CLI (`towerctl cluster`, [src/cluster_admin.hpp](../src/cluster_admin.hpp), [tools/ctl.cpp](../tools/ctl.cpp)):** Manages live `towerd --cluster-mode` topologies over plain TCP or TLS 1.3 mTLS (`--tls CA CERT KEY`) + `AUTH` (`--password PASS` or `TOWER_PASSWORD`):
  ```sh
  ./build/towerctl cluster status [--tls CA CERT KEY] [--password PASS] HOST PORT
  ./build/towerctl cluster add-replica HOST PORT PID NODE_ID
  ./build/towerctl cluster remove-replica HOST PORT PID NODE_ID
  ./build/towerctl cluster rebalance HOST PORT PID NEW_PRIMARY [OWNER_CORE] [FORCE]
  ./build/towerctl cluster failover HOST PORT PID NEW_PRIMARY [NOW_MS|FORCE]
  ./build/towerctl cluster drain HOST PORT NODE_ID
  ```
  `drain` discovers every partition where `NODE_ID` is primary via `G0.TOPOLOGY` and hands each off via `G0.REBALANCE` to its lowest-ID alive ISR backup (aborting if any partition has no eligible alive ISR backup).
- **Zero-downtime TLS certificate hot-reload (`SIGHUP` & `TOWER.TLS.RELOAD`):** When running with `--mtls-bind`, sending `SIGHUP` (`systemctl reload towerd`) or issuing `TOWER.TLS.RELOAD` (requires `admin` permission when ACLs are configured) builds a fresh OpenSSL `SSL_CTX` from `TOWER_SERVER_PEM` and `TOWER_CLIENT_CA` and swaps it atomically for subsequent handshakes without dropping established connections (verified in [tests/security_backup.py](../tests/security_backup.py)).
- **Online backup & restore (`TOWER.BACKUP.EXPORT` / `TOWER.BACKUP.IMPORT`, `towerctl backup` / `restore`):** Requires `--reactor` mode (and `admin` permission when ACLs are active). `TOWER.BACKUP.EXPORT` streams live, non-expired records from every shard as checksummed `TWRLIVE1` frames; `TOWER.BACKUP.IMPORT <frame>` validates and restores a frame into the target shards. `towerctl` wraps both commands into an fsync'd `TWRBAK01` archive file over TCP or TLS 1.3 mTLS with optional `--user` / `--password`:
  ```sh
  ./build/towerctl backup [--tls CA CERT KEY] [--user USER] [--password PASS] HOST PORT OUT_FILE
  ./build/towerctl restore [--tls CA CERT KEY] [--user USER] [--password PASS] HOST PORT IN_FILE
  ```
  Verified in [tests/security_backup.py](../tests/security_backup.py) (`security_backup`) and across live GCE hosts (`9 ms`).
- **Prometheus exporter ([tools/metrics_exporter.py](../tools/metrics_exporter.py)):** Zero-dependency Python 3 stdlib exporter scraping `INFO` and `CLUSTER INFO` over TCP or TLS 1.3 mTLS:
  ```sh
  python3 -B tools/metrics_exporter.py --targets 10.128.0.31:6380,10.128.0.32:6380 --listen 127.0.0.1:9121
  # One-shot exposition to stdout:
  python3 -B tools/metrics_exporter.py --targets 127.0.0.1:6380 --once
  ```
  Serves `/metrics` and `/healthz`, exporting `towerdb_up`, `towerdb_repl_epoch`, `towerdb_repl_lsn`, `towerdb_repl_connected_peers`, `towerdb_storage_pages_read_total`, `towerdb_storage_pages_written_total`, `towerdb_cache_hits_total`, `towerdb_cache_misses_total`, `towerdb_keys_total`, and cluster gauges (`towerdb_cluster_state`, `towerdb_cluster_epoch`, `towerdb_cluster_known_nodes`, `towerdb_cluster_slots_assigned`, `towerdb_cluster_slots_ok`). Supports `--password`, `--timeout`, `--tls-ca`, `--tls-cert`, and `--tls-key`. Covered with `towerctl cluster` in [tests/ops_ctl.py](../tests/ops_ctl.py) (`ops_ctl`).
- **Production deployment, packaging & monitoring kit ([Dockerfile](../Dockerfile), [deploy/](../deploy/README.md)):** Multi-stage `Dockerfile` building `towerd` + `towerctl` (`-DTOWER_RAFT=ON -DTOWER_LEGACY_PROTOTYPES=OFF`) alongside turnkey manifests: [deploy/docker-compose.cluster.yml](../deploy/docker-compose.cluster.yml) (3 Group 0 voters + 1 data-only node + `metrics_exporter.py` + Prometheus + Grafana), [deploy/grafana-dashboard.json](../deploy/grafana-dashboard.json), [deploy/prometheus.yml](../deploy/prometheus.yml), [deploy/towerd.service](../deploy/towerd.service) (`systemd` unit with `SIGHUP` TLS reload and `SIGTERM` graceful handoff), and [deploy/k8s-statefulset.yaml](../deploy/k8s-statefulset.yaml) (3-replica Kubernetes `StatefulSet` with sidecar Prometheus exporter). Validated in [tests/deploy_validate.py](../tests/deploy_validate.py) (`deploy_validate`).
- **Build gating (`TOWER_LEGACY_PROTOTYPES`):** Defaults to `OFF` as of M21 so `-DTOWER_RAFT=ON` builds compile only unified `towerd` + `towerctl`. Pass `-DTOWER_LEGACY_PROTOTYPES=ON` to also build the standalone `tower_cluster` and `tower_pb` prototype binaries.
- **CI & fuzzing:** [.github/workflows/ci.yml](../.github/workflows/ci.yml) runs Ubuntu 24.04 (`-DTOWER_RAFT=ON`, Release + ASan+UBSan, plus `tests/fill_results.py --check`) and macOS 14 (Release). [tests/fuzz/](../tests/fuzz/README.md) provides `libFuzzer` targets (`fuzz_resp.cpp`, `fuzz_wire.cpp`, `fuzz_watermark.cpp`) and the deterministic `fuzz_smoke` CTest target (3,000+ inputs in < 2 s).

## Testing

The [continuous pipeline test](window-pipeline.md) lets the client send up to 16 commands on each connection before earlier replies arrive. This setting belongs to the load generator. The server still executes one command per connection at a time, including writes dispatched to different owners.

[Network tests](../tests/network.py) cover fragmented and pipelined binary frames, abrupt process loss, auth, conditional writes, expiry, integer overflow and contended increments. [Redis differential tests](../tests/redis_compat.py) compare 1,200 commands using redis-py and Redis 7 in disposable processes. Run the Linux suite inside Docker:

```sh
docker build --target linux -t towerdb-linux - < ci/Dockerfile
docker run --rm -v "$PWD:/src:ro" towerdb-linux bash /src/ci/linux.sh
docker run --rm -v "$PWD:/src:ro" towerdb-linux bash /src/ci/compare.sh
```

Use a dedicated empty test server for the load generators. The native tool takes port, client count, total requests/sec and seconds. Optional final arguments select key count (default 1,000) and value length (default 128, range 0–8,192 bytes). It overwrites the numbered keys starting at `bench:0`. Values include the low bytes of the key number so a wrong-key reply can be detected when those bytes differ. Requests are generated on demand. Set the server capacity high enough for the preload and shard imbalance. Both examples use a seeded 85/15 mix and one request in flight per client.

```sh
./build/latency 6380 4 5000 10
./build/latency 6380 4 1000 12 4096 8192
```

Use [versioned churn](cycle.md) on an empty loopback server with `./build/latency --churn-ms 100 --windows-local --poll-workers 2 6380 20 16000 12 6600`. The 20 sockets rotate reads and writes. For a [network client](network.md#authenticated-latency-client), use `--windows` or [`--windows-gaps`](wire.md#how-often-the-client-checked-for-replies) and put `--tls HOST CA CERT KEY` after the worker count. The key count and rate must be multiples of 20. The client tracks at most 4,194,304 keys and 4,194,304 requests. Set the TTL argument to zero for a control without expiry. Values from 1 through 60,000 apply PX to one in sixteen write groups. As with other capacity runs, exit status 3 means at least one capacity refusal. For isolated loopback [backlog analysis](backlog.md), put `--trace-capacity` before `--churn-ms` on the client and enable `--trace-owners --trace-capacity --trace-progress` on the server. An `OVERWRITE` record contains the socket lane, sequence number and monotonic submission and completion timestamps in nanoseconds.

To test [bounded pipelining](pipeline.md) on the same twenty connections, add `--pipeline-depth N` after `--windows` and before `--poll-workers` in the mixed-size `--churn-ms` workload. Use 1 through 16. The client sends only commands already due and verifies replies in connection order. The ordinary client still waits for each reply. The depth-one option exercises the pipeline implementation with the same limit. Neither the protocol nor server settings change. Use `--trace-arrivals` for a client-local record of each request. Analysis that assumes the previous reply always precedes the next send cannot be applied to overlapping requests.

To count earlier unfinished commands at each GET's scheduled arrival, add [`--arrival-depth`](pipeline.md#counting-commands-ahead-at-arrival) after `--windows` and before `--pipeline-depth` or `--poll-workers`. This works on the same bounded twenty-connection churn workload in serial and pipelined modes. It needs no per-request trace. The client computes `GET_AHEAD` after the run. Counts include earlier commands still waiting for dispatch. `free` counts GETs with no earlier unverified command on the socket. The four `free_*` fields classify which intervals reached 250 µs for those GETs. The streaming client does not retain enough history to support this option.

To [test a suspected period in late reads](guest-period.md#check-another-client-log), add `--trace-arrivals` before `--churn-ms` and capture the complete client output with `--windows` or `--windows-gaps` and polling workers. This client-only option works with a normal local or TLS server. It uses the existing bounded history of up to 4,194,304 requests over at most 3,600 seconds. After verification it writes one `CLIENT` record per scheduled slot with connection number, sequence, operation and the scheduled, dispatch and completion times in nanoseconds relative to start. With `--windows-gaps` the last two fields give the end and length of the longest gap between client checks. It omits absolute clock origins. Use `--trace-requests` only with a server set up to accept `TOWER.TRACE`. The command `python3 -B tools/arrival_period.py client.log --period-us 64000/3 --window-us 2000` learns the phase on the first two seconds and evaluates the remaining requests. Use a candidate period chosen independently of those remaining requests. The tool rejects incomplete schedules and refused writes.

For a [local timing comparison](async-mget.md#matched-admission-and-stall-timing), add `--trace-client` before `--churn-ms` with `--windows`. This emits the schedule origin and the scheduled, send and verification times of each request after the run. It requires loopback and allows up to 262,144 operations. The server needs no trace options. With `--announce-start` after `--poll-workers N`, a companion client on the same clock can use the earlier `SCHEDULE_NS` line to start on that schedule.

For a large [mixed-size trial](file-cycle.md), put `--preload-msetnx OWNERS` immediately after `--churn-ms N`. Use the actual number of owners, from 1 through 64. Eight connections group up to seven keys per owner during the untimed load. This mode requires an empty, durable TowerDB server. Each group is conditional. A failed group stops the trial and earlier groups can remain on disk. Use a fresh, dedicated namespace for each attempt. The timed client still sends individual GET and SET commands.

Use `--prepare-msetnx OWNERS` instead of `--preload-msetnx OWNERS` to finish after the initial conditional inserts. On a private copy of that database, `--verify-mget OWNERS` checks every key, its initial version-zero value and its lack of expiry before running the timed writes. Both modes use the same arguments as `--preload-msetnx`. The verification stage is read-only. The timed phase overwrites keys. Keep other writers off the test database. See the [matched cleaning procedure](cleaning.md).

For long runs with maximum-size keys and values use [the streaming client](versioned-stream.md) on an empty instance. Each socket owns its keys and has one request outstanding at a time. The client rejects overflow of its sample queue and saves the final acknowledged version of every key for recovery verification.

Use [mixed records](independent.md) on an empty test server with `./build/latency --mixed-records --windows --poll-workers 2 6380 20 16000 12 1716`. The four final numeric arguments after the port are the client count (20), requests/s (a multiple of 20), seconds and key count (at least 19). This mode requires `--windows` or `--windows-local`. The first 16 keys get versioned overwrites from three dedicated clients. Seventeen others read unchanged 1, 4 and 8 KiB values. The client prints each width separately, the final accepted version per writer key and the zero-based slots of refused writes. It exits 3 on capacity refusals. A mismatch or any unexpected error fails the run.

Scheduled latency starts at the intended arrival, including waiting behind earlier calls. Dispatch lag measures time until send. RTT measures send through receipt. Percentiles cannot be subtracted to decompose a request. Timing includes client overhead. The test stops on reply mismatch or timeout. Python tools/load.py offers a configurable payload and reports errors. Do not compare these short closed-connection tests to production SLOs without controlled hardware and sustained load.

CONFIG GET accepts an exact name or * for port, databases, maxclients, tower-durability, tower-config, tower-namespaces, tower-recovery-id, tower-flush-ms, tower-cache-mib and tower-shards. No password is returned. A missing file in an otherwise present shard set prevents startup. A new file receives a commit page, while an existing file with two blank commit pages is rejected. A completely new prefix still creates an empty database.
