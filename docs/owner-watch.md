# Timing the four storage owners

**The four-controller repeat reached 267.8 µs scheduled GET p99.** This still misses the 250 µs target. GET p99.9 reached 135.79 ms. The [first run](native-tls.md#larger-working-set) reached 632.8 µs at p99 without server instrumentation. The two runs cannot establish a speedup. They differ in timing overhead and host activity.

All 4.8 million requests succeeded. One finished 18.970 µs after the schedule ended. Reopen took 6.918 seconds. All 282,981 surviving values and 17,019 expected expirations matched, with the same version digest as the first run. The four targets recorded 15,965,966,336 bytes written, including preload, data, maintenance and commit pages.

### What the pauses tell us

- **Timing repeats across the VM.** In each of five minutes, the longest pause shared by both client workers and the observer began during second 13 on the wall clock. Ten one-second windows intersecting this previously identified interval contained 25,626 of 42,429 late GETs. All samples count toward p99.
- **A shared pause accounts for only part of the backlog.** Fourteen intervals overlapped on all seven measured threads. The slow exchanges in that group had 518 late GETs queued behind them. Another 14,138 late GETs followed slow exchanges without a 5 ms overlap with any single owner phase or the joint client gap. Shorter repeated delays can still build large queues.
- **Slow NVMe commands have more than one pattern.** Among 303 commands lasting at least 5 ms, 117 had at least one 5 ms gap between completion checks. For seven intervals all four owners simultaneously had a slow command outstanding with every check gap below 5 ms. The target runs on a separate guest CPU that this experiment does not observe.

The [follow-up](target-watch.md) measures the target poller alongside the owners and client workers. Keep the uninstrumented comparison and test a separate host before changing scheduling or the TLS implementation. The 5 ms threshold is twenty times the GET budget, so this trace cannot diagnose every miss.

## Recording writes on controller sets

For [layout comparisons](set-layout.md) on Linux, a durable native server using `--nvme-set --ring` accepts a larger sealed `--owner-watch-fd`. The [recorder](../ci/owner_watch.py) places all regular owner buffers first, followed by every timeline and then one publication log per owner. Each log holds two 64-bit counters for completed and dropped entries followed by 524,288 slots of 48 bytes each. The command recorder adds just over 24 MiB per owner. The normal server allocates none of this by default.

Each completed row contains the kind (B for a data extent, F for a flush, D for a commit descriptor), submission and completion times, completion check count, end of the longest polling gap and its length. Times use the same local monotonic nanosecond clock. Read the file only after the server exits. The [checker](../ci/set_commands.py) rejects overflow, impossible intervals, bad barrier ordering and disagreement with the timeline at rest. The last in-flight operation can be absent after a kill. These times include work in the initiator, transport, target and polling loop. They cannot isolate the time inside a drive.

## Trial

This repeats the [300,000-record run](native-tls.md#larger-working-set) with a diagnostic on each of four native owners. The same Linux ARM64 VM hosts two containers, one for the client and one for the database and four RAM-backed SPDK NVMe/TCP targets. Guest CPUs 2, 4, 6 and 8 serve requests, CPU 1 serves storage, CPUs 10 and 11 run the client and CPU 7 samples the clock independently. The 20 established connections use direct mutual TLS and Redis AUTH. Each second schedules 13,600 GETs and 2,400 durable SETs. Some updates expire after 100 ms. The timer includes delays behind prior commands. Preload and handshakes precede the timed schedule.

The [exact deadline count](deadlines.md#exact-deadline-test) gives 42 missed seconds. The table uses the histogram upper bound, which includes one borderline second with exactly 99% of reads on time.

[The recorded data](results/docker-cycle-ownerwatch.jsonl) includes every slow second. The first tables follow the [client observer definitions](pulse.md#reading-the-timing-tables). The [recovery check](../ci/cycle_trial.py) kills the server after the client drains, leaves the targets powered, reopens and compares every key with an independent replay of acknowledged versions and expirations.

| Worker | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Late GETs | Peak backlog | Peak queue | Client peak KiB, first → last | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 267.8 | 135.79 | 585.7 | 43 | 42,429 | 1,683 | 83 | 77,648 → 77,664 | 0 |

| Path | Server CPU | Proxy CPU | Client CPU | GET p50 µs | GET RTT p99 µs | Worst second p99 ms | Drain µs | Verified after restart |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 3.84 | 0.00 | 2.73 | 44.0 | 171.8 | 200.540 | 19.0 | 300,000 |

| Path | Clock gaps | Worker gaps | Shared gaps | Total shared ms | Slow exchanges | Late followers | Follower wait (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native | 18 | 33 / 25 | 17 | 185.94 | 230 / 181 / 749 | 553 / 1,895 / 17,439 | 33.65 / 142.53 / 1,380.20 |

| Path | Minute | Shared gap start (s) | Clock second | Shared gap (ms) | Sockets | Worst second | GET p99 then (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native | 1 | 6.937 | 13.372 | 22.50 | 20 | 7 | 109.838 |
| Native | 2 | 67.012 | 13.448 | 7.08 | 20 | 68 | 117.965 |
| Native | 3 | 126.993 | 13.428 | 16.45 | 20 | 127 | 200.540 |
| Native | 4 | 186.941 | 13.376 | 11.54 | 20 | 187 | 45.154 |
| Native | 5 | 247.086 | 13.522 | 15.22 | 20 | 248 | 187.695 |

| Path | Starts in second 13 | Most starts in another second | Late followers | Follower wait (s) | Overlapping windows | Late GETs elsewhere | Share of all GETs | Slow RTT floor elsewhere |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 1,053 | 74 | 18,780 | 1,546.75 | 10 | 16,803 | 0.41% | 988 |

| Owner | Advance | Inbox | Poll | Service | Low CPU | Slow R / W / F | With long check gap | Longest check gap (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 8 | 1 | 16 | 4 | 10 | 56 / 9 / 6 | 37 | 32.724 |
| 1 | 4 | 4 | 16 | 3 | 8 | 53 / 10 / 4 | 22 | 21.333 |
| 2 | 10 | 1 | 14 | 4 | 9 | 62 / 14 / 6 | 30 | 28.899 |
| 3 | 6 | 3 | 13 | 3 | 8 | 71 / 10 / 2 | 28 | 12.787 |

| Common interval | Count | Total ms | Longest ms |
|---|---:|---:|---:|
| Four owners | 17 | 151.796 | 17.693 |
| Both workers and observer | 17 | 185.944 | 22.501 |
| All seven | 14 | 116.481 | 15.822 |

| First overlap | Slow exchanges | Late GETs behind them | Wait (s) | Exchanges with a check gap |
|---|---:|---:|---:|---:|
| All seven | 210 | 518 | 31.333 | 190 |
| All owners | 27 | 1,628 | 128.115 | 20 |
| Any owner | 291 | 3,603 | 219.384 | 116 |
| Client only | 0 | 0 | 0.000 | 0 |
| No match | 632 | 14,138 | 1,177.547 | 7 |

| Slow commands in flight | Owners | Intervals | Total ms | Slow exchanges after send | Late GETs behind them |
|---|---|---:|---:|---:|---:|
| All | Any | 39 | 515.934 | 618 | 7,633 |
| All | All four | 16 | 166.831 | 269 | 3,419 |
| Check gaps below 5 ms | Any | 31 | 275.469 | 481 | 5,870 |
| Check gaps below 5 ms | All four | 7 | 45.892 | 114 | 1,418 |

## Reading the owner data

One phase is the elapsed time between successive points in a native owner's loop. The counters include only intervals of at least 5 ms intersecting the schedule or drain. Advance includes storage and background progress. Inbox includes receiving forwarded work and preparing the socket set. Poll includes intentional waits. Service covers the rest of the turn, including socket work. A long phase measures time between marks. It does not show which instruction took the time.

Low CPU counts phases whose upper bound on guest thread CPU is at most 10% of elapsed time. The owner refreshes a CPU sample when at least 250 µs has elapsed at a mark. A slow phase uses the last sample from before its start and an additional one after its end. This can include earlier work and can miss low-CPU intervals. Guest CPU time cannot establish physical core residency.

Slow R, W and F count reads, writes and flushes lasting at least 5 ms from issue to completion callback. The longest interval between completion checks includes submission to first poll and last poll to callback. A long gap can also occur inside a poll. A long command with frequent checks could reflect the target, transport or guest scheduling.

For common intervals, the four owners must each stay within one phase for at least 5 ms at the same time. All seven adds both polling workers and the independent observer. Clip intersections to the 300-second schedule. A slow exchange starts when a request is due and the prior reply has completed, and ends at the verified reply. Assign each exchange to the first group with at least 5 continuous milliseconds in common. Any owner includes partial overlaps and can involve a different owner from the request. Client only requires both workers and the observer. No match can include an individual client worker delay. The last column also checks for overlap with the union of long completion-check gaps on any one owner, merging overlapping commands once. Late followers and their waiting time belong to that exchange's connection. These associations alone cannot establish cause.

The last table uses only the portion of a slow exchange **after send** and the time when at least one slow command was outstanding. It merges overlapping commands before counting exchanges, so a single reply counts at most once per row. All four means simultaneous coverage on each owner. The second pair includes only slow commands whose longest check gap was below 5 ms. These rows overlap and must not be added together. The server trace does not link a particular command to a particular socket.

## Calibration and limits

The [calibration](../tests/owner_delay.py) added 100 ms of target read delay. The first read saw 235,107 checks with a longest gap of 20.542 µs. Stopping only the server for 150 ms during the second read produced a 160.171 ms gap. The fixture read both records after killing the server. The [file-backed test](../tests/watch_client.py) independently stops the client and server and checks rejection of malformed descriptors.

The optional [recorder](../src/owner_watch.hpp) reserves 4 MiB per owner in a sealed anonymous Linux file descriptor. The parent reads only after the child has exited. The reader rejects lost events or incomplete schedule coverage. It compares a digest of the Linux boot ID and time offsets and brackets a live client clock reading between two server samples before the timed workload. A first attempt required matching time namespace inodes. Concurrent Docker containers had distinct namespace inodes on the same kernel with identical zero offsets. That attempt stopped at clock validation after the load, before saving a result or checking recovery, and is excluded. Absolute timestamps and the digest stay out of the saved record. Do not join these clocks across hosts. A separate-host test needs local intervals and a shared request identifier. The extra clock reads and per-command checks can change timing.

### Larger event recordings

For long runs with individual cleanup and expiry intervals, configure a dedicated benchmark build with `-DTOWER_LARGE_OWNER_WATCH=ON` and set `TOWER_LARGE_OWNER_WATCH=1` for the Python benchmark process. This raises the event section from 4 to 64 MiB per traced owner. The 64-byte header and 48-byte rows allow 87,380 or 1,398,100 events respectively. Use matching settings for the reader and server. An incorrectly sized descriptor fails at startup. Untraced service allocates neither event buffer.

The [stage recorder](../ci/live_stalls.py) preserves the per-owner event counts and byte limit after the server exits. The reader rejects a nonzero lost count and includes the owner, count, losses and buffer size in its error. The [latency analysis](../ci/live_tail.py) reconstructs exact nearest ranks from individual exchanges, checks the histogram edges against the client and counts each SET group once when measuring publication stages.

To preserve individual deadline misses, run `python3 -B ci/live_tail.py --misses DIRECTORY` on each [stage recording](live-stages.md#reproduce). This optional output grows with the number of late GETs. Every row starts with the zero-based arrival slot. The remaining fields are durations in nanoseconds, in order.

- Time behind the previous reply and remaining time before dispatch
- Owner queue, observed read and other time from admission to readiness
- Dispatch to admission, release to the socket path, return to the socket owner, sending and client completion

The last five fields together account for all round-trip time outside admission through readiness. The release interval starts at readiness. Return starts when the storage owner releases the response. Sending includes waiting for socket service and ends at the earlier of observed send completion and client verification. The [checker](../ci/live_misses.py) validates the slot order and operation type, reconciles the component deadline counts with the full population, and matches each second's late count and maximum against the original client stream whenever it has a miss. It counts the longest interval once per miss and reports ties separately. These durations include scheduling and can overlap other requests.

The [three-run pilot](results/reclaim-reads/gce-controls/pilot) checked all 16,000 keys after each restart. An [initial million-key comparison](results/reclaim-reads/gce-controls/interrupted) stopped after one verified control. Its second minute completed all 180,000 exchanges but the 4 MiB reader rejected the owner header before the restart step. The original error combined malformed headers and lost events. The failed observation did not preserve the header, so its exact loss count is unknown. Retain the second client stream only as evidence of the interruption. The [six subsequent trials](million-controls.md) used the larger recorder and fresh images.

## Counting commands at the GET deadline

See the [measured command counts](cleaning.md#timing-storage-commands) for the pilot and million-key run. The optional version 2 [recorder](../ci/owner_watch.py) keeps the original event stream and adds 64 KiB of counters per owner. The benchmark opens a larger sealed memory file with `recorder(owners, timing=True)`. The [server](../src/owner_watch.hpp) accepts either exact mapping size, initializes each owner's section separately and does no logging to disk during measurement. Normal service uses neither mapping.

Each owner keeps 512 seconds of history. An event belongs to the monotonic second in which it finishes. The report includes only complete clock seconds inside the scheduled arrivals, excluding the partial seconds at both boundaries. Thus a 60-second run starting between boundaries contributes 59 full seconds. A command starting before the interval can finish inside it, and one still queued at the end can finish later. GET p99 and late counts still describe **all** scheduled GETs, including drain time.

- For each storage read, write and flush, count all completions, completions at or above 250 µs, those with a gap of at least 250 µs between checks, and completions at or above 5 ms. Gaps include submission to first check and final check to completion. The last two groups can overlap.
- Count reactor phases taking at least 250 µs in four categories. A covers reactor work, I covers the inbox and poll preparation, P includes intentional time waiting for sockets, and S covers service after poll through the start of the next turn. A phase and a storage command can overlap.
- The [reader](../ci/owner_watch.py) checks each complete second against the independent list of events at or above 5 ms. It rejects overflow, overwritten history, inconsistent gap counts and missing slow events. The [synthetic test](../tests/owner_timing.py) covers boundary timestamps and wraparound. The [Linux test](../tests/watch_client.py) pauses a running two-owner server, kills it and checks both recordings.

The [Linux stop test](../tests/watch_client.py) schedules the client and server stops from the announced monotonic start. Window reports can lag the workload under sanitizers. The test checks the announced time against the recorded origin. A [Linux run](https://github.com/nphase/towerdb/actions/runs/51502368669) missed the old 100 ms client assertion during a 150 ms server stop. That check assumed a request would arrive within 50 ms.

A loopback relay now waits for the next request while the server can still reply on all 20 connections. After Linux confirms the server has stopped, the relay forwards those bytes. Both a client exchange and an owner phase must span the entire subsequent 150 ms hold. Only the calibration uses the relay. Stopping first and waiting for new traffic failed under a CPU quota because new requests may depend on earlier replies. Waiting for the request first passed three trials limited to 120 ms of CPU time per 200 ms period across the whole container, once with two allowed CPUs and twice with four.

In its two-owner case, the test sends a GET to each shard before timing, after resuming the process and after the last complete second, before killing the server. A PING reply proves progress only for the owner of the control socket. The snapshot still requires both owners to cover the full interval and show the injected stall.

One request can issue several storage commands. Expiry and reclamation can issue commands without a foreground request. A short gap shows the owner checked for progress frequently enough to avoid a single 250 µs break. The target, transport, queueing and several shorter scheduling gaps can still contribute to a slow completion. This diagnostic cannot attribute a specific late GET to one operation.

Add `--owner-timing` to the [restored-image driver](cleaning.md#reproduce) for a separate diagnostic trial. Keep those rows in a separate JSONL file and run `python3 -B ci/command_timing.py FILE`. For the individual records, `owner_timing` contains one array per owner. Each second has the four counts above for R, W and F, followed by the four phase counts and the number of phases lasting at least 5 ms.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with twelve allowed CPUs, room for the 5 GiB target pool and an empty output directory. The private network uses temporary credentials and publishes no ports.

```sh
set -eu
out=$(mktemp -d)
bash ci/cycle_wire.sh "$out" cycle-ownerwatch
python3 -B tools/stream_check.py "$out"/cycle-multidrive-*/client
python3 -B ci/wire_report.py --ownerwatch
```

The last command rebuilds the tables from the committed record. Add `--results "$out/cycle-ownerwatch.jsonl"` to report a new run instead.
