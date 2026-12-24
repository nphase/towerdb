# Finding the first late GET in a long run

A 150-second trial at 16,000 requests/s has 2.4 million requests. The [whole-run timing buffer](live-stalls.md) fits 262,144. A test that stops there never reaches [the burst in second 67](live-payloads.md#the-burst-in-second-67). The [scheduled client](../tools/latency.cpp) can now keep the original workload and record only the selected seconds. This is an opt-in diagnostic. The default scheduling, write barriers, value checks and storage format stay the same.

For storage and reply timing on each selected slot, see [matching client latency to server work](live-pair.md). The paired mode also supports a separate client host.

## Run a comparison

Start from the [isolated SPDK fixture](idle-drain.md#reproduce) with the test PKI and a new output directory. This example uses the last 16,000 IDs below 100 billion. It keeps the arrival rate and phase lengths from the million-key trials, so the smaller log turns over more often. The client uses mutual TLS and 20 connections.

```sh
python3 -B /src/ci/live_churn_trial.py /out/burst --count 16000 \
  --seconds 150 --read-seconds 30 --rate 16000 --reopen-pct 95 \
  --compare-cleaning FGGFGFFG --settle-cleaning \
  --capture-window 66 68 --capture-even-pairs
python3 -B /src/ci/read_interval_report.py /out/burst FGGFGFFG
python3 -B /src/tools/stream_check.py /out/burst/3-G/stream.txt --timing
```

The [trial runner](../ci/live_churn_trial.py) restores one sealed image set before each arm. F uses inline payload generation. G uses [prepared values](live-payloads.md). Both use the same two pinned pollers and one reporting CPU. The producer shares the reporting CPU in G. Trials 1, 2, 5 and 6 are controls in FGGF order. Trials 3, 4, 7 and 8 use capture in GFFG order. This balances which policy goes first within a pair. Captured pairs always follow a control pair. Guest or host activity can move between pairs.

Without `--capture-even-pairs`, every arm records the requested window. For a single [live workload](../tools/live_churn.py), use `run` with `--read-seconds` and the same `--capture-window FIRST LAST` option. Use a fresh log path. The two bounds are inclusive and one-based. Selection follows scheduled arrival time, even for requests issued late or completed after the window. Mixed and read-only seconds are both supported.

The recorder allocates 128 bytes per scheduled request in that range, up to 262,144 requests or 32 MiB. Seconds 66–68 at 16,000/s cost 6,144,000 bytes. The client exclusively creates `LOG.capture` before traffic. It writes the rows and a SHA-256 receipt only after joining the workers. Capturing adds timestamps and memory traffic. Keep controls without the recorder. An interrupted run has no complete capture and must use the [interrupted recovery procedure](live-interruption.md).

## Read the evidence

The [replay checker](../tools/live_capture.py) derives the operation from the paused 85/15 schedule. It verifies the exact slot order, prior completions on the same lane, payload counters, clock ordering, and nonoverlapping poller intervals. It reproduces each captured second's GET and SET counts, late count, maximum GET, GET p99 and p99.9, dispatch and round-trip p99, SET p99, prior wait time and remaining dispatch time. The maxima and percentile checks use the same histogram rounding as the client. A GET at exactly 250,000 ns is late. The [paired report](../ci/read_interval_report.py) also checks the wait count against the full-run bounds.

For each GET, let `ready = max(scheduled, previous_finish)`. The measured latency splits into three nonoverlapping parts.

| Time | Measurement |
|---|---|
| Waiting for the previous reply | `ready - scheduled` |
| Remaining dispatch delay | `sent - ready` |
| Round trip including client processing | `finish - sent` |

Subtracting prior wait holds all the other observed times fixed. It cannot predict the effect of a new connection policy on server queues. The report names the first late GET in scheduled order and the slowest one per selected second. `root_slot` follows prior replies on the same lane until it finds a request that could start without waiting. A null root means the chain began before the recording. Slot zero is the first scheduled command. A root can be a SET.

A worker gap measures elapsed time between observed lane visits or captured completions on one poller. The client retains the longest interval since the previous captured completion, across all lanes that poller serves. Replay orders these intervals by worker, including intervals attached to a different socket or second. It counts a GET only if one recorded gap overlaps at least 250 µs of the time from `ready` to `finish`. This lower bound excludes waits inherited from earlier replies. A gap can include TLS, other client work or time off CPU. It cannot identify which one ran. G records when the payload bytes were generated. Generation can finish before the producer publishes the queue entry, so a value ready early cannot rule out a delayed handoff.

The optional [worker CPU recording](client-cpu.md#collecting-cpu-evidence) retains an upper bound on thread CPU time during long gaps. Use `--capture-cpu` with a selected window.

## File format

[Format 1](../tools/live_capture.hpp) stores 16 signed little-endian 64-bit integers per row. Times use nanoseconds relative to the client's schedule origin. Payload construction may start before time zero. Fields are in this order.

| Fields | Meaning |
|---|---|
| slot, get, previous | Zero-based slot, GET flag and preceding completion for this lane, zero for its first request |
| generated, prepared, empty | Producer generation end or zero inline, command preparation end, queue observation (0 ready, 1 empty before due, 2 empty at or after due) |
| sent, written, finish, calls | First attempt, first observation that all request bytes were accepted locally, verified reply end and count of nonblocking attempts |
| away start and end | Longest interval from one attempt's end to the next attempt on that lane |
| inside start and end | Longest interval from the start of an attempt through its return, including first-attempt setup |
| worker start and end | Longest observed poller interval assigned to this completion |

Format 2 appends one signed little-endian 64-bit worker CPU bound per command in slot order. Format 3 (`--capture-attempts`, header `capture_cpu=2`) includes that array, then appends 22 more signed little-endian 64-bit fields per command. Choose either `--capture-attempts` or `--capture-cpu`. The former adds CPU clock reads around every recorded socket transfer. Use it for diagnosis and keep controls without recording.

- Four groups in order describe a write moving bytes, a read moving bytes, a write returning without progress and a read returning without progress. Each contains the call count, total wall ns, lower bound on charged CPU ns and lower bound on off-CPU ns.
- The next five fields describe the longest transfer attempt. They give the start and end relative to the schedule origin, both lower bounds and the zero-based group index. This narrower interval excludes first-attempt setup and both CPU clock reads. The original inside interval retains its existing meaning.
- The final field counts clock conflicts for the command. The [attempt report](attempt-cpu.md#how-to-read-the-clocks) describes the bounds and their limitations. Format 3 uses 312 bytes per command including the original row and worker bound. The 262,144-command limit therefore requires at most 78 MiB for all three arrays.

The file contains no payloads, keys or credentials. The stream binds the uncompressed bytes with four little-endian words of the digest. Keep either the original file or a gzip copy named `LOG.capture.gz`. Missing, duplicate, truncated or inconsistent evidence fails verification. This fingerprint detects mismatched artifacts. It does not authenticate their author. Timing stays outside the mutation digest so traced and untraced trials can share an identical version history.

[Replay tests](../tests/capture_replay.py) cover waits across the left boundary, the exact cutoff, simultaneous workers, histogram rounding, gzip and recomputed digests over invalid rows. [Encrypted restart tests](../tests/native_tls.py) also check real inline and prepared workloads, malformed bounds and damaged files.

## Local replay under load

**This comparison failed.** The [first four trials](results/reclaim-reads/live-capture) completed all 9.6 million requests and verified all 16,000 IDs per restart. Trial 3's controller sample ended 671.45 ms after the scheduled resumption of writes, too late to split the controller bytes by phase. Trial 5 timed out before the selected seconds. Trials 6–8 never started. Keep the strict report rejection. Use the separate [diagnostic](../ci/capture_paths.py) to examine the completed client timings without a claim about which payload policy won or how much cleaning occurred during reads.

The local Docker guest ran four native owners on CPUs 2, 4, 6 and 8, one SPDK NVMe/TCP target on CPU 1, two client pollers on CPUs 10 and 11, and the reporter on CPU 12. G shared CPU 12 with the producer. The backing files were on tmpfs. The machine was shared with other activity, including tests during the early trials. Host load was elevated when checked after the timeout. No host scheduler trace is available to locate a pause. Do not use these latency numbers to estimate dedicated-host performance.

Each completed workload scheduled 16,000 operations/s. Two mixed minutes of 85% GET and 15% SET surrounded 30 seconds of GETs. The four runs accepted 1,152,000 durable SETs. Each restart found 15,001 persistent values and 999 expected absences and wrote no pages. Only 225 of 600 seconds met the GET deadline. The whole-run GET p99s in order were 192.4 ms, 392.7 ms, 9.83 s and 11.48 s. The largest one-second backlog reached 191,493 commands in run 4.

### The selected seconds

| Run | Capture | Second | GETs | Late | GET p99 µs | Dispatch p99 µs | RTT p99 µs | Longest GET µs |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1-F | off | 66 | 16,000 | 28 | 108.4 | 6.5 | 103.7 | 907.5 |
| 1-F | off | 67 | 16,000 | 1,721 | 31,260.7 | 30,441.5 | 1,329.2 | 38,506.3 |
| 1-F | off | 68 | 16,000 | 18 | 52.7 | 0.2 | 52.4 | 492.7 |
| 2-G | off | 66 | 16,000 | 567 | 5,701.6 | 4,489.2 | 1,550.3 | 10,817.0 |
| 2-G | off | 67 | 16,000 | 1 | 55.4 | 0.3 | 55.2 | 313.8 |
| 2-G | off | 68 | 16,000 | 58 | 99.6 | 0.3 | 97.9 | 1,606.4 |
| 3-G | on | 66 | 16,000 | 250 | 572.4 | 57.2 | 291.8 | 5,942.8 |
| 3-G | on | 67 | 16,000 | 317 | 355.3 | 27.7 | 329.7 | 2,022.1 |
| 3-G | on | 68 | 16,000 | 280 | 325.6 | 32.6 | 312.3 | 1,049.4 |
| 4-F | on | 66 | 16,000 | 9,081 | 34,734.1 | 33,685.5 | 4,825.1 | 39,546.2 |
| 4-F | on | 67 | 16,000 | 14,554 | 3,300,917.2 | 3,300,917.2 | 74,842.1 | 3,326,441.8 |
| 4-F | on | 68 | 16,000 | 16,000 | 3,300,917.2 | 3,300,917.2 | 4,292.6 | 3,324,018.2 |

| Run | Second | Late | After GET | After SET | Still late without wait | Dispatch after wait ≥250 µs | RTT ≥250 µs | Worker gap ≥250 µs | Late with value generated after ready |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3-G | 66 | 250 | 81 | 0 | 206 | 43 | 180 | 75 | 0 |
| 3-G | 67 | 317 | 9 | 0 | 312 | 10 | 286 | 24 | 0 |
| 3-G | 68 | 280 | 0 | 0 | 280 | 8 | 248 | 16 | 0 |
| 4-F | 66 | 9,081 | 6,360 | 0 | 8,152 | 1,536 | 6,011 | 2,039 | — |
| 4-F | 67 | 14,554 | 13,883 | 0 | 13,341 | 3,380 | 10,901 | 5,805 | — |
| 4-F | 68 | 16,000 | 16,000 | 0 | 15,166 | 2,811 | 7,056 | 1,009 | — |

In 3-G, the first late GET scheduled in second 67 was slot 1,057,311. Its bytes were generated 21.150 ms before its due time. The previous reply finished 1.215 ms early. The client first attempted the request 29.655 µs after it was due and finished at 330.405 µs. Across 184 attempts the longest absence from that socket was 26.709 µs and the longest attempt was 19.292 µs. No single long polling pause explains this request. Its server and network time remain unseparated. The producer was observed empty at or after due time on 24,947 commands across the whole run. None of the late GETs in the selected seconds had bytes generated after the lane became ready.

### How the queue grew

The following calculations cover all 48,000 requests in each capture. The first column after the run is the measured histogram. The next column subtracts each GET's own prior wait. The two replays rebuild the connection queues, keeping original scheduled arrivals and any delay carried in from before second 66. One removes measured worker gaps of at least 250 µs where they overlap each available lane's dispatch or round trip. The other removes remaining dispatch time and keeps each observed round trip. Both assume the other measured durations stay fixed. A worker can serve ten sockets. Counting a gap on every affected socket deliberately gives it full credit, even where I/O could have continued independently.

The last three columns use 47,185,920 ns, the lower edge of the [original virtual SSD p99 bin](remote-reply-slots.md#checking-the-original-47-ms-tail). A GET can exceed that duration in both parts. The local results demonstrate queue growth on another system. They cannot identify the initial cause of the historical SSD stalls.

| Run | Observed p99 µs | Without prior wait µs | Replay without long poller gaps µs | Replay without dispatch work µs | GETs ≥47.186 ms | Prior wait alone | Current request alone |
|---|---:|---:|---:|---:|---:|---:|---:|
| 3-G | 368.6 | 341.0 | 325.1 | 327.2 | 0 | 0 | 0 |
| 4-F | 3,296,722.9 | 34,209.8 | 1,180,696.6 | 3,032,481.8 | 27,967 | 27,922 | 313 |

For the slowest GET, follow the lane backwards to the last request that did not wait or to the capture boundary. Add the carried delay, dispatch after the previous reply, and round-trip times. Subtract the time between the first and last scheduled arrivals. The reconstruction agrees exactly in nanoseconds before rounding.

| Run | First slot | Slowest slot | GETs in chain | Carried in ms | Dispatch ms | RTT ms | Scheduled span ms | Peak ms | Longest single step ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3-G | 1,041,119 | 1,041,119 | 1 | 0.000 | 0.615 | 5.328 | 0.000 | 5.943 | 5.943 |
| 4-F | 1,058,877 | 1,071,517 | 633 | 0.000 | 299.833 | 3,816.608 | 790.000 | 3,326.442 | 219.274 |

| Run | Poller 0 gaps ms | Poller 1 gaps ms | Simultaneous ms | Longest gap on either ms | Gaps in peak chain ms |
|---|---:|---:|---:|---:|---:|
| 3-G | 9.165 | 7.571 | 2.931 | 1.602 | 1.873 |
| 4-F | 2,307.633 | 2,404.726 | 1,482.759 | 136.976 | 2,194.374 |

In 4-F the slowest GET waited at the end of a 633-request chain on one socket. Its 3.326 s elapsed time accumulated over an arrival span of only 790 ms. No individual step in that chain consumed more than 219.274 ms. Even crediting all recorded long poller gaps in the replay leaves p99 above one second. Both pollers had overlapping recorded gaps for a total of 1.483 s. The gap totals include drain time beyond the selected arrival seconds. Sampling retains only one maximum per completion, so smaller stalls can go uncounted.

### The failed fifth run

A [SET on lane 19](results/reclaim-reads/live-capture/5-G/timeout.txt) timed out with all request bytes written locally and all five reply bytes outstanding. No progress was observed for 5.033 s. The longest recorded gap between checks was 570.3 ms. The request was already 14.112 s late at dispatch. A [later INFO snapshot](results/reclaim-reads/live-capture/5-G/failure.jsonl) reported no storage refusals. It cannot establish the SET outcome. This client version did not seal an interruption on timeout. The disposable images are gone and the original write remains unresolved. A [subsequent recovery drill](live-interruption.md#socket-timeout-recovery) exercises that failure path separately.

Reproduce the archived analysis from the repository root.

```sh
python3 -B ci/capture_paths.py docs/results/reclaim-reads/live-capture stopped
```

Repeat on separate client and storage hosts with synchronized request identities, independent instrumentation of the storage path and controls without tracing. Keep time differences local to each clock. The original million-key comparison and the historical SSD minute remain separate investigations.

## Lower-rate timeout with automatic recovery

**The fixed client preserved the unresolved SETs when an unplanned timeout recurred.** The [shorter run](results/reclaim-reads/live-capture-short) used the same local Docker setup at 3,000 requests/s. There were six seconds of mixed traffic on either side of four seconds of scheduled GETs. The first six arms finished and scanned all 16,000 IDs each. Every scan found 15,661 values and 339 expected absences without any recovery writes. Each completed run accepted 5,400 durable SETs.

The timeout happened on [arm 7-F](results/reclaim-reads/live-capture-short/7-F/timeout.txt) without deliberately stopping the server. The request had all bytes written locally. It waited 5.006 s without a reply after a dispatch delay of 10.530 s. Other client checks occurred in that interval. The largest recorded gap on this connection was 343.363 ms.

The [sealed receipt](results/reclaim-reads/live-capture-short/7-F/stream.txt) contains 9,963 verified replies, including 1,491 acknowledged SETs, and 18 unresolved commands. Ten of those commands were SETs. The harness failed the trial, stopped both processes and reopened the original images. The [recovery scan](results/reclaim-reads/live-capture-short/7-F/interrupted.json) verified all 16,000 IDs, including 96 absences, with no writes during recovery. All ten unresolved SETs matched the attempted versions. The [test](../tests/interrupted_recovery.py) maps the timed-out SET on connection 15, round 493 to zero-based slot 9,874 and ID 99,999,994,814. Its attempted version was 9,875. The server had time to act before it stopped. These findings cannot determine whether the SET was durable at the instant of timeout. The eighth arm never started.

### Why this run also failed the timing check

All 96 completed one-second windows missed the 250 µs target. There were 210,106 late GETs out of 255,600. In five of the six arms, a mixed-phase reply finished after the first read-only observation. In arm 1 the overrun was 324 ms. The evidence cannot separate cleaning during the read-only phase from writes draining after the mixed phase. The same strict comparison check rejects the run.

The tables cover the 12,000 scheduled GETs per trace in seconds 7–10. In 4-F the recorded part of the peak chain begins with 1.535 s of prior work still outstanding. The first slot shown for that chain is the first one visible on that connection. The largest overlap across pollers far exceeds the four scheduled seconds because many replies arrived after the nominal end. This shared host was under heavy load. These numbers describe the failure and cannot establish an isolated throughput limit or rank the two policies.

| Run | Observed p99 µs | Without prior wait µs | Replay without long poller gaps µs | Replay without dispatch work µs | GETs ≥47.186 ms | Prior wait alone | Current request alone |
|---|---:|---:|---:|---:|---:|---:|---:|
| 3-G | 499,122.2 | 30,670.8 | 191,365.1 | 468,189.2 | 1,170 | 1,119 | 68 |
| 4-F | 41,741,713.4 | 851,443.7 | 16,223,567.9 | 40,063,991.8 | 12,000 | 12,000 | 3,454 |

| Run | First slot | Slowest slot | GETs in chain | Carried in ms | Dispatch ms | RTT ms | Scheduled span ms | Peak ms | Longest single step ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3-G | 29,073 | 29,173 | 6 | 0.000 | 46.226 | 534.781 | 33.333 | 547.674 | 397.178 |
| 4-F | 18,016 | 29,956 | 598 | 1,534.803 | 1,703.164 | 46,635.798 | 3,980.000 | 45,893.765 | 1,860.685 |

| Run | Poller 0 gaps ms | Poller 1 gaps ms | Simultaneous ms | Longest gap on either ms | Gaps in peak chain ms |
|---|---:|---:|---:|---:|---:|
| 3-G | 792.854 | 790.163 | 380.790 | 106.549 | 342.998 |
| 4-F | 27,450.551 | 27,010.180 | 17,991.319 | 766.844 | 27,440.583 |

Reproduce with a fresh directory in the isolated SPDK environment. The last command reads the saved results from the repository root.

```sh
python3 -B /src/ci/live_churn_trial.py /out/short --count 16000 \
  --seconds 16 --read-seconds 4 --rate 3000 --reopen-pct 95 \
  --compare-cleaning FGGFGFFG --settle-cleaning \
  --capture-window 7 10 --capture-even-pairs
python3 -B ci/capture_paths.py docs/results/reclaim-reads/live-capture-short stopped
```
