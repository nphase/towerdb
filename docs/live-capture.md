# Finding the first late GET in a long run

A 150-second trial at 16,000 requests/s has 2.4 million requests. The [whole-run timing buffer](live-stalls.md) fits 262,144. A test that stops there never reaches [the burst in second 67](live-payloads.md#the-burst-in-second-67). The [scheduled client](../tools/latency.cpp) can now keep the original workload and record only the selected seconds. This is an opt-in diagnostic. The default scheduling, write barriers, value checks and storage format stay the same.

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

The file contains no payloads, keys or credentials. The stream binds the uncompressed bytes with four little-endian words of the digest. Keep either the original file or a gzip copy named `LOG.capture.gz`. Missing, duplicate, truncated or inconsistent evidence fails verification. This fingerprint detects mismatched artifacts. It does not authenticate their author. Timing stays outside the mutation digest so traced and untraced trials can share an identical version history.

[Replay tests](../tests/capture_replay.py) cover waits across the left boundary, the exact cutoff, simultaneous workers, histogram rounding, gzip and recomputed digests over invalid rows. [Encrypted restart tests](../tests/native_tls.py) also check real inline and prepared workloads, malformed bounds and damaged files.
