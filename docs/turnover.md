# How many writes finished in the scheduled minute?

**At 2,520 commands/s the repeat missed the 60-second turnover deadline on every owner.** All four had covered their logs when the client finished draining 305.90 seconds later. By the 60-second mark, the client had verified 3,501 of the 22,680 SET replies. Each owner needed at least 5,505. An eventual recovery check alone would miss this shortfall.

Across five runs the client accepted 92,160 durable SET replies with zero refusals. The restart checks matched 60,753 persistent records and 4,047 expected absences. Each run used a fresh population. Repeated checks of the same IDs count separately. All 300 one-second windows missed the 250 µs scheduled GET p99 target.

## Scheduled and completed work

The [planner](live-churn.md#checking-each-owner) found that the highest 16,000 IDs with 16,516 logical pages per owner require 2,520 commands/s to schedule at least one log of SET data on every owner in 60 seconds. At 2,500/s, owner 1 falls short by seven SETs even if the client drains every reply. The control used the highest 800 IDs with 1,164 pages per owner. It required 388 SETs per owner, which first fit at 200/s. Each fresh trial used a new payload seed.

The links in this table lead to the original client logs. Completions include reads and writes. Latency starts at scheduled arrival and ends when the reply is verified. The drain interval starts at the scheduled end.

| Trial and commands/s | Completed by 60 s | Scheduled | Drain, s | GET p99, s | GET round trip p99, ms | Late GETs |
|---|---:|---:|---:|---:|---:|---:|
| [First 2,500](results/turnover-baseline-2500.txt) | 20,546 | 150,000 | 456.016 | 448.824 | 401.605 | 127,500 |
| [First 2,520](results/turnover-baseline-2520.txt) | 19,085 | 151,200 | 359.595 | 354.335 | 343.409 | 128,520 |
| [Control 200](results/turnover-prefix-200.txt) | 11,991 | 12,000 | 0.083 | 1.386 | 221.512 | 9,986 |
| [Repeat 2,520](results/turnover-prefix-2520.txt) | 23,382 | 151,200 | 305.899 | 300.111 | 306.184 | 128,520 |
| [Repeat 2,500](results/turnover-prefix-2500.txt) | 22,110 | 150,000 | 259.906 | 255.014 | 274.203 | 127,500 |

These trials used a heavily loaded shared Linux VM for the load generator, server and storage target. The first trial overlapped part of the 100 billion ID scan on the host. The later runs started after the scan exited. Other activity varied throughout. The workloads provide a test of the verifier under overload. Use isolated hosts for a latency comparison.

On each 16,000-key trial, waiting for earlier replies on the same connection accounted for at least 99.98% of cumulative scheduled GET latency. Divide `DISPATCH.blocked_ns` by `GET_SUM.elapsed_ns` for each trial. This fraction sums individual waits, including intervals overlapping on different sockets. The separate round-trip p99 also exceeded 250 µs. These captures do not establish what initiated the [original 47 ms cloud bursts](remote-ssd.md#what-caused-the-47-ms-tail).

## Recovery by owner

The links below lead to the recovery records. Counts run from owner 0 through 3. Each SET here writes three pages of foreground data. Subtract the two descriptor pages from the logical slice, divide by three and round up to get the required SET count.

| Trial | SETs acknowledged by 60 s | SETs after draining | Surviving records after restart |
|---|---|---|---|
| [First 2,500](results/turnover-baseline-2500.json) | Unavailable | 5,647 / 5,498 / 5,636 / 5,719 | 3,735 / 3,663 / 3,784 / 3,819 |
| [First 2,520](results/turnover-baseline-2520.json) | Unavailable | 5,684 / 5,540 / 5,688 / 5,768 | 3,739 / 3,663 / 3,781 / 3,818 |
| [Control 200](results/turnover-prefix-200.json) | 422 / 466 / 495 / 413 | 422 / 466 / 498 / 414 | 169 / 197 / 210 / 173 |
| [Repeat 2,520](results/turnover-prefix-2520.json) | 866 / 886 / 836 / 913 | 5,684 / 5,540 / 5,688 / 5,768 | 3,739 / 3,663 / 3,781 / 3,818 |
| [Repeat 2,500](results/turnover-prefix-2500.json) | 819 / 844 / 785 / 862 | 5,647 / 5,498 / 5,636 / 5,719 | 3,735 / 3,663 / 3,784 / 3,819 |

The first two clients recorded only the total number of in-window commands. Even if all were SETs, neither total could cover 5,505 writes on each of four owners. The updated client records the completed prefix of every connection. In the control, nine replies arrived after the scheduled end, including four SETs. Even without those four, every owner crossed the threshold. This passes the volume check while failing the latency objective.

The [regression test](../tests/live_versions.py) replays scheduled SETs in order, applies the individual completion cutoffs and reconstructs expiries. The [live verifier](../tools/live_churn.py) works backwards from each ID instead. It requires the expected bytes and PTTL or an expected absence, a matching DBSIZE and matching per-owner counts from INFO. Both the server and the SPDK target received SIGKILL before reopening the files. The VM remained powered.

## Controller writes

The last three trials measured each controller immediately after loading. The [check](../ci/insert_report.py) requires one initial descriptor, three pages per key and one publication per MSETNX group. Subtract that measurement from the final counters after stopping the server and before reopening. The remaining traffic includes foreground SETs, publications, expiration and cleaning through the end of draining. The last column divides those bytes by three pages per acknowledged SET on that owner.

| Trial | Foreground SET data, bytes | Total after load, bytes | Write ratio per owner |
|---|---:|---:|---|
| Control 200 | 22,118,400 | 38,563,840 | 1.48 / 1.57 / 2.39 / 1.43 |
| Repeat 2,520 | 278,691,840 | 876,830,720 | 3.39 / 3.30 / 3.09 / 2.81 |
| Repeat 2,500 | 276,480,000 | 873,046,016 | 3.39 / 3.27 / 3.12 / 2.85 |

Every controller must report at least its own SET data. A deficit on one controller fails even if the other controllers wrote more. The negative test transfers one page between controller counters while keeping the total fixed. These virtual controller bytes cannot establish NAND wear. Work after process loss has separate counters in each recovery record.

## Reproduction

Use the [file-backed SPDK setup](live-churn.md#reproduce-the-file-test) with four controllers, 20 persistent authenticated TLS connections, two client workers and the native reactors. Run the following from the Linux build directory with the source mounted at `/src` and a fresh output directory. The client schedules 85% GET and 15% SET operations with 8 KiB values and 100 ms TTLs on selected writes. Each trial loads with the 75% trigger and reopens with 95% for verification.

```sh
set -eu
python3 -B /src/ci/live_churn_trial.py "$out/control" --count 800 --rate 200 --seconds 60 --reopen-pct 95
for rate in 2520 2500
do
    python3 -B /src/ci/live_churn_trial.py "$out/run-$rate" --count 16000 --rate "$rate" --seconds 60 --reopen-pct 95
done
```

The current client always includes the completion counts. The two historical format 1 captures remain as compatibility checks. For an operator-run fixture, add [`--require-turnover`](live-churn.md#checking-the-deadline) to verification to fail when any owner misses the threshold.

## Splitting the live workload across connections

**All six runs missed the write deadline on all four owners.** Each run recovered 749 persistent values and 51 expected absences, with the correct PTTL for each key. The clients verified 6,580 of 10,800 SET replies by the 20-second deadline across the six runs. The remaining 4,220 arrived during the drain. After draining, all owners had covered one log of foreground SETs in every run. There were no refusals.

Each trial used a fresh 800-key load at the top of the 100 billion ID range, 8 KiB values, two client workers, native mutual TLS and the same four file-backed SPDK NVMe/TCP controllers in a shared Linux VM. The workload scheduled 600 operations/s for 20 seconds, giving the same 12,000 operations and visits as the earlier 200/s control over 60 seconds. At 1,164 pages per owner, each owner needs 388 SETs. All six runs eventually verified 422, 466, 498 and 414 SETs on owners 0 through 3. The order reverses for the second pass. Payload seeds vary between trials.

The first link in each row opens the client log and the second opens the recovery and controller counters. The completion rate divides 12,000 by the schedule plus drain time. Peak MiB measures client resident memory. The final two columns count SET replies verified by the scheduled end.

| Run | Sockets | Commands by 20 s | Drain s | Completed/s | GET p99 s | Peak MiB | SETs by 20 s | By owner |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| [1](results/split-1-20.txt) | 20 | 8,416 | 12.40 | 370.4 | 12.499 | 70.0 | [1,258](results/split-1-20.json) | 300 / 323 / 343 / 292 |
| [2](results/split-2-40.txt) | 40 | 8,355 | 9.14 | 411.7 | 10.788 | 123.5 | [1,239](results/split-2-40.json) | 300 / 320 / 329 / 290 |
| [3](results/split-3-60.txt) | 60 | 6,393 | 21.44 | 289.5 | 22.985 | 177.1 | [953](results/split-3-60.json) | 234 / 256 / 240 / 223 |
| [4](results/split-4-60.txt) | 60 | 6,406 | 22.21 | 284.3 | 26.038 | 177.0 | [944](results/split-4-60.json) | 236 / 250 / 233 / 225 |
| [5](results/split-5-40.txt) | 40 | 6,613 | 15.17 | 341.2 | 17.281 | 123.5 | [981](results/split-5-40.json) | 242 / 260 / 255 / 224 |
| [6](results/split-6-20.txt) | 20 | 8,075 | 13.57 | 357.5 | 14.579 | 70.0 | [1,205](results/split-6-20.json) | 286 / 313 / 329 / 277 |

Only 11 of 61,200 GETs finished in less than 250 µs. Waiting for prior replies consumed at least 98.64% of cumulative GET latency in every run. Even the best GET round-trip p99 was 334 ms. The 40-socket run had the shortest drain on the first pass. The repeat with 40 sockets fell behind the 20-socket repeat. Both 60-socket trials finished fewer SETs by the deadline than any other run. Peak client memory grew from about 70 MiB with 20 sockets to 177 MiB with 60. Keep 20 by default. All components shared a machine, so these timings cannot establish a physical SSD or network limit.

### Preserving write order

For a [live capacity load](live-churn.md#run-on-a-dedicated-test-database), append `--sockets N` to the `run` command. Choose a multiple of 20 from 20 through [500 sockets](owner-window.md). Keep `verify` unchanged. A connection still has at most one request outstanding. This option requires at least one key per connection and cannot be combined with owner-directed sockets. For local timing use the [split socket recorder](inbox.md#reproduction) with both client and server stages.

The [client](../tools/live_schedule.hpp) generates the same 20 logical lanes and the same GETs, writes, versions and expiry selections. Each lane traverses a permutation of its keys. Within each original lane, even and odd positions in the permutation go to separate sockets with 40 connections. With 60 connections the partition uses the remainder modulo three. In general the group count is `N / 20`. Reduce the position by the lane's width first, then choose the socket. That order keeps each key on its socket even when the width is uneven and the next pass begins. Each socket has its own expiry history. The [encrypted restart test](../tests/native_tls.py) uses seven positions per original lane to exercise uneven splits across two, three and five groups.

For split runs, `live_format=3` records four counts per socket. The worker reports total SETs, completed commands by the deadline and SETs verified by the deadline. The reporter independently records the last original round completed on that socket by the deadline, using one-based rounds and zero for no completion. The [stream checker](../tools/stream_check.py) counts the writes assigned to the socket through that round. It reconciles these counts with the worker totals, final backlog, socket selection at the cutoff and the 20 original lanes. During recovery, the [verifier](../tools/live_churn.py) selects the right socket cutoff for each ID, counts all writes through it and compares the totals by storage owner with the separate socket totals. The [fixture tests](../tests/live_versions.py) also replay every request and reject inconsistent records. The extra counters scale with connection count.

### Repeat on disposable storage

Use the [file-backed SPDK setup](live-churn.md#reproduce-the-file-test) with four temporary controllers. Run the series from the Linux build directory and use a fresh output directory. To require passage by the deadline on a live database, use [the turnover check](live-churn.md#checking-the-deadline).

```bash
set -eu
out=$(mktemp -d)
for trial in 1-20 2-40 3-60 4-60 5-40 6-20; do
    python3 -B /src/ci/live_churn_trial.py "$out/$trial" --count 800 \
        --sockets "${trial#*-}" --rate 600 --seconds 20 --reopen-pct 95
done
```
