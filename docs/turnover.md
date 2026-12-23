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
