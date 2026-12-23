# Why the 500-connection client hit a full inbox

**One storage owner accumulated most of the unfinished work even when it received slightly less than a quarter of the requests.** In all four traced failures, the client had 257 requests requiring forwarding to that owner at the instant the server admitted the request it would refuse. The forwarding inbox holds 256. Queuing at that storage owner consumed 97.5–99.1% of the round-trip time of its verified exchanges. Removing the need for log cleaning did not prevent the overload.

These runs explain a [local refusal](owner-window.md#the-interrupted-runs) under heavy overload. The [original 47.25 ms SSD incident](remote-ssd.md#what-caused-the-47-ms-tail) used different hosts and concurrency. We still lack its first delayed exchange.

The [rate comparison](rate-sweep.md) replays 24,000 commands from identical controller images with a 16-request window. It measures where GETs cross the latency target and which commands are still waiting to dispatch at each second.

## Workload

Each run had four native reactors, four file-backed SPDK NVMe/TCP controllers on one target poller, 500 persistent mutual TLS sockets, two client pollers and no value cache. All processes shared one Linux ARM64 Docker guest. The load consists of the last 16,000 IDs below 100 billion, eight-byte keys and 8 KiB values. Per-run seeds change the bytes. Each socket has at most one outstanding request. All trials use the same 85/15 arrival order at 16,000 commands/s, including 100 ms expiries. Both durability barriers remain enabled. The write-group limit is eight.

The first 12 trials schedule ten seconds each. Standard logs have 16,516 pages per owner. Large logs have 49,154. Both use the 75% cleaning trigger. The [page bound](../ci/reclaim_reads_report.py) charges three pages for each initial value and overwrite plus one tombstone for every timed write. The largest upper bound is 30,906 data pages, below the large log's [36,861-page trigger](../tools/capacity_plan.py). The four large-log failure snapshots recorded zero cleaner commits. Increasing the log can also change allocation and file access.

T marks request timing. U keeps the same client and server binaries without that timing. R marks a large log. The suffix is the per-owner client limit, with zero meaning off. Each receipt follows forced process loss, reopening at a 95% threshold, and checking the value and expiry of every key. A refused run remains a failed performance run even after successful recovery.

| Run | Log | Limit | Verified replies | Verified SETs | Client refusal | Pending |
|---|---|---:|---:|---:|---|---:|
| [1T-0](results/inbox/1T-0/stream.txt) | Standard | Off | 63,917 | [9,515](results/inbox/1T-0/interrupted.json) | GET on 3 | 499 |
| [2T-128](results/inbox/2T-128/stream.txt) | Standard | 128 | 160,000 | [24,000](results/inbox/2T-128/verified.json) | None | 0 |
| [3T-16](results/inbox/3T-16/stream.txt) | Standard | 16 | 160,000 | [24,000](results/inbox/3T-16/verified.json) | None | 0 |
| [4RT-0](results/inbox/4RT-0/stream.txt) | Large | Off | 54,567 | [8,113](results/inbox/4RT-0/interrupted.json) | GET on 1 | 494 |
| [5RU-0](results/inbox/5RU-0/stream.txt) | Large | Off | 31,534 | [4,661](results/inbox/5RU-0/interrupted.json) | GET on 2 | 495 |
| [6U-0](results/inbox/6U-0/stream.txt) | Standard | Off | 160,000 | [24,000](results/inbox/6U-0/verified.json) | None | 0 |
| [7U-0](results/inbox/7U-0/stream.txt) | Standard | Off | 85,226 | [12,711](results/inbox/7U-0/interrupted.json) | GET on 3 | 494 |
| [8RU-0](results/inbox/8RU-0/stream.txt) | Large | Off | 33,443 | [4,976](results/inbox/8RU-0/interrupted.json) | SET on 2 | 499 |
| [9RT-0](results/inbox/9RT-0/stream.txt) | Large | Off | 59,180 | [8,853](results/inbox/9RT-0/interrupted.json) | GET on 0 | 496 |
| [10T-0](results/inbox/10T-0/stream.txt) | Standard | Off | 111,645 | [16,711](results/inbox/10T-0/interrupted.json) | GET on 3 | 476 |
| [11T-16](results/inbox/11T-16/stream.txt) | Standard | 16 | 160,000 | [24,000](results/inbox/11T-16/verified.json) | None | 0 |
| [12T-128](results/inbox/12T-128/stream.txt) | Standard | 128 | 160,000 | [24,000](results/inbox/12T-128/verified.json) | None | 0 |

Seven of eight uncapped runs stopped on a full inbox. All four large-log trials stopped. The affected owner changed. With standard logs owner 3 refused all three times. With larger logs the refusals were on owners 1, 2, 2 and 0. Both traced and untraced trials encountered the problem. The tests leave open why the initial imbalance developed.

## Separating demand from delay

The [replay](../ci/inbox_report.py) assigns every original slot to its socket and storage owner. It joins client and server events by socket and sequence. Each socket's origin reactor stays fixed. Requests for a different storage owner use that owner's forwarding inbox. Local requests bypass it.

At the refused command's server admission timestamp, each affected owner had received 23.7–24.5% of all client dispatches and accounted for 66.6–72.8% of all exchanges still awaiting a verified reply. The snapshot includes the refused request. Some of the other exchanges may have been in transit or complete at the server. The endpoint calculation and the server's explicit full-inbox response corroborate one another. There is no per-entry snapshot of the inbox itself.

| Run | Owner | Issued to owner | Awaiting reply | Forwarded | Queue share | Queue time during publication |
|---|---:|---:|---:|---:|---:|---:|
| [1T-0](results/inbox/1T-0/trace.json) | 3 | 15,764 | 331 | 257 | 98.85% | 43.69% |
| [4RT-0](results/inbox/4RT-0/trace.json) | 1 | 13,058 | 340 | 257 | 97.97% | 72.87% |
| [9RT-0](results/inbox/9RT-0/trace.json) | 0 | 14,558 | 337 | 257 | 97.54% | 72.61% |
| [10T-0](results/inbox/10T-0/trace.json) | 3 | 27,400 | 346 | 257 | 99.04% | 43.71% |

The first four numeric columns describe the owner at admission. The last two use all verified replies for that owner, excluding pending exchanges and refusals. The queue share divides total time between dequeue and issue by total dispatch-to-verification time, using admission for local commands. The last column intersects those same waits with observed foreground SET publications on that owner. Parallel waiters count separately. Missing replies can hide work at the end. The later INFO snapshot and the final client stopping points occur at different times.

For example, [run 1](results/inbox/1T-0/trace.json) first reached 256 total unverified exchanges for owner 3 at 4.281 s. Only at 12.693 s did the forwarded subset first reach 256. The server admitted the refused GET at 12.697 s. Of 331 outstanding exchanges there, 74 were local. Mean queue time on that owner was 133.6 ms for verified GETs and 565.2 ms for verified SETs.

## Durable write time

For each owner, combine SETs that share the data completion, first flush, descriptor completion and final flush timestamps. Start at the **last** submission timestamp among the group's members. Count through the shared final flush once. The [reactor](../src/reactor.hpp) advances a single foreground publication on each owner. The replay rejects overlaps between distinct groups. Intervals can include work on other requests and delays in polling for completion. The numbers below measure elapsed time in this workload. They cannot establish a hardware throughput limit.

| Run | Limit | SETs by 10 s | GET p99 s | Busiest owner | Publication s | Data s | Both flushes and descriptor s |
|---|---:|---:|---:|---:|---:|---:|---:|
| [2T-128](results/inbox/2T-128/trace.json) | 128 | 8,019 | 26.07 | 3 | 15.60 | 6.86 | 8.74 |
| [3T-16](results/inbox/3T-16/trace.json) | 16 | 7,059 | 27.18 | 3 | 15.99 | 7.23 | 8.76 |
| [11T-16](results/inbox/11T-16/trace.json) | 16 | 3,901 | 55.03 | 2 | 28.31 | 12.54 | 15.78 |
| [12T-128](results/inbox/12T-128/trace.json) | 128 | 6,143 | 30.77 | 3 | 17.31 | 7.81 | 9.50 |

Even the shortest of the four largest per-owner totals exceeded the ten-second schedule. The busiest owner is the one with the largest sum of measured foreground publication intervals. Owners run concurrently, so adding their elapsed times would overstate the constraint. The analysis includes all scheduled writes through the final drain. Admission limits kept all four trials running. They left a substantial backlog by the deadline.

## Combining adjacent writes

The next eight runs use the standard log, a window of 16 and a five-second schedule. A submits separate data writes for the members of a group. B enables [coalescing](set-runs.md) for adjacent extents. Both use the same group limit and durability. Group counters cover only groups with at least two members. The experiments reverse both order and timing placement.

| Run | Data writes | Group members | Group data commands | SETs by 5 s | GET p99 s |
|---|---|---:|---:|---:|---:|
| [13AT-16](results/inbox/13AT-16/stream.txt) | Separate | 8,256 | [8,256](results/inbox/13AT-16/verified.json) | 1,421 | 27.82 |
| [14BT-16](results/inbox/14BT-16/stream.txt) | Combined | 8,318 | [3,104](results/inbox/14BT-16/verified.json) | 1,824 | 25.77 |
| [15BU-16](results/inbox/15BU-16/stream.txt) | Combined | 8,357 | [3,104](results/inbox/15BU-16/verified.json) | 3,635 | 19.86 |
| [16AU-16](results/inbox/16AU-16/stream.txt) | Separate | 8,415 | [8,415](results/inbox/16AU-16/verified.json) | 1,112 | 32.51 |
| [17AU-16](results/inbox/17AU-16/stream.txt) | Separate | 8,308 | [8,308](results/inbox/17AU-16/verified.json) | 1,907 | 30.37 |
| [18BU-16](results/inbox/18BU-16/stream.txt) | Combined | 8,288 | [3,114](results/inbox/18BU-16/verified.json) | 2,189 | 26.91 |
| [19BT-16](results/inbox/19BT-16/stream.txt) | Combined | 8,313 | [3,117](results/inbox/19BT-16/verified.json) | 2,033 | 40.60 |
| [20AT-16](results/inbox/20AT-16/stream.txt) | Separate | 8,340 | [8,340](results/inbox/20AT-16/verified.json) | 1,940 | 27.51 |

Combining adjacent writes used 12,439 data commands for 33,276 grouped members, 62.6% fewer commands than one per member. Separate writes used 33,319 commands for 33,319 members. Every combined run verified more writes before five seconds than its paired control. Together those runs confirmed 9,681 of 48,000 SETs on time, compared with 6,380 of 48,000 for separate writes. Scheduled GET p99 improved in three pairs. In the last pair it rose from 27.51 s to 40.60 s. Even the best run missed the 250 µs target by several orders of magnitude. Leave coalescing opt-in. A useful next test is the same comparison near the point where the queue starts growing, on independent hosts.

## What survived restart

The twenty trials matched all 320,000 key states across restarts. The 13 completed runs verified 216,000 durable writes, with 47,854 replies verified by the scheduled deadlines. They missed the GET p99 target in all 90 scheduled seconds. Of 1,224,000 GETs, 1,223,958 were late. These totals exclude the seven interrupted trials.

The [seven interruptions](live-interruption.md) included 65,540 verified SETs. Among 1,564 unconfirmed writes, 1,041 keys matched their prior state and 523 matched the attempted version. None counted as acknowledged. A [refused SET in run 8](results/inbox/8RU-0/interrupted.json) at slot 40,121 mapped to ID 99,999,988,741. This was its first update. The verifier required the original loaded bytes and a persistent TTL, and excluded that SET from the possible updates. These are process-loss tests with the host still powered. Physical power interruption, drive wear, independent clients and the 100-billion-record live population remain open.

## Reproduction

Use the [isolated setup](owner-window.md#reproduction) with the same target, environment and build commands. Inside the container's build directory use a fresh output root. The harness returns nonzero after a sealed interruption. Inspect each failure before using the recovered receipt.

```sh
set -eu
for trial in 1T-0 2T-128 3T-16 4RT-0 5RU-0 6U-0 7U-0 8RU-0 9RT-0 10T-0 11T-16 12T-128 \
             13AT-16 14BT-16 15BU-16 16AU-16 17AU-16 18BU-16 19BT-16 20AT-16; do
    cap=${trial##*-}
    arm=${trial%-*}
    args=()
    seconds=10
    case $arm in *T) args+=(--trace-sockets);; esac
    case $arm in *R*) args+=(--roomy-log);; esac
    case $arm in *A*|*B*) seconds=5;; esac
    case $arm in *B*) args+=(--coalesce-sets);; esac
    if [ "$cap" -gt 0 ]; then args+=(--owner-window "$cap"); fi
    dir="/out/$trial"
    python3 -B /src/ci/live_churn_trial.py "$dir" --count 16000 --seconds "$seconds" \
        --rate 16000 --sockets 500 --reopen-pct 95 "${args[@]}" || {
        test -s "$dir/interrupted.json" || exit 1
        echo "$trial interrupted, excluded from completed performance results" >&2
    }
    case $arm in *T) python3 -B /src/ci/inbox_report.py "$dir" > "$dir/trace.json";; esac
done
```

The [recorder](../ci/live_stages.py) uses size-sealed Linux memory files on loopback, up to 262,144 scheduled requests. For a split run the client sends `--live-timing-fd FD --live-stages`. Each little-endian client file starts with a signed 64-bit monotonic clock origin. Six signed 64-bit words per original slot hold first eligibility, dispatch, finish, end and length of the longest socket-check gap, and state. Times use nanoseconds relative to the origin. State 0 means unsent, 1 verified, 2 unresolved and 3 terminal refusal. Only verified exchanges contribute full stage durations. The server records [19 fields per response](live-stages.md#accounting) with absolute times on that same clock. The two uncompressed recordings have separate digests. No key or value bytes appear in either.

The [archive](results/inbox) keeps the client stream and recovery receipt for every trial and a summary for every traced trial. It also includes both full recordings for [the first refusal](results/inbox/1T-0) and a [smaller successful check](results/inbox/small) with 100 sockets and an owner window of three. Recalculate those with `python3 -B ci/inbox_report.py docs/results/inbox/1T-0` or substitute `small`. For the remaining traces, use the harness to collect fresh timings. Run `python3 -B ci/inbox_series.py` for the archived tables. The [regression test](../tests/inbox_trace.py) also rejects corrupted timings, duplicate group membership and misrouted responses.
