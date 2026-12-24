# Which pauses followed the wall clock?

**All five predictions caught gaps on the observer and both polling workers at the same time.** Each of the five intervals held 78.9–145.4 ms of common gaps. The rate of accumulated common gap time was 65.2 times higher inside the prediction intervals than outside them. The original five scheduled seconds no longer contained a GET reaching 47.186 ms.

**The pauses explain only part of the problem.** A further 14 scheduled seconds elsewhere reached that threshold. Of 136,428 late reads following a slow exchange, 114,201 followed one without a matching 5 ms pause on the assigned polling worker. We should keep measuring the server and transport during those exchanges. The [original virtual PCIe result](ssd-staging.md) came from two other machines with seven bursts in a single minute. It remains a separate investigation.

## Test and prediction

The [original stream](versioned-stream.md#a-burst-every-60-seconds) had five one-second windows with GETs taking at least 47,185,920 ns. They occurred at scheduled seconds 5, 65, 125, 185 and 245. That log recorded only elapsed time. This test uses the same 16,000 commands per second, four native owners, 16 MiB protected cache, mutual TLS, durable writes and RAM-backed SPDK targets on the same shared machine.

We added an independent observer on guest CPU 7 and kept two client pollers on CPUs 10 and 11. The observer repeatedly reads a steady clock without issuing network or disk requests. At startup it samples wall time to estimate the start's position within the guest minute. The two pollers record gaps between visits to their sockets on that same steady clock. A gap means at least 5 ms without a progress sample. We require at least 5 ms **in common** to count a simultaneous gap.

In the five-second pilot the first observer gap began at 9.953 seconds within the wall minute. Before the shifted run we chose the interval **[9.5 s, 10.5 s)** in each minute and changed the time of launch. We use only whole prediction intervals. The start phase is measured once. We do not correct it after the fact using the observed delays. The pilot informed the prediction and does not count as confirmation. All arrival windows count toward the scheduled p99.

| Trial | Start within minute, s | Commands | GETs | GET p99 µs | GET p99.9 ms | Late | Missed seconds | Peak backlog | Drain ms | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Pilot | 5.425 | 80,000 | 68,040 | 366477.3 | 391.119 | 9,994 | 5 | 5,038 | 277.460 | 8,192 |
| Shifted | 48.778 | 4,320,000 | 3,672,260 | 316670.0 | 510.132 | 224,043 | 141 | 6,737 | 0.060 | 8,192 |

The shifted trial reached **316.7 ms GET p99** and missed the 250 µs goal in 141 of 270 seconds. Even subtracting prior reply waits left 103,030 late GETs and 706.6 µs p99. The unobserved trial reached 274.9 µs p99. These were separate launches on a shared system. The difference cannot be attributed to the observer or a change in the database. All 647,740 scheduled SETs in the shifted trial succeeded. Both trials drained, settled and reopened with caching disabled after SIGKILL. Both recovered the correct value and expiry for every key with zero target writes during recovery.

## How to read the clocks

Slow starts count GETs and SETs whose own exchange took at least 5 ms. Timing starts at the later of scheduled arrival and completion of the previous reply on that socket. It includes preparation, sending and verifying the response. A slow start belongs to the prediction interval containing that start instant. A pause can delay many subsequent commands.

The first table counts only gap intersections lasting at least 5 ms inside a prediction. The second splits all qualifying gaps at the prediction boundaries, retaining even short pieces so totals add up. The two polling workers share CPUs with the reporter. The observer runs separately. Simultaneous gaps can arise from shared scheduling or other common delays. They do not establish that every vCPU stopped.

| Prediction, elapsed s | Arrival seconds | Observer gaps ms | Both workers ms | All three ms | Slow starts | Late in arrival seconds | Max GET ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 20.722–21.722 | 21–22 | 135.817 | 137.816 | 113.249 | 463 | 12,381 | 534.907 |
| 80.722–81.722 | 81–82 | 128.556 | 88.907 | 78.898 | 309 | 11,108 | 574.420 |
| 140.722–141.722 | 141–142 | 178.702 | 162.121 | 128.297 | 379 | 11,351 | 449.369 |
| 200.722–201.722 | 201–202 | 123.653 | 82.158 | 81.665 | 389 | 11,137 | 594.313 |
| 260.722–261.722 | 261–262 | 179.610 | 166.195 | 145.367 | 347 | 11,809 | 411.428 |

| Clock region | Duration s | Observer gaps ms | Both workers ms | All three ms | Slow starts |
|---|---:|---:|---:|---:|---:|
| Predicted | 5 | 749.760 | 640.547 | 550.756 | 1,887 |
| Outside | 265 | 921.641 | 692.017 | 447.657 | 5,613 |

Each prediction crosses two one-second arrival rows. The table below uses both rows in full for counts. Some queues outlast the prediction. For example, the worst second by late GET count was 203 with 12,348 misses, just after the fourth pair. The ten arrival rows cover nearly twice the duration of the five predictions. Their totals include work outside the prediction itself. The original rows are the five workload positions that reached 47.186 ms before the phase shift.

| Arrival seconds | Count | GETs | Late | Late after subtraction | Seconds reaching 47.186 ms |
|---|---:|---:|---:|---:|---:|
| Predicted only | 10 | 135,894 | 57,786 | 23,096 | 5 |
| Original only | 5 | 68,015 | 1,739 | 1,459 | 0 |
| Both | 0 | 0 | 0 | 0 | 0 |
| Elsewhere | 255 | 3,468,351 | 164,518 | 78,475 | 14 |

## Following a long exchange

When a request has to wait for the previous reply on its socket, it follows the most recent slow exchange in that continuous queue. An idle interval ends the queue. If the waiting request is itself slow, it can be a follower and then become the start of a new group. The third column counts subsequent GETs that missed 250 µs. It does not include the head's own latency just because that head was slow.

The first row requires 5 ms of overlap with a simultaneous gap on all three threads. The second requires the same overlap with the assigned poller alone or in combination with some of the others. The last row contains exchanges without a matching gap on the assigned poller. An exchange may spend part of its duration in the server, in transport or waiting to be processed by the client. Counts in each class describe timing overlap. They do not allocate causality.

| Slow exchange overlap | Exchanges | Subsequent late GETs | Their prior wait, s |
|---|---:|---:|---:|
| All three | 1,149 | 7,625 | 1434.080 |
| Assigned worker without all three | 1,034 | 14,602 | 1940.966 |
| No matching worker gap | 5,317 | 114,201 | 22892.038 |

The 7,500 slow exchanges included 3,517 GETs and 3,983 SETs. The three classes account for 26,267 seconds of cumulative prior wait across concurrent queues. A small number of large stalls can create much more waiting than the elapsed duration of the run. A useful next test is to match the slow starts lacking polling gaps to owner progress, write completions, first response bytes and client verification. A pause in one of these components can coexist with progress in the others.

## What took time without a matching polling gap?

The [client schedule](../ci/version_watch.py) identifies the command that started each group. This table covers only the 5,317 exchanges in the last row above. Before send means time from availability to first send attempt. Reply runs from first send attempt through verification. The threshold for each is 5 ms. Combined means neither interval reached 5 ms on its own.

| Head | Exchanges | Before send only | Reply only | Both | Combined | Subsequent late GETs | Their prior wait, s |
|---|---:|---:|---:|---:|---:|---:|---:|
| GET | 2,200 | 12 | 2,009 | 1 | 178 | 33,409 | 5154.091 |
| SET | 3,117 | 0 | 3,030 | 1 | 86 | 80,792 | 17737.947 |

SETs led to 80,792 of the 114,201 subsequent late reads in this group (70.7%). In 3,031 of the 3,117 slow SETs, the interval from first send through verification alone reached 5 ms. This is the first group to trace across the two endpoints. The clock cannot separate waiting for a durable publication from socket work or time on the server before that publication starts.

**Separate endpoint check.** The [four earlier paired traces](versioned-writers.md) recorded both sides. Of 620 slow SETs with short client gaps, 561 spent at least 5 ms inside the server. The largest stage was the owner queue.

## Reproduce

Follow the [Linux build instructions](versioned-priority.md#reproduce) through the build step. Use the private output directory and a Linux guest with the listed CPU IDs available. The container has no external network access. The database files are temporary.

```sh
run_observed_stream() {
  docker run --rm --init --network none --shm-size=2g \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
    -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
    towerdb-allocator python3 -B /src/ci/versioned_queue.py "/out/$1" --pulse "${@:2}"
}
run_observed_stream short --pilot
run_observed_stream long
mkdir "$out/compare"
cp -R "$out/short/protect-pulse-1" "$out/compare/pilot"
cp -R "$out/long/protect-pulse-1" "$out/compare/shifted"
python3 -B ci/versioned_pulse.py "$out/compare"
```

Use Bash. Choose the two launch times deliberately when testing a phase shift. The server and preload also take time. Compare the measured start phases. On another host choose any new prediction before collecting the test sample and retain the original results for comparison.

For the [dedicated server procedure](versioned-stream.md#running-against-a-dedicated-server) add `--watch-cpu N` immediately after `--poll-workers 2` on a Linux client. Select an allowed spare core and an arrival rate divisible by the socket count. The watcher records up to 16,384 gaps per thread and 16,384 slow exchanges overall. Overflow invalidates a run. Neither full per-request tracing nor recording the absolute clock origin is enabled. The [stream checker](../tools/stream_check.py) validates the plan, command mix, waits and final versions. The [schedule check](../ci/version_watch.py) regenerates the GET and SET choices for recorded exchanges and their followers. The [report](../ci/versioned_pulse.py) checks storage totals and the restart evidence.

Recalculate the tables from the [archived client logs and recovery records](results/versioned-pulse) with `python3 -B tests/versioned_pulse.py`.
