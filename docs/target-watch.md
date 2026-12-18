# Do late reads coincide with pauses on the storage target?

**Neither reporter placement met the 250 µs scheduled GET p99 goal.** With the reporter sharing the two client worker CPUs, GET p99 reached 35.32 ms. With a dedicated reporter CPU, p99 reached 3.91 ms. Both runs completed all 4.8 million requests within the schedule. Reopening took 7.671 and 8.339 seconds respectively. All 282,981 surviving values and 17,019 expected expirations matched the same version ledger as the [earlier four-controller tests](owner-watch.md).

| Measurement | Shared | Dedicated |
|---|---:|---:|
| Seconds with GET p99 ≥250 µs | 114 | 150 |
| Late GETs outside windows intersecting second 13 | 62,988 | 70,035 |
| Peak outstanding requests, lower bound | 6,981 | 4,261 |
| Commands with frequent checks overlapping a long target gap | 467 of 560 | 301 of 410 |
| Common gaps across all eight threads | 45 | 21 |

**A sample once a second missed most of a queue.** At 10.628 seconds the dedicated-reporter run had at least 4,261 unfinished requests. The highest one-second boundary sample was 27. In the shared run a large spike crossed a boundary. Comparing only the two boundary peaks would overstate the difference.

**Both the storage target and client paused.** In each run the largest shared client gap in every minute began during wall-clock second 13. Of the 45 and 21 gaps shared across all eight threads, 35 and 18 started in that same band. Even outside the ten overlapping one-second windows per run, late reads exceeded 1% of all 4.08 million GETs. None of the long target gaps had a guest CPU upper bound as low as the controlled stop. These measurements cannot distinguish host scheduling from work in the VM.

**Keep reporter isolation optional.** The dedicated run had a lower overall p99, more seconds over budget and fewer long target gaps. The two trials do not isolate the effect of CPU placement. Repeat in reverse order on separate hosts, with a physical device and a control without tracing. Use local clock intervals on each host. Neither configuration warrants a change to server scheduling or a switch to Seastar on this evidence.

## What the experiment measures

One SPDK process on guest CPU 1 serves the four RAM-backed NVMe/TCP controllers. A [small SPDK application](../ci/target_watch.c) links the same modules as the standard target and registers one zero-period poller on its only reactor. Each visit samples the monotonic clock. The poller saves intervals of at least 250 µs in a bounded array. It writes the array once on clean exit, after the database has restarted and verified all values. A failed shutdown, overflow or incomplete clock coverage invalidates the run. The data measures how often the target reactor reached this callback. It cannot identify which TCP connection or command the target was serving.

The first run uses the [same client and four owners](owner-watch.md) as the previous trial. The streaming reporter and two polling workers share CPUs 10 and 11. In the second run the reporter gets CPU 5 exclusively within the client. The two workers retain the same CPU set and cannot run on CPU 5. The observer retains CPU 7. Both use a single Linux ARM64 VM. A clock preflight compares kernel boot identity and time offsets and brackets a live sample. All saved times are relative to the schedule.

Both schedules use native mutual TLS, AUTH, 20 established connections, 300,000 mixed-size records, 16,000 commands per second for 300 seconds, 85% reads and durable writes with selected expirations. Every one-second latency window includes the delay behind earlier commands on the same connection. The [runner](../ci/cycle_trial.py) kills the server after the client drains, keeps the storage target alive, reopens the database, and checks every key against an independent reconstruction. These are process-loss tests on volatile storage.

### Calibration

The [control](../tests/target_delay.py) adds 100 ms of read delay and then pauses only the target during a second read. [The poller](results/docker-target-calibration.json) measured a 160.229 ms interval with at most 78.25 µs of guest thread CPU. The owner checked the outstanding read 454,197 times with no gap longer than 17.208 µs. Pausing only the server in the [earlier control](owner-watch.md#calibration-and-limits) produced a 160.171 ms gap **between owner checks**. Both controls verify the bytes read and recover their owner traces after server process loss.

### Reading the tables

[Client timing](pulse.md#reading-the-timing-tables) and [owner timing](owner-watch.md#reading-the-owner-data) use the same definitions as earlier runs. A slow command lasts at least 5 ms, including the time until a callback observes completion. A slow exchange lasts at least 5 ms from the later of scheduled arrival or completion of the previous reply. Its late GET followers are counted on the same connection. Wait sums their time blocked behind a previous reply.

The original Peak backlog column samples scheduled commands still incomplete at each second boundary. It can miss a spike that drains within a second. The [reconstruction](../ci/pulse_report.py) uses the known completion times of slow exchanges. Just before a recorded reply completes, every later request already due on that connection must also be unfinished. Take the earliest such recorded reply per connection, sum the counts across connections at the same instant, then take the maximum across those instants and the boundary samples. This is a lower bound. It can miss delays on connections without a recorded slow exchange. The tests compare the bound against exhaustive counts and check consistency with every boundary. This backlog includes requests still waiting on the client.

The final four tables in each run add target measurements.

1. Target gaps count whole intervals between visits of at least 250 µs intersecting the schedule or drain. Low CPU means that an upper bound on guest thread CPU was at most 10% of the interval. The poller refreshes the baseline after 50 µs and brackets a long interval from outside. All eight threads counts at least 5 continuous ms in common among the target, all four owner phases, both client workers and the observer. Poll phases include intentional waits.
2. Count the target intervals and common intervals of at least 5 ms starting during second 13 of the wall-clock minute, the band seen in [earlier controls](pulse.md). Compare with the largest count for any other second. The phase uses one wall-clock sample at the start of the client run.
3. For each slow NVMe command, compare its full lifetime with each target gap. The 5 ms column is a subset of the 250 µs column. An owner that checks often while the target is delayed can still see a long completion.
4. For each slow exchange, use only time **after send** and group by the largest continuous overlap with one target gap. A shared delay can coincide with several connections. These are timing associations. No command-to-socket identity is inferred.

The overlap calculations use only the scheduled five minutes, excluding drain. Short adjacent gaps do not add together. No slow sample is removed from latency results. An extra poller has overhead, and the second trial changes reporter placement as well as running later. Either run can be affected by VM scheduling or other work on the host.

## Shared reporter

[Recorded data](results/docker-cycle-targetwatch.jsonl)

| Worker | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Late GETs | Peak backlog | Peak queue | Client peak KiB, first → last | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 35,323.9 | 384.30 | 36,175.9 | 114 | 119,366 | 6,498 | 91 | 77,596 → 78,084 | 0 |

| Path | Server CPU | Proxy CPU | Client CPU | GET p50 µs | GET RTT p99 µs | Worst second p99 ms | Drain µs | Verified after restart |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 3.83 | 0.00 | 2.72 | 46.8 | 399.4 | 444.596 | 0.0 | 300,000 |

| Path | Clock gaps | Worker gaps | Shared gaps | Total shared ms | Slow exchanges | Late followers | Follower wait (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native | 78 | 97 / 93 | 59 | 632.02 | 548 / 327 / 2,477 | 2,224 / 4,587 / 55,963 | 236.44 / 884.31 / 7,417.38 |

| Path | Minute | Shared gap start (s) | Clock second | Shared gap (ms) | Sockets | Worst second | GET p99 then (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native | 1 | 20.785 | 13.566 | 16.29 | 20 | 21 | 300.941 |
| Native | 2 | 80.822 | 13.603 | 22.06 | 20 | 81 | 231.735 |
| Native | 3 | 140.933 | 13.715 | 16.54 | 20 | 141 | 272.630 |
| Native | 4 | 200.990 | 13.772 | 44.74 | 20 | 201 | 434.110 |
| Native | 5 | 260.823 | 13.605 | 18.34 | 20 | 261 | 444.596 |

| Path | Starts in second 13 | Most starts in another second | Late followers | Follower wait (s) | Overlapping windows | Late GETs elsewhere | Share of all GETs | Slow RTT floor elsewhere |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 1,472 | 267 | 33,372 | 6,370.93 | 10 | 62,988 | 1.54% | 10,016 |

| Owner | Advance | Inbox | Poll | Service | Low CPU | Slow R / W / F | With long check gap | Longest check gap (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 24 | 4 | 72 | 9 | 32 | 218 / 18 / 16 | 108 | 54.186 |
| 1 | 26 | 4 | 80 | 8 | 25 | 187 / 36 / 12 | 86 | 52.846 |
| 2 | 18 | 1 | 81 | 16 | 42 | 176 / 24 / 17 | 70 | 83.982 |
| 3 | 22 | 3 | 72 | 9 | 32 | 177 / 34 / 15 | 106 | 98.300 |

| Common interval | Count | Total ms | Longest ms |
|---|---:|---:|---:|
| Four owners | 73 | 732.510 | 54.298 |
| Both workers and observer | 59 | 632.022 | 44.735 |
| All seven | 49 | 511.998 | 44.735 |

| First overlap | Slow exchanges | Late GETs behind them | Wait (s) | Exchanges with a check gap |
|---|---:|---:|---:|---:|
| All seven | 454 | 1,823 | 126.246 | 430 |
| All owners | 238 | 6,726 | 1,610.798 | 160 |
| Any owner | 813 | 10,090 | 1,056.164 | 367 |
| Client only | 0 | 0 | 0.000 | 0 |
| No match | 1,847 | 44,135 | 5,744.930 | 18 |

| Slow commands in flight | Owners | Intervals | Total ms | Slow exchanges after send | Late GETs behind them |
|---|---|---:|---:|---:|---:|
| All | Any | 107 | 1,849.325 | 1,517 | 19,415 |
| All | All four | 67 | 882.730 | 977 | 11,009 |
| Check gaps below 5 ms | Any | 79 | 844.065 | 1,120 | 11,759 |
| Check gaps below 5 ms | All four | 29 | 215.653 | 474 | 3,539 |

| Reporter CPU | Largest boundary sample | Peak backlog at least | Time of bound (s) |
|---|---:|---:|---:|
| Shared | 6,498 | 6,981 | 261.039445 |

| Target gap | Intervals | Low CPU | Total ms | Longest ms |
|---|---:|---:|---:|---:|
| 250 µs to under 5 ms | 3,314 | 4 | 2,343.447 | 4.948 |
| At least 5 ms | 126 | 0 | 1,505.167 | 88.143 |
| All eight threads | 45 | — | 481.127 | 44.735 |

| Gaps ≥5 ms | Starts | In second 13 | Most starts in another second |
|---|---:|---:|---:|
| Target | 126 | 83 | 4 |
| All eight threads | 45 | 35 | 2 |

| Longest owner check gap | Slow NVMe commands | Target overlap ≥250 µs | Target overlap ≥5 ms |
|---|---:|---:|---:|
| Below 5 ms | 560 | 560 | 467 |
| At least 5 ms | 370 | 362 | 317 |

| Longest target overlap after send | Slow exchanges | Late GETs behind them | Wait (s) |
|---|---:|---:|---:|
| At least 5 ms | 1,210 | 11,774 | 1,081.752 |
| 250 µs to under 5 ms | 1,656 | 37,906 | 4,834.966 |
| Under 250 µs | 486 | 13,094 | 2,621.419 |

## Dedicated reporter

[Recorded data](results/docker-cycle-reportcpu.jsonl)

| Worker | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Late GETs | Peak backlog | Peak queue | Client peak KiB, first → last | Refused |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 3,911.7 | 179.04 | 4,325.4 | 150 | 102,531 | 27 | 101 | 77,612 → 78,764 | 0 |

| Path | Server CPU | Proxy CPU | Client CPU | GET p50 µs | GET RTT p99 µs | Worst second p99 ms | Drain µs | Verified after restart |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 3.80 | 0.00 | 2.71 | 46.5 | 366.6 | 290.456 | 0.0 | 300,000 |

| Path | Clock gaps | Worker gaps | Shared gaps | Total shared ms | Slow exchanges | Late followers | Follower wait (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native | 52 | 42 / 48 | 20 | 303.57 | 260 / 362 / 2,378 | 2,518 / 2,691 / 35,090 | 204.10 / 104.86 / 2,598.64 |

| Path | Minute | Shared gap start (s) | Clock second | Shared gap (ms) | Sockets | Worst second | GET p99 then (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native | 1 | 10.337 | 13.386 | 73.62 | 20 | 11 | 290.456 |
| Native | 2 | 70.386 | 13.435 | 11.14 | 20 | 71 | 84.935 |
| Native | 3 | 130.355 | 13.403 | 26.77 | 20 | 131 | 167.510 |
| Native | 4 | 190.358 | 13.407 | 13.02 | 20 | 191 | 222.560 |
| Native | 5 | 250.379 | 13.428 | 34.13 | 20 | 251 | 143.393 |

| Path | Starts in second 13 | Most starts in another second | Late followers | Follower wait (s) | Overlapping windows | Late GETs elsewhere | Share of all GETs | Slow RTT floor elsewhere |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 1,207 | 121 | 26,845 | 2,836.49 | 10 | 70,035 | 1.72% | 25,991 |

| Owner | Advance | Inbox | Poll | Service | Low CPU | Slow R / W / F | With long check gap | Longest check gap (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 14 | 2 | 50 | 8 | 22 | 131 / 20 / 7 | 45 | 71.669 |
| 1 | 12 | 1 | 52 | 6 | 28 | 133 / 21 / 7 | 55 | 91.386 |
| 2 | 13 | 2 | 52 | 6 | 28 | 131 / 15 / 5 | 42 | 35.689 |
| 3 | 13 | 1 | 51 | 7 | 21 | 121 / 15 / 11 | 65 | 75.743 |

| Common interval | Count | Total ms | Longest ms |
|---|---:|---:|---:|
| Four owners | 39 | 375.416 | 33.446 |
| Both workers and observer | 20 | 303.566 | 73.624 |
| All seven | 23 | 265.811 | 33.446 |

| First overlap | Slow exchanges | Late GETs behind them | Wait (s) | Exchanges with a check gap |
|---|---:|---:|---:|---:|
| All seven | 240 | 1,780 | 102.336 | 235 |
| All owners | 180 | 1,283 | 16.487 | 132 |
| Any owner | 970 | 13,370 | 1,115.557 | 262 |
| Client only | 0 | 0 | 0.000 | 0 |
| No match | 1,610 | 23,866 | 1,673.214 | 10 |

| Slow commands in flight | Owners | Intervals | Total ms | Slow exchanges after send | Late GETs behind them |
|---|---|---:|---:|---:|---:|
| All | Any | 85 | 1,134.999 | 1,289 | 10,534 |
| All | All four | 28 | 346.817 | 459 | 3,464 |
| Check gaps below 5 ms | Any | 66 | 576.341 | 1,008 | 8,970 |
| Check gaps below 5 ms | All four | 12 | 79.922 | 213 | 1,761 |

| Reporter CPU | Largest boundary sample | Peak backlog at least | Time of bound (s) |
|---|---:|---:|---:|
| 5 | 27 | 4,261 | 10.627723 |

| Target gap | Intervals | Low CPU | Total ms | Longest ms |
|---|---:|---:|---:|---:|
| 250 µs to under 5 ms | 2,271 | 7 | 1,900.881 | 4.967 |
| At least 5 ms | 72 | 0 | 763.753 | 50.129 |
| All eight threads | 21 | — | 239.960 | 33.203 |

| Gaps ≥5 ms | Starts | In second 13 | Most starts in another second |
|---|---:|---:|---:|
| Target | 72 | 33 | 3 |
| All eight threads | 21 | 18 | 1 |

| Longest owner check gap | Slow NVMe commands | Target overlap ≥250 µs | Target overlap ≥5 ms |
|---|---:|---:|---:|
| Below 5 ms | 410 | 410 | 301 |
| At least 5 ms | 207 | 204 | 167 |

| Longest target overlap after send | Slow exchanges | Late GETs behind them | Wait (s) |
|---|---:|---:|---:|
| At least 5 ms | 893 | 6,672 | 272.444 |
| 250 µs to under 5 ms | 1,683 | 31,046 | 2,617.341 |
| Under 250 µs | 424 | 2,581 | 17.809 |

## Reproduce

Use the [allocator image](allocator.md#reproduce) with twelve allowed CPUs, space for the 5 GiB RAM pool plus client and server memory, and a fresh output directory. Each test target runs in a disposable container with PCI disabled and an isolated Docker network. No ports are published.

```sh
set -eu
out=$(mktemp -d)
mkdir "$out/build"
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash /src/ci/stall.sh target-cal
for suite in targetwatch reportcpu
do
    bash ci/cycle_wire.sh "$out" "cycle-$suite"
    python3 -B ci/wire_report.py "--$suite" --results "$out/cycle-$suite.jsonl"
done
for log in "$out"/cycle-multidrive-*/client
do
    python3 -B tools/stream_check.py "$log"
done
```

Omit `--results` to regenerate the tables from the committed data. For a manually started streaming client, use `--poll-workers 2 --watch-cpu 7 --report-cpu 5` with an allowed mask of `5,7,10,11`. The client checks CPU availability before preloading. [The Linux socket test](../tests/watch_client.py) verifies the live thread masks on hosts with at least three allowed CPUs.
