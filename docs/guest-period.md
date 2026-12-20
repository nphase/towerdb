# When all four owners and both client workers go quiet

**Short and long pauses can happen without any storage workload on this machine.** In run 5, the four owners, two client workers and an independent busy thread all went at least 1 ms between progress marks together 31 times. All 4,684 GETs that reached the [original cloud run's p99 bin](ssd-waits.md) were due within the same two-second window. For 4,640 the previous reply on that connection had already cost at least 47.185920 ms. We can reproduce the long queue without injecting a single slow write.

This is evidence about the [later local slowdown](descriptor-timeline.md#the-later-slowdown) on Docker Desktop. Removing the shared quiet intervals in a [connection replay](#how-much-queueing-remains) reduced scheduled p99 from 125.174 to 48.955 ms. The original virtual SSD capture lacks these clocks. Its trigger remains unresolved. Use the independent checks below before attributing a burst to a server, storage or runtime change.

## Two kernels on one computer

The [driver](../ci/step_trial.py) keeps a native Linux server in the ARM64 Docker Desktop guest. The client runs in the guest or on macOS through a port published only on host loopback. Both use native mutual TLS, temporary credentials and AUTH. Moving the client changes scheduling, the TCP stack and the port forward together. Both kernels share the physical machine. The earlier [runtime comparison](desktop-path.md) used a proxy and one owner.

Each run starts with a new 64 MiB SPDK RAM namespace behind NVMe/TCP on guest CPU 1. Four owners on CPUs 2, 4, 6 and 8 use the 93% ring threshold, packed and scaled cleaning, asynchronous expiry and paced groups of up to eight SETs. Both durability flushes stay enabled. The value cache is off. There are no artificial holds.

After preload, two polling workers drive 20 persistent connections, one command outstanding per connection. Linux limits those workers to CPUs 10 and 11. macOS leaves them unpinned. Each 12-second schedule offers 16,000 commands/s, 85% GET and 15% SET, on 7,820 mixed-width keys up to 256 bytes with values up to 8 KiB. One in 16 SETs has a 100 ms expiry. The second half reverses the order of the first six conditions.

- **plain** uses the ordinary binaries with per-second counts and per-socket polling gaps.
- **steps** adds a test client and server recording gaps of at least 250 µs between consecutive worker marks and between owner phases. A server record for each command includes the expiry decision, handoffs, issue, I/O, result and reply times. An owner phase can include an intentional wait in the socket poll.
- **clock** also runs an independent busy observer on guest CPU 12. It never uses a database socket.

## Latency and recovery

GET p99 runs from scheduled arrival to verified reply. RTT starts at dispatch. Pending counts all commands still unfinished when the 12-second schedule ends. Drain is additional time to complete them. The last column counts GETs taking at least 250 µs. No run met the target. All writes succeeded.

| Run | Client | Recording | GET p99 ms | RTT p99 ms | Pending at 12 s | Drain ms | ≥250 µs |
|---:|---|---|---:|---:|---:|---:|---:|
| 1 | linux | plain | 0.589 | 0.467 | 0 | 0.000 | 4,601 |
| 2 | macos | plain | 267.125 | 6.078 | 3,935 | 265.910 | 163,196 |
| 3 | macos | steps | 787.481 | 6.398 | 10,961 | 782.953 | 163,200 |
| 4 | linux | steps | 0.554 | 0.445 | 0 | 0.000 | 3,995 |
| 5 | linux | clock | 125.174 | 0.845 | 0 | 0.000 | 12,731 |
| 6 | macos | clock | 1,883.242 | 7.078 | 26,301 | 1,894.474 | 163,200 |
| 7 | macos | clock | 1,816.134 | 7.086 | 23,751 | 1,915.234 | 163,200 |
| 8 | linux | clock | 0.910 | 0.756 | 3 | 0.585 | 15,901 |
| 9 | linux | steps | 0.954 | 0.801 | 2 | 0.050 | 16,646 |
| 10 | macos | steps | 3,128.951 | 7.520 | 44,649 | 3,128.773 | 163,200 |
| 11 | macos | plain | 2,107.638 | 7.127 | 28,048 | 2,130.882 | 163,200 |
| 12 | linux | plain | 0.824 | 0.642 | 1 | 0.014 | 7,611 |

After each trial the driver kills the server, leaves the RAM target up, reopens with the ordinary server and checks every key against the client ledger. The [12 runs](results/docker-steps.jsonl) completed 2,304,000 commands including 345,600 SETs and passed 93,840 checks. Two earlier [pilot runs](results/docker-steps-pilot.jsonl) bring the totals to 2,688,000 commands, 403,200 SETs and 109,480 checks. These are process restarts on volatile storage. See the [separate virtual SSD recovery results](remote-ssd.md).

We matched all 1,536,000 commands in the eight instrumented runs. For 60,656 GETs following a timed SET before replacement, the server's wall-clock decision agreed with the stored deadline and the observed hit or miss. The client alone left 49 decisions ambiguous. The [earlier expiry warning](publication-classes.md#recovery-and-expiry) did not recur here.

## Two timing predictions

The first unmodified control in the [earlier replay](descriptor-timeline.md) suggested a period near 21.33 ms. Group late reads less than 5 ms apart by scheduled time and take the slowest read in each group. Of 380 consecutive peak separations, 368 were within 20 arrival slots of 341 slots. The pilot gave a second phase estimate about 1,940 s later.

1. Before the 12 trials, [fix the short period](../ci/guest_period.py) at 64/3 ms on the guest monotonic clock. Use a phase of 12.569 ms at the pilot origin, advancing by 1.15 µs per second. Count from 750 µs before the predicted mark to 1,250 µs after it, excluding the right edge. The window covers about 9.38% of the time.
2. Keep the [earlier minute reference](phase-controls.md) of 1,172,916 guest seconds plus multiples of 60. After examining run 5, use one second on either side to include the backlog. This wider window is descriptive for the server runs. Both windows were fixed before the three CPU-only checks.

The [independent check](results/docker-step-controls.jsonl) samples four busy workers on CPUs 2, 4, 6 and 8 for 12 seconds centered on each predicted minute. It runs in an isolated container with networking disabled, with no TowerDB or storage workload. Each worker records every gap of at least 250 µs. Count the start of each gap, so simultaneous gaps on different CPUs count separately. The last two columns intersect all four intervals, keeping overlaps of at least 250 µs.

| Center s | Gaps ≥250 µs | Predicted outside minute | Gaps ≥2 ms in minute band | Four-way overlaps | Longest ms |
|---:|---:|---:|---:|---:|---:|
| 1220376 | 2,399 | 1,011 / 1,018 | 154 / 154 | 356 | 11.585 |
| 1220436 | 1,155 | 823 / 823 | 28 / 28 | 67 | 5.725 |
| 1220496 | 1,133 | 573 / 574 | 70 / 70 | 136 | 29.316 |

All 252 gaps lasting at least 2 ms began inside the minute windows. Outside those windows the short prediction caught 2,407 out of 2,415 gaps. Guest throttling counters did not move. The samples enclosing the long gaps recorded six thread switches in total. Only one gap had a thread CPU upper bound of 20% or less of its duration. Linux CPU accounting alone cannot establish that the thread made useful progress or explain why the samples stopped.

The retained per-worker tuples are start offset from center, gap duration, enclosing elapsed time, enclosing thread CPU time (all in ns), voluntary switches and involuntary switches. Hashes identify the source recordings. The recorded clock origins describe this VM session. Recalibrate on a new guest before testing a timing hypothesis.

## Which reads missed their deadline?

For the four traced Linux schedules, classify each GET by its **scheduled arrival**, first by the minute window, then by the short prediction, then everything remaining. Each cell gives late reads / reads. All 652,800 GETs remain in the main results. macOS timestamps never enter a comparison with an absolute guest clock.

| Run | Minute | Short period | Remaining | Short p99 µs | Remaining p99 µs |
|---:|---:|---:|---:|---:|---:|
| 4 | 0 / 0 | 3,913 / 15,313 | 82 / 147,887 | 804.9 | 63.4 |
| 5 | 8,432 / 27,200 | 3,899 / 12,747 | 400 / 123,253 | 853.0 | 83.8 |
| 8 | 382 / 2,374 | 5,896 / 15,070 | 9,623 / 145,756 | 1,286.1 | 692.2 |
| 9 | 0 / 0 | 6,354 / 15,311 | 10,292 / 147,889 | 1,241.1 | 777.2 |

Of 49,273 late GETs, 8,814 were in the minute windows and 20,062 more in the short windows. The remaining 20,397 include **19,915 in runs 8 and 9**. The two timing patterns explain only part of the repeat.

For each remaining late GET, count the first stage in which the elapsed time since scheduled arrival reached 250 µs. The last column independently counts I/O intervals at least 250 µs long and overlaps the other counts.

| Run | Prior | Dispatch | Admission | Inbound | Queue | Prepare | I/O | Result | Reply | I/O alone ≥250 µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 | 2 | 17 | 7 | 4 | 0 | 0 | 19 | 2 | 31 | 8 |
| 5 | 144 | 32 | 40 | 28 | 8 | 1 | 79 | 2 | 66 | 53 |
| 8 | 495 | 172 | 1,159 | 748 | 201 | 63 | 3,631 | 108 | 3,046 | 2,088 |
| 9 | 722 | 116 | 1,310 | 751 | 264 | 66 | 3,794 | 121 | 3,148 | 2,360 |

Prior ends at the previous verified reply or the due time, whichever is later. Dispatch ends at the client's send marker. Admission covers the trip through server admission. Inbound ends on owner dequeue, or at admission for a local owner. Queue ends at issue. Prepare ends when read submission returns, I/O ends when the owner starts processing the completed read and result ends at reply readiness. An inline GET ends prepare at readiness with zero I/O and result time. Reply includes returning the result to the connection owner, sending it and the client verifying it.

In runs 8 and 9, 7,425 reads crossed the deadline while the owner was waiting for or processing a read. Across **all** late reads outside the windows in those two runs, the I/O interval alone took at least 250 µs in 4,448 cases. The last column also includes reads that had already missed the deadline before submission. Another 6,194 first crossed after the result was ready.

## Did the owner check for a completion?

A request records the end of submission and the start of [processing the completed read](../src/reactor.hpp). The [NVMe queue](../src/nvme.cpp) samples earlier on both ends, just before submission and inside the completion callback. A reactor can process other work between the callback and consuming a result. The request interval therefore cannot by itself establish the duration of a device command.

For each I/O crossing, look for a read lasting at least 250 µs on that owner whose start falls between the end of the expiry decision sample and the end of submission, inclusive. The fixture has neither shared GETs nor a value cache. Classify no candidates separately. Treat multiple candidates or a callback outside the request's I/O interval as ambiguous. A unique candidate establishes timing overlap. It has no request ID and other work can make progress while a GET waits for a slot.

The three gap columns classify the longest interval between [poll starts](../src/progress_trace.hpp), including the intervals from command start to the first poll and from the last poll to the callback. **In long gap** is the subset whose deadline fell within that longest gap when it lasted at least 250 µs.

| Run | No slow read | Ambiguous | Gap <50 µs | 50 to <250 µs | ≥250 µs | In long gap | Release | Handoff | Send | Verification | In long client gap |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 | 16 | 0 | 3 | 0 | 0 | 0 | 2 | 8 | 12 | 9 | 0 |
| 5 | 37 | 0 | 17 | 13 | 12 | 8 | 2 | 11 | 20 | 33 | 8 |
| 8 | 1,947 | 0 | 865 | 559 | 260 | 213 | 181 | 874 | 1,101 | 890 | 193 |
| 9 | 2,039 | 0 | 814 | 654 | 287 | 226 | 180 | 903 | 1,198 | 867 | 167 |

Of those 7,425 crossings, **3,986 had no slow read in the submission window**. The other 3,439 had one candidate each, with its callback at or after the deadline. In 1,679 cases every measured gap was under 50 µs. Just 439 deadlines fell in a longest poll gap of at least 250 µs. Shorter gaps still matter when a request has spent most of its budget before I/O. The [next experiment](read-timing.md#matching-commands-and-polls) matched each issued GET to a target execution interval and the initiator's actual poll history.

For reply crossings, the last four disjoint stages end when the owner releases the result, the connection owner receives it, the server records the send and the client verifies the reply. A local owner bypasses the first two. Of 6,194 reply crossings in runs 8 and 9, 1,777 occurred in the handoff and 1,757 after the send marker. The server can record a send after the client reads the bytes. This happened at or after verification for 834 replies, so the send stage is an upper bound on the time until bytes were handed to the socket. The final column independently checks whether the deadline fell in the client's longest interval between socket checks, counting only gaps of at least 250 µs. There were 360 such cases across the two runs.

## What drove the slowest one percent?

Each timing column is a **mean in µs for the same 1,632 slowest scheduled GETs per run**. The first three add to mean scheduled latency before rounding. Server admission to ready is part of the round trip, matched by connection and sequence. The last two columns cover the whole run and count worker intervals of at least 250 µs and the subset whose enclosing thread CPU time was at most 20% of elapsed time.

| Run | Previous reply | Other dispatch | Round trip | Server admission to ready | Worker steps | Low CPU bound |
|---:|---:|---:|---:|---:|---:|---:|
| 3 | 834,786.5 | 19.0 | 1,209.9 | 91.6 | 531 | 444 |
| 4 | 11.5 | 166.4 | 524.5 | 202.4 | 365 | 0 |
| 5 | 135,545.5 | 81.8 | 925.0 | 532.0 | 835 | 3 |
| 6 | 1,910,247.9 | 16.2 | 1,235.8 | 99.1 | 510 | 417 |
| 7 | 1,870,746.6 | 18.9 | 1,486.1 | 101.2 | 469 | 405 |
| 8 | 249.0 | 180.2 | 907.0 | 497.5 | 726 | 0 |
| 9 | 718.5 | 119.0 | 926.4 | 584.6 | 699 | 0 |
| 10 | 3,155,142.6 | 17.8 | 1,222.5 | 92.8 | 894 | 780 |

Run 5 had 33 shared gaps of at least 1 ms across both Linux workers and all four owners. Of those, 31 overlapped the spare CPU for at least 1 ms, all within the minute window. The longest seven-way overlap was 9.962 ms, with no request admission, issue, result-ready or send marker inside. These observations establish a shared loss of recorded progress. They cannot identify a host scheduler event. A busy observer also changes CPU demand.

On macOS, 638,701 of the 639,155 GETs reaching 47.185920 ms had waited at least that long for the previous reply. Prior replies accounted for 99.93% of elapsed time across the slowest percent in the four traces. The worker CPU bound was low in 2,046 of 2,404 long steps, compared with three of 2,625 in Linux. Moving off the guest kernel added a major source of queueing. It did not isolate the network cost. Repeat on physically separate hosts with an independent trace of target service and both clients' polling gaps.

## How much queueing remains?

Intersect the four owner phase intervals with gaps between marks on both client workers. For the strictest check also require a gap on the spare CPU. Drop any overlap with an interior client dispatch, client completion or recorded server milestone from admission through the send marker. The [summaries](results/docker-steps.jsonl) retain the accepted intervals on the guest clock. In run 5, 119 of the 125 seven-way overlaps qualified, including 30 of the 31 lasting at least 1 ms. Together the 119 intervals covered 125.961 ms.

Use the [serial connection replay](lane-replay.md#what-changes-in-the-replay) with the original arrivals. On each lane an exchange starts at the later of its scheduled arrival and the previous recorded completion. Shorten it by the overlap of that service interval with the accepted gaps. Recompute the backlog in order for GET and SET, never moving a command ahead of schedule. A shared gap can affect many lanes. Each lane counts it at most once. With no gaps removed every completion must match exactly.

| Run 5 replay | Gaps removed | Scheduled GET p99 ms | GETs ≥47.185920 ms | GETs ≥250 µs |
|---|---:|---:|---:|---:|
| Unchanged | 0 | 125.174 | 4,684 | 12,731 |
| Seven threads, ≥1 ms | 30 | 66.322 | 2,896 | 11,622 |
| Seven threads, ≥250 µs | 119 | 48.955 | 1,806 | 11,204 |
| Six threads, ≥250 µs | 149 | 47.841 | 1,698 | 11,144 |

The model removes only measured intersections. It freezes all other work, including any congestion a pause could have created in the server or target. It cannot predict how a fresh execution would respond. Applying the six-thread calculation to runs 4, 8 and 9 left p99 at 539, 872 and 931 µs respectively. This still misses the goal in each case.

## Reproduce

Verify the committed summaries and regenerate all tables without Docker.

```sh
python3 -B ci/step_report.py --results docs/results/docker-steps.jsonl
python3 -B ci/step_report.py --pilot --results docs/results/docker-steps-pilot.jsonl
python3 -B ci/step_control.py --results docs/results/docker-step-controls.jsonl
python3 -B tests/step_results.py
```

For a new capture, follow the [desktop build instructions](desktop-path.md#reproduce) with at least 13 guest CPUs. Add `latency_steps` to the macOS targets and `latency_steps towerd_steps` to the Linux targets. Use a new private output directory containing only the Linux build. The helper publishes one ephemeral TLS listener on host loopback and removes its temporary credentials. Keep the full captures private.

```sh
python3 -B ci/step_trial.py "$out/linux" "$out/pilot" --pilot
python3 -B ci/step_report.py --collect "$out/pilot" --pilot > "$out/pilot.jsonl"
python3 -B ci/step_trial.py "$out/linux" "$out/series"
python3 -B ci/step_report.py --collect "$out/series" > "$out/series.jsonl"
docker run --rm --network none -v "$PWD:/src:ro" towerdb-allocator \
  python3 -B /src/ci/guest_period.py --count 3 > "$out/clocks.log"
python3 -B ci/step_control.py --collect "$out/clocks.log" > "$out/clocks.jsonl"
```

## Check another client log

Use the ordinary client and a fresh, empty test database. This example preloads and overwrites test data. The [arrival log](server.md) requires no server tracing. For TLS put `--tls HOST CA CERT KEY` before the port and use the benchmark credentials.

```sh
./build/latency --trace-arrivals --churn-ms 100 --windows-gaps --poll-workers 2 6380 20 16000 12 7820 > client.log
python3 -B tools/arrival_period.py client.log --period-us 64000/3 --window-us 2000
```

The [client-only tool](../tools/arrival_period.py) also accepts complete `--trace-requests` logs from paired client and server tracing, including the instrumented client above. It uses only relative times. Specify a candidate period and width before inspecting the test portion. The first two seconds select the start of the half-open circular band that contains the most late GETs. The remaining arrivals test that fixed band. This independent method does not use a guest clock origin, drift or the minute prediction.

```sh
python3 -B tools/arrival_period.py "$out/series/cycle-steps-4-linux-steps/client" \
  --period-us 64000/3 --window-us 2000 --train-seconds 2
```

For run 4 this selected 12,756 of 136,000 test GETs, capturing 3,234 of 3,293 misses. Scheduled p99 inside was 800.8 µs and outside was 63.6 µs. In run 5 the same method missed 7,148 of 11,750 late GETs. Use this as a test of a particular timing pattern. Never discard the matched requests from an acceptance run.
