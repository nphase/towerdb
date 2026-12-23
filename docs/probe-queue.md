# Can an uncached GET start during a SET check?

See [reading past a blocked request](probe-scan.md) for the separate bounded search during verification, its interruption tests and the deadline tradeoff.

**A read at the front of the queue can use a spare slot while the owner verifies an overwrite.** The option stays experimental. An independent read may finish sooner, but a slow read can hold up the SET. The new policy never relaxes the durability barriers.

The measurements here use the default rule that all GET storage reads finish before SET staging. A [separate experiment](publish-gets.md) relaxes this rule for verified ring overwrites of unrelated keys.

## What was waiting

In the [four remote virtual SSD traces](descriptor-rotation.md), **48,009 of 471,313** asynchronous SET checks began with at least one potentially independent GET waiting at the front of the owner's queue. The earlier [overlap analysis](overwrite-cache.md#evidence-from-the-virtual-ssd) includes reads arriving later. Here the question is what was already waiting when the old record read began.

| Descriptor pages | SET checks | With a candidate | GETs waiting | Candidates | Wait during check, s | Candidate share, s |
|---:|---:|---:|---:|---:|---:|---:|
| 2 | 116,242 | 12,055 | 15,616 | 13,826 | 2.419 | 2.141 |
| 512 | 119,425 | 11,816 | 14,384 | 13,353 | 2.204 | 2.048 |
| 512 | 119,524 | 12,078 | 14,630 | 13,590 | 2.234 | 2.075 |
| 2 | 116,122 | 12,060 | 15,631 | 13,876 | 2.407 | 2.137 |

The [analyzer](../ci/probe_queue.py) verifies the original recording digest and reconstructs each owner separately. Arrival means local admission or dequeue on the destination core. At each probe start, keep commands that have arrived and have yet to issue. Count consecutive GETs in arrival order, stopping at a SET, the key being overwritten or seven candidates at depth eight. All timestamps use the server clock. The workload contains only GET and SET.

For each waiting GET, count time from probe submission until the earlier of GET issue and probe completion. A read waiting across several probes appears once for each, and intervals from different readers add together. The [per-owner counts](results/gce-probe-queue.jsonl) show **8.401 cumulative seconds** across 54,645 candidates. The estimates cannot reconstruct free slots, turn budgets or expired maintenance timers. They do not predict the number of reads that will actually move or how quickly they will finish. The [47 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) predates these server recordings.

## Admission rules

Enable `--resume-gets probes` with `--async-probes --async-reclaim --work-budgets` on a [durable SPDK ring reactor](server.md#optional-listener-rotation). This mode includes the behavior of `queued`. The previous modes and the default are unchanged. Both native and Seastar use the [same reactor](../src/reactor.hpp).

1. A newly arriving independent GET could already start while a SET was verifying the old key. Previously a GET waiting behind that SET could miss this window. Now the owner can also take a GET at the front of the queue. It stops at a mutation, a query, a GET on the changing key, a completed leader check or a pending maintenance turn.
2. Reserve the highest slot for the leader. Charge earlier reads, even completed ones in the same batch, and reserved follower checks. Queued GETs consume the remaining allowance, including inline answers and misses. All issued GETs still use the same four per-pass credits. The owner never moves a checked follower or searches past a blocked head.
3. No mutation can start until all reads and required checks finish. The SET still waits for the data write, flush, commit descriptor and final flush before acknowledgment. A disconnected writer can lose its reply while the accepted write completes.
4. INFO reports the mode in `queued_probe_gets`. With it enabled, `ring_queued_probe_gets` counts reads admitted from the queue during probes and `ring_queued_probe_reads` counts the subset submitted to storage. The latter is included in `gets_during_probe`. Multiple owners use the `reactor_I_` prefix for the counters.

The [deterministic tests](../tests/probe_queue.cpp) exercise both completion orders, outstanding reads from a previous batch, detach, binary 256-byte keys, 8 KiB values, expiry at staging, a pending maintenance deadline, query and group barriers, the four-read pass limit, a depth of two, damaged and short reads and eight failure points during publication. They check the value after a cold reopen.

## Controlled delivery and cold recovery

The [socket test](../tests/runtime_probe_queue.py) used a fresh RAM target for each owner count and a 120 **ms** delay for every storage read. A first GET held a slot. Separate connections queued SET for that key, GET for another key and GET for the changing key. The writer also pipelined a GET after SET. With two owners, the connections belonged to owner 1 and both keys belonged to owner 0. Keys were 256 bytes and values 8 KiB. No value cache was configured.

| Runtime | Owners | Time to independent GET with queued, ms | Time with probes, ms |
|---|---:|---:|---:|
| Native | 1 | 362.750 | 240.384 |
| Seastar | 1 | 360.729 | 241.580 |
| Native | 2 | 360.805 and 398.589 | 240.986 and 241.065 |

[Recorded rows](results/docker-probe-queue-order.txt) give the owner count, runtime, policy, three times in nanoseconds since the initial GET and the count of GET submissions during the probe. The times mark the initial reply, the independent reply and verification of all replies. All four enabled runs submitted one queued read during verification. The four controls submitted none. The earlier GET got the old value and both later GETs of the changing key got the new value. The server was killed after each sequence. Eight cold reopens verified the last acknowledged pair. The final images for one and two owners were also [exported and verified offline](results/docker-probe-queue-recovery.txt). The target stayed powered. Seastar used its POSIX timer fallback without real-time scheduling and reported a 67 ms stall in both arms. These deliberately delayed observations test ordering and overlap.

## Scheduled 85/15 workload

The [runner](../ci/group_probe_trial.py) used a fresh 64 MiB SPDK NVMe/TCP RAM target per trial. Each minute scheduled 16,000 commands per second over 20 persistent mutual TLS connections with AUTH. The client verified 816,000 GETs and 144,000 SETs per minute. The 7,820 mixed-width records included keys up to 256 bytes and values of 1, 4 and 8 KiB. Some writes requested PX 100. The log used packing, active expiry, depth eight, a 93% cleaning trigger, durable groups of up to eight and asynchronous overwrite checks on plain SETs. Both the value cache and the exact key cache were off. There were no early or grouped probes.

The target ran on CPU 1, four native owners on CPUs 2, 4, 6 and 8, clock sampling on CPU 9 and client workers on CPUs 10 and 11. All shared a Linux VM on a laptop. The [initial series](results/docker-probe-queue.jsonl) used four trials with a 120 µs delay on all storage reads, including cleaning, followed by four without added delay. There was no artificial write delay. A test build on the host overlapped part of the first delayed series. The [repeat](results/docker-probe-queue-repeat.jsonl) used the same binaries and order with the read delay, without running any builds concurrently.

GET and SET p99 begin at scheduled arrival. GET round-trip time starts at dispatch. **No prior wait** is the [replayed GET p99](queue-origins.md#what-changes-in-replay) if the connection did not have to wait for the preceding reply. The original service duration and other dispatch costs stay fixed. A GET is late at 250 µs or more. A second misses if more than 1% of its scheduled reads are late. The two count columns refer only to GETs taken from the queue during an outstanding SET check.

### Initial series

| Added delay | Policy | Queued GETs started | Of which read storage | GET p99 ms | RTT p99 µs | No prior wait µs | SET p99 ms | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 120 µs | Queued | 0 | 0 | 390.595 | 1,288.2 | 1,413.1 | 391.643 | 138,512 | 60 |
| 120 µs | Probes | 29,553 | 27,915 | 2,415.919 | 5,767.2 | 5,873.7 | 2,415.919 | 388,065 | 60 |
| 120 µs | Probes | 27,602 | 26,105 | 2,512.388 | 4,489.2 | 4,595.7 | 2,512.388 | 339,107 | 60 |
| 120 µs | Queued | 0 | 0 | 11,626.611 | 4,333.6 | 4,456.4 | 11,626.611 | 292,013 | 60 |
| None | Queued | 0 | 0 | 575.668 | 1,632.3 | 1,810.4 | 576.717 | 141,737 | 60 |
| None | Probes | 8,870 | 8,359 | 389.546 | 2,244.6 | 2,416.6 | 390.070 | 156,090 | 60 |
| None | Probes | 7,609 | 7,218 | 829.424 | 1,890.3 | 2,072.6 | 830.472 | 142,110 | 60 |
| None | Queued | 0 | 0 | 991.953 | 3,731.5 | 3,936.3 | 991.953 | 247,798 | 60 |

| Run | Peak due | Peak second | Due at end | Drain ms | Peak GET wait ms | Earlier commands | Longest earlier service ms | Largest sampler gap ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5,499 | 15 | 1 | 0.111 | 590.980 | 88 | 201.669 | 112.192 |
| 2 | 35,241 | 57 | 32,542 | 1,766.602 | 2,711.617 | 11,953 | 287.302 | 147.503 |
| 3 | 40,976 | 8 | 32 | 3.147 | 2,792.895 | 4,175 | 188.903 | 197.433 |
| 4 | 80,228 | 60 | 80,228 | 10,476.247 | 11,788.003 | 1,642 | 1,002.906 | 737.020 |
| 5 | 9,387 | 38 | 1 | 0.017 | 868.685 | 390 | 197.929 | 186.654 |
| 6 | 3,165 | 33 | 0 | 0.000 | 656.257 | 71 | 213.661 | 111.645 |
| 7 | 13,594 | 28 | 11 | 0.330 | 968.014 | 424 | 360.466 | 130.184 |
| 8 | 17,728 | 22 | 1 | 0.070 | 1,181.011 | 118 | 321.655 | 121.583 |

The backlog table uses one-second boundaries. Peak due counts scheduled commands still incomplete at the worst boundary. Due at end counts those still outstanding at the 60-second deadline. Drain measures time from that deadline until the last reply. The next three columns describe the GET with the longest wait for an earlier reply, its number of predecessors since the connection was last caught up, and the longest service among them from connection availability through reply verification. This GET can fall in a different second than peak backlog. The gap column measures the largest observed interval between samples on a separate CPU that requests a 5 ms sleep.

The two delayed pairs favored opposite policies on GET p99. In the first pair, the new policy reached 2.416 s compared with 0.391 s in the control. The reverse pair measured 2.512 s with it enabled and 11.627 s in the control. Both enabled runs missed the deadline on more reads than their paired controls. Without added delay, scheduled p99 improved in both pairs, but in run 6 there were more late reads than in run 5.

- In run 2, the peak backlog was 35,241 at second 57. At the end, 32,542 were still outstanding. They drained in 1.767 s.
- In run 3, 40,976 were outstanding at second 8. Only 32 were outstanding at the end.
- In run 4, the backlog reached 80,228 at second 60 and took another 10.476 s to drain. The GET with the longest wait spent 11.788 s waiting for earlier replies. The queue began with a GET due at 53.660 s. The longest earlier service was a SET that took 1.003 s. The backlog required delays across multiple commands. At least 99.99% of cumulative GET dispatch delay in runs 2, 3 and 4 was waiting for earlier replies.

The separate sampler also had long gaps in both modes. These timings do not identify a particular process or device as the cause. The local observation shows how a queue can grow much larger than one exchange. It cannot explain what first stopped progress during the original remote incident.

### Repeat with the 120 µs read delay

| Added delay | Policy | Queued GETs started | Of which read storage | GET p99 ms | RTT p99 µs | No prior wait µs | SET p99 ms | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 120 µs | Queued | 0 | 0 | 6,996.099 | 6,422.5 | 6,570.0 | 7,004.488 | 648,848 | 60 |
| 120 µs | Probes | 22,079 | 20,870 | 249.561 | 2,207.7 | 2,351.1 | 250.610 | 253,055 | 60 |
| 120 µs | Probes | 21,719 | 20,511 | 448.266 | 2,310.1 | 2,424.8 | 449.839 | 241,005 | 60 |
| 120 µs | Queued | 0 | 0 | 558.891 | 2,236.4 | 2,351.1 | 557.842 | 238,222 | 60 |

| Run | Peak due | Peak second | Due at end | Drain ms | Peak GET wait ms | Earlier commands | Longest earlier service ms | Largest sampler gap ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 110,829 | 32 | 17 | 1.350 | 7,593.437 | 9,370 | 882.361 | 387.330 |
| 2 | 6,190 | 19 | 1 | 0.170 | 431.827 | 251 | 83.072 | 56.605 |
| 3 | 7,982 | 14 | 3 | 0.346 | 555.320 | 362 | 107.834 | 107.126 |
| 4 | 10,780 | 9 | 4 | 0.237 | 765.200 | 76 | 214.346 | 150.549 |

The enabled policy had lower scheduled p99 in both repeated pairs. In the reverse pair it had **more late GETs** and a higher p99 even after removing all previous-reply waiting (2,425 vs 2,351 µs). The repeat's first control lost ground until 110,829 commands were outstanding, then nearly caught up. Its longest clock sampling gap was 387 ms. This happened without a concurrent build.

Across the six enabled minutes the server resumed **117,432 queued GETs**, including **110,978** device reads. Scheduled GET p99 was lower in five of six pairs, yet only two pairs had fewer deadline misses. No second of the 720 met the 250 µs target. The variation in the control alone is too large to recommend a production change. Keep measuring GET service, time waiting on the same connection and the SET cost on an independent client and physical storage.

The twelve completed runs used identical client and server binaries. All **11,520,000 commands** succeeded. After each server kill a cold server with the option off checked 7,820 expected values and expiries against the client ledger. All **93,840 checks** passed. These are repeated fixtures on powered RAM. They do not establish physical SSD power-loss durability.

### An interrupted control and a clock change

The first attempt at the repeat ended during its initial `queued` control. At connection 5, sequence 14,094, the client expected version 280,325 of key 1,504. It received nil before its lower limit for PX 100. The [capture](results/docker-probe-queue-expiry.json) retains the error fields and nearby independent clock samples relative to the SET send. The [checker](../ci/probe_expiry.py) confirms the SET and GET address the same key with no intervening write. This attempt has no final client ledger or recovery evidence. It is excluded from all completed-run figures.

- **97.618 ms** passed on the steady clock from sending SET to receiving the GET reply. From the SET acknowledgment to sending GET it was **96.876 ms**. The client measured **101 whole milliseconds** on the wall clock. It samples this clock just after the SET send timestamp and again when reporting the error.
- The [sampler](../ci/group_probe_trial.py) on a separate CPU brackets each wall reading with two steady timestamps. Both endpoints of the relevant sample pair are guaranteed to fall after acknowledgment and before GET send. In that interval, the wall clock gained **at least 2.945 ms** relative to the steady clock. The bounds use the latest possible SET acknowledgment and earliest possible GET send. This is a measurement during the failed request, unlike the [earlier observation on a later workload](independent-gets.md#clock-samples-and-expiry).
- The server evaluates expiry in whole wall-clock milliseconds. The [client](../tools/mixed_records.hpp) flags nil before 99 ms of steady time on the assumption the clock offset is stable. That assumption failed here. The exact server wall readings were not recorded. The storage process shut down before we could inspect that image.

The [controlled replay](../tests/expiry_replay.cpp) uses the actual 8-byte key, 1 KiB value, version and client intervals. It estimates the starting clock phase from the last sample before SET, assuming constant offset until send. Allocate half the remaining 741,749 ns of client time to each exchange. Sample both server timestamps halfway through their exchanges. The [replay results](results/docker-probe-queue-replay.txt) show that adding the observed offset change gives 100 server milliseconds and the same client error. With a stable offset the record is live. In the alternate chronology, allocate three quarters to SET, stage 500 µs after send and issue GET at its send time. With the same jump the server sees only 99 milliseconds. The record is live again. All four simulations recovered the exact value and deadline. This establishes a possible explanation and leaves the original server decision unproven.

The threshold remains unchanged. On future client errors and timeouts in this local runner, the harness stops the writer, exports committed pages to new files and checks each owner before releasing the RAM target. This retains evidence of the committed state, subject to successful export. [A separate diagnostic build](expiry-decisions.md) now records the owner’s clock samples and decision alongside the committed image. Two deliberate interruptions tested the capture. The original owner readings remain unknown.

## Reproduce

Use the [isolated Docker setup](allocator.md#reproduce) with SPDK, Seastar, private loopback networking and 12 logical CPUs. These tests use private RAM targets. From the writable build directory with a fresh output directory mounted at `/out`, run the first series and socket tests separately.

```sh
TOWER_QUEUE_ORIGINS=1 bash /src/ci/stall.sh probe-queue-delay
TOWER_QUEUE_ORIGINS=1 bash /src/ci/stall.sh probe-queue
python3 -B /src/ci/queue_trial_report.py --probe-queue both --collect /out > /out/series.jsonl
python3 -B /src/ci/queue_trial_report.py --probe-queue both --results /out/series.jsonl --logs /out
bash /src/ci/stall.sh runtime-probe-queue > /out/order.log
grep '^PROBE_QUEUE ' /out/order.log > /out/order.txt
```

With a fresh output mount and the same binaries, repeat the four delayed runs without any simultaneous builds.

```sh
TOWER_QUEUE_ORIGINS=1 bash /src/ci/stall.sh probe-queue-delay
python3 -B /src/ci/queue_trial_report.py --probe-queue delay --collect /out > /out/repeat.jsonl
python3 -B /src/ci/queue_trial_report.py --probe-queue delay --results /out/repeat.jsonl --logs /out
```

From the repository root, verify the saved summaries, the recomputed candidate counts on synthetic timelines and the per-owner counters. The [test](../tests/probe_queue_results.py) also checks uniqueness of every client log and identity of both binaries across the two series.

```sh
python3 -B ci/probe_queue.py --results docs/results/gce-probe-queue.jsonl
cmake --build build --target probe_queue_tests expiry_replay
./build/probe_queue_tests
python3 -B ci/probe_expiry.py --results docs/results/docker-probe-queue-expiry.json
./build/expiry_replay interrupted 563097 97617957 96876208 2945028
python3 -B tests/probe_queue_results.py ./build/expiry_replay
# Optional, with each original server requests.bin under its trial directory
python3 -B ci/probe_queue.py --collect "$TRACE_ROOT" > /tmp/probe-queue.jsonl
cmp /tmp/probe-queue.jsonl docs/results/gce-probe-queue.jsonl
```
