# Can a SET check the old value while a GET is still reading?

**Yes. Keep `--early-probes` experimental.** In a controlled test, an earlier GET, a durable SET and a subsequent GET of the same key needed three storage reads. Starting the first two together saved one read interval in both the native and Seastar runtimes. The index update and both durability barriers still followed the earlier read. Read overlap alone did not get the mixed workload under 250 µs.

The measurements here use the default rule that all GET storage reads finish before SET staging. A [separate experiment](publish-gets.md) relaxes this rule for verified ring overwrites of unrelated keys.

## Why try it

In the [four traced virtual SSD runs](descriptor-rotation.md), **184,522 of 471,313** asynchronous overwrite checks reached their owner while at least one GET had a storage read outstanding. The [server traces](results/gce-probe-overlap.jsonl) cover 3,137,709 GET storage reads and use a single server clock. They predate this change. The original [47 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) has no comparable trace.

| Trial | Descriptor pages | Checks | GET outstanding | Time in owner queue, s | Checking old record, s | Possible overlap, s |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2 | 116,242 | 46,082 | 30.018 | 18.037 | 3.178 |
| 2 | 512 | 119,425 | 46,198 | 23.116 | 18.390 | 3.131 |
| 5 | 512 | 119,524 | 46,640 | 23.402 | 18.415 | 3.177 |
| 6 | 2 | 116,122 | 45,602 | 29.773 | 17.943 | 3.111 |

For each SET with a recorded probe, start at dequeue on the storage owner, or admission for a local request. Identify all GETs submitted on that owner by then. Take the latest observed data completion among them, allowing completions to arrive out of order. Count positive remaining time up to the smaller of the SET's queue duration and its measured probe duration. The [analyzer](../ci/early_probe_report.py) checks raw trace digests, request ordering and per-owner read counts. The [tests](../tests/early_probes.py) cross-check the interval calculation against direct enumeration.

This calculation keeps measured durations fixed and ignores slot and ordering constraints. It adds time separately for each SET, even when intervals overlap. **12.597 cumulative seconds** over four minutes is an opportunity estimate for the checks already delayed behind reads. It cannot predict a change in client p99.

## Ordering and scheduling

The [reactor](../src/reactor.hpp) requires `--async-probes --work-budgets` and the existing durable SPDK settings. The option defaults off. Both reactors use the same code. No new read slots, persistent data or background threads are required.

1. Only a SET at the head of the queue can start, either just after arrival or when the queue resumes. The owner needs a group credit, no active writer or publication, no pending maintenance turn and no foreground space pressure. The command must qualify for an ordinary overwrite probe. Conditional and multi-key writes stay on their original path.
2. Foreground GETs take free slots from the bottom. Count every submitted GET since the most recent empty batch, including completed reads. If that count has reached the configured depth, wait. Otherwise the highest slot is still free. Charge the group credit and use that slot for the leader. Carry the entire earlier count into the allowance for [independent reads and follower probes](probes.md#parallel-checks-for-queued-overwrites), even if some lower slots are now free.
3. Validate the entire candidate including checksum and key. A cached check retains just the verified address. A fingerprint collision takes the regular lookup. Keep the writer pending until both the check and **all** earlier and admitted GETs have finished. Hold subsequent reads of the changing key. Keep accepted mutations through disconnect and start any TTL at staging.
4. Proceed with the existing data write, flush, descriptor update and final flush before acknowledgment. A storage error must prevent success. The [reactor tests](../tests/reactor.cpp) include both completion orders, missing low slots, cold and cached collisions, expiration, rejected checksums, short reads and failure at each write and barrier.

## Read ordering on native and Seastar

The [socket test](../tests/runtime_probe.py) added **250 milliseconds** to each read on a private SPDK NVMe/TCP RAM target. It used a 256-byte binary key with 8 KiB updates. One connection submitted a GET. A control connection checked the submission counter before a second connection sent SET and GET together. All 24 histories returned the prior value to the earlier GET and the new value to the pipelined GET. The test killed each server after three updates and verified the latest value in the next runtime. All eight reopens passed. The storage service remained powered.

| Runtime | Mode | SET to acknowledgment, ms | SET through subsequent GET reply, ms |
|---|---|---:|---:|
| Native | Drain | 500.117–500.383 | 750.199–750.493 |
| Native | Early | 250.182–250.531 | 500.308–500.627 |
| Seastar | Drain | 500.272–501.758 | 750.391–752.059 |
| Seastar | Early | 250.205–250.260 | 500.360–500.406 |

[Recorded rows](results/docker-early-order.txt) give the arm, engine, iteration, whether the check started early, SET submission and prior GET completion relative to the first GET, then both writer replies relative to SET submission. Times are nanoseconds. The control used the same binary and work budgets. Seastar used the POSIX timer fallback without real-time scheduling in the container. This exaggerated delay checks overlap and ordering. The timings say little about the relative speed of the two runtimes.

## Scheduled 85/15 workload

The [one-minute runner](../ci/group_probe_trial.py) used 20 persistent mutual TLS connections with AUTH, four native owners and 16,000 commands per second. Each run had 816,000 GETs and 144,000 SETs. The same 7,820 mixed-width records occupied a 64 MiB log with no page cache, a 93% cleaning trigger, active expiry, depth eight and groups up to eight. Some writes requested PX 100. Only plain SETs used overwrite probes. CPU 1 served the RAM-backed SPDK NVMe/TCP target, CPUs 2, 4, 6 and 8 owned storage, CPUs 10 and 11 drove traffic and CPU 9 sampled clocks. All shared one Linux VM on a development laptop.

Each four-minute series used the order drain, early, early, drain. The first [RAM series](results/docker-early-probes.jsonl) added no intentional delay. The [delayed series](results/docker-early-delay.jsonl) used SPDK's delay device to add 120 µs to every read, including cleaner reads. Both write delays were zero. There was no physical PCIe device. The [RAM repeat](results/docker-early-repeat.jsonl) used fresh targets and the original settings. The delayed client also reported the monotonic start of its schedule. Compare policies **within** a series.

GET and SET p99 begin at the scheduled arrival. RTT begins at actual dispatch. Each percentile is measured separately. The median second is the 30th smallest of 60 one-second GET p99s, including every stall. Every late GET took at least 250 µs. An early count is a subset of all leader reads, excluding synchronous follower checks and new inserts.

| Series | Policy | Early / all checks | GET p99 ms | RTT p99 µs | SET p99 ms | Median second µs | Late GETs |
|---|---|---:|---:|---:|---:|---:|---:|
| RAM | Drain | 0 / 124,711 | 371.196 | 870.4 | 371.720 | 511.0 | 64,191 |
| RAM | Early | 2,440 / 126,083 | 293.077 | 490.5 | 294.650 | 519.2 | 36,800 |
| RAM | Early | 2,458 / 126,326 | 19.825 | 539.6 | 20.414 | 533.5 | 35,492 |
| RAM | Drain | 0 / 126,058 | 113.508 | 621.6 | 113.639 | 600.1 | 42,506 |
| +120 µs | Drain | 0 / 121,407 | 549.454 | 1,456.1 | 549.454 | 822.3 | 135,696 |
| +120 µs | Early | 45,511 / 122,967 | 197.394 | 956.4 | 198.443 | 745.5 | 101,016 |
| +120 µs | Early | 46,327 / 116,587 | 998.244 | 3,215.4 | 998.244 | 943.1 | 228,987 |
| +120 µs | Drain | 0 / 125,009 | 0.721 | 631.8 | 1.149 | 653.3 | 57,556 |
| Repeat | Drain | 0 / 126,363 | 22.446 | 507.4 | 23.331 | 586.8 | 38,494 |
| Repeat | Early | 2,408 / 126,504 | 6.750 | 450.0 | 6.783 | 561.2 | 32,365 |
| Repeat | Early | 2,637 / 126,516 | 7.184 | 468.0 | 7.594 | 510.0 | 33,624 |
| Repeat | Drain | 0 / 126,786 | 0.749 | 407.0 | 1.053 | 463.9 | 26,448 |

Across all 12 trials, the client verified 9,792,000 GETs and 1,728,000 successful SETs. All 720 seconds missed the scheduled 250 µs GET p99 goal. Every one of the 93,840 expected states matched after restart. Each comparison kept the same binaries. Other work including the local test suite shared the physical host during parts of the RAM series.

The option started 1.94% of checks early on the first RAM target and 38.34% with the 120 µs delay. With the delay it reduced the number of late reads in the first pair and increased it in the second. Even the best delayed run missed the latency goal in every second. The storage process survived each server kill. An ordinary cold server without the option checked the client ledger, latest values and expiries.

### A repeatable timing problem in this VM

The [CPU-only experiment](phase-controls.md#predict-the-next-windows-without-storage) identified a reference of 1,172,916 seconds on this guest's monotonic clock and a period of 60 seconds. For each delayed run, find the client schedule second containing the next reference plus an integer number of periods. **All four predicted seconds were the worst seconds** for scheduled GET p99. The last control had a 49.35 ms worst second despite 0.721 ms p99 over the full minute.

| Run | Predicted second | Worst second | GET p99 in that second, ms | Gap on CPU 9, ms |
|---|---:|---:|---:|---:|
| Drain 1 | 29 | 29 | 662.700 | 50.647 |
| Early 1 | 24 | 24 | 371.720 | 152.291 |
| Early 2 | 19 | 19 | 1,115.685 | 131.199 |
| Drain 2 | 14 | 14 | 49.349 | 34.157 |

A [CPU-only follow-up](phase-controls.md#does-linux-see-a-thread-switch-during-the-pause) found that Linux still charged nearly full thread CPU time during pauses in separate experiments.

The last column is the longest time from the end of one clock sample to the start of the next, among gaps starting in that schedule second. The sampler requests a 5 ms sleep each time. This measures loss of sampling progress on another CPU. It neither times a storage operation nor identifies which task held up the client. A scheduled GET can also wait behind earlier exchanges long after a disturbance. The 60-second pattern cannot account for all seven bursts in the original one-minute cloud recording. Independent storage and a separate client remain necessary to measure the effect of this policy on the intended workload.

## Reproduce

Use the [isolated Docker setup](allocator.md#reproduce) with SPDK, Seastar, a fresh output directory mounted at `/out`, 12 logical CPUs and private loopback networking. No raw devices are needed. From a separate writable build directory inside that container run these suites one at a time.

```sh
bash /src/ci/stall.sh runtime-early > /out/order.log
grep '^OVERLAP ' /out/order.log > /out/order.txt
bash /src/ci/stall.sh early-probes
bash /src/ci/stall.sh early-delay
python3 -B /src/ci/early_probe_report.py --collect /out > /out/normal.jsonl
python3 -B /src/ci/early_probe_report.py --collect /out --delay > /out/delayed.jsonl
python3 -B /src/ci/early_probe_report.py --results /out/normal.jsonl --logs /out
python3 -B /src/ci/early_probe_report.py --results /out/delayed.jsonl --delay --logs /out
```

From the repository root, `python3 -B tests/early_probes.py` checks the saved evidence. The report lists the trial name, early and total leader reads, GET p99, GET round-trip p99, SET p99, lower median and maximum one-second GET p99, late GETs, missed seconds, refused writes and recovered keys. Times are in nanoseconds. The extra timing row for the delayed series gives the predicted second, longest sample gap starting in it, worst measured second and its GET p99. The prediction uses one particular guest's monotonic clock and has no expected meaning after a reboot or on a different host.

```sh
python3 -B ci/early_probe_report.py --cloud docs/results/gce-probe-overlap.jsonl
python3 -B ci/early_probe_report.py --collect-cloud "$ROTATION_RECORDINGS" > overlap.jsonl
cmp overlap.jsonl docs/results/gce-probe-overlap.jsonl
```

Only the last two commands require the private raw request recordings. For the first local four-minute series the shell reported a parsing error after its fourth verification because the script changed during execution. All four saved trials had already completed recovery. The collector independently checked their client logs, clock bounds, overwrite counters, binary hashes and version ledgers. The delayed and repeat series each ran from a fixed copy and exited successfully. Use a fresh output directory for the repeat.
