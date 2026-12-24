# Finishing writes while other keys are being read

**Keep the current ordering rule.** With [parallel verification and deferred followers](followers.md), starting a verified write group during unrelated GETs improved scheduled GET p99 in three of eight pairs. A later unchecked SET prevented an otherwise eligible prefix from continuing in only 13 of 17,663 groups with a leader probe. Splitting those groups earlier is a low priority on this workload.

## Which groups could start?

The [reactor](../src/reactor.hpp) can publish a verified overwrite during an existing read batch with [`--publish-during-gets`](publish-gets.md). It first checks for a conflict with the leader's key. It then considers plain SETs in queue order until the first different command or the group limit. An unchecked follower or a conflict with an active GET blocks the group. A detached reader still counts. A rejected group waits for the readers to drain without repeating the scan. The change here adds counters and preserves all these decisions.

Three new INFO fields distinguish the first reason the scan stopped. A checked prefix means the leader and at least one verified follower passed the scan before an unchecked SET.

- `overlap_unchecked` counts a missing verification. A collision can leave a candidate unverified.
- `overlap_checked_prefix` counts the subset preceded by at least one verified follower.
- `overlap_conflicts` counts matching GET keys found before any unchecked follower. It cannot rule out conflicts later in the queue.

These counters omit decisions that skip the scan entirely, such as a second publication while readers are continuously active. They count groups once, independent of the number of polling turns. A stop here may still allow ordinary publication after the reads drain. [Deferral during staging](followers.md) is a separate decision.

## Matched comparison

The [runner](../ci/follower_trial.py) repeats the four-owner, 480-connection mutual TLS [experiment](followers.md#three-policies-on-identical-inputs) with 16,000 live values of 8 KiB, eight read slots, one SPDK target thread and four file-backed controllers. Every run starts from the same copied images and offers 8,000 operations/s for three seconds. The client limits outstanding work to 16 commands per owner. All jobs share one Linux guest.

Both policies verify queued SETs in parallel and defer unverified overwrites. **D** waits for GETs to drain. **O** enables overlap. **B** starts cleaning at 75% and **C** delays it past the end of the workload at 92%. **T** records timestamps. **U** runs without recording. The second eight runs reverse the first eight. GET and SET p99 include waiting since scheduled arrival. Timely SETs count verified replies by three seconds, out of 3,600 each.

| Trial | GET p99 ms | SET p99 ms | Timely SETs | Probed groups | Started during GET | Active GETs | Unchecked | Prefix | Past data | Past final flush |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 01-BDT | 108.92 | 111.15 | 3,527 | 1,774 | 0 | 0 | 0 | 0 | 0 | 0 |
| 02-BOT | 900.73 | 891.29 | 3,226 | 1,816 | 121 | 183 | 1 | 1 | 6 | 0 |
| 03-COU | 5.37 | 14.91 | 3,594 | 2,582 | 695 | 1,030 | 4 | 4 | – | – |
| 04-CDU | 4.08 | 10.85 | 3,591 | 2,611 | 0 | 0 | 0 | 0 | – | – |
| 05-CDT | 3.34 | 8.98 | 3,595 | 2,688 | 0 | 0 | 0 | 0 | 0 | 0 |
| 06-COT | 3.03 | 8.54 | 3,592 | 2,707 | 716 | 1,000 | 2 | 2 | 56 | 0 |
| 07-BOU | 657.46 | 622.85 | 3,302 | 1,792 | 131 | 192 | 0 | 0 | – | – |
| 08-BDU | 168.03 | 158.86 | 3,496 | 1,757 | 0 | 0 | 0 | 0 | – | – |
| 09-BDU | 101.84 | 104.33 | 3,536 | 1,738 | 0 | 0 | 0 | 0 | – | – |
| 10-BOU | 40.30 | 54.98 | 3,570 | 1,767 | 119 | 185 | 1 | 1 | – | – |
| 11-COT | 4.57 | 11.94 | 3,594 | 2,532 | 728 | 1,049 | 4 | 4 | 51 | 0 |
| 12-CDT | 3.24 | 9.11 | 3,597 | 2,727 | 0 | 0 | 0 | 0 | 0 | 0 |
| 13-CDU | 4.98 | 15.68 | 3,597 | 2,683 | 0 | 0 | 0 | 0 | – | – |
| 14-COU | 3.42 | 9.67 | 3,595 | 2,648 | 662 | 908 | 1 | 1 | – | – |
| 15-BOT | 170.92 | 165.68 | 3,513 | 1,819 | 102 | 152 | 0 | 0 | 9 | 0 |
| 16-BDT | 32.34 | 46.20 | 3,567 | 1,856 | 0 | 0 | 0 | 0 | 0 | 0 |

Of the 17,663 probed groups in O, 3,274 began publication during 4,699 outstanding reads. Every unchecked stop had a checked prefix. No scan reported a key conflict first. D returned 28,506 SET replies by the deadline and O returned 27,986. The best GET p99 was 3.03 ms. All 48 seconds exceeded 250 µs. The gap changed direction on repeat in three of four combinations of recording and cleaning. With tracing and cleaning enabled, waiting for GETs won both times.

## How long the original GETs stayed active

The [replay](../ci/overlap_report.py) groups SETs by owner and their data, first flush, descriptor and final completion timestamps. At the last member's submission it counts GETs already submitted on that owner whose storage completion callback has yet to start. The counts must match both INFO totals for each owner. **Past data** and **Past final flush** count groups with at least one of those GETs still outstanding at each boundary. Later arrivals are excluded. Dashes mean there is no trace.

In the four recorded O runs, 1,667 groups started with 2,384 GETs in progress. Across these groups the time from submission to the last original GET callback summed to 275.587 ms. Just 122 groups still had an original GET pending after the data stage. None did after the final flush. These measurements include delays in polling completions and cannot predict time saved at the client. They do not resolve the [original 47.25 ms incident](remote-ssd.md#what-caused-the-47-ms-tail).

All 384,000 requests finished, including 57,600 durable SETs. After each server and target process loss a fresh server verified all 16,000 key states. The [audit](rate-sweep.md#accounting-for-cold-writes) accounted for 408 KiB written during those 256,000 checks as 51 expiry deletions. These tests kept the guest powered.

## Forcing the decision

The [simulator](../tests/probe_queue.cpp) holds a GET of either an unrelated key, the checked follower's key or the unchecked follower's key. It tests connected and disconnected clients. In 120 interruptions and six controls, the first reason was counted once, the prior GET retained its old version when connected, and cold recovery and acknowledgments matched the two publication boundaries. This includes failures at submission and completion of both flushes for each group.

The [single-owner socket test](../tests/runtime_gate.py) delays device reads by 120 ms. At depth three the leader and one follower can verify while a GET occupies the remaining slot. Two writers published together in all eight trials. With three writers, all eight first groups waited for the outstanding GET, then committed two SETs and deferred the third. The third committed separately. Each key is 256 bytes and each value 8 KiB. After process loss Seastar read the native state and native read the Seastar state.

The [first run](results/followers/gate.txt) reported a 66 ms Seastar stall before the first Seastar wave. The [symbolized frames from 0x3016ab through 0x882af](results/followers/gate-frames.txt) included `Engine::multi_get`, `Device::gather` and `Nvme::gather_uncached` during the initial value check. A [repeat with asynchronous MGET](results/followers/gate-async.txt) produced identical decisions without a reported stall. In both runs the Seastar detector fell back to a POSIX timer and the timer thread lacked real-time scheduling. These are ordering checks. The recordings do not establish a production runtime advantage.

## Reproduction

Use the [same SPDK image and build](followers.md#reproduction) with the source mounted at `/src`, disposable output at `/out` and the same environment. Inside the isolated container run the following commands.

```sh
cd /out/build
python3 -B /src/ci/follower_trial.py /out/overlap --overlap
python3 -B /src/ci/overlap_report.py /out/overlap --save --table
python3 -B /src/ci/overlap_report.py /out/overlap --replay --table
cd /out/sea
bash /src/ci/stall.sh runtime-publish-gate
bash /src/ci/stall.sh runtime-publish-gate --async-mget
```

The [archive](results/followers/overlap/) contains every summary and raw timings for all traced O runs and the first D control. Run `python3 -B tests/overlap_results.py` from the repository root to replay them, check the table and verify the two runtime recordings.
