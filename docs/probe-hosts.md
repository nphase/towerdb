# GET progress while checking overwritten keys

In the [uncached compact-placement traces](pipeline-hosts.md#get-queue-time-during-writes) roughly 32% of cumulative GET queue time coincided with the owner checking a prior value before a SET. The write and flush stages occupied only 2.1–2.3%. We want to know whether advancing queued GETs during that check improves the client deadline and whether those reads delay the write.

## Five policies

| Name | GET policy | Change |
|---|---|---|
| queued | `--resume-gets queued` | Baseline. Already queued GETs wait during a check. New independent arrivals can still start. |
| probes | `--resume-gets probes` | Also [start independent GETs from the head of the queue](probe-queue.md) during a check. |
| scan | `--resume-gets probe-scan` | [Look past a blocked head](probe-scan.md) for an independent GET with bounded work. |
| publish | `--resume-gets probes` | Add [`--publish-during-gets`](publish-gets.md) to start a verified overwrite before unrelated GETs finish. |
| early | `--resume-gets probes` | Keep publication overlap and add [`--early-probes`](early-probes.md) to start the check during a prior read. |

Compare probes with queued, scan and publish separately with probes, and early with publish. All five modes use four native owners, eight read slots per owner, no page or overwrite cache, both flushes, a 512 MiB ring at a 93% trigger and 512 descriptor pages per owner. All use 20 serial mutual TLS connections from a separate kernel. Each one-minute trial submits 816,000 GETs and 144,000 SETs, including writes with a 100 ms expiry. Preload the same 58,000 mixed-size keys before every trial.

## Remote results

**Keep the early policy as the leading uncached test configuration.** It reduced scheduled GET p99 by 14.1–16.9% against the queued baseline in the four blocks. The range fell from 591–610 to **501–514 µs**. All four blocks had fewer late GETs with the combination. None of the 20 trials or 1,200 individual seconds met the 250 µs target. Keep the production defaults unchanged.

We ran [d7a77a3](https://github.com/nphase/towerdb/commit/d7a77a3fb4d24c64c71e2ebac0d7e65f0b6fd74e) on December 24, 2026. Both Ubuntu 24.04 VMs shared a compact placement policy in us-central1-a. We used an N2 server with 16 vCPUs and two Local SSDs under a single virtual NVMe controller, SPDK v25.05 and an N2 client with eight vCPUs. Two client workers scheduled 16,000 requests per second over private mutual TLS. The three key and value sizes were 8 bytes and 1 KiB, 64 bytes and 4 KiB, and 256 bytes and 8 KiB.

All **2,880,000 SETs** were accepted, including 180,000 with 100 ms expiry. The 16,320,000 GETs included 29 reads whose timing overlapped the expiry uncertainty interval. Across the 20 trials, 87 replies arrived after the cutoff. The longest drain took 595.4 µs. After the replies drained we killed each server with SIGKILL. The guarded reset and rebind took 223–276 ms and opening the server took 1.126–1.129 s before the verification scan. All **1,160,000** final value, absence and expiry checks passed. The same 58,000 keys were reused. The process stops left the guest kernel and storage powered.

### Comparing policies

For each change, subtract the first policy from the second within each five-trial block. Each cell shows the median of the four paired differences and the number of blocks where the measure fell. The p99 values use all requests of the indicated type. Worst second uses the highest one-second p99 for that type within each trial. The repeats share the same machines and workload. They show sensitivity to order and recording. They cannot establish the result on different hardware.

| Change | GET p99 µs | SET p99 µs | Late GETs | Worst GET second µs | Worst SET second µs |
|---|---:|---:|---:|---:|---:|
| queued → probes | -48.6 (4/4) | -63.5 (4/4) | +2,773.5 (1/4) | -169.0 (4/4) | -104.4 (3/4) |
| probes → scan | -4.1 (3/4) | +12.3 (1/4) | +1,681.5 (1/4) | -28.2 (3/4) | -14.3 (2/4) |
| probes → publish | -22.5 (3/4) | -39.9 (3/4) | -19,053.5 (3/4) | -38.4 (4/4) | -2.0 (2/4) |
| publish → early | -27.6 (3/4) | -58.4 (3/4) | -4,424.0 (2/4) | -26.1 (3/4) | -110.6 (3/4) |

Resuming queued reads during a check reduced GET p99 in all four blocks, yet increased the count of late GETs in three. Scanning past a blocked head also increased misses in three blocks. Publication during independent reads reduced misses in three. Adding the early check improved p99 in three but gave a worse peak second in the first block. The fastest single result was 499.7 µs with publication overlap alone. The combination gave a narrower range across repeats.

### Why the uncached reads still miss

For each [recorded trial](results/pipeline/probes.jsonl), start with GETs that had no earlier request outstanding on their connection when due. Count a GET only if the client measured at least 250 µs from scheduled arrival through reply verification **and** the server measured at least 250 µs from read submission through observed completion. This excludes the owner queue before the read. The miss allowance across all GETs is **8,160 per minute**.

| Trial | Policy | 1 KiB | 4 KiB | 8 KiB | Total | No SET on owner | No SET on any owner |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | queued | 2,503 | 5,074 | 8,489 | 16,066 | 13,065 | 2,510 |
| 2 | probes | 2,532 | 5,142 | 8,458 | 16,132 | 13,007 | 2,530 |
| 3 | scan | 2,367 | 4,606 | 7,847 | 14,820 | 12,081 | 2,392 |
| 4 | publish | 2,137 | 4,558 | 7,321 | 14,016 | 11,617 | 2,599 |
| 5 | early | 2,451 | 4,960 | 8,540 | 15,951 | 11,348 | 2,040 |
| 16 | early | 2,500 | 5,054 | 8,362 | 15,916 | 11,467 | 2,063 |
| 17 | publish | 2,491 | 5,055 | 8,748 | 16,294 | 13,258 | 2,737 |
| 18 | scan | 2,504 | 5,148 | 9,040 | 16,692 | 13,496 | 2,636 |
| 19 | probes | 2,476 | 5,060 | 8,569 | 16,105 | 13,002 | 2,604 |
| 20 | queued | 2,474 | 4,968 | 8,578 | 16,020 | 12,984 | 2,544 |

A SET counts as active from issue on the owner through reply readiness. The last two columns exclude reads whose interval intersects any such SET on the same owner or on any of the four owners, respectively. Enqueued writes can still be waiting. Cleaning, expiry, other GETs and work outside the guest remain possible. Longer reads also have more opportunity to intersect a SET.

In every trace the same-owner exclusion still leaves **11,348–13,496 misses**, more than the entire allowance. Of 158,012 qualifying misses before either exclusion, 83,952 involved the 8 KiB class. Even excluding active SETs on all owners leaves 2,040–2,737 per trial. The measurements include completion polling delay. They do not establish how much time the device itself consumed. The [follow-up on a new VM pair](qpair-clock.md) recorded last empty polls and concurrent cleaning, with untraced controls. Repeat on dedicated physical NVMe.

### Queue and read intervals

Columns in microseconds give the exact nearest-rank p99. Seconds are sums over requests, so concurrent operations contribute separately. Server time starts at admission and ends when sending the reply. The GET read column includes zero for requests with no asynchronous data read. The GET queue starts at local admission or receipt by the destination owner and ends at issue. During check counts the part of that queue time coinciding with an overwrite check on the same owner.

| Trial | Policy | GET server µs | GET read µs | GET queue µs | Queue s | During check s | SET server µs | After check µs | After check s | With GET s |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | queued | 493.6 | 294.4 | 278.4 | 9.499 | 3.071 | 1,628.9 | 309.0 | 6.840 | 4.145 |
| 2 | probes | 443.8 | 295.1 | 167.6 | 6.518 | 0.999 | 1,592.0 | 318.2 | 7.260 | 4.349 |
| 3 | scan | 414.9 | 289.4 | 148.9 | 5.681 | 0.801 | 1,536.7 | 311.9 | 6.934 | 4.185 |
| 4 | publish | 398.4 | 286.6 | 132.8 | 4.366 | 0.847 | 1,451.9 | 256.5 | 2.591 | 0.582 |
| 5 | early | 402.9 | 294.2 | 129.1 | 4.018 | 0.875 | 1,480.0 | 261.3 | 2.626 | 0.604 |
| 16 | early | 407.2 | 294.7 | 129.7 | 4.073 | 0.879 | 1,491.6 | 261.6 | 2.623 | 0.592 |
| 17 | publish | 424.0 | 296.7 | 149.2 | 5.048 | 0.971 | 1,547.2 | 272.4 | 2.852 | 0.606 |
| 18 | scan | 436.1 | 294.9 | 161.8 | 6.389 | 0.893 | 1,605.4 | 334.6 | 7.361 | 4.352 |
| 19 | probes | 440.5 | 294.4 | 168.4 | 6.501 | 0.981 | 1,585.3 | 318.6 | 7.296 | 4.371 |
| 20 | queued | 495.8 | 295.1 | 278.8 | 9.536 | 3.093 | 1,647.5 | 310.5 | 6.860 | 4.131 |

After check covers only SETs that read a prior record. It runs from observed check completion to submission of the group's data and includes work along with any waiting. With GET counts the intersection with outstanding GET reads on that owner. Overlapping reads count only once per checked SET. A shared publication can include multiple SETs.

With the probes policy the two traces spent 7.26 and 7.30 cumulative seconds between verification and submission, including 4.35 and 4.37 seconds overlapping GET reads. With publication overlap those totals fell to 2.59 and 2.85 seconds, including only 0.58 and 0.61 seconds overlapping GETs. Starting earlier changed when checks ran but left the remaining overlap close to 0.6 seconds.

### First late read per connection

The archive retains each connection's prefix from sequence zero through the first missed GET. Last due gives the scheduled time of the last such first miss, relative to the start of the minute. Prior busy counts connections still awaiting a reply when the GET was due. The remaining columns count first misses where the named interval reached 250 µs. These columns can overlap.

| Trial | Policy | Connections | Last due ms | Prior busy | Dispatch ≥250 | RTT ≥250 | Server ≥250 | Read ≥250 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | queued | 20 | 8.562 | 0 | 0 | 17 | 1 | 0 |
| 2 | probes | 20 | 14.688 | 0 | 0 | 18 | 5 | 1 |
| 3 | scan | 20 | 13.625 | 0 | 0 | 19 | 3 | 0 |
| 4 | publish | 20 | 13.062 | 0 | 0 | 20 | 3 | 0 |
| 5 | early | 20 | 10.875 | 0 | 0 | 19 | 4 | 0 |
| 16 | early | 20 | 13.188 | 0 | 0 | 20 | 1 | 0 |
| 17 | publish | 20 | 16.750 | 0 | 0 | 20 | 3 | 1 |
| 18 | scan | 20 | 24.812 | 0 | 0 | 20 | 3 | 0 |
| 19 | probes | 20 | 13.625 | 0 | 0 | 20 | 5 | 0 |
| 20 | queued | 20 | 4.625 | 0 | 0 | 20 | 4 | 0 |

All 200 connections encountered their first late GET within the first 25 ms of scheduled arrivals, with no earlier reply outstanding. In 193 cases the round trip alone crossed the threshold. Server time alone crossed it in 32. Only two read intervals did. This describes startup, while the read counts above cover the whole minute. The longest GET in all 20 trials took 16.21 ms. None reproduced the [original 47 ms p99](remote-ssd.md#what-caused-the-47-ms-tail), where a large backlog amplified the first delay. Its initiating event remains unknown.

### All twenty trials

Times are in microseconds. Scheduled p99 includes dispatch delay. RTT starts at dispatch. Drain is time from the cutoff until the last outstanding response of either type. Late GETs are counted individually, including equality at 250 µs. The client uses a bounded histogram for latency percentiles.

| Trial | Policy | Trace | GET p99 | GET RTT p99 | SET p99 | Worst GET | Worst SET | Late GETs | Drain |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | queued | yes | 602.1 | 555.0 | 1,699.8 | 907.3 | 2,265.1 | 245,932 | 175.1 |
| 2 | probes | yes | 569.3 | 516.1 | 1,665.0 | 742.4 | 1,871.9 | 264,164 | 195.8 |
| 3 | scan | yes | 529.4 | 485.4 | 1,607.7 | 715.8 | 1,894.4 | 236,946 | 483.2 |
| 4 | publish | yes | 499.7 | 468.0 | 1,523.7 | 588.8 | 1,857.5 | 218,841 | 180.1 |
| 5 | early | yes | 508.4 | 474.6 | 1,556.5 | 930.8 | 2,244.6 | 230,198 | 175.1 |
| 6 | early | no | 507.4 | 472.1 | 1,544.2 | 692.2 | 1,839.1 | 228,091 | 268.1 |
| 7 | publish | no | 536.6 | 491.5 | 1,601.5 | 700.4 | 2,009.1 | 238,708 | 234.7 |
| 8 | scan | no | 556.0 | 504.3 | 1,654.8 | 678.9 | 1,959.9 | 263,790 | 362.3 |
| 9 | probes | no | 529.4 | 489.0 | 1,564.7 | 747.5 | 2,129.9 | 233,540 | 304.2 |
| 10 | queued | no | 590.8 | 551.9 | 1,669.1 | 815.1 | 1,972.2 | 231,938 | 147.3 |
| 11 | queued | no | 603.1 | 556.0 | 1,695.7 | 877.6 | 2,011.1 | 258,389 | 321.3 |
| 12 | probes | no | 551.9 | 503.3 | 1,628.2 | 704.5 | 1,947.6 | 244,840 | 178.3 |
| 13 | scan | no | 545.8 | 498.7 | 1,630.2 | 674.8 | 1,896.4 | 244,914 | 183.3 |
| 14 | publish | no | 531.5 | 488.4 | 1,587.2 | 674.8 | 1,976.3 | 227,480 | 433.9 |
| 15 | early | no | 501.2 | 470.0 | 1,527.8 | 576.5 | 1,718.3 | 229,249 | 193.3 |
| 16 | early | yes | 513.5 | 478.2 | 1,558.5 | 618.5 | 1,833.0 | 225,775 | 156.6 |
| 17 | publish | yes | 539.6 | 492.0 | 1,617.9 | 662.5 | 1,884.2 | 237,399 | 453.7 |
| 18 | scan | yes | 562.2 | 508.9 | 1,679.4 | 676.9 | 1,980.4 | 261,435 | 365.2 |
| 19 | probes | yes | 564.2 | 513.0 | 1,656.8 | 672.8 | 1,873.9 | 258,146 | 193.4 |
| 20 | queued | yes | 610.3 | 559.1 | 1,716.2 | 958.5 | 2,019.3 | 254,201 | 595.4 |

### How often each option ran

Counters come from the four owners. GETs during check counts actual read submissions. Resumed counts requests taken from the queue, including those that can reply without a read. Scanned past head counts the subset found after skipping blocked work. Joined SETs counts writes included in another writer's durable group.

| Trial | Policy | Checks | Early | GETs during check | Resumed | Scanned past head | Overlapping writes | Joined SETs | Cleaning commits |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | queued | 119,876 | 0 | 55,603 | 0 | 0 | 0 | 10,301 | 102,856 |
| 2 | probes | 118,606 | 0 | 67,868 | 12,955 | 0 | 0 | 11,621 | 102,608 |
| 3 | scan | 119,279 | 0 | 67,023 | 12,983 | 799 | 0 | 10,881 | 102,657 |
| 4 | publish | 121,290 | 0 | 65,528 | 11,364 | 0 | 41,589 | 8,830 | 103,172 |
| 5 | early | 121,576 | 47,497 | 56,683 | 1,377 | 0 | 41,792 | 8,539 | 103,153 |
| 6 | early | 121,873 | 47,151 | 56,178 | 1,276 | 0 | 41,553 | 8,208 | 103,217 |
| 7 | publish | 120,492 | 0 | 68,726 | 12,560 | 0 | 41,781 | 9,656 | 102,971 |
| 8 | scan | 118,443 | 0 | 68,780 | 13,713 | 883 | 0 | 11,792 | 102,488 |
| 9 | probes | 119,793 | 0 | 65,503 | 11,807 | 0 | 0 | 10,393 | 102,830 |
| 10 | queued | 120,233 | 0 | 55,339 | 0 | 0 | 0 | 9,931 | 102,873 |
| 11 | queued | 120,089 | 0 | 55,499 | 0 | 0 | 0 | 10,043 | 102,742 |
| 12 | probes | 118,950 | 0 | 67,562 | 12,422 | 0 | 0 | 11,270 | 102,704 |
| 13 | scan | 118,860 | 0 | 68,427 | 13,572 | 877 | 0 | 11,391 | 102,608 |
| 14 | publish | 120,602 | 0 | 68,586 | 12,678 | 0 | 41,841 | 9,524 | 102,909 |
| 15 | early | 121,894 | 47,356 | 56,894 | 1,266 | 0 | 42,087 | 8,189 | 103,260 |
| 16 | early | 121,609 | 47,344 | 56,347 | 1,296 | 0 | 41,386 | 8,485 | 103,042 |
| 17 | publish | 120,131 | 0 | 68,700 | 12,696 | 0 | 41,472 | 10,021 | 102,873 |
| 18 | scan | 118,096 | 0 | 68,898 | 14,041 | 962 | 0 | 12,150 | 102,509 |
| 19 | probes | 118,568 | 0 | 68,079 | 13,026 | 0 | 0 | 11,681 | 102,634 |
| 20 | queued | 119,809 | 0 | 55,301 | 0 | 0 | 0 | 10,378 | 102,749 |

### Controls on the same pair

The [sixteen five-second controls](results/pipeline/probes-controls.jsonl) ran after the mixed trials. Each cell gives forward and reverse passes. Remote PING reached 72.1–72.2 µs scheduled p99 at 16,000/s. The 128-key hot GET controls ran at 4,000/s. They exercise a different workload and server path. The local and remote load generators also came from different builds. These figures cannot isolate network cost by subtraction.

| Operation | Rate/s | Client | Scheduled p99 µs | RTT p99 µs | Mean RTT µs |
|---|---:|---|---:|---:|---:|
| PING | 4,000 | Local | 40.6 / 42.3 | 40.3 / 42.2 | 33.0 / 32.6 |
| PING | 4,000 | Remote | 90.2 / 96.0 | 90.1 / 95.7 | 64.1 / 68.9 |
| PING | 16,000 | Remote | 72.1 / 72.2 | 71.4 / 72.1 | 48.4 / 47.8 |
| PING | 16,000 | Local | 25.2 / 23.5 | 22.5 / 22.5 | 15.1 / 14.9 |
| GET 1 KiB | 4,000 | Remote | 120.6 / 104.2 | 120.4 / 104.1 | 84.8 / 73.8 |
| GET 1 KiB | 4,000 | Local | 69.0 / 69.8 | 68.9 / 65.9 | 42.5 / 42.7 |
| GET 8 KiB | 4,000 | Local | 79.6 / 75.5 | 79.4 / 75.4 | 52.6 / 50.3 |
| GET 8 KiB | 4,000 | Remote | 134.7 / 130.6 | 131.3 / 130.4 | 92.8 / 91.7 |

## Ordering on a shared key

The remote benchmark keeps requests for a particular key on one serial connection. A [separate socket test](../tests/runtime_probe_queue.py) uses four connections on a disposable SPDK NVMe/TCP RAM target. Each target read takes at least 120 ms. One client reads a 256-byte binary key. A second overwrites the key with an 8 KiB value and pipelines a GET. A third reads a different key on the same owner. The fourth reads the overwritten key after the SET was sent.

All [32 histories](results/docker-probe-early-order.txt) returned the old value to the first reader, the unchanged value to the independent reader and the new value to both dependent reads. Each of the eight processes took four updates before SIGKILL. The next process verified both values on reopen. The single-owner test ran two native processes and two Seastar processes before reopening with the native runtime. With two native owners, all four clients forwarded their commands from owner 1 to owner 0.

In all 16 histories with the early policy, the owner started the check while the prior read was outstanding. The independent GET started during the check and the overwrite reached publication with that reader still active. None of those three events occurred in the 16 queued controls. The test changes the send intervals to exercise both paths. A 20 ms sleep before the SET in an initial attempt crossed the 10 ms maintenance interval and missed early admission. The final test waits for the prior read counter and sends the independent GET after a requested 2 ms delay in the early configuration. Use this as an ordering check only.

The [deterministic test](../tests/probe_queue.cpp) also queues the independent GET before the check starts. It holds that transfer through both flushes, repeats with disconnected clients and checks both records after reopening. Run `./build/probe_queue_tests` locally. In the [disposable SPDK container](publish-gets.md), run `bash /src/ci/stall.sh runtime-probe-early`. Each output row gives the owner count, runtime, policy, elapsed nanoseconds through the prior reply, independent reply and all replies, followed by counts of GETs during verification, early checks, overlapping publications and reads resumed from the queue.

## Reproduction

Use a fresh disposable controller under the [two-host protocol](pipeline-hosts.md#run-on-disposable-hardware). Pass `--probe-policies` to **all three** invocations of [pipe_pair.py](../ci/pipe_pair.py), including the order command. This schedule occupies the same `pipe-01` through `pipe-20` reservations as the earlier pipeline experiment. Never reuse a device holding data.

The first ten trials run the table top to bottom with recording and bottom to top without it. The next ten reverse that entire sequence. Every trial uses a different storage region. After the final reply, stop the process with SIGKILL, reset the controller via the guarded rebind procedure and check the final values and expiry state against an independent version ledger. Reject the trial on any storage refusal or recovery mismatch. A timed trial can pass those correctness checks and still miss the latency target.

After the final restart, run the [local and remote controls](pipeline-hosts.md#controls-without-mixed-ssd-traffic). Keep the trial directories and controls together. On the analysis host, this sequence reads the original recordings and produces the tables.

```sh
set -eu
for trial in $(python3 -B ci/pipe_pair.py order --probe-policies); do
    python3 -B ci/probe_hosts.py --collect "$OUT/$trial"
done > "$OUT/probes.jsonl"
python3 -B ci/probe_hosts.py --results "$OUT/probes.jsonl" --controls "$OUT/controls.jsonl"
```

The [collector](../ci/probe_hosts.py) checks both recording digests and pairs exchanges by connection and sequence. It applies the [two-clock rules](pipeline-hosts.md#joining-two-clocks). The analysis compares durations, never clock readings from different machines. Each schedule checks that the hosts run distinct kernels, with stable markers throughout that schedule. A fresh random salt prevents comparing boot markers between schedules. The remote load generator has the same binary digest in both.

The published archive contains per-second results, summary counts, timing digests and the start of each recorded connection through its first late GET. Full request logs are required to recompute the interval summaries. To check the archived summaries, replay the connection histories and regenerate the tables, run the following commands from the repository root.

```sh
python3 -B ci/probe_hosts.py --controls docs/results/pipeline/probes-controls.jsonl
python3 -B tests/pipe_replay.py
```
