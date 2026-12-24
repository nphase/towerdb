# When did the NVMe queue last return zero completions?

The [uncached GET comparison](probe-hosts.md#why-the-uncached-reads-still-miss) found more than 11,000 late GETs per minute that had arrived on free connections and spent at least 250 µs in the read, even after excluding reads concurrent with SET execution on that owner. A read interval includes polling. We need to distinguish a caller that stopped checking from one that kept checking and saw no completion.

## Two-host results

**Early checks cut scheduled GET p99 by 13.2–18.3% in all four pairs, but every minute missed 250 µs.** The storage read itself had a p99 of 291–299 µs. In 94.1% of reads lasting at least 250 µs the driver was still getting zero completions after that deadline. Reads were more than twice as likely to take that long when another owner was cleaning, after matching the value size, owner and second.

On December 24, 2026 we ran [ee9b2b0](https://github.com/nphase/towerdb/commit/ee9b2b07b6e12b39e2b9b200dac3137a09389555) on a fresh compact pair of Ubuntu 24.04 VMs in us-central1-a. The N2 server used 16 vCPUs, two Local SSDs behind one virtual NVMe controller and SPDK v25.05. Four native owners on CPUs 2, 4, 6 and 8 each had eight read slots, a 128 MiB log and 512 descriptor pages. Automatic cleaning started at 93%. We disabled the page and overwrite caches and kept both flushes.

Two workers on the eight-vCPU N2 client sent 16,000 requests/s over 20 serial private mutual TLS connections. Each minute started from the same 58,000 keys, mixing 8, 64 and 256-byte keys with 1, 4 and 8 KiB values respectively. We repeated the [queued and early policies](probe-hosts.md) in both orders with and without recording. Early allows independent queued reads during SET verification, permits publication during unrelated reads and starts checks early. The [eight records](results/pipeline/polls.jsonl) retain the original five-policy trial numbers 1, 5, 6, 10, 11, 15, 16 and 20. The tables number them in execution order.

| Trial | Policy | Recorded | GET p99 µs | Worst second µs | SET p99 µs | Late GETs | Max GET ms |
|---:|---|---|---:|---:|---:|---:|---:|
| 1 | queued | yes | 638.0 | 995.3 | 1,740.8 | 343,915 | 4.548 |
| 2 | early | yes | 529.4 | 644.1 | 1,583.1 | 310,143 | 6.204 |
| 3 | early | no | 536.6 | 647.2 | 1,566.7 | 343,451 | 2.518 |
| 4 | queued | no | 619.5 | 1,023.0 | 1,708.0 | 308,733 | 5.832 |
| 5 | queued | no | 597.0 | 854.0 | 1,673.2 | 281,065 | 3.744 |
| 6 | early | no | 487.9 | 574.5 | 1,464.3 | 256,990 | 5.428 |
| 7 | early | yes | 506.9 | 599.0 | 1,531.9 | 282,970 | 5.416 |
| 8 | queued | yes | 583.7 | 737.3 | 1,638.4 | 285,537 | 6.119 |

Times include client delay from scheduled arrival to a verified reply. Worst second is the largest one-second GET p99. Late GETs took at least 250 µs, with a budget of 8,160 out of 816,000 per minute. Compare trials 1 and 2, 4 and 3, 5 and 6, then 8 and 7. Early improved the worst second and SET p99 in every pair. It reduced misses in three pairs. In the other, trial 3 had 34,718 more late GETs than trial 4 despite its lower p99. All 480 seconds missed. The maximum GET was 6.204 ms, below the [original 47 ms p99](remote-ssd.md#what-caused-the-47-ms-tail). This exercise cannot identify what started that earlier backlog.

The clients verified 6,528,000 GETs and all 1,152,000 SETs. The writes included 72,000 with 100 ms expiry. Seventeen reads overlapped the expiry uncertainty interval. In total 34 replies finished after their minute ended, with a maximum drain of 400.11 µs. After replies drained we killed each server, reset its dedicated virtual controller and reopened without a cache. All **464,000 key checks** passed, including expected absences and remaining TTLs. The guest kernel and virtual storage stayed powered. See [recovery coverage](remote-ssd.md#recovery-coverage) for the earlier direct reattachment failure and limits of these tests.

### What the driver observed

The table shows independent nearest-rank p99s in µs except for the read count and median checks per read. Read covers the end of submission through owner consumption. The five following intervals partition each read. The first two end at the start and return of the last zero-result poll. Both are zero when the queue never returned zero. Until poll ends at the start of the delivering call and can include completions for other requests. In poll ends at this read’s callback. After callback ends at owner consumption. The longest gap per read includes the time from arming to the first check and excludes the duration of the delivering call. Percentiles of these intervals do not add.

| Trial | Policy | Reads | Read | Before empty | Empty call | Until poll | In poll | After callback | Longest gap | Checks p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | queued | 784,423 | 298.91 | 296.13 | 0.08 | 11.38 | 0.45 | 5.22 | 20.75 | 133 |
| 2 | early | 784,421 | 296.68 | 293.72 | 0.09 | 12.91 | 0.45 | 5.40 | 22.10 | 127 |
| 7 | early | 784,427 | 291.10 | 288.60 | 0.09 | 12.89 | 0.46 | 5.44 | 22.31 | 118 |
| 8 | queued | 784,425 | 291.91 | 289.38 | 0.09 | 10.96 | 0.42 | 4.75 | 19.66 | 130 |

Of **3,137,696 asynchronous reads**, 61,195 lasted at least 250 µs. All had at least one empty poll. For 57,612 the last empty poll began at least 250 µs after submission. For 25,841 of these, no gap exceeded 10 µs. Only eight of all 61,195 had a gap of at least 250 µs. Subtracting the largest gap still leaves 50,549 long reads. No delivering call took 250 µs to reach the callback and no callback waited that long for consumption among these reads. A faster poll loop alone looks unlikely to resolve the tail. We cannot distinguish time spent in the guest driver, virtualization layer, controller or media with these marks.

| Trial | Policy | Long | Free and late | No SET | No cleaning | No maintenance | Empty ≥250 | Tight | Gap ≥250 | Minus gap |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | queued | 16,058 | 15,618 | 12,629 | 6,742 | 6,497 | 6,083 | 2,893 | 3 | 5,269 |
| 2 | early | 15,967 | 15,706 | 11,227 | 5,754 | 5,564 | 5,123 | 2,332 | 1 | 4,418 |
| 7 | early | 14,626 | 14,391 | 10,366 | 5,340 | 5,130 | 4,827 | 2,161 | 0 | 4,156 |
| 8 | queued | 14,544 | 14,216 | 11,684 | 6,230 | 6,053 | 5,728 | 3,073 | 0 | 5,034 |

The first five counts narrow the sample from reads lasting at least 250 µs to late GETs with a free connection at scheduled arrival, then exclude overlapping SET execution, cleaning, and finally expiry work on the same owner. The last four counts each use only the remaining **No maintenance** reads.

- **Empty ≥250** counts reads where the last call returning zero started at least 250 µs after submission.
- **Tight** further requires every measured gap to be at most 10 µs.
- **Gap ≥250** counts reads with any measured gap of at least 250 µs.
- **Minus gap** counts reads still at or over 250 µs after subtracting the entire longest gap, even if it started before submission returned. This arithmetic leaves the rest of the observed timing unchanged.

### Cleaning on other owners

Classify all asynchronous GET reads by which owners were cleaning when submission returned. Looking for any overlap during the whole read would give slow reads more opportunity to overlap. The table pools counts across the four traces, with long reads and late empty polls as percentages of the reads in each row. The last three columns use the corresponding value size as denominator.

| Own cleaning | Peers cleaning | Reads | Long | Empty ≥250 | 1 KiB long | 4 KiB long | 8 KiB long |
|---|---:|---:|---:|---:|---:|---:|---:|
| no | 0 | 914,016 | 0.87% | 0.80% | 0.28% | 0.77% | 1.56% |
| no | 1 | 1,040,695 | 1.80% | 1.70% | 0.84% | 1.67% | 2.90% |
| no | 2 | 327,877 | 2.96% | 2.80% | 1.57% | 2.82% | 4.48% |
| no | 3 | 28,544 | 4.24% | 4.03% | 2.34% | 4.35% | 6.03% |
| yes | 0 | 370,750 | 2.06% | 1.93% | 0.92% | 2.07% | 3.18% |
| yes | 1 | 353,671 | 3.20% | 3.02% | 1.72% | 3.06% | 4.84% |
| yes | 2 | 94,235 | 4.37% | 4.15% | 2.35% | 4.21% | 6.55% |
| yes | 3 | 7,908 | 6.20% | 5.94% | 3.38% | 6.25% | 8.86% |

To compare similar reads, exclude owners cleaning at submission and group by trial, scheduled second, destination owner and value size. Within each group compare zero peers cleaning with at least one. Weight the two rates equally by the smaller group count and drop groups lacking either observation. Weight is the sum of those minima. The first seven numeric measurements are seconds from first server admission through last send, summed cleaning time across owners and elapsed time at each concurrency.

| Trial | Seconds observed | Owner seconds | None | One | Two | Three | Four | Weight | No peers | With peers |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 60.000 | 60.132 | 17.790 | 26.927 | 12.792 | 2.339 | 0.151 | 215,895 | 0.98% | 2.20% |
| 2 | 60.000 | 60.370 | 17.520 | 27.132 | 12.947 | 2.260 | 0.141 | 213,799 | 0.91% | 2.20% |
| 7 | 60.000 | 59.417 | 17.932 | 27.109 | 12.698 | 2.134 | 0.127 | 219,304 | 0.84% | 2.00% |
| 8 | 60.000 | 58.464 | 18.394 | 27.081 | 12.318 | 2.082 | 0.126 | 224,048 | 0.84% | 1.99% |

With no local cleaning at submission, the matched long-read rate rose from 0.84–0.98% without peer cleaning to 1.99–2.20% with it. Even with no owner cleaning at submission, 1.56% of 8 KiB reads were long. Shared device load could slow reads and stretch cleaning at the same time. This association does not prove that cleaning caused the delays.

### Where the client deadline goes

Each column counts late GETs after changing only the named intervals in the recorded durations. No queue removes the owner wait from dequeue to issue. Read ≤100 caps the read at 100 µs. No read removes it entirely. Neither removes both queue and read. No server removes the full interval from server admission through send. All calculations retain actual client dispatch, time outside the server interval and prior exchanges. We subtract durations without comparing absolute clocks across hosts.

| Trial | Policy | Observed | No queue | Read ≤100 | No read | No queue, read ≤100 | Neither | No server |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | queued | 343,915 | 314,977 | 73,596 | 30,524 | 37,983 | 12,225 | 7,125 |
| 2 | early | 310,143 | 295,608 | 41,698 | 14,291 | 25,581 | 8,537 | 4,237 |
| 7 | early | 282,970 | 269,937 | 37,947 | 12,204 | 23,129 | 7,039 | 3,472 |
| 8 | queued | 285,537 | 257,407 | 56,374 | 23,601 | 24,796 | 8,240 | 4,713 |

The limit is 8,160 late GETs. Removing read time alone still leaves 12,204–30,524. Removing queue time as well gets only trial 7 under the limit. A real improvement could also relieve backlog and change which requests overlap. The table measures how much of the current delay sits outside each stage. It does not predict performance after an intervention.

**Follow-up.** The [local scheduling comparison](cleaner-slots.md) tested a soft limit of two automatic cleaners per shared controller. We saw 411,991 cleaning intervals across these traces, consuming 58.46–60.37 owner seconds per minute. With unchanged durations a single cleaner would have little or no spare time. A 250 µs deferral with a space pressure bypass gave inconsistent results on the shared host. Keep both durable flushes and repeat on physical NVMe before changing defaults.

### Controls

The [16 short controls](results/pipeline/polls-controls.jsonl) followed the mixed trials on the same hosts. Each pair of numbers gives forward and reverse passes of five seconds each. The remote load generator used the same binary as in the mixed runs. The local client used a different build. The 128-key hot GETs used a different server path and a lower rate. Remote PING reached 97.9–102.3 µs scheduled p99 at 16,000/s. These controls cannot isolate network cost by subtraction.

| Operation | Rate/s | Client | Scheduled p99 µs | RTT p99 µs | Mean RTT µs |
|---|---:|---|---:|---:|---:|
| PING | 4,000 | Local | 65.7 / 64.5 | 65.5 / 64.3 | 36.8 / 37.1 |
| PING | 4,000 | Remote | 131.6 / 122.8 | 131.6 / 122.5 | 90.7 / 88.4 |
| PING | 16,000 | Remote | 102.3 / 97.9 | 102.0 / 97.5 | 59.9 / 61.0 |
| PING | 16,000 | Local | 24.9 / 19.8 | 24.8 / 19.5 | 15.7 / 15.2 |
| GET 1 KiB | 4,000 | Remote | 163.8 / 189.7 | 163.6 / 189.2 | 99.9 / 105.1 |
| GET 1 KiB | 4,000 | Local | 83.1 / 81.4 | 82.6 / 81.3 | 46.9 / 46.2 |
| GET 8 KiB | 4,000 | Local | 88.8 / 87.9 | 88.6 / 87.6 | 53.5 / 53.2 |
| GET 8 KiB | 4,000 | Remote | 175.9 / 207.4 | 175.6 / 204.0 | 116.3 / 116.6 |

## Recording

Build `towerd_polls` on the Linux SPDK fixture. Only this diagnostic binary adds eight unsigned 64-bit fields to the existing per-request trace. All clocks come from the server. The [owner](../src/reactor.hpp) attaches the stable request row while submitting a GET. The [NVMe driver](../src/nvme.cpp) uses the queue's own poll state, including calls made while advancing writes. The recorder saves the following measurements.

- Time when the driver armed the operation, before submission.
- Start and return of the latest poll that returned zero completions for this queue after the read was armed. Both fields stay zero if there was no such poll.
- Start of the poll that delivered this read and the driver's callback timestamp.
- Count of calls through that poll, count of calls returning zero before it, and longest interval between poll starts, including time from arming to the first poll.

A poll that handles only a different command does not count as empty. Multiple reads can share a poll. Shared reads, cached page hits and retries cannot be treated as independent transfers. The schedule uses no read sharing or page cache and the diagnostic rejects a second submission on the same request. The ordinary binary and its 19-field trace stay unchanged.

The split after process exit keeps the 19 fields in `requests.bin` and eight in `polls.bin`, in the same order. A GET that issued no asynchronous read and every SET must have eight zeros. Use the start of the last empty poll as a conservative observation point. A thread can pause inside a poll, including after checking the queue. Neither a zero return nor a callback reveals when the controller finished the media operation.

## Local calibration

The [four local trials](results/pipeline/polls-local.jsonl) use the same two policies as the separate-host comparison. Run each policy with and without an SPDK delay device in front of the data namespace. For the delayed runs both the normal and tail delays for reads are 400 µs. Writes have no added delay. Every trial offered 12,000 requests after preloading 58,000 keys. We recorded 10,195 asynchronous reads among 10,200 GETs per trial. Each of the four servers was killed after replies drained. All 232,000 key and expiry checks passed on cold reopen.

| Policy | Added µs | Reads | Minimum µs | Median µs | p99 µs | Long | Empty ≥250 | Gap ≥250 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| queued | 0 | 10,195 | 8.62 | 20.83 | 46.04 | 0 | 0 | 0 |
| early | 400 | 10,195 | 409.21 | 415.83 | 493.33 | 10,195 | 10,173 | 38 |
| early | 0 | 10,195 | 8.58 | 20.67 | 577.00 | 194 | 182 | 9 |
| queued | 400 | 10,195 | 409.12 | 415.58 | 434.25 | 10,195 | 10,195 | 0 |

The read interval starts when the reactor returns from submission and ends when it handles the completed transfer. Long means at least 250 µs. Empty ≥250 counts long reads with a zero-result poll starting at least 250 µs after submission. Gap ≥250 counts long reads with at least that much time between poll starts or from arming to the first check.

The shortest observed delayed read took 409 µs. Across 20,390 delayed reads, 20,368 still had a poll returning zero after the deadline. This demonstrates the signal from a controlled delay. The middle runs used separate containers and overlapped on the same machine during recovery and preload. Even without added delay, one run saw 194 long reads. These trials do not estimate a deployment advantage for either policy.

## Reproduction

Use the [disposable SPDK test container](publish-gets.md) with `towerd_polls` and `latency_scratch` built. Run `python3 -B /src/ci/qpair_calibrate.py /out/calibration INDEX` from the build directory for indices 0, 1, 6 and 7. Each invocation creates private sparse files and its own NVMe/TCP target. Indices 1 and 7 add 400 µs to target reads. These checks exercise timing and cold recovery with a short 4,000/s workload.

For separate hosts follow the [guarded PCIe protocol](pipeline-hosts.md#run-on-disposable-hardware) on a fresh dedicated scratch controller. Build `towerd_polls` in place of `towerd_scratch`, including in the process check before resetting. Pass `--read-polls` to the order, server and client invocations of `ci/pipe_pair.py`. Never reuse the pipe reservations. The eight runs use the queued and early policies from the [five-policy comparison](probe-hosts.md), preserving their reservation numbers. Keep `verified` and `client` for every trial and all three binary files, including `observers.bin`, for each traced trial. The untraced controls use the same diagnostic binary with recording disabled.

From the repository root, replay the [calibration](results/pipeline/polls-local.jsonl), [mixed trials](results/pipeline/polls.jsonl) and [controls](results/pipeline/polls-controls.jsonl) with these commands.

```sh
python3 -B ci/qpair_report.py --local
python3 -B ci/qpair_report.py --controls docs/results/pipeline/polls-controls.jsonl
```

The committed summaries contain counts, ranks, matched groups, example records, recovery ledgers and trace digests. To regenerate them from a new recording, collect in schedule order on a trusted machine with access to the original files. Use the [same controls](pipeline-hosts.md#run-on-disposable-hardware) and set `OUT` to the recording directory.

```sh
set -eu
trials=$(python3 -B ci/pipe_pair.py order --read-polls)
for trial in $trials
do
    python3 -B ci/qpair_report.py --collect "$OUT/$trial"
done > "$OUT/polls.jsonl"
python3 -B ci/qpair_report.py --results "$OUT/polls.jsonl" --controls "$OUT/ping.jsonl"
```

The verifier checks the boot markers within each schedule and the remote client digest across schedules. Boot markers use a fresh salt per schedule. The digests alone cannot establish that the same machines ran both schedules. For a new calibration add `--local` to each collection and replay only the four traced cases.
