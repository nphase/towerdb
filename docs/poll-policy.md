# Can the TLS client sleep between requests?

**Keep spinning as the client default.** Waiting during both idle periods and pending exchanges cut poller CPU by 89.1–90.9% and retries by 98.7–99.0%. Both runs missed the GET p99 goal in all 60 seconds. All six runs with waits had more late GETs than the spin control in their half of the test. No policy improved p99 in both orders.

All 216,000 SETs were acknowledged by their respective minute boundaries. **None of the eight minutes met 250 µs GET p99.** Across 1,224,000 scheduled GETs, 122,035 were late and 439 of 480 seconds missed the goal. GET p99 varied from 3.142 to 375.914 ms. This local result illustrates the cost of delayed replies on a shared host. The original remote incident remains unresolved.

## What we compared

The [attempt trace](attempt-cpu.md) showed millions of calls that moved no bytes. We changed the **Linux load client** to test whether it could save CPU without missing scheduled arrivals. The server and SPDK polling loop stayed the same. This is relevant to [Seastar](runtime.md) evaluation because a client that stalls or competes for cores can change the measured server comparison. It does not establish a runtime preference.

Each run scheduled 3,000 operations/s for 60 seconds with no pauses. The 20 persistent mutual TLS connections sent 153,000 GETs and 27,000 durable SETs. The workload used eight-byte keys and full 8 KiB values, with a 100 ms TTL on selected writes. The client checked replies in order on each connection. Arrival times remained fixed during stalls and drain. A late GET takes at least 250 µs from scheduled arrival through reply verification.

The native server ran on four owners in a shared ARM64 Linux guest, with a standard index, no value cache and cleaning starting at 75% occupancy. A single SPDK target poller served four disposable file-backed NVMe/TCP namespaces. We restored the same four images with 16,000 keys before each run, checked the hashes and held the workload seed fixed. The two client pollers used guest CPUs 10 and 11. The value producer shared CPU 12 with the reporter. There was no per-attempt trace. Physical CPU scheduling outside the VM was unobserved.

| Mode | Behavior after a sweep with no progress |
|---|---|
| S · spin | Keep polling. Count the same retry categories as the other modes. |
| R · replies | Wait only when sockets have unfinished exchanges. |
| I · idle | Wait only when there are no pending exchanges. |
| B · both | Permit either wait. |

The [worker](../tools/reply_poll.hpp) visits all ten of its lanes before deciding. A successful transfer, buffered OpenSSL application data or a due request waiting for its payload prevents sleeping. Every blocked TLS attempt supplies its requested direction from [OpenSSL](../tools/latency_connection.hpp), including a possible write during a read. A single Linux `ppoll` waits for any such descriptor. An idle wait uses zero descriptors. Either way the worker requests at most 250 µs, keeping a 75 µs margin before the earliest known release on a free lane. A timeout, interrupt, hangup or readiness event returns to the same round-robin loop.

## CPU and wakeups

| Run | CPU µs/op | Retries/op | Idle waits | Socket waits | Ready | Late wakes | Max late ms | Max wait ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-S | 666.6 | 120.14 | 0 | 0 | 0 | 0 | 0.000 | 0.000 |
| 2-R | 525.9 | 1.28 | 0 | 176,423 | 174,050 | 2,052 | 29.184 | 188.243 |
| 3-I | 165.8 | 115.49 | 260,672 | 0 | 0 | 117,163 | 14.122 | 14.562 |
| 4-B | 60.7 | 1.17 | 261,153 | 178,135 | 176,526 | 125,330 | 112.925 | 113.239 |
| 5-B | 72.9 | 1.61 | 216,442 | 170,391 | 165,921 | 121,567 | 90.193 | 95.699 |
| 6-I | 161.9 | 108.72 | 267,203 | 0 | 0 | 110,743 | 8.157 | 8.716 |
| 7-R | 540.7 | 1.09 | 0 | 178,833 | 177,509 | 1,569 | 68.624 | 69.741 |
| 8-S | 666.7 | 121.82 | 0 | 0 | 0 | 0 | 0.000 | 0.000 |

CPU is the sum of guest thread CPU time for both pollers divided by all scheduled commands. Each clock starts after the initial sleep and ends after the final completed exchange. The producer, reporter, connection setup and server are excluded. A ready count is a syscall return with at least one event. A late wake is a return past the next known arrival on a free lane. It is neither a count of late commands nor a measurement of time in the kernel alone. With every lane busy, a worker can see a long wait without a release deadline.

## Scheduled latency

| Run | GET p99 µs | GET p99.9 ms | SET p99 µs | GETs late | Seconds missed | Peak backlog | Final backlog | SETs by cutoff | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-S | 29065.2 | 152.568 | 32047.1 | 8,339 | 48 | 5 | 0 | 27,000 | 0.000 |
| 2-R | 153354.2 | 491.782 | 152830.0 | 14,580 | 55 | 547 | 0 | 27,000 | 0.000 |
| 3-I | 375914.5 | 627.048 | 386924.5 | 13,319 | 56 | 1,454 | 0 | 27,000 | 0.000 |
| 4-B | 15204.4 | 116.654 | 18939.9 | 14,490 | 60 | 3 | 0 | 27,000 | 0.000 |
| 5-B | 235929.6 | 404.750 | 241696.8 | 44,257 | 60 | 333 | 3 | 27,000 | 0.749 |
| 6-I | 50987.0 | 333.971 | 55967.7 | 10,322 | 50 | 61 | 0 | 27,000 | 0.000 |
| 7-R | 3141.6 | 57.868 | 3485.7 | 8,834 | 55 | 13 | 0 | 27,000 | 0.000 |
| 8-S | 26443.8 | 242.221 | 33816.6 | 7,894 | 55 | 659 | 0 | 27,000 | 0.000 |

Missed seconds use exact counts. With 2,550 GETs per second, 26 late replies are enough to miss the target. Percentiles use the histogram bin ceiling clipped to the sample maximum. The peak backlog is the largest one-second cutoff backlog. The final backlog counts commands unfinished at the minute boundary. No late command is dropped.

| Run vs spin | CPU change | Retry change | GET p99 Δ µs | Late GET Δ | Seconds missed Δ |
|---|---:|---:|---:|---:|---:|
| 2-R vs 1-S | -21.1% | -98.9% | 124289.0 | 6,241 | 7 |
| 3-I vs 1-S | -75.1% | -3.9% | 346849.3 | 4,980 | 8 |
| 4-B vs 1-S | -90.9% | -99.0% | -13860.9 | 6,151 | 12 |
| 5-B vs 8-S | -89.1% | -98.7% | 209485.8 | 36,363 | 5 |
| 6-I vs 8-S | -75.7% | -10.8% | 24543.2 | 2,428 | -5 |
| 7-R vs 8-S | -18.9% | -99.1% | -23302.1 | 940 | 0 |

Each comparison uses the spin control from the same half of the sequence. Negative changes mean less CPU, fewer retries, shorter latency or fewer misses. Two repeats on a shared guest give a sensitivity check. Keep each run visible because the controls themselves vary.

## How much of the tail came before send?

| Run | Dispatch p99 µs | RTT p99 µs | Max GET ms | Dispatch share | Prior reply wait s | Late GETs blocked | Payloads overdue |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-S | 24084.5 | 1667.1 | 204.890 | 80.63% | 128.109 | 2,284 | 0 |
| 2-R | 148111.4 | 3223.6 | 520.909 | 93.10% | 641.661 | 4,176 | 0 |
| 3-I | 373293.1 | 3231.7 | 718.857 | 96.79% | 1217.796 | 4,924 | 2 |
| 4-B | 12615.7 | 1390.6 | 162.872 | 79.67% | 102.305 | 2,001 | 0 |
| 5-B | 230686.7 | 7282.7 | 507.608 | 91.36% | 785.134 | 7,534 | 0 |
| 6-I | 45613.1 | 2146.3 | 395.401 | 89.96% | 288.038 | 2,992 | 0 |
| 7-R | 1144.8 | 1142.8 | 81.339 | 49.84% | 25.930 | 1,074 | 0 |
| 8-S | 21659.6 | 1161.2 | 322.357 | 87.70% | 202.079 | 2,038 | 0 |

Dispatch runs from the scheduled arrival to the first send attempt. RTT runs from that attempt to the verified reply. Dispatch share is a fraction of summed GET time. Prior reply wait sums time spent behind the previous command on each connection for late GETs. It can exceed the length of the trial because many requests can wait together. Percentiles of different components generally refer to different requests and cannot be added.

| Run | Waited ≥47.186 ms | Seconds missed on dispatch | On RTT | After removing prior waits |
|---|---:|---:|---:|---:|
| 1-S | 39 | 5 | 45 | 48 |
| 2-R | 1,515 | 14 | 53 | 55 |
| 3-I | 1,650 | 10 | 40 | 55 |
| 4-B | 23 | 9 | 40 | 60 |
| 5-B | 1,520 | 27 | 53 | 59 |
| 6-I | 439 | 11 | 31 | 50 |
| 7-R | 0 | 7 | 53 | 55 |
| 8-S | 365 | 7 | 55 | 55 |

All four numeric columns are **lower bounds**. The first counts GETs that spent at least 47,185,920 ns waiting for an earlier reply. This is the lower edge of the [original remote SSD p99 bin](remote-ssd.md#what-caused-the-47-ms-tail). The other columns count one-second windows. The dispatch and RTT columns can overlap. The last column gives every affected GET credit for removing the prior wait while keeping measured reply times fixed. A future system with a different arrival pattern or service time could behave differently.

**At least 5,551 GETs waited that long before send.** The two controls account for at least 404 of them. Across the eight runs, previous replies consumed 98.9% of summed dispatch time among late GETs. Yet even granting every blocked GET an on-time dispatch would still leave at least **437 of 480 seconds** above target under the fixed reply-time assumption. RTT alone establishes at least 370 misses. Queueing explains why the longest waits spread across commands. Improving dispatch alone would leave a large service-time problem.

The client measured aggregate wait statistics without tracing individual commands. The 188.243 ms maximum wait in 2-R includes scheduling delay around the call. It cannot by itself identify a slow syscall, a stalled host, or a particular delayed GET. On dedicated machines, align host scheduling and owner progress with the first slow exchange on each socket. Include an untraced control.

A [separate calculation on the original SSD minute](remote-ssd.md#which-gets-waited-the-entire-47-ms-before-send) uses consecutive arrivals to prove that at least 1,060 following GETs waited the full threshold. The two counts describe different workloads.

The [analysis](../ci/poll_report.py) takes the larger of two lower bounds, avoiding double counting.

1. Use the [dispatch p99 rank](../ci/pcie_wait.py) and allow the slowest requests to consume every nanosecond of dispatch delay unrelated to previous replies.
2. For each second, allow all the minute's on-time blocking to occur there. Give each [possible blocked late GET](../ci/read_interval_report.py) a wait one nanosecond below the threshold. If recorded blocking still exceeds that total, assign the excess to as few requests as possible, taking the largest allowed latency first. At most two GETs can exceed that second's p99.9 ceiling and at most 25 can exceed its p99 ceiling. Take the larger of this result and the dispatch rank bound within that second, then sum across disjoint seconds.

[Tests](../tests/poll_policy.py) compare these bounds to individual waits, including the earlier 109-request burst. The summary alone gives a lower bound of zero in that recording even though 76 GETs actually waited this long behind prior replies. A zero cannot rule out queueing.

## Storage and recovery

| Run | Target reads | Reads ≥5 ms | Of those, polls <250 µs apart | SET groups | Cleanups | Relocated pages | Bytes per SET payload byte |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-S | 487,097 | 207 | 2 | 26,883 | 62,204 | 662,163 | 15.47 |
| 2-R | 487,300 | 420 | 66 | 26,736 | 62,257 | 662,808 | 15.48 |
| 3-I | 487,443 | 515 | 0 | 26,690 | 62,292 | 663,237 | 15.49 |
| 4-B | 487,382 | 117 | 7 | 26,881 | 62,277 | 663,057 | 15.49 |
| 5-B | 487,414 | 597 | 18 | 26,606 | 62,283 | 663,108 | 15.49 |
| 6-I | 481,761 | 280 | 0 | 26,775 | 60,870 | 646,209 | 15.15 |
| 7-R | 487,311 | 60 | 0 | 26,958 | 62,258 | 662,826 | 15.49 |
| 8-S | 483,434 | 165 | 0 | 26,851 | 61,290 | 651,234 | 15.25 |

Target reads include checks and cleaning through shutdown. The [initiator counters](../src/nvme_stats.hpp) were sampled before shutdown and classify slow reads by the largest observed gap between owner polls. The byte ratio divides target write bytes by acknowledged SET payload bytes. It includes publication and relocation overhead. Physical NAND writes were unmeasured.

Of 2,361 reads taking at least 5 ms at the initiator, 2,268 included a gap of at least 250 µs between owner polls. The counters cannot match those reads to individual client delays. Keep physical controller timing separate from the software path.

Every owner accepted enough writes for a full foreground log span before cutoff. In 5-B three GETs finished during the 0.749 ms drain. Every other trial finished by cutoff. After each minute the harness killed the server and stopped the target. The [pre-start verifier](offline-live.md) checked all 16,000 keys without a target write. After reopening at a 95% cleaning threshold, a second scan over TLS matched all 15,001 persistent values and 999 expected expirations. The [report](../ci/poll_report.py) reconciles each owner's offline reads and online expiry work with independent target counters. The eight restarts cover 128,000 key checks on the same population. Physical power loss and the full 100-billion-key population remain untested here.

The [cleanup threshold comparison](headroom.md) kept round-robin polling and the separate producer fixed while varying when the server starts relocating records. Fewer controller writes helped in both runs against the default, but scheduled GET p99 remained above the target.

## Reproduce

The [archive](results/poll-policy) includes every stream, stopped inspection and cold verification receipt. Replay and check the tables locally.

```sh
python3 -B ci/poll_report.py
python3 -B tests/poll_policy.py
```

For a fresh experiment, use the [allocator image](allocator.md#reproduce) with three available client cores separate from the four storage owners and target. Use disposable storage only.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/poll_policy.sh
```

For an individual [live churn run](live-churn.md#run-on-a-dedicated-test-database), add `--prepare-values --poll-policy both` on Linux with two poll workers and 20 ordinary connections. Replace `both` with `idle`, `replies` or `spin` for the other measurements. Omitting the policy keeps the original uninstrumented polling behavior. The checker rejects partial counter sets and incompatible modes. A sealed interruption retains the selected policy and no completion counters.
