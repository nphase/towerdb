# When the polling client and server slow down together

**The client waited behind earlier replies for 99.54% of the slowest reads' elapsed time in a local run with 43.84 ms GET p99.** Its GET p99 was 43.12 ms from scheduled arrival to dispatch and 285 µs from dispatch through reply verification. Those are independent percentiles. The percentage uses the actual 8,160 slowest scheduled reads.

This run came close to the [47.25 ms virtual SSD result](remote-ssd.md#what-caused-the-47-ms-tail) with every GET served without a storage submission. The local fixture runs the client, database and file-backed NVMe/TCP target in the same Linux VM. It produced one major burst around 40 seconds. The remote incident involved two hosts, uncached reads and seven bursts roughly nine seconds apart. A similar percentile does not establish a common trigger.

## What the recording caught

- **Delays across the VM.** In the two runs with polling thread timestamps, both client threads and all four server owners had 35 simultaneous long intervals. In 31 of them the server recorded no new request admission, issue, reply readiness or send completion. In the longest joint interval, one client thread was inside a 36.0 ms visit to a socket whose next request was not yet due. That visit made no TLS call. The other thread was on a read. No server milestone occurred during their 35.5 ms overlap with all four owners.
- **A reply already sent.** In worker5 the longest delay between the end of a server write and the client's first plaintext was 89.561 ms, for request slot 70,415. During 89.359 ms of that delay the client thread was in long steps on *other* connections. A single step after finishing slot 70,471 lasted 72.681 ms. It included client accounting and preparation for another request. A gap at this point cannot be attributed entirely to the network.
- **Catching up.** In worker2, 2,872 of the slowest 8,160 reads were waiting on an earlier reply during a six-thread interval. Of their cumulative 827.008 seconds of waiting, 14.4% fell inside one of those intervals and 66.2% came after each read's last overlap. In worker5 those shares were 22.0% and 42.4%. Much of the cost remains while earlier requests are completing. These counts do not identify which event started each queue.
- **CPU clocks.** None of the 841 client steps lasting at least 1 ms had a thread CPU upper bound at or below 20% of elapsed time. The 36 ms idle visit had an upper bound near 50 ms. The clocks cannot distinguish actual execution, a virtual CPU pause or scheduling effects here.

All four trials accepted all 576,000 timed durable SETs. After the replies drained, each forced server restart with the cache disabled verified 58,000 live values or expected expirations. These 232,000 checks use the same population as the [eight earlier local restarts](socket-endpoints.md). The [guarded virtual PCIe results](remote-ssd.md#recovery-coverage) remain a separate test.

## Why these runs cannot rank implementations

The two controls without worker recording reached 3.76 s and 933 ms GET p99. The first still had 57,300 pending requests at the scheduled end and took another 1.77 s to drain. All requests retain their original arrival times. Including a separate response-only test before each minute, running on fresh targets and reversing the order did not eliminate the variation. The two instrumented minutes also differed by a factor of five. These measurements do not show that enabling the recorder improves performance.

The [independent host probe](host-progress.md) subsequently observed progress on macOS during 14 intervals with no server milestone and no echo timestamp from another Linux CPU. It also found three intervals with evidence of activity on the separate Linux CPU.

For the next comparison, place the load generator on a separate host with dedicated CPUs. Add independent progress measurements outside the guest where available. Preserve the client order, both write barriers and the response-only control. Compare the original and rotated descriptor layouts under the same load. A network stack or runtime switch alone would leave the independent pauses unmeasured.

## Results

| Run | GET p99 µs | RTT p99 µs | SET p99 µs | GET p99.9 ms | GETs ≥47.186 ms | ≥80% blocked | Missed seconds |
|---|---:|---:|---:|---:|---:|---:|---:|
| worker2 | 43,843.6 | 284.7 | 44,695.6 | 327.680 | 7,980 | 7,950 | 13 |
| tls2 | 3,762,290.7 | 1,006.6 | 3,762,290.7 | 3,909.091 | 58,155 | 58,091 | 35 |
| tls5 | 933,232.6 | 2,314.2 | 934,281.2 | 1,039.139 | 58,429 | 58,268 | 59 |
| worker5 | 225,181.7 | 1,081.3 | 226,492.4 | 459.801 | 16,890 | 16,745 | 60 |

| Run | Steps ≥1 ms | Low CPU | After send ≥1 ms | Socket gap | Worker steps | Other socket | Low CPU steps | Both workers | Four owners |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| worker2 | 205 | 0 | 229 | 200 | 178 | 144 | 0 | 29 | 4 |
| worker5 | 636 | 0 | 999 | 890 | 807 | 707 | 0 | 46 | 18 |

| Run | Blocked s | Worker steps s | Low CPU s | Both workers s | After send s | In socket gap s | In worker steps s | On other sockets s | Low CPU after send s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| worker2 | 1,619.803 | 596.954 | 0.000 | 211.640 | 149.405 | 113.614 | 79.849 | 66.659 | 0.000 |
| worker5 | 2,983.784 | 1,374.069 | 0.000 | 765.779 | 316.400 | 252.149 | 203.801 | 185.836 | 0.000 |

| Run | Six-thread intervals | No server milestones | Longest ms | Overlapping reads | Their blocked s | Direct overlap s | After last overlap s |
|---|---:|---:|---:|---:|---:|---:|---:|
| worker2 | 9 | 9 | 17.138 | 2,872 | 827.008 | 119.231 | 547.353 |
| worker5 | 26 | 22 | 35.501 | 6,311 | 2,497.908 | 548.932 | 1,058.683 |

| Run | Longest joint interval starts at s | Worker | Step | Slot | Step ms | CPU upper ms |
|---|---:|---:|---|---:|---:|---:|
| worker2 | 39.788489 | 0 | R | 635,802 | 17.441 | 17.509 |
| worker2 | 39.788489 | 1 | R | 635,739 | 30.988 | 31.044 |
| worker5 | 15.359100 | 0 | I | 245,752 | 36.023 | 49.688 |
| worker5 | 15.359100 | 1 | R | 245,733 | 53.725 | 53.754 |

## Reading the tables

The [four summaries](results/docker-worker-gaps.jsonl) cover new, separate trials. The controls retain the client and server TLS timestamps. Only the worker trials also capture individual polling steps. None adds a socket readiness probe to the client.

- The first table measures from the scheduled arrival, except for RTT which starts at dispatch. The 47.186 ms threshold uses the exact lower edge of the [original p99 bin](remote-ssd.md#what-caused-the-47-ms-tail). The next count requires at least 80% of that same GET's elapsed time to be spent waiting for earlier replies. Each missed second has scheduled GET p99 at or above 250 µs.
- In the second table, the first two counts are worker steps. The remaining counts are requests of either type. **After send** runs from the return of the final server write to the client's first positive TLS read, truncated to zero if those events occur in the opposite order. For exchanges with at least 1 ms after send, count those with at least 80% of this interval inside each listed condition. The conditions overlap. Socket gap means the longest interval between checks of that connection during the exchange. Worker steps are individual intervals of at least 1 ms between progress marks on its polling thread. Other socket counts only such steps associated with another connection.
- The third table measures cumulative seconds spent behind earlier commands by the slowest 8,160 GETs in each minute. Columns through **Both workers** describe the full wait. The final five columns describe the part after a preceding server write returned and before the client observed plaintext. Count time once per blocked read. More than one read may be waiting at a time. Never sum the overlapping columns.
- The fourth table intersects both client threads and all four server owners. **No server milestones** means no admission, issue, reply readiness or send completion strictly inside the overlap. Other work can still occur inside a phase. For each of the slowest GETs whose prior wait touches an overlap, count the full wait, its intersection with those intervals, and the time between its last overlap and verification of the preceding reply. Earlier time and gaps between overlaps account for the remainder.

The last table lists the active client steps during each minute's longest joint interval. The full steps can extend outside the joint interval. Slots start at zero. The run suffix selects cache fixture 2 or 5. Each trial uses a new file-backed target.

## How the clocks work

These tests use the [local socket fixture](socket-endpoints.md#measurements-and-checks). Each of the two polling threads visits ten persistent mutual TLS connections. Each visit attempts at most one nonblocking transfer. The [scratch client](../tools/latency.cpp) records a mark before checking a connection, one when it verifies a complete reply, and one at the end of the loop. The [recorder](../tests/worker_progress.hpp) keeps the gap end for each request and every worker step that lasts at least 1 ms. The label describes which operation was starting at the previous mark.

| Label | Work that can occur before the next mark |
|---|---|
| I | Checking a connection whose next request is not yet due |
| W | Setting up a request or trying a nonblocking write |
| R | Trying a nonblocking read and checking available bytes |
| C | Recording a completed request and preparing the next one |

The client samples its thread CPU clock roughly every 100 µs and at the end of each long step. The difference between a sample taken before the start mark and one taken after the end mark gives an upper bound on the thread CPU time charged to that step. **Low CPU** requires this bound to be at most one fifth of elapsed time. The bound includes work outside the step and can exceed its duration. A high bound does not establish that the physical processor executed client code throughout the interval. Use the same monotonic time domain only within a single VM.

The [analyzer](../ci/worker_report.py) matches the saved socket gaps, client exchange order, server writes and per-thread steps. It checks which sockets belong to each worker. For the simultaneous intervals it requires at least 5 ms of continuous overlap between individual steps or [owner phases](owner-watch.md). An isolated 4 ms delay is excluded even if many other steps were also slow. The saved results include the steps, the boundaries of the joint intervals, server milestone counts, the longest observed post-send delay, and totals for both latency cohorts. Recomputing the joins requires the raw recordings.

## Reproduction

From the repository root run `python3 -B ci/worker_report.py --results docs/results/docker-worker-gaps.jsonl` to print the tables and `python3 -B tests/worker_results.py` for the regression checks.

To repeat the experiment, use the [Linux SPDK scratch build](socket-endpoints.md#reproduction) and four unused output directories. Run each minute separately without other benchmark or analysis tasks on the machine.

```sh
python3 -B /src/ci/maintenance_trial.py worker1 --cache 2 --sockets tls --worker-gaps
python3 -B /src/ci/maintenance_trial.py worker2 --cache 2 --sockets tls
python3 -B /src/ci/maintenance_trial.py worker3 --cache 5 --sockets tls
python3 -B /src/ci/maintenance_trial.py worker4 --cache 5 --sockets tls --worker-gaps
python3 -B /src/ci/worker_report.py --collect worker1 worker2 worker3 worker4 > workers.jsonl
python3 -B /src/ci/worker_report.py --results workers.jsonl
```
