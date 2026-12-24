# Can a durable SET finish before an unrelated cold GET?

**Yes. Keep `--publish-during-gets` experimental.** During a controlled 120 ms read delay, the client saw the SET reply before the independent GET reply in all 16 enabled cases. The following GET on the writer's socket still took about 244 ms from the start of the pipeline. A faster acknowledgment alone does not establish a lower scheduled GET p99.

## Why measure this wait

The [47.25 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) exposed substantial waiting behind earlier replies. At least 6,933 of the slowest 8,160 GETs spent at least 80% of their latency there. There is no request trace from that run to establish which event first stopped progress.

In [four later virtual SSD traces](overwrite-cache.md#evidence-from-the-virtual-ssd), GETs spent 38.920 cumulative seconds in owner waits of at least 50 µs. For 8.913 seconds of that total the owner had checked an old key but had yet to submit the replacement. During 4.561 of those seconds another GET was reading storage. These intervals can overlap across commands. Some reads will be dependent or finish before staging. The estimate motivates an experiment and cannot predict the savings.

[Starting queued GETs earlier](probe-queue.md) can make a SET wait longer. The experiment keeps that read policy fixed and changes when a verified SET can begin publication.

A [four-owner follow-up](publication-gate.md) measures this policy with parallel checks for queued SETs. It counts why an owner waited and verifies outstanding reads against individual storage callbacks.

## Safety and ordering

Use [the server settings](server.md#optional-listener-rotation) for durable SPDK ring writes with asynchronous probes and work budgets. Add `--publish-during-gets` to opt in. Native and Seastar share the [reactor](../src/reactor.hpp).

1. The owner checks the old record and matches the full binary key before using its address. If verification fails or the candidate collides, the SET waits for the reads. The existing collision path can then do its full lookup.
2. Check the original requested key in every active GET slot, including detached readers. The first candidate can belong to a different key. A collision can require another lookup at GET completion. A reader for any key the group might change blocks early staging.
3. Check all possible followers up to the configured group limit of eight SETs. Each needs its own successful verification. An unchecked follower keeps the normal drain rule. Recheck the locator at join time. If an earlier group member changed it, leave the follower in the queue. An expiring SET cannot take followers. The deadline is set at staging.
4. The ring appends to free space. Existing read plans keep their extents because expiry and reclamation wait for the readers. The owner can start at most one such write group while the read slots remain continuously occupied. A failed eligibility check waits for the batch to drain without repeated scans.
5. The existing publication sequence still writes data, flushes, writes the commit page and flushes again before acknowledgment. A conflicting request waits. Connection order, file format and recovery are unchanged. The INFO counters count starts with reads in flight. They do not measure how many reads were still outstanding at acknowledgment.

## Fault checks

[The reactor tests](../tests/probe_queue.cpp) exercise binary keys, full values, same-key leaders and followers, unchecked followers, collisions, disconnections, multiple batches, expiry while waiting for the final GET, eight submission or completion faults and restart. The test device rejects a write that overlaps a pending read's pages.

[The crash simulator](../tests/crash.cpp) holds one cold GET across an overwrite of an 8 KiB value and across a group of two such overwrites. It cuts before each data extent, both flushes and the commit descriptor, and after the acknowledgment. It sweeps persisted lengths of 0, 1, 16, 512, 4,092, 4,095, 4,096, 8,192 and 12,288 bytes, capped at the command length. Only stable bytes go to a new device. Across 99 histories the independent key must survive and both updated keys must represent a single complete version. Any acknowledged update must be present. These simulated faults and the process failures below leave physical power loss untested.

## Socket order and restart

The [socket test](../tests/runtime_publish.py) uses 256-byte binary keys and 8 KiB values on an SPDK NVMe/TCP RAM device. It delays each device read by **120 milliseconds** to force separation. One client pipelines a SET and a GET of its key. A second client sends a GET for another key on the same owner after a requested 3 ms sleep. In the two-owner configuration both connections forward from owner 1 to owner 0. A single-owner series crosses from native to Seastar halfway through. Each row represents four updates, followed by SIGKILL and verification of both values at the next open.

| Owners | Runtime | Policy | SET reply ms | Other GET ms | Dependent GET verified ms |
|---:|---|---|---:|---:|---:|
| 1 | Native | Drain | 123.757–124.010 | 123.672–123.980 | 243.861–244.122 |
| 1 | Native | Overlap | 120.304–120.518 | 123.552–124.009 | 243.650–244.103 |
| 1 | Seastar | Overlap | 120.302–120.367 | 123.493–125.198 | 243.636–245.358 |
| 1 | Seastar | Drain | 124.260–124.750 | 124.198–124.691 | 244.329–244.868 |
| 2 | Native | Drain | 123.408–124.432 | 123.396–124.330 | 243.580–244.653 |
| 2 | Native | Overlap | 120.363–120.729 | 123.558–124.074 | 243.689–244.171 |
| 2 | Native | Overlap | 120.358–120.410 | 123.828–124.397 | 243.983–244.506 |
| 2 | Native | Drain | 123.763–124.674 | 123.707–124.663 | 243.914–244.821 |

[The recording](results/docker-publish-order.txt) gives owner count, runtime, arm, iteration, GET submissions during verification, publication starts during GETs and four nanosecond offsets from the SET send. The offsets measure sending the independent GET, observing the ACK, observing the other GET reply and verifying the pipelined GET. The client consumes that final reply after both others. Its timestamp is an upper bound on arrival. The per-request counters show all 32 independent GETs entered during the probe and all 16 enabled updates started publishing with one GET outstanding. The client observed the independent reply first in every control. All eight reopens matched.

An initial pilot polled INFO between requests. That query waited behind the SET in all four attempts, so no GET entered during verification and the fixture failed its coverage check. The corrected test samples counters after both replies. The Seastar runs used the POSIX timer fallback, lacked FIFO scheduling for the timer thread and each reported a 67 ms reactor stall. This is an ordering check. It cannot rank runtimes.

## Eight scheduled minutes

Each minute used a fresh 64 MiB SPDK NVMe/TCP RAM target in a shared Linux VM, four native owners and 20 persistent mutual TLS connections with AUTH. The client scheduled 16,000 commands per second, 816,000 GETs and 144,000 SETs per minute. The 7,820 mixed-width records included keys up to 256 bytes and values of 1, 4 and 8 KiB. Some writes requested PX 100. The log used packing, active expiry, read depth eight, a 93% cleaning trigger, durable groups of up to eight and asynchronous overwrite checks on plain SETs. Page caching, exact key caching, early verification and parallel group verification were off. Both policies used `--resume-gets probes`.

The first four runs add **120 microseconds** per device read. The last four use the RAM target directly. Each block runs drain, overlap, overlap, drain. Compare adjacent runs in each order. GET and SET latency begin at scheduled arrival. RTT begins at send. No prior wait keeps the measured time from the later of scheduled arrival or verification of the preceding reply through reply verification. This still includes local dispatch. Late GETs took at least 250 µs. A missed second had more than 1% late GETs.

| Added delay | Policy | Groups started during GETs | Outstanding GETs | GET p99 ms | RTT p99 µs | No prior wait µs | SET p99 ms | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 120 µs | Drain | 0 | 0 | 2.863 | 734.2 | 830.5 | 3.441 | 60,200 | 60 |
| 120 µs | Overlap | 46,639 | 54,038 | 0.902 | 706.6 | 806.9 | 1.296 | 54,887 | 60 |
| 120 µs | Overlap | 46,342 | 53,751 | 10.928 | 733.2 | 828.4 | 11.092 | 59,314 | 60 |
| 120 µs | Drain | 0 | 0 | 3.527 | 742.4 | 833.5 | 4.268 | 61,614 | 60 |
| None | Drain | 0 | 0 | 10.568 | 562.2 | 748.5 | 10.912 | 39,109 | 60 |
| None | Overlap | 920 | 1,279 | 0.861 | 501.2 | 664.6 | 1.133 | 31,329 | 60 |
| None | Overlap | 881 | 1,192 | 5.464 | 515.1 | 668.7 | 5.603 | 33,608 | 60 |
| None | Drain | 0 | 0 | 0.753 | 460.8 | 635.9 | 0.888 | 28,315 | 60 |

**The earlier policy in each pair lost on scheduled GET p99.** Overlap won twice, drain won twice. In both delayed pairs overlap cut the count of late GETs, even in run 3 with a much worse p99. The enabled minutes started 92,981 groups during unrelated reads with delay and 1,801 without it. All 480 seconds missed the target.

The [eight runs](results/docker-publish-gets.jsonl) used identical client and server binaries. They accepted all **7,680,000 commands**. After each process kill the ordinary server reopened with overlap off. All **62,560** value and expiry checks matched the client ledger. Each restart checks the same size population. These totals cannot establish larger live capacity or physical power-loss safety.

## Where the tail came from

| Run | Blocked GETs | Wait s | Started by SET s | Wait left s | Replayed p99 ms | Late with no prior wait | Worst queue starts with | First service ms |
|---:|---:|---:|---:|---:|---:|---:|---|---:|
| 1 | 9,974 | 408.671 | 77.723 | 372.233 | 1.221 | 56,253 | GET | 9.472 |
| 2 | 5,926 | 114.742 | 31.433 | 91.714 | 0.874 | 52,620 | GET | 6.188 |
| 3 | 10,914 | 989.727 | 142.339 | 873.692 | 4.010 | 54,597 | GET | 19.425 |
| 4 | 10,246 | 192.827 | 45.560 | 137.566 | 1.118 | 57,718 | GET | 1.454 |
| 5 | 12,148 | 684.071 | 166.600 | 518.006 | 3.633 | 31,370 | SET | 58.285 |
| 6 | 7,250 | 274.028 | 52.892 | 201.762 | 0.792 | 27,335 | GET | 121.689 |
| 7 | 9,736 | 689.572 | 139.572 | 387.817 | 0.900 | 28,037 | SET | 46.919 |
| 8 | 5,215 | 214.573 | 55.033 | 191.765 | 0.728 | 25,325 | SET | 2.583 |

Wait is cumulative time GETs spent waiting for earlier verified replies on their connection. The SET column assigns a wait to the first command in that unbroken queue. The [replay](../tools/queue_origins.hpp) gives that first command zero service time for its followers and preserves measured later service. Wait left and replayed p99 use that replay. The final two columns identify the first command in the queue producing the longest GET wait. The simulation changes no other measured durations and cannot predict how a server would respond to a different workload.

Across these local trials, queues beginning with SET accounted for **19.93%** of cumulative GET waiting, far below the [94.69% on later virtual SSD runs](queue-origins.md). Removing *all* waiting for earlier replies still leaves **333,255 of 368,376** late GETs above budget and p99 between 635.9 and 833.5 µs. The client, storage and server share this VM. The two environments have different sources of delay.

| Run | Longest prior command | Ready to send ms | Send to verified ms | Gap before send ms | Gap after send ms | Peak second by wait | Share of wait |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | SET | 0.072 | 84.946 | 0.000 | 60.285 | 13 | 95.9% |
| 2 | SET | 0.014 | 18.776 | 0.000 | 17.610 | 8 | 95.3% |
| 3 | GET | 48.808 | 1.355 | 47.554 | 0.000 | 3 | 93.2% |
| 4 | SET | 0.013 | 21.137 | 0.013 | 17.217 | 58 | 49.1% |
| 5 | GET | 61.600 | 8.449 | 30.400 | 0.000 | 53 | 80.1% |
| 6 | GET | 10.018 | 111.670 | 0.000 | 88.591 | 48 | 78.1% |
| 7 | SET | 0.035 | 46.885 | 0.035 | 41.164 | 44 | 94.9% |
| 8 | SET | 0.035 | 23.375 | 0.035 | 19.925 | 40 | 55.5% |

For each GET with the longest wait, take the predecessor with the longest service since the queue last emptied. Split its service at the client's send timestamp. Ready is the later of scheduled arrival and verification of the previous reply. Send is recorded before initiating the request. The independent clock sampler requests a 5 ms sleep on another vCPU. For each second the harness keeps the longest interval between samples beginning in that second. Each gap column gives the largest intersection of a retained interval with that part of service, on the same monotonic clock. The last two columns find the scheduled second contributing the most total wait across all connections. This can be a different second than the longest individual wait.

- In run 3 a GET spent **48.808 ms** ready before send and **1.355 ms** from send through reply. An interval of 47.554 ms without clock samples fell entirely before send. The third second contributed 93.2% of cumulative waiting. In run 5, with no added device delay, a GET spent **61.600 ms** ready before send.
- In run 7, a SET spent just **35 µs** ready before send and 46.885 ms through reply. A 41.164 ms interval between clock samples overlapped the latter. The send-to-reply time includes network, server, storage and client scheduling. A gap on a separate vCPU can coincide with any of them.

| Run | Peak due | Peak second | Due at end | Drain ms | Peak GET wait ms | Earlier commands | Longest earlier service ms | Largest sampler gap ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 8 | 1 | 1 | 0.117 | 167.077 | 84 | 85.018 | 60.285 |
| 2 | 4 | 39 | 1 | 0.106 | 77.334 | 104 | 18.789 | 17.610 |
| 3 | 2,625 | 3 | 1 | 0.112 | 266.584 | 110 | 50.164 | 47.554 |
| 4 | 86 | 58 | 1 | 0.110 | 67.387 | 17 | 21.149 | 22.377 |
| 5 | 201 | 49 | 0 | 0.000 | 185.729 | 41 | 70.050 | 39.266 |
| 6 | 1,163 | 48 | 0 | 0.000 | 122.168 | 2 | 121.689 | 88.591 |
| 7 | 197 | 53 | 9 | 3.693 | 218.422 | 75 | 46.919 | 44.027 |
| 8 | 1,116 | 39 | 0 | 0.000 | 115.456 | 88 | 23.410 | 22.482 |

Peak due counts commands incomplete at the worst one-second boundary. Drain is time to finish after 60 seconds. Earlier commands counts predecessors in the queue of the longest-waiting GET. In run 3, 110 predecessors produced **266.584 ms** of waiting even though none needed more than **50.164 ms** of service. The largest sampler gap is over the whole run.

**Decision.** Leave the option off. The order-dependent results and pauses before sending a request make this shared VM unsuitable for choosing a default. They show how a brief stall can spread across replies. They cannot establish the initiating event in the original cloud run. On separate client and physical storage hosts, retain client readiness, send and reply times, owner progress, device callbacks and both durability barriers for the first late exchange and its followers. Check service against 250 µs even when there is no previous reply to wait for.

## Reproduce

Use the [isolated Docker setup](allocator.md#reproduce) with SPDK, Seastar, private networking, 12 logical CPUs and a fresh output mount. These commands create private RAM targets. From the writable build directory, run the socket test separately from the mixed workload.

```sh
bash /src/ci/stall.sh runtime-publish > /out/socket.log 2>&1
grep '^PUBLISH' /out/socket.log > /out/order.txt
export TOWER_QUEUE_ORIGINS=1
bash /src/ci/stall.sh publish-gets-delay
bash /src/ci/stall.sh publish-gets
python3 -B /src/ci/queue_trial_report.py --probe-queue publish --collect /out > /out/publish.jsonl
python3 -B /src/ci/queue_trial_report.py --probe-queue publish --results /out/publish.jsonl --logs /out
```

From the repository root, verify the [published summaries](results/docker-publish-gets.jsonl) and the ordering, fault and recovery assertions. The [evidence test](../tests/probe_queue_results.py) checks the workload schedule, binary identities, unique client captures, overlap counters, recovery results and tables. Checking the raw logs again requires the original output mount.

```sh
cmake --build build --target probe_queue_tests crash_tests expiry_replay
./build/probe_queue_tests
./build/crash_tests
python3 -B ci/queue_trial_report.py --probe-queue publish --results docs/results/docker-publish-gets.jsonl
python3 -B tests/probe_queue_results.py ./build/expiry_replay
python3 -B tests/fill_results.py
```
