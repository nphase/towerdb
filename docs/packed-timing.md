# Where mixed-size reads spent their time

**A backlog on the client connection explains most of the 47 ms tail in this experiment.** In four traced runs, 99.7% of GETs taking at least 47.186 ms had already waited that long for the preceding reply. Even after subtracting that wait, every run still exceeded the 250 µs late-read allowance.

## Four minutes at 4,194,304 keys

Each minute repeats the [mixed-size workload](packed-capacity.md#population-and-workload) from a fresh load. Each key is 256 bytes. The synthetic value mix averages 236 bytes and includes 128-byte, 512-byte and 8 KiB values. Each run schedules 960,000 requests at 16,000/s, with the same **815,808 GETs and 144,192 durable SETs**. Keys are persistent. Each SET writes a new version and every GET verifies the selected version. The decoder re-sorts the raw measurements to check the overall and per-size GET p99 and p99.9. Reported percentiles use the [client histogram](../src/histogram.hpp) bin ceilings, capped at the maximum observed latency.

We reversed the order on the second pass. `full` and `full2` use the ordinary read scheduling policy. `advance` and `advance2` enable [independent reads](independent-gets.md) during publication. The tests use the same timing binaries, native reactor, four SPDK NVMe/TCP controllers, no TowerDB data cache, an eight-byte index and an experimental 512-page descriptor rotation. The data area never reached the 95% cleaning trigger.

| Run | GET p99 ms | p99.9 ms | Send to reply p99 ms | Late | Late after prior wait removed | Missed seconds | Ready ms | Verified |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| full | 1,436.549 | 1,583.350 | 3.383 | 323,060 | 199,183 | 60 | 3,410.095 | 4,194,304 |
| advance | 281.018 | 476.054 | 0.705 | 36,701 | 23,960 | 27 | 2,923.335 | 4,194,304 |
| advance2 | 910.164 | 1,049.625 | 2.191 | 153,752 | 88,067 | 56 | 3,559.459 | 4,194,304 |
| full2 | 511.181 | 657.457 | 0.956 | 54,370 | 32,092 | 44 | 3,043.058 | 4,194,304 |

**Late** means at least 250 µs from scheduled arrival to verified GET reply, including backlog and drain. The allowance is 8,158 out of 815,808. The next column subtracts only each request's own wait for its preceding reply. The send-to-reply clock starts later, when the client begins sending. Percentiles in these columns can refer to different requests.

**Keep independent reads opt-in.** Advancing queued reads coincided with fewer late GETs in the first comparison and more in the reversed comparison. GET time inside the target and on the way to it also varied substantially. Two comparisons in a shared VM cannot isolate a scheduling benefit or measure tracing overhead. For the same population without the server and target clocks, see the [earlier two minutes](packed-capacity.md#latency-by-size).

The following counts cover the timed workload only. New arrivals are GETs admitted during a write with maintenance due. From queue counts GETs served from the queue during a write. Passed a blocker counts the subset that advanced past a blocked head. Checks counts entries examined behind that head. Zeroes in the controls refer to those specific paths. Either policy can serve a new, nonconflicting read during a write when the usual conditions permit it.

| Run | Reads | Writes | Flushes | Commits | New arrivals | From queue | Passed a blocker | Checks |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| full | 960,045 | 262,251 | 262,146 | 131,073 | 0 | 0 | 0 | 0 |
| advance | 960,046 | 285,009 | 284,996 | 142,498 | 1,009 | 3,251 | 251 | 979 |
| advance2 | 960,048 | 274,049 | 274,008 | 137,004 | 3,544 | 14,754 | 1,287 | 4,494 |
| full2 | 960,044 | 283,664 | 283,644 | 141,822 | 0 | 0 | 0 | 0 |

## Controller traffic and recovery

| Run | 8 KiB p99 ms | Late | Allowed | Timed bytes written | Bytes per value byte | Reader peak KiB | Check s |
|---|---:|---:|---:|---:|---:|---:|---:|
| full | 1,417.675 | 2,564 | 63 | 1,083,461,632 | 31.79 | 81,252 | 277.48 |
| advance | 200.278 | 296 | 63 | 1,176,678,400 | 34.52 | 79,248 | 462.29 |
| advance2 | 898.630 | 1,259 | 63 | 1,131,786,240 | 33.21 | 79,268 | 328.68 |
| full2 | 526.385 | 457 | 63 | 1,171,169,280 | 34.36 | 79,220 | 271.00 |

Per run, 6,397 GETs selected 8 KiB values. These are under 1% of reads, so check that class separately. The timed bytes column subtracts the initial 4,454,584,320 bytes from controller writes. Its ratio divides by 34,083,840 SET value bytes. Writes include data, keys, padding and descriptors. This measures controller traffic on RAM images. It cannot quantify NAND wear.

After the final replies, the fixture killed the database and target with SIGKILL. It reopened the same images using the ordinary server binary with [eight concurrent recovery reads per owner](replay-depth.md). Ready time includes server launch and authentication, excluding target setup. Reader peak is the server's high-water memory mark through verification. Check time includes all GETs and PTTLs. Other local work overlapped parts of verification. Do not use scan duration to rank policies.

All 576,768 timed writes succeeded. Across the four restarts the verifier completed 16,777,216 checks of the latest value and PTTL of −1, covering the same 4,194,304 distinct keys each time. The final version digest matched across all four schedules. Recovery and verification wrote zero bytes and preserved the namespace hashes. This is process-loss recovery after a drained workload. The largest simultaneous population remains 4,194,304, about 0.0042% of the 100 billion goal. Testing interrupted writes, power loss and sustained reclamation at that capacity requires independent hardware.

## Where the 47 ms delays came from

The [original remote SSD measurement](remote-ssd.md#how-many-commands-were-ahead-when-each-get-was-due) supplied the 47.185920 ms threshold. This experiment has a different workload, number of sockets, transport to storage and backing medium. It tests whether a similar queue forms locally. It cannot identify the physical cause of that historical event.

Every GET in the next table took at least the threshold from its scheduled time. **Prior** counts requests whose preceding reply alone exhausted that interval. **Own** counts requests that spent at least that long after their connection was free and the arrival was due. **Both** is the intersection. The rest needed those two delays combined. A queue starts when the preceding reply is ready by the next due time. **All shorter** counts queues in which every GET and SET through the first qualifying GET took less than 47.185920 ms on its own.

| Run | GETs ≥47.186 ms | Prior | Own | Both | Combined only | Queues | All shorter |
|---|---:|---:|---:|---:|---:|---:|---:|
| full | 97,679 | 97,382 | 147 | 121 | 271 | 177 | 136 |
| advance | 13,606 | 13,588 | 24 | 24 | 18 | 16 | 16 |
| advance2 | 60,654 | 60,414 | 89 | 69 | 220 | 145 | 117 |
| full2 | 17,315 | 17,301 | 29 | 29 | 14 | 16 | 16 |

Prior wait alone accounted for **188,685 of 189,254** qualifying GETs. In **285 of 354** queues, no single exchange needed 47.186 ms on its own through the first crossing. This also happened with [smaller populations](queue-onset.md).

The next table follows each run's single worst GET back to the first request in its continuous queue. Span starts at that first due time. Own covers only the final GET after its prior wait. The last five columns sum work across the queue, including that GET. Inside target covers only GET execution. SET target is a subset of All SET. The other stages, including dispatch and replies, are omitted here.

| Run | GETs | SETs | Max GET ms | Own ms | Span ms | GET queue ms | To target ms | Inside target ms | All SET ms | SET target ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| full | 189 | 35 | 1,630.755 | 2.128 | 1,853.755 | 598.758 | 377.884 | 311.138 | 244.073 | 14.535 |
| advance | 97 | 16 | 510.633 | 2.939 | 622.633 | 29.691 | 196.990 | 10.802 | 144.123 | 15.409 |
| advance2 | 244 | 41 | 1,094.671 | 2.022 | 1,378.671 | 136.395 | 362.908 | 134.427 | 344.291 | 33.516 |
| full2 | 140 | 36 | 683.720 | 8.200 | 858.720 | 363.069 | 117.222 | 64.008 | 151.892 | 8.581 |

In the first run the slowest GET waited 1,628.627 ms behind previous replies and took another 2.128 ms itself. It was the 224th exchange in a continuously occupied queue. Earlier GETs accounted for most of the accumulated time. A request reaching this tail can have a very short storage operation of its own.

## Owner queues and the read path

From dequeue on the storage owner through the start of command processing, split the time into four disjoint parts. A commit runs from publication submission through the final flush, merging shared groups. A phase is an owner loop interval of at least 250 µs. Both means the intervals overlap and Neither is the remaining time. The last column counts a subset of phase overlap where the owner's thread CPU time was bounded above by 10% of the interval. A high upper bound does not prove that the thread was running. Simultaneous requests can each wait over the same interval.

| Run | Wait ms | Commit only | Phase only | Both | Neither | Low CPU subset |
|---|---:|---:|---:|---:|---:|---:|
| full GET | 44,721.757 | 18,379.065 | 5,426.659 | 4,928.744 | 15,987.288 | 13.166 |
| full SET | 25,766.786 | 8,520.514 | 3,767.290 | 1,992.925 | 11,486.057 | 5.804 |
| advance GET | 1,953.776 | 92.586 | 507.388 | 20.174 | 1,333.629 | 0.003 |
| advance SET | 3,211.585 | 1,251.946 | 482.961 | 358.007 | 1,118.670 | 1.181 |
| advance2 GET | 8,867.076 | 549.260 | 2,081.081 | 219.871 | 6,016.864 | 4.052 |
| advance2 SET | 13,180.561 | 5,217.912 | 1,497.315 | 1,459.054 | 5,006.280 | 4.052 |
| full2 GET | 8,967.664 | 3,266.335 | 1,067.312 | 1,601.847 | 3,032.169 | 0.000 |
| full2 SET | 4,282.301 | 1,450.230 | 423.269 | 265.839 | 2,142.962 | 0.000 |

With independent reads enabled, 5.8% and 8.7% of GET queue time overlapped a commit, compared with 52.1% and 54.3% in the controls. The policy changed where requests waited. Scheduled GET p99 moved in opposite directions in the two comparisons.

The next table counts which step first crossed **250 µs** from the scheduled GET arrival. Each late GET contributes exactly once. The following table gives the total time in each step across all 815,808 GETs, excluding prior waits.

| First crossing | full | advance | advance2 | full2 |
|---|---:|---:|---:|---:|
| prior | 216,842 | 25,769 | 116,421 | 37,094 |
| dispatch | 10,079 | 349 | 1,855 | 716 |
| admission | 21,241 | 1,481 | 7,094 | 2,743 |
| forward | 11,831 | 1,140 | 5,252 | 1,911 |
| queue | 6,884 | 522 | 1,476 | 1,184 |
| plan | 452 | 28 | 134 | 88 |
| to_target | 24,038 | 3,599 | 9,816 | 4,906 |
| target | 9,719 | 1,242 | 3,479 | 1,773 |
| to_callback | 7,868 | 914 | 3,049 | 1,485 |
| consume | 1,089 | 162 | 426 | 203 |
| return | 4,343 | 494 | 1,717 | 811 |
| reply | 8,674 | 1,001 | 3,033 | 1,456 |

| Time in ms | full | advance | advance2 | full2 |
|---|---:|---:|---:|---:|
| dispatch | 15,585.384 | 1,556.016 | 6,180.627 | 2,475.660 |
| admission | 36,435.031 | 9,200.312 | 19,923.549 | 12,413.036 |
| forward | 25,125.231 | 3,901.233 | 14,941.163 | 5,210.538 |
| queue | 44,721.757 | 1,953.776 | 8,867.076 | 8,967.664 |
| plan | 1,498.798 | 874.708 | 1,278.036 | 1,029.820 |
| to_target | 65,074.753 | 14,366.497 | 41,829.399 | 16,617.180 |
| target | 30,569.136 | 5,532.331 | 17,525.861 | 6,806.988 |
| to_callback | 19,488.694 | 6,123.283 | 12,147.211 | 6,858.652 |
| consume | 2,466.319 | 992.872 | 1,801.799 | 1,110.369 |
| return | 18,342.832 | 3,233.774 | 11,189.963 | 4,157.586 |
| reply | 22,306.624 | 6,919.778 | 13,668.564 | 7,903.499 |

- **Prior** ends when the preceding reply on the same connection completes, or at the due time if later. **Dispatch** ends when the client starts sending.
- **Admission** includes the inbound TLS and socket path through server admission. **Forward** ends when the storage owner dequeues the request. A local request has no forwarding delay. **Queue** ends at issue on the owner.
- **Plan** ends at the NVMe read submission marker. **To target** ends at target execution entry. **Target** ends when SPDK completes the operation there. **To callback** covers the return and progress on the initiator. **Consume** ends when the result is ready on the owner.
- **Return** covers any handoff to the socket owner. **Reply** includes response delivery and client verification.

## What would one faster stage change?

Keep the measured schedule and shorten one part of every eligible command. On each connection recompute the next finish as the later of the new prior finish and the original due time, plus the remaining own cost. This propagates savings through the queue. It freezes all other costs, including scheduling gaps and group membership. It is an accounting exercise, and cannot predict the performance of a modified server.

| Removed | full | advance | advance2 | full2 |
|---|---:|---:|---:|---:|
| none | 323,060 | 36,701 | 153,752 | 54,370 |
| admission | 285,852 | 32,303 | 136,275 | 47,901 |
| forward | 296,373 | 33,381 | 137,684 | 49,560 |
| queue | 261,881 | 32,790 | 135,509 | 42,829 |
| to_target | 259,087 | 26,138 | 116,422 | 41,741 |
| target | 295,015 | 33,832 | 139,772 | 50,261 |
| to_callback | 305,636 | 34,238 | 145,330 | 51,521 |
| get_io | 210,864 | 20,732 | 92,657 | 34,668 |
| delivery | 281,127 | 31,444 | 132,569 | 47,877 |
| publication | 301,071 | 33,477 | 139,754 | 50,194 |
| set | 269,579 | 30,223 | 122,897 | 44,934 |
| storage | 189,937 | 17,486 | 78,955 | 30,629 |
| no_slow | 282,237 | 31,327 | 127,183 | 45,026 |
| no_service | 0 | 0 | 0 | 0 |

Each entry counts GETs still taking at least 250 µs. The allowance is 8,158 per run. Admission, forwarding, owner queue and delivery apply to both operations. Delivery combines return and reply. The three individual storage steps apply to GETs. `get_io` removes all three from submission through callback. `publication` removes SET publication through the final flush. `storage` removes both intervals. `set` removes all own costs for writes. `no_slow` caps each exchange's own cost at 5 ms. Removing all service is the zero check.

**Start the next test at read submission.** Of the three GET storage intervals, removing the time from submission to target execution reduced late reads the most in every run. This interval includes initiator work, NVMe/TCP and target scheduling. The measurement cannot separate those contributions. Even removing all GET I/O and all SET publication time together leaves between 17,486 and 189,937 late reads. Keep both flushes. Compare the initiator's send and progress times with the target's receive and scheduling times on dedicated hosts, using local clocks at each endpoint and interleaved uninstrumented controls. Direct PCIe requires its own measurement.

The [follow-up](packed-path.md) joins successful send and receive calls to the target execution on the same kernel. It includes a control with ordinary binaries. Independent hosts still need endpoint-local clocks.

## What happened after read submission

**The long waits were almost entirely after the submission call returned.** For 2,075 GETs, at least 5 ms passed from the issue marker in [the initiator](../src/nvme.cpp) until target execution. Of those, 2,072 still had at least 5 ms to wait when [the reactor](../src/reactor.hpp) recorded the return from submission. The post-return interval accounted for 99.936% of the total 26.253 seconds across those 2,075 reads. The return marker cannot tell us when a packet reached the wire.

| Run | To target | Before | After | Time after | Whole | Part or whole | Joint | ≥47.186 ms | Of those with a gap | Touched | All gaps | Gap ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| full | 871 | 0 | 870 | 99.986% | 16 | 699 | 248 | 28 | 28 | 184 | 233 | 2466.475 |
| advance | 112 | 0 | 112 | 99.990% | 2 | 93 | 42 | 13 | 13 | 15 | 20 | 351.208 |
| advance2 | 881 | 1 | 879 | 99.911% | 13 | 613 | 166 | 28 | 28 | 127 | 154 | 1675.636 |
| full2 | 211 | 1 | 211 | 99.768% | 7 | 192 | 42 | 4 | 4 | 40 | 51 | 619.937 |

**To target** counts issue-to-entry intervals of at least 5 ms. Before and After count the portions on either side of the submission return that independently reached 5 ms. The split is capped at target entry if the operation started there before the call returned. Time after is the post-return share of the total. The qualifying interval lies inside the GET's own elapsed time, so the archive of exchanges lasting at least 5 ms captures every qualifying GET.

The [progress check](../ci/packed_progress.py) merges start and completion timestamps of **every timed read, write and flush** across the four controllers. It records gaps of at least 5 ms between consecutive events. Commands may already be in flight. These clocks cannot distinguish target processing, CPU scheduling or time spent waiting on other work.

- **Whole** means there was no other recorded event strictly inside the post-return wait. This happened in just 38 cases. In the other 2,034, the target started or completed at least one other command during that wait.
- **Part or whole** counts waits sharing at least 5 continuous ms with a target gap. In 498 of these 1,597 cases, an independent observer on CPU 7 also went at least 5 ms without a sample over the same interval (**Joint**).
- **All 73** GETs that spent at least 47.185920 ms between issue and target entry overlapped a gap by at least 5 ms after submission returned. This is a different population from the 189,254 GETs that reached that threshold end to end.
- **Touched** counts distinct target gaps contributing at least 5 ms to one or more post-return waits. All gaps and Gap ms count those intervals across the entire workload, including periods with no qualifying GET. Several reads can wait through one gap.

The next useful markers are the initiator's TCP send, target receive and target dispatch, with progress measured independently on each host. Keep the end-to-end measurement for the full workload. The 5 ms subset alone cannot explain the missed 250 µs objective.

## How each exchange was matched

The [fixture](../ci/packed_capacity_trial.py) ran the client, server and SPDK target in one Linux VM, using its monotonic clock. On different machines these timestamps cannot be subtracted directly. Four storage owners used guest CPUs 2, 4, 6 and 8. The target ran on CPU 1. Two client threads polled on 10 and 11 with an observer on 7. Native mutual TLS protected 16 persistent TCP connections. Each connection carried at most one outstanding command.

The [decoder](../ci/packed_timing.py) reconstructs the scheduled key and operation from each connection's seed. It checks the route, pairs the request with its server record by connection and sequence and verifies that each path adds up to the client's elapsed time. The client clock ends when the verified response is available. A server socket write can return later, so its return time is checked separately.

For a GET, the [initiator](../src/nvme.cpp) and [target](../ci/read_target.c) must agree on the controller, queue, command ID, starting block and number of blocks. The target interval must fit between submission and callback. A command ID may be reused, but the same execution cannot count for two requests. The compact [poll recorder](../tests/read_clock.hpp) keeps the number of checks and the start of the poll that delivered the callback. It cannot reconstruct every earlier poll. Extra reads include overwrite probes and candidate checks.

For SETs, each owner publishes one group at a time. Up to eight SETs can share the four completion timestamps. The decoder groups them, checks the ordered data extents, first flush, rotating descriptor and final flush against that owner's target log, and consumes each publication once. An independent check starts from the [preload page model](../tests/packed_pages.cpp) and follows every timed write, requiring contiguous data pages and consecutive generations modulo 512. Each owner's SET count, change in generation and final committed length must agree. This matches publications by sequence and time. A SET does not carry a unique write command ID back to the client.

The following totals count execution inside the target once per group. They exclude transport and callback delivery and include any pauses during target execution. A flush on a RAM image gives no physical persistence guarantee.

| Run | Data ms | First flush ms | Descriptor ms | Final flush ms |
|---|---:|---:|---:|---:|
| full | 2,473.802 | 1,215.922 | 1,495.271 | 1,132.778 |
| advance | 1,184.275 | 273.700 | 397.700 | 326.226 |
| advance2 | 2,290.909 | 837.307 | 937.916 | 739.184 |
| full2 | 1,111.421 | 306.973 | 623.660 | 254.301 |

## How to reproduce the experiment

Use a little-endian Linux Docker VM, at least 12 guest CPUs, 5 GiB of container shared memory and room for the VM, build and about 450 MiB of raw records per minute. The [allocator image](allocator.md#reproduce) includes SPDK. The fixture accepts only private, offline containers. It builds the timing executables separately from the ordinary server and runs one fresh set of RAM images at a time. The host needs Python 3.11 or later and a native build of `packed_pages`.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_pages
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/packed-clock.sh

run_packed_clock() {
  docker run --rm --init --network none --shm-size=5g \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
    -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
    towerdb-allocator python3 -B /src/ci/packed_capacity_trial.py "$@"
}
run_packed_clock /out/full.json --timing
run_packed_clock /out/advance.json --timing --independent
run_packed_clock /out/advance2.json --timing --independent
run_packed_clock /out/full2.json --timing
for name in full advance advance2 full2
do
  python3 -B ci/packed_timing.py build/packed_pages --record "$out/$name.json" --folder "$out/archive"
done
python3 -B ci/packed_timing.py build/packed_pages --folder "$out/archive"
```

To check the published numbers without Docker or SPDK, run `python3 -B ci/packed_timing.py build/packed_pages`. The [archive](results/packed-timing) retains each client stream with the full acknowledgement history, recovery report, hashes, target gaps of at least 5 ms, per-second totals, records for every exchange lasting at least 5 ms after prior wait and the entire queue ending at the slowest GET. Slow GETs include their target read. The worst queue includes the target writes and flushes for its SETs. Rebuilding all joins or changing the replay scenarios requires fresh raw clock files.

The [tests](../tests/packed_timing.py) replay command ID reuse across controllers, reject malformed records and validate the archived tables. The small smoke test uses `run_packed_clock /out/pilot.json --timing --pilot` and the same `--record` command for `pilot.json`. An initial smoke test looked for the ordinary latency client in a build containing only the timing client and stopped before traffic. The fixture now records the binary it actually launches. The retry verified 65,536 keys.
