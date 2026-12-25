# What happens between socket polls during cleanup?

**An owner waiting for a slow storage command often kept checking for completion.** Across two 150-second recordings, 81.7% of storage commands taking at least 250 µs had no single check gap that long. At 5 ms and above the pattern changed. Of 1,950 slow commands, only 301 had every check interval under 250 µs. The long tail warrants measuring both the progress of outstanding I/O and the owner's ability to check it.

The client queue amplified delays in both recordings. In a replay with only slow replies left, 54,506 GETs reached 47.186 ms. For slow storage commands with a check gap of at least 250 µs, subtracting just the longest gap per command left 29,210. Subtracting the entire time those commands were outstanding left 2,110. These are overlaps across four owners on a shared VM. They narrow the next measurement but cannot identify which operation triggered the [original remote SSD bursts](remote-ssd.md#what-caused-the-47-ms-tail).

## Same workload in both orders

We repeated the [smaller of the two log layouts](spare-space.md#workload-and-measurement) with the same client and server executables throughout. The controls (`base`) measured service time between socket polls. The `cpu` runs also recorded thread CPU time, switches, [reactor phases and I/O checks](owner-watch.md). These extra measurements cost time, so the order was reversed in the second pair. A five-second pilot preceded each configuration's full tests.

A single ARM64 Linux VM ran two client workers, an independent observer, four native server owners and one SPDK NVMe/TCP target thread. The four controllers used RAM-backed files. The 16 persistent mutual TLS connections each carried at most one outstanding request. Each 150-second schedule offered 16,000 commands/s at an 85/15 read/write mix. The 4,194,304 keys were 256 bytes long. Values averaged 236 bytes with a maximum of 8 KiB. We enabled durable writes, packed appends, individual record packing during reclamation and a 95% cleaning trigger. Each log contained 171,008 pages. The value cache was off.

| Run | Gaps ≥250 µs | Gaps ≥5 ms | Late GETs | Late without prior wait | Blocked share | GET p99 ms | Reply p99 ms | SET p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| base-pilot | 54 | 0 | 2,068 | 1,302 | 94.454% | 2.269 | 0.591 | 2.159 |
| cpu-pilot | 25 | 0 | 969 | 635 | 82.045% | 0.472 | 0.212 | 1.075 |
| base | 6,192 | 166 | 231,635 | 147,658 | 99.978% | 583.008 | 1.325 | 585.105 |
| cpu | 6,760 | 161 | 235,769 | 147,524 | 99.980% | 676.332 | 1.335 | 676.332 |
| cpu-repeat | 4,476 | 115 | 173,928 | 113,024 | 99.980% | 645.923 | 0.941 | 645.923 |
| base-repeat | 5,055 | 140 | 189,610 | 112,072 | 99.985% | 805.306 | 1.096 | 812.646 |

A late GET took at least 250 µs from **scheduled arrival** to verified completion. Each full run could have at most 20,395 misses. The adjusted column gives the lower bound after subtracting time waiting for a prior reply on the same connection. Blocked share divides the total GET time waiting for a prior reply by the total GET time from scheduled arrival until the first send attempt. Reply p99 starts at the first send attempt. Percentiles are ranked separately. Subtracting them would give an unreliable estimate of queueing.

**The GET p99 target failed in every full run.** Scheduled p99 ranged from 583 to 805 ms. Reply p99 ranged from 0.94 to 1.34 ms. Waiting for the previous reply accounted for at least 99.97% of aggregate GET time before sending. Removing that wait still left at least 112,072 misses per run. The extra clocks coincided with higher scheduled p99 in the first pair and lower p99 in the second. These pairs cannot establish a stable instrumentation cost.

## Was the owner off CPU?

The [test server](../tests/gap_cpu.hpp) samples Linux thread CPU time and voluntary and involuntary switch counts around each [recorded service interval](../tests/poll_gaps.hpp). Service starts after the socket poll loop returns and ends before the next poll loop. Polling itself can include intentional waiting. The server records intervals lasting at least 250 µs plus periodic samples to track log reuse. Each owner has room for 131,072 rows in each of two sealed buffers. The ordinary server has neither buffer.

The first table clips service intervals to the schedule. CPU analysis requires the whole interval inside the schedule. The guest reads a baseline on return from the poll loop when its previous baseline is at least 25 µs old. If it refreshes the baseline, the service clock starts after the counter reads. The closing sample follows the end of service. Switch counts cover this wider bracket and can include a switch outside service.

| Run | Service gaps | Count | Inconsistent | Elapsed ms | Min CPU ms | Max CPU ms | Any switch | Involuntary |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| cpu-pilot | ≥250 µs | 25 | 0 | 17.293 | 17.249 | 17.293 | 0 | 0 |
| cpu-pilot | ≥5 ms | 0 | 0 | 0.000 | 0.000 | 0.000 | 0 | 0 |
| cpu | ≥250 µs | 6,760 | 0 | 6601.701 | 6535.076 | 6578.567 | 142 | 122 |
| cpu | ≥5 ms | 161 | 0 | 1495.891 | 1492.169 | 1493.115 | 25 | 25 |
| cpu-repeat | ≥250 µs | 4,476 | 0 | 4549.667 | 4504.390 | 4530.782 | 96 | 81 |
| cpu-repeat | ≥5 ms | 115 | 0 | 1153.019 | 1149.815 | 1150.297 | 17 | 17 |

For a service interval of length *t*, suppose the CPU counter advances by *c* and the enclosing wall-clock bracket includes *e* extra nanoseconds. With a single CPU advancing at most one nanosecond per wall nanosecond, at least max(0, *c* − *e*) and at most min(*c*, *t*) were charged during service. When *c* exceeds *t* + *e*, the interval contributes zero to the lower bound and *t* to the upper bound. Totals add simultaneous owners separately. The 5 ms row is a subset of the 250 µs row.

- **Low** means even the upper bound is at most 10% of elapsed time.
- **High** means the lower bound is at least 90%.
- **Other** covers the middle and cases where the sample cannot distinguish the two, including inconsistent clocks.

| Run | CPU | Gaps | ≥5 ms | Elapsed ms | Shared ms | With retirement | Involuntary |
|---|---:|---:|---:|---:|---:|---:|---:|
| cpu-pilot | low | 0 | 0 | 0.000 | 0.000 | 0 | 0 |
| cpu-pilot | other | 0 | 0 | 0.000 | 0.000 | 0 | 0 |
| cpu-pilot | high | 25 | 0 | 17.293 | 0.000 | 2 | 0 |
| cpu | low | 9 | 0 | 10.344 | 0.000 | 1 | 0 |
| cpu | other | 151 | 0 | 86.952 | 0.016 | 1 | 14 |
| cpu | high | 6,600 | 161 | 6504.405 | 792.286 | 149 | 108 |
| cpu-repeat | low | 8 | 0 | 11.124 | 0.000 | 0 | 0 |
| cpu-repeat | other | 103 | 2 | 75.839 | 7.825 | 3 | 10 |
| cpu-repeat | high | 4,365 | 113 | 4462.704 | 392.691 | 131 | 71 |

“Shared ms” measures overlap with pauses lasting at least 5 ms simultaneously on both client workers and the observer. “With retirement” counts intervals in which the owner's committed retired-page counter advanced. An owner can perform cleanup work without retiring pages during that turn. In [earlier CPU-only controls](phase-controls.md#does-linux-see-a-thread-switch-during-the-pause), guest thread clocks advanced even while observable progress stopped on several CPUs. A high reading cannot establish that the thread was executing useful instructions throughout the interval.

| Run | CPU | ≥5 ms | Advance | Inbox | Poll | Sockets | Unassigned | Shared |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| cpu | low | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| cpu | other | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| cpu | high | 161 | 98 | 21 | 7 | 28 | 7 | 73 |
| cpu-repeat | low | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| cpu-repeat | other | 2 | 1 | 1 | 0 | 0 | 0 | 1 |
| cpu-repeat | high | 113 | 65 | 15 | 2 | 27 | 4 | 39 |

For service intervals of at least 5 ms, a phase gets credit if it covers **more than half** of the interval on that owner. Only phases lasting at least 5 ms were individually recorded. Advance covers reactor and storage progress. Inbox includes routing and poll preparation. Poll includes intentional waiting and clock reads near the service boundary. Sockets includes work after poll until the next reactor turn. Unassigned means no recorded phase covered a majority. Shared applies the majority test to the three client threads independently of the phase assignment.

Of 276 service gaps lasting at least 5 ms, **274 had a high CPU reading**. Among those 274, a simultaneous pause on all three client threads covered most of 112 gaps. An advance phase covered most of 163. Those counts can overlap. The guest charged almost the entire interval even when independent threads on other virtual CPUs stopped recording progress. An ordinary guest thread sleeping through most of a turn is a poor explanation for the measured gaps.

## How often did the owner check for completion?

| Run | Op | Seconds | Completions | ≥250 µs | Frequent checks | Check gap ≥250 µs | ≥5 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| cpu | R | 149 | 6,644,424 | 39,272 | 32,212 | 7,060 | 931 |
| cpu | W | 149 | 2,806,105 | 11,152 | 9,247 | 1,905 | 159 |
| cpu | F | 149 | 2,805,703 | 4,934 | 3,766 | 1,168 | 80 |
| cpu-repeat | R | 149 | 6,670,758 | 26,720 | 21,942 | 4,778 | 558 |
| cpu-repeat | W | 149 | 2,827,701 | 7,770 | 6,467 | 1,303 | 143 |
| cpu-repeat | F | 149 | 2,827,314 | 3,542 | 2,662 | 880 | 79 |

R, W and F stand for reads, writes and flushes. These totals count completions by end time across all four owners for complete one-second intervals of the guest monotonic clock. The first and last partial seconds are excluded. The two columns after “≥250 µs” partition those commands by their longest interval between completion checks. A command with frequent checks had every such interval below 250 µs, including the boundaries at submission and completion. The final column counts the subset taking at least 5 ms.

| Run | Op | I/O ≥5 ms | Frequent checks | Check gap ≥5 ms | Low CPU | High CPU | Poll phase |
|---|---:|---:|---:|---:|---:|---:|---:|
| cpu | R | 931 | 169 | 249 | 0 | 171 | 82 |
| cpu | W | 159 | 16 | 54 | 0 | 38 | 16 |
| cpu | F | 80 | 7 | 27 | 0 | 21 | 7 |
| cpu-repeat | R | 558 | 89 | 164 | 0 | 92 | 72 |
| cpu-repeat | W | 143 | 13 | 55 | 0 | 32 | 22 |
| cpu-repeat | F | 79 | 7 | 29 | 0 | 14 | 13 |

Here we include commands lasting at least 5 ms that started and ended within the full schedule, including the partial seconds. A command can have a largest check gap between 250 µs and 5 ms. For commands with gaps of at least 5 ms, the last three columns count those where more than half the **longest check gap** overlapped the indicated intervals on the same owner. Poll phase uses recorded polls of at least 5 ms and is evaluated separately. The timing includes initiator, transport and target work.

Across the 298 complete seconds, 76,296 of 93,390 commands taking at least 250 µs had frequent checks. The share was 81.7% in each run. Among the 1,950 commands lasting at least 5 ms in the full schedules, **1,649** had a check gap of at least 250 µs. Of these, 578 had a check gap of at least 5 ms. High CPU service intervals covered most of the longest gap in 368 of those commands. No low CPU interval did. A gap can span multiple phases, and concurrent I/O can share the same gap.

## How much delay remains after removing overlaps?

The [serial replay](reply-floor.md) retains only exchanges lasting at least 5 ms from first send attempt to verification, wholly inside the schedule. Each retained GET or SET starts at the later of its scheduled arrival and the end of the preceding exchange on that connection. Omitted commands take zero time but can still wait. The table counts GETs missing the deadline and those reaching the lower edge of the [original remote p99 bucket](remote-ssd.md#what-caused-the-47-ms-tail).

| Run | Overlap removed | Reply s | Removed s | Late GETs | GETs ≥47,185,920 ns |
|---|---:|---:|---:|---:|---:|
| cpu | None | 52.342 | 0.000 | 44,513 | 30,071 |
| cpu | Client pauses | 52.342 | 4.834 | 40,411 | 25,660 |
| cpu | Low CPU | 52.342 | 0.038 | 44,480 | 30,065 |
| cpu | High CPU | 52.342 | 31.184 | 17,924 | 6,567 |
| cpu | Other CPU | 52.342 | 0.764 | 43,877 | 29,418 |
| cpu | Service under 5 ms | 52.342 | 22.628 | 25,289 | 13,539 |
| cpu | Service ≥5 ms | 52.342 | 12.534 | 33,837 | 20,799 |
| cpu | All service gaps | 52.342 | 31.442 | 17,709 | 6,392 |
| cpu | Advance ≥5 ms | 52.342 | 9.258 | 36,627 | 22,966 |
| cpu | Frequent checks | 52.342 | 2.651 | 42,222 | 29,498 |
| cpu | Longest check gap | 52.342 | 15.491 | 31,324 | 19,418 |
| cpu | I/O with a check gap ≥250 µs | 52.342 | 34.135 | 15,389 | 50 |
| cpu | All I/O ≥5 ms | 52.342 | 34.988 | 14,660 | 50 |
| cpu | Service + client | 52.342 | 31.566 | 17,597 | 6,269 |
| cpu | Service + client + frequent | 52.342 | 33.206 | 16,160 | 5,879 |
| cpu | Service + client + all slow I/O | 52.342 | 42.576 | 8,120 | 0 |
| cpu-repeat | None | 39.479 | 0.000 | 33,654 | 24,435 |
| cpu-repeat | Client pauses | 39.479 | 3.284 | 30,866 | 20,475 |
| cpu-repeat | Low CPU | 39.479 | 0.030 | 33,632 | 24,416 |
| cpu-repeat | High CPU | 39.479 | 22.121 | 14,776 | 3,573 |
| cpu-repeat | Other CPU | 39.479 | 0.716 | 33,063 | 23,748 |
| cpu-repeat | Service under 5 ms | 39.479 | 15.173 | 20,764 | 9,477 |
| cpu-repeat | Service ≥5 ms | 39.479 | 10.529 | 24,715 | 12,746 |
| cpu-repeat | All service gaps | 39.479 | 22.362 | 14,576 | 3,465 |
| cpu-repeat | Advance ≥5 ms | 39.479 | 6.841 | 27,847 | 16,638 |
| cpu-repeat | Frequent checks | 39.479 | 2.012 | 31,924 | 23,749 |
| cpu-repeat | Longest check gap | 39.479 | 14.432 | 21,377 | 9,792 |
| cpu-repeat | I/O with a check gap ≥250 µs | 39.479 | 23.183 | 13,882 | 2,060 |
| cpu-repeat | All I/O ≥5 ms | 39.479 | 23.652 | 13,466 | 1,907 |
| cpu-repeat | Service + client | 39.479 | 22.767 | 14,228 | 3,446 |
| cpu-repeat | Service + client + frequent | 39.479 | 23.988 | 13,166 | 3,054 |
| cpu-repeat | Service + client + all slow I/O | 39.479 | 29.397 | 8,501 | 63 |

Each row starts from the same measured intervals. Merge the selected spans across all owners, subtract only time inside each retained reply and replay the remaining durations. Client pauses require all three client threads. Service means recorded gaps of at least 250 µs. The advance row removes only individually recorded reactor advances. Each storage row selects commands taking at least 5 ms. Frequent checks selects commands whose check gaps stayed under 250 µs. For the others we compare removing only each command's longest check gap with removing its entire time outstanding. Simultaneous replies on different connections each contribute to reply seconds. Overlaps within a reply count once. The replay can subtract time on an unrelated owner and cannot predict how other service times would change in a faster system.

The two runs independently put more than 20,395 GETs over the 47.186 ms threshold even when every reply under 5 ms cost zero. Removing only the overlap with frequently checked slow commands left 29,498 and 23,749 GETs at that threshold. Removing just the longest check gaps on the other slow commands still left **31,324 and 21,377 GETs at or above 250 µs**. Even this simplified replay misses the service goal in both cases.

The next trace should follow an individual request and its storage command through submission, target execution and every completion check. Record host scheduling independently and use a separate client. Keep SPDK and the native reactor as the baseline. These measurements give no comparison of runtime implementations. The [Seastar recovery test](record-packing.md#native-and-seastar-recovery) covers compatibility separately.

## Recovery

After traffic drained and cleaning settled, the launcher killed the server and restarted both server and storage target. It reopened with the ordinary server, with packed appends and individual record packing disabled. The client checked every value and expiry against its version history. Each full schedule changed 345,377 distinct keys, read updated values 85,735 times and wrote 85,731,456 bytes of new values.

| Run | GETs | SETs | Min spans | Copies/freed | Update bytes | Wraps | Ready s | Verified |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| base-pilot | 68,040 | 11,960 | 1.29 | 2.73 | 186,720,256 | 8 | 0.221 | 65,536 |
| cpu-pilot | 68,040 | 11,960 | 1.26 | 2.69 | 185,999,360 | 8 | 0.223 | 65,536 |
| base | 2,039,589 | 360,411 | 6.88 | 14.54 | 25,541,373,952 | 29 | 1.833 | 4,194,304 |
| cpu | 2,039,589 | 360,411 | 6.89 | 14.54 | 25,476,362,240 | 29 | 1.707 | 4,194,304 |
| cpu-repeat | 2,039,589 | 360,411 | 6.91 | 14.45 | 25,688,100,864 | 29 | 1.824 | 4,194,304 |
| base-repeat | 2,039,589 | 360,411 | 6.87 | 14.35 | 25,427,300,352 | 29 | 1.698 | 4,194,304 |

Minimum spans divides each owner's retired page count by its data region of 170,494 pages (4,094 in the pilots), then takes the minimum across owners. Copies/freed divides relocated pages by retired pages minus relocated pages. Update bytes include controller writes after loading through the last idle check. Ready time runs from server launch until authentication after target startup.

All **1,441,644** SETs were accepted across the four full trials. All **16,777,216** key checks passed across four restarts of the same population. Each namespace had the same content digest before and after recovery, and all four controller write counters stayed at zero during recovery and verification. The processes restarted on the same machine with storage intact. Physical power loss, 100 billion live records and performance on independent hosts remain untested by this fixture. Other local tests ran during part of the final recovery scan. Scan times are excluded from the latency comparison.

## Check the evidence

The [archives](results/gap-cpu) include per-run settings and counters, the compressed client stream, the socket service observations and the paired resource observations where enabled. The [regression test](../tests/gap_cpu_test.py) checks the CPU bounds by enumeration, compares the replay against a command-by-command calculation, rejects mismatched recordings and recomputes the tables. It cross-checks the population with an independent packed page calculation.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_pages packed_footprint
python3 -B ci/gap_cpu_report.py build/packed_pages
ctest --test-dir build -R '^gap_cpu$' --output-on-failure
```

## Reproduce

Use the [offline Linux image](allocator.md#reproduce) with at least 12 guest CPUs. All target images live on a temporary RAM filesystem. The [launcher](../ci/packed_capacity_trial.py) requires an isolated container with only loopback up. Use a fresh output directory. Each run makes a new set of files and certificates.

```sh
set -eu
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_pages packed_footprint
out=$(mktemp -d)
docker run --rm --network none --memory=4500m --memory-swap=4500m \
    -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator bash -ec '
      cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
      cmake --build /out/build -j3 --target towerd towerd_gaps latency_gaps socket_trace_tests
      ctest --test-dir /out/build -R "^socket_trace$" --output-on-failure
    '
run_cpu_trial() {
    name=$1
    shift
    docker run --rm --init --network none --shm-size=4g --memory=5400m --memory-swap=5400m \
        -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
        -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
        towerdb-allocator python3 -B /src/ci/packed_capacity_trial.py \
            "/out/$name.json" --spare narrow "$@"
}
run_cpu_trial base-pilot --pilot
run_cpu_trial cpu-pilot --pilot --gap-cpu
python3 -B ci/gap_cpu_report.py build/packed_pages --folder "$out" --pilots-only
run_cpu_trial base
run_cpu_trial cpu --gap-cpu
run_cpu_trial cpu-repeat --gap-cpu
run_cpu_trial base-repeat
python3 -B ci/gap_cpu_report.py build/packed_pages --folder "$out"
```

The [report](../ci/gap_cpu_report.py) requires the same three executables across all trials, equal histories within each population, stable cleaning counters before shutdown, no refusals, no writes on recovery and at least two complete log lengths retired on every owner in every full run. An overflow or incomplete recording invalidates a run.
