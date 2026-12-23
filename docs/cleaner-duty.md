# Spacing automatic cleaner turns by elapsed time

**Experimental, off by default.** [Four storage traces](delivery-cache.md#which-work-overlapped-the-queue) showed maintenance running during 58% of cumulative uncached owner waits of at least 1 ms. A long relocation can delay a SET and every GET behind its reply. The [shared native and Seastar reactor](../src/reactor.hpp) now has a way to vary how soon another relocation can start.

## Scheduling

Pass `--reclaim-duty-pct P` with `--async-reclaim` on a durable ring. Choose an integer from 1 to 99. Omit the option to disable it. Fixed pauses and [page pacing](reclaim-pacing.md) are mutually exclusive with this policy.

Time a single automatic relocation from before planning the source window until retirement after the final flush. Let that monotonic interval be T. Set the next eligible start to the completion time plus the smaller of 10 ms and `T × (100 − P) / P`, rounded down to clock ticks. At 25%, a 2 ms turn earns a 6 ms pause. No device buffers or writer remain pinned for the pause. Overlapping foreground I/O counts toward T, so this is a target for wall time spent in relocation. It does not cap CPU or device utilization.

- Carry the deadline across a new automatic pass if a foreground append immediately crosses the trigger again. An explicit checkpoint bypasses it. No credit accumulates during an idle period.
- Use the existing maximum-sized SET space check, including the allowance for small source extents. Reserve pressure can shorten the pause. The bounded extra slices protecting a queued SET remain available.
- Process due expiry on its existing clock. Preserve the publication, reader drain, key dependencies, ACK and foreground handoff rules. Both durable barriers still run. No on-disk field changes.
- INFO reports `reclaim_duty_pct`. When enabled, `ring_reclaim_timer` counts automatic starts at or after the deadline and `ring_reclaim_pressure` counts earlier starts. The first automatic start has no predecessor. Page growth credits stay at zero. Use the `reactor_I_` prefix on a multi-owner server. Per-owner `ring_min_free_pages` is the minimum free physical page count sampled at the start of a completed cleaner slice. It is not a continuous low-water mark.

## Verification

[Virtual clock tests](../tests/reactor.cpp) advance time across the source reads and final barrier. They cover 1%, 25%, 50% and 99%, a zero-duration operation, timer and expiry ordering, explicit work, the next pass, reserve exhaustion and reopen. A fully live log still reaches its bounded refusal. A log with reclaimable space accepts the waiting overwrite.

The [fault model](../tests/crash.cpp) crosses a physical wrap after an acknowledged 8 KiB replacement during the pause. All 364 simulated cuts passed, including 156 after the first ACK. This validates the modeled publication order. Physical power loss remains untested.

For [four local idle trials](results/docker-duty-idle.jsonl), run `python3 -B /src/ci/cleaning_idle.py --duty --compare-reads` from the Linux build directory with both servers, SPDK and the [fixture](../ci/cleaning_idle.py) dependencies available. The foreground client stays silent while a separate controller monitor waits for a full lap. Each pass completed 256 publications including 255 timer starts, with no pressure overrides or refusals. All 1,023 full-size values per run matched after SIGKILL and cold reopen. Combined reads reduced the number of source requests from 1,023 to 256 on both runtimes. The shared guest is for correctness checks.

## Two-host results

**Keep the default scheduler.** A 33% target lowered SET p99 by 2.2–7.7% across four matched pairs. Scheduled GET p99 fell 3.4%, rose 0.2%, then fell 4.3% and 4.1%. The portion of reads missing 250 µs rose from **45.01% to 47.85%**. Every one of the 480 one-second windows missed the target. The new policy remains opt-in.

On December 23, 2026, [2283cd2](https://github.com/nphase/towerdb/commit/2283cd27a11d8090e73926bf692f114f36e4a6fe) ran on separate N2 machines in us-central1-a. Four native storage owners shared the server's virtual PCIe SSD. The server had 16 vCPUs, the client had eight. The [eight ledgers and interval summaries](results/gce-duty.jsonl) cover 7,680,000 scheduled commands with 1,152,000 acknowledged SETs. All eight controller resets and cold reopens passed 58,000 value or expiry checks each. These are repeated checks of the same key population. They cover process loss with the disk still powered. The [direct reattachment failure](remote-ssd.md#failed-recovery-on-direct-reattachment) remains a reason to fence and reset the controller.

| Run | Target | Trace | GET p99 µs | GET RTT p99 µs | SET p99 µs | Late GETs | Cleaner commits | Early starts | Min free pages |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | Default | yes | 719.9 | 589.8 | 1,900.5 | 407,884 | 102,708 | – | 2,259 |
| 2 | 33% | yes | 695.3 | 602.1 | 1,859.6 | 452,886 | 101,349 | 3,309 | 1,121 |
| 3 | 33% | no | 583.7 | 548.9 | 1,570.8 | 372,104 | 102,253 | 3,646 | 1,159 |
| 4 | Default | no | 582.7 | 539.6 | 1,636.4 | 358,191 | 103,066 | – | 2,266 |
| 5 | 33% | yes | 585.7 | 554.0 | 1,579.0 | 402,950 | 102,313 | 3,344 | 1,325 |
| 6 | Default | yes | 612.4 | 553.0 | 1,710.1 | 360,412 | 102,897 | – | 2,256 |
| 7 | Default | no | 576.5 | 535.6 | 1,617.9 | 342,731 | 103,124 | – | 2,257 |
| 8 | 33% | no | 553.0 | 527.4 | 1,513.5 | 333,906 | 102,372 | 3,331 | 1,225 |

| Run | Cleaning share | Median gap µs | GET queue p99 µs | SET queue p99 µs | SETs arriving during cleaning | SET queue s | Within initial cleaner turn s |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 24.66% | 727.2 | 287.2 | 1,246.9 | 35,264 | 29.836 | 10.476 |
| 2 | 25.26% | 1,326.1 | 289.1 | 1,122.9 | 36,216 | 28.976 | 11.321 |
| 5 | 24.31% | 1,262.0 | 258.0 | 952.7 | 34,938 | 25.002 | 10.290 |
| 6 | 24.23% | 718.7 | 266.1 | 1,119.7 | 35,016 | 27.272 | 10.223 |

### The tradeoff at 250 µs

The client counts a late GET from scheduled arrival to verified reply. Each policy served 3,264,000 GETs. Total waiting behind previous replies fell from 12.157 to 9.363 seconds. GETs lasting at least 1 ms fell from 7,501 to 5,314 in the four traced minutes. However, **90,164 of the 92,628 additional misses** across all eight runs came from requests where dispatch took less than 250 µs and the round trip alone took at least 250 µs. The paced run missed more deadlines in three pairs. Run 8 improved both p99 and the miss count.

| Part reaching 250 µs | Default GETs | Paced GETs |
|---|---:|---:|
| Only dispatch | 5,837 | 4,400 |
| Only round trip | 1,415,879 | 1,506,043 |
| Both parts individually | 9,402 | 7,656 |
| Only their sum | 38,100 | 43,747 |
| Total | 1,469,218 | 1,561,846 |

In the traced pairs, 586,638 default and 655,877 paced GETs exceeded the round-trip budget even though neither the server interval nor the remaining time alone reached it. The server interval runs from admission through sending the reply. The remaining time includes client work, delivery and waiting before admission. Differences of local durations avoid subtracting absolute timestamps across hosts. These counts do not isolate a network or storage cause.

### Did pacing make room for requests?

The [queue recordings](results/gce-duty-queues.jsonl) show a longer median gap between cleaner turns, from 719–727 µs to 1,262–1,326 µs. The share of observed owner time spent cleaning stayed near 24–25%. The target sets the next eligible start. It cannot create idle time under sustained demand.

Across the two recorded minutes per policy, cumulative SET queue time fell from 57.108 to 53.978 seconds. Yet 71,154 paced SETs reached their owner during cleaning, compared with 70,280 by default. Waiting within that initial turn rose from 20.699 to 21.611 seconds. [The measurement](delivery-cache.md#set-arrivals-during-cleaning) counts simultaneous waiters individually. Postponing the next turn did not reduce this part of the queue.

Across four minutes per policy, early starts accounted for 13,630 of 408,271 paced starts with a prior deadline. Another 394,641 started at or after the deadline. The minimum sampled free space fell from 2,256 to 1,121 pages, and extra cleaner turns to protect queued writes rose from 67 to 191. No owner reached its retry limit or refused storage. Default and paced owners retired 3,592,856 and 3,558,083 pages respectively by the post-load sample. These are snapshots before SIGKILL. They exclude any deferred work after that point and cannot establish steady-state write savings.

Each minute included 9,000 timed SETs. In total 21 live GETs fell within the client's expiry uncertainty window. Those reads cannot settle a boundary-time decision. All cold checks required the expected final state, including every expired key.

### What happened on the slowest sockets?

**The server kept polling other sockets during three of the four longest GET round trips.** Each row selects the longest GET from send to reply in that traced minute. This can differ from the slowest scheduled GET, which includes prior-reply waits. The three rows with a positive bound all used network thread 3. Each includes polls for four other connections on that thread.

| Run | GET slot | RTT µs | Write to poll minimum µs | Server window µs | Other lanes | Distinct polls | Largest gap µs |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 501,121 | 8,794.111 | 8,477.743 | 8,074.040 | 4 | 26 | 506.102 |
| 2 | 15,561 | 6,674.411 | 5,795.126 | 5,519.167 | 4 | 18 | 510.520 |
| 5 | 700,229 | 5,117.175 | 4,907.605 | 4,673.909 | 4 | 16 | 525.110 |
| 6 | 172,970 | 4,502.936 | 0.000 | 0.000 | 0 | 0 | 0.000 |

[The socket evidence](results/gce-duty-polls.jsonl) pairs the client write completion with the server poll that preceded its TLS read. The [clock bounds](request-delivery.md) give a minimum elapsed time D between them in client nanoseconds. The client clock can advance up to 1.05 ns per server ns under this assumption. Count only complete polls in the last ⌊100 D / 105⌋ server nanoseconds before the target return. Every included poll reported real readability on another connection attached to the same thread. Multiple sockets waking in one poll count once. The largest gap includes both window edges and uses return times.

In the first three windows, no gap between observed returns exceeded 526 µs. A single uninterrupted scheduling pause on that thread therefore cannot account for the whole interval. We do not know when the target's bytes reached the kernel or whether the socket requested reads on every pass. Run 6 has no guaranteed window. Its server recorded 4,393 µs waiting for data. A zero lower bound says nothing about the number of intervening polls.

Across all four traces, the interval from admission to reply readiness accounted for a strict majority of elapsed time for **7,939 of 8,106 GET round trips of at least 1 ms**, allowing 5% relative clock rate uncertainty. None of those 8,106 GETs saw a client retransmission counter increase during the request. The [owner timeline](delivery-cache.md#which-work-overlapped-the-queue) recorded 11,857 GET or SET waits of at least 1 ms. Later requests overlapped 11,710 of those waits. Maintenance overlapped 63.05% of cumulative wait time. These observations describe this comparison. They cannot identify the trigger for the [earlier 47 ms incident](remote-ssd.md).

## Two-host comparison

The [schedule](../ci/cycle_report.py) uses `--pcie-duty` with the [two-host driver](../ci/cycle_wire.py) and [guarded reset procedure](resident-reads.md#reproduction). Reserve fresh scratch slots 90–97, each with 512 MiB for the four owners and a separate directory of 512 descriptor pages per owner. Use an empty disposable controller only. The scratch binary checks the serial, region and capacity. The normal server cannot open this experimental layout.

Use the default scheduler and a 33% target in four pairs. Reverse the order within each recording mode. Collect publication and socket traces only in minutes 1, 2, 5 and 6. Keep the 58,000 keys, 85/15 mix, expiry, 16,000 arrivals/s, 20 serial mutual TLS connections, 8-deep reads and zero page cache fixed. Require cold recovery of the complete value and expiry ledger after each run. Compare scheduled GET and SET tails, queue intervals, cleaning progress, space and refusals. A pressure override can dominate the result, so report how often it happened.

Set `SERVER` to the directory of per-trial recordings. On the two test hosts, use the usual guarded PCIe procedure with `--pcie-duty --separate-kernels`. For the traced server cases include `--publications --request-sockets`. The client uses `--request-gaps "$CLIENT_GAPS" --request-tcp`. To regenerate both tables from raw recordings or from the published summaries, run the corresponding commands from the repository root.

```sh
python3 -B ci/cycle_wire.py order --pcie-duty
python3 -B ci/maintenance_report.py --duty "$SERVER" > intervals.jsonl
python3 -B ci/duty_report.py intervals.jsonl --recordings "$SERVER" > queues.jsonl
python3 -B ci/duty_report.py intervals.jsonl --details queues.jsonl
python3 -B ci/duty_report.py docs/results/gce-duty.jsonl --details docs/results/gce-duty-queues.jsonl
python3 -B ci/peer_polls.py intervals.jsonl --recordings "$SERVER" "$CLIENT_GAPS" > polls.jsonl
python3 -B ci/peer_polls.py docs/results/gce-duty.jsonl --results docs/results/gce-duty-polls.jsonl
```

[Result checks](../tests/duty_results.py) bind the queue data to the request and maintenance recordings, reproduce the tables and reject inconsistent timer counts, pressure, reserve or policy settings. [The complete recovery test](../tests/cycle_results.py) checks each run against its version ledger and keeps the original failure separate.
