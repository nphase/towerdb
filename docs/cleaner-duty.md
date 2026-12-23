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

## Two-host comparison

The [schedule](../ci/cycle_report.py) uses `--pcie-duty` with the [two-host driver](../ci/cycle_wire.py) and [guarded reset procedure](resident-reads.md#reproduction). Reserve fresh scratch slots 90–97, each with 512 MiB for the four owners and a separate directory of 512 descriptor pages per owner. Use an empty disposable controller only. The scratch binary checks the serial, region and capacity. The normal server cannot open this experimental layout.

Use the default scheduler and a 33% target in four pairs. Reverse the order within each recording mode. Collect publication and socket traces only in minutes 1, 2, 5 and 6. Keep the 58,000 keys, 85/15 mix, expiry, 16,000 arrivals/s, 20 serial mutual TLS connections, 8-deep reads and zero page cache fixed. Require cold recovery of the complete value and expiry ledger after each run. Compare scheduled GET and SET tails, queue intervals, cleaning progress, space and refusals. A pressure override can dominate the result, so report how often it happened.
