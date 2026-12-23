# Pacing automatic cleanup by page count

**Experimental, off by default.** Each [owner](../src/reactor.hpp) can limit automatic cleaning according to how much new data it has written. The goal is to leave more time for foreground requests when a scan would mostly rewrite live records. The [fixed pause](cleaning.md#testing-a-4-ms-pause) and [combined reads](reclaim-reads.md) experiments address different costs.

## When another slice can run

Enable `--pace-reclaim` with `--async-reclaim` on the durable ring. Omit `--reclaim-pause-us`. The first automatic slice runs as usual. After its final flush, the reactor counts source pages retired and calculates how many new pages it should wait for. With a 75% trigger, three quarters of the log need scanning while the next quarter fills. That gives about three source pages for each new page, or four new pages after a twelve-page retirement. The exact ratio uses the configured integer trigger and usable data limit after reserves. A higher trigger makes the cleaner run more often per new page.

The owner tracks occupancy after publication, excluding wrap padding. To count intervening appends it adds back the retired pages and removes the relocated pages from the next measurement. Foreground mutations and expiry tombstones count. Copies of surviving data cannot fund another slice. A large append can earn up to one extra twelve-page window of credit. Each new pass starts with a clean account.

The wait holds no DMA slots or writer. New data can end it immediately. With no growth, a 10 ms monotonic timer makes the next slice eligible. It cannot guarantee completion in 10 ms. The reactor still needs a turn and the device needs to complete the operation. Expiry can proceed on its own wall clock. Low space, including insufficient room for a due sweep, can force another slice. The existing limit on extra work for a queued SET still applies. Explicit checkpoints run without these waits. There is no format or acknowledgment change.

INFO reports `pace_reclaim`. The optional counters classify every subsequent start in an automatic pass in this order.

| Counter | Reason |
|---|---|
| `ring_reclaim_growth` | New pages or carried credit cover the previous retirement. |
| `ring_reclaim_timer` | The 10 ms wait elapsed before the new-page threshold was reached. |
| `ring_reclaim_pressure` | Space management required a turn before either threshold was reached. |

Use the `reactor_I_` prefix for owner I on a multi-owner server. First slices and explicit passes are excluded. INFO can include a start whose final flush has yet to complete.

## Draining after writes stop

With `--pace-reclaim --reclaim-idle-ms 100`, the owner credits page growth as before. The timer instead expires 100 ms after startup or the last observed publication that advanced logical bytes. Durable mutations and expiry tombstones restart it. Reads and relocation writes do not. Space pressure can still require an earlier turn. INFO exposes `reclaim_idle_ms`, zero by default. With the option on, `ring_reclaim_timer` counts eligible starts after the idle deadline when page credit did not cover the work.

Once quiet, the owner can issue consecutive bounded slices until its normal stop condition. A second pass inherits the expired deadline. A new append re-arms it after publication. Active readers can experience more interference during this drain. The first automatic slice, explicit checkpoints, expiry clock, publication barriers, and on-disk format are unchanged. The option accepts 1 through 1,000 ms.

The [reactor tests](../tests/reactor.cpp) cover a blocked publication, an expiry, the instant before and after the deadline, a SET interrupting a drain, a second lap, growth credit and reserve pressure. The [crash model](../tests/crash.cpp) added 780 simulated interruptions through wrap and reuse with 364 after an acknowledged SET. All passed. [Four SPDK cases](results/reclaim-reads/idle-drain.jsonl) with separate and combined source reads on native and Seastar each completed 256 cleanup publications without further client commands and recovered all 1,023 values. Repeat in the Linux fixture with `python3 -B /src/ci/cleaning_idle.py --pace-reclaim --reclaim-idle-ms 100 --compare-reads`.

With separate reads, the first controller sample covering the entire pass arrived 3.22 s after the last SET on native and 3.00 s on Seastar. [Earlier pacing behavior](results/reclaim-reads/idle-drain-control.jsonl) in the same container took 7.85 s and 8.76 s respectively. These are single observations in a shared VM, including polling overhead. Both controls recovered all values.

The [settled comparisons](idle-drain.md) measure writes through confirmed idle and verify the entire population after process loss.

## Spacing idle cleanup during reads

When mixed traffic stopped, a [76% trigger with idle drain](read-interval.md#at-16000-operations-per-second) roughly doubled read-only GET p99 at 16,000/s. The following option tests whether the same work can be spread out when readers are present. It is off by default.

Use `--pace-reclaim --reclaim-idle-ms 100 --reclaim-read-duty-pct 50`. This policy runs in the shared native and Seastar reactor. Each owner samples its existing count of issued GETs when an automatic cleanup slice starts. A slice must start after the write inactivity deadline, overlap at least one GET and leave work in the current automatic pass. An inline hit or miss counts. Queued requests count when issued. After the final barrier and retirement, the next slice waits for up to the elapsed time of the previous one at 50%. The general rule uses the [elapsed-time formula](cleaner-duty.md#scheduling) for 1–99%, capped at 10 ms. This is separate from `--reclaim-duty-pct`, which remains incompatible with page pacing.

A GET in the pause does not extend it. A slice without concurrent GETs adds no pause. No additional clock read is needed per GET. A new append or expiry publication renews write inactivity. Page credit and reserve pressure can permit earlier progress. Explicit checkpoints retain their original scheduling. No writer or DMA reservation is held across a pause. The data format, flush sequence and acknowledgment policy are unchanged.

INFO exposes `reclaim_read_duty_pct`. When enabled, `ring_reclaim_read_pauses` counts positive delays requested and `ring_reclaim_read_pause_ns` sums those delays. Each name takes the `reactor_I_` prefix for owner I in a group. These counters measure requested time. Earlier wakeups, pressure and scheduler delays affect actual elapsed time. Owners run concurrently.

[Virtual-clock tests](../tests/reactor.cpp) cover overlapping hits and misses, GETs in the gap, the final barrier, timer expiry and renewed growth. The [interruption model](../tests/crash.cpp) forced 546 cuts through a wrap, a concurrent GET and the next publication after the pause. All passed, including 338 after an acknowledged SET.

In [eight SPDK checks](results/reclaim-reads/read-duty.jsonl), four native and four Seastar runs each completed 256 cleanup publications and recovered 1,023 full values after process loss. With no readers all four requested zero pauses. The other four verified 10,748 concurrent GET replies and requested 141–165 pauses each. An initial test miscounted all GETs as controller reads. During publication a GET can read a staged extent inline. The [corrected test](../ci/cleaning_idle.py) reconciles the seven inline replies, the submitted GET count and the cleaner's separate or combined reads against controller operations and bytes. The shared Docker guest checks behavior only. Seastar used its fallback stall timer and lacked real-time scheduling privileges.

From a Linux SPDK build with both runtimes, run `python3 -B /src/ci/cleaning_idle.py --pace-reclaim --reclaim-idle-ms 100 --read-duty --compare-reads`. For the [continuous read trial](read-interval.md), compare E (100 ms idle drain) with J (the same policy plus 50% read duty) using `--compare-cleaning EJJE`.

## Idle progress and recovery

The [idle test](../ci/cleaning_idle.py) loads 1,023 full-size values on one file-backed SPDK NVMe/TCP namespace. The last SET crosses the trigger. With no further client commands, both [native and Seastar](results/reclaim-reads/page-idle.jsonl) completed 256 publications, including 255 timer starts, zero growth starts and zero pressure starts. The target received 1,023 source reads. Each run verified every value after killing and restarting the server and target. Verification wrote zero bytes.

The [reactor tests](../tests/reactor.cpp) hold time still while appends earn a turn, check the exact idle deadline and advance key expiry independently. They also exercise explicit checkpoints, bounded work at the reserve and recovery with and without a successful SET.

In the [fault model](../tests/crash.cpp), fifteen three-page values leave five pages at the physical end after the first relocation. The owner appends one replacement and waits for the timer, or appends two replacements to trigger cleanup by growth. Both paths wrap and reuse the retired prefix. At each interruption the test reopens the stable image, checks all fifteen records, requires each acknowledged replacement and rejects an out-of-order second replacement. Simulated torn writes range from zero bytes to the full 48 KiB transfer.

| Restart condition | Simulated interruptions | After first SET acknowledgment |
|---|---:|---:|
| Page growth | 416 | 208 |
| Idle timer | 364 | 156 |

All 780 checks passed. These tests exercise publication ordering in the model. The [power-loss procedure](operations.md#independent-acknowledgment-ledger) requires a physical device and an independent client.

## Matched trials

Each series restores byte-identical copies of its four controller images before every arm and checks the same arrival schedule, initial counts and recovered state. **A** is the original schedule and **P** adds only `--pace-reclaim`. Both use a 75% trigger, separate source reads and combined relocation writes. The [runner](../ci/live_churn_trial.py) uses four native owners, zero value cache, durable replies and twenty persistent mutual TLS connections. The client, server and file-backed SPDK target share a Linux VM. Each second schedules 2,550 GETs and 450 SETs with eight-byte IDs, 8 KiB values and a subset of writes with a 100 ms TTL.

Client time starts at scheduled arrival and includes waiting for a prior reply. The controller ratio divides bytes written through process termination by incoming key and value bytes from the timed SETs. This includes metadata, expiry and relocation. The server and target are killed after the final replies and an INFO snapshot. The test can end with cleaning still due. A lower ratio during traffic could reflect work deferred until later. It cannot establish physical NAND wear or steady-state write cost.

For new `--trace-stages` trials without `--settle-cleaning`, [the runner](../ci/live_churn_trial.py) retains per-owner ring counters in `at_stop` from the existing INFO after the last reply. The [checker](../ci/settle_cleaning.py) compares each owner with its scheduled writes, possible expirations and controller traffic. It sums `max(0, data pages − trigger pages + 1)` per owner to estimate the net space needed to get below the trigger. A different owner's free space cannot cover a shortfall. The pending flag includes publication in progress. Occupancy updates between publications and individual counters can advance while INFO is read. This sample cannot tell how many live pages must move to release that space. Use the [settled procedure](settled-cleaning.md) to include subsequent writes.

### Three seconds at 16,000 keys

| Run | Cleanup commits | GET p99, ms | SET p99, ms | GETs ≥250 µs | Unfinished at 3 s | Controller ratio |
|---|---:|---:|---:|---:|---:|---:|
| 1 A | 2,278 | 2.646 | 9.699 | 5,540 | 2 | 12.403× |
| 2 P | 846 | 1.825 | 4.383 | 3,968 | 1 | 5.870× |
| 3 P | 849 | 1.860 | 4.628 | 3,802 | 1 | 5.879× |
| 4 A | 2,278 | 3.863 | 12.452 | 5,430 | 4 | 12.388× |

The [short series](results/reclaim-reads/page-pilot) accepted all 5,400 writes. Each restart verified 15,913 surviving values and 87 expected expiries. Pacing reduced controller bytes and GET p99 in both pairs. All twelve one-second windows missed 250 µs. The two paced runs recorded 485 and 491 growth starts, 354 and 351 timer starts and no pressure starts.

### One minute at 200,000 keys

The [one-minute series](results/reclaim-reads/page-minute) reversed the order of the short comparison. Every arm completed 153,000 GETs and 27,000 durable SETs. After each restart, 198,311 live values and 1,689 expected expiries matched. All 240 one-second windows exceeded the GET target. Even with pacing, around 60% of reads took at least 250 µs.

| Run | Cleanup commits | GET p99, ms | GET p99.9, ms | SET p99, ms | GETs ≥250 µs | Unfinished at 60 s | Controller ratio |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 P | 25,186 | 5.038 | 117.834 | 12.501 | 91,568 | 0 | 7.670× |
| 2 A | 56,983 | 85.197 | 332.399 | 100.401 | 124,834 | 2 | 14.860× |
| 3 A | 57,977 | 200.540 | 334.496 | 207.880 | 123,449 | 4 | 15.100× |
| 4 P | 25,179 | 8.897 | 189.268 | 17.727 | 91,225 | 0 | 7.668× |

Controller writes fell by 48.4% in the first pair and 49.2% in the second. In runs 1 and 4, page growth accounted for 15,044 and 14,987 cleanup starts. The idle timer accounted for 10,137 and 10,187. Neither run recorded a pressure start. This population did not exercise the override seen on nearly full logs in the virtual-clock tests.

The [client timing](live-churn.md#where-late-reads-spent-time) separates waiting to dispatch from the round trip. Dispatch p99 was 0.79 and 4.71 ms with pacing, compared with 81.92 and 195.56 ms for A. Over 99% of total dispatch delay in every trial came from waiting for an earlier reply on the same connection. Even after dispatch, GET round-trip p99 exceeded 2 ms in both paced runs. The last run had at most five requests unfinished at the sampled second boundaries, yet the stream establishes a [lower bound](reclaim-reads.md) of 113 at some instant. Ending with no backlog does not establish timely service.

Keep the option experimental. A [follow-up](settled-cleaning.md) measures cleanup after the last reply and sustained replacements longer than a full log turnover. These data come from one shared machine and two pairs, with no physical power interruption or SSD wear measurements.

### One minute at one million keys

In [two pairs on one VM](million-controls.md#pacing-cleanup) the paced runs had lower SET p99 and wrote about 1.72 GB each through shutdown, compared with 27.9–29.1 GB in the controls. Scheduled GET p99 rose in both pairs and the paced runs ended about 61,000 pages above the cleanup target. The four restarts passed all four million checks. Keep pacing optional.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with twelve guest CPUs. Allow about 7 GB of scratch space for the larger run. The server uses disposable controller files inside the container.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j4 --target towerd towerd_seastar latency route_counts
    python3 -B /src/ci/cleaning_idle.py --pace-reclaim > /out/page-idle.jsonl
    python3 -B /src/ci/live_churn_trial.py /out/page-pilot --count 16000 --seconds 3 --compare-cleaning APPA --reopen-pct 95
    python3 -B /src/ci/live_churn_trial.py /out/page-minute --count 200000 --seconds 60 --compare-cleaning PAAP --reopen-pct 95'
python3 -B ci/reclaim_reads_report.py "$out/page-pilot" APPA
python3 -B ci/reclaim_reads_report.py "$out/page-minute" PAAP
```

For the saved results use `python3 -B tests/reclaim_reads.py`. The [checker](../ci/reclaim_reads_report.py) verifies the controller image hashes, client streams, publication counts and recovery receipts. It rejects missing pacing data, mismatched modes and impossible per-owner counters. Run the fault and virtual-clock cases with `ctest --test-dir build -R '^(reactor|crash)$' --output-on-failure` after building the tests.
