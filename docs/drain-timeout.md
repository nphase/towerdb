# Recovering acknowledged versions when a benchmark times out

**A timeout still fails the performance test.** In a forced timeout on a 1,048,576-key workload, TowerDB preserved all 5,234 confirmed SETs in the expected final state. The 51 keys with unresolved SETs retained the last confirmed versions. The cold scan wrote zero bytes. An earlier control had timed out without a sealed ledger, so its recovery outcome is unknown.

## What the first failure established

The [control](results/drain-timeout/expired) attempted a minute at 16,000 operations/s with 16 outstanding commands allowed on each of 16 mutual TLS connections. Four native owners ran on the same ARM64 Linux guest as two client workers and a RAM-backed SPDK NVMe/TCP target. The [ordered cleanup configuration](window-pack.md#matched-minutes) used a 90% cleaning trigger, separate commits, a twelve-page limit, no value cache and the original NVMe command counters.

The host was heavily contended. An aggregate sample early in the run showed no idle CPU. The old harness stopped the client after waiting 900 seconds. It had reported 59 complete arrival windows, but no final prefixes or receipt. The remaining three planned comparisons never started. Keep this failure separate from completed latency runs.

| Windows | GETs | SETs | Late | Still late | Backlog | Finished by boundary | Minimum waits ≥47.185920 ms | Slot wait p99 floor s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 59 | 802,225 | 141,775 | 802,225 | 802,225 | 872,576 | 71,424 | 754,100 | 806.280054479 |

Each window covers requests **due** in a scheduled second. A window can take much longer to report. Across the first 59 windows the client eventually reported 944,000 replies with no refusals, but by the 59-second boundary just 71,424 had finished. The backlog includes commands waiting to be sent. The [report](../ci/drain_timeout_report.py) regenerates each connection's GET and SET choices and verifies the window counts. The old ledger contains only projections. It cannot identify the last confirmed write on each connection.

Every reported GET still missed 250 µs after subtracting the wait for a free pipeline slot. The [slot wait bound](ten-million.md#queueing-at-high-occupancy) uses per-window aggregate delays and percentile ceilings. It implies that at least 754,100 of these GETs waited for a slot for at least 47.185920 ms, the lower edge of the [original SSD p99 bin](remote-ssd.md). The final column is a bound in **seconds** for these 59 windows alone. It cannot establish a p99 for the unfinished run or a cause for the original SSD delays.

## What changed on timeout

The [isolated trial driver](../ci/sparse_epoch_trial.py) now handles a deadline on a drained cleanup comparison in this order.

1. Stop the disposable writer and confirm its exit. Leave the client running so it observes closed connections.
2. Give the client up to 60 seconds to emit its acknowledged prefix and outstanding operations for every connection. Seal the stream and record its digest. If the final reply raced the deadline, accept a complete ledger but retain the timeout.
3. Restart the target over the same images and reopen the server. Verify the full population and compare hashes. Use four native workers when `live_verify` is present. Otherwise use the Python reference scan.
4. Record `drain_timeout`, keep `cut_second` null and omit the settled writer snapshot. Exit **124** after successful verification. An unexpected process exit, missing ledger or failed verification raises an error.

This applies to `--continuous --drain` with a cleanup window. The default remains 900 seconds from the end of the preload observation. `--drain-timeout` changes this waiting period. It does not change the arrival schedule, durability or server behavior. A process interruption cannot test physical power loss.

## Controlled interruption

The [repeat](results/drain-timeout/timed-cut) used the same population, 256-byte keys, mixed values up to 8 KiB and 85/15 schedule. We enabled detailed polling counters and forced a 20-second deadline to exercise recovery. The client supplied two complete windows plus a verified prefix on each connection. No full-run latency percentile is available.

| Limit s | Confirmed | SETs | Distinct changes | Pending | Pending SETs | Old | Attempted | Cold keys | Reopen writes B |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 20 | 35,113 | 5,234 | 5,225 | 256 | 51 | 51 | 0 | 1,048,576 | 0 |

The client had confirmed 5,234 SETs affecting 5,225 distinct IDs. Multiple writes to an ID supersede earlier versions. The [independent replay](../ci/sparse_scan_report.py) reconstructs the latest confirmed version per key and the pending set on each socket. Four workers verified 1,048,525 confirmed keys in 149,796 owner-local batches. Python checked all 51 uncertain values and expiries separately and verified that their outcomes formed a legal prefix on each connection.

Reopening took 2.760 seconds. The scan took 172.797 seconds under contention. The target served 836,146 read commands during verification. The original check required one controller read per key, which overcounts a native scan that can share a page among seven keys. For a native-only scan the revised check requires at least one read per reported batch plus one per uncertain key on each owner. Worker counts, sums of IDs and versions, device reads, image hashes and zero cold writes are checked independently. The reference scan retains its original lower bound.

## Preload measurements

The only quiet endpoints for the detailed [NVMe counters](nvme-poll.md) were startup and the end of preload. These measurements cover **loading the keys**. They exclude the mixed workload and cannot quantify diagnostic overhead. Durations in this table are means per command. Handoff starts at callback entry and ends when the owner observes the result.

| Kind | Commands | Slow | Submit µs | Outside µs | Earlier µs | Final µs | Handoff µs | Handoff ≥250 µs | Handoff ≥5 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| read | 125 | 4 | 0.51 | 50.57 | 168.94 | 5.14 | 0.76 | 0 | 0 |
| data | 37,360 | 2,342 | 2.64 | 691.69 | 386.17 | 37.24 | 1.86 | 15 | 2 |
| descriptor | 32,783 | 190 | 0.47 | 68.88 | 40.67 | 10.48 | 1.04 | 7 | 1 |
| flush | 65,566 | 391 | 0.74 | 62.62 | 35.74 | 14.01 | 1.18 | 14 | 2 |

Of 135,834 commands, 2,927 took at least 5 ms before callback. Five handoffs took at least 5 ms after callback. The four majority columns count commands where a single interval took more than half the command time. With gap counts slow commands with at least 250 µs between checks, including the initial and final intervals.

| Kind | Slow | With gap | Submit | Outside | Earlier | Final | No majority |
|---|---:|---:|---:|---:|---:|---:|---:|
| read | 4 | 4 | 0 | 1 | 1 | 0 | 2 |
| data | 2,342 | 2,330 | 3 | 788 | 408 | 68 | 1,075 |
| descriptor | 190 | 190 | 0 | 74 | 34 | 20 | 62 |
| flush | 391 | 390 | 3 | 142 | 63 | 55 | 128 |

One gap outside polls accounted for a majority in 1,005 slow commands. One earlier poll accounted for a majority in another 506. These intervals include time when a thread may have been descheduled. Independent scheduling and storage measurements are needed to distinguish the causes.

## Reproduce

Run the [archive checks](../tests/drain_timeout.py) with a local release build of `packed_footprint`.

```sh
python3 -B ci/drain_timeout_report.py build/packed_footprint
python3 -B tests/drain_timeout.py build/packed_footprint
```

For a fresh interruption use the [isolated Linux build and shell helper](window-pack.md#reproduce) with a fresh output folder and `live_verify` available. Run only this case after defining the helper. Check the expected nonzero exit separately from the recovery result.

```sh
status=0
run_window_pack_case /src/ci/sparse_epoch_trial.py /out/timed-cut \
    --continuous --drain --page-policy separate --reclaim-window pages \
    --pipeline-depth 16 --poll-stats --drain-timeout 20 || status=$?
test "$status" -eq 124
test -s "$out/timed-cut/result.json"
```

The number of confirmed replies and outstanding writes varies. The first failure's unsealed stream is historical evidence only. The revised driver preserves the client on timeout.
