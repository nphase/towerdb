# When an owner observes an NVMe completion

**A long poll can include a pause of the server itself.** We stopped the SPDK target for twelve GETs on an isolated Linux guest. In six cases we also stopped TowerDB while the target finished the read. One earlier poll accounted for more than half the command duration in all six of those cases and in none of the six target-only cases. The time between entering the callback and the owner consuming the result stayed below 3 µs in all twelve.

This is a controlled example of why wall time inside a poll cannot establish device latency. The [original 47 ms SSD result](remote-ssd.md#what-caused-the-47-ms-tail) lacks these per-command timestamps. Queueing amplified the delay there, and what initially slowed the exchange is still open.

## Using the counters

Start a durable native or Seastar SPDK reactor with `--nvme-poll-stats`. On a group each owner records its own queue. Collection begins after recovery. It implies [`--nvme-stats`](server.md#live-nvme-latency-counters) and adds clock reads, so retain a comparison without detailed collection. No credential, key, value or individual request trace is required in the comparison files.

Capture raw Redis INFO twice from the **same server process**, once before the load and once after the workload and cleanup drain. Keep the same authenticated connection or independently verify process continuity. The counters reset on restart and the tool cannot detect every restart from aggregate totals alone. Use the existing private connection and client authentication settings. Save the text response with one field per line, without RESP framing.

```sh
python3 -B tools/nvme_poll.py before.info after.info
python3 -B tools/nvme_poll.py before.info after.info --json
```

The [comparison](../tools/nvme_poll.py) needs only Python. It rejects outstanding commands, missing completions, incomplete timing, decreasing counters and inconsistent durations. It prints one row per owner and command class. The JSON form keeps individual duration sums and excludes cumulative maxima from the deltas. Quiet endpoints matter because INFO samples owners concurrently. Discard a pair if either endpoint overlapped work, even if the arithmetic checks pass.

The command clock starts before submission and ends at the callback timestamp. These four nonoverlapping intervals add up to the total for each measured command.

1. **Submit** covers submission until control returns to the driver.
2. **Outside** covers the time to enter the first check plus the gaps between later checks.
3. **Earlier** covers calls to process completions that returned with this command still outstanding.
4. **Final** runs from entry into the last poll to the callback timestamp. It includes any earlier callbacks in that call.

For commands of at least 5 ms the report counts cases where a **single** interval took more than half the total. For example, a read with a thousand short polls can have a large sum of earlier polls without any single poll taking the majority. A tie goes into the no-majority group. The [field dictionary](server.md#nvme-polling-and-callback-timing) covers the duration sums and thresholds.

Handoff runs from the callback timestamp to the first successful observation of that result by the owner. It includes the callback bookkeeping, the rest of that poll and any intervening work. It excludes processing the value and sending the client reply. The sample follows the completion even when a new command reuses the timing slot. Synchronous reads, batched reads, asynchronous reads and publication steps all use the same accounting. A poll shared by several outstanding commands counts toward each one. Adding their durations gives command time and can exceed wall time.

## Controlled pauses

The [driver](../ci/nvme_poll_trial.py) seeded an 8 KiB value, verified it, then read it once per pause with the cache off. It used disposable RAM-backed NVMe/TCP namespaces under SPDK 25.05. The client recorded read counters before and after each GET. Each target interval completed exactly one read on the selected controller. After the pauses each server and target restarted with recording off. Every recovered value and expiry matched and the images remained byte-identical.

For **Target**, the client stopped only the target before issuing the read and resumed it after a delay. For **Both**, it also stopped the server before resuming the target. The client waited for the target's completed read counter to advance, then kept the server stopped for at least another 25 ms. The measurement includes the management request used to observe the target. **Held after I/O** shows only the additional delay after the client had proof of completion at the target. The target counter cannot show when a transport response became available to the initiator.

| Owner | Paused | Polls | Held after I/O ms | Command ms | Majority | Handoff µs |
|---|---:|---:|---:|---:|---:|---:|
| Native | Target | 88,978 | 0.000 | 53.622 | – | 1.7 |
| Native | Both | 43,213 | 28.156 | 271.550 | Earlier | 1.1 |
| Native | Both | 40,067 | 29.568 | 256.502 | Earlier | 1.3 |
| Native | Target | 87,667 | 0.000 | 58.713 | – | 1.6 |
| Seastar | Target | 73,145 | 0.000 | 53.307 | – | 1.3 |
| Seastar | Both | 44,115 | 25.847 | 214.666 | Earlier | 1.5 |
| Seastar | Both | 35,111 | 25.299 | 200.329 | Earlier | 1.4 |
| Seastar | Target | 88,010 | 0.000 | 51.780 | – | 1.0 |
| Group | Target | 30,709 | 0.000 | 41.496 | – | 1.7 |
| Group | Both | 15,971 | 28.369 | 327.013 | Earlier | 1.3 |
| Group | Both | 7,978 | 27.829 | 535.866 | Earlier | 1.2 |
| Group | Target | 66,283 | 0.000 | 45.490 | – | 2.1 |

The group used four native owners. An independent owner reported a pending read at least 5 ms old before the second pause. An initial single-owner attempt timed out because the same owner had to answer INFO during the stalled read. The final single-owner fixture instead waits 25 ms before the next step and checks the physical read count. Only the group has an independent live age sample.

The result depends on where the owner stops. In an earlier pilot a stop also landed between polls and another landed inside the completing call. The table covers the repeated test with the final instrumentation. Production traffic needs independent target observations and host scheduling evidence before assigning a cause. This calibration establishes neither a latency bound nor a comparison of runtime speed.

## High-fill workload

The [first matched comparison](drain-timeout.md) stopped when the control failed to drain within 900 seconds. The revised harness recovered 1,048,576 keys after a forced timeout and captured all four command classes through preload. Its observations cover the initial load only. The overhead of detailed timing on the mixed GET and SET stream remains unmeasured.

## Reproduce

The [archive](results/nvme-poll/cal.jsonl) contains the two read snapshots per pause, the target deltas, cold image hashes and binary hashes. The [test](../tests/nvme_poll_stats.py) rebuilds this table, checks invalid samples and exercises the offline tool for single and multiple owners.

```sh
python3 -B ci/nvme_poll_report.py
python3 -B tests/nvme_poll_stats.py
```

For a fresh run use the [isolated Linux build](window-pack.md#reproduce) with both servers under `$out/build`. The fixture sends stop and continue signals only to its own disposable target and server processes.

```sh
docker run --rm --init --network none --shm-size=2g --memory=3900m --memory-swap=3900m \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -w /bin-test \
    -e PYTHONPATH=/src/ci:/src/tests:/src/tools -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
    towerdb-allocator python3 -B /src/ci/nvme_poll_trial.py > "$out/cal.jsonl"
python3 -B ci/nvme_poll_report.py "$out/cal.jsonl"
```
