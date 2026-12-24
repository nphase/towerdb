# Can the storage thread serve reads during a flush?

**A Linux asynchronous file sync lets the SPDK target complete reads while the sync is pending.** The application still waits for both durability barriers. This isolates a cause of blocking in the [shared file-backed target](controller-reads.md). The [original remote 47.25 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) used a virtual PCIe device and lacks matching command timestamps. This experiment cannot attribute that incident to file syncs.

## What changed

The experimental [target](../ci/flush_aio.h) changes one part of SPDK v25.05's Linux AIO file backend. The inline path calls `fsync` on the only target thread. The asynchronous path submits a full sync through `io_prep_fsync` on the same Linux AIO context as the reads and writes. Submission success leaves the command outstanding. Only a successful completion with a zero result permits a successful flush reply. The target can issue other commands in the meantime.

- TowerDB still writes data, flushes, writes the commit descriptor and flushes again before sending success. A cleanup that retires only obsolete records can have no data to copy. It still publishes the new cursor with both barriers.
- The change lives in a [separate benchmark executable](../ci/build_flush_target.py) inside a disposable container. The driver opens only private files on loopback. The stock SPDK target loads and reopens the images. The patch does not ship in TowerDB or change its NVMe driver.
- All mixed runs use the native server at [1b4209c](https://github.com/nphase/towerdb/commit/1b4209c), without the new live counters. One ARM64 Linux Docker guest runs four pinned TowerDB owners, a single target poller serving four SPDK NVMe/TCP controllers and two load generator threads driving 20 TLS connections with mutual authentication. Guest scheduling and the underlying filesystem are shared. The virtual controllers share the host storage path.
- The [driver](../ci/live_churn_trial.py) loads 16,000 eight-byte keys ending at ID 99,999,999,999 with 8 KiB values. It uses [combined conditional inserts](mset-runs.md), a 75% cleaning trigger and 16,516 pages per owner. Each run begins with a verified copy of the same four images within a series. The value cache stays off. The workload offers 2,550 GETs and 450 SETs per second. One in 16 writes has a 100 ms TTL.
- Uppercase **I** and **A** record inline and asynchronous syncs with monotonic timestamps on the same guest as the client. Lowercase **i** and **a** use the same binary with both command recordings disabled. The schedule and timeouts are fixed. The [three-second pilot](results/flush-target/pilot) is a replay fixture only. Its first run overlapped other tests.

## Interpreting the tables

GET latency starts at scheduled arrival and ends at the verified reply. Dispatch ends at send and reply time starts there. Their p99s can come from different commands. Backlog counts all commands unfinished at 60 seconds, including commands awaiting dispatch. A full log turnover requires at least 5,505 acknowledged three-page SETs on **each** owner. The cutoff excludes drain. Successful receipt of the remaining replies later cannot change the cutoff.

Sync issue time counts wall time inside the file sync or its submission, clipped to the scheduled minute plus drain. It can include descheduling. Sync latency runs through observed completion for syncs started in that interval. The read count includes maintenance and user traffic. Each read completion during one or more pending asynchronous syncs counts once. There is no opportunity for a callback inside a blocking inline sync. The 250 µs column counts GETs whose previous reply on that socket had yet to arrive at the deadline.

For comparison with earlier investigations the last table uses **47,185,920 ns**, the lower edge of the original remote p99 histogram bin. The first three categories partition GETs reaching that threshold from scheduled arrival. A previous reply can consume the whole interval. Otherwise a GET was either waiting for dispatch or already sent. Separately we count round trips reaching the threshold **from send**, even if the GET also waited before dispatch. Majority means over half that round trip overlapped the target thread inside sync issue calls. The final column divides overlap summed across all GET exchanges by total GET round-trip time. Simultaneous clients can count the same stall. Overlap alone cannot establish how much faster a request would otherwise finish.

## First attempt

| Run | GET p99 ms | Dispatch p99 ms | Reply p99 ms | SETs by cutoff | Backlog | Drain ms | All owners turned over by cutoff |
|---|---:|---:|---:|---:|---:|---:|---|
| 1-I | 17,750.29 | 17,750.29 | 44.89 | 20,283 | 44,762 | 17,621.70 | no |
| 2-A | Failed | — | — | — | — | — | — |

| Run | Sync issue s | Sync p99 ms | Longest sync ms | Reads during sync | GETs waiting for a reply at 250 µs | Late GETs |
|---|---:|---:|---:|---:|---:|---:|
| 1-I | 56.014 | 6.48 | 334.84 | 0 / 239,392 | 152,760 | 152,994 |

| Run | Scheduled GETs ≥47.186 ms | Prior reply alone | Other dispatch | Already sent | GET round trips ≥47.186 ms | Majority inside sync issue | GET round-trip time inside sync issue |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-I | 152,718 | 152,709 | 0 | 9 | 1,394 | 1,225 | 71.39% |

The [second run](results/flush-target/initial/2-A) stopped on the five-second receive timeout while waiting for a SET reply from owner 3. At that point 149,606 replies had been verified, including 22,433 SETs. Of 20 unresolved requests, 19 were SETs and 17 of those belonged to owner 3. A separate INFO sample after the failure showed 12 commands in flight on that owner and no storage refusals. The initial driver did not retain the failed run's raw timings or copy hashes.

The [interrupted scan](results/flush-target/initial/2-A/interrupted.json) checked all 16,000 IDs against the sealed per-connection prefixes. Five uncertain SETs showed the attempted version and 14 retained the prior state. Neither outcome supplies the missing acknowledgment. The driver now saves the interruption data before advancing to the next independent copy and exits unsuccessfully after the comparison if any arm was interrupted.

## Reversed-order repeat

The [eight runs](results/flush-target/minute) finished 1,440,000 commands, including all 216,000 durable SETs. Only 139,746 SET replies arrived by the cutoff. The eight cold scans checked 128,000 IDs and generated zero controller writes. All owners turned over by the end of drain in every run. Only 6-a did so within its minute. No run met the latency goal.

| Run | GET p99 ms | Dispatch p99 ms | Reply p99 ms | SETs by cutoff | Backlog | Drain ms | All owners turned over by cutoff |
|---|---:|---:|---:|---:|---:|---:|---|
| 1-I | 80,396.42 | 80,396.42 | 94.77 | 11,585 | 102,745 | 83,648.21 | no |
| 2-A | 24,394.07 | 24,394.07 | 51.45 | 19,196 | 51,985 | 24,475.63 | no |
| 3-a | 24,125.64 | 24,125.64 | 52.17 | 18,475 | 56,785 | 22,727.18 | no |
| 4-i | 94,086.63 | 94,086.63 | 102.24 | 8,543 | 123,003 | 94,197.49 | no |
| 5-i | 42,010.15 | 42,010.15 | 62.52 | 14,610 | 82,565 | 37,449.73 | no |
| 6-a | 16,575.89 | 16,575.89 | 25.36 | 23,830 | 21,092 | 17,134.54 | yes |
| 7-A | 15,099.49 | 15,099.49 | 47.84 | 21,361 | 37,542 | 14,760.42 | no |
| 8-I | 11,962.16 | 11,962.16 | 42.40 | 22,146 | 32,332 | 11,507.53 | no |

| Run | Sync issue s | Sync p99 ms | Longest sync ms | Reads during sync | GETs waiting for a reply at 250 µs | Late GETs |
|---|---:|---:|---:|---:|---:|---:|
| 1-I | 103.096 | 15.37 | 417.96 | 0 / 240,811 | 151,297 | 152,789 |
| 2-A | 1.016 | 26.31 | 500.89 | 215,562 / 229,226 | 151,858 | 152,644 |
| 7-A | 0.899 | 23.83 | 513.91 | 216,872 / 229,502 | 152,755 | 152,977 |
| 8-I | 51.981 | 5.71 | 328.00 | 0 / 240,676 | 152,824 | 152,992 |

| Run | Scheduled GETs ≥47.186 ms | Prior reply alone | Other dispatch | Already sent | GET round trips ≥47.186 ms | Majority inside sync issue | GET round-trip time inside sync issue |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1-I | 150,347 | 150,296 | 2 | 49 | 4,093 | 3,853 | 71.46% |
| 2-A | 150,605 | 150,539 | 4 | 62 | 1,758 | 0 | 1.21% |
| 7-A | 152,632 | 152,618 | 0 | 14 | 1,563 | 0 | 1.21% |
| 8-I | 152,816 | 152,791 | 0 | 25 | 1,224 | 1,140 | 72.20% |

### What accounts for the delay

**There were two distinct waits.** Inline syncs occupied the target thread during 71–72% of aggregate GET round-trip time. Asynchronous sync submission occupied about 1.2%. On the two asynchronous runs, 432,434 of 458,728 observed read completions (94.3%) occurred with a file sync outstanding. This is evidence of concurrency, even though sync p99 itself rose in both traced comparisons. An asynchronous sync could still take over half a second to complete.

Across all four traced minutes **606,244 of 606,400 GETs reaching the original 47.186 ms threshold had already waited that long for the previous reply on their connection**. Reducing the time spent in the sync call leaves the queue in place when the system still falls behind. Even run 6-a went from 17 requests outstanding at second 52 to 5,564 at second 54.

**Keep the current defaults.** Asynchronous syncs lowered scheduled GET p99 in three of four adjacent pairs, including both untraced pairs. The fastest individual minute was the last inline run. Even that minute needed 11.51 seconds after cutoff to finish. These overloads and the variability between repeats make this guest unsuitable for estimating a speedup on physical NVMe. For the next remote measurement capture controller and per-owner progress alongside scheduled, sent and verified timestamps on an independent client.

## Checking live counters

The [server option](server.md#live-nvme-latency-counters) distinguishes delayed reads, data writes, descriptor writes and flushes, including pending commands. It also separates delayed completions with long gaps between checks from those where the owner continued polling. Use it for diagnosis and keep an uninstrumented control.

The [counter test](../ci/flush_stats.py) uses an unmodified SPDK target. It runs a seven-key conditional insert, a conflicting retry, point reads and an overwrite on each owner. The [saved INFO and target deltas](results/flush-target/stats.jsonl) match for all 115 completed commands. Each owner issued three data writes, two descriptor writes and four flushes. The native and Seastar single-owner runs each issued ten reads. The four-owner native run issued 41, including one delayed GET.

For that GET the test stopped only its own target process. While the target remained stopped, an INFO call on owner 3 reported one pending read on owner 0 aged 5.29 ms. After the target resumed the read returned the correct full value. Its callback arrived 5.98 ms after submission. The pending count returned to zero. Reopening each fixture with monitoring off preserved all values and omitted the diagnostic fields. This is a functional check. Timing overhead on production hardware remains unmeasured.

## Failure and recovery checks

The [failure injection test](../ci/flush_faults.py) starts with one committed 8 KiB value. It overwrites the key and either submits a sync with an invalid file descriptor or changes the completion to an I/O error after a real sync. It runs each case at each barrier, plus a success control, on native and Seastar. Both runtimes passed [all ten cases](results/flush-target/faults.jsonl). Neither acknowledged any of the eight injected failures. The process stopped on error. Reopening through the stock target found the old value after first-barrier failures and the new value after second-barrier failures. The latter outcome is possible because the descriptor was already written and the guest remained powered. Both controls acknowledged and recovered the new value.

After every completed workload the driver kills the server and target, uses `towerctl verify-set` offline, reopens with a 95% trigger, checks every expected value or absence and TTL, and repeats the offline inspection. The [cold audit](../ci/recovery_audit.py) accounts for each permitted expiry deletion using the change in generation, indexed count, page count and physical writes. The timed [replay](../ci/flush_trace.py) also checks publication ordering and controller totals. It allows a final partial publication when the process dies. Its descriptor can be readable before its last sync. These are process-loss checks on virtual media. Physical power-loss protection, hardware wear and a 100-billion-record load remain unverified.

## Reproduce

Rebuild the tables from [archived results](results/flush-target) with Python. The pilot contains both raw compressed recordings for each case. The minute archives contain the streams, recovery receipts, binary hashes and derived statistics with SHA-256 digests of the uncompressed recordings. The larger raw minute recordings remain in the original run directory. The tests replay both pilot pairs of recordings and verify the minute summaries against the streams and controller totals.

```sh
python3 -B ci/flush_report.py docs/results/flush-target/initial --initial
python3 -B ci/flush_report.py
python3 -B ci/flush_report.py docs/results/flush-target/pilot --pilot --replay
python3 -B tests/flush_target.py
```

Use the [allocator image](allocator.md#reproduce) with at least 12 guest CPUs to create a new series. Append `--pilot` to run only the counter, fault and short workload checks. Keep the output directory to replay the full recordings with `python3 -B ci/flush_report.py PATH/TO/minute --replay`.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/flush_target.sh
```
