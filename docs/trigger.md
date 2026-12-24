# Does the backlog follow the owner that starts cleaning?

**Yes, on this local workload.** Switching which of four owners cleaned first moved the largest share of client waiting to that owner in all eight traced comparisons with a single cleaner. Seven runs had at least one GET in or above the original [47 ms bucket](remote-ssd.md#what-caused-the-47-ms-tail). In each, the first such queue started on the selected owner. The eighth had no such GET. In all eight, the busiest owner at load was still owner 3.

Deferring cleanup is insufficient. An untraced control with zero cleaning commits reached **1.06 seconds** GET p99, with 3,716 unfinished requests after three seconds. We cannot reconstruct that run's first delayed request or the one from the original remote SSD incident. The two storage environments differ.

## Moving the work

The [previous experiment](owner-lanes.md#where-the-first-long-wait-began) found that owner 3 both held the most keys and usually began cleaning first. To separate these factors, the [test build](../src/server.cpp) uses the ordinary engine's cleaning trigger independently on each owner. The production server has no per-owner switch. Loading and recovery use ordinary `towerd`. Timed trials all use `towerd_trigger`, with and without recording.

- Each series loads 16,000 full 8 KiB values for the highest 16,000 eight-byte IDs below 100 billion, distributed as 3,997, 3,911, 4,029 and 4,063 keys. Every replay within a series restores the same four files and checks their hashes. Each has 16,516 pages. Only the cleaning thresholds change in the first series.
- Four native reactors run on guest CPUs 2, 4, 6 and 8. The two client workers share CPUs 10 and 11. One SPDK target poller on CPU 1 serves four file-backed NVMe/TCP controllers. Client, server and target share one Linux ARM64 guest. This experiment requires multiple owners. [Seastar](runtime.md) currently serves one.
- The client uses 480 persistent mutual TLS connections with ordinary mixed routing and at most 16 issued requests per owner across both workers. The three-second schedule contains 20,400 GETs and 3,600 durable SETs at 8,000 commands/s. Both flushes remain enabled. Timings begin at scheduled arrival and end at verified reply, including the drain.
- A number from 0 to 3 selects the one owner with a 75% trigger. **A** selects all four. **N** selects none. The remaining owners use 92%, the [lowest whole percentage](../ci/reclaim_reads_report.py) above the maximum possible page use for this schedule, even charging one deletion page per expiring write. Every run checks actual commits against the selected owners. **S** records client, server and maintenance intervals. **U** disables all three. The second half reverses the first half.

Timely SETs count verified write replies by three seconds. Backlog counts all commands unfinished then. Commits count automatic cleanup publications at the post-run INFO sample. The first two time columns on the right start at the beginning of the schedule. For the first GET reaching 47,185,920 ns, follow its socket back to the earliest request in the uninterrupted queue. The final column shows which owner accounts for the largest share of waiting while exactly 16 requests to that owner were outstanding. A dash means the trace or event is absent.

| Trial | GET p99 ms | SET p99 ms | Timely SETs | Backlog | Commits | First cleaning ms | First long GET due ms | Queue head owner | Most full-window wait |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 01-3S | 680.53 | 651.17 | 3,386 | 1,443 | 405 | 170.54 | 188.25 | 3 | 3 (99.23%) |
| 02-1S | 789.58 | 782.24 | 3,226 | 2,576 | 340 | 738.62 | 921.00 | 1 | 1 (99.54%) |
| 03-0U | 1,298.14 | 1,308.62 | 3,041 | 3,836 | 403 | – | – | – | – |
| 04-2U | 476.05 | 456.65 | 3,432 | 1,200 | 409 | – | – | – | – |
| 05-NS | 7.84 | 23.53 | 3,589 | 24 | 0 | – | – | – | 3 (63.55%) |
| 06-AS | 445.64 | 418.38 | 3,461 | 908 | 1,706 | 168.71 | 1,046.50 | 3 | 3 (93.57%) |
| 07-3U | 21.07 | 38.14 | 3,577 | 66 | 481 | – | – | – | – |
| 08-1U | 26.84 | 48.76 | 3,594 | 21 | 348 | – | – | – | – |
| 09-0S | 32.90 | 53.02 | 3,597 | 6 | 442 | 423.21 | 2,453.38 | 0 | 0 (99.94%) |
| 10-2S | 14.11 | 34.60 | 3,587 | 26 | 486 | 322.42 | 2,516.88 | 2 | 2 (99.95%) |
| 11-NU | 31.82 | 44.30 | 3,591 | 23 | 0 | – | – | – | – |
| 12-AU | 1,272.97 | 1,260.39 | 2,890 | 4,887 | 1,659 | – | – | – | – |
| 13-AU | 517.47 | 489.16 | 3,375 | 1,586 | 1,547 | – | – | – | – |
| 14-NU | 1,060.11 | 1,029.70 | 3,061 | 3,716 | 0 | – | – | – | – |
| 15-2S | 7.35 | 25.30 | 3,596 | 7 | 520 | 318.97 | 1,406.62 | 2 | 2 (100.00%) |
| 16-0S | 1,132.46 | 1,094.71 | 3,162 | 3,043 | 405 | 423.91 | 604.75 | 0 | 0 (96.70%) |
| 17-1U | 1,055.92 | 1,043.33 | 3,112 | 3,376 | 325 | – | – | – | – |
| 18-3U | 66.06 | 79.43 | 3,557 | 198 | 481 | – | – | – | – |
| 19-AS | 495.98 | 458.23 | 3,397 | 1,346 | 1,635 | 174.85 | 388.50 | 3 | 3 (70.22%) |
| 20-NS | 5.72 | 14.01 | 3,594 | 14 | 0 | – | – | – | 3 (65.89%) |
| 21-2U | 1,755.32 | 1,715.47 | 2,688 | 6,142 | 409 | – | – | – | – |
| 22-0U | 207.62 | 183.24 | 3,568 | 156 | 404 | – | – | – | – |
| 23-1S | 21.27 | 42.66 | 3,594 | 8 | 403 | 735.01 | 921.00 | 1 | 1 (99.82%) |
| 24-3S | 7.89 | 26.48 | 3,591 | 19 | 541 | 172.99 | – | – | 3 (97.94%) |

## What held the 16 places?

The [replay](../ci/trigger_report.py) orders client admission, exchange stages and maintenance events on a common clock. For each interval with 16 outstanding exchanges and at least one waiting request, multiply the duration by the number waiting. Apportion this wait equally across the 16 exchanges and classify each by its current stage. Keep integer totals until reporting the percentages. For example, eight exchanges in the owner's queue account for half of that interval's weighted wait. The shares describe what occupied the window. They do not predict a speedup.

Across the eight single-cleaner traces, **94.93% of the client admission wait** coincided with 16 exchanges. The owner selected to clean accounted for **98.34%** of that full-window wait. The weighted stage distribution was as follows.

| Stage or overlap | Share of full-window wait |
|---|---:|
| Waiting in the owner's queue | 84.78% |
| Data transfer | 9.10% |
| First and final foreground flushes combined | 2.43% |
| Other foreground stages | 3.69% |
| Queue time overlapping cleaning, already included above | 37.24% |
| Queue time overlapping publication of relocated records, included in cleaning | 29.74% |
| Queue time overlapping expiry, included in queue time | 5.12% |

Percentages pool durations. A stall that affects many connections can dominate. The cleaner's publication interval begins after staging and runs through the final flush. It includes more than the flush calls. The code keeps the two durability barriers in every policy. This method also counts waiting below the limit and separately tracks any apparent overshoot between a client timestamp and atomic permit acquisition.

## Advancing independent GETs

A second series varies the existing [read resumption policy](independent-gets.md#reading-during-maintenance). **I** searches for independent GETs during foreground commits. **M** extends that search to cleaning and expiry. Both limit the search to 15 additional entries and at most one read depth of advances per operation. **3** keeps only owner 3 cleaning and **A** lets all owners clean. Each pair is shown with I first regardless of execution order.

| I / M | GET p99 ms I | GET p99 ms M | SET p99 ms I | SET p99 ms M | Timely I / M | Backlog I / M | Advanced in maintenance |
|---|---:|---:|---:|---:|---:|---:|---:|
| 01-3IS / 02-3MS | 2,441.08 | 5.53 | 2,403.34 | 17.99 | 2,557 / 3,586 | 7,124 / 33 | 269 |
| 04-AIU / 03-AMU | 14.04 | 24.44 | 25.85 | 38.80 | 3,593 / 3,577 | 11 / 44 | 1,138 |
| 05-3IU / 06-3MU | 549.45 | 3.85 | 523.76 | 13.63 | 3,504 / 3,594 | 634 / 12 | 228 |
| 08-AIS / 07-AMS | 19.23 | 62.39 | 31.88 | 76.15 | 3,590 / 3,591 | 16 / 20 | 2,162 |
| 09-AIS / 10-AMS | 17.10 | 13.98 | 29.36 | 31.23 | 3,588 / 3,591 | 22 / 17 | 1,306 |
| 12-3IU / 11-3MU | 7.22 | 6.53 | 18.58 | 18.87 | 3,592 / 3,589 | 11 / 16 | 270 |
| 13-AIU / 14-AMU | 12.86 | 8.63 | 26.80 | 23.79 | 3,593 / 3,592 | 14 / 14 | 811 |
| 16-3IS / 15-3MS | 81.79 | 31.42 | 87.69 | 47.45 | 3,591 / 3,595 | 13 / 8 | 330 |

With only owner 3 cleaning, M improved GET p99 in all four pairs. With all four cleaning, each policy won twice. M advanced 6,514 of 163,200 GETs during maintenance after examining 16,178 entries. Foreground advances also changed, from 9,618 under I to 3,868 under M. Keep the additional search optional. The fastest run still reached 3.85 ms, over 15 times the target.

### One long GET crossed the threshold before cleaning started

In [01-3IS](results/trigger/advance/01-3IS/), slot 1,301 was due 162.625 ms into the run. The following reconstruction uses the original client and server samples for socket 161.

1. A SET for owner 3 at slot 1,181 finished at 189.700 ms. A GET for owner 2 at slot 1,261 finished at 190.222 ms. Together the earlier replies delayed the measured GET by 27.597 ms.
2. The client began waiting for an owner 3 permit at 190.259 ms. The GET crossed the 47.186 ms boundary at 209.811 ms, **2.376 ms before the first cleaning operation** began at 212.187 ms. All 16 slots were in use for 18.305 ms of its 19.552 ms admission wait up to that boundary.
3. The client sent the GET at 214.993 ms and verified the reply at 216.387 ms. The round trip took 1.395 ms. The scheduled latency was 53.762 ms.

This timing rules out cleaning as the initiator of this particular delay. It also illustrates why following the first owner and checking the order of events answer different questions. The [test](../tests/trigger_occupancy.py) reconstructs this boundary, checks each interval against the client counters and compares the weighted calculation with a tick-by-tick reference.

### What ran before the threshold

Between scheduled arrival and the 47.186 ms boundary, **four foreground write groups were active on owner 3 for 41.081 ms**. Expiry occupied another 5.825 ms. GETs alone occupied 0.194 ms and 0.086 ms fell outside the measured intervals. Reads were active for 27.870 ms overall, including 22.207 ms concurrent with writes and 5.469 ms concurrent with expiry. These intervals describe work on the destination. The measured GET was still at the client, so these numbers overlap its wait for replies and a permit.

| Foreground group stage | Overlap in ms |
|---|---:|
| First member issued through last submission | 16.035 |
| Last submission through data completion | 12.020 |
| First flush | 5.987 |
| Descriptor write | 2.136 |
| Final flush | 4.902 |

The [replay](../ci/trigger_report.py) merges overlapping work of the same kind, splits the timeline wherever a kind starts or stops, and counts each publication once using the four completion timestamps shared by its members. It clips every stage to this GET's first 47,185,920 ns. The first stage includes preparing and probing the group. Elapsed time also includes any scheduling gaps. These traces cannot distinguish delay inside the controller from delay in polling for a completion.

```sh
python3 -B ci/trigger_report.py docs/results/trigger/advance --advance --crossing 01-3IS
```

## Recovery and decisions

Across both series the clients verified all 144,000 durable SETs, including 137,589 within the three-second schedules. Of 816,000 GETs, 761,789 took at least 250 µs. All 120 scheduled seconds missed the p99 target. Each trial killed the server and target, restarted both with the regular server at a 95% trigger, and verified 15,775 surviving values and 225 absences. All 640,000 checks passed. The [offline audit](rate-sweep.md#accounting-for-cold-writes) accounted for 1,007,616 recovery bytes from 123 expiry deletions. These were process restarts on a powered VM.

Keep the current defaults. The next trace should match the first long command to controller progress and CPU scheduling on separate hosts. In particular, separate time spent preparing a group from time waiting for reads and time off CPU. An end-of-run count of cleaning commits cannot identify the first stall.

The [follow-up experiment](followers.md) checks cold overwrites concurrently and measures group preparation with or without synchronous follower lookups. It also changes the read depth while keeping the group limit fixed.

## Reproduction

Use the [SPDK test image](owner-window.md#reproduction) with at least twelve guest CPUs. Run each comparison sequentially with fresh temporary controller files. The test binary accepts the one-based selector `--trial-clean-owner 1..4` only with a larger common threshold. The reports and the rest of this page use zero-based owner numbers. The runner checks the production binary rejects the flag and tests invalid configurations before loading data.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH PYTHONPATH=/src/ci:/src/tests:/src/tools
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j3 --target towerd towerd_trigger towerctl latency live_verify route_counts
    python3 -B /src/ci/trigger_trial.py /out/rotation
    python3 -B /src/ci/trigger_trial.py /out/advance --advance'
python3 -B ci/trigger_report.py "$out/rotation" --save
python3 -B ci/trigger_report.py "$out/advance" --advance --save
```

Replace `--save` with `--replay` to compare all local profiles with their raw recordings. The [archive](results/trigger/) includes all streams, restart receipts and derived profiles, plus the raw recordings for 01-3S, 02-1S, 05-NS and the first I/M pair. Run `python3 -B tests/trigger_occupancy.py` to validate the archive and both tables.
