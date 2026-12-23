# Does isolating a storage owner on its own connections stop the backlog?

**Keep the ordinary client mapping.** Giving each owner its own sockets eliminated cross-owner blocking on a connection. GET p99 improved in only three of twelve matched comparisons. Both untraced pairs with active cleanup favored ordinary sockets. Neither policy met 250 µs. Even the fastest run had a GET p99 of 4.00 ms.

The [initial virtual PCIe observation](remote-ssd.md#what-caused-the-47-ms-tail) retained aggregate counters. This experiment follows the first delayed requests on a different, local system. It cannot identify the original exchange. It does show how much delay a request can pass to a different owner and whether separating them helps.

## What changed

The [live workload](live-churn.md) starts with 20 logical streams. Each uses a permutation of its keys for SETs and samples that permutation for GETs. Both policies preserve the absolute schedule, key, value, version, TTL and serial ordering for each key. The [owner window](owner-window.md) still limits issued and unverified requests to 16 per destination across both polling workers. Only one exchange can occupy a connection at a time.

- **M** assigns a position to a socket group using its index modulo the number of groups. The same socket can send to several owners.
- **A** divides the groups equally among the owners. For position `p`, `g` groups and `n` owners, use group `(p % (g / n)) * n + owner(key)`. The socket number is `20 * group + lane`. Wrap the position at the end of the key permutation before this calculation. Every write and subsequent GET of one key stays on the same socket across wraps.

For four owners, 480 connections give six groups of 20 per owner. This is the largest equal allocation under the server's 512-connection ceiling. Mixing and splitting both used 480 sockets. The server can still accept a connection on a different reactor and forward requests. The [socket routing test](owner-sockets.md) changes the accepting reactor instead. The policies can also differ in the amount of client hashing, command order across keys and SET grouping.

### Running the optional policy

Use the [disposable database procedure](live-churn.md#run-on-a-dedicated-test-database). After loading the range once on four owners, run the following command with a new client log. A fresh comparison needs the original loaded images again.

```sh
python3 -B tools/live_churn.py run "$run/ids.db" "$run/stream.txt" \
  "$host" "$port" "$certs" --latency ./build/latency \
  --workers 2 --rate 8000 --seconds 3 --ttl-ms 100 \
  --sockets 480 --owner-window 16 --owner-lanes --paired-pttl
```

`--owner-lanes` requires a split live workload, an owner window, at least two owners and a socket count divisible by 20 times the owner count. The 500-socket client maximum limits this option to 25 owners. The client rejects unsupported combinations. Servers with more owners retain the ordinary mapping. Each partition can have idle sockets. The client bounds its search for a key on an empty socket by one full write rotation.

Format 5 records the new assignment. Both `verify` and [`verify-cut`](live-interruption.md) select the layout from the saved stream. The [Python checker](../tools/live_schedule.py) hashes each distinct mutated key once to validate socket counts, including independent completion boundaries for each connection. The check uses memory proportional to the number of connections and adds CPU work proportional to distinct keys written. The [native verifier](../tools/live_verify.cpp) walks the permutation forward and uses the actual socket's cutoff. The original formats retain their existing mappings.

## Matched comparisons

The [runner](../ci/owner_lanes_trial.py) uses four file-backed SPDK NVMe/TCP controllers and four native reactors in one ARM64 Linux guest. The target shares a single poller. Each series restores the same four source images and checks their hashes before every replay. The [paired preflight](verification.md) checks all 16,000 loaded values. The client then schedules 20,400 GETs and 3,600 durable SETs in three seconds over persistent mutual TLS connections. Keys are the highest 16,000 eight-byte IDs below 100 billion, values are 8 KiB, and 225 writes expire after 100 ms. The server uses no value cache, coalesces adjacent group writes and retains both durability barriers. A group holds at most eight SETs.

**B** starts automatic cleaning at 75%. **C** defers it to 92%, enough room for this schedule. We check the actual commit counts in each run. **T** records the client and request stages. **U** leaves those recordings disabled. **S** adds owner maintenance intervals in a separate series. The numbers in the first column give execution order. Each metric lists the mixed mapping first. Timely counts verified SET replies by three seconds. Backlog counts all commands unfinished then. Latency includes the drain and starts at scheduled arrival.

| Runs M / A | M GET p99 ms | A GET p99 ms | M SET p99 ms | A SET p99 ms | M timely | A timely | M backlog | A backlog |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 01-BMT / 02-BAT | 2,256.54 | 1,262.49 | 2,222.98 | 1,289.75 | 2,311 | 3,079 | 8,692 | 3,493 |
| 04-CMU / 03-CAU | 8.62 | 187.70 | 24.38 | 190.05 | 3,595 | 3,591 | 10 | 16 |
| 06-CMT / 05-CAT | 57.15 | 12.30 | 72.61 | 23.56 | 3,592 | 3,596 | 19 | 5 |
| 07-BMU / 08-BAU | 1,249.90 | 1,304.43 | 1,228.93 | 1,270.87 | 2,838 | 3,008 | 5,180 | 4,027 |
| 10-BMU / 09-BAU | 354.42 | 1,003.49 | 333.97 | 979.37 | 3,479 | 3,058 | 808 | 3,621 |
| 11-CMT / 12-CAT | 4.00 | 20.35 | 11.73 | 38.21 | 3,590 | 3,591 | 19 | 13 |
| 13-CMU / 14-CAU | 1,891.63 | 813.69 | 1,858.08 | 819.99 | 2,541 | 3,166 | 7,125 | 2,813 |
| 16-BMT / 15-BAT | 1,214.25 | 1,971.32 | 1,178.60 | 1,977.61 | 3,107 | 2,327 | 3,398 | 8,396 |
| 01-BMS / 02-BAS | 773.85 | 1,396.70 | 736.10 | 1,400.90 | 3,217 | 2,725 | 2,689 | 5,851 |
| 04-CMS / 03-CAS | 15.56 | 16.91 | 27.72 | 28.54 | 3,585 | 3,595 | 42 | 8 |
| 05-CMS / 06-CAS | 9.44 | 28.25 | 22.71 | 46.27 | 3,593 | 3,560 | 11 | 159 |
| 08-BMS / 07-BAS | 421.53 | 1,805.65 | 392.17 | 1,801.45 | 3,421 | 2,266 | 1,188 | 8,837 |

The [pilot](results/owner-lanes/pilot/) recorded a GET p99 of 34.49 seconds with partitioned connections and active cleaning, and 2.15 seconds on mixed connections with cleaning deferred. It changed both variables at once. The pilot is excluded from the pairs above and included in recovery counts. The 1.89 s tail in 13-CMU shows that a long stall can also occur with zero cleaning commits.

## What filled the queues

A GET can be stuck behind multiple earlier requests. Assigning all of its wait to the immediately preceding request can hide the activity consuming the time. The [replay](../ci/owner_lanes_report.py) splits each connection at every service stage. For each stage it sums the overlap with the waiting intervals of all later GETs on that socket. A command's own previous-reply wait is excluded from its service. A prefix sum of later arrival times makes the calculation independent of the number of overlapping followers per stage. The resulting total must equal the client's measured `DISPATCH blocked_ns`. Time adds across simultaneous waiters and can exceed the run length.

For the four [traced main runs](results/owner-lanes/main/) with cleaning active, the split was as follows. Percentages use summed durations within each policy.

| Question | Mixed | Partitioned |
|---|---:|---:|
| How much previous-reply delay came from a request for another owner? | 72.38% | 0% |
| How much came from the earlier request waiting for its own owner window? | 86.29% | 84.04% |
| What fraction of all window wait coincided with 16 issued exchanges on that owner? | 94.65% | 94.24% |
| GETs reaching 47.186 ms | 33,596 | 28,969 |
| GETs that had already waited that long for prior replies | 29,866 | 24,745 |

The first two percentages can overlap. The third uses a separate denominator and includes both GET and SET window waits. The send sample precedes the atomic admission check and verification precedes release. The replay counts outstanding exchanges using those timestamps. The client separately enforces the cap. A worker can hold a ticket while it waits to poll again.

### Where the first long wait began

Use the [original SSD histogram bucket](remote-ssd.md#what-caused-the-47-ms-tail) lower edge of 47,185,920 ns as a comparison threshold. Find the earliest scheduled GET whose verified latency reaches it. Walk backward on that connection until the previous reply was already complete by the next arrival. This identifies the first command in the uninterrupted queue, which can be a GET or SET. Queue time below runs from local admission or inbox removal through issue on the owner. Slots and owner numbers start at zero.

| Active cleaning | First long GET slot | Leading operation and slot | Owner | Leading owner queue ms | Overlap with cleaning ms | Overlap with expiry ms |
|---|---:|---|---:|---:|---:|---:|
| 01-BMT | 1,763 | GET 1,643 | 3 | 35.022 | Unrecorded | Unrecorded |
| 02-BAT | 3,828 | SET 3,728 | 3 | 24.171 | Unrecorded | Unrecorded |
| 15-BAT | 2,605 | SET 2,585 | 3 | 33.191 | Unrecorded | Unrecorded |
| 16-BMT | 2,525 | SET 2,445 | 3 | 43.332 | Unrecorded | Unrecorded |
| 01-BMS | 4,841 | SET 4,521 | 3 | 25.213 | 12.987 | 0 |
| 02-BAS | 3,360 | GET 3,280 | 3 | 41.901 | 18.962 | 1.471 |
| 07-BAS | 3,750 | SET 3,690 | 3 | 33.398 | 14.124 | 3.077 |
| 08-BMS | 1,311 | GET 1,211 | 1 | 0.000417 | 0 | 0.000417 |

Owner 3 held 4,063 keys at load, more than the other owners' 3,997, 3,911 and 4,029. Each controller had 16,516 pages and each initial value took three pages. In the four [maintenance recordings](results/owner-lanes/maintenance/) with cleaning enabled, owner 3 began cleaning first every time, 170–192 ms after the schedule began. The last row illustrates why the queue head alone is insufficient. It spent 7.27 ms waiting for its window, then 1.45 ms in the GET data stage. A later GET for owner 3 crossed the threshold after 18.32 ms of previous-reply delay and 33.12 ms of additional work.

Across those four runs, 54,350 GETs reached the comparison threshold in 5,980 separate queues. The first requests in those queues spent a combined 98.57 seconds waiting on their owners. Cleaning on that same owner overlapped 44.0% of this wait. Publishing relocated data through the final flush accounted for 34.35% of total wait, included in the cleaning fraction. Expiry overlapped another 7.1%. Other foreground work and polling can occur during these intervals. The percentages measure overlap, so removing cleaning would not necessarily save that much time.

The [follow-up comparison](trigger.md) moved the first cleaning trigger across all four owners while preserving the same client schedule, capacity and CPU placement. The concentration of waiting moved with the cleaner. A separate GET crossed the threshold before any cleaning began. Measuring the first queue and both flushes on independent hosts remains important.

## Recovery and interruptions

All 26 completed trials, including the two pilot runs, accepted 93,600 durable SETs. Of those, 78,605 were verified by the three-second boundary. The client measured 506,177 late GETs out of 530,400. Each trial killed the server and SPDK target, reopened at a 95% trigger, and checked 15,775 surviving values plus 225 expiries. All 416,000 ID checks passed. The [offline audit](rate-sweep.md#accounting-for-cold-writes) accounted for 466,944 recovery bytes, two pages each for 57 expiry deletions.

A [separate timeout](results/owner-lanes/cut/1-owner/) paused the disposable four-owner server after the first window at 4,000 commands/s. With 480 partitioned connections, the client sealed 4,053 replies including 605 verified SETs. Each owner had 16 unresolved requests. Of the 64 across the system, 50 were GETs and 14 were SETs. Seven of those SETs recovered the attempted version. Seven retained their previous state. None added to the acknowledgment count. After restart the paired native verifier and Python reference independently agreed on all 16,000 IDs, including 39 absences. The failed trial stays out of the performance comparison. The guest remained powered throughout.

## Reproduction

Use the [SPDK test image](owner-window.md#reproduction) and at least 12 guest CPUs. The trials run sequentially on disposable files with no external network. Each needs a fresh output directory.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j3 --target towerd towerctl latency live_verify route_counts
    python3 -B /src/ci/owner_lanes_trial.py /out/pilot --pilot
    python3 -B /src/ci/owner_lanes_trial.py /out/main
    python3 -B /src/ci/owner_lanes_trial.py /out/maintenance --maintenance
    python3 -B /src/ci/timeout_trial.py /out/cut --owner-lanes'
python3 -B ci/owner_lanes_report.py "$out/pilot" --pilot --save
python3 -B ci/owner_lanes_report.py "$out/main" --save
python3 -B ci/owner_lanes_report.py "$out/maintenance" --maintenance --save
```

Use `--replay` in place of `--save` to compare every local recording with its derived profile. The [archive](results/owner-lanes/) retains every client stream, recovery result and derived profile, plus the raw timings for the first matched pair in the main and maintenance series. Run `python3 -B tests/owner_lanes.py` to verify the archive and compare the overlap method with direct interval intersections. [Schedule tests](../tests/live_versions.py) and [native tests](../tests/churn.cpp) also cover repeated rotations, uneven socket populations, partial progress, interrupted writes and high IDs.
