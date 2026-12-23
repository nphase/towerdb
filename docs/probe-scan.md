# Reading past a blocked GET during overwrite checks

**Keep the new mode experimental.** In a controlled delay test, an independent GET finished one read earlier on native and Seastar. In a four-minute 85/15 workload, scheduled GET p99 improved in both pairs but the number of GETs missing 250 µs rose in both. Every one-second window failed. The shared test host limits the performance conclusions.

## When a GET may move

[The previous policy](probe-queue.md) lets a GET at the front of a queue start while the owner checks the old record for a SET. A GET of the key being overwritten must wait. With `--resume-gets probe-scan`, the [owner](../src/reactor.hpp) can also search for an unrelated GET behind that blocked command. This applies the [bounded per-core work approach](redpanda.md) to an existing wait. It uses the existing read slots, owner and reply path.

* Only GETs on other connections may move. The search can pass GETs and plain unconditional SETs. A query, timed SET or other command ends the search. This preserves the position of each SET already undergoing a grouped check.
* The SET under verification has left the queue. Its full key is checked separately. The queued-key filter covers detached writers and checked followers. The publication filter covers changes already staged. Filter collisions postpone a GET.
* At most 15 additional entries are examined over the life of the probe. The cursor stays at the same position after removing an eligible GET. This avoids skipping the next command and prevents repeated scans on successive polls.
* The leader and checked followers retain their slots. The original depth and owner turn limits still apply to GETs. Inline misses consume a credit. A due maintenance tick or a completed leader check closes the window.
* The writer still waits for outstanding reads by default. The existing optional [publication gate](publish-gets.md) controls any overlap with publication. No write barrier or record format changes.

See the [server flags and counters](server.md#optional-listener-rotation). Counters are cumulative. On the native group, inspect each owner's `reactor_N_ring_probe_scan_checks` and `reactor_N_ring_probe_scan_gets`. A scanned GET is already included in the queued probe GET total.

## Opportunity in the original recordings

The [replay](../ci/probe_scan_report.py) uses the six [paired captures](live-pair.md). At each SET probe start we count GETs already at that owner and still waiting to issue. We exclude probe starts before all lanes have entered the recording or after any lane has left it. This keeps uncaptured requests out of the inferred queue. We reconstruct each eight-byte key and expiring SET from the schedule, sort by owner arrival and apply the 15-entry bound. Each probe may use at most seven additional slots at depth eight.

| Original capture | Probes | Waiting GETs | Front | Behind | All overlap ms | Front ms | Behind ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| live-pair/1-G | 833 | 8 | 8 | 0 | 0.651 | 0.651 | 0.000 |
| live-pair/2-F | 820 | 53 | 50 | 3 | 16.693 | 16.488 | 0.205 |
| live-pair-loopback/1-G | 830 | 25 | 25 | 0 | 25.951 | 25.951 | 0.000 |
| live-pair-loopback/2-F | 835 | 3 | 3 | 0 | 0.492 | 0.492 | 0.000 |
| live-pair-target/1-G | 766 | 242 | 197 | 43 | 54.672 | 44.342 | 10.086 |
| live-pair-target/2-F | 638 | 194 | 152 | 40 | 2407.986 | 1073.873 | 1334.049 |

The overlap runs from probe start to the earlier of GET issue and probe completion. Several GETs can wait concurrently, and a GET waiting across several probes can appear more than once. Front counts GETs accessible before the first blocked command. Behind counts the additional candidates. These figures assume spare read credits, an open maintenance window and unchanged service times. They describe where a search might help. Only a live run can measure actual admissions or p99. The older virtual SSD trace lacks these timestamps.

## Delayed target on native and Seastar

The [socket test](../tests/runtime_probe_queue.py) used 256-byte keys and 8 KiB values on an isolated SPDK NVMe/TCP RAM target with a 120 ms delay per read. One GET held the owner while an overwrite, a GET of the changed key and a GET of a stable key arrived on separate authenticated connections. With scanning, only the stable GET could start during verification. The writer also pipelined its own dependent GET. Both dependent reads had to return the full new value.

Times below are milliseconds from the initial GET send through the independent reply. [The log](results/reclaim-reads/probe-scan/socket.txt) also includes the initial reply, end time, device read count, stopped-image checks and final reopens.

| Owners | Runtime | Policy | Independent reply ms |
|---:|---|---|---:|
| 1 | native | probes | 360.715 |
| 1 | native | probe-scan | 241.632 |
| 1 | seastar | probe-scan | 240.846 |
| 1 | seastar | probes | 360.782 |
| 2 | native | probes | 360.803 |
| 2 | native | probe-scan | 240.579 |
| 2 | native | probe-scan | 240.905 |
| 2 | native | probes | 361.358 |

All four enabled runs reported one additional inspection and one advanced storage read each. All four controls reported zero. Two-owner runs forwarded commands from owner 1 to owner 0. The one-owner run changed runtimes halfway through the sequence. Every arm killed the server after completing the replies and the following start checked the prior values. The two final reopens used the default policy. Seastar reported reactor stalls and could not enable `SCHED_FIFO` for its timer thread in the container. The injected delays let us check ordering, but the times do not establish a performance ranking between runtimes.

## Mixed traffic and cleanup

Four fresh copies of one sealed database ran for 60 seconds each at 3,000 commands/s. The client used 20 persistent mutual TLS connections, two polling workers and the same seed and schedule throughout. The last 16,000 IDs below 100 billion have eight-byte keys and 8 KiB values. The four native owners used SPDK NVMe/TCP files on tmpfs. Cleaning began at 75% occupancy with asynchronous expiry and packed relocation. The server settled maintenance and was killed before every cold scan. Each arm restarted both the server and the software target.

Q uses `probes`. S uses `probe-scan`. Each pair has the opposite order from the other. Inspected counts entries examined past a blocked head. Submitted counts device reads from both the front and behind. The [raw streams and restart receipts](results/reclaim-reads/probe-scan) include every scheduled second.

| Trial | Probes | Front | Inspected | Behind | Submitted | Late GETs | Missed seconds | GET p99 ms | SET p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1-Q | 22,701 | 1,597 | 0 | 0 | 1,510 | 84,707 | 60 | 1019.216 | 1023.410 |
| 2-S | 22,023 | 2,749 | 1,418 | 662 | 3,278 | 106,247 | 60 | 544.211 | 551.551 |
| 3-S | 23,547 | 1,513 | 547 | 283 | 1,714 | 78,795 | 60 | 214.696 | 223.085 |
| 4-Q | 23,660 | 1,392 | 0 | 0 | 1,321 | 71,831 | 60 | 716.177 | 721.420 |

Both policies accepted 54,000 durable SETs across two trials each. Each cold scan checked 15,001 present and 999 absent records, including every expected value. No write was refused. The scans advanced 945 additional GETs among 306,000 scheduled GETs in S. That small fraction and the variation across controls make the p99 improvement hard to attribute. At the 250 µs deadline, Q missed 156,538 GETs and S missed 185,042. Keep the default unchanged and repeat on a separate client and dedicated NVMe before choosing a policy.

In the [matched replay](live-pair.md#how-much-can-shorter-queues-recover) of the earlier captures, removing every recorded GET queue wait during a probe left all 4,337 reads above the SSD threshold in the worst capture. That replay includes earlier commands on each connection.

## Process loss during an overwrite

The [fault tests](../tests/probe_queue.cpp) exercise both read completion orders, detached leaders and followers, the 15-entry limit, depth and maintenance limits, expired values, queued metadata queries, conditional writes and filter collisions. Sixteen fault cases interrupt a grouped write at eight submission or completion steps with both read orders. The test checks for a premature acknowledgement and reopens the simulated medium to verify both keys.

The [socket interruption test](../tests/runtime_probe_scan.py) used an additional 200 ms delay per write, two grouped overwrites, a dependent read and an independent read. Four runs stopped after the independent GET returned while both SETs were unresolved. Four waited for both acknowledgements, the dependent GET and the owner counters before stopping. In each case a fresh server checked all three 8 KiB records, including the previously acknowledged stable value. The one-owner cases switched between native and Seastar in both directions. The two-owner cases used native forwarding.

| Owners | Writer | Reopen | Acknowledged SETs | Unresolved SETs | Recovered group |
|---:|---|---|---:|---:|---|
| 1 | Native | Seastar | 2 | 0 | new |
| 1 | Seastar | Native | 0 | 2 | old |
| 1 | Native | Seastar | 0 | 2 | old |
| 1 | Seastar | Native | 2 | 0 | new |
| 2 | Native | Native | 2 | 0 | new |
| 2 | Native | Native | 0 | 2 | old |
| 2 | Native | Native | 0 | 2 | old |
| 2 | Native | Native | 2 | 0 | new |

The [eight receipts](results/reclaim-reads/probe-scan/cuts.jsonl) show what was observed on a powered RAM target. The unresolved clients had no acknowledgement. Either complete group can survive an interruption. A physical power-loss test and a storage device with known cache behavior are still required.

## Reproduce

Run from the repository root to check the archived results.

```sh
python3 -B ci/probe_scan_report.py docs/results/reclaim-reads
python3 -B ci/probe_scan_report.py docs/results/reclaim-reads/probe-scan QSSQ
python3 -B tests/probe_scan_results.py
```

For new measurements, use the [isolated SPDK fixture](idle-drain.md#reproduce) with Seastar available, an empty output directory and no host device attached. Run in the build directory. The device-delay tests create their own targets.

```sh
bash /src/ci/stall.sh runtime-probe-scan
bash /src/ci/stall.sh runtime-scan-cut
TMPDIR=/dev/shm python3 -B /src/ci/live_churn_trial.py /out/scan --count 16000 \
  --seconds 60 --rate 3000 --reopen-pct 95 --settle-cleaning --compare-probes QSSQ
python3 -B /src/ci/probe_scan_report.py /out/scan QSSQ
```
