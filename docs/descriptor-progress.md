# Which I/O kept moving while descriptor writes stalled?

**All 2,597 four-owner episodes had a storage read start and finish in the middle half of the first delayed descriptor write.** The owner that submitted that first write also completed a new read during it in 2,593 episodes. A continuous stop of the entire controller or the guest for the full duration of these writes is incompatible with the record.

These are ten instrumented minutes on virtual SSDs **after** the [47 ms incident](remote-ssd.md#what-caused-the-47-ms-tail). In the original minute, queued replies explain much of GET latency but no equivalent storage recording exists. The measurements here help separate delayed descriptor completions from a wider I/O stall in subsequent runs. They cannot identify whether the delay arose in hardware, virtualization or the host, or determine the original trigger.

## Group selection

Use the [previously published descriptor intervals](ssd-commands.md) in complete server seconds. Group overlapping writes that took at least 250 µs from submission to callback. Require exactly four commands, one per owner, with a nonempty common interval, at least 250 µs between the first and last submissions and less than 50 µs between the first and last callbacks. This is the existing [four-owner comparison](../ci/pcie_commands.py). The earliest submission in each selected group is unique. The rule makes no use of GET times, stalls on the client or which kind of work first issued the write.

Runs 5–6 used two descriptor pages per owner. The [matched rotation comparison](descriptor-rotation.md) used 2, 512, 512 and 2 pages in runs 7–10. Runs 11–14 used 512 pages with full caches in 12 and 13 only. A zero means no group met this specific timing criterion. It does not imply the absence of slow writes. The six runs using 512 pages had no qualifying groups.

## What progressed

The first three counts after Groups classify the first descriptor. **GETs inside first** counts storage reads fully inside that descriptor's interval. **Same owner** counts groups in which the first owner completed at least one such read. **Later SET progressed** counts groups with a later owner that started a foreground group and passed its data write and first flush while the first descriptor was outstanding. **GETs inside all four** counts reads strictly inside the common interval. **All owners read** counts groups where all four owners completed a read in that interval.

| Run | Groups | SET first | Cleaner first | Expiry first | GETs inside first | Same owner | Later SET progressed | GETs inside all four | All owners read |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5 | 1,142 | 374 | 751 | 17 | 30,342 | 1,142 | 1,044 | 11,840 | 684 |
| 6 | 1,151 | 392 | 734 | 25 | 30,447 | 1,151 | 1,056 | 12,055 | 696 |
| 7 | 162 | 66 | 87 | 9 | 3,072 | 160 | 123 | 1,066 | 71 |
| 8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 9 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 10 | 142 | 60 | 78 | 4 | 2,820 | 140 | 116 | 1,056 | 70 |
| 11 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 12 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 13 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 14 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

| Run | Client queues | GET waiting in those queues (s) | All GET waiting (s) | Share | Saved in replay (s) |
|---:|---:|---:|---:|---:|---:|
| 5 | 8,585 | 17.666 | 30.587 | 57.8% | 15.795 |
| 6 | 8,711 | 17.912 | 30.477 | 58.8% | 15.941 |
| 7 | 830 | 1.703 | 23.553 | 7.2% | 1.234 |
| 10 | 731 | 1.276 | 24.476 | 5.2% | 1.009 |

- Of the 66,681 reads fully inside the first command, 26,017 fell inside the common interval. At least one such read occurred in 2,545 groups. In 1,521 groups, **each** of the four owners completed one during that common interval.
- In 2,339 groups another owner issued a SET, finished its data stage and passed its first durability barrier before the first descriptor callback. In 370 groups all three other owners did so. The later descriptor still had to finish and pass the final barrier before acknowledgement.
- In 2,560 groups **all four** delayed writes had no completion-check gap as large as 50 µs. Independently, even assigning every read completion the most unfavorable instant allowed by its timestamps, no continuous interval with zero read callbacks could have occupied half of the first write in any selected group.

The second table counts [queues whose first exchange overlapped a slow write](descriptor-impact.md). Assign each queue to its first matching excess interval, including only the time after the write reached 250 µs. Include all GET waiting in that queue. In the last column, shorten just that excess on the starter and propagate the difference until the connection catches up. Actual progress of other commands shows why overlap need not translate to a speedup. This replay holds other service times fixed. The 18,857 queues accumulated 38.557 seconds of GET waiting across the four minutes. The replay recovered 33.980 seconds. Totals add simultaneous waits.

**A cleaner submitted the first descriptor in 1,650 groups (63.5%).** Those groups included 23.693 seconds of GET waiting. Only 13.024 seconds across all groups were in queues assigned directly to a cleaner descriptor. The first owner and the owner holding up a particular client can differ. The measurements do not show that the cleaner caused other writes to slow down. A [follow-up comparison](descriptor-pulses.md) tests recent publication activity and injects clustered and spaced delays, keeping both publication barriers. The high variability in waiting shares across the four runs rules out using this one pattern as a general explanation of p99.

## How to check the timing

The [collector](../ci/descriptor_progress.py) verifies the client, request and owner recordings against their saved digests. It reproduces each original schedule and the [whole-run queue totals](results/gce-descriptor-impact.jsonl). Device progress uses a single server monotonic clock. For a GET, the [historical reactor](https://github.com/nphase/towerdb/blob/bc1f9c4/src/reactor.hpp#L1242-L1283) marked issue before submitting to SPDK and stamped submission *after* the call. It marked data done when [consuming a successful completion](https://github.com/nphase/towerdb/blob/bc1f9c4/src/reactor.hpp#L795-L800). Only GETs with actual submissions count. The number of submissions must equal the recorded per-owner asynchronous GET totals. Requiring issue and data done strictly inside a write brackets the complete read. The response could still have been queued later.

For each possible pause start within the first write, a read issued strictly later places an upper limit on the pause end at its data-done timestamp. Take the earliest such limit, capped at the descriptor callback. The largest possible gap occurs for a start at the descriptor submission or at a read issue. The [interval calculation](../ci/pcie_progress.py) allows overlapping reads and arbitrary completion order.

A foreground publication may include several SETs. Use the earliest issue in the group. The [first flush boundary](https://github.com/nphase/towerdb/blob/bc1f9c4/src/reactor.hpp#L517-L537) follows descriptor submission. Require it before the leading callback. Count each later publisher once. For example, in the first qualifying group of run 5, owner 3 submitted its descriptor at 135.505126 ms and completed it at 138.128224 ms relative to the first whole second. SET 7,715 on owner 0 started at 135.558074 ms and passed its first flush by 135.775190 ms. Its descriptor callback occurred at 138.124816 ms. During the first descriptor, 27 GETs completed storage reads, eight on owner 3.

The [timing evidence](results/gce-descriptor-progress.json) gives one row per selected group in submission order per run. Times are integer nanoseconds relative to the first whole server second. Reconstruct the four commands from the original intervals. Each row has four lists.

- `details` gives the role and longest check gap for each descriptor. The existing `previous` label denotes a foreground SET publication.
- `reads` gives schedule slot, owner, issue and data done.
- `writes` gives descriptor index, SET slot, issue, data stage end and first flush boundary.
- `queues` gives the number of matching queues, their total GET waiting and the replay saving per descriptor.

## Live diagnostics

Use [`--trace-progress`](server.md#measuring-long-stalls) on a diagnostic server. A new `DESCRIPTOR_READS` row records whether the same queue pair made read progress during late descriptors. It counts every successful NVMe read issued strictly after descriptor submission whose callback the owner handled before the descriptor callback. This includes background reads and overwrite probes. The historical comparison above uses only submitted GETs. In both cases an absent read may just mean there was no independent demand.

The [socket tests](results/docker-descriptor-reads.jsonl) added 100 ms of target delay to data and descriptor writes, leaving reads untouched. One native owner, one Seastar shard and four native owners each ran with and without six independent GETs during an overwrite, once per owner. The recorder counted all 36 independent reads and none in the controls. The maximum interval without one of those callbacks ranged from 20.48 to 24.96 ms with reads and covered the entire descriptor in the controls. Target byte and operation counts agreed. All 24 values matched on cold restart. Single-owner tests reopened with the other runtime. This is a RAM-backed SPDK NVMe/TCP diagnostic check, outside the timed benchmark totals.

The [earlier write-delay controls](descriptor-impact.md#capture-the-first-slow-write) also ran with this recorder. All 192 deliberately delayed descriptor writes recorded zero nested reads during serial SETs. All 192 key checks passed on reopen. Run `runtime-writes` instead of `runtime-nested` in the fixture below to repeat those controls.

## Reproduce

```sh
python3 -B ci/descriptor_progress.py --results docs/results/gce-descriptor-progress.json
python3 -B tests/descriptor_progress_results.py
python3 -B tests/write_progress_results.py
```

With the [private numbered traces](queue-origins.md#reproduce) for runs 5–14, run `python3 -B ci/descriptor_progress.py --collect "$TRACE_ROOT" > checked.json` and compare the file with the published evidence. To exercise the live counters on a Linux guest with CPUs 0–11 available, use the [allocator image](allocator.md#reproduce) without attaching any host devices.

```sh
out=$(mktemp -d)
docker run --rm --network none --shm-size=1g -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash /src/ci/stall.sh runtime-nested
python3 -B tools/write_progress.py "$out/nested-four-read/server" --owners 4 --require-reads
```
