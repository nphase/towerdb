# Can fewer SET writes prevent a long GET queue?

**The first slow writes on all four owners were individual SETs.** In the [remote cached minute with 3.48 s scheduled GET p99](remote-tcp.md), none of those four writes could have been combined with another member of its group. Combining data from subsequent SETs saves commands once a queue exists. The local mixed workload gave inconsistent GET p99 results. Leave `--coalesce-sets` off by default.

## How the slowdown started

The [earlier 47.25 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) lacks per-command storage timing. This analysis uses the four instrumented minutes of the later [remote SSD comparison](remote-tcp.md#the-comparison). All four owners shared one virtual controller. The reported times use the server clock.

Only run 2 had writes lasting at least 5 ms. The first such write on each owner was a data command for a single SET. At each start, **zero** requests already admitted for that owner were waiting to issue. The first four commands began within 1.967 ms of one another and were all outstanding together for 9.782 ms. The largest gap between checks of any of these commands was under 40 µs. Over the rest of the burst, the number of admitted requests waiting to issue at a slow write's start reached 17 on one owner.

| Owner | First start after admission (ms) | Completion (ms) | In flight (ms) | Largest polling gap (µs) |
|---:|---:|---:|---:|---:|
| 0 | 12,634.335 | 12,644.353 | 10.019 | 31.872 |
| 1 | 12,632.368 | 12,644.347 | 11.979 | 34.132 |
| 2 | 12,632.787 | 12,644.298 | 11.511 | 27.958 |
| 3 | 12,633.168 | 12,644.116 | 10.948 | 39.179 |

Of 1,503 slow writes, **1,495 lasted 10–13 ms**. The delays crossed foreground and maintenance work, data and descriptor pages. The counts below include only writes. Flushes have separate completion events.

| Source in run 2 | Data ≥250 µs | Descriptor ≥250 µs | Data ≥5 ms | Descriptor ≥5 ms |
|---|---:|---:|---:|---:|
| Individual SET | 1,629 | 671 | 128 | 124 |
| Grouped SETs | 635 | 175 | 287 | 107 |
| Circular cleanup | 2,423 | 795 | 401 | 390 |
| Expiry | 93 | 85 | 31 | 35 |
| Total | 4,780 | 1,726 | 847 | 656 |

Cleanup accounted for 791 long writes. Group data accounted for 287, or 19.1%. Each group still needs at least one data write. The counts cannot predict how many slow commands a new schedule would avoid. This comparison cannot separate controller behavior, virtualization or backend storage. The next hardware comparison should split the owners over independent physical controllers and repeat the same arrivals with the same flush policy.

The [analyzer](../ci/set_opportunity.py) checks the original request and owner recording digests. It identifies each publication by owner and four shared completion timestamps. It reconciles follower counts against INFO and assigns each write at or above 250 µs to a SET publication or a recorded cleanup or expiry interval. It checks every 5 ms event against the [prior callback list](results/gce-reply-tcp.jsonl). The [summary](results/gce-set-opportunity.jsonl) includes counts by group size and a histogram of requests with admission ≤ write start < issue for the same owner. This includes handoff time. Socket input and work still waiting at the client are outside that interval.

## What changed

The [server option](server.md) applies the existing [bounded write combining](coalesce.md) to plain SETs already accepted into one durable group. The owner still issues changes in queue order. It waits for no additional arrivals. Up to four adjacent extents fit in a command, at most 48 KiB. A maximum group has eight extents. Two commands cover a contiguous group and a ring wrap can require a third. Checkpoint mirroring, single SETs, MSET and timed writes retain separate submissions. Cleanup has its own switch.

Logical records and cache entries retain their original addresses. The owner waits for data completion, flushes, writes the descriptor and waits for the final flush before releasing any successful reply. This keeps [the storage format](storage.md) unchanged. The choice applies equally to native and Seastar owners.

## Interruption checks

* [Reactor tests](../tests/reactor.cpp) cover repeated keys, disconnections, a dependent GET, capacity refusal, wrap padding, a checkpoint mirror and the separate limits on SETs and cleanup.
* [The fault model](../tests/crash.cpp) passed 252 combined two-SET cases with or without asynchronous probes and cached keys. Another 102 cases interrupted two 48 KiB runs, the descriptor and both flushes, including torn transfers at record boundaries. All eight records recovered together and no acknowledged update was lost.
* [The delayed target test](../tests/runtime_sets.py) sent eight 256-byte keys with 8 KiB values on separate authenticated connections behind a leader. The underlying SPDK RAM device confirmed 24 data pages and one descriptor. With an artificial 100 ms delay on every write, draining the group and its dependent reads took 903.6 and 300.7 ms on native, and 903.4 and 302.3 ms on Seastar, separate then combined. These times demonstrate the command count.
* [Ten forced stops](results/docker-set-interruptions.jsonl) each reopened on the other runtime with cache disabled. Four followed confirmed replies. Six interrupted the group before its replies. After either data command the prior eight values survived. Once the descriptor reached the powered target, all eight replacements appeared. Every restart also checked the acknowledged leader. All 90 key checks passed. A first test draft expected a blank namespace on reopen. The final fixture checks the prior values explicitly before overwriting them. No power was removed.

## Mixed workload

The [four local trials](results/docker-set-runs.jsonl) used a shared ARM64 Linux VM, 4 native owners, one 96 MiB SPDK NVMe/TCP namespace backed by tmpfs, 20 mutual TLS connections, 2 polling workers, no page cache and 4,600 keys. Each scheduled 16,000 operations/s for six seconds, with 81,600 GETs and 14,400 durable SETs, 100 ms expiry churn and circular cleanup. The order reversed for the second pair. Counts of grouped data submissions exclude descriptors and singletons. Target writes include preload, other foreground writes, descriptors and maintenance.

| Run | Combine | Shared extents | Shared data submissions | Target writes | GET p99 (ms) | GET RTT p99 (ms) | SET p99 (ms) |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | Off | 4,281 | 4,281 | 38,461 | 569.4 | 11.37 | 569.4 |
| 2 | On | 2,368 | 1,281 | 39,462 | 91.4 | 6.32 | 91.5 |
| 3 | On | 3,186 | 1,712 | 38,155 | 572.5 | 9.32 | 572.5 |
| 4 | Off | 2,396 | 2,396 | 40,451 | 230.9 | 6.23 | 231.5 |

The enabled runs saved 2,561 of 5,554 shared submissions (46.1%) relative to issuing each observed extent separately. Group membership and cleanup work varied. Total target writes rose in one pair and fell in the other. Every run missed 250 µs scheduled GET p99. These results do not predict remote SSD latency.

All 57,600 scheduled writes were accepted. After each workload we killed the server, waited for the last short TTL to pass and reopened with the cache off. The independent client ledger agreed with all 18,400 value, absence and expiry checks and the recovered population. These local process restarts are separate from the guarded PCIe restart count.

## Reproducing the checks

Use the [isolated Linux setup](publication-cuts.md#repeating-the-live-test) with SPDK 25.05 and Seastar available. The target is disposable and needs only loopback. Use an empty output directory.

```sh
export PATH=/opt/spdk/scripts:$PATH
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
cmake -S /src -B /out/build -G Ninja -DCMAKE_BUILD_TYPE=Release -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON
cd /out/build
bash /src/ci/stall.sh runtime-sets
python3 -B /src/tests/set_runs_linux.py /out/mixed
```

Run the first command below with the original private server recordings, organized by case. The second uses only the committed results and synthetic boundary tests.

```sh
python3 -B ci/set_opportunity.py "$RECORDINGS"
python3 -B tests/set_runs_results.py
```
