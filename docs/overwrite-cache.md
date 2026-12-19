# Can we avoid reading the previous value on SET?

**An exact key match can remove the storage read used to identify an overwrite.** The option stays off by default. It leaves values on storage, and the latency goal is measured on GET from scheduled arrival to verified reply.

## Evidence from the virtual SSD

The original [47.25 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) has no per-request server trace. The client was waiting on earlier replies during most of the delay. [Later remote measurements](queue-origins.md) tie most client waiting on uncached runs to queues that began with SET. Here we look inside the server for one possible source of that delay.

The [four later traces](descriptor-rotation.md) contain 3,264,000 GETs and 471,313 asynchronous SET probes on four storage owners. Of 41.719 cumulative seconds that reads waited at their owner, **38.920 s** came from 163,634 waits of at least 50 µs. During those waits, **12.385 s (31.8%)** coincided with the owner checking an old record. Another **8.913 s (22.9%)** fell between completing that check and submitting the write. For 4.561 s of this latter interval there was also a GET read in flight.

| Descriptor pages | Long GET waits | Wait, s | During check, s | After check until submission, s | Of that, with GET outstanding, s |
|---:|---:|---:|---:|---:|---:|
| 2 | 41,937 | 10.777 | 3.252 | 2.386 | 1.122 |
| 512 | 39,853 | 8.680 | 2.934 | 2.069 | 1.146 |
| 512 | 40,165 | 8.882 | 2.978 | 2.091 | 1.160 |
| 2 | 41,679 | 10.580 | 3.221 | 2.368 | 1.133 |

The [analyzer](../ci/overwrite_waits.py) checks each server trace against its digest, verifies timestamp order and intersects intervals **on the same owner**. A queue interval starts at dequeue for a forwarded GET or admission for a local GET. It ends at issue. A probe spans its submission through completion. The post-check interval ends at submission of the data write. We combine concurrent GET reads before measuring their overlap with that interval. Each waiting GET is charged separately. The [counts per owner](results/gce-overwrite-waits.jsonl) reconcile with the original trace totals. Other work can run during these intervals. The overlap cannot establish how much latency removing a check would save.

## How much GET latency could these intervals explain?

The [connection replay](lane-replay.md#what-changes-in-the-replay) matches each server request with its client exchange and recomputes when the next command can start on that connection. Each column removes one more interval. The earlier 50 µs threshold is for the descriptive counts only. **Replay includes every queue wait**, even one shorter than 50 µs. The values are scheduled GET p99 in microseconds.

| Descriptor pages | Observed | Remove each SET's own probe | Also remove time queued during probes | Also remove time queued until submission |
|---:|---:|---:|---:|---:|
| 2 | 1,521.7 | 1,439.7 | 1,343.5 | 1,304.6 |
| 512 | 800.8 | 763.9 | 706.6 | 690.2 |
| 512 | 816.1 | 776.2 | 719.9 | 704.5 |
| 2 | 1,546.2 | 1,466.4 | 1,374.2 | 1,335.3 |

The first change shortens only the SET round trip. A later GET benefits only if the previous reply was holding it up. Next, for each GET or SET waiting on an owner, subtract the part of its pre-issue wait that overlapped another SET probe on the same owner. The final column extends that overlap until the earlier write's data submission. It gives the waiting command credit even for unavoidable work. A GET that has already started reading keeps its entire read duration.

Removing probes and the time queued during them reduced scheduled GET p99 **11.1–11.8% in replay**. Cumulative GET waiting for previous replies fell from 57.594 s to 42.249 s. Only **2,301 of 3,141,313** late GETs crossed below 250 µs. Even the most generous scenario left 3,136,872 late GETs out of 3,264,000. The client schedule, other dispatch costs, read times, write barriers and all remaining server timings stay fixed. This is a sensitivity test. Real scheduling changes can affect contention, grouping and the amount of time spent awaiting I/O.

## What changes

Set `--overwrite-cache-mib 1` on a durable SPDK reactor with `--ring --async-probes` and the [required asynchronous write settings](server.md#grouping-queued-sets). The native and Seastar runtimes share the implementation. The limit defaults to zero. This cache is independent of `--cache-mib`.

- After opening or replaying the log, the owner starts with an empty table. After inserting or replacing a key in the live index, it records the index slot, key length and up to 256 exact key bytes. It stores no value, address or expiry. Each record takes 272 bytes on the tested 64-bit builds. The table size is the smaller of the slot count and the number of whole entries that fit the limit.
- To skip a read, the first candidate in the [index](../src/index.hpp) must match both the slot and the **entire binary key**. The table uses the slot modulo its size. An eviction, a tag collision or a cold slot falls back to the usual lookup. The [engine](../src/engine.cpp) checks again when staging a write. Deletion and expiry invalidate the entry, and relocation leaves the key in the same slot. A staged update can supply a key to another member of its group.
- GET still reads and verifies the record as before. Conditional operations keep their existence and expiry checks. Multi-key writes retain their preflight checks. The [reactor](../src/reactor.hpp) orders a durable reply after the data write, flush, commit descriptor and final flush. There is no format change. A hit does skip the opportunity to detect a damaged old record on that particular lookup. A subsequent read, cleaning pass or replay can still encounter damaged media.
- INFO reports `overwrite_cache_mib` and `overwrite_cache_bytes` per owner when enabled. The latter counts allocated entries, excluding allocator overhead. `overwrite_hits` or `reactor_I_overwrite_hits` counts hits when staging, including timed writes and followers. `probe_reads` counts asynchronous leader checks. The two counts cover different populations.

In the local comparison each owner had 2,560 slots, so a 1 MiB limit allocated 696,320 bytes per owner, about 2.66 MiB total. The entire index fit. At 100 billion keys an equally provisioned table with 125 billion slots would consume 34 TB in addition to the index. A practical memory budget can cover only a fraction of that population.

## Testing publication and recovery

The [engine and reactor tests](../tests/overwrite.cpp) cover binary keys, empty keys, 8 KiB values, tag collisions, deletion, expiry, grouped updates, disconnect, cold restart and faults at every publication stage. A fixed sequence of 2,048 operations compared every response, key count and byte of the circular image with the option off and with a five-entry table. Both versions ran expiry and packed cleaning through repeated wraps.

The [fault model](../tests/crash.cpp) exercised 72 additional histories for two cached keys updated in a single durable group followed by a GET. Nine tear lengths crossed seven interruption points and one completion. Eighteen interruptions occurred after both replies to SET, during the cold GET. A fresh engine with no key cache had to see a complete old or new pair before acknowledgment, and the complete new pair after acknowledgment.

The [socket test](../tests/runtime_overwrite.py) imposed a 20 ms read delay on an isolated SPDK NVMe/TCP RAM target. It initialized the log on Seastar, alternated native and Seastar servers with the option off, on, on and off, and reopened the final image on native. All nine reopens after SIGKILL recovered the last acknowledged value. Each measured server overwrote a 256-byte binary key with four 8 KiB values, including one timed SET. All [32 GETs after updates](results/docker-overwrite-order.txt) read the correct data from storage. The first SET after restart always checked storage, including when a GET had just read the key.

| Runtime | SET with a probe, ms | SET with an exact key hit, ms | Subsequent GET, ms |
|---|---:|---:|---:|
| Native | 20.205–20.314 | 0.157–0.227 | 20.154–20.318 |
| Seastar | 20.223–20.523 | 0.148–0.213 | 20.138–20.317 |

The columns in the recording are label, arm, runtime, update number, enabled flag, cumulative hits, cumulative probes, SET time to acknowledgment and following GET duration. Durations are nanoseconds. Seastar used the POSIX timer fallback without real-time scheduling. The artificial delay isolates the saved read. Storage stayed powered throughout.

## Scheduled 85/15 workload

The [eight one-minute runs](results/docker-overwrite-cache.jsonl) used four native owners and 20 persistent mutual TLS connections with AUTH. Each minute scheduled 816,000 GETs and 144,000 SETs at 16,000 commands per second. The 7,820 records included keys up to 256 bytes and 1, 4 and 8 KiB values. Some updates set PX 100. At depth eight with groups of up to eight, the circular log used active expiry, packed cleaning at 93% occupancy and no value cache. Early and grouped probes were off. Only plain SET leaders used asynchronous probes.

Each run had a fresh 64 MiB SPDK NVMe/TCP RAM target. The first four added 120 µs to every read, including cleaner reads. The other four had no added delay. All ran in a shared Linux VM, with the target on CPU 1, owners on CPUs 2, 4, 6 and 8, client on CPUs 10 and 11 and sampler on CPU 9. The client and server binaries stayed the same throughout. No physical SSD was involved.

GET and SET p99 begin at scheduled arrival. GET round-trip time (RTT) starts at dispatch. The median second is the 30th smallest of 60 one-second GET p99s. A GET is late at 250 µs or more. A second misses if more than 1% of its GETs are late. The read columns count asynchronous SET probes and GET reads separately.

| Added read delay | Key cache | Hits | SET probes | GET reads | GET p99 ms | RTT p99 µs | SET p99 ms | Median second µs | Late GETs | Missed seconds |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 120 µs | Off | 0 | 124,279 | 769,846 | 50.070 | 824.3 | 50.856 | 816.1 | 85,431 | 60 |
| 120 µs | On | 135,772 | 0 | 769,827 | 217.317 | 1,409.0 | 217.055 | 2,928.6 | 144,677 | 60 |
| 120 µs | On | 135,764 | 0 | 769,811 | 18.907 | 1,210.4 | 19.333 | 3,416.1 | 114,084 | 60 |
| 120 µs | Off | 0 | 120,736 | 769,831 | 76.022 | 1,994.8 | 77.726 | 6,307.8 | 194,427 | 60 |
| None | Off | 0 | 126,697 | 769,810 | 2.556 | 407.0 | 2.879 | 451.6 | 28,447 | 60 |
| None | On | 135,763 | 0 | 769,801 | 0.449 | 271.9 | 0.555 | 367.6 | 17,051 | 60 |
| None | On | 135,765 | 0 | 769,798 | 0.417 | 244.7 | 0.510 | 359.4 | 15,176 | 60 |
| None | Off | 0 | 127,263 | 769,815 | 0.421 | 257.5 | 0.548 | 367.6 | 15,687 | 60 |

All **7,680,000 commands** succeeded. After each server kill an ordinary cold server checked all final values and expiries against the client ledger. All **62,560 state checks** passed. These are repeated checks of 7,820 records. The [57 guarded virtual PCIe restarts](remote-ssd.md#recovery-coverage) are separate, earlier evidence and did not use this option. Physical power loss remains untested.

The four controls submitted **498,975** asynchronous SET probes. The enabled runs submitted **zero** and recorded **543,064** hits. The server reported 13,411,499 pages read across the controls and 12,347,536 with the option on, a 7.9% reduction. The counts include cleaning. GET storage reads remained close to 770,000 per minute in both groups.

**All 480 seconds missed the scheduled GET target.** The added-delay pairs moved in opposite directions. Without added delay the first control reached 2.556 ms, both enabled runs reached 0.417–0.449 ms and the last control reached 0.421 ms. In that last pair, median one-second p99 differed by only 8.2 µs. The [client replay](queue-origins.md#what-changes-in-replay) that removes all waiting on previous replies still left 387–416 µs p99 in the two enabled runs without added delay. None of these measurements establishes a repeatable improvement in the remote tail.

The [earlier CPU-only phase prediction](phase-controls.md#predict-the-next-windows-without-storage) identified seconds 10, 6, 2 and 57 in the delayed runs. The worst seconds were 10, 5, 4 and 57, respectively. The periodic effect alone cannot explain all of the observed peaks. Keep all seconds and measure the next comparison on an independent client with a working set larger than memory. Vary key popularity and compare partial key coverage with the same memory spent on data pages.

An [earlier control](results/docker-overwrite-incomplete.json) finished all 960,000 client operations with 27.886 ms scheduled GET p99. Its parser rejected the schedule timestamp before restart verification. The target was discarded and the comparison restarted after fixing the parser. That control receives no recovery credit. After the four delayed runs completed, the shell running the suite stopped on a syntax error while the script was being edited. The checked script launched the second series separately. All eight complete runs are included.

## Reproduce

Use the [isolated Docker setup](allocator.md#reproduce) with SPDK and Seastar, a fresh output directory at `/out`, private loopback networking and 12 logical CPUs. From the writable build directory run each command in order.

```sh
cmake --build . --target towerd towerd_seastar latency overwrite_tests crash_tests
./overwrite_tests
./crash_tests
bash /src/ci/stall.sh runtime-overwrite > /out/order.log
grep '^OVERWRITE ' /out/order.log > /out/order.txt
TOWER_QUEUE_ORIGINS=1 bash /src/ci/stall.sh overwrite-delay
TOWER_QUEUE_ORIGINS=1 bash /src/ci/stall.sh overwrite-cache
python3 -B /src/ci/queue_trial_report.py --overwrite --collect /out > /out/trials.jsonl
python3 -B /src/ci/queue_trial_report.py --overwrite --results /out/trials.jsonl --logs /out
```

From the repository root, verify the published summaries or regenerate the cloud overlaps if the original server traces are available. The [regression test](../tests/overwrite_results.py) also compares queue overlap with a direct calculation over random intervals.

```sh
python3 -B ci/overwrite_waits.py --results docs/results/gce-overwrite-waits.jsonl
python3 -B ci/queue_trial_report.py --overwrite --results docs/results/docker-overwrite-cache.jsonl
python3 -B tests/overwrite_results.py
# Optional, with each original requests.bin under its trial directory
python3 -B ci/overwrite_waits.py --collect "$TRACE_ROOT" > /tmp/overwrite-waits.jsonl
cmp /tmp/overwrite-waits.jsonl docs/results/gce-overwrite-waits.jsonl
```
