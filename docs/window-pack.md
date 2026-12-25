# Reordering live records during cleanup

**Keep `--pack-reclaim-window` off by default.** It cut controller writes by 22.7% and 18.7% compared with ordered packing, but scheduled GET p99 rose in both comparisons. All four restarts verified 1,048,576 keys after 576,520 acknowledged SETs across the four runs. All eight native and Seastar compatibility checks passed.

## What moves

The [page-limited cleaner](page-reclaim.md) reads up to twelve pages at once. Its ordered layout combines adjacent groups and can move leading records into an earlier page. Consider six records of 2,600 bytes followed by six of 1,496 bytes, including the key and framing. The ordered layout takes nine pages. Pair each large record with one small record and all twelve fit in six pages.

`--pack-reclaim-window` enables a second layout on the same live records. It requires `--reclaim-by-page` and turns on record packing. The [engine](../src/engine.cpp) scans complete extents in FIFO order, verifies checksums and padding, and keeps each unexpired record whose exact source address is still indexed. The ordered layout is charged in full against the existing reserve. The candidate cannot fund another read or allow another write into the slice.

The [planner](../src/repack_window.hpp) considers at most 128 survivors. It skips sorting when the combined length already rules out a one-page saving. Otherwise it visits records by decreasing length, breaking ties by input position. A short record goes into the tightest extent with room, or starts another extent. A record larger than a page starts its own extent. Shorter records can go before it as long as its 16-byte header fits on the first page and the extent stays within its original page count. Only the last record can spill. This heuristic can miss a better layout.

The cleaner uses the new order only if it saves at least one whole data page. Larger populations, ties, explicit checkpoints and commits shared with a foreground SET retain the ordered layout. The controller still receives the relocation writes, a flush, the descriptor and its final flush under the normal durability policy. Recovery needs no new format or flag.

The [INFO counters](server.md) distinguish direct savings from the change in total traffic. `ring_repacked_windows` counts publications using the alternative. `ring_window_pages_saved` compares those publications with their ordered layouts. The latter is included in `ring_packed_pages_saved`. The new arrangement also changes future cleanup inputs, so multiplying the direct count by 4,096 cannot estimate total savings over a minute.

## Matched minutes

The [driver](../ci/sparse_epoch_trial.py) starts with four fresh RAM-backed SPDK NVMe/TCP namespaces in one ARM64 Linux VM. Each holds 45,056 pages. Four native owners use the word index, no value cache, packed appends, a 90% cleanup trigger, coalesced cleanup reads and writes, read reuse and separate cleanup commits. Each run uses the same binaries, loads 1,048,576 keys and then sends the same 960,000 operations at 16,000/s over 16 mutual TLS connections. Each connection allows 16 outstanding commands. The keys are 256 bytes. Each aligned block of 128 IDs includes 112 values of 128 bytes, 15 of 512 bytes and one of 8 KiB.

Each minute has 815,870 GETs and 144,130 durable SETs. The second pair reverses the order. After the last reply the driver waits for two identical idle samples, stops the writer and restarts both the target and server. It checks every value and expiry against the client ledger, compares the image hashes and rejects any controller write on recovery. The [report](../ci/window_pack_report.py) replays the [archived schedules](results/window-pack), reconstructs the load, and reconciles each owner's page and command totals with the controllers.

Bytes written include SET pages, SET descriptors, relocated pages and cleanup descriptors from the end of preload through idle. The denominator is the number of value bytes in acknowledged SETs. The measurement covers the virtual controller interface. It cannot measure physical flash wear.

| Run | SET pages | SET commits | Cleanups | Retired | Copied | Improved slices | Extra pages saved | Bytes written | B/value B |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ordered1 | 137,929 | 135,610 | 105,555 | 1,250,610 | 1,120,926 | 0 | 0 | 6,144,081,920 | 180.88× |
| window1 | 133,973 | 131,628 | 79,370 | 940,030 | 814,302 | 12,630 | 12,758 | 4,748,382,208 | 139.79× |
| window2 | 130,856 | 128,494 | 76,850 | 910,318 | 787,709 | 12,281 | 12,407 | 4,603,531,264 | 135.53× |
| ordered2 | 129,375 | 127,004 | 97,075 | 1,150,137 | 1,029,010 | 0 | 0 | 5,662,572,544 | 166.71× |

The cleaner copied 27.4% and 23.4% fewer pages. In the second comparison it saved 12,407 pages directly within slices but copied 241,301 fewer pages overall. It also retired fewer source pages. A tighter layout leaves room for more foreground writes before the next cleanup. The number of SET commits can change because the server groups outstanding writes as they arrive. In the second pair the new layout used 1,490 more foreground commits and 20,225 fewer cleanup commits.

| Run | Replies | SETs | Cleanup pages read | Flushes | Checked | Reopen writes B |
|---|---:|---:|---:|---:|---:|---:|
| ordered1 | 960,000 | 144,130 | 1,250,611 | 482,330 | 1,048,576 | 0 |
| window1 | 960,000 | 144,130 | 940,030 | 421,996 | 1,048,576 | 0 |
| window2 | 960,000 | 144,130 | 910,318 | 410,688 | 1,048,576 | 0 |
| ordered2 | 960,000 | 144,130 | 1,150,137 | 448,158 | 1,048,576 | 0 |

## Where GETs missed the deadline

GET latency starts at scheduled arrival and ends after the client verifies the bytes. Send delay ends at the first send attempt. Reply time covers the rest of the exchange. The p99 requests can differ across columns. Peak backlog counts all requests due and unfinished at a second boundary.

| Run | GET p99 ms | Send p99 ms | Reply p99 ms | Late GETs | Missed s | Peak backlog | Minimum waits ≥47.185920 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| ordered1 | 6.701 | 0.884 | 6.029 | 226,771 | 60 | 33 | 0 |
| window1 | 16.908 | 3.916 | 12.485 | 359,312 | 60 | 1,203 | 0 |
| window2 | 19.333 | 5.202 | 15.450 | 462,861 | 60 | 325 | 0 |
| ordered2 | 19.038 | 5.161 | 15.254 | 470,277 | 60 | 194 | 0 |

All 240 seconds missed the 250 µs goal. The [slot-wait bound](ten-million.md#queueing-at-high-occupancy) cannot establish a positive minimum count of waits as long as the [original virtual SSD p99](remote-ssd.md). A zero lower bound allows long waits. These local runs do not identify the cause of the first slow exchange in that SSD trial.

| Run | Residual p99 floor ms | Still late | Late reply | Excess after removing 3 s | Commands ≥5 ms | With polling gap |
|---|---:|---:|---:|---:|---:|---:|
| ordered1 | 6.537216 | 226,771 | 213,249 | 195,652 | 241 | 229 |
| window1 | 12.943360 | 359,312 | 342,966 | 321,575 | 1,248 | 1,165 |
| window2 | 15.859712 | 462,847 | 444,375 | 425,330 | 2,325 | 2,147 |
| ordered2 | 15.663104 | 470,276 | 451,170 | 432,741 | 2,424 | 2,282 |

We subtracted each GET's wait for an available pipeline slot. The residual includes the rest of client dispatch plus the entire reply time. **Still late** counts requests at or above 250 µs after this subtraction. **Late reply** counts those whose time from the first send attempt alone reached 250 µs. At most 14 GETs in any run fell below the deadline by removing slot waits. Even discarding the [three most damaging seconds](window-pipeline.md) after this adjustment leaves at least 195,652 more misses than allowed.

Slow commands include reads, data writes, descriptors and flushes from the end of preload through idle. Over 92% of commands taking at least 5 ms in each run included a gap of 250 µs or more between completion checks. This interval includes time before the owner observed completion. The counts cannot isolate device time or attribute an individual GET to a specific command. The shared VM and the variation between ordered controls limit the latency comparison. Repeat with separate client and storage hosts and record per-owner CPU time alongside the command trace.

## Recovery and compatibility

The [cross-runtime fixture](../ci/window_pack_trial.py) starts with 379 data pages, just enough to trigger one cleanup. Short records use the six pairs above. The spill case starts with two 8,193-byte records, two 4,080-byte records, two 2,600-byte records and two 1,496-byte records. Each 4,080-byte record leaves exactly 16 bytes in the first page for a long record's header. The last entry in each extent can cross a page boundary.

After one publication the fixture kills the writer and restarts the target. The other runtime opens the images with packing disabled and checks each value and TTL. Total bytes here include the initial descriptor and seed writes. The same input and packing choice must yield byte-identical images under both runtimes.

| Records | Writer | Packing | Copied | Bytes written | Checked | Reopen writes B |
|---|---:|---:|---:|---:|---:|---:|
| Short | Native | Ordered | 9 | 3,149,824 | 379 | 0 |
| Short | Native | Window | 6 | 3,137,536 | 379 | 0 |
| Short | Seastar | Ordered | 9 | 3,149,824 | 379 | 0 |
| Short | Seastar | Window | 6 | 3,137,536 | 379 | 0 |
| Spill | Native | Ordered | 11 | 3,141,632 | 375 | 0 |
| Spill | Native | Window | 8 | 3,129,344 | 375 | 0 |
| Spill | Seastar | Ordered | 11 | 3,141,632 | 375 | 0 |
| Spill | Seastar | Window | 8 | 3,129,344 | 375 | 0 |

The [crash tests](../tests/crash.cpp) exercise wrap, an acknowledged overwrite, partial data and descriptor persistence, combined and separate source reads, and both final flush and descriptor FUA. The new case passed 1,204 simulated interruptions, 1,008 after acknowledgment. The [reactor tests](../tests/reactor.cpp) corrupt the last source extent and check that a 720-record slice retains the entire ordered image. The [planner tests](../tests/repack_window.cpp) cover the 128-record cutoff, ten thousand generated inputs, header placement, prefix trimming, expiry, stale versions and delayed publication counters.

These tests cover process termination and modeled persistence faults. Physical power loss, flash endurance and live recovery at 100 billion keys remain open.

## Reproduce

A release build of `packed_footprint` and Python are enough to audit the saved runs.

```sh
python3 -B ci/window_pack_report.py build/packed_footprint
```

For fresh measurements use the [isolated Linux image](page-reclaim.md#reproduce) with SPDK and Seastar, CPUs 0 through 11 and an empty output directory. The servers and clients use loopback inside each container. Run one case at a time.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --memory=3500m --memory-swap=3500m \
    -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator bash -ec '
      cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
      cmake --build /out/build -j3 --target towerd towerd_seastar latency live_verify
    '
run_window_pack_case() {
    docker run --rm --init --network none --shm-size=2g --memory=3900m --memory-swap=3900m \
        -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" -w /bin-test \
        -e PYTHONPATH=/src/ci:/src/tests:/src/tools -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
        towerdb-allocator python3 -B "$@"
}
run_window_pack_minute() {
    name=$1
    shift
    run_window_pack_case /src/ci/sparse_epoch_trial.py "/out/$name" --continuous --drain \
        --page-policy separate --reclaim-window pages --pipeline-depth 16 "$@"
}
run_window_pack_minute ordered1
run_window_pack_minute window1 --pack-window
run_window_pack_minute window2 --pack-window
run_window_pack_minute ordered2
run_window_pack_case /src/ci/window_pack_trial.py > "$out/runtime.jsonl"
python3 -B ci/window_pack_report.py build/packed_footprint --folder "$out"
```
