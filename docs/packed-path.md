# From NVMe read submission to target execution

**Most of the longer waits between send and receive coincided with slow polling steps at the target.** In two runs those steps covered 70.9% and 73.9% of the total time between the socket calls. For reads taking at least 5 ms from issue to target entry, coverage rose to 99.8% and 99.7%. Both runs missed the 250 µs scheduled GET p99 goal, as did a control using the ordinary server and client.

## Results at four million live keys

Each run started with a fresh load of 4,194,304 persistent 256-byte keys on four disposable RAM-backed NVMe/TCP namespaces. The [mixed value schedule](packed-capacity.md#population-and-workload) has a 236-byte average and includes 8 KiB values. Sixteen persistent mutual TLS connections offered 16,000 operations/s for one minute. Each run used the same 815,808 GETs and 144,192 SETs, with durable acknowledgements, the native reactor and no TowerDB data cache. The circular log never reached the cleaning threshold.

| Run | GET p99 ms | p99.9 ms | Reply p99 ms | Late | Late without prior wait | 8 KiB late | Seconds missed | Ready ms | Verified |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sample | 531.104 | 590.348 | 1.589 | 88,002 | 52,104 | 702 | 54 | 2,838.725 | 4,194,304 |
| watch | 580.911 | 666.894 | 0.951 | 52,731 | 31,802 | 426 | 48 | 3,645.255 | 4,194,304 |
| control | 331.874 | 535.822 | 0.684 | 36,596 | 22,429 | 289 | 25 | 2,991.184 | 4,194,304 |
| repeat | 387.973 | 587.203 | 0.409 | 25,304 | 13,414 | 196 | 14 | 3,023.268 | 4,194,304 |

The rows are in run order. **Sample** records the client, server, target and transport. **Watch** adds timestamps around the target's polling calls. **Control** uses the ordinary server and client with the normal capacity workload counters. **Repeat** returns to the exact watch binaries. The ordinary recovery binary was identical across all four runs. The sample used an earlier build of the two diagnostic endpoints, before adding the poll recorder.

GET latency starts at scheduled arrival and ends when the client verifies the reply. Reply latency starts when sending begins. Late counts GETs that took at least 250 µs. A minute can have at most 8,158 late reads overall and 63 among its 6,397 large reads. The column without prior wait subtracts only the delay waiting for the preceding reply on that connection. The tests share a Linux VM. Timing the calls adds work, especially in a busy polling loop. Run-to-run differences cannot measure the overhead of any one clock.

The next table gives scheduled GET p99 for each value size and scheduled SET p99 across all sizes. Backlog counts commands still outstanding at the end of the scheduled minute. Drain is the time to finish them. Storage writes include the initial load. Restart writes cover the entire reopen and verification scan.

| Run | 128 B ms | 512 B ms | 8 KiB ms | SET ms | Backlog | Drain µs | Bytes written | Restart writes B |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| sample | 531.104 | 532.152 | 546.308 | 533.201 | 1 | 12.278 | 5,615,726,592 | 0 |
| watch | 580.911 | 577.765 | 556.794 | 581.960 | 2 | 90.694 | 5,626,482,688 | 0 |
| control | 330.301 | 342.884 | 336.593 | 334.496 | 0 | 0.000 | 5,632,180,224 | 0 |
| repeat | 387.973 | 387.973 | 402.653 | 394.265 | 0 | 0.000 | 5,635,514,368 | 0 |

All 576,768 timed SETs succeeded. The three traces linked 6,476,664 storage reads and matched both flushes in each of 425,524 timed publications. After the last replies, the fixture killed the server and target, reopened the same images at replay depth eight and checked every value byte and PTTL. The four scans made 16,777,216 checks over the same 4,194,304 distinct keys. Namespace hashes stayed unchanged. Other local tests ran during portions of the recovery scans. This covers process loss after draining the workloads. The images stayed powered and the test did not exercise log turnover.

## Matching a read on both sides

The [recorder](../ci/packed_socket.c) brackets the initiator's successful `sendmsg` or `writev` calls and the target's successful `readv` calls. It uses loopback NVMe/TCP connections on port 4420 in a container with external networking disabled. These are the storage sockets. The Redis client and its TLS connection run earlier and later in the request path.

The [stream decoder](../ci/packed_stream.h) consumes only the accepted byte count. A call can stop partway through a command or carry several. It identifies each connection from the test subsystem name and queue identifier, skips write payloads and records the end offset of each read command. Logs contain no keys or values. The [analysis](../ci/packed_path.py) requires an exact match by controller, queue, stream offset, command ID, block range and order. It then joins the target execution to the foreground GET using the [original timing checks](packed-timing.md#how-each-exchange-was-matched).

| Run | Reads joined | Timed GETs | Split sends | Split receives | Receive returned first | Issue to target ms | Pending after submission ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| sample | 2,158,898 | 815,808 | 0 | 0 | 3,976 | 23,615.395 | 1,833.650 |
| watch | 2,158,891 | 815,808 | 0 | 0 | 3,282 | 15,893.493 | 1,484.887 |
| repeat | 2,158,875 | 815,808 | 0 | 0 | 1,618 | 10,412.539 | 1,027.840 |

The read count includes initialization, preload, probes and GETs. The remaining columns refer to timed GETs. Split counts refer to commands spanning more than one successful socket call. Receive returned first counts final receive calls that finished before their corresponding send returned. Pending after submission counts the time between returning to the owner from submission and beginning a later successful send, clipped at zero.

## Where the time went

The first table sums milliseconds across the GETs. Several commands can wait during the same wall-clock interval.

| Stage | sample | watch | repeat |
|---|---:|---:|---:|
| pending | 2,139.710 | 1,785.863 | 1,264.406 |
| fragments | 0.000 | 0.000 | 0.000 |
| send | 3,454.068 | 3,450.955 | 2,833.357 |
| between | 14,644.912 | 8,268.202 | 4,679.885 |
| overlap | 42.220 | 26.421 | 19.259 |
| receive | 1,147.715 | 1,018.745 | 768.244 |
| dispatch | 2,186.770 | 1,343.306 | 847.388 |

This table counts where each GET first crossed its 250 µs scheduled deadline, limited to crossings between issue and target entry.

| Stage | sample | watch | repeat |
|---|---:|---:|---:|
| pending | 400 | 368 | 105 |
| fragments | 0 | 0 | 0 |
| send | 331 | 289 | 69 |
| between | 5,790 | 3,523 | 1,103 |
| overlap | 7 | 3 | 0 |
| receive | 257 | 202 | 57 |
| dispatch | 591 | 356 | 110 |

- **Pending** runs from issue to the start of the call that accepted the first command byte. **Fragments** continues to the call that accepted the last byte.
- **Send** and **receive** count time in just one of the two calls carrying the final byte. **Overlap** counts time in both calls once. The send interval is clipped at receive completion.
- **Between** starts when the send returns and ends when the receive call starts. It is zero when those calls overlap. It includes time until the target reads the socket and does not establish when bytes entered a kernel queue.
- **Dispatch** starts at receive completion and ends at target execution entry. This includes SPDK's receive buffering and protocol processing.

## Target polling

The [target recorder](../ci/packed_epoll.h) identifies the epoll group that registered the four controller connections. All four must use the same group. It records steps of at least 250 µs either outside polling, between a return and the next call, or inside a nonblocking `epoll_wait` call. Step boundaries include clock sampling. A pause within either interval can reflect VM scheduling. A long interval inside a zero-timeout call does not imply an intentional sleep.

| Run | Poll calls | Events | Outside steps | Outside ms | Inside steps | Inside ms |
|---|---:|---:|---:|---:|---:|---:|
| watch | 111,232,684 | 2,202,531 | 1,752 | 1,638.026 | 165 | 234.196 |
| repeat | 135,466,273 | 2,224,619 | 821 | 981.837 | 66 | 75.008 |

Calls and events span the recording, including setup. Outside and inside step totals are clipped to timed traffic and drain. The next table intersects those same steps with each GET's **between** interval. A step can overlap more than one GET. **Uncovered** includes shorter steps. Low CPU counts only intervals whose thread CPU upper bound was at most 10% of elapsed time. A larger upper bound cannot establish how much CPU the thread actually received.

| Run | Between ms | Outside ms | Inside ms | Uncovered ms | Low CPU subset ms | Covered |
|---|---:|---:|---:|---:|---:|---:|
| watch | 8,268.202 | 4,885.921 | 975.594 | 2,406.687 | 0.000 | 70.89% |
| repeat | 4,679.885 | 3,318.551 | 141.967 | 1,219.367 | 35.352 | 73.94% |

## Longer pauses

| Run | At least 5 ms | At least 47.186 ms | Between ≥5 ms | Dispatch ≥5 ms | Total ms | Between ms | In long steps ms | Overlap ≥5 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| sample | 309 | 5 | 273 | 15 | 3,199.123 | 2,817.615 | — | — |
| watch | 119 | 9 | 95 | 13 | 1,674.874 | 1,428.832 | 1,426.477 | 94 |
| repeat | 103 | 3 | 82 | 14 | 1,964.717 | 1,740.158 | 1,734.704 | 82 |

These are GETs that took at least 5 ms from issue to target entry. The [original SSD histogram bucket](remote-ssd.md#how-many-commands-were-ahead-when-each-get-was-due) starts at 47.185920 ms. Between and dispatch counts use their own 5 ms thresholds. Overlap counts reads with at least 5 ms of total intersection between long polling steps and the wait between socket calls.

In the watch run 94 out of 95 GETs with at least 5 ms between the calls overlapped long polling steps for at least 5 ms. In the repeat, all 82 did. Most of the covered time was outside the polling call. The clocks do not say whether the target was processing unrelated work or waiting to be scheduled. They also do not measure time spent in the TCP stack separately.

The [target gap check](packed-timing.md#what-happened-after-read-submission) uses a different clock. It looks for intervals of at least 5 ms with no read, write or flush start or completion across all controllers. It applies after the submission return and can include time before the send. Joint counts simultaneous gaps on a separate observer CPU.

| Run | To target | Before | After | Time after | Whole | Part or whole | Joint | ≥47.186 ms | Of those with a gap | Touched | All gaps | Gap ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sample | 309 | 1 | 309 | 99.802% | 6 | 206 | 44 | 5 | 5 | 55 | 66 | 720.472 |
| watch | 119 | 0 | 119 | 99.993% | 2 | 94 | 43 | 9 | 9 | 29 | 43 | 611.493 |
| repeat | 103 | 0 | 103 | 99.995% | 0 | 101 | 13 | 3 | 3 | 21 | 28 | 506.547 |

## Would a shorter wait meet the deadline?

| Removed | sample late | watch late | repeat late | sample ≥47.186 ms | watch ≥47.186 ms | repeat ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|
| none | 88,002 | 52,731 | 25,304 | 37,683 | 20,615 | 15,868 |
| pending | 86,715 | 51,870 | 24,930 | 36,812 | 20,245 | 15,661 |
| fragments | 88,002 | 52,731 | 25,304 | 37,683 | 20,615 | 15,868 |
| send | 87,010 | 52,007 | 25,034 | 37,236 | 20,405 | 15,765 |
| between | 72,842 | 44,042 | 20,593 | 27,646 | 17,062 | 12,564 |
| overlap | 87,990 | 52,725 | 25,298 | 37,679 | 20,613 | 15,867 |
| receive | 87,428 | 52,308 | 25,128 | 37,368 | 20,502 | 15,772 |
| dispatch | 86,170 | 51,702 | 24,761 | 36,170 | 20,033 | 15,461 |
| all | 67,865 | 40,888 | 19,221 | 24,653 | 15,865 | 11,741 |
| away | — | 47,754 | 22,030 | — | 18,304 | 12,999 |
| checking | — | 51,766 | 25,128 | — | 20,074 | 15,849 |
| both | — | 46,808 | 21,852 | — | 17,730 | 12,980 |

Each row removes one measured stage from GETs while preserving SET costs. Each connection starts its next exchange at the later of the original due time or the recomputed prior finish. All removes the entire issue-to-entry interval. Away and checking remove the portions of **between** overlapping long steps outside and inside polling. Both combines them. These are sensitivity tests holding all other measured costs fixed. The right half counts reads still taking at least 47.185920 ms end to end.

## How much did the worst queue depend on that interval?

| Run | Commands | Worst GET ms | Own ms | Between ms in queue | Remove poll overlap | Remove between | Remove issue to entry |
|---|---:|---:|---:|---:|---:|---:|---:|
| sample | 561 | 645.858 | 4.497 | 93.627 | — | 552.232 | 509.201 |
| watch | 211 | 697.612 | 5.400 | 119.073 | 583.975 | 578.539 | 561.022 |
| repeat | 57 | 620.287 | 4.805 | 31.372 | 590.980 | 588.914 | 576.114 |

For each trace, find the slowest scheduled GET and walk back along its connection to the last time it had no prior reply to wait for. The command count includes GETs and SETs in this sequence. Own is the last GET's cost after the connection was free. Between sums the waits between calls over all GETs in this queue. The last three columns recompute the same last GET's latency in ms after shortening the indicated intervals. Another GET may become the slowest in replay.

**Keep the native reactor and both durability barriers in place.** Even eliminating the entire interval from read issue to target entry in replay leaves 19,221 to 67,865 late GETs per trace, above the 8,158 allowance. The control also missed by 28,438 reads. The next question is what the target was doing between polls. Time submissions, completions and response delivery separately, alongside a physical host clock. Compare independent clients and targets with clocks local to each endpoint. The [Seastar experiment](runtime.md) replaces the database runtime on one shard. The separate SPDK target would still need to make progress.

These measurements use NVMe/TCP on one kernel. They cannot assign the [original remote SSD result](remote-ssd.md) to a particular cause or predict direct PCIe performance.

## Reproduce on a disposable VM

Use the [offline SPDK image](allocator.md#reproduce) with the CPU layout, RAM and filesystem requirements of the [earlier fixture](packed-timing.md#how-to-reproduce-the-experiment). Reserve an additional 200 MiB of RAM for endpoint records and about 620 MiB on disk per traced minute. Run one workload at a time. All namespaces are created in the container's private shared memory. Diagnostic binaries and fixed-size sealed recordings are separate from the shipping server. The polling recorder assumes one target CPU and one I/O epoll group.

```sh
set -eu
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_pages
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/packed-clock.sh
run_transport_trial() {
  docker run --rm --init --network none --shm-size=5g \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
    -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
    towerdb-allocator python3 -B /src/ci/packed_capacity_trial.py "$@"
}
run_transport_trial /out/sample.json --transport
run_transport_trial /out/watch.json --poll-group
run_transport_trial /out/control.json
run_transport_trial /out/repeat.json --poll-group
for name in sample watch repeat
do
  python3 -B ci/packed_timing.py build/packed_pages --record "$out/$name.json" --folder "$out/archive"
done
cp "$out/control.json" "$out/control.txt.gz" "$out/archive/"
python3 -B ci/packed_path_report.py build/packed_pages --folder "$out/archive"
```

To check the [archived evidence](results/packed-path) without Docker, run `python3 -B ci/packed_path_report.py build/packed_pages`. The [reporter](../ci/packed_path_report.py) verifies the client logs, controller counters, record counts, queue histories, selected socket clocks and complete long poll intervals. Every GET with at least 5 ms of its own elapsed time and every GET in the worst queue has both endpoint records. The archive contains aggregates and input hashes for the other calls. Reconstructing all individual socket joins requires the raw recordings from a fresh run.

The [stream tests](../tests/packed_stream.cpp) split commands across calls, group multiple commands, include a header digest and embed a read-shaped sequence in a write. The [analysis tests](../tests/packed_path.py) cover crossed syscall times, partial interval overlap, controller identity, truncation, command reuse and inconsistent evidence. Both 65,536-key pilot runs passed a full restart and scan.
