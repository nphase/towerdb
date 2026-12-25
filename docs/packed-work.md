# Work between storage polls

**The target spent 45 of 67 intervals lasting at least 5 ms inside Linux read submission.** These delays occurred on RAM-backed storage. There were six long write submissions and no long `fsync` calls across two instrumented minutes. The ordinary control also missed the 250 µs scheduled GET p99 goal.

This is a local follow-up to [the four-controller timing test](packed-path.md#which-controllers-had-work-in-progress). The question was what the shared SPDK target thread was doing when a read had been sent but the target had yet to receive it. A single ARM64 Linux VM ran the client, TowerDB and a separate single-threaded SPDK 25.05 NVMe/TCP target. The four namespaces were files on shared memory. The [original 47.25 ms result](remote-ssd.md#what-caused-the-47-ms-tail) used a different workload and virtual PCIe devices on another host pair.

## Client and recovery results

| Run | GET p99 ms | Reply p99 ms | 8 KiB p99 ms | SET p99 ms | Late GETs | Seconds missed | Ready ms | Verified |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| first | 352.846 | 0.881 | 237.765 | 333.971 | 46,380 | 34 | 2,731.456 | 4,194,304 |
| io | 549.454 | 0.586 | 540.017 | 534.249 | 36,579 | 32 | 2,930.048 | 4,194,304 |
| control | 301.990 | 0.525 | 329.253 | 310.378 | 32,100 | 27 | 2,826.703 | 4,194,304 |
| repeat | 59.376 | 0.585 | 81.002 | 58.393 | 31,976 | 34 | 2,831.658 | 4,194,304 |

Every p99 except Reply starts at scheduled arrival. Reply starts when the client begins sending the GET. Late counts GETs taking at least 250 µs, including any delay behind earlier replies. A minute can have at most 8,158 late GETs. Ready includes launching the recovery server and authenticating the client.

Each run used a [fresh population](packed-capacity.md#population-and-workload) of 4,194,304 persistent 256-byte keys with 128-byte, 512-byte and 8 KiB values. Sixteen persistent mutual TLS connections offered 16,000 operations/s for 60 seconds. The same 815,808 GETs and 144,192 durable SETs ran each time with the data cache off. The four storage owners used guest CPUs 2, 4, 6 and 8 and the target used CPU 1. No cleaning or expiry occurred during these minutes.

- **first** measured the outer SPDK calls and storage sockets. It used the first diagnostic target build.
- **io** added time inside Linux file submission and synchronization. The server, recovery and client binaries matched first.
- **control** ran the ordinary server, client and SPDK target. It retained the workload counters, guest observer and host echo.
- **repeat** used the same binaries and clocks as io.

All 576,768 timed SETs succeeded. Each run changed 141,860 distinct keys, read updated versions 14,001 times and finished without a backlog. After the final replies, the fixture killed both processes, then reopened the same four images using eight concurrent recovery reads per owner. It verified each latest value and its persistent expiry state (PTTL of −1). The four scans made **16,777,216 checks of the same 4,194,304 keys**. They wrote zero bytes and left the image hashes unchanged. This covers process loss after the workload drained. Power interruption and log turnover were outside these tests. The [smaller-namespace follow-up](packed-wrap.md) reused log space with the same schedule and control binaries.

With identical binaries, io reached 549.454 ms scheduled p99 and repeat reached 59.376 ms. Their respective send-to-reply p99s were 586 µs and 585 µs. The percentiles rank different requests. The end-to-end latency includes time behind earlier replies on the same connection. The host also finished processing the first trace around the start of io and ran other checks during parts of recovery. The runs provide diagnostics on a shared machine. They cannot establish the cost of adding the clocks.

## What the target was doing

| Run | Reads | Writes | Flushes | Timed commits | GET overlaps | Between ms | Covered ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| first | 2,158,879 | 554,645 | 546,600 | 142,205 | 13,333 | 8,662.982 | 6,300.450 |
| io | 2,158,880 | 555,034 | 546,988 | 142,399 | 7,875 | 8,248.163 | 6,345.949 |
| repeat | 2,158,888 | 555,750 | 547,716 | 142,763 | 8,513 | 6,015.209 | 4,008.086 |

Reads, writes and flushes count target commands including setup and preload. Timed commits count publications in the minute, each checked through both flushes. For GETs, Between starts when the send carrying the final NVMe command byte returns and ends at entry to the target read that consumes that byte. It is zero if the calls overlap. Covered sums the intersection with steps lasting at least 250 µs. GET overlaps counts distinct GETs contributing to Covered.

| Run | Step | Wall ms | GET wait ms | Spans ≥5 ms |
|---|---:|---:|---:|---:|
| first | other | 265.737 | 750.461 | 5 |
| first | submit | 1,405.306 | 4,692.298 | 26 |
| first | complete | 23.515 | 59.200 | 0 |
| first | send | 143.404 | 336.055 | 3 |
| first | readv | 80.250 | 203.974 | 2 |
| first | poll | 78.125 | 258.463 | 2 |
| io | other | 162.951 | 556.764 | 2 |
| io | submit | 21.977 | 64.559 | 0 |
| io | complete | 15.986 | 26.656 | 1 |
| io | send | 83.648 | 292.415 | 1 |
| io | readv | 94.237 | 136.553 | 3 |
| io | io_read | 1,016.494 | 4,228.300 | 25 |
| io | io_write | 183.983 | 736.297 | 4 |
| io | fsync | 1.170 | 2.933 | 0 |
| io | poll | 57.717 | 301.472 | 1 |
| repeat | other | 184.426 | 512.509 | 6 |
| repeat | submit | 23.483 | 73.942 | 0 |
| repeat | complete | 13.188 | 37.260 | 0 |
| repeat | send | 85.461 | 256.595 | 0 |
| repeat | readv | 59.800 | 117.361 | 1 |
| repeat | io_read | 750.073 | 2,379.593 | 20 |
| repeat | io_write | 112.424 | 509.115 | 2 |
| repeat | fsync | 1.346 | 2.391 | 0 |
| repeat | poll | 64.194 | 119.320 | 1 |

**Wall** sums elapsed time on the single target thread during the minute and drain. **GET wait** counts intersections with individual Between intervals. Several connections can wait through the same pause. The last column counts uninterrupted portions of a step lasting at least 5 ms. Counts exclude shorter polling steps throughout this table.

- **poll** is a zero-timeout `epoll_wait` call. Each outside step runs from one return through entry to the next poll.
- **submit** covers SPDK request execution until it returns. In io and repeat the nested Linux calls are counted separately. **io_read** and **io_write** measure `io_submit` for one vectored read or write. **fsync** covers the file synchronization call. A submission can take time before the asynchronous operation finishes.
- **complete** covers SPDK's completion callback. **send** brackets `sendmsg` and `writev` to the initiator. **readv** receives storage traffic on the target. These are socket calls on registered loopback storage connections. None measures the Redis client socket.
- **other** covers the remaining time between polls, including reactor work, SPDK processing outside the wrappers and recording overhead. Pauses from scheduling can occur anywhere. The labels identify elapsed time between clocks and cannot establish continuous CPU execution.

The [recorder](../ci/packed_work.h) keeps only transitions in long steps. A nested call restores the previous category when it returns. The [analysis](../ci/packed_work.py) charges every nanosecond to one category. It checks the total against the independent poll timeline and matches each second of GET overlaps against the original socket clocks.

## Which requests were affected?

| Run | Calls retained | Long reads | 128 B GET | 512 B GET | 8 KiB GET | Other reads | Long writes | Long flushes |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| io | 6,642 | 25 | 20 | 2 | 0 | 3 | 4 | 0 |
| repeat | 6,810 | 20 | 13 | 3 | 0 | 4 | 2 | 0 |

Calls retained counts all timed Linux read, write and flush calls recorded in long steps. The other columns count only individual calls of at least 5 ms. The checker matches each retained call to the most recent NVMe command start and verifies its type and completion boundary. It rejects a reused request. Every command covering a long call appears among the [saved command witnesses](results/packed-work). A foreground GET is identified by the exact command in its client and server trace. Other reads include overwrite checks.

Of 45 long read submissions, 38 served a foreground GET. Thirty-three were for 128-byte values, the most common size in the schedule. None was for 8 KiB, which represented less than 1% of GETs. Small records can encounter long pauses. These counts alone do not establish a size effect. The time spent submitting reads during long steps overlapped **51.3% and 39.6%** of all cumulative Between time in io and repeat.

## Did the host also pause?

| Run | Spans | ms | Low CPU | Guest | Host | Host only | Host span ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| first | 38 | 413.025 | 0 | 11 | 23 | 16 | 143.057 |
| io | 37 | 491.041 | 0 | 27 | 37 | 10 | 332.132 |
| repeat | 30 | 280.779 | 0 | 5 | 18 | 13 | 80.584 |

Each span lasts at least 5 ms in one category. Low CPU counts spans where the target thread's CPU time for the enclosing polling step was bounded above by 10% of the span duration. A larger bound does not prove the thread was running. Guest counts spans with an echo on guest CPU 3. Host counts spans with a host send, receipt or timer wakeup strictly inside the conservative time interval. Host only counts the subset without a guest echo. Host span sums the time from the first to last such host mark in each span.

| Run | Longest step | ms | CPU bound ms | Guest marks | Host marks | Host span ms |
|---|---:|---:|---:|---:|---:|---:|
| first | other | 39.499 | 39.693 | 0 | 17 | 31.454 |
| io | io_read | 85.962 | 93.097 | 11 | 52 | 80.576 |
| repeat | io_write | 22.101 | 22.298 | 0 | 8 | 14.384 |

The longest span in each run is shown with its enclosing step's guest CPU upper bound. Guest marks use the target's monotonic clock. The Mac sends a one-byte request, waits for the guest timestamp and waits about 1 ms before sending the next. Host marks use the [clock bounds](host-progress.md#how-the-test-separates-the-clocks) allowing the host clock to advance at 95–105% of the guest rate with no steps. Adjacent round trips narrow each boundary. A missed echo by itself provides no proof of a VM freeze.

| Run | Observer gap | Host active without guest echo | Of those in read submission | Host span ms |
|---|---:|---:|---:|---:|
| first | 17 | 6 | — | 28.062 |
| io | 8 | 7 | 2 | 126.830 |
| repeat | 12 | 6 | 2 | 14.315 |

Observer gap counts spans that overlap a gap on the busy observer on guest CPU 7 for at least 5 ms. The next column requires such an intersection to have no guest echo and at least one host mark inside that same intersection. The final column sums the host spans restricted to those intersections. The thread may still be doing work between timestamps.

The longest read submission in io took 85.962 ms. During it, another guest CPU marked 11 echoes and the host recorded 52 events spanning at least 80.576 ms under the rate assumption. That rules out a continuous freeze of either the VM or the Mac for the entire call. Shorter gaps in guest progress remain possible. In four read submissions across io and repeat, the two guest observers both lacked marks during a common interval of at least 5 ms in which the host made progress. The evidence cannot distinguish a stalled guest CPU from kernel work on the target thread.

## What would shorter calls change?

| Removed | first late | io late | repeat late | first ≥47.186 ms | io ≥47.186 ms | repeat ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|
| none | 46,380 | 36,579 | 31,976 | 17,752 | 19,821 | 8,899 |
| io_read | — | 32,581 | 29,721 | — | 16,006 | 8,136 |
| io_write | — | 35,821 | 31,515 | — | 19,182 | 8,504 |
| fsync | — | 36,578 | 31,974 | — | 19,817 | 8,897 |
| submit | — | 36,527 | 31,901 | — | 19,765 | 8,876 |
| submission | 41,994 | 31,752 | 29,176 | 15,481 | 15,346 | 7,738 |
| send | 46,041 | 36,279 | 31,708 | 17,643 | 19,661 | 8,754 |
| other | 45,710 | 36,035 | 31,483 | 17,304 | 19,369 | 8,636 |
| poll | 46,083 | 36,287 | 31,810 | 17,729 | 19,703 | 8,856 |
| both | 40,067 | 30,221 | 27,883 | 14,370 | 14,550 | 7,237 |

The left counts use the 250 µs budget. The right counts start at the original remote histogram bin floor of 47.185920 ms. Each row deducts only the selected overlap from the GET's wait between storage socket calls. Submission combines submit with its nested Linux calls. Both removes the entire overlap inside and outside polls. The replay recomputes the finish time of each exchange in order on each connection. It keeps SET service, GET execution after target entry and all other costs fixed. These are sensitivity calculations. Changes to the target could also change the workload it sees.

Removing the overlap with read submission reduced late GETs by 3,998 and 2,255 in io and repeat. Removing the overlap with file synchronization reduced them by one and two. Even removing every measured polling overlap left **30,221 and 27,883 late GETs**, well above 8,158. In repeat, the number at the old 47.186 ms threshold fell just below the 1% allowance after removing read submission overlap. In io it remained nearly twice that allowance.

**Keep both durability barriers and the native SPDK reactor.** Switching TowerDB to [Seastar](runtime.md) would still leave this separate target responsible for submitting storage work. The next comparison needs independent hosts and CPU scheduling evidence covering the submission calls. Direct PCIe bypasses this file-backed target entirely. These local results cannot identify what triggered the original remote tail or predict the cost of physical SSD flushes.

## Reproduction

Use the [offline SPDK image and resource layout](packed-path.md#reproduce-on-a-disposable-vm) with at least 12 guest CPUs and an additional 24 MiB of shared recording space. Run one workload at a time from the host with a fresh output directory. A traced minute requires about 630 MiB of disk for raw clocks. Use a private directory for test output.

```sh
set -eu
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_pages
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/packed-clock.sh
python3 -B ci/packed_probe.py first --folder "$out"
python3 -B ci/packed_probe.py io --folder "$out" --aio
python3 -B ci/packed_probe.py control --folder "$out" --control
python3 -B ci/packed_probe.py repeat --folder "$out" --aio
for name in first io repeat
do
  python3 -B ci/packed_timing.py build/packed_pages --record "$out/$name.json" --folder "$out/archive"
done
cp "$out/control.json" "$out/control.txt.gz" "$out/archive/"
python3 -B ci/packed_work_report.py build/packed_pages --folder "$out/archive"
```

The current build supports both clock modes. The archived first run predates the inner call wrappers. The [launcher](../ci/packed_probe.py) uses Docker standard input and output for the host echo with external networking disabled. All four 65,536-key pilots completed a full restart and scan. They included a second run with just the outer clocks on the final build and a compatibility check with the original poll recorder.

To check the [published results](results/packed-work) without Docker, run `python3 -B ci/packed_work_report.py build/packed_pages`. The [tests](../tests/target_work.py) check overlap, nesting, command identity, clock bounds, ordered replay and the tables above. The archive includes activity transitions, the overlapping GET intervals, selected host evidence, client logs, command witnesses and hashes. Rebuilding the complete endpoint joins and every replay needs the raw recordings.
