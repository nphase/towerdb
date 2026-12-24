# Sending writes with the NVMe/TCP command

**A 16 KiB limit shortened the time to target execution in both timed pairs.** Mean time through the data write callback fell 22–26%. All eight one-minute runs missed the scheduled GET p99 goal of 250 µs. Keep the larger limit as a test setting until separate hosts reproduce the client benefit.

## Why try a larger capsule?

[Timing the write path](commit-timing.md) showed that the largest part of the measured time during queueing behind other writes fell between submission and entry to target execution. One possible contributor is a second transfer for write data. With a 4 KiB limit a three-page data write needs a separate transfer. A 16 KiB limit lets the initiator put those 12 KiB in the initial command. The target reserves a larger buffer per request. We tested the tradeoff with the same server and client.

The [fixture](../ci/capsule_trial.py) runs on one Linux guest using RAM-backed namespaces, four native owners, mutual TLS and 16 scheduled client connections. The hot set accounts for 90% of requests to 8,192 keys. Every key has 256 bytes and every value has 8 KiB. We kept the [85/15 versioned stream](versioned-stream.md), 16,000 commands/s, 16 MiB cache, read progress during maintenance, reclaim settings, group limit and two flushes per publication. Each run used fresh storage, drained the client, waited for cleanup, killed the server and reopened with the normal target and a cold server. Each final version was checked by grouped reads and independent replay.

## Client latency

| Run | KiB | Timed | GET p99 µs | SET p99 µs | Late GETs | Still late | Missed seconds | Peak backlog |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| pilot/1 | 16 | yes | 627.7 | 853.0 | 915 | 403 | 1 | 0 |
| pilot/2 | 4 | yes | 125.1 | 362.5 | 265 | 247 | 0 | 0 |
| full/1 | 4 | no | 161742.8 | 150208.5 | 18,624 | 8,338 | 6 | 1,938 |
| full/2 | 16 | no | 294125.6 | 297271.3 | 37,837 | 14,891 | 18 | 5,693 |
| full/3 | 16 | yes | 2007.0 | 3502.1 | 14,156 | 7,978 | 9 | 40 |
| full/4 | 4 | yes | 24084.5 | 24444.9 | 18,741 | 10,507 | 10 | 2,357 |
| full/5 | 4 | yes | 321388.5 | 331874.3 | 28,329 | 12,556 | 16 | 7,203 |
| full/6 | 16 | yes | 36044.8 | 38666.2 | 21,367 | 10,564 | 15 | 110 |
| full/7 | 16 | no | 271.4 | 704.5 | 8,647 | 5,669 | 4 | 39 |
| full/8 | 4 | no | 3003121.7 | 3007316.0 | 282,868 | 93,261 | 52 | 46,568 |

The two five-second pilots checked both settings. Each subsequent run lasted one minute. The ordinary binaries ran first at 4 then 16 KiB. The timed binaries ran in reverse order. The second half reversed all four runs. Timed runs add the [write clock](commit-timing.md#where-the-storage-time-went) and target checks. Every run includes both polling workers and an independent observer. GET and SET percentiles include prior reply wait and drain. Still late counts reads reaching 250 µs after subtracting only the wait for the prior reply. Peak backlog is measured at one-second boundaries.

The larger limit reduced GET p99 in three of four pairs. The two ordinary pairs disagreed. In the first pair p99 rose from 161.7 to 294.1 ms with the larger limit. In the second pair the 16 KiB run reached 271.4 µs while the 4 KiB run reached 3.003 s. The best full minute had 8,647 late GETs against an allowance of 8,158. All 1,153,536 SETs in the eight minutes succeeded.

## What changed at submission?

| Run | KiB | Data writes | 12 KiB | Inline | To target p50 µs | p99 µs | Mean µs | ≥250 µs | Callback mean µs | Callback ≥250 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| pilot/1 | 16 | 29,414 | 21,020 | 21,020 | 9.58 | 44.58 | 14.32 | 7 | 22.33 | 22 |
| pilot/2 | 4 | 29,413 | 21,024 | 0 | 18.71 | 57.33 | 21.40 | 18 | 29.12 | 24 |
| full/3 | 16 | 292,585 | 157,055 | 157,055 | 15.96 | 85.29 | 21.33 | 693 | 29.89 | 1,111 |
| full/4 | 4 | 292,548 | 157,223 | 0 | 22.08 | 126.83 | 29.06 | 1,248 | 38.17 | 1,733 |
| full/5 | 4 | 292,369 | 157,292 | 0 | 22.96 | 154.88 | 32.91 | 1,584 | 43.19 | 2,190 |
| full/6 | 16 | 292,543 | 157,127 | 157,127 | 16.62 | 108.17 | 22.72 | 844 | 31.91 | 1,309 |

The [target](../ci/write_target.c) checks the data pointer type, subtype and byte count against the observed NVMe write and the configured limit. The test also reads back the target's transport settings. The I/O unit and maximum I/O stayed at 128 KiB and queue depth at 128. Data counts include preload and cleaning and exclude descriptors and flushes. The 12 KiB and inline columns can overlap. Larger groups can still send data separately.

To target spans command issue through target execution entry. The first four time and threshold columns describe that interval. Ranks are computed over individual data commands across the four owners. Callback includes target execution and return through the initiator's completion callback. No client timestamps enter these intervals.

At 16 KiB all 314,182 three-page data writes in the timed minutes went inline. At 4 KiB none of the 314,515 did. In the first pair the median submission interval dropped from 22.08 to 15.96 µs. In the reverse pair it dropped from 22.96 to 16.62 µs. The 99th percentile dropped by 41.54 µs and 46.71 µs respectively. Transfer sizing affects this portion of the path on loopback. It leaves the two flushes in place.

## Deadlines and pauses

| Timed | KiB | GETs | SETs | Late | Prior wait | Still late | Reply ≥250 µs | Slow SETs | Flushes | Cold checks |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| no | 4 | 1,631,616 | 288,384 | 301,492 | 199,893 | 101,599 | 88,100 | 7,419 | 1,131,752 | 16,384 |
| no | 16 | 1,631,616 | 288,384 | 46,484 | 25,924 | 20,560 | 17,490 | 926 | 1,167,560 | 16,384 |
| yes | 4 | 1,631,616 | 288,384 | 47,070 | 24,007 | 23,063 | 19,897 | 818 | 1,166,834 | 16,384 |
| yes | 16 | 1,631,616 | 288,384 | 35,523 | 16,981 | 18,542 | 15,846 | 519 | 1,169,314 | 16,384 |

Each row sums the two one-minute runs with the same binaries and limit. Prior wait counts GETs that fall below the threshold when the previous reply wait is subtracted. Reply counts GETs whose first send attempt through verified reply took at least 250 µs, including those with a late dispatch. Slow SETs took at least 5 ms after both the scheduled arrival and previous reply. Flush counts include cleanup and preload, so group size and cleanup frequency can change the total.

| Run | KiB | Start within minute, s | Joint gaps ms | Worst second | Late that second | Late after slow exchanges |
|---|---:|---:|---:|---:|---:|---:|
| full/1 | 4 | 20.266 | 105.385 | 51 | 10,654 | 14,787 |
| full/2 | 16 | 28.583 | 175.073 | 43 | 13,330 | 28,095 |
| full/3 | 16 | 36.794 | 108.730 | 34 | 7,368 | 7,577 |
| full/4 | 4 | 45.293 | 84.952 | 26 | 5,852 | 11,191 |
| full/5 | 4 | 53.733 | 54.359 | 17 | 10,804 | 20,047 |
| full/6 | 16 | 1.996 | 139.634 | 9 | 10,335 | 12,137 |
| full/7 | 16 | 10.603 | 55.498 | 60 | 4,578 | 3,235 |
| full/8 | 4 | 18.749 | 1096.936 | 55 | 13,680 | 204,842 |

Joint gaps are [overlapping pauses](versioned-pulse.md#how-to-read-the-clocks) on both client workers and the separate observer. Worst second has the most late GETs. The last column counts late GETs in a continuous queue behind any slow GET or SET across that run. Each such GET is assigned to one preceding slow command. All arrivals remain in the reported percentiles.

The final minute had 1,096.9 ms of simultaneous gaps, more than six times the next largest total. A single run accounts for 282,868 of 301,492 late reads across the ordinary 4 KiB pair. The comparison does not isolate the effect of transfer size on client latency. The [original virtual SSD trial](remote-ssd.md#what-caused-the-47-ms-tail) used PCIe and did not use this NVMe/TCP transfer.

## How could GET p99 reach three seconds?

| Run | Exchange upper bound ms | Prior wait floor ms | Earlier exchanges at least |
|---|---:|---:|---:|
| full/1 | 68.526 | 92.955 | 2 |
| full/2 | 77.837 | 215.764 | 3 |
| full/3 | 131.293 | 0.000 | 0 |
| full/4 | 137.599 | 0.000 | 0 |
| full/5 | 75.233 | 245.631 | 4 |
| full/6 | 48.626 | 0.000 | 0 |
| full/7 | 61.607 | 0.000 | 0 |
| full/8 | 516.842 | 2482.086 | 5 |

Every exchange of at least 5 ms after its socket was free and the command was due appears in the observer log. The upper bound is the longest such exchange or just under 5 ms when none qualified. Subtract that bound from the lower edge of the scheduled p99 histogram bucket and clamp at zero. This gives a minimum wait behind earlier replies for every GET at or above that rank. Divide the wait by the same bound and round up to get the minimum number of earlier exchanges. With one request at a time on a continuously busy socket, no individual exchange can contribute more.

The final minute had 815,808 GETs. At least **8,159 waited 2.482 seconds or more behind at least five earlier exchanges**. The upper bound on any one exchange was 516.842 ms. A zero lower bound in another run leaves its queue contribution unknown.

| Run | Second | Completed | End backlog | Late GETs | GET p99 ms | Reply p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| full/8 | 51 | 15,999 | 1 | 2,135 | 7.356 | 1.563 |
| full/8 | 52 | 4,210 | 11,791 | 11,571 | 2805.989 | 25.723 |
| full/8 | 53 | 3,326 | 24,465 | 13,592 | 3087.008 | 7.750 |
| full/8 | 54 | 4,837 | 35,628 | 13,579 | 3250.586 | 5.407 |
| full/8 | 55 | 7,092 | 44,536 | 13,680 | 3082.813 | 3.039 |
| full/8 | 56 | 13,968 | 46,568 | 13,635 | 2772.435 | 0.882 |
| full/8 | 57 | 16,238 | 46,330 | 13,592 | 2197.815 | 0.598 |
| full/8 | 58 | 28,588 | 33,742 | 13,600 | 1652.556 | 0.964 |
| full/8 | 59 | 43,491 | 6,251 | 12,908 | 1019.216 | 1.380 |
| full/8 | 60 | 22,251 | 0 | 5,623 | 355.467 | 2.478 |

These rows surround the largest one-second backlog sample. Completed counts all commands finished during that elapsed second, computed as 16,000 arrivals plus the previous backlog minus the new backlog. Latency and late counts instead follow GETs scheduled in that second, even if they finished later.

The backlog grew from one to 46,568 commands in five seconds. In second 56 the reply p99 was already below 1 ms while scheduled GET p99 was still 2.77 seconds. The queue cleared by the last boundary. Looking only at final drain would miss the delay. The ordinary run cannot locate its first server stall. Repeat with separate physical hosts and per-host progress clocks before attributing these gaps to the transport, scheduler or storage.

## Local regression checks

The first parallel macOS suite passed 218 of 219 tests. The existing `request_trace` test timed out after 12 seconds in the expiry workload. An isolated repeat passed once and then timed out after 15 seconds in the basic loopback workload. A fresh sequence of three isolated repetitions passed with the same binaries and deadlines. The underlying stall remains unexplained. These tests run separately from the Linux measurements above.

## Reproduce

From the repository root, follow the [timing build](commit-timing.md#reproduce) through the definition of `run_stream_trial`. Use the updated target wrapper and a fresh private output directory. Allow 500 MiB for the raw files in addition to the build. The network-disabled fixture needs no physical device.

```sh
run_stream_trial /src/ci/capsule_trial.py /out/input/pilot --pilot
run_stream_trial /src/ci/capsule_trial.py /out/input/full
python3 -B ci/capsule_report.py --pack "$out/input" "$out/results"
```

To verify the [compact archive](results/capsule-timing), use these commands.

```sh
python3 -B ci/capsule_report.py
python3 -B tests/capsule_timing.py
```

The [report](../ci/capsule_report.py) checks that the final ledger, operation counts and history match at each duration. It verifies binary hashes within each instrumentation mode. The packer reads every recorded command and computes the exact nearest ranks from the full data write timings. The compact regression checks totals, rank bounds, inline counts, selected slow SETs and each table. Recomputing quantiles from individual commands requires the raw files.
