# How much free space helps during sustained cleanup?

**Adding 128 MiB across four logs reduced controller writes after the initial load by 35.8% and 35.4%.** Each owner retired at least four full log lengths. Every recovered value matched its latest acknowledged version. Scheduled GET p99 rose from 373 to 478 ms in one pair and from 392 to 415 ms in the other. The main benefit of the extra space was less copying. Keep the runtime and scheduling defaults while testing the delays on separate hosts.

## Workload and measurement

All four full runs started with the same [4,194,304 records](packed-capacity.md#population-and-workload). Keys are 256 bytes long. Every 128 values include 112 of 128 bytes, 15 of 512 bytes and one of 8 KiB. The client scheduled 16,000 requests/s with an 85% chance of a GET. Each full run lasted 150 seconds. All keys were persistent and every SET changed the value. Two client workers polled 16 mutually authenticated TLS connections with one request outstanding per connection. We ran the narrower layout first in the first pair and second in the next.

The native server ran four owners with the word index and no value cache. The shared ARM64 Linux VM also ran the client and a single-threaded RAM-backed SPDK NVMe/TCP target with four private controllers. Both layouts enabled packed appends, [individual record packing](record-packing.md), scaled reclamation, combined writes and cleaner reads, asynchronous probes and cleanup, and groups of up to eight SETs. The cleaning trigger was 95%. No policy changed between runs. Neither new clock is present in the regular server or client.

The narrow layout assigns 171,008 pages to each owner and the wide layout 179,200. Each page is 4 KiB. The 8,192 additional pages per owner cost 128 MiB across the four logs. Each log reserves 512 rotating slots and two guards. The busiest preload occupies 152,443 data pages. Start slack is the smallest number of additional data pages needed to reach the cleaning trigger on any owner. Each five-second pilot loaded 65,536 keys, using 4,608 and 5,120 pages per owner respectively.

## Reading the results

Each owner appends into a ring. Once the log reaches the trigger, cleanup must retire old extents, copying any surviving records before reusing the space. Net pages freed equal data pages retired minus data pages copied. The minimum spans column divides each owner's retired data pages by that owner's entire data region and takes the smallest result. Retiring several spans means the log recycled space several times. It does not mean that every key was updated.

Update bytes include foreground data, cleaner copies and both types of commit descriptors through the idle check. They exclude the initial load. Each full preload wrote 608,499 data pages, 131,089 batch descriptors and 12 initial pages, or 3,029,401,600 bytes. The denominator includes only new value bytes. Controller writes are distinct from physical NAND writes.

| Run | Start slack | Min spans | Copies | Freed | Copies/freed | Update bytes | Bytes/value byte |
|---|---:|---:|---:|---:|---:|---:|---:|
| narrow-pilot | 1,489 | 1.27 | 16,576 | 6,074 | 2.73 | 187,740,160 | 67.90× |
| wide-pilot | 1,975 | 0.74 | 9,742 | 4,146 | 2.35 | 151,642,112 | 54.84× |
| narrow | 9,522 | 7.12 | 4,622,833 | 317,073 | 14.58 | 26,372,747,264 | 307.62× |
| wide | 17,304 | 4.16 | 2,743,023 | 286,677 | 9.57 | 16,934,105,088 | 197.52× |
| wide-repeat | 17,304 | 4.10 | 2,716,093 | 284,521 | 9.55 | 16,779,431,936 | 195.72× |
| narrow-repeat | 9,522 | 7.01 | 4,543,544 | 315,450 | 14.40 | 25,960,173,568 | 302.81× |

The wider logs went from 9,522 to 17,304 pages of initial slack. They reduced copies per net page freed by 34.4% and 33.7%. Each 150-second run changed 345,377 distinct keys, served 85,735 reads of newer versions and wrote 85,731,456 bytes of values. Even with the extra space the controller received roughly 196–198 bytes per updated value byte. This is a short test of repeated log reuse, with no claim about long-term SSD endurance.

## Socket polling and latency

The [test build](../tests/poll_gaps.hpp) reads the Linux monotonic clock when the socket poll loop returns and again before the next poll loop. This interval includes service on ready sockets, routing and storage progress. It excludes intentional waiting and repeated polling inside the loop. Elapsed time can include pauses while a worker was off CPU. The server records each interval lasting at least 250 µs, plus periodic observations after 100 ms without a recorded interval. A periodic observation can arrive later if an owner is busy or asleep. Each owner has room for 131,072 observations in a sealed, anonymous file.

We clip the intervals to the scheduled traffic window before applying the threshold. The client supplies the start time on the same clock. “With retirement” counts gaps in which the owner's committed retired-page count increased. It says nothing about how much of that time was spent cleaning. The sum counts simultaneous gaps on different owners separately. The union counts each instant only once.

| Run | Gaps ≥250 µs | With retirement | Gaps ≥5 ms | Longest ms | Owner sum ms | Union ms |
|---|---:|---:|---:|---:|---:|---:|
| narrow-pilot | 0 | 0 | 0 | 0.000 | 0.000 | 0.000 |
| wide-pilot | 1 | 0 | 0 | 0.662 | 0.662 | 0.662 |
| narrow | 2,915 | 63 | 59 | 44.007 | 2651.869 | 1635.081 |
| wide | 2,061 | 49 | 32 | 237.149 | 2652.699 | 1409.512 |
| wide-repeat | 2,899 | 58 | 66 | 63.209 | 2760.004 | 1707.177 |
| narrow-repeat | 3,177 | 56 | 89 | 122.183 | 3353.209 | 1924.873 |

Only 226 of the 11,052 full-run gaps included a retirement. The wider logs had fewer gaps over 250 µs in both comparisons. The longest gap, 237.149 ms, occurred in the first wide run. It overlapped pauses of more than 220 ms on two other owners and both client workers. A storage operation may be in flight across many turns without an intervening retirement.

The GET deadline starts at scheduled arrival. Each full run allowed at most 20,395 of its 2,039,589 GETs to take 250 µs or more. The adjusted count removes waiting for the previous reply on that connection. Reply p99 runs from first send attempt through verification. The percentiles rank requests independently.

| Run | Late GETs | Late without prior wait | Missed seconds | GET p99 ms | Reply p99 ms | GET p99.9 ms | SET p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| narrow-pilot | 164 | 158 | 0 | 0.122 | 0.120 | 0.419 | 0.395 |
| wide-pilot | 17 | 17 | 0 | 0.059 | 0.058 | 0.183 | 0.163 |
| narrow | 104,024 | 66,953 | 80 | 373.293 | 0.598 | 551.551 | 368.574 |
| wide | 95,779 | 56,230 | 74 | 478.151 | 0.544 | 763.363 | 475.005 |
| wide-repeat | 127,164 | 74,720 | 67 | 414.712 | 0.823 | 689.963 | 419.955 |
| narrow-repeat | 114,705 | 71,158 | 85 | 392.167 | 0.614 | 685.769 | 391.643 |

Fewer individual seconds missed the deadline with more space. The total late count fell in the first pair and rose in the second. All four full runs still missed the deadline after removing the wait for the previous reply. The two short pilots passed and would have given a misleading impression of sustained performance.

The table groups requests by scheduled second. Each cutoff uses the latest observation at or before that time for each owner. Minimum spans is a conservative measure of cumulative turnover at that point. We assign clipped gaps by their end time and take the highest backlog observed at a second boundary. Backlog counts scheduled commands still awaiting replies.

| Run | Seconds | Min spans by end | Gaps ending | Late | GETs | Peak end backlog |
|---|---:|---:|---:|---:|---:|---:|
| narrow | 1–15 | 0.00 | 142 | 5,689 | 203,919 | 2 |
| narrow | 16–90 | 4.03 | 1,358 | 56,618 | 1,019,833 | 6,489 |
| narrow | 91–150 | 7.11 | 1,415 | 41,717 | 815,837 | 5,775 |
| wide | 1–15 | 0.00 | 14 | 451 | 203,919 | 1 |
| wide | 16–90 | 2.19 | 950 | 47,220 | 1,019,833 | 9,156 |
| wide | 91–150 | 4.16 | 1,097 | 48,108 | 815,837 | 12,171 |
| wide-repeat | 1–15 | 0.00 | 52 | 1,516 | 203,919 | 1 |
| wide-repeat | 16–90 | 2.14 | 1,574 | 72,402 | 1,019,833 | 6,153 |
| wide-repeat | 91–150 | 4.10 | 1,273 | 53,246 | 815,837 | 10,667 |
| narrow-repeat | 1–15 | 0.00 | 7 | 513 | 203,919 | 1 |
| narrow-repeat | 16–90 | 3.98 | 2,013 | 72,259 | 1,019,833 | 7,221 |
| narrow-repeat | 91–150 | 7.00 | 1,157 | 41,933 | 815,837 | 9,483 |

By 90 seconds every owner had already retired more than twice its log capacity. In the final minute, peak outstanding commands at a second boundary ranged from 5,775 to 12,171. Those backlogs were much larger than the one or two commands observed at the boundaries of the first 15 seconds.

## How much of a slow reply overlapped a gap?

The [serial replay](reply-floor.md) keeps only time from first send attempt through verified reply for replies taking at least 5 ms entirely within the schedule. All other work takes zero time. The next replay also gives zero cost to a reply if it overlaps a recorded gap of 250 µs or more on **any** server owner for any positive duration. The final replay also removes replies overlapping a sampling gap of at least 5 ms on **either** client worker.

The first three count columns show how many reply intervals each replay retained. The remaining columns count delayed GETs after propagating that cost through each connection. The 47 ms comparison uses 47,185,920 ns, the lower edge of the [original remote p99 bin](remote-ssd.md#which-gets-waited-the-entire-47-ms-before-send). A subset exceeding the deadline allowance demonstrates that these durations were sufficient in the fixed schedule. A smaller count cannot show that removing gaps would fix the system. The filter can also discard replies delayed entirely by unrelated work.

| Run | Slow replies | No owner gap | Neither gap | Late from all | Late without owner gaps | Late with neither | ≥47 ms with neither |
|---|---:|---:|---:|---:|---:|---:|---:|
| narrow | 1,970 | 269 | 264 | 21,398 | 1,450 | 1,428 | 0 |
| wide | 1,578 | 230 | 230 | 22,673 | 1,201 | 1,201 | 0 |
| wide-repeat | 2,694 | 376 | 367 | 28,044 | 2,172 | 2,122 | 0 |
| narrow-repeat | 1,893 | 260 | 244 | 27,414 | 1,576 | 1,329 | 0 |

In a second calculation we retain the portions of each slow reply outside recorded gaps. We subtract the union of overlapping owner intervals from the reply, then account separately for any additional time covered by client gaps. Overlap is counted separately for concurrent replies. The table reports sums of reply durations, which can exceed elapsed wall time. A reply originally lasting at least 5 ms stays in the calculation even when the remaining duration is shorter than 5 ms.

| Run | Slow reply s | Owner overlap s | Additional client s | Late after owner cut | Late after both cuts | ≥47 ms after both cuts |
|---|---:|---:|---:|---:|---:|---:|
| narrow | 25.084 | 14.287 | 1.372 | 9,174 | 8,012 | 274 |
| wide | 26.645 | 15.417 | 0.540 | 9,555 | 9,094 | 3,321 |
| wide-repeat | 33.166 | 15.369 | 0.828 | 15,059 | 14,354 | 3,079 |
| narrow-repeat | 32.219 | 19.825 | 0.824 | 10,561 | 9,849 | 3,345 |

Across all four runs, **55.4% of slow reply time overlapped a server gap**. Keeping only slow replies in the serial replay was sufficient to miss the 250 µs target in all four runs. Removing just the time coincident with server gaps left 9,174–15,059 late GETs in those replays. The other requests still took zero time. This result calls for separating shared CPU pauses from storage and network work before changing the server scheduler.

## Pauses shared across the VM

We reused the [previously chosen wall-clock window](versioned-pulse.md#test-and-prediction) from 9.5 through 10.5 seconds in each minute. The client recorded its starting phase once. Only complete prediction windows count. A shared gap requires at least 5 ms of continuous simultaneous gaps on both client workers, the independent clock observer and at least one server owner. The server side uses the union of gaps that individually reach 5 ms. Each qualifying common interval is split at prediction boundaries.

A hit means a window contained some shared gap time. To test the remaining workload, we excluded all full arrival seconds touching any prediction window, even if only a fraction overlapped. The original p99 always includes all scheduled arrivals. Delays from a pause can carry across arrival seconds.

| Run | Bands | Hits | Shared ms inside | Shared ms outside | Other seconds | Other GETs | Other late | Other late without prior wait |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| narrow | 2 | 2 | 74.506 | 79.137 | 146 | 1,985,270 | 88,271 | 56,879 |
| wide | 2 | 2 | 216.736 | 169.809 | 146 | 1,985,338 | 64,228 | 42,283 |
| wide-repeat | 2 | 2 | 68.168 | 36.558 | 146 | 1,985,351 | 101,630 | 62,221 |
| narrow-repeat | 3 | 3 | 132.419 | 64.647 | 144 | 1,958,008 | 72,636 | 53,424 |

All **nine** prediction windows contained a shared gap. Shared gaps occupied 492 ms of the nine seconds inside the windows and 350 ms of the 591 seconds outside. Even excluding every arrival second that touched the windows left **326,765 late GETs out of 7,913,967**. After subtracting the previous reply wait, 214,807 still missed. The predicted intervals alone cannot account for the delay. This shared VM cannot explain the trigger on the original remote SSD.

The [follow-up with thread CPU measurements](gap-cpu.md) found high guest CPU readings in 274 of 276 service gaps lasting at least 5 ms. In 112 of those 274 gaps both client workers and the observer also stopped reporting progress for most of the gap. Repeat the comparison with independent client and server machines, host scheduling data and direct PCIe storage. Keep all scheduled arrivals in the latency result. There is no runtime comparison in these trials. The [native and Seastar recovery check](record-packing.md#native-and-seastar-recovery) covers the on-disk layout separately.

## Recovery

The workload ended only after all replies. The fixture took two identical idle samples at least 250 ms apart before killing the server and storage target. Later pages are the extra writes between the first post-client sample and idle. They are included in update bytes. The ordinary server then opened the same files with both packed appends and individual record packing disabled. Whole-group packing stayed enabled. The [verifier](../tools/stream_check.py) reconstructed acknowledged versions independently and checked every GET and PTTL. The fixture also checked record counts, per-owner log positions, image hashes and controller writes.

Ready time includes authentication after the storage target restarted. Background development and tests shared the computer during parts of verification. Scan times should be used only to reproduce these checks. Physical SSD power loss, long-term write admission, NAND wear and independent-host performance require other tests.

| Run | GETs | SETs | Later pages | Replay pages | Ready s | Verify s | Verified |
|---|---:|---:|---:|---:|---:|---:|---:|
| narrow-pilot | 68,040 | 11,960 | 0 | 15,534 | 0.235 | 3.86 | 65,536 |
| wide-pilot | 68,040 | 11,960 | 0 | 17,476 | 0.220 | 3.68 | 65,536 |
| narrow | 2,039,589 | 360,411 | 0 | 647,856 | 1.626 | 252.72 | 4,194,304 |
| wide | 2,039,589 | 360,411 | 0 | 678,983 | 2.051 | 243.33 | 4,194,304 |
| wide-repeat | 2,039,589 | 360,411 | 0 | 678,982 | 1.843 | 246.26 | 4,194,304 |
| narrow-repeat | 2,039,589 | 360,411 | 0 | 647,856 | 1.718 | 242.78 | 4,194,304 |

All 1,441,644 timed SETs in the full runs succeeded. The four checks of the same 4,194,304-key population passed **16,777,216 value and expiry checks**. The pilots passed another 131,072. No controller writes occurred on reopen or during verification. All namespace hashes were unchanged.

## Applying the observed fill to 100 billion keys

The [100 billion key routing scan](append-packing.md#sizing-100-billion-mixed-records) found 227,048,714 packed data pages on the fullest of 64 owners. To preserve each smaller run's maximum starting fill, multiply that page count by the ratio of data span to peak preload in the smaller run and round up. Add 512 rotating descriptor slots and two guards per owner. Both layouts leave room for the largest pending load batch and keep the initial data below the 95% trigger.

| Layout | Peak fill | Data span per owner | Min slack pages | Tag bits | Total TB |
|---|---:|---:|---:|---:|---:|
| narrow | 89.413% | 253,933,887 | 14,188,474 | 13 | 66.567 |
| wide | 85.313% | 266,135,058 | 25,779,587 | 13 | 69.766 |

Matching the lower initial fill would cost an additional **3.20 decimal TB** at that scale. Both layouts preserve 13 fingerprint bits in the word index. This calculation uses the exact routed population and value mix. It does not predict write amplification, reserve for growth or prove live capacity. The [75% initial sizing estimate](append-packing.md#sizing-100-billion-mixed-records) is larger. The [largest verified mixed population](sparse-scan.md) reached 9,437,184 keys.

## Verify the archive

The [test](../tests/spare_space.py) rebuilds all nine tables from the [archived streams](results/spare-space), matches the preload against an independent routing tool and checks for corrupt recovery or timing data. The [clock tests](../tests/spare_timing.py) cover boundary clipping and compare interval arithmetic with a direct count. To check the archive locally without SPDK, run

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_pages packed_footprint
ctest --test-dir build -R '^(spare_timing|spare_space|reply_floor)$' --output-on-failure
```

## Reproduce

Use the [offline Linux image](allocator.md#reproduce) with at least 12 guest CPUs. All target images live on a temporary RAM filesystem. The [launcher](../ci/packed_capacity_trial.py) requires an isolated container with only loopback up. Use a fresh output directory. Each run makes a new set of files and certificates.

```sh
set -eu
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_pages packed_footprint
out=$(mktemp -d)
docker run --rm --network none --memory=4500m --memory-swap=4500m \
    -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator bash -ec '
      cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
      cmake --build /out/build -j3 --target towerd towerd_gaps latency_gaps socket_trace_tests
      ctest --test-dir /out/build -R "^socket_trace$" --output-on-failure
    '
run_spare_trial() {
    name=$1
    shift
    docker run --rm --init --network none --shm-size=4g --memory=5400m --memory-swap=5400m \
        -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
        -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
        towerdb-allocator python3 -B /src/ci/packed_capacity_trial.py \
            "/out/$name.json" --spare "${name%%-*}" "$@"
}
run_spare_trial narrow-pilot --pilot
run_spare_trial wide-pilot --pilot
python3 -B ci/spare_report.py build/packed_pages --folder "$out" --pilots-only
for name in narrow wide wide-repeat narrow-repeat
do
    run_spare_trial "$name"
done
python3 -B ci/spare_report.py build/packed_pages --folder "$out"
```

The [report](../ci/spare_report.py) requires the same three executables across all trials, equal histories within each population, stable cleaning counters before shutdown, no refusals, no writes on recovery and at least two complete log lengths retired on every owner in every full run. An overflow or incomplete recording invalidates a run.
