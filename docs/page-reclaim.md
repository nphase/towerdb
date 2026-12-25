# Cleaning more records within a fixed page budget

**Controller writes fell by 50.9% and 50.6% compared with the four-extent control. Keep `--reclaim-by-page` optional.** Scheduled GET p99 fell from 267.649 to 128.057 ms in the first comparison and rose from 109.969 to 179.831 ms in the reversed comparison. The new option reduced late GET counts in both orders. All six runs missed the 250 µs deadline target.

The cleaner already reads enough pages for four maximum-sized extents. Many small records fit in that same buffer. By committing more of them at once the engine copied fewer live pages and issued fewer flushes. High write amplification remains a problem even after the change.

## How it works

An extent is one to three consecutive 4 KiB pages. The ordinary cleaner fetches up to twelve source pages because the first four extents could all be three pages long. With mostly small values the four extents often occupy just four or five pages. The remaining pages can be useful in two ways.

* **Reuse reads.** Keep the unused pages until another turn. The stored head and retirement counter must still match. A wrap can return to the same address with different data.
* **Share the commit.** With `--reclaim-by-page`, take as many complete FIFO extents as fit within the twelve pages and the existing space and record limits. Packing has more opportunities to fill a partial page. One descriptor and its durability barriers cover the entire batch.

The [engine](../src/engine.cpp) checks before each extent that a live relocation still fits, charging a partially filled output page as a full page. A record header starts on the first page of its extent. Only the final record can spill into the next two pages. With fewer than three source pages left, the engine reads lengths first. If the extent would run past the available bytes it leaves the entire extent, including any expired keys, to a later turn. The normal walk verifies lengths, checksums, physical bounds and padding before retirement.

Each record consumes at least 20 bytes. At most 205 records can start in one page, including a final spill. After visiting more than 615 records the cleaner takes no further extents in that turn. This keeps the original worst case of 820 records, counting obsolete and expired entries too. It bounds record count. CPU time can still vary with packing, key lengths and index probes.

The [publication code](../src/io.hpp) checks the **total** page count before issuing any part of a batch. One contiguous run fits the existing 48 KiB DMA buffer. A wrap can split it into two commands. The old prefix stays pinned through durable publication. The data flush and final descriptor flush remain in place in this experiment. No on-disk format change is required.

Use the option on a durable SPDK reactor with `--ring --async-writes --async-reclaim --coalesce-reclaim`. It defaults off and excludes [`--wide-reclaim`](wide-reclaim.md), which can instead read as many as 21 pages for seven extents. Explicit checkpoints and turns that also commit a foreground SET keep the four-extent limit. [INFO](server.md) exposes the setting and counts completed extended commits and extra source extents. A commit that processes ten source extents adds one to `ring_page_extended_commits` and six to `ring_page_extra_extents`, even if packing writes fewer extents.

The [follow-up experiment](window-pack.md) keeps the same twelve-page input and compares ordered packing with rearranging survivors inside one publication.

## Matched runs

The [trial](../ci/sparse_epoch_trial.py) uses one ARM64 Linux VM with four native owners, one SPDK NVMe/TCP target with four RAM-backed namespaces of 45,056 pages each and two client workers. Each run starts from empty images, loads 1,048,576 distinct 256-byte keys and issues the same 960,000 operations over three continuous 20-second intervals. Each aligned set of 128 IDs has 112 values of 128 bytes, 15 of 512 bytes and one of 8 KiB. Sixteen mutually authenticated TLS connections carry serial commands at a combined 16,000/s. The 85/15 mix yields 815,870 GETs and 144,130 durable SETs per complete run.

The word index, zero value cache, 90% cleanup trigger, packed appends, record packing during cleanup, groups of up to eight SETs, separate foreground and cleanup commits, combined cleanup reads and writes and NVMe counters stay fixed. All runs used the same server and client executables. The second half reverses the order. No delay was injected.

| Mode | Retain unread suffix | Maximum source extents | Maximum source pages |
|---|---|---:|---:|
| four | No | 4 | 12 |
| reuse | Yes | 4 | 12 |
| pages | Yes | 12 | 12 |

### Where GETs waited

GET latency starts at scheduled arrival and ends after reply verification. Send delay ends at the first attempt to send. Reply time covers everything after that attempt. The percentiles are histogram upper bounds and can describe different requests. Late counts are exact. At most **8,158** GETs per minute may take 250 µs or more.

| Run | GET p99 ms | Send p99 ms | Reply p99 µs | Late GETs | Still late | ≥80% waiting | Wait ≥47.186 ms | Peak backlog |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| four | 267.649 | 266.863 | 385.5 | 26,898 | 16,251 | 7,921 | 8,101 | 1,880 |
| reuse | 283.116 | 282.067 | 324.6 | 21,698 | 12,206 | 7,971 | 8,483 | 1,952 |
| pages | 128.057 | 127.140 | 282.1 | 18,690 | 10,161 | 7,764 | 8,034 | 5,126 |
| pages2 | 179.831 | 179.044 | 299.0 | 18,673 | 10,823 | 7,881 | 8,084 | 3,594 |
| reuse2 | 341.311 | 340.263 | 499.7 | 32,075 | 17,390 | 7,918 | 11,190 | 3,297 |
| four2 | 109.969 | 109.052 | 333.3 | 21,463 | 14,017 | 7,726 | 8,008 | 4,255 |

**Still late** subtracts only the observed time waiting for an earlier reply to release the connection. It holds all other delays fixed. The next two columns use [lower bounds](shared-pages.md) on the number of the slowest 8,158 GETs spending at least 80% of their latency waiting, and the number of GETs of any rank waiting at least 47.185920 ms, the lower edge of the original SSD p99 bucket. Peak backlog is the largest backlog sampled at a one-second boundary.

| Run | Backlog and drain (s) | Late | Still late | Other s | Other late | Allowed | Other missed s |
|---|---:|---:|---:|---:|---:|---:|---:|
| four | 13–14 | 14,666 | 6,141 | 58 | 12,232 | 7,886 | 17 |
| reuse | 56–57 | 15,528 | 6,494 | 58 | 6,170 | 7,885 | 11 |
| pages | 42–43 | 13,592 | 6,180 | 58 | 5,098 | 7,887 | 6 |
| pages2 | 27–28 | 15,118 | 7,479 | 58 | 3,555 | 7,886 | 4 |
| reuse2 | 12–14 | 24,809 | 11,205 | 57 | 7,266 | 7,751 | 12 |
| four2 | 57–58 | 14,058 | 7,183 | 58 | 7,405 | 7,885 | 17 |

Use the [same definition as the longer continuous run](continuous.md). Mark every second ending with at least 1,000 commands outstanding, including the first subsequent second below that threshold to cover the drain. **Other late** and **Allowed** compare misses with the 1% allowance for the remaining GETs. The last column counts individual remaining seconds that missed the target. All seconds count toward the headline p99.

In **pages** and **pages2**, two seconds accounted for 72.7% and 81.0% of late GETs. The other 58 seconds passed as a group in each run, with six and four individual seconds still over budget. In both runs even subtracting the previous reply wait left more than 8,158 late GETs over the full minute. The remaining delay includes client scheduling, transport, server processing and reply verification.

The [previous independent clock experiment](continuous.md) found once-a-minute gaps in this VM even without TowerDB. The position of the backlog moved between repeats. These runs did not time each stage of the initiating request and cannot establish that the same event caused the [original remote 47 ms result](remote-ssd.md#what-caused-the-47-ms-tail).

### Storage work through idle

| Run | Fetched pages | Retired | Reused | Reads | Writes | Extended commits | Extra extents |
|---|---:|---:|---:|---:|---:|---:|---:|
| four | 6,726,804 | 2,499,004 | 0 | 560,690 | 560,602 | 0 | 0 |
| reuse | 2,512,274 | 2,512,246 | 4,250,170 | 563,569 | 563,578 | 0 | 0 |
| pages | 1,314,739 | 1,314,738 | 16,445 | 110,958 | 110,958 | 110,932 | 735,234 |
| pages2 | 1,315,933 | 1,315,933 | 16,787 | 111,085 | 111,087 | 111,060 | 735,761 |
| reuse2 | 2,541,426 | 2,541,396 | 4,299,498 | 570,113 | 570,111 | 0 | 0 |
| four2 | 6,693,264 | 2,486,486 | 0 | 557,888 | 557,809 | 0 | 0 |

Read and write counts here cover only cleaner data commands. Fetched pages count actual input pages. Reused pages count each use of a retained page, even if the same page appears in several windows. Extra extents count source extents beyond four in each extended commit.

| Run | SET pages | SET commits | Relocated | Cleanups | Bytes | B/value B |
|---|---:|---:|---:|---:|---:|---:|
| four | 143,262 | 140,938 | 2,363,990 | 560,567 | 13,143,068,672 | 386.93× |
| reuse | 143,871 | 141,566 | 2,376,623 | 563,537 | 13,212,045,312 | 388.96× |
| pages | 144,848 | 142,600 | 1,178,137 | 110,932 | 6,457,413,632 | 190.11× |
| pages2 | 144,869 | 142,620 | 1,179,312 | 111,060 | 6,462,918,656 | 190.27× |
| reuse2 | 143,233 | 140,923 | 2,406,411 | 570,077 | 13,355,597,824 | 393.19× |
| four2 | 143,445 | 141,119 | 2,351,289 | 557,772 | 13,081,088,000 | 385.11× |

The [report](../ci/page_reclaim_report.py) reconstructs the preload with the production routing and packing logic. It checks per-owner SETs against the schedule, matches two idle snapshots and reconciles pages with each target's bytes written. Each SET group and each cleanup adds one descriptor to the data pages. Bytes include every write after loading through idle. The denominator counts only the payload of successful timed SETs. Measuring SSD wear requires physical drives and device telemetry.

| Run | Reads | Data | Descriptors | Flushes | Commands | ≥250 µs | ≥5 ms | With gap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| four | 1,520,722 | 701,628 | 701,505 | 1,403,010 | 4,326,865 | 5,634 | 101 | 101 |
| reuse | 1,523,606 | 705,213 | 705,103 | 1,410,206 | 4,344,128 | 4,198 | 109 | 98 |
| pages | 1,071,001 | 253,570 | 253,532 | 507,064 | 2,085,167 | 3,594 | 77 | 73 |
| pages2 | 1,071,127 | 253,720 | 253,680 | 507,360 | 2,085,887 | 3,777 | 80 | 80 |
| reuse2 | 1,530,144 | 711,108 | 711,000 | 1,422,000 | 4,374,252 | 6,952 | 182 | 176 |
| four2 | 1,517,926 | 699,018 | 698,891 | 1,397,782 | 4,313,617 | 4,577 | 85 | 72 |

The final three columns count commands across all four types. **With gap** counts commands taking at least 5 ms with a gap of at least 250 µs between checks. The measurement includes time waiting for the owner to observe completion. These are aggregate command counts. They cannot identify the request that started a backlog.

Read reuse alone eliminated about 63% of fetched cleanup pages relative to **four**. The number of commands barely changed because a shorter contiguous read still costs one submission. Comparing **pages** with **reuse** isolates the effect of taking more complete extents with reuse enabled in both. Cleanup commits fell by 80.3% and 80.5%, total commands by 52.0% and 52.3%, and flushes by 64.0% and 64.3%. The cleaner copied about half as many pages. The ratio of writes to updated value bytes still exceeded 190 in both runs.

## Recovery while cleaning

| Run | Replies | SETs | Unresolved | Pending SETs | Old IDs | New IDs | Checked | Reopen writes B |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| four | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| reuse | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| pages | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| pages2 | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| reuse2 | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| four2 | 960,000 | 144,130 | 0 | 0 | 0 | 0 | 1,048,576 | 0 |
| cut | 1,008,049 | 151,215 | 256 | 38 | 38 | 0 | 1,048,576 | 0 |

After each complete run the driver waited for the owners to finish cleaning and killed the server. For **cut**, the same page policy ran with sixteen commands allowed in flight per socket. The driver stopped the writer after second 63 and killed it after 40 ms. Only the six complete runs contribute latency and final I/O counts.

All six complete minutes accepted all 864,780 scheduled SETs. In the seventh run, 151,215 SET replies arrived before the stop. The 256 outstanding commands included 38 SETs to distinct keys. All 38 retained their last acknowledged values. Across the seven runs the verifier made 7,340,032 checks of the same population.

Each time the driver stopped the storage target and created a new target over the same four files. A fresh server with the new option disabled and a 95% cleaning threshold reopened the log. The verifier checked the count, bytes and expiry of every key against the original draw sequence and [ordered acknowledgments](window-pipeline.md#which-writes-can-survive). The image hashes stayed unchanged. This validates process loss with the backing files available. It cannot establish persistence across power loss.

### One full lap on each runtime

| Values | Writer | Reader | Mode | Cleanups | Cleanup reads | Cleanup writes | Total flushes | Bytes | Checked | Reopen writes B |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Mixed | Native | Seastar | reuse | 95 | 93 | 96 | 944 | 5,042,176 | 377 | 0 |
| Mixed | Native | Seastar | pages | 32 | 32 | 33 | 818 | 4,784,128 | 377 | 0 |
| Mixed | Seastar | Native | reuse | 95 | 93 | 96 | 944 | 5,042,176 | 377 | 0 |
| Mixed | Seastar | Native | pages | 32 | 32 | 33 | 818 | 4,784,128 | 377 | 0 |
| 8 KiB | Native | Seastar | reuse | 32 | 32 | 33 | 318 | 3,776,512 | 127 | 0 |
| 8 KiB | Native | Seastar | pages | 32 | 32 | 33 | 318 | 3,776,512 | 127 | 0 |
| 8 KiB | Seastar | Native | reuse | 32 | 32 | 33 | 318 | 3,776,512 | 127 | 0 |
| 8 KiB | Seastar | Native | pages | 32 | 32 | 33 | 318 | 3,776,512 | 127 | 0 |

The [controlled comparison](../ci/page_lap_trial.py) isolates one full lap on one active 512-page namespace. Three more namespaces stay blank. With packing off, the mixed case uses 377 SETs to create 377 extents. The eleventh value fills 8 KiB and uses three pages with its key and header. The other values use one page each. The last SET crosses the 75% threshold at 379 data pages. All records stay live through one lap and the destination wraps once. The first page-limited batch leaves two pages of the three-page record for the next batch to finish.

Both native and Seastar writers reduced cleanup commits from 95 to 32, with exactly 379 source pages fetched and 379 pages relocated in every mixed case. The target wrote 5,042,176 bytes with four extents and 4,784,128 bytes with the page limit, a saving of exactly 63 descriptors.

The 8 KiB control fills the same namespace to nearly the same level with 127 maximum-size keys and values. Each record takes three pages. The 126th SET leaves 378 pages and the 127th crosses the same 379-page threshold. Four extents already use the entire window. Neither policy can extend the batch. All four runs retired and relocated 381 pages in 32 commits, with the same command counts, bytes written and final image hash. The mixed case also produced identical image hashes across runtimes for each policy.

After each writer was killed the other runtime verified every record after reopening the files. Seastar used epoll and its timer fallback because the guest denied performance events and real-time scheduling. This checks compatibility and work counts only.

The [reactor tests](../tests/reactor.cpp) cover a live spill following an expired key, with zero, one or two pages left. They check the behavior with and without read reuse or combined reads, verify a 720-record slice of tiny entries, check pressure and explicit checkpoints and reject bad checksums and padding on the twelfth extent before the first write.

The [fault tests](../tests/crash.cpp) interrupted two successive cleanup commits, including a wrap and a superseded key. The packed case lifts one record into the preceding page, shrinks a three-page extent to two pages and merges three live extents while skipping the old version of a key. Tests vary read coalescing, partial extents, descriptor force unit access and fourteen torn-write positions. Across 3,612 simulated interruptions, 3,024 after acknowledgment, all recoveries preserved the last acknowledged value or an allowed later version.

## Decision

Keep the four-extent default. For packed mixed records, include the page limit in the next physical-drive comparison. Hold read reuse constant, measure time between socket polls, record the first slow exchange before each backlog and check wear through idle. Include a sustained full 8 KiB control to test whether the extra accounting affects latency when batching stays the same. These tests cover a million live keys. The [100 billion live key target](status.md#what-the-capacity-tests-prove) remains open.

## Reproduce

To audit the [archived results](results/page-reclaim) and run the fault and controller checks locally, use the following commands from the repository root.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_footprint towerd reactor_tests crash_tests
python3 -B ci/page_reclaim_report.py build/packed_footprint
ctest --test-dir build -R '^(page_reclaim|reactor|crash|shared_pages|window_pipeline)$' --output-on-failure
```

To repeat the comparison, follow the [isolated Linux build](sparse-epochs.md#reproduce-the-interruption) through the definition of `run_epoch_trial`. Use a fresh output directory and run one case at a time. Keep the same native executable for the cross-runtime check.

```sh
for name in four reuse pages pages2 reuse2 four2
do
    run_epoch_trial "$name" --continuous --drain --page-policy separate --reclaim-window "${name%2}"
done
run_epoch_trial cut --continuous --page-policy separate --reclaim-window pages --pipeline-depth 16

docker run --rm --network none --memory=4000m --memory-swap=4000m \
    -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator bash -ec '
      cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
      cmake --build /out/build -j2 --target towerd_seastar
    '
docker run --rm --init --network none --shm-size=2g --memory=3900m --memory-swap=3900m \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -w /bin-test \
    -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib -e PYTHONPATH=/src/ci:/src/tests:/src/tools \
    towerdb-allocator python3 -B /src/ci/page_lap_trial.py > "$out/laps.jsonl"
python3 -B ci/page_reclaim_report.py build/packed_footprint --folder "$out"
```
