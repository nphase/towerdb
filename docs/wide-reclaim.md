# Sharing durability barriers across more cleanup work

**Keep the four-extent default.** Seven extents reduced cleaner flushes by about 43% per page retired across eight matched minutes. Scheduled GET p99 improved in both traced pairs and worsened in both uninstrumented pairs. Some runs also moved more live data per foreground write. This shared VM does not establish a latency win.

All ten trials accepted every one of 1,458,000 scheduled operations, including 218,700 durable SETs. Two restart scans per trial checked 320,000 key states, including expirations. Every run missed the 250 µs scheduled GET p99 target. The tests used file-backed SPDK NVMe/TCP with power maintained.

## What changes

The earlier [four-controller experiment](set-layout.md#matching-requests-and-storage-callbacks) found that background writes and flushes coincided with over a fifth of the wait behind earlier replies for GETs taking at least 47 ms. One way to shorten those queues is to perform fewer background publications. A larger batch can also keep the writer occupied longer each time. This experiment measures both effects.

On a durable circular log with `--async-reclaim --coalesce-reclaim`, add `--wide-reclaim` to let the owner process up to seven source extents per automatic publication. Omit it for the original maximum of four. It uses the same [reactor](../src/reactor.hpp) in native and Seastar. This is a startup option. It changes neither the disk format nor recovery, and can be omitted on reopen.

For small packed entries, [cleaning by page count](page-reclaim.md) can consume more complete extents from the ordinary twelve-page read window. The two flags are mutually exclusive.

- **Limit the work.** Each [extent](ring.md) is one to three 4 KiB pages. The [planner](../src/engine.cpp) reads up to 21 pages from the committed head. Seven slots can each hold three pages and the eighth absorbs a split at wrap. It still stops at the original end of the pass. Existing buffers cover the DMA transfers. The contiguous in-memory copy used for decoding can grow from 48 to 84 KiB per owner.
- **Preserve space.** Use seven only during automatic cleanup, with more than four source extents remaining and room for six three-page copies before touching the ordinary relocation reserve. The seventh can use that reserve. The cleaner charges space for each move and pins every old page until final publication. Up to two pages of wrap padding are accounted for separately. With less headroom or an explicit checkpoint the limit remains four. The trigger, maximum foreground record size, capacity calculation, early pressure checks and maximum extra turns are unchanged.
- **Keep every transfer bounded.** [Adjacent output](../src/io.hpp) still combines at most four extents, or 48 KiB, per command. Seven full extents normally require two writes. One physical wrap can require three. A larger publication with more than one break in its output is rejected. Optional [source read combining](reclaim-reads.md) still stops at 48 KiB, a cache hit or the physical end.
- **Retain both barriers.** Finish all output runs, flush, publish the descriptor and flush again. Only then can that owner retire the original pages, release cache entries and increment the wide counter. GETs still follow the ordinary in-flight dependency and read-depth rules. A queued SET cannot join a reclamation commit.

INFO reports `wide_reclaim`. When enabled, `ring_wide_commits` counts completed wide windows on a single owner and `reactor_I_ring_wide_commits` reports owner I on a set. It includes a last window of five or six extents and windows with obsolete records that require no output. It excludes any fallback to four. Compare against `ring_async_commits` after cleaning has settled. `ring_async_extents` can include the next staged batch while its descriptor remains outstanding.

## Fault tests

The [cut model](../tests/crash.cpp) issued an 8 KiB replacement that crossed the automatic trigger. The first seven live records moved in two commands. The second group left two pages of padding at the end of the log and moved in three commands across wrap. The test stopped at each simulated read, completion poll, write and flush boundary with 13 choices of persisted prefix length, then discarded the volatile image and reopened. Every unaffected key had to match. The overwritten key could retain either whole version before acknowledgment and had to contain the replacement after acknowledgment.

| Source reads | Interruptions | After acknowledgment |
| --- | ---: | ---: |
| Separate | 559 | 507 |
| Combined | 299 | 247 |
| Total | 858 | 754 |

All passed. The [reactor tests](../tests/reactor.cpp) also split the 21-page source across the physical end, exercising all eight maintenance slots with 19 pages retired. They hold reads open, issue dependent GETs around an overwrite, check the last barrier, verify the ordinary limit under pressure and exercise explicit checkpoints. These tests model the software and I/O contract. Physical power loss and NAND wear remain open.

## Idle cleaning on native and Seastar

Each [idle test](../ci/cleaning_idle.py) loaded 1,023 distinct 8 KiB values onto one file-backed SPDK NVMe/TCP namespace. The last write crossed the 75% threshold. All records were live. With page pacing on, each owner finished the traversal without another client command. The target counters had to match before INFO was queried again. Both processes were killed and all values were read back with zero writes during recovery. The [ordinary](results/docker-normal-idle.jsonl) and [wide](results/docker-wide-idle.jsonl) results matched on both runtimes.

| Limit | Source reads | Cleaner reads | Payload writes | Descriptors | Flushes | Cleaner commands | All pages written |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | Separate | 1,023 | 257 | 256 | 512 | 2,048 | 6,542 |
| 7 | Separate | 1,023 | 294 | 147 | 294 | 1,758 | 6,433 |
| 4 | Combined | 256 | 257 | 256 | 512 | 1,281 | 6,542 |
| 7 | Combined | 293 | 294 | 147 | 294 | 1,028 | 6,433 |

The 146 full seven-extent publications and one tail needed **218 fewer flushes**. They also needed 37 more relocation writes because the four-extent transfer limit stayed in place. The command totals include a descriptor and two flushes for every cleaner commit. The page totals also include initialization and loading. There was no competing traffic on this single-owner fixture.

## Live comparison

The [driver](../ci/live_churn_trial.py) restored the same logical backup before every trial within a series. Both settings used ordinary two-page descriptors, four file-backed NVMe/TCP controllers on one SPDK target poller, four pinned native owners and no value cache. Two client workers shared the Linux VM, scheduling 3,000 operations/s on 20 ordered mutual TLS connections. The mix was 85% GET and 15% durable SET with 8 KiB values, eight-byte keys and selected 100 ms expirations. The trigger was 75%. Both settings combined relocation writes, packed survivors and used scaled pressure checks. Automatic page pacing and combined source reads were off in these comparisons.

Each minute changed all 16,000 keys and revisited 11,000. Even the least busy owner received more than a full log of foreground writes. After the last verified reply the driver [waited for cleanup and expiry](settled-cleaning.md), stopped the server and target, verified every key on restart, requested [explicit checkpoints](quiet-pass.md), stopped both again and verified all values and expected absences on the second restart. Both scans used a 95% trigger and had to record zero writes.

N is the normal limit of four and W enables seven. Scheduled p99 includes dispatch. RTT starts at send for GET. Late GETs took at least 250 µs. A waiting GET was due before a previous reply on its connection. Backlog samples fall at second boundaries. Drain counts time past the last scheduled second. The first idle sample includes observation overhead. Reads, writes and flushes in the middle table count automatic cleaner commands. The all-flushes column comes from independent controller operation totals through settlement. The write ratio divides controller bytes through settlement by incoming timed key and value bytes. It excludes the separate explicit pass.

In the table normalized by retired pages, one cleaner command means a source read, a relocation write, a descriptor write or a flush. The last column divides that same sum by the number of foreground SETs. A page retired can still need to be written elsewhere if it held a live record. The fraction moved measures how often this happens.

In traced runs the [same-clock join](set-layout.md#matching-requests-and-storage-callbacks) reports **mean wait per scheduled GET**, including those that never waited. Owner queue measures the portion of wait while earlier operations sat at the storage owner before issue. The background and other SET columns are subsets of that owner queue interval, measured while commands for maintenance or another SET group were in flight. The own SET column counts the earlier SET's own commands after it issued. Overlap is evidence of concurrent work. It does not show how much latency would vanish if a particular command disappeared.

### Three-second pilot

The [pilot](results/reclaim-reads/width-pilot) interrupted all four owners during the explicit checkpoint pass. The wide run issued 2,302 fewer cleaner flushes and moved 3,726 more pages. Its scheduled GET p99 was almost twice as high.

| Run | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Waiting GETs | Peak backlog | Drain ms | First idle sample ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-N | 5.308 | 3.027 | 15.942 | 6,141 | 373 | 6 | 7.514 | 1,151.9 |
| 2-W | 10.306 | 4.342 | 20.120 | 5,986 | 626 | 9 | 6.602 | 626.6 |

| Run | Cleaner commits | Wide | Reads | Writes | Flushes | Pages retired | Pages moved | All flushes | Write ratio | Pass commits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-N | 3,102 | 0 | 12,407 | 3,103 | 6,204 | 37,207 | 34,590 | 8,776 | 15.953 | 12 |
| 2-W | 1,951 | 1,950 | 13,651 | 3,888 | 3,902 | 40,937 | 38,316 | 6,362 | 16.885 | 6 |

| Run | Pages per commit | Flushes per 1,000 retired | Commands per 1,000 retired | Moved / retired | Commands per SET |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1-N | 11.99 | 166.7 | 667.0 | 92.97% | 18.38 |
| 2-W | 20.98 | 95.3 | 571.4 | 93.60% | 17.33 |

| Run | Wait µs | Owner queue µs | Background µs | Of which flushes µs | Other SET µs | Own SET µs | GETs ≥47 ms | Of those ≥80% behind replies |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-N | 134.9 | 23.5 | 16.2 | 10.5 | 3.6 | 97.6 | 0 | 0 |
| 2-W | 333.4 | 91.0 | 64.6 | 41.2 | 11.3 | 198.4 | 0 | 0 |

### Timed requests and storage commands

The [traced series](results/reclaim-reads/width-joined) finished both explicit checkpoints and cold scans in all four trials. In the first pair, W used 95.7 cleaner flushes per thousand pages retired versus 167.6 for N, about **43% fewer**. It also moved 615,735 pages compared with 513,978. Total cleaner commands per timed SET were nearly equal at 14.76 and 14.77. In the second pair N had a peak backlog of 6,010 requests and did much less relocation. The rate of arrival at the server depends on how quickly the clients receive earlier replies, even though each run schedules identical arrivals.

The wide trials had lower GET p99 and less mean time behind owner queues in both pairs. Background flush overlap fell from 791.9 to 181.7 µs per GET in the first pair. In the second pair the long backlog in 3-N affected every wait component. Treat those four minutes as a measurement on this VM, with no claim about the original [virtual PCIe bursts](ssd-waits.md).

| Run | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Waiting GETs | Peak backlog | Drain ms | First idle sample ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-W | 42.664 | 2.998 | 54.591 | 107,653 | 5,838 | 622 | 3.287 | 389.4 |
| 2-N | 436.208 | 3.588 | 450.363 | 119,874 | 10,320 | 1,078 | 0.539 | 395.5 |
| 3-N | 2,365.587 | 34.013 | 2,378.170 | 152,175 | 144,609 | 6,010 | 62.707 | 2,977.8 |
| 4-W | 67.633 | 3.031 | 81.134 | 106,211 | 5,508 | 400 | 2.480 | 373.6 |

| Run | Cleaner commits | Wide | Reads | Writes | Flushes | Pages retired | Pages moved | All flushes | Write ratio | Pass commits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-W | 33,338 | 33,333 | 233,341 | 65,059 | 66,676 | 696,894 | 615,735 | 119,458 | 14.026 | 4,148 |
| 2-N | 49,859 | 0 | 199,420 | 49,839 | 99,718 | 595,140 | 513,978 | 149,876 | 12.425 | 4,148 |
| 3-N | 18,331 | 0 | 73,311 | 17,537 | 36,662 | 217,224 | 136,056 | 70,140 | 4.696 | 4,185 |
| 4-W | 32,849 | 32,844 | 229,916 | 64,054 | 65,698 | 686,633 | 605,475 | 118,880 | 13.831 | 4,148 |

| Run | Pages per commit | Flushes per 1,000 retired | Commands per 1,000 retired | Moved / retired | Commands per SET |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1-W | 20.90 | 95.7 | 571.7 | 88.35% | 14.76 |
| 2-N | 11.94 | 167.6 | 670.2 | 86.36% | 14.77 |
| 3-N | 11.85 | 168.8 | 671.4 | 62.63% | 5.40 |
| 4-W | 20.90 | 95.7 | 571.7 | 88.18% | 14.54 |

| Run | Wait µs | Owner queue µs | Background µs | Of which flushes µs | Other SET µs | Own SET µs | GETs ≥47 ms | Of those ≥80% behind replies |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-W | 1,779.8 | 928.1 | 392.6 | 181.7 | 295.1 | 404.0 | 1,500 | 1,481 |
| 2-N | 8,635.1 | 4,203.5 | 1,573.0 | 791.9 | 1,566.5 | 2,197.8 | 3,349 | 3,329 |
| 3-N | 863,958.3 | 507,038.6 | 209,330.4 | 116,560.9 | 175,967.8 | 147,556.6 | 125,322 | 124,717 |
| 4-W | 1,776.2 | 1,015.5 | 520.3 | 219.8 | 279.9 | 362.2 | 1,698 | 1,661 |

### Uninstrumented comparison

In the [opposite order with recording disabled](results/reclaim-reads/width-minute), W increased GET p99 from 4.312 to 5.050 seconds in the first pair and from 2.483 to 12.415 seconds in the second. In 3-W the client had 37,011 commands outstanding at a second boundary. Its GET round-trip p99 was 38.273 ms. This difference is consistent with the effect of ordered reply queues and is not an estimate of individual device latency.

Every minute retired roughly 21 pages per wide publication versus 12 for normal cleanup. Fewer barriers per page did not guarantee less work per SET. Changing the amount of time spent in a publication also changes when records become obsolete. The client backlog, grouped overwrites and the amount of relocation varied together. The series used different seed exports and ran at different times, so their reversal does not isolate a recording overhead. The next comparison needs independent load and storage hosts and the same controls. Check the backlog alongside log occupancy and the fraction of surviving records before changing any default.

| Run | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Waiting GETs | Peak backlog | Drain ms | First idle sample ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-N | 4,311.745 | 37.159 | 4,320.133 | 152,834 | 150,957 | 11,178 | 3,094.157 | 2,840.1 |
| 2-W | 5,049.942 | 26.968 | 5,058.331 | 123,603 | 81,586 | 15,244 | 3.972 | 365.3 |
| 3-W | 12,415.140 | 38.273 | 12,431.917 | 152,907 | 151,636 | 37,011 | 2,093.320 | 1,813.1 |
| 4-N | 2,483.028 | 9.273 | 2,495.611 | 118,377 | 28,153 | 7,727 | 0.724 | 393.4 |

| Run | Cleaner commits | Wide | Reads | Writes | Flushes | Pages retired | Pages moved | All flushes | Write ratio | Pass commits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-N | 18,167 | 0 | 72,655 | 17,423 | 36,334 | 215,266 | 134,088 | 69,756 | 4.656 | 6 |
| 2-W | 15,839 | 15,833 | 110,842 | 27,444 | 31,678 | 329,724 | 248,556 | 74,642 | 6.818 | 10 |
| 3-W | 15,044 | 15,034 | 105,254 | 25,596 | 30,088 | 312,878 | 231,693 | 62,440 | 6.394 | 8 |
| 4-N | 38,005 | 0 | 152,007 | 37,874 | 76,010 | 452,955 | 371,784 | 124,846 | 9.563 | 5 |

| Run | Pages per commit | Flushes per 1,000 retired | Commands per 1,000 retired | Moved / retired | Commands per SET |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1-N | 11.85 | 168.8 | 671.6 | 62.29% | 5.35 |
| 2-W | 20.82 | 96.1 | 563.5 | 75.38% | 6.88 |
| 3-W | 20.80 | 96.2 | 562.5 | 74.05% | 6.52 |
| 4-N | 11.92 | 167.8 | 670.9 | 82.08% | 11.26 |

## Reproduce

From the repository root, use the [allocator image](allocator.md#reproduce) with twelve guest CPUs and space for the original, exported and installed images and timing logs. The scripts use private files in containers without external networking. Use one disposable container per series to release SPDK tracing allocations after process kills.

```sh
set -eu
out=$(mktemp -d)
run_width_fixture() {
  docker run --rm --network none --shm-size=1g -v "$PWD:/src:ro" -v "$out:/out" \
    -w /out/build towerdb-allocator bash -ec '
      export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
      export PATH=/opt/spdk/scripts:$PATH
      exec "$@"
    ' fixture "$@"
}
run_width_fixture cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
run_width_fixture cmake --build . -j3 --target towerd towerd_seastar towerctl latency route_counts
run_width_fixture python3 -B /src/ci/cleaning_idle.py --pace-reclaim --compare-reads
run_width_fixture python3 -B /src/ci/cleaning_idle.py --pace-reclaim --compare-reads --wide-reclaim
run_width_fixture python3 -B /src/ci/live_churn_trial.py /out/pilot --count 16000 --seconds 3 \
  --compare-reclaim-width NW --reopen-pct 95 --settle-cleaning --post-cleanup cut --join-publications
run_width_fixture python3 -B /src/ci/live_churn_trial.py /out/joined --count 16000 --seconds 60 \
  --compare-reclaim-width WNNW --reopen-pct 95 --settle-cleaning --post-cleanup full --join-publications
run_width_fixture python3 -B /src/ci/live_churn_trial.py /out/minute --count 16000 --seconds 60 \
  --compare-reclaim-width NWWN --reopen-pct 95 --settle-cleaning --post-cleanup cut
for trial in pilot joined
do
  python3 -B ci/set_queue.py "$out/$trial"/[1-4]-* > "$out/$trial/queue.jsonl"
done
python3 -B ci/reclaim_width_report.py "$out/pilot" NW cut
python3 -B ci/reclaim_width_report.py "$out/joined" WNNW full
python3 -B ci/reclaim_width_report.py "$out/minute" NWWN cut
```

The [report](../ci/reclaim_width_report.py) checks logical image hashes, unique replacement identities, per-owner recovery generations, target write and flush counts, page balances, both recovery scans and the queue summaries. Only the aggregate timing records and their input hashes are published. Retain the raw client and owner recordings from a new run to repeat the offline join. Replay the published checks with `python3 -B tests/reclaim_width_results.py`. Run the fault cases with `ctest --test-dir build -R '^(reactor|crash)$' --output-on-failure` after building the tests.
