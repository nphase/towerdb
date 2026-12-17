# Serving GETs during TTL cleanup

With a test device holding every read for 50 ms, an unrelated GET miss took **384–391 ms** while the reactor expired eight keys synchronously. With `--async-expiry` the miss took **120–168 µs** on native and Seastar. The next GET required a device read and took about 50 ms either way. The mixed-load trials below still show long stalls and refusals. Keep this option off by default.

## Reactor behavior

The optional [server flag](server.md#options-and-semantics) `--async-expiry` requires `--async-reclaim` and `--expiry-budget N` with N from one to eight. Both native and Seastar owners use the same path. It leaves on-disk records, durable ACKs and the default sweep unchanged. The earlier [synchronous budget](expiry.md#scheduling) supports up to 32 candidates. Use the same budget on both sides when comparing modes.

1. At a timer or between cleaner publications, the [owner](../src/reactor.hpp) selects at most one due 256-slot region. The [engine](../src/engine.cpp) records a slot and its full locator for each TTL candidate. Each sealed extent covers at most three pages. The eight cleaner read slots are idle at this point. Expiry reuses them without shrinking the GET pool or adding another DMA pool.
2. While candidate reads are in flight, the owner services GETs against the current index. Cache hits need no DMA. The owner admits at most one foreground depth of new GET transfers in this phase. It drains both the candidates and any foreground read plans before modifying the index. This bounds interference even if the device completes recent reads first. Mutations wait.
3. The owner verifies the original generation, cursor, locators, input lengths and record checksums. It samples wall time again before applying the batch. A clock rollback can make a candidate live again, in which case the owner restores its deadline. Outdated conservative bounds can cause extra reads. A nonzero offset resumes the current region on a later pass.
4. Up to eight 276-byte tombstones fit in one page. If no candidate has expired, the owner skips publication. Otherwise it writes the data, flushes, writes the descriptor and flushes again. Independent GETs have a fresh depth allowance during this phase. Reads that might depend on a staged deletion wait until its final barrier. Owner key and logical-byte counts stay at their previous published values through that barrier.
5. The next queued command has a turn before further expiry work. Between cleaner publications the owner permits at most one expiry turn, and only with the [existing space reserve](expiry.md#scheduling). Shutdown drains accepted work. A device failure fences the owner.

INFO reports `async_expiry`. Per-owner counters use `reactor_` on one owner or `reactor_<id>_` on several. `expiry_reads` counts candidate DMA submissions, excluding cache hits. `expiry_commits` counts completed tombstone publications. `gets_during_expiry_reads` and `gets_during_expiry_commit` count GET replies completed by the owner in those phases, including misses. The read phase includes draining outstanding GET plans. These counts establish concurrent progress. They cannot establish how long each GET would otherwise have waited or when a client received its reply.

## Controlled read delay

The [delay test](../tests/expiry_delay.py) uses a fresh 32 MiB RAM namespace for each trial, one owner, one expiry region, no cache and budget eight. The SPDK delay device adds 50 ms to every read and zero to writes. The client sets eight 256-byte keys with 8 KiB values to expire together and leaves one persistent witness. Each record spans three pages. It waits until at least 20 ms after the common target and at least 2 ms after the latest conservative deadline, then times a GET for an unrelated absent key and a cold GET for the witness on the same connection. No cleaner publications occurred.

| Case | Miss sent after target ms | Miss round trip ms | Cold GET ms | GETs during reads | Verified on restart |
|---|---:|---:|---:|---:|---:|
| native-wait-1 | 20.219 | 390.775 | 50.400 | 0 | 9 |
| native-io-1 | 20.602 | 0.120 | 50.255 | 2 | 9 |
| native-io-2 | 25.105 | 0.134 | 50.357 | 2 | 9 |
| native-wait-2 | 20.206 | 386.552 | 50.274 | 0 | 9 |
| seastar-wait-1 | 25.118 | 383.929 | 50.673 | 0 | 9 |
| seastar-io-1 | 22.203 | 0.142 | 50.319 | 2 | 9 |
| seastar-io-2 | 22.553 | 0.168 | 50.329 | 2 | 9 |
| seastar-wait-2 | 23.270 | 386.895 | 50.326 | 0 | 9 |

In each asynchronous trial, both replies completed during the expiry read phase. That phase includes waiting for the foreground read to drain before changing the index. Eight candidate transfers and the witness read account for all 27 pages read. Each asynchronous run published one group of eight tombstones. After inserting a replacement, the test kills the server and checks all nine IDs with the native default sweep. The [raw observations](results/docker-expiry-delay.jsonl) cover individual round trips with an artificial delay. These are not workload percentiles.

## Paired trials

An [incomplete synchronous Seastar run](results/docker-expiry-setup-failure.txt) is separate from the table. The first loaded burst began replacements 255.6 ms after its target and received its last batch at 2,023.5 ms. During the next burst, the 500 ms interval for installing the TTLs elapsed before all PEXPIRE commands could be submitted. The test stopped and killed the load client. There are no complete percentiles or restart checks for that attempt. The four Seastar runs were then started together again with the same settings. In this container Seastar used a POSIX timer fallback without real-time timer priority.

The [runner](../tests/expiry_churn.py) repeats the [100 ms replacement schedule](expiry.md#replacement-writes-scheduled-at-100-ms). Each trial fills all 16,384 key positions on an isolated 224 MiB SPDK NVMe/TCP RAM namespace with 256-byte keys and 8 KiB values. Durable replies, async reclamation at 94%, coalesced relocations, queued GETs, paced groups of eight and no cache stay fixed. The native server uses one or four owners. Seastar uses one. The foreground stream uses 16 connections and two polling workers with 192,000 scheduled operations over 12 seconds at 85/15. All clients run on loopback.

For each configuration the order is synchronous, asynchronous, asynchronous, synchronous. `wait` means the owner waits synchronously for expiry work and `io` means it overlaps GETs with expiry. Case suffixes identify runtime, owner count, budget and repetition. Each run has three bursts of 360 expirations. The miss columns report P99 for 360 sequential Python GETs of expired keys per loaded burst. The first three latency columns measure scheduled foreground operations, including client backlog. The refusal column counts all 1,080 first replacement attempts, including the quiet burst. End backlog counts outstanding foreground requests at 12 seconds. Drain measures additional time to complete them. The first batch is scheduled at 100 ms after the common target deadline. The twelve pipelines finish later. The second table takes the one-second window containing each loaded deadline and also reports the worst one-second GET P99 in each trial. The latter includes separate dispatch and round-trip distributions. Percentiles cannot be added. The last table gives submission and reply ranges across the three bursts. These timings do not measure free positions at exactly 100 ms.

| Case | GET P99 µs | GET P99.9 µs | SET P99 µs | Even miss P99 µs | Skew miss P99 µs | Refused | End backlog | Drain ms | Pages written |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| wait-native-4-8-1 | 303.6 | 15,663.1 | 772.1 | 195.5 | 144.2 | 0 | 0 | 0.00 | 731,470 |
| io-native-4-8-1 | 152.1 | 696.3 | 375.8 | 122.2 | 83.2 | 0 | 1 | 0.02 | 731,666 |
| io-native-4-8-2 | 188.9 | 1,513.5 | 423.9 | 120.7 | 189.4 | 0 | 1 | 0.01 | 731,432 |
| wait-native-4-8-2 | 7,372.8 | 47,579.1 | 11,092.0 | 255.5 | 253.9 | 0 | 0 | 0.00 | 731,034 |
| wait-native-4-1-1 | 245.8 | 3,616.8 | 506.4 | 159.4 | 226.0 | 0 | 0 | 0.00 | 736,515 |
| io-native-4-1-1 | 166.7 | 619.5 | 377.9 | 118.2 | 118.4 | 0 | 1 | 0.00 | 736,393 |
| io-native-4-1-2 | 194,773.0 | 238,288.9 | 193,986.6 | 157.8 | 111.8 | 53 | 1 | 0.02 | 731,913 |
| wait-native-4-1-2 | 3,870.7 | 18,448.4 | 4,251.6 | 153.1 | 482.8 | 0 | 0 | 0.00 | 735,644 |
| wait-native-1-8-1 | 143.9 | 5,636.1 | 684.0 | 267.9 | 156.9 | 0 | 0 | 0.00 | 703,439 |
| io-native-1-8-1 | 2,218,786.8 | 2,361,393.2 | 2,227,175.4 | 101.8 | 174.0 | 0 | 27,878 | 1,698.37 | 625,697 |
| io-native-1-8-2 | 95,944.7 | 132,907.0 | 96,206.8 | 250.3 | 156.3 | 0 | 1 | 0.01 | 689,953 |
| wait-native-1-8-2 | 5,128.2 | 21,561.3 | 6,701.1 | 537.3 | 640.2 | 0 | 1 | 0.00 | 686,885 |
| wait-seastar-1-8-1 | 2,604,662.8 | 2,738,880.5 | 2,608,857.1 | 179.1 | 511.0 | 0 | 37,930 | 1,901.70 | 628,043 |
| io-seastar-1-8-1 | 277.5 | 8,650.8 | 953.3 | 158.5 | 219.9 | 0 | 0 | 0.00 | 702,718 |
| io-seastar-1-8-2 | 168,034.3 | 198,180.9 | 171,442.2 | 447.0 | 200.6 | 0 | 1 | 0.02 | 673,691 |
| wait-seastar-1-8-2 | 26,279.9 | 49,938.4 | 30,900.2 | 307.0 | 256.1 | 0 | 1 | 0.00 | 699,440 |

| Case | Even GET P99 µs | Skew GET P99 µs | Worst second | GET P99 µs | Dispatch P99 µs | Round trip P99 µs |
|---|---:|---:|---:|---:|---:|---:|
| wait-native-4-8-1 | 210.2 | 199.4 | 11 | 17,367.0 | 16,515.1 | 430.1 |
| io-native-4-8-1 | 186.1 | 169.0 | 12 | 397.8 | 24.5 | 190.7 |
| io-native-4-8-2 | 125.4 | 108.5 | 5 | 1,177.6 | 406.5 | 681.0 |
| wait-native-4-8-2 | 299.0 | 353.3 | 10 | 48,562.2 | 47,841.3 | 1,409.0 |
| wait-native-4-1-1 | 302.1 | 169.2 | 9 | 4,059.1 | 3,072.0 | 502.8 |
| io-native-4-1-1 | 135.9 | 116.5 | 8 | 318.5 | 22.7 | 271.4 |
| io-native-4-1-2 | 228.6 | 145.9 | 4 | 239,861.8 | 239,075.3 | 6,348.8 |
| wait-native-4-1-2 | 241.9 | 17,530.9 | 6 | 17,530.9 | 16,875.5 | 2,371.6 |
| wait-native-1-8-1 | 119.0 | 1,634.3 | 7 | 5,693.4 | 5,087.2 | 322.6 |
| io-native-1-8-1 | 95.9 | 114.0 | 11 | 2,361,393.2 | 2,361,393.2 | 8,355.8 |
| io-native-1-8-2 | 2,281.5 | 200.7 | 9 | 133,693.4 | 132,907.0 | 4,792.3 |
| wait-native-1-8-2 | 983.0 | 5,873.7 | 3 | 22,478.8 | 21,626.9 | 1,044.5 |
| wait-seastar-1-8-1 | 182.5 | 246.3 | 11 | 2,743,074.8 | 2,743,074.8 | 4,874.2 |
| io-seastar-1-8-1 | 186.9 | 182.0 | 7 | 9,289.7 | 8,814.6 | 538.6 |
| io-seastar-1-8-2 | 4,595.7 | 421.4 | 12 | 199,229.4 | 198,443.0 | 4,644.9 |
| wait-seastar-1-8-2 | 263.7 | 1,210.4 | 4 | 50,462.7 | 49,872.9 | 1,620.0 |

| Async case | Candidate reads | Commits | GETs during reads | GETs during commit | First batch ms | Last reply ms |
|---|---:|---:|---:|---:|---:|---:|
| native-4-8-1 | 1,111 | 262 | 34 | 46 | 100.2–102.9 | 139.4–166.1 |
| native-4-8-2 | 1,100 | 257 | 45 | 75 | 104.7–105.1 | 149.3–169.0 |
| native-4-1-1 | 1,089 | 1,080 | 81 | 325 | 100.2–103.5 | 146.1–164.2 |
| native-4-1-2 | 1,085 | 1,080 | 94 | 289 | 100.6–103.4 | 152.5–184.7 |
| native-1-8-1 | 1,096 | 250 | 181 | 301 | 100.6–103.4 | 131.8–193.9 |
| native-1-8-2 | 1,142 | 275 | 156 | 227 | 100.1–102.3 | 130.8–193.4 |
| seastar-1-8-1 | 1,085 | 250 | 173 | 273 | 102.4–104.5 | 134.3–193.8 |
| seastar-1-8-2 | 1,115 | 258 | 225 | 342 | 104.1–105.1 | 136.2–281.7 |

The two four-owner synchronous runs at budget eight were slowest in seconds eleven and ten. Both expiry deadlines were in seconds two and six. In those two deadline windows the asynchronous runs measured 108–186 µs GET P99 versus 199–353 µs for the synchronous runs. These are whole seconds. Changes elsewhere in the trial are too large to infer causality from whole-run P99.

At budget one on four owners, the second async run refused 53 first attempts during the skewed replacement burst. Its worst foreground window was second four, between the loaded bursts. The first single-owner native async run at budget eight built up **27,878 outstanding requests** by 12 seconds. Both TTL rounds had finished by 5.41 seconds. Backlog was zero after second seven, rose to 2,166 after second eight, and took 1.70 seconds beyond the scheduled end to clear. The GET P99 for the run reached 2.22 seconds. The client can wait on a previous reply before dispatching its next request. The largest dispatch delays do not identify which part of the system first fell behind.

The two completed Seastar async runs measured 277.5 µs and 168.0 ms GET P99. The first completed synchronous Seastar run measured 2.60 seconds and ended 37,930 requests behind. Both implementations saw long delays. The native runtime stays the default.

All 16 completed trials eventually finished their 3,072,000 foreground commands, with no foreground refusals. Five trials met the GET P99 target of less than 250 µs and accepted every first replacement attempt. Three of those five used asynchronous expiry. On restart after explicit retries, native recovery checked 262,144 live values and 17,280 absent keys. Counts exclude the setup failure.

The [archived trials](results/docker-expiry-pairs.jsonl) include all miss samples, per-owner counters, pipeline submission and reply times, latency windows, page counts and recovery checks. The [validator](../ci/expiry_report.py) reconciles the owner counters with all three bursts, compares actual tombstone bytes to completed publications, checks the scheduled operations and accounts for every replacement refusal and retry. The [timing control](client-pacing.md#timing-without-towerdb) previously observed stalls in this virtualized environment without database activity. A repeat on physical storage with a remote client is still needed.

## Ordering and recovery

The [virtual-clock tests](../tests/reactor.cpp) hold candidate reads open while independent GETs complete, roll wall time backward, vary completion order, detach a queued writer, and check counts and dependent reads across both barriers. They cover cached records, a failed read, a corrupted record, a truncated completion and all eight submission and completion failures in a one-page publication. A second test starts with 512 TTL records, replaces all of them three times during cleaning and replays every value and deadline after each wave. It forces wraparound with budgets one and eight.

The [power-loss simulator](../tests/crash.cpp) moves four live TTL records, expires eight together between cleaner slices, replaces one, and resumes cleaning. It interrupted candidate reads, data writes, flushes, descriptor writes and later cleaning under nine persisted-prefix choices. All **279 interrupted runs** preserved the witness and recovered the original group or all its tombstones, accounting for the later replacement. All **63 cuts after acknowledgment** preserved the new value. The synchronous 32-key test also passed its 117 cuts. These are simulated failures.

The [four export runs](results/docker-routing-async.txt) repeat the [routing recovery protocol](route-capacity.md#expired-keys-and-replacement-writes) with budget eight and async expiry on four SPDK owners. Each intentionally refused 60 inserts at the mean key limit. Reopening at the peak or with 64 extra slots let all 512 replacements succeed on the first attempt. After SIGKILL the export wrote and unmapped zero bytes on the source. With async expiry off, both the original namespace and restored files returned all 4,608 expected values and 512 expected misses in every run. The SPDK target remained powered.

## Reproduce

Use the [Seastar fixture](runtime.md#reproduce) with at least twelve logical CPUs. Its test namespace is disposable. Reserve the VM for the comparison and keep other builds and tests idle.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh expiry-pairs
python3 -B ci/expiry_report.py --paired "$out" --save "$out/expiry-pairs.jsonl"
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh expiry-restore
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh expiry-delay
python3 -B ci/expiry_report.py --delay "$out" --save "$out/expiry-delay.jsonl"
python3 -B ci/expiry_report.py --delay docs/results/docker-expiry-delay.jsonl
python3 -B ci/expiry_report.py --paired docs/results/docker-expiry-pairs.jsonl
python3 -B tests/expiry_results.py
ctest --test-dir build --output-on-failure -R '^(reactor|crash|route_capacity|expiry_results)$'
```
