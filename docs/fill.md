# Maximum records under sustained checkpoint pressure

**At 84.4% live bank occupancy the server refused 66,368 of 231,024 scheduled writes (28.7%).** Three runs had GET P99 below 250 µs, but all three refused over 7,600 SETs each. No run at either fill level achieved that latency with all writes accepted. Treat the results as a headroom limit on this local setup.

## Test design

The [fixture](../ci/fill_trial.py) creates a fresh 64 MiB RAM-backed SPDK NVMe/TCP target per run in the Linux ARM64 VM. One native reactor on CPU 2 serves authenticated loopback clients on CPUs 10–11. The target uses CPU 1. The server has an 8,192-key limit, no page cache, asynchronous durable data writes, two flushes, depth eight, a group limit of one, work budgets and asynchronous checkpoint reads. The default mirror mode copies all updates. [Deferred mirroring](mirrors.md) leaves unplanned slots to the source scan. Empty slot skipping and asynchronous overwrite probes stay off.

The target has two commit pages and two banks of 8,191 pages each. An 8,468-byte record contains a 256-byte binary key, an 8 KiB value and 20 bytes of metadata. Each consumes three 4 KiB pages. The 1,536- and 2,304-key populations occupy 4,608 and 6,912 pages for one live copy. The percentages refer to one bank. They exclude superseded records and the second bank required during cleaning.

Each block runs full, deferred, deferred and full. The 16 connections issue 192,000 scheduled operations over 12 seconds, including 163,122 reads and 28,878 overwrites. Uniform and hot runs share the operation stream. Hot directs 90% to 128 keys. Every GET checks its complete value. Overwrites use the same deterministic bytes for each key. The server is killed after INFO and every key is checked on reopening. This detects missing keys and bad data. Identical versions cannot establish the latest acknowledged write on their own. Use the [versioned recovery tests](probes.md#correctness) and [acknowledgment ledger](operations.md#independent-acknowledgment-ledger) for that question.

The [client](../tools/latency.cpp) accepts `--capacity` before authentication options and requires 8,192-byte values. It reports refusals only for the exact TowerDB storage-capacity error during timed SETs. It never retries. Exit status 3 means the run completed with refusals. Status 0 means every request succeeded. An error on preload, GET, BUSY, a broken connection or any unexpected response invalidates the run. The ordinary benchmark still fails on any error. The [socket tests](../tests/fill_client.py) cover fragmented and malformed replies, early closure and a withheld response. A timed request failure now identifies the first failing lane, sequence number and operation, without echoing response bytes or authentication material. On plain TCP the client reports receive timeouts separately. TLS receive errors can have different causes. No failed attempt produces aggregate results.

## Measurements

Time columns are scheduled-arrival percentiles in µs for successful commands. In window counts successful replies by the deadline. Good ops/s includes drain and excludes refused SETs. Server CPU per attempted operation includes preload. Each run checked both the logical write volume and the count of successful publications independently of error replies.

| Case | GET P99 | GET P99.9 | SET P99 | SET OK | Refused | In window | Good ops/s | CPU µs/attempt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1536-uniform-full-1 | 497.7 | 10,780.7 | 841.7 | 28,878 | 0 | 192,000 | 16,000 | 50.22 |
| 1536-uniform-defer-1 | 274.9 | 569.3 | 465.4 | 28,878 | 0 | 191,999 | 16,000 | 50.27 |
| 1536-uniform-defer-2 | 310.3 | 8,994.8 | 494.1 | 28,878 | 0 | 191,998 | 16,000 | 50.58 |
| 1536-uniform-full-2 | 308.7 | 1,237.0 | 482.8 | 28,878 | 0 | 191,999 | 16,000 | 50.07 |
| 1536-hot-full-1 | 319.5 | 1,671.2 | 479.2 | 28,878 | 0 | 191,999 | 16,000 | 50.38 |
| 1536-hot-defer-1 | 293.4 | 3,084.3 | 482.8 | 28,878 | 0 | 191,999 | 16,000 | 49.81 |
| 1536-hot-defer-2 | 15,466.5 | 38,207.5 | 14,549.0 | 28,835 | 43 | 191,956 | 15,996 | 49.81 |
| 1536-hot-full-2 | 286.7 | 525.3 | 469.5 | 28,878 | 0 | 191,999 | 16,000 | 50.22 |
| 2304-uniform-full-1 | 297.0 | 669.7 | 522.8 | 20,660 | 8,218 | 183,781 | 15,315 | 55.22 |
| 2304-uniform-defer-1 | 228.1 | 451.6 | 400.9 | 21,147 | 7,731 | 184,269 | 15,356 | 55.02 |
| 2304-uniform-defer-2 | 7,798.8 | 46,268.4 | 412.2 | 21,028 | 7,850 | 184,149 | 15,346 | 55.07 |
| 2304-uniform-full-2 | 286.7 | 633.9 | 505.3 | 20,640 | 8,238 | 183,761 | 15,313 | 55.33 |
| 2304-hot-full-1 | 1,114.1 | 10,895.4 | 636.9 | 19,465 | 9,413 | 182,586 | 15,216 | 55.84 |
| 2304-hot-defer-1 | 229.4 | 525.3 | 413.7 | 21,215 | 7,663 | 184,335 | 15,361 | 54.97 |
| 2304-hot-defer-2 | 246.3 | 760.8 | 411.1 | 21,214 | 7,664 | 184,335 | 15,361 | 55.12 |
| 2304-hot-full-2 | 35,258.4 | 54,984.7 | 625.7 | 19,287 | 9,591 | 182,409 | 15,201 | 55.84 |

| Case | Switches | Aborts | Min free pages | SETs left | Mirrored | Deferred | Shadow pages | Total pages written | WA |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1536-uniform-full-1 | 45 | 0 | 454 | 151 | 12,164 | 0 | 226,551 | 348,252 | 5.54 |
| 1536-uniform-defer-1 | 45 | 0 | 1,099 | 366 | 6,296 | 5,768 | 226,236 | 347,937 | 5.53 |
| 1536-uniform-defer-2 | 45 | 0 | 1,036 | 345 | 6,165 | 5,647 | 225,846 | 347,547 | 5.53 |
| 1536-uniform-full-2 | 45 | 0 | 1,006 | 335 | 12,219 | 0 | 227,085 | 348,786 | 5.55 |
| 1536-hot-full-1 | 48 | 0 | 1,042 | 347 | 13,078 | 0 | 248,943 | 370,647 | 5.89 |
| 1536-hot-defer-1 | 45 | 0 | 922 | 307 | 6,547 | 5,524 | 226,986 | 348,687 | 5.55 |
| 1536-hot-defer-2 | 45 | 0 | 1 | 0 | 6,470 | 5,584 | 226,761 | 348,290 | 5.55 |
| 1536-hot-full-2 | 48 | 0 | 1,009 | 336 | 12,867 | 0 | 248,373 | 370,077 | 5.89 |
| 2304-uniform-full-1 | 56 | 0 | 1 | 0 | 10,568 | 0 | 395,571 | 487,483 | 10.27 |
| 2304-uniform-defer-1 | 57 | 0 | 1 | 0 | 2,850 | 7,925 | 402,462 | 496,323 | 10.24 |
| 2304-uniform-defer-2 | 56 | 0 | 1 | 0 | 2,907 | 7,848 | 401,091 | 494,475 | 10.25 |
| 2304-uniform-full-2 | 56 | 0 | 1 | 0 | 10,559 | 0 | 395,649 | 487,481 | 10.28 |
| 2304-hot-full-1 | 58 | 0 | 1 | 0 | 9,972 | 0 | 415,593 | 502,727 | 11.17 |
| 2304-hot-defer-1 | 58 | 0 | 1 | 0 | 3,151 | 7,696 | 410,283 | 504,417 | 10.37 |
| 2304-hot-defer-2 | 58 | 0 | 1 | 0 | 3,152 | 7,699 | 410,277 | 504,407 | 10.37 |
| 2304-hot-full-2 | 57 | 0 | 1 | 0 | 9,799 | 0 | 412,728 | 499,149 | 11.18 |

Min free pages is the smallest source headroom at a successful switch. SETs left subtracts the one-page reserve for deletion, then divides the remainder by three. WA divides all engine page bytes written by the logical bytes of successful SETs, including preload. Each successful SET writes three data pages and one descriptor. Each bank switch adds a descriptor and the shadow writes include unfinished copies. The [analyzer](../ci/fill_report.py) balances these counters against published and retired pages. NAND write amplification and drive wear require physical measurements.

- The 16 trials completed 3,005,589 successful operations, 66,411 explicit refusals and 822 bank switches. All 30,720 keys checked after restart. No destination copy aborted and no command queue rejected work.
- At 56.3% live fill, one hot run reached the final reserved page and refused 43 SETs. The other seven accepted all writes. The aggregate engine write amplification was 5.63×.
- At 84.4%, all eight runs reached that reserve. Deferred mirroring reduced total refusals from 35,460 to 30,908 and aggregate amplification from 10.71× to 10.31×. This still leaves too little room to complete a copy under sustained writes.
- These measurements predate the separate server `storage_refusals` counter. They use verified client error replies. The existing `rejected_commands` field stayed zero throughout because it counts queue admission failures.

## Reproduce

Use the [SPDK image](nvme.md) with at least twelve visible CPUs. The script runs entirely on a disposable target inside the container.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh fill
python3 -B ci/fill_report.py "$out" --save "$out/summary.jsonl"
python3 -B ci/fill_report.py docs/results/docker-fill.jsonl
```

The [retained rows](results/docker-fill.jsonl) include successful and refused response distributions, stage totals, generations on recovery and per-run checkpoint accounting.
