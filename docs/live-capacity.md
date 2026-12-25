# Verifying live records across a restart

To apply 85/15 traffic to a completed checkpointed population and verify the resulting values and expiries after restart, use the [live workload procedure](live-churn.md).

Use the [native verifier](verification.md) for an optional parallel scan of a completed load or the committed prefix before resuming. The unfinished chunk always uses the original reconciliation path.

Current verification and interrupted-load reconciliation check PTTL alongside GET. All populated IDs must be persistent. A correct 8 KiB payload with a future expiry fails the check before it can count toward a resumed chunk. The [regression tests](../tests/live_range.py) cover a checkpointed prefix, the uncertain suffix and ID 99,999,999,999. Earlier throughput and restart numbers below used the original byte checks.

The [interrupted million-key load](#one-million-full-values) reopened four file-backed NVMe/TCP targets twice and verified every value.

The [four-controller follow-up](nvme-set.md#live-capacity) repeated the same check at eight times the storage capacity. It verified 522,404 values across two separate loads.

**Both loads stopped at exactly the key limit predicted for the busiest owner.** The server reopened after process loss and returned all 65,133 acknowledged values across the two runs. Each run also tried one extra key. The server refused it even with free positions on other owners. Both refused keys were absent after restart.

Each run used a separate 512 MiB RAM-backed SPDK NVMe/TCP namespace in one Linux ARM64 VM. The first population starts at ID 0. The second ends at ID 99,999,999,999. These [measurements](results/docker-live-capacity.jsonl) cover only the two ranges below. The largest live population here is **32,687 records**. The [100B scan](route-capacity.md) counted the routes of the entire population.

| Accepted ID range, inclusive | Keys on owners 0 / 1 / 2 / 3 | Verified | Spare positions | Refused ID | Owner at limit |
|---|---|---:|---:|---:|---:|
| 0 through 32,686 | 8,151 / 8,169 / 8,190 / 8,177 | 32,687 | 73 | 32,687 | 2 |
| 99,999,967,554 through 99,999,999,999 | 8,190 / 7,971 / 8,125 / 8,160 | 32,446 | 314 | 99,999,967,553 | 0 |

## How to read the result

The [trial](../ci/live_trial.py) finds the longest prefix or suffix that fits using an independent Python hash, then runs the production [routing scan](../tools/route_counts.cpp) over that range. Four native owners use CPUs 2, 4, 6 and 8. Each has 8,190 key positions and 32,768 pages. With the circular log's 75% trigger, the [sizing formula](route-capacity.md#initial-load-sizing) leaves room for 24,570 live pages on the busiest owner. Each value takes three pages. The next data page would reach the trigger. Neither load started a cleaning pass.

The authenticated loopback client used four workers. Each sent up to 16 independent SET NX commands per pipeline. A fresh seed determines a distinct 8 KiB payload for every eight-byte little-endian key. Across both runs the client checked **533,569,536 value bytes**. The server wrote three data pages and one commit page per key, plus one initialization page per owner. The [test](../tests/route_capacity.py) checks the page counts, key distribution, rejected neighbors and generation totals against the saved runs.

After the final deliberate refusal the test sent SIGKILL to the server. The RAM namespace stayed online. On reopen the client checked the count, every value byte and the missing neighbor. The generation totals were unchanged. The load and verification timers include client payload generation. Reopen includes starting a process, waiting for the listener, authenticating and reading server information. These are capacity checks. They use no scheduled 85/15 arrivals and make no p99 or power-loss claim.

## Run the RAM test

Use the [allocator image](allocator.md#reproduce) on an isolated Linux Docker VM with at least twelve guest CPUs. No host storage device is attached.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash /src/ci/stall.sh live-capacity
cat "$out"/live-capacity-{low,high}/result
```

## Load and check a private test server

Use a fresh, isolated durable server with [mutual TLS and Redis AUTH](network.md), a trusted client running Python with redis-py and an independent directory for the witness file. Set TOWER_PASSWORD in the client environment. The certificate directory must contain server-ca.crt, client.crt and client.key. The host must match the certificate. Keep all other writers out for the entire drill.

For example, use the same four-owner geometry as above and a new path on the client. The load command writes data and requires an empty database.

```sh
python3 -B tools/live_capacity.py load "$run/ids.json" "$host" "$port" "$certs" \
  --first 99999967554 --count 32446 --workers 4
```

Check for successful exit, retain the witness, restart the server on the same storage with the original geometry, then run the read-only verification.

```sh
python3 -B tools/live_capacity.py verify "$run/ids.json" "$host" "$port" "$certs" --workers 4
```

The [client](../tools/live_capacity.py) uses a fixed number of workers and 16 requests per batch. It can describe an entire 100B range without allocating an array per key. A new witness stores the range, version of the generator and a random seed only after every SET succeeds and the final key count matches. Verification reads the entire recorded range. The [controls](../tests/live_range.py) exercise a wrong seed, a changed final byte, a missing key and a refused write. The [TLS test](../tests/tls.py) separately exercises the command line with ephemeral credentials.

A failed load with the original JSON witness can leave a partially populated server. Preserve the logs and use a new disposable target and witness for a fresh trial. For long loads use a resumable journal from the start.

## Checking a planned population against the live server

The optional `--routes` argument uses the [same sizing calculation](../tools/capacity_plan.py) as the [100 billion ID report](route-capacity.md). It requires a circular log and the matching ID histogram. Use dedicated, fresh slices so that old data does not occupy space. For example, generate the last 16,384 IDs, load them on a private four-owner server and check them again after a restart.

```sh
./build/route_counts 99999983616 16384 4 > "$run/routes.json"
python3 -B tools/live_capacity.py load "$run/ids.db" "$host" "$port" "$certs" \
  --first 99999983616 --count 16384 --checkpoint-keys 1024 --msetnx \
  --routes "$run/routes.json"
# Restart towerd on the original storage without initialization.
python3 -B tools/live_capacity.py verify "$run/ids.db" "$host" "$port" "$certs" \
  --routes "$run/routes.json"
```

Repeat `--routes` on resume and verification. Use the same histogram from a trusted source at each step. Before sending records, the loader checks the ID range, the busiest owner's key limit and the pages required to stay below automatic cleaning at the configured trigger. It uses three pages per full-size record. After a successful pass the client compares each owner's key count to the prediction. Verification still reads and compares every value. This check covers the initial load. Allow additional room for churn, expiration and growth.

For an NVMe set the loader also checks that the controller count divides the owner count and that all physical pages reconcile with the logical size and reservation. It saves those counts as `routing.nvme_set` and checks them again after the load or verification. A [rotated layout](rotated-set.md) needs 512 additional pages per owner. Use the [set calculator](route-capacity.md#physical-capacity-of-controller-sets) to size each namespace.

The [Linux SPDK test](../ci/route_preflight.py) started four file-backed NVMe/TCP controllers with 4,154 key positions and 16,624 pages each. On this server, the saved [100 billion ID histogram](results/routes-100b.json) caused the loader to exit before creating a journal or changing any controller I/O counters. For the smaller range above, all 16,384 conditional inserts succeeded without cleaning. After killing the server and storage target and reopening both, the client verified 134,217,728 payload bytes over mutual TLS. The counts matched **4,105 / 4,010 / 4,115 / 4,154** in order. Recovery recorded no writes.

The [recorded runs](results/docker-set-preflight.jsonl) cover both layouts. With `--rotated` the test first offered the same 16,624 physical pages to the rotated server. Only 16,112 logical pages remained and the loader stopped before creating its journal or issuing inserts. With 17,136 physical pages on each controller, all 16,384 values survived the restart. This is the minimum for this population, trigger and four-way split.

The [file tests](../tests/live_range.py) cover the wrong range, mean-sized key limit, a slice one page short and a successful interrupted resume. The [full-scale arithmetic test](../tests/route_capacity.py) also moves one count between owners while preserving the total and checks that validation fails. This protects the population test against inconsistent reports. A valid plan alone cannot establish live capacity.

When the server enables [`--reclaim-headroom`](headroom.md), the routed load also predicts `expected_trigger_pages` for each owner. The final check requires the same setting, three indexed pages per key and a matching automatic threshold. The accepted minimum slice size still comes from the configured fixed percentage.

## Resumable initial loads

For a client interruption during **verification**, use a separate [scan journal](operations.md#resuming-a-recovery-scan). The load checkpoint below tracks writes. A scan journal tracks reads on one read-only server start. After churn, keep the original witness and log and use `live_churn.py verify` or `verify-cut` with the scan journal.

Use the same isolated durable fixture as above. Keep the journal on the independent client and let only one loader access the test database. Set `--checkpoint-keys` from 1 through 1,048,576 to choose how much progress to record per commit. Use `--progress` on a checkpointed load or resume to log each committed cursor to standard error. The filename extension has no effect. This example uses the last million IDs in the 100B range. Size storage and the per-owner key limit for the entire range before starting.

```sh
python3 -B tools/live_capacity.py load "$run/ids.db" "$host" "$port" "$certs" \
  --first 99999000000 --count 1000000 --workers 8 --checkpoint-keys 65536 --progress
```

If interrupted, let earlier client requests settle. If the server stopped, reopen the same storage with the original configuration. Use the original journal and keep SQLite side files together. Do not initialize a new database or remove a journal file to bypass a refusal.

```sh
python3 -B tools/live_capacity.py resume "$run/ids.db" "$host" "$port" "$certs" --workers 8
```

After a successful load or resume, restart the server and verify the full population. The read-only verification command accepts both formats.

```sh
python3 -B tools/live_capacity.py verify "$run/ids.db" "$host" "$port" "$certs" --workers 8
```

The [SQLite journal](../tools/capacity_journal.py) uses an exclusive writer lock and full synchronization. The loader persists a random seed and a checksummed range before writing data. It advances the cursor after every SET NX in a chunk has succeeded and DBSIZE agrees. There is one progress row regardless of population. The database server and the client journal commit independently.

On resume the client reads and compares every byte of the completed prefix before sending any writes. This can take as long as a full verification late in a large load. It then reconciles the unfinished chunk, where workers may have finished out of order. An existing value must match the expected bytes. The client checks that the verified prefix and these matches account for every key on the server. It then uses SET NX only for missing IDs. Memory for the presence map is at most 1 MiB in addition to the worker pipelines. An incomplete journal cannot pass verification. After a successful load, `resume` refuses to write again.

A missing write from the unfinished chunk may be reissued. A successful resume proves final population, with no individual durability claim for that chunk. Use the [per-write witness](../tools/powercheck.py) to check acknowledged writes across power loss. A full single-node result still requires enough RAM and storage, a complete load and restart, and sustained updates under the workload.

### Conditional batches

For a journaled load, add `--msetnx` to either `load` or `resume` against a server supporting [MSETNX](server.md#atomic-conditional-inserts). The default still sends separate SET NX requests. Verification always reads the individual values.

```sh
python3 -B tools/live_capacity.py load "$run/grouped.db" "$host" "$port" "$certs" \
  --first 99999000000 --count 1000000 --workers 8 --checkpoint-keys 65536 --progress --msetnx
```

Each worker uses the shard count from INFO and the key hash to buffer up to seven IDs per owner. Eight 8 KiB payloads alone fill the entire frame limit. The worker pipelines at most two complete commands at a time and sends each owner's remainder before the chunk checkpoint. The final report lists acknowledged commands by owner in `msetnx_by_owner`. The loader requires an isolated, initially empty server with a fixed set of owners. Each command is atomic. Commands in the same pipeline can succeed or fail independently.

A conflict, error or incomplete response stops the load before advancing the cursor. Resume checks the completed prefix, locates any successful groups in the unfinished chunk and validates their bytes before inserting missing IDs. The [interruption test](../tests/live_range.py) kills the loader after the database applied a pipeline and before the loader consumes its replies. It reopens two owners with a different worker count, resumes the load, kills the server and checks every value. It also checks a conflicting seventh key and independently routes groups for five owner counts through 64.

If a grouped pipeline raises a Redis or operating system error, the loader prints `unconfirmed MSETNX pipeline` and a JSON record. It identifies the first worker to report the failure, the chunk bounds, confirmations by that worker in this chunk, time spent in the call, the error class and up to two groups of seven IDs with their owner numbers. A lost reply leaves the outcome uncertain. Other workers may also have outstanding writes. Use `resume` with the same journal so the loader reconciles the entire chunk. The diagnostic omits the driver's error text, payloads and seed.

The [lost-reply test](../tests/live_range.py) simulates a timeout after the server applied two commands. The journal still covered 65 keys, the server held 93 and the report identified both groups of seven. After a server kill and restart, `resume` found all 28 entries beyond the checkpoint, wrote the missing 120 and verified all 213 values.

For an asynchronous durable ring server, add [`--coalesce-mset`](mset-runs.md) on the server to combine adjacent data writes within an MSETNX. The loader still uses `--msetnx`. The [interrupted test](mset-runs.md#interrupting-a-load) reused 32,844 keys beyond the last completed checkpoint, filled only the holes and checked all 262,144 records after another restart.

### Measuring conditional inserts

The [four loads](results/docker-conditional-inserts.jsonl) used the same server binary, seed, eight workers, 16,384 distinct IDs ending at 99,999,999,999 and a 4,096-key journal checkpoint. All values were 8 KiB. Each pass initialized four new 128 MiB file-backed SPDK namespaces on one Linux VM. The control client checked the empty database. The timed client began with a fresh journal at position zero and used the resume command to preserve an identical seed. Both commands required durable publication over mutual TLS and Redis AUTH. After each load, the [runner](../ci/insert_trial.py) killed the server and storage target, reopened the images and checked all 134,217,728 payload bytes.

| Insert | Load s | Keys/s | Commits | Controller bytes | Verify s |
|---|---:|---:|---:|---:|---:|
| SET NX | 13.214 | 1,240 | 16,384 | 268,451,840 | 1.070 |
| MSETNX | 4.514 | 3,630 | 2,398 | 211,165,184 | 1.062 |
| MSETNX | 4.104 | 3,992 | 2,398 | 211,165,184 | 1.050 |
| SET NX | 11.158 | 1,468 | 16,384 | 268,451,840 | 1.086 |

**The grouped loader ran 2.93× and 2.72× as fast in the two pairs.** Its 2,398 commits split 602, 585, 603 and 608 across owners. Both loaders wrote 49,152 data pages. Sharing publications saved 13,986 descriptor writes, reducing controller bytes by 21.3%. The table includes the four initialization pages in controller bytes and excludes initialization from the commit count. There were no refusals, cleaning passes or writes during verification.

Load time includes payload generation, grouping, pipelining and journal commits. SET NX pipelines up to 16 commands. MSETNX pipelines up to two commands of seven values each. The comparison measures both loader strategies as implemented. It does not isolate a protocol cost, measure NAND wear, or predict p99 during the 85/15 workload. See the [100B write-volume model](route-capacity.md#initial-write-volume-with-conditional-batches) for the effect on initial writes versus required storage.

To reproduce with the [allocator image](allocator.md#reproduce), use a disposable Docker VM with at least twelve CPUs.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j3 --target route_counts towerd
    python3 -B /src/ci/insert_trial.py /out/conditional-inserts.jsonl'
python3 -B ci/insert_report.py "$out/conditional-inserts.jsonl"
```

## Interrupting a load on four controllers

The [recovery drill](../ci/resume_capacity.py) puts each SPDK NVMe/TCP namespace on a different disposable file in a Linux Docker container. Four pinned storage owners publish durable SET NX commands through the circular log with the standard 75% cleaning trigger. Eight client workers connect over verified native TLS with Redis AUTH. Keys are little-endian 64-bit IDs, values are 8 KiB and each owner's log has room to stay below the trigger. There are no scheduled 85/15 arrivals in this test.

1. Initialize a new store. Kill the client midway through the second chunk. Let the server drain admitted requests and capture the cursor and outstanding population. Kill both TowerDB and the NVMe/TCP target.
2. Start a new target process with the original files, controller serials and namespace identifiers. Reopen TowerDB and resume from the client journal. Check the owner counts, kill the server and kill the target again.
3. Start both processes again. Use the independent client to verify the entire range and capture page writes and commit generations. The verification stage must issue no storage writes.

The first small rehearsal stopped at the first recovery. The target assigned fresh namespace identifiers to existing files. TowerDB refused to open the changed set. The test now assigns stable UUID, NGUID and EUI-64 values per file for the duration of a run. With that fix, a 16,384-key rehearsal restarted from 6,169 stored values and a 4,096-key cursor and passed both recoveries.

The [small trial](results/docker-resume-small.json) includes a client kill and drain in the first time measurement. RSS is sampled on the database process. The SPDK target and client have their own memory. Open time includes server startup, TLS and authentication.

| Stage | Keys on open | Keys at end | Journal keys | Open s | Client s | Server RSS MiB at end | Device bytes written |
|---|---:|---:|---:|---:|---:|---:|---:|
| load | 0 | 6,169 | 4,096 | 0.723 | 4.507 | 32.5 | 101,089,280 |
| resume | 6,169 | 16,384 | 16,384 | 0.440 | 7.817 | 32.0 | 167,362,560 |
| verify | 16,384 | 16,384 | 16,384 | 1.194 | 1.071 | 31.4 | 0 |

The [tests](../tests/route_capacity.py) independently hash each ID, bound the interrupted per-owner distribution by both chunk boundaries and reconcile [per-controller counters](../ci/resume_report.py) against the new records on each owner. A fresh owner writes one initialization page. Every key writes three data pages plus one commit page. Rewriting a partial chunk would change the totals. Counts exclude controller internals and host filesystem overhead.

The [file-backed regression test](../tests/live_range.py) interrupts the loader after the database applies a pipeline and before the loader consumes its replies. It exercises missing and changed values, holes left by parallel workers, keys outside the active chunk, refusal, a corrupted cursor, a competing loader and a checkpoint near 100 billion. That last check covers the cursor's integer width only.

### Incomplete million-key pilot

The [first million-key attempt](results/docker-resume-timeout.json) interrupted the client at 98,316 records with 65,536 in the journal. Both services restarted. During the resume phase the last completed cursor was **786,432**. A five-second socket read timed out. The original fixture cleaned up the temporary images on exit, so the exact outstanding set and the cause of the delay are unknown. This run has no final verification and does not count as a successful population test. The retry used a retained volume and an explicit 60-second socket timeout for capacity operations. The default remains five seconds. Neither setting changes the server's durability barriers or the latency benchmark.

### One million full values

Use this result for a workload with 8 KiB values throughout. A [separate mixed-size test](packed-capacity.md) verified 4,194,304 live 256-byte keys after each of two restarts. It used 236 bytes per value on average.

After the [incomplete pilot](#incomplete-million-key-pilot), the [million-key retry](results/docker-resume-million.json) used IDs 99,999,000,000 through 99,999,999,999, retained controller files on a private Docker volume and used a 60-second socket timeout. It verified **8,192,000,000 payload bytes** after the second restart. Owners 0 through 3 held 249,708, 249,292, 249,970, 251,030 records respectively. Each namespace had 4 GiB. Both the four controller files and client journal were on the same VM. Killing both services left the OS, VM and physical storage powered.

| Stage | Keys on open | Keys at end | Journal keys | Open s | Client s | Server RSS MiB at end | Device bytes written |
|---|---:|---:|---:|---:|---:|---:|---:|
| load | 0 | 98,318 | 65,536 | 16.597 | 202.732 | 47.0 | 1,610,858,496 |
| resume | 98,318 | 1,000,000 | 1,000,000 | 9.345 | 1,766.481 | 54.9 | 14,773,157,888 |
| verify | 1,000,000 | 1,000,000 | 1,000,000 | 93.642 | 59.294 | 46.2 | 0 |

The loader had recorded 65,536 keys when it stopped. The database held 98,318. The resume pass checked the prefix and reused all 32,782 additional matching values. It wrote the remaining 901,682 keys. The controllers reported 16,384,016,384 bytes written, exactly four pages per record plus four initialization pages. The final verification wrote zero pages. No cleaning or refusal occurred.

Opening the populated server took 93.642 seconds including startup and authentication. The client took 59.294 seconds to read and compare every value. These times describe this file-backed recovery test. They do not measure physical PCIe latency or steady-state throughput. The population is **0.001%** of the 100B target. At that scale a test must also account for the hardware failure domains, measured memory use, free space and sustained updates.

### Comparing recovery reads

The [small comparison](results/docker-replay-small.jsonl) opened the same 16,384 full values on four file-backed SPDK controllers four times. Each process started with an empty index. The [original server](https://github.com/nphase/towerdb/commit/ae55da2fcd9e3a81a537b70ed8eea10088a0f6e2) read the first page of each extent, then its continuation. The [new scan](storage.md#bounded-recovery-reads) used up to 32 consecutive pages per transfer. Both read exactly the same number of bytes. **Read commands fell by 95.3%.** A separate load was active on the same VM during this pilot. The large difference between the two original open times makes these timings unsuitable for predicting recovery time.

| Scan | Open s | Read commands | Bytes read | Verify s | Bytes written |
|---|---:|---:|---:|---:|---:|
| Original | 3.231 | 32,784 | 201,392,128 | 3.516 | 0 |
| Read ahead | 0.433 | 1,553 | 201,392,128 | 2.450 | 0 |
| Read ahead | 0.530 | 1,553 | 201,392,128 | 2.466 | 0 |
| Original | 13.302 | 32,784 | 201,392,128 | 2.097 | 0 |

Open time includes starting TowerDB, connecting with mutual TLS, authenticating and reading server information. Each run starts a fresh target before the clock begins. The [report](../ci/replay_report.py) subtracts each target's counters immediately before server launch from the counters after open, before verifying any values. The target itself read ten pages in three commands per controller before each launch. TowerDB read both descriptors twice per owner, once for preflight and once for recovery. Each value occupied three pages. Verification separately read and checked all 134,217,728 payload bytes after each open. The server and target were then killed. The host OS and storage remained powered.

### Million-record recovery comparison

A [second million-key load](results/docker-replay-load.json) used a fresh seed and the original server. The first interruption left 98,340 committed records and 65,536 keys in the client journal. Resume validated the prefix, reused the other 32,804 matching values and added 901,660 missing records. Both services restarted before the first full readback. The pilot and software tests overlapped part of this initial load. Its timing is separate from the paired comparison.

| Stage | Keys on open | Keys at end | Journal keys | Open s | Client s | Server RSS MiB at end | Device bytes written |
|---|---:|---:|---:|---:|---:|---:|---:|
| load | 0 | 98,340 | 65,536 | 16.613 | 75.425 | 47.2 | 1,611,218,944 |
| resume | 98,340 | 1,000,000 | 1,000,000 | 8.647 | 1,467.079 | 52.5 | 14,772,797,440 |
| verify | 1,000,000 | 1,000,000 | 1,000,000 | 95.862 | 59.453 | 46.2 | 0 |

The [four timed opens](results/docker-replay-million.jsonl) then reused this exact population, alternating the order of the two executables between pairs. Both executables match the digests from the small comparison. Each pass started a new target and a new database process. No other TowerDB benchmark ran alongside these four passes.

| Scan | Open s | Read commands | Bytes read | Verify s | Bytes written |
|---|---:|---:|---:|---:|---:|
| Original | 78.346 | 2,000,016 | 12,288,065,536 | 59.135 | 0 |
| Read ahead | 19.097 | 93,769 | 12,288,065,536 | 58.818 | 0 |
| Read ahead | 16.968 | 93,769 | 12,288,065,536 | 57.939 | 0 |
| Original | 71.931 | 2,000,016 | 12,288,065,536 | 57.382 | 0 |

**Open time fell by 75.6% and 76.4% in the two pairs.** The [32-page scan](storage.md#bounded-recovery-reads) reduced commands by 95.3%. Each owner read its two descriptor pages twice and three pages per key. A final short transfer per owner accounts for rounding up to the next command. There were no extra collision reads in this population. The client verified all 8,192,000,000 bytes after each open, using individual GETs. Verification took a similar time on both paths.

These results describe a single Linux VM with file-backed targets and no host reboot. Physical NVMe latency, device caches after a power cycle and workloads with repeated overwrites can change recovery time. Both paths still read the entire committed log. The [reproduction procedure](#repeat-the-recovery-comparison) requires a completed journal.

A [separate recovery comparison](replay-depth.md) kept each read at 32 pages and varied the number outstanding per owner. It included a 196,608-key population with rotating descriptors and smaller single-owner comparisons between the native and Seastar runtimes. It did not repeat the million-record comparison above.

### Restarting the loader from a new container

In a separate 16,384-key test the [first container](results/docker-resume-stop.json) stopped with 4,096 keys journaled and 6,158 on the target. A [new container](results/docker-resume-continued.json) opened the retained volume with fresh TLS credentials. It reused 2,062 values beyond the checkpoint, wrote the missing 10,226, restarted both services and verified the population. The table combines both invocations. Each controller starts with fresh counters.

| Stage | Keys on open | Keys at end | Journal keys | Open s | Client s | Server RSS MiB at end | Device bytes written |
|---|---:|---:|---:|---:|---:|---:|---:|
| load | 0 | 6,158 | 4,096 | 0.730 | 5.085 | 32.5 | 100,909,056 |
| resume | 6,158 | 16,384 | 16,384 | 0.721 | 8.596 | 32.2 | 167,542,784 |
| verify | 16,384 | 16,384 | 16,384 | 0.923 | 1.096 | 31.4 | 0 |

A [third container](results/docker-resume-verified.json) opened the completed journal. It verified all 134,217,728 payload bytes with zero writes on every controller. The regression test compares the journal cursor, owner populations and generation counts across process boundaries and checks all writes against the number of new records.

### Reproduce the interruption

Use the [allocator image](allocator.md#reproduce) with twelve allowed CPUs, a new output directory and adequate space on both the Docker VM and its backing filesystem. The small test uses four 128 MiB files. Adding `--million` to the last Python command allocates four 4 GiB files. The container has no external network or physical device access. The example below discards the files when the test ends. Only the measurement report and build directory remain under the output directory.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j4 --target route_counts towerd
    python3 -B /src/ci/resume_capacity.py /out/measurement.json'
python3 -B ci/resume_report.py "$out/measurement.json"
```

### Keeping the images across a harness failure

For longer tests use a fresh, private volume. Keep the volume name and output directory off the container. The following uses the build from the preceding example. Run only one instance per scratch directory. The harness keeps the controller files, identifiers and SQLite journal on the volume. It creates fresh temporary TLS credentials on each invocation.

```sh
volume=$(docker volume create)
printf '%s\n' "$volume"
run_capacity_drill() {
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -v "$volume:/vol" \
      -w /out/build towerdb-allocator bash -ec '
        export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
        export PATH=/opt/spdk/scripts:$PATH
        python3 -B /src/ci/resume_capacity.py "$@"' drill "$@"
}
run_capacity_drill /out/stopped.json --scratch /vol/short --interrupt-only
run_capacity_drill /out/continued.json --scratch /vol/short --recover
python3 -B ci/resume_report.py "$out/continued.json"
```

The first command deliberately leaves an incomplete report. The second starts new server and target processes on the original files. It checks the geometry and journal, skips initialization, resumes the load if needed and verifies the entire dataset. A continuation report accounts for device writes since the new process started. Keep the earlier report for the preceding work.

For a fresh large test with adequate free space, use `run_capacity_drill /out/full.json --million --scratch /vol/large --socket-timeout 60`. If the harness stops after creating a valid journal, preserve the logs and investigate the cause first. With all prior processes stopped, use `run_capacity_drill /out/retry.json --million --scratch /vol/large --socket-timeout 60 --recover`. Always use a new report filename. Verification on a completed journal does not issue SETs. Keep credentials and test data private and remove only the dedicated test volume after checking the evidence.

### Repeat the recovery comparison

Use the completed `short` images and the `out` directory from the preceding example. Build the [earlier revision](https://github.com/nphase/towerdb/commit/ae55da2fcd9e3a81a537b70ed8eea10088a0f6e2) in a separate directory. Keep both binaries, controller files and the journal unchanged throughout the four runs.

```sh
mkdir "$out/source"
git archive ae55da2fcd9e3a81a537b70ed8eea10088a0f6e2 CMakeLists.txt tests tools src ci deploy |
    tar -xf - -C "$out/source"
docker run --rm --network none -v "$out/source:/src:ro" -v "$out:/out" -w /out/base \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j4 --target route_counts towerd'
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -v "$volume:/vol" \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    for pair in 1-base 2-build 3-build 4-base; do
      cd "/out/${pair#*-}"
      python3 -B /src/ci/resume_capacity.py "/out/control-$pair.json" \
        --scratch /vol/short --socket-timeout 60 --verify-only
    done'
cat "$out"/control-*.json > "$out/control.jsonl"
python3 -B ci/replay_report.py "$out/control.jsonl"
```

The `--verify-only` option requires a completed journal. It refuses to initialize or resume a partial load. It records a digest of the seed, cursor and ordered namespace identities, a digest of the executable and a fresh run identifier. The [checks](../tests/route_capacity.py) reject repeated runs, changes to the population or binary within a pair, unexpected read totals, writes and incomplete value checks. For the larger fixture use `--million --scratch /vol/large` in the loop with fresh output filenames.
