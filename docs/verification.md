# Checking full values and expiry in one read

**Paired reads halved the bytes read from the four test controllers.** On 200,000 keys, the full check averaged 5.48 seconds with paired reads, 16.13 seconds with separate native reads and 19.98 seconds with the Python reference client. All three paths agreed on every owner's counts. These measurements cover verification after the server has reopened. They exclude server startup and offer no latency guarantee for live traffic.

| Initial keys | Python GET and PTTL | Native MGET and PTTL | Native paired | Surviving keys | Controller bytes per paired scan |
|---:|---:|---:|---:|---:|---:|
| [80,000](results/verification/80000/verified.json) | 7.157, 8.698 s | 5.889, 6.134 s | 2.126, 2.158 s | 79,775 | 980,275,200 |
| [200,000](results/verification/200000/verified.json) | 19.300, 20.662 s | 15.615, 16.650 s | 5.527, 5.441 s | 199,775 | 2,454,835,200 |

Each 8 KiB value occupies three 4 KiB pages with its record header and key. With caching off, the original TTL lookup reads those three pages again. [TOWER.MGETPTTL](server.md#reading-a-value-and-its-remaining-lifetime) uses the record returned by the owner's existing multi-key lookup for both the value and its remaining lifetime. On these two populations the controller totals were exactly six pages per survivor for separate reads and three for paired reads. This equality is specific to these images. A fingerprint collision can require extra probes.

For a stopped database, first run the [offline capacity check](offline-live.md). This preserves the initial occupancy and outstanding expiry evidence before the server begins recovery work.

The [mixed-width scanner](sparse-scan.md) also uses paired reads. It rebuilds the latest version from a sparse journal and checks all possible ordered prefixes for uncertain writes. An [optional scheduling experiment](paired-reads.md) lets independent GETs proceed while the server waits for storage. Stop writers for the complete scan in either mode.

## Using the checker

Keep the database idle throughout verification. Use the original owner mapping, a private copy of the journal, mutual TLS and `TOWER_PASSWORD`. Build the clients with OpenSSL. These commands assume the variables in the [capacity workload example](live-churn.md#run-on-a-dedicated-test-database).

```sh
cmake --build build --target live_verify latency

# Use only before starting mutations, on a complete initial population.
python3 -B tools/live_capacity.py verify "$run/ids.db" "$host" "$port" "$certs" \
  --workers 4 --native-verifier ./build/live_verify --paired-pttl

# Use after the scheduled run and a restart, with that run's sealed inputs.
python3 -B tools/live_churn.py verify "$run/ids.db" "$run/stream.txt" "$host" "$port" "$certs" \
  --workers 4 --native-verifier ./build/live_verify --paired-pttl
```

- Omit both options for the independent Python implementation. Keep only `--native-verifier ./build/live_verify` for servers without the paired command. A failed scan exits with an error. No automatic retry or downgrade occurs.
- On `live_capacity.py resume` the native verifier checks the committed prefix before any write. Python still reconciles the unfinished chunk, including holes and conflicts. Never resume an initial load after timed changes.
- On `live_churn.py run` use `--paired-pttl` alone for the eight-worker preflight. The stream records `paired_pttl=1`. This changes the untimed seed check. Scheduled GET and SET requests retain their original wire formats. Verification can independently select either read method.
- For a [sealed interruption](live-interruption.md) use `verify-cut` in place of `verify`. Only an unresolved SET can have two legal outcomes. The native scan skips those exact offsets, at most one per socket. Python reads each of them and compares the previous and attempted versions, including expiry. The skipped and resolved counts must agree on every owner. Uncertainty remains visible in the result.
- Both verification commands accept 1–64 workers. The native client uses a five-second socket I/O timeout. `live_capacity.py --socket-timeout` controls the Python connections. Set the worker count for available client CPUs, storage queues and connection slots. Start with four.

## Coverage and limits

The [native worker](../tools/live_verify.cpp) receives the seed through standard input. Each worker enumerates disjoint positions of the [write permutation](../tools/live_schedule.hpp). Its stride is coprime to the number of positions per lane. Each position maps to one ID even after repeated overwrites. The worker derives the final version, total visits and in-window visits from the recorded socket prefixes. It regenerates each surviving 8 KiB value and requires byte equality and PTTL −1. Expected expiries require null and PTTL −2. Each worker buffers at most seven expected values per owner. Memory for expected payloads scales with workers and owners, independent of population.

The Python path walks increasing IDs within each batch and inverts the permutation. Both paths retain the stream checks, expiry wait, exact population, per-owner counts and turnover test. The [encrypted restart tests](../tests/native_tls.py) compare complete reports except elapsed time after completed runs and interrupted runs. They also inject a changed last byte, a stale version and a correct payload with an unexpected expiry. [Schedule tests](../tests/churn.cpp) exercise wraps and selected positions at the 100 billion ID limit.

**Capacity remains open.** At 100 billion full-size values, a single full pass would transfer at least 819.2 TB of payload to the verifier. Even for a 72-hour scan alone that would require over 385,800 keys/s and 3.16 GB/s of payload. At three pages per surviving record it would also require about 4.74 GB/s of storage reads before extra probes. The paired checker measured about 36,500 keys/s at 200,000 keys. The 72-hour comparison is a sizing example. A full [wear test](validation.md) needs its own time budget.

## Test design

Both [80,000](results/verification/80000/stream.txt) and [200,000](results/verification/200000/stream.txt) workloads used the last IDs below 100 billion, four owners, 500 persistent mutual TLS connections and a window of 16 outstanding requests per owner. They scheduled 20,400 GETs and 3,600 durable SETs over eight seconds. The one Linux ARM64 guest ran the client, native server and a file-backed SPDK NVMe/TCP target. Neither population represents physical NVMe or a power cut.

After draining, the harness killed both processes and reopened the same four controller images. The initial Python scan took 7.59 and 21.12 seconds respectively. The server and target then stayed up for the six repeat scans in Python, native, paired, paired, native, Python order. Each scan used four workers on the same two client CPUs. TowerDB's value cache was disabled. Underlying caches and guest scheduling can affect timings. Each result must match the initial cold verification except for elapsed time. Controller counters must show no new writes during repeat scans.

The table uses `recovery_scan_ns`. This includes starting the native worker and checking the final population. It excludes Python CLI startup, stream parsing and waiting for the last timed writes to expire. The saved `elapsed_ns` includes all of those costs. The [replay test](../tests/verification_scans.py) reconstructs the expected versions and owner totals from the schedule and checks controller bytes. The original values and journal seed stay out of the repository.

## Why the 200,000-key run needed controls

The [original 200,000-key run](results/verification/200000/stream.txt) reported GET p99 of **9.999 seconds**. Only 13,569 of 24,000 replies had arrived by the eight-second deadline. The other 10,431 took another 9.148 seconds to drain. All 3,600 SETs eventually succeeded, with 2,046 acknowledged inside the scheduled interval. This single run missed the latency target by a wide margin.

The [follow-up](../ci/verification_trial.py) ran four times in forward and reverse order on fresh, byte-checked copies of a single initial load. Every trial used the paired command for the untimed preflight and cold verification, with identical scheduled workloads and no SET coalescing. Both durability barriers remained active. The same guest hosted all processes. The recovery scan was independent of timed traffic.

The only policy change was the log-cleaning trigger. Each owner had 201,180 pages. At 75%, the threshold was 150,880 pages. [Replaying the writes](../ci/reclaim_reads_report.py) and allowing a tombstone page for every expiring SET gives a maximum of 153,506 pages on the busiest owner. A trigger of 77% starts above that bound. We checked that neither delayed trial performed a cleaning commit. This control leaves obsolete records in place for the duration of the short run. It cannot support an indefinite stream of overwrites.

| Trial in order | Cleaning trigger | GET p99 | Dispatch p99 | Round trip p99 | Outstanding at 8 s | Controller writes |
|---|---:|---:|---:|---:|---:|---:|
| [1](results/verification/controls/01-normal/verified.json) | 75% | 3,779.07 ms | 3,758.10 ms | 101.71 ms | 4,795 | 132,902,912 B |
| [2](results/verification/controls/02-delayed/verified.json) | 77% | 987.76 ms | 977.27 ms | 56.75 ms | 3 | 58,277,888 B |
| [3](results/verification/controls/03-delayed/verified.json) | 77% | 5.03 ms | 0.059 ms | 4.79 ms | 2 | 60,649,472 B |
| [4](results/verification/controls/04-normal/verified.json) | 75% | 5,838.47 ms | 5,821.69 ms | 127.80 ms | 7,290 | 127,574,016 B |

**Cleaning amplified the backlog in both orders.** The 75% trials drained for 2.60 and 5.15 seconds after the deadline. Waiting to dispatch occupied 99.02% and 99.26% of summed GET latency. That includes time blocked behind earlier requests. The 77% trials drained within 1.5 ms. In [trial 2](results/verification/controls/02-delayed/stream.txt) the backlog was zero at second two, jumped to 2,343 at second three and fell to two at second five. [Trial 3](results/verification/controls/03-delayed/stream.txt) missed the 250 µs target even with dispatch p99 of 59 µs. The individual percentiles in the table can refer to different requests.

The test shows the cost of allowing cleaning to overlap foreground work on this fixture. It cannot establish the cause of the [original remote stall](remote-ssd.md#what-caused-the-47-ms-tail). Keep the current settings. The next comparison should limit the work per cleaning turn while measuring whether free space recovers through sustained turnover. It also needs an independent client and storage host to isolate stalls that occur with cleaning idle.

Every trial passed the paired preflight, drained all 24,000 requests and recovered 199,775 surviving values and 225 expiries. Across the four restarts the [offline audit](../ci/recovery_audit.py) reconciled one expiry removal and 8 KiB of controller writes, both during trial 1. The other three had no recovery writes. The table measures writes during the workload through process loss, excluding loading and recovery. These are controller counts on virtual files. They cannot measure NAND wear.

## Reproduce on disposable files

Use the [SPDK test image](rate-sweep.md) on a Linux guest with at least 12 logical CPUs visible to the container and enough scratch space for two sets of images. The tools create their own temporary files, witnesses and certificates. No physical disk is passed to the guest.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j3 --target towerd towerctl latency live_verify route_counts
    for n in 80000 200000
    do
      python3 -B /src/ci/live_churn_trial.py "/out/$n" --count "$n" --rate 3000 \
        --seconds 8 --sockets 500 --owner-window 16 --reopen-pct 95 --compare-verifiers
    done
    python3 -B /src/ci/verification_trial.py /out/controls'
# Replay the checked-in receipts without the SPDK guest.
python3 -B tests/verification_scans.py
```
