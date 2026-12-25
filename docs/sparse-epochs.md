# Recovering a mixed-width workload across intervals

**All 1,048,576 records matched the client ledger after a server interruption in the fourth interval.** TowerDB returned 4,368,057 verified replies, including 655,988 successful durable SETs. Of the 3,712,069 GETs, 599,522 read a version written in a prior interval. Each owner had already retired at least 67 log lengths before the interruption.

All three completed 90-second intervals missed the 250 µs scheduled GET p99 goal. The storage target used RAM. This result covers recovery after process loss and repeated space reuse. Physical power interruption and live capacity at 100 billion records remain open.

## What ran

The [mixed-width client](sparse-acks.md) previously tracked at most 4,194,304 commands in one sparse schedule. The [new driver](../tools/sparse_epochs.py) preloads once with conditional batches. It runs several timed intervals, called epochs in the code, against the same population. A separate client-side ledger preserves the last acknowledged SET per changed ID. Restarting a client interval leaves all prior values on the server.

Both runs used four native C++ reactors and four file-backed SPDK NVMe/TCP controllers on one ARM64 Linux VM. A single target thread served four RAM-backed files. Each of 16 mutual TLS connections had one outstanding operation at most. Two client workers scheduled 16,000 commands/s with an 85% read probability and a 15% write probability. All writes required durable acknowledgments. Keys were 256 bytes. In each block of 128 keys there were 112 values of 128 bytes, 15 of 512 bytes and one of 8 KiB. We used the word index, packed conditional appends, individual record packing during cleanup and no value cache.

The pilot loaded 65,536 keys and scheduled three intervals of three seconds. The longer run used 1,048,576 keys and four intervals of 90 seconds. The [test harness](../ci/sparse_epoch_trial.py) waited for the first complete one-second report in the final pilot interval and the third in the final long interval. It stopped the server for 40 ms to allow pending requests, then killed it. The client stayed alive. After collecting controller counters the harness killed the storage process too.

## Latency and version continuity

| Run | Interval | GETs | SETs | IDs changed | Prior reads | Updated reads | Late GETs | GET p99 ms | Reply p99 ms | Peak KiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| pilot | 0 | 40,821 | 7,179 | 6,789 | 0 | 2,145 | 303 | 0.170 | 0.116 | 33,928 |
| pilot | 1 | 40,811 | 7,189 | 6,825 | 4,001 | 6,209 | 45 | 0.090 | 0.087 | 34,056 |
| pilot | 2 | 13,616 | 2,421 | 2,375 | 2,621 | 2,873 | cut | cut | cut | cut |
| full | 0 | 1,223,752 | 216,248 | 195,448 | 0 | 118,248 | 30,112 | 19.726 | 0.312 | 51,536 |
| full | 1 | 1,223,180 | 216,820 | 195,903 | 205,624 | 323,647 | 26,187 | 1.419 | 0.297 | 61,752 |
| full | 2 | 1,224,165 | 215,835 | 194,983 | 374,924 | 492,625 | 35,481 | 112.329 | 0.348 | 67,504 |
| full | 3 | 40,972 | 7,085 | 7,049 | 18,974 | 19,101 | cut | cut | cut | cut |

SETs count successful replies. Changed IDs count the distinct keys written within the interval. Updated reads found a version other than the initial version. Prior reads are the subset that returned a SET from an **earlier** interval. The interrupted interval counts verified replies only and contributes no latency percentile. Each full interval includes dispatch delay and drain time in scheduled GET p99. Reply p99 starts at first send. The 250 µs target applies to scheduled latency.

The first three intervals completed **4,320,000 commands** before the interruption test began. The scheduled p99 ranged from 1.419 to 112.329 ms. Reply p99 also exceeded 250 µs in all three. Both three-second pilot intervals passed the scheduled deadline. The much shorter pilot would give a misleading picture of sustained performance.

Preparation, reconnecting and replaying the ledger took place between intervals. The intervals have different schedules and starting populations of updated keys. This test cannot estimate a continuous 270-second percentile or qualify a 72-hour soak. Other development and tests shared the machine during parts of the run. The [continuous follow-up](continuous.md) uses one client process and one arrival clock for all three schedules.

## Log reuse and restart

| Run | Pages/owner | Min spans | Wraps | Controller bytes written | Reopen writes B | Ready s |
|---|---:|---:|---:|---:|---:|---:|
| pilot | 4,608 | 1.76 | 8 | 339,558,400 | 0 | 0.218 |
| full | 45,056 | 67.23 | 274 | 64,937,721,856 | 0 | 0.523 |

We reserved 512 descriptor slots and two guard pages on every controller. The minimum spans column takes the smallest retired data page count divided by usable data pages across owners. Wraps sum all owners. Both counters come from the last **completed** interval before the interruption. Controller bytes include the initial load, cleanup and writes during the interrupted interval. Controller traffic cannot establish NAND wear.

The writer started cleanup at 90%. The reader opened the same namespaces at 95% to avoid introducing cleanup writes during verification. It disabled packed appends and individual record packing. Ready time runs from server launch to an authenticated connection after restarting the storage target. The client then rebuilt its ledger from the saved streams, read all keys and checked their exact values and persistence. Both runs compared namespace digests before and after recovery and measured zero bytes written during that step.

| Run | Replies | SETs | IDs changed | Prior reads | Pending SETs | Previous | Attempted | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| pilot | 112,037 | 16,789 | 14,797 | 6,622 | 3 | 2 | 1 | 65,536 |
| full | 4,368,057 | 655,988 | 487,449 | 599,522 | 2 | 2 | 0 | 1,048,576 |

Each pending SET may have either its last acknowledged value or exactly the attempted new value. The previous and attempted columns partition those outcomes. An earlier acknowledgment can be hidden by a subsequent write. This checks the final recoverable state of each key. No pending SET contributes to the confirmed write count.

All 16 sockets had an unresolved exchange in each interruption. In the pilot, two pending SETs kept the previous version and one showed the attempted version. In the full run, both pending SETs kept the previous version. Reopen took 523 ms before the independent scan began. The four controllers recorded 64.94 GB of writes through process loss for the full run, including preload and repeated copying.

## How versions stay bounded

1. Interval zero loads version zero for every ID. Each socket owns a disjoint stripe. For interval *e*, the generators use seeds 42 and 1,042 plus the socket number and 2,048 × *e*. The first interval keeps the [original sequence](sparse-acks.md#replaying-the-full-id-range). At most 2²¹ intervals fit in the seed space. Epochs are numbered from zero.
2. Each SET stores version *e* × 4,194,304 + *j* + 1, where *j* is its zero-based position within the interval. Each value repeats the little-endian ID and version. The [C++ table](../tools/sparse_acks.hpp) stores only confirmed local positions. The output expands them to global versions.
3. Before each later interval Python regenerates the schedule. It looks up prior acknowledged versions for GETs in a disposable SQLite index, then supplies one eight-byte number per slot on standard input. The client checks the plan, range, lane and input length before connecting. A successful current-interval SET overrides the prior version for every later GET of that ID. There is no SQLite access in the timed client.
4. After a complete interval, the [independent verifier](../tools/stream_check.py) replays the draws and checks the entire sorted map of changed IDs, updated GET counts, reply counts, deadlines and per-size counters. On a timed connection loss, the client instead reports the verified prefix and pending exchange of each socket after joining the workers. Replay checks each prefix against its SET count, updated reads, attempted version and final changes. A refusal, invalid value or broken stream invalidates the run.
5. The journal records each compressed stream's SHA-256 digest and exit status. New runs require a fresh directory. Verification rebuilds the index from interval zero. A gap, incomplete series without an interruption record, digest mismatch or extra interval after a cut fails verification. The [recovery scan](../tools/recovery_reads.py) merges the ordered index with all expected IDs in bounded batches, checks PTTL and requires exact DBSIZE.

The client reserves 16 bytes per command in the sparse table plus 8 bytes per command in resumed intervals. At the maximum schedule length these arrays occupy 64 MiB and 32 MiB. At 1,440,000 commands they total 34,560,000 bytes on resume. Peak KiB is the measured high-water mark of the C++ client. The Python process separately holds one interval's changes and sort order, at most one pending exchange per socket, and an SQLite cache configured for 8 MiB. The scratch index grows on disk with the number of distinct changed keys. Saved streams grow with the number of intervals. Neither the 96 MiB array limit nor the client RSS measures the entire verifier.

## Run on a dedicated fixture

Use an empty, disposable, durable database with exclusive access, a matching owner count, mutual TLS and AUTH. Set `TOWER_PASSWORD` on the client and use the [powercheck connection setup](operations.md#independent-acknowledgment-ledger) with redis-py. The directory containing client credentials must provide `server-ca.crt`, `client.crt` and `client.key`. Keep the ledger on a surviving client. Use a filesystem with room for the scratch index and uncompressed output for one interval.

```sh
python3 -B tools/sparse_epochs.py write /witness/run01 tower-test 6502 /private/client \
    --latency build/latency --keys 1048576 --owners 4 --epochs 4 --seconds 90 \
    --rate 16000 --clients 16 --workers 2 --scratch /witness/scratch
```

The command starts no servers and performs no shutdowns. A complete series returns status 0. Status 4 means an interrupted workload with recorded prefixes. It fails the performance test. Keep the evidence and restart from the existing storage without initialization. For any other failure do not retry against the same population or treat partial output as verified. An offline audit checks the client history. Only verification against the reopened database checks recovered records.

```sh
python3 -B tools/sparse_epochs.py audit /witness/run01 --scratch /witness/scratch
python3 -B tools/sparse_epochs.py verify /witness/run01 tower-test 6502 /private/client --scratch /witness/scratch
```

For faster verification use [paired reads with a native worker](sparse-scan.md#run-against-a-recovered-store). Both paths check all keys, including keys with uncertain writes.

This ledger relies on the surviving client finishing and saving each interval. It cannot recover evidence from an interrupted client or distinguish a network fault from actual power loss. Keep the [per-intent witness](operations.md#independent-acknowledgment-ledger) for independent power-cut drills. Neither test proves that 100 billion live values fit on one host.

## Replay the archive

The [pilot and full histories](results/sparse-epochs) include all interval streams, journal receipts, per-owner snapshots and controller counters. The [report](../ci/sparse_epoch_report.py) also checks placement against the independent packed page calculator. The [live regression test](../tests/epoch_client.py) uses a small skewed workload and deliberately damages values, expiry and history records. The [TLS command test](../tests/native_tls.py) exercises all three driver commands on two owners when available. Its three intervals completed 3,603 replies, including 549 SETs and 477 reads of earlier versions. The post-kill scan verified all 1,024 records.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target towerd latency sparse_ack_tests packed_footprint
python3 -B ci/sparse_epoch_report.py build/packed_footprint
ctest --test-dir build -R '^(sparse_acks|sparse_epochs|sparse_epoch_archive)$' --output-on-failure
```

## Reproduce the interruption

For a single arrival clock, see the [continuous schedule](continuous.md). Its optional [pipeline](window-pipeline.md) can leave up to 16 unresolved commands per connection. The separate-epoch driver here keeps one outstanding command per connection.

Use the [offline image](allocator.md#reproduce) and at least 12 guest CPUs. All data files in this fixture are temporary. The output directory keeps the client evidence after the container exits.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --memory=4000m --memory-swap=4000m \
    -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator bash -ec '
      cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
      cmake --build /out/build -j3 --target towerd latency sparse_ack_tests
    '
run_epoch_trial() {
    name=$1
    shift
    docker run --rm --init --network none --shm-size=2g --memory=3900m --memory-swap=3900m \
        -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
        -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
        towerdb-allocator python3 -B /src/ci/sparse_epoch_trial.py "/out/$name" "$@"
}
run_epoch_trial pilot --pilot
python3 -B ci/sparse_epoch_report.py build/packed_footprint --folder "$out" --pilot-only
run_epoch_trial full
python3 -B ci/sparse_epoch_report.py build/packed_footprint --folder "$out"
```
