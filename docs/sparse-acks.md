# Verifying 8,650,752 mixed records after restart

**Every record matched the last acknowledged version and its expected expiry.** The workload updated 4,291 distinct keys above the old client's range. One minute of traffic used a 15.36 MB acknowledgment table. Scheduled GET p99 reached **983.564 ms** even though none of the four logs needed cleaning.

This is a live process-recovery test on RAM-backed SPDK NVMe/TCP. It covers 0.008650752% of the 100 billion key target. The [full-range client simulations](#replaying-the-full-id-range) and [100 billion key storage estimate](append-packing.md#sizing-100-billion-mixed-records) are separate. Physical power loss, steady-state turnover and independent remote clients remain outside this test.

[A larger test with paired reads](sparse-scan.md) verified 9,437,184 keys after interrupting the writer. Both the native scanner and this Python reference path checked every value and expiry.

## Workload and capacity

The [fixture](../ci/packed_capacity_trial.py) used the same native server binary, four owners, 256-byte keys, durable SETs, packed appends, no value cache and 95% cleaning threshold as the [6,553,600-key trial](append-packing.md). The [value mix](packed-capacity.md#population-and-workload) averages 236 bytes with a maximum of 8 KiB. All records were persistent. Keys occupied 2,214,592,512 bytes and values 2,041,577,472 bytes. We increased the record count by 32% and the total space from 4.31 GB to 6.16 GB. The larger capacity allowed the full minute to finish before the first cleaning turn.

| Run | Pages/owner | Load pages | Extents | Load I/Os | Load bytes | Load s | Replay pages | Ready s | Verified |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sparse | 375,808 | 1,254,745 | 1,119,577 | 308,291 | 6,246,854,656 | 20.37 | 1,396,497 | 4.26 | 8,650,752 |

The eight preload workers published 270,354 MSETNX batches. The [page counter](../tests/packed_pages.cpp), the [routing tool](../tools/packed_footprint.cpp) and server counters agreed on each owner's load. Initial controller traffic includes 4 KiB data pages, one descriptor write per batch, four initial descriptors and eight guards. Rotating descriptors reuse space, so cumulative bytes written can exceed the image size. During the timed workload the foreground page count includes data and publication descriptors. The ratio uses only SET value bytes in the denominator.

| Run | Value bytes | Wraps | Retired | Copied | Cleaning commits | Foreground pages | Update bytes | Bytes/value byte |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| sparse | 34,083,840 | 0 | 0 | 0 | 0 | 281,196 | 1,151,778,816 | 33.79× |

A single ARM64 Linux VM with a 6,900 MiB container memory limit hosted the four controllers on one SPDK target thread, the server, two client polling threads and a progress observer. Sixteen mutually authenticated TLS connections offered 16,000 commands/s at an 85/15 read/write mix. Each connection had one outstanding command at a time. All 144,192 durable SETs succeeded. The new table reduced client history storage by 77.8% compared with the 69,206,016 bytes a dense table would have needed. Peak client memory reported during the workload was 44,084 KiB.

| Scheduled commands | Ledger bytes | Distinct updates | IDs ≥ 8,388,608 | Highest changed ID | GETs of updated keys |
|---|---:|---:|---:|---:|---:|
| 960,000 | 15,360,000 | 142,999 | 4,291 | 8,650,649 | 6,684 |

After the final replies, the fixture checked for two matching idle snapshots at least 250 ms apart. It killed both the server and target with SIGKILL, started a new target on the same four images and reopened TowerDB with eight concurrent replay reads per owner and packing disabled. Ready time includes server launch and client authentication. Target setup and the full scan are separate. End backlog counts outstanding commands when the scheduled minute ended. Later writes count pages after the workload drained.

| Run | End backlog | Owners cleaning | Later commits | Later copies | Later writes | Idle check s | Verify s |
|---|---:|---:|---:|---:|---:|---:|---:|
| sparse | 1 | 0 | 0 | 0 | 0 | 0.251 | 520.66 |

All 8,650,752 GET and PTTL pairs passed, including untouched keys. The final database size matched exactly. The target reported **zero writes** during reopen and verification and all four image hashes stayed unchanged.

## Where the latency accumulated

| Run | GETs | SETs | Late GETs | Late without prior wait | Missed seconds | GET p99 ms | 8 KiB p99 ms | GET p99.9 ms | SET p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sparse | 815,808 | 144,192 | 109,148 | 62,757 | 58 | 983.564 | 1019.216 | 1136.656 | 986.710 |

A minute allows 8,158 GETs at or above 250 µs. Subtracting each GET's own wait behind the previous reply on its socket still left 62,757 late GETs. Of those, **60,184** spent at least 250 µs from the first send attempt through the verified reply. This includes server, transport and client work. Reply p99 over the minute was 1.831 ms. Scheduled p99 includes earlier queueing. The two percentiles can rank different requests.

The four consecutive seconds with the most misses accounted for 47,860 late GETs, 43.85% of the total. Every GET scheduled in seconds 39 and 40 missed. Even the remaining 56 seconds contained 61,288 late GETs, including 43,210 still late after subtracting prior reply waits.

| Second | GETs | Late | Late without prior wait | End backlog | GET p99 ms | Reply p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| 38 | 13,590 | 9,372 | 5,948 | 6,475 | 1172.308 | 25.625 |
| 39 | 13,655 | 13,655 | 4,434 | 17,289 | 1128.268 | 3.617 |
| 40 | 13,554 | 13,554 | 4,924 | 10,979 | 793.772 | 6.300 |
| 41 | 13,609 | 11,279 | 4,241 | 129 | 342.884 | 4.432 |

The shared host also ran development tests and a build during the experiment. The trial rules out cleaning as a necessary condition for long local queues. It cannot isolate the cost of the new client table or explain the first stall in the [original remote 47.25 ms trial](remote-ssd.md#what-caused-the-47-ms-tail). Keep the 250 µs target measured from scheduled arrival and repeat on independent hosts.

## How the client checks acknowledgments

The [sparse client history](../tools/sparse_acks.hpp) reserves **16 bytes per scheduled command**, independent of the number of live keys. At 16,000 commands/s for a minute the table uses 15,360,000 bytes, about 14.65 MiB. The previous eight-byte-per-key representation would require 800 GB for 100 billion keys. These sizes exclude the rest of the client and the Python verifier.

Each connection owns one stripe of keys and has one request in flight. It gets a separate section of the table with two slots for every arrival on that connection. Even if every arrival changes a different key, occupancy stays at or below half. A slot stores the complete key ID in 40 bits and the one-based command position in 24 bits. Zero means untouched. Linear probing compares the entire ID. Only a successful SET reply updates the slot. A later GET must match the acknowledged version. This design preallocates the table before loading, adds no locks or timers between workers and leaves server scheduling alone.

The [client](../tools/latency.cpp) accepts up to 100 billion keys in this mode and caps the schedule at 4,194,304 commands to keep the table at or below 64 MiB. That permits 262 full seconds at 16,000/s. [Consecutive intervals](sparse-epochs.md) now carry acknowledged versions across this boundary. There is a pause between intervals for independent replay and preparation. After every worker joins, the client compacts and sorts the entries in place. Each CHANGES line contains its starting ordinal and at most 128 ID/version pairs in ascending key order.

The [stream verifier](../tools/stream_check.py) regenerates each socket's arrivals, counts reads of changed values and checks every reported ID and version. It keeps a dictionary of changed keys and sorts only those IDs. The digest covers the format label `towerdb-sparse-acks-v1` followed by a zero byte, the population, then each sorted pair. All integer fields use eight little-endian bytes. Dense histories have a separate digest format. The final database scan still reads all keys and checks their exact bytes and expiry. The sparse report is emitted after drain. Power-cut testing during traffic still needs the [independent acknowledgment ledger](operations.md#independent-acknowledgment-ledger).

## Replaying the full ID range

[Two offline schedules](../tests/sparse_acks.cpp) drew keys from the full 100 billion ID space. The [independent replay](../tests/sparse_acks.py) matched the read decisions, the number and sum of versions seen by reads, and every final changed ID and version. The skewed schedule sent 90% of requests to 4,096 popular keys. These simulations exercised the client ledger without loading the records or measuring storage latency.

| Sockets | Distribution | Commands | GETs | SETs | Changed IDs | GETs of changed values |
|---:|---|---:|---:|---:|---:|---:|
| 16 | Uniform | 960,000 | 815,476 | 144,524 | 144,524 | 0 |
| 64 | Skewed | 960,000 | 815,654 | 144,346 | 18,418 | 709,894 |

At 2³² keys the client starts combining two 32-bit generator outputs per key, high word first. The read/write draw comes next. Tests on both sides of that boundary check the [queue observer](../ci/version_watch.py) as well as replay. A separate collision case verifies ID zero, the last ID, replacement and probing across the end of the table.

Two file-backed restart tests each checked 1,024 persistent keys with 16 connections over two seconds at 1,513 commands/s. The uniform run changed 391 keys and recorded 519 GETs of updated values. The skewed run directed 90% of requests to 128 keys, changed 174 keys and recorded 1,632 such reads. Deliberately altering either a changed or untouched value caused verification to fail. Restoring the expected values made the scans pass. Testing the skewed mix also exposed a verifier bug where the per-size late count replaced the overall timing breakdown. Those counters are now separate.

## Reproduce

Build the client and independent calculations. The first test creates and reopens small temporary databases on local ports. The second script audits the [archived results](results/append-packing/sparse.json) against the [compressed client history](results/append-packing/sparse.txt.gz).

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target towerd latency sparse_ack_tests packed_pages packed_footprint
ctest --test-dir build -R '^(sparse_acks|append_packing)$' --output-on-failure
python3 -B ci/append_packing.py build/packed_pages --sparse-only
```

For a new run use the [offline Linux image](allocator.md#reproduce) with at least 12 guest CPUs, 6 GiB of shared memory and additional memory for SPDK, TowerDB and the client. This [test](../ci/packed_capacity_trial.py) creates fresh temporary RAM files, requires the container to have only loopback networking and rejects existing output names.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash -ec '
    cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/build -j2 --target towerd latency
  '
docker run --rm --init --memory=6900m --memory-swap=6900m --network none --shm-size=6g \
  -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
  -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
  towerdb-allocator python3 -B /src/ci/packed_capacity_trial.py /out/sparse.json --append-test sparse
python3 -B ci/append_packing.py build/packed_pages --sparse-only --folder "$out"
```

For a different population use `latency --versioned-mix --sparse-acks --preload-msetnx OWNERS --windows-stream --poll-workers N` followed by the connection settings, port, socket count, rate, seconds, key count and 8192. Use an empty isolated durable database. The loader writes every key. Both the population and any hot subset must divide evenly across the sockets. The ordinary mixed-width client still uses a dense array for up to 8,388,608 keys and supports longer schedules. The fixed-width ceiling stays at 4,194,304 keys.
