# Running 85/15 traffic on a capacity load

The [capacity loader](live-capacity.md) and [timed client](../tools/latency.cpp) can now use the same journal, keys and full 8 KiB values. This lets a single trial check occupancy, scheduled GET latency, write admission and correctness after a restart. The operator's machine holds a bounded amount of state per connection, independent of the population size. **100 billion live records remain unverified.**

## One minute at 3,000 operations per second

On four file-backed SPDK NVMe/TCP controllers in one ARM64 Linux VM, the [timed stream](results/docker-live-churn.txt) completed 153,000 GETs and 27,000 durable SETs with zero refusals. **GET p99 reached 19.14 ms.** All 60 seconds missed the 250 µs goal. The client verified 107,649 reads of updated keys, including 6,744 misses. Three reads overlapped an expiry boundary. This test used native TLS and AUTH, four owners, no value cache, two client workers, a 75% cleaning trigger and 100 ms deadlines.

| Initial records | GET p99 | GET p99.9 | SET p99 | Late GETs | Peak client KiB | Persistent after restart | Expired |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 16,000 | 19.137 ms | 150.733 ms | 30.409 ms | 115,992 | 71,640 | 15,001 | 999 |

The [recovery result](results/docker-live-churn.json) covers all 16,000 IDs. The server and storage target both received SIGKILL after the client finished. The VM stayed powered. The reopened server retained the 75% cleaning trigger. It wrote another 5,955,584 controller bytes during reopening and verification. These counters include background work and cannot establish physical NAND wear.

Of 115,992 late GETs, 109,137 exceeded the budget on the round trip alone while dispatch remained below 250 µs. Earlier replies on the same connection also consumed 135.9 cumulative seconds across scheduled GETs. Those intervals overlap. GET p99 measured from send was 3.19 ms compared with 19.14 ms measured from scheduled arrival. Speeding up dispatch alone cannot meet this deadline.

## Run on a dedicated test database

Use an empty, durable circular log with [mutual TLS and Redis AUTH](network.md), a trusted client with OpenSSL, Python and redis-py, and a new private directory on the client for the journal and log. Set `TOWER_PASSWORD` in the client environment. Keep every other writer out of this database. Run this only on a disposable test population. It overwrites and expires records.

The example uses the last 16,000 IDs. Size the server for the busiest owner in the [routing scan](route-capacity.md). The count and rate must each be a positive multiple of 20. The range can start at any nonnegative ID and must end below 100,000,000,000.

```sh
set -eu
./build/route_counts 99999984000 16000 4 > "$run/routes.json"
python3 -B tools/live_capacity.py load "$run/ids.db" "$host" "$port" "$certs" \
  --first 99999984000 --count 16000 --checkpoint-keys 4096 --msetnx \
  --routes "$run/routes.json"
python3 -B tools/live_churn.py run "$run/ids.db" "$run/stream.txt" \
  "$host" "$port" "$certs" --latency ./build/latency \
  --workers 2 --rate 3000 --seconds 60 --ttl-ms 100
```

Require a zero exit status for both steps. Loading can [resume](live-capacity.md#resumable-initial-loads) before timed writes start. The next step checks the completed SQLite journal, opens a new log exclusively and verifies durable mode, owner count and database size. Eight connections check every initial value with owner-local MGET and every deadline with PTTL. The client starts the clock after verification and setup of 20 persistent authenticated connections. A refusal, bad reply, lost connection, full sample queue or ambiguous eviction from the expiry history stops the run. A partial log cannot qualify. Keep the failed log and provision a fresh fixture if timed writes might have started.

Stop and reopen the same storage with the original owner mapping, without initialization. Then run the read-only client check.

```sh
python3 -B tools/live_churn.py verify "$run/ids.db" "$run/stream.txt" \
  "$host" "$port" "$certs" --workers 4
```

The [checker](../tools/live_churn.py) matches the saved seed fingerprint, range and owner count, waits out the final TTL and scans every ID with GET and PTTL. It requires the exact 8 KiB payload and no deadline for persistent values, or absence and PTTL -2 for expired writes. It reports both counts. Server-side cleanup may still write storage during this check. Use `tools/stream_check.py --deadlines` on the log for an offline timing report alone. Keep the original journal private. The log contains a SHA-256 fingerprint of the seed. Protect both files against substitution.

## Reconstructing the final values

Each group of 20 scheduled arrivals contains 17 GETs and three SETs. Rotating the writers across connections lets each connection own its keys in request order. Each connection visits its keys once per write cycle in a fixed permutation. GETs sample that permutation with replacement. This gives predictable coverage of updates and differs from the [mixed-width workload](stream.md), where both operations sample with replacement. Every sixteenth group puts a deadline on its three writes when `--ttl-ms` is positive. Zero disables expiry.

- The [C++ client](../tools/live_schedule.hpp) counts earlier writes in the connection and finds the last visit to the sampled position. It generates every payload with SHAKE256 from the journal seed, eight-byte little-endian ID and sequence. The initial sequence is one. A SET in zero-based slot `s` uses sequence `s + 2`. Generation and pending replies can delay dispatch and count against scheduled latency.
- Timed SETs retain their send and acknowledgment times. The 4,096 history slots per connection can be reused only once the previous interval has definitely expired. The client rejects premature disappearance and reappearance, including a hit after an expired history entry has been replaced. The usual [TTL clock assumptions](independent-gets.md) apply.
- The stream records the number of successful writes per connection instead of a version per key. The [Python verifier](../tools/live_schedule.py) inverts the permutation for each actual ID and derives the last write using its rotation within a 20-round cycle. It holds 20 connection counts and fixed batches of 16 GET/PTTL pairs per worker. The reported digest identifies the schedule and seed fingerprint. The byte comparison requires a live scan.

At 100 billion records the initial payload alone is 819.2 TB. The preflight rereads all of it and the recovery scan rereads every surviving value. At 16,000 operations/s, 72 hours offers 622,080,000 SETs, at most 0.62208% of those IDs. A long soak at that rate cannot demonstrate a full overwrite cycle or sustained space reclamation by itself. Use a smaller high-occupancy test to exercise many cycles and measure the [full-size system](route-capacity.md) separately.

## Reproduce the file test

Use the [allocator image](allocator.md#reproduce) with at least twelve guest CPUs. The [trial](../ci/live_churn_trial.py) creates four temporary files inside the container. It loads the highest IDs, checks owner counts, runs the timed client and restarts the server and target. The output directory contains the timing stream and verification summary. Temporary keys, certificates, journal and data images are discarded at exit.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j4 --target towerd latency route_counts
    python3 -B /src/ci/live_churn_trial.py /out/run'
python3 -B tools/stream_check.py --deadlines "$out/run/stream.txt"
```

The [schedule tests](../tests/live_versions.py) compare the inverse against forward enumeration, including repeated updates, and check selected positions at 100 billion records. The [TLS test](../tests/native_tls.py) rejects an unexpected initial deadline, a wrong population size, a changed seed fingerprint and a one-byte error after restart. The [C++ tests](../tests/churn.cpp) exercise large slot numbers and bounded TTL history reuse.
