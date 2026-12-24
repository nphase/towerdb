# Running 85/15 traffic on a capacity load

The [capacity loader](live-capacity.md) and [timed client](../tools/latency.cpp) can now use the same journal, keys and full 8 KiB values. This lets a single trial check occupancy, scheduled GET latency, write admission and correctness after a restart. The operator's machine holds a bounded amount of state per connection, independent of the population size. **100 billion live records remain unverified.**

## One minute at 3,000 operations per second

Both the [16,000-key stream](results/docker-live-churn.txt) and the [million-key stream](results/docker-live-million.txt) completed 153,000 GETs and 27,000 durable SETs with zero refusals. **Both missed the 250 µs GET p99 goal in every second.** Each used four file-backed SPDK NVMe/TCP controllers in one ARM64 Linux VM, native TLS and AUTH, four owners, no value cache, two client workers, a 75% cleaning trigger and 100 ms deadlines. These are separate runs with fresh files and different controller sizes. A single observation per size cannot isolate the effect of working set size.

| Initial records | GET p99 | GET p99.9 | SET p99 | Late GETs | Peak client KiB | Persistent after restart | Expired |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 16,000 | 19.137 ms | 150.733 ms | 30.409 ms | 115,992 | 71,640 | 15,001 | 999 |
| 1,000,000 | 109.576 ms | 190.054 ms | 120.324 ms | 146,777 | 71,740 | 998,311 | 1,689 |

The smaller run included 107,649 reads of updated keys and 6,744 misses. Three reads overlapped an expiry boundary. The larger one included 2,039 reads of updated keys and 121 misses. The 62.5-fold increase in population changed the measured peak memory of the timed client by 100 KiB. Server memory, target buffers and the Python loader are separate.

The [recovery result](results/docker-live-churn.json) covers all 16,000 IDs. The server and storage target both received SIGKILL after the client finished. The VM stayed powered. The reopened server retained the 75% cleaning trigger. It wrote another 5,955,584 controller bytes during reopening and verification. These counters include background work and cannot establish physical NAND wear.

For the [million-key run](results/docker-live-million.json), the loader inserted 8.192 GB of payload in 261.99 seconds. The owner counts matched the routing scan exactly at 249,708, 249,292, 249,970 and 251,030. The client verified every byte and checked deadlines in 68.65 seconds before timing started. After SIGKILL of both processes, reopening with a 95% cleaning trigger took 14.17 seconds from starting TowerDB to its first successful status query. The full value and PTTL scan took another 134.48 seconds. The 998,311 surviving values and 1,689 absences all matched. The controllers reported 8,192 bytes written during recovery and verification.

These are two checks of the same format from initial load through mutation and recovery. The [earlier million-key trial](file-cycle.md) used different key sizes, payloads, update selection and controller geometry. The latency difference between those experiments cannot be attributed to one change.

A [later coalesced preload](mset-runs.md#mixed-traffic-after-loading) covered a full log span per owner during another 16,000-key minute. All writes succeeded. Two seconds accounted for 92.2% of the time GETs waited for earlier replies on the same connection. There was no paired control for the timing of this recovery check.

## Where late reads spent time

| Records | Dispatch p99 | Round trip p99 | Late from dispatch alone | Late from round trip alone | Both over budget | Combined only |
|---:|---:|---:|---:|---:|---:|---:|
| 16,000 | 16.27 ms | 3.19 ms | 2,075 | 109,137 | 4,268 | 512 |
| 1,000,000 | 106.56 ms | 11.85 ms | 2,968 | 101,961 | 41,717 | 131 |

The last four columns partition the late GETs. A request in the last column reached 250 µs only when adding two smaller intervals. Percentiles cannot be added. In the larger run, earlier replies on the same connection consumed 788.09 seconds of the 789.64 seconds of cumulative GET dispatch delay. These intervals overlap across connections. Waiting explains much of the tail, but 143,678 round trips independently reached the deadline. Client scheduling alone cannot fix that. The round trip includes the client, TLS, networking, the server and storage.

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

Require a zero exit status for both steps. Loading can [resume](live-capacity.md#resumable-initial-loads) before timed writes start. The next step checks the completed SQLite journal, opens a new log exclusively and verifies durable mode, owner count and database size. Eight connections check every initial value with owner-local MGET and every deadline with PTTL. The client starts the clock after verification and setup of 20 persistent authenticated connections by default. A refusal, bad reply, lost connection, full sample queue or ambiguous eviction from the expiry history stops the run. A partial log cannot qualify. Keep the failed log and provision a fresh fixture if timed writes might have started.

Stop and reopen the same storage with the original owner mapping, without initialization. Then run the read-only client check.

```sh
python3 -B tools/live_churn.py verify "$run/ids.db" "$run/stream.txt" \
  "$host" "$port" "$certs" --workers 4
```

For an optional [native recovery scan](verification.md), append `--native-verifier ./build/live_verify` to `verify` or `verify-cut`. On a server that supports `TOWER.MGETPTTL`, add `--paired-pttl` to check the value and lifetime in one lookup. Leave both flags off for the Python reference check.

The [checker](../tools/live_churn.py) matches the saved seed fingerprint, range and owner count, waits out the final TTL and scans every ID with GET and PTTL. It requires the exact 8 KiB payload and no deadline for persistent values, or absence and PTTL -2 for expired writes. It reports both counts. It also requires DBSIZE to equal the number of surviving values and [checks each owner's count](#checking-each-owner) against INFO. Server-side cleanup may still write storage during this check.

The checker allows up to five seconds after the last read for the expiry sweeper to clear stale index entries. Set `--expiry-wait-ms` on `verify` to change this interval. Zero requires an exact count on the first poll. A count below the expected survivors or above the original load fails immediately. The scan timer includes any extra wait. Keep other clients from writing throughout verification.

Earlier results used a range check from surviving values to the original population. An [encrypted restart test](../tests/native_tls.py) reproduced a false pass by inserting an unrelated persistent key after an expected expiry. All expected IDs still matched. The checker now rejects the extra key, then succeeds after removing it. Use `tools/stream_check.py --deadlines` on the log for an offline timing report alone. Keep the original journal private. The log contains a SHA-256 fingerprint of the seed. Protect both files against substitution.

To [split connections](turnover.md#preserving-write-order) at the same offered load, set `--sockets` to a multiple of 20 from 20 through 500 on the run command. The optional [per-owner window](owner-window.md) limits outstanding commands on each storage owner. Each key keeps one dedicated route through its original lane. The verification command reads the split from the log.

To measure [forwarding between reactors](owner-sockets.md), add `--owner-sockets mixed` or `--owner-sockets local` to the run command on a dedicated server using `--rotate-accept`. Keep the normal verification command. The first policy rotates the origin and the second sends to each key's owner. Both use one socket per lane per owner and allow one outstanding operation per lane. Omit timing descriptors and all other traffic.

To move the generation of expected reply bytes and SET payloads off the pollers, add [`--prepare-values`](live-payloads.md) to `live_churn.py run`. This works with 20, 40 and 60 connections. The normal verifier reads the settings from the log. On Linux, `--pin-workers` uses an inherited mask with exactly one more CPU than the number of pollers. Reserve the last CPU for reporting and any payload generation thread.

To [measure worker CPU and readiness waits](poll-policy.md), run on Linux with two workers and 20 connections. Use `--prepare-values --poll-policy spin` for the measured control. The other options are `replies`, `idle` and `both`. Each retains the original arrival schedule. Omit send priority, owner routing, owner windows and per-command capture during this comparison.

If the server disconnects during timed work, preserve the failed run. A [sealed interruption record](live-interruption.md) allows a separate recovery check against the verified SET prefixes and the exact outstanding attempts. Use `verify-cut` only for that check.

## Engine writes during the capacity run

Add `--engine-writes` to the **run** command above on a dedicated durable circular log. Keep its JSON output separately from the client stream. This opt-in measurement samples INFO after loading, before the driver starts its initial value scan, and again on a fresh authenticated connection after the driver drains and saves its log. It adds no queries during the timed portion. A lost connection during the second sample can leave a completed client log without write measurements. Preserve the log for recovery. A rerun needs a fresh population.

The [write check](../tools/live_writes.py) uses the verified stream and includes acknowledgments during drain. One round of 20 mixed requests contributes three SETs. A read-only interval contributes none. Each SET contributes 8,200 key and value bytes and 20 bytes of framing. Any additional logical bytes must be whole 28-byte expiry records, at most one per timed SET. A cleaner can discard an expired value without writing a tombstone.

The `engine_writes` object preserves both counter samples, their differences, the SET count, inferred expiry record count, client payload bytes and engine bytes. Divide the change in 4,096-byte pages written by the payload in pages to get `engine_per_payload`. The numerator includes cleaning, expiry, descriptors and any checkpoint activity inside the interval. It excludes the initial load. Counter decreases, refusals, too few pages for the records and publication, or an inconsistent logical total fail the check. Other writers and process restarts invalidate the measurement even if the totals happen to agree. Each owner publishes its counters independently.

The [encrypted regression](../tests/native_tls.py) checked 240 updates in a 1,600-command run and verified recovery on a two-owner file fixture. The [arithmetic tests](../tests/live_versions.py) cover read-only periods, expiry, unexplained bytes, decreasing counters and missing pages. Use the separate [controller health comparison](operations.md#measuring-controller-and-media-writes) for device and media measurements.

## Reconstructing the final values

Each group of 20 scheduled arrivals contains 17 GETs and three SETs. The writers rotate across 20 logical lanes. Each lane visits its keys once per write cycle in a fixed permutation. GETs sample that permutation with replacement. This gives predictable coverage of updates and differs from the [mixed-width workload](stream.md), where both operations sample with replacement. Every sixteenth group puts a deadline on its three writes when `--ttl-ms` is positive. Zero disables expiry.

- The [C++ client](../tools/live_schedule.hpp) counts earlier writes in the logical lane and finds the last visit to the sampled position. It generates every payload with SHAKE256 from the journal seed, eight-byte little-endian ID and sequence. The initial sequence is one. A SET in zero-based slot `s` uses sequence `s + 2`. Generation and pending replies can delay dispatch and count against scheduled latency.
- Timed SETs retain their send and acknowledgment times. The 4,096 history slots per connection can be reused only once the previous interval has definitely expired. The client rejects premature disappearance and reappearance, including a hit after an expired history entry has been replaced. The usual [TTL clock assumptions](independent-gets.md) apply.
- The stream records the number of successful writes per connection instead of a version per key. The [Python verifier](../tools/live_schedule.py) inverts the permutation for each actual ID and derives the last write using its rotation within a 20-round cycle. It holds 20 to 60 connection counts and fixed batches of 16 GET/PTTL pairs per worker. The reported digest identifies the schedule and seed fingerprint. The byte comparison requires a live scan.

## How much of the population changes

Use this [offline calculation](../tools/live_schedule.py) to check the scope of a trial before allocating a server. It takes the same rate, duration and TTL as the timed client. It assumes every SET succeeds.

```sh
python3 -B tools/live_schedule.py --keys 100000000000 --rate 16000 --seconds 259200 --ttl-ms 100
```

| Keys | Seconds | Commands/s | Distinct IDs updated | Additional writes to those IDs | Expected missing after TTL |
|---:|---:|---:|---:|---:|---:|
| 16,000 | 60 | 3,000 | 16,000 | 11,000 | 999 |
| 1,000,000 | 60 | 3,000 | 27,000 | 0 | 1,689 |
| 100,000,000,000 | 259,200 | 16,000 | 622,080,000 | 0 | 38,880,000 |

Once a connection has made a full pass, only its last pass of writes can determine final state. The writer pattern repeats every 20 rounds and the expiry pattern every 16. Counting the repeating 80-round pattern and its edges gives the final number of expiries without walking the IDs. The live checker still examines every record.

At 100 billion records the initial payload alone is 819.2 TB. The preflight rereads all of it and the recovery scan rereads every surviving value. The proposed 72-hour soak would update **0.62208%** of the IDs. Even with perfect admission it would leave 99,377,920,000 records untouched. Use a smaller high-occupancy test to exercise many overwrite cycles and measure the [full-size system](route-capacity.md) separately.

### Can the schedule turn over every log?

For a full-value test, count only the three data pages of each acknowledged SET toward turnover. Exclude metadata, expiry and relocation. The following command uses [measured ID routing](route-capacity.md) and the minimum equal owner size that permits the initial load below the 75% trigger.

```sh
python3 -B tools/live_schedule.py --keys 100000000000 --rate 16000 \
  --seconds 259200 --ttl-ms 100 --routes docs/results/routes-100b.json --owners 4
```

For another layout, supply `--pages-per-owner` including the two descriptor pages and `--ring-start-pct` for the trigger. Supply a routing file covering the exact ID range. Its first ID appears in the output.

| Sizing result at 100 billion records | Minimum |
|---|---:|
| Pages per owner including descriptors | 100,000,332,136 |
| Full-value SETs to cover one owner | 33,333,444,045 |
| SETs across all four owners | 133,333,776,180 |
| Foreground data bytes written | 1,638,405,441,699,840 |
| Seconds at 16,000 commands/s | 55,555,741 |
| Commands/s over 72 hours, rounded up to a multiple of 20 | 3,429,380 |

At the proposed 16,000 commands/s, the 72-hour schedule is too short for this check. Even with perfect allocation of the 15% writes it would take over 643 days. The client's maximum single run is seven days. The 72-hour rate floor is a necessary aggregate condition. It does not predict achievable throughput, account for skew or include preload, read traffic, the remaining storage work or the final recovery scan.

The [planner](../tools/live_schedule.py) uses the permutation within each of the twenty lanes. Every complete rotation visits each key once. A partial rotation can visit a key at most once more. Bounds on visits per key, owner populations and the total remaining for other owners bound each owner's scheduled writes, without generating the whole stream.

- `impossible` means either too few total SETs or an owner whose upper bound cannot cover its span.
- `guaranteed_if_accepted` means even the least favorable assignment covers every span if all scheduled writes succeed.
- `requires_routing_replay` means the bounds overlap the threshold. [Compute the exact per-owner schedule](#checking-each-owner) and verify completion before making a claim.

For example, the [16,000-key test](settled-cleaning.md#latency-after-a-full-log-of-foreground-writes) at 3,000 commands/s and 16,516 pages per owner requires replay at 60 seconds. The client stream proves all four owners had crossed by second 51. A short capacity load, a long soak and a sustained overwrite test answer different questions.

## Checking each owner

**At 100 billion keys and 64 owners, the first schedule covering all 64 logs in 72 hours requires 3,429,800 commands/s.** At the aggregate floor of 3,429,600 commands/s, owner 38 is still short by 118,251 SETs. The [full-range replay](results/turnover-100b.json) counts scheduled writes. It allocated no live database and measured no storage performance.

| Owners | SETs required per owner | Fewest SETs at 16,000/s | Aggregate floor, commands/s | First covering rate, commands/s | Margin on the last owner, SETs |
|---:|---:|---:|---:|---:|---:|
| 4 | 33,333,444,045 | 155,487,131 | 3,429,380 | 3,429,380 | 118,026 |
| 64 | 2,083,479,053 | 9,712,785 | 3,429,600 | 3,429,800 | 3,432 |

The full pass hashed all 100 billion IDs in write order within each lane. It counted 64 destinations at 3,429,380/s and combined them modulo four for the four-owner result. Each higher rate adds a suffix. At 3,429,780/s owner 38 still needs 8,674 SETs. At 3,429,800/s it receives 2,083,482,485. With 100 ms TTLs, the latter schedule leaves 93,750,000,001 persistent values after deadlines pass. The [regression test](../tests/churn_routes.py) checks the totals, the initial histogram and the exact differences between rates. It also compares small cases with independent forward enumeration.

Sustaining that rate with the default 20 connections and one outstanding command per connection would leave **5.83 µs per request on average** including client work, given even utilization. With 40, 60 and 500 serial connections the corresponding averages are 11.66, 17.49 and 145.78 µs. These are concurrency limits at the required rate. A GET hit and a SET each carry 8 KiB of value data in opposite directions. At 100% hits that would mean 28.10 GB/s of payload across the two directions before protocol overhead. Keep the 72-hour soak, the smaller high-occupancy turnover test and the full population test separate.

The [offline planner](../tools/churn_plan.py) checks a specific rate or finds the smallest multiple of 20 commands/s that can write one data span on every owner. Use the actual page count for an existing system. Omitting it sizes the smallest equal slices for the initial load. Use the same trigger as on the server.

```sh
cmake --build build --target churn_routes route_counts
./build/route_counts 99999984000 16000 4 > "$run/routes.json"
python3 -B tools/churn_plan.py --routes "$run/routes.json" --owners 4 \
  --seconds 60 --ttl-ms 100 --pages-per-owner 16516 \
  --replay ./build/churn_routes --minimum-rate
```

For the complete ID range, use `--routes docs/results/routes-100b.json --owners 64 --seconds 259200` and omit `--pages-per-owner`. Replace `--minimum-rate` with `--rate 16000` for the proposed soak. Set `--workers` to choose the number of local replay threads, from 1 to 128. Each thread holds a few counters per owner. A full replay can keep cores busy for minutes. Run it away from the timing measurements.

The [replay](../tools/churn_routes.cpp) visits each written ID at most once per interval. It uses the timed client's forward permutation and the production routing function. For each lane, another visit to the same ID occurs exactly one lane width later in write order. That gives both the number of SETs and the final deadline state. When extending a schedule the previous deadline can disappear, so changes in expiry counts are signed. The search starts at the aggregate rate floor, brackets a passing rate and narrows the gap to one legal increment. All rates for a given duration use prefixes of the same stream. Only the SET counts need to be monotonic.

The [live checker](../tools/live_churn.py) uses the inverse permutation in Python. It independently hashes each ID during the byte and PTTL scan. Its `owner_counts` arrays give the initial keys, scheduled SETs, distinct IDs changed, final expiries and surviving records in owner order. Compare those five arrays to the offline schedule for the same inputs. The `observed_keys` array comes from the reopened server. An exact aggregate count with the wrong per-owner distribution fails verification. Earlier multi-worker file servers need the new `worker_N_keys` INFO fields for this check. The controller counters and physical wear measurements remain separate.

### Checking the deadline

In [five four-controller tests](turnover.md) all 64,800 final key checks passed. At 2,520 commands/s the repeat covered every span after draining. Only 3,501 of 22,680 SET replies arrived in the scheduled minute. The 800-key control crossed the threshold on all owners within 60 seconds. Every run missed the latency goal.

A run can cover a full span only while draining late replies. The default timed client writes `live_format=2` and includes the number of replies verified by the scheduled end for each of the 20 lanes. A lane has one request outstanding at most, so this count identifies an exact prefix of the lane's request stream. The [stream checker](../tools/stream_check.py) requires their sum to match the in-window completion count and final backlog. The verifier uses the write rotation and each ID's first visit to compute `owner_counts.sets_in_window`. Its `turnover` report separates coverage by the deadline from coverage after draining on a circular log.

Ordinary [split runs through 500 sockets](owner-window.md) use `live_format=3` to record a separate completion boundary for each socket. With [`--owner-lanes`](owner-lanes.md), the client uses `live_format=5` and partitions the connections by storage owner. Both keep every key on one connection and support the same turnover check.

Append `--require-turnover` to the verify command to require coverage on every owner by the scheduled end. A valid recovery still prints its JSON before a failed turnover check exits nonzero. Older format 1 streams retain their final-state checks and cannot qualify for deadline coverage. Protect the original log. Counts alone cannot authenticate a recording. The timing condition covers only the volume of accepted SETs. Check GET p99, late reads, drain time and device counters separately.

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

For the million-key run, append `--count 1000000 --reopen-pct 95` to the trial command. Allow at least 17 GB for the four temporary controller images. The 95% setting applies only when reopening for verification. Both timed runs used 75%.

The [schedule tests](../tests/live_versions.py) compare the inverse against forward enumeration, including repeated updates, and check selected positions at 100 billion records. They also replay both saved request streams and compare the number of reads that should see a changed or expiring key with the client counters. The [TLS test](../tests/native_tls.py) rejects an unexpected initial deadline, a wrong population size, a changed seed fingerprint and a one-byte error after restart. The [C++ tests](../tests/churn.cpp) exercise large slot numbers and bounded TTL history reuse.
