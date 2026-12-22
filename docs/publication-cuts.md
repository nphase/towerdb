# Interrupting a durable SET before its reply

**Sixteen forced process exits, 928,000 key checks, no unexpected values.** Every confirmed write among the [15 versions absent from the failed SSD image](ssd-image.md) survived in full in the late runs.

This tests a server crash with a **powered** SPDK NVMe/TCP target backed by RAM. Each run used a new image. We did not recover the damaged image, reset a PCIe controller, detach a driver or interrupt power. Keep the [direct reattachment warning](remote-ssd.md#failed-recovery-on-direct-reattachment) and the [65 reset-guarded PCIe restarts](remote-ssd.md#recovery-coverage) separate from these results.

The [cleanup interruption test](relocation-cuts.md) separately follows an already acknowledged value as its physical location changes.

## What was interrupted

The mixed schedule has 20 serial connections, two polling workers, 16,000 arrivals/s, 85% reads and 15% writes. Each connection owns a disjoint key set. The client preloads 58,000 keys with version zero, then starts the timed schedule with 8, 64 and 256 byte keys and 1, 4 and 8 KiB values. Each timed SET encodes its zero-based slot plus one. Some writes have a 100 ms lifetime.

- **Slot 37,143** on connection 3 writes key 26,523 on owner 0. In [a later two-host recording](commit-chain.md), the next GET on this connection waited 7.989137 ms before the SET reply freed it. This was the [slowest GET of that minute](stall-chains.md). The interruption repeats the logical request sequence, with no delay injection.
- **Slot 959,988** on connection 8 overwrites key 4,268 on owner 2. Its due time is 19.4375 ms after slot 959,677, the last of the 15 absent SETs. Due times alone cannot establish which replies arrived on other connections. Check the saved per-connection counts before counting any of those versions.

The [test server](../tests/publication_cut.hpp) exits from the writer at the selected boundary without delivering the selected reply or running shutdown. A submission timestamp is recorded after submission, before polling the next stage. Other owners may advance until process exit. The target can continue a submitted command after the server stops.

| Stop after | Required value for the selected key | Reason |
|---|---|---|
| Data submitted or first flush submitted | Previous | No descriptor for this change has been submitted. |
| Descriptor submitted | Previous or new | The server has yet to observe completion. |
| Final flush submitted | New | The descriptor completed on a target that remains powered. |
| Final flush complete | New | Both barriers completed before server exit. |

## Results

The client verified 919,646 timed SET replies across these runs, excluding the preload. The 56 unresolved SETs include every started attempt without a verified reply. Original 15 verified counts exact versions present in both the client ledger and the reopened database.

| SET slot | Stop after | Pages | SET replies | Unresolved SETs | Selected value | Original 15 verified |
|---:|---|---:|---:|---:|---|---:|
| 37,143 | Data submitted | 2 | 5,571 | 4 | previous | 0 |
| 37,143 | Data submitted | 512 | 5,571 | 4 | previous | 0 |
| 37,143 | First flush submitted | 512 | 5,571 | 4 | previous | 0 |
| 37,143 | First flush submitted | 2 | 5,571 | 4 | previous | 0 |
| 37,143 | Descriptor submitted | 2 | 5,571 | 4 | previous | 0 |
| 37,143 | Descriptor submitted | 512 | 5,571 | 4 | previous | 0 |
| 37,143 | Final flush submitted | 512 | 5,571 | 4 | new | 0 |
| 37,143 | Final flush submitted | 2 | 5,571 | 4 | new | 0 |
| 37,143 | Final flush complete | 2 | 5,572 | 3 | new | 0 |
| 37,143 | Final flush complete | 512 | 5,571 | 4 | new | 0 |
| 959,988 | Descriptor submitted | 512 | 143,998 | 2 | previous | 15 |
| 959,988 | Descriptor submitted | 2 | 143,998 | 2 | previous | 15 |
| 959,988 | Final flush complete | 2 | 143,987 | 4 | new | 13 |
| 959,988 | Final flush complete | 512 | 143,998 | 2 | new | 15 |
| 959,988 | Final flush complete | 2 | 143,998 | 2 | new | 15 |
| 959,988 | Final flush complete | 512 | 143,956 | 5 | new | 8 |

Four of the six late runs checked all 15 versions. In the first two-page final-flush run, slots 959,607 and 959,658 were pending. Both keys returned their previous values. We repeated **both** final-flush cases, retaining every run. On the 512-page repeat, slot 959,658 was pending and six other reference writes had not yet been attempted. Across the six late runs the client confirmed **81 of 90** possible reference writes. All 81 matched. The remaining three pending reference SETs and six unsent ones provide no evidence of acknowledged durability.

## Verifying recovery

The [client](../tools/latency.cpp) remains alive until the test server has stopped. It joins both workers on the expected TLS disconnect, rejects any refusal or unexpected error and writes the verified prefix for each connection, whether its next attempt was pending, and its own last acknowledged version for every key. This witness cannot survive simultaneous client failure.

The [independent replay](../ci/cut_replay.py) generates SETs from each verified prefix and compares all versions with the client. Each pending SET permits only the previous or attempted version, subject to the selected boundary above. Wrong keys, stale versions outside that pair, mixed values and wrong lengths fail. After a wait longer than 100 ms an expired final version must be absent. A newer pending SET that expires can only add the absence alternative.

The [driver](../ci/cut_trial.py) restarts the ordinary scratch server on the same target with no initialization, client retry or read cache. It reads all keys over mutual TLS by owner, comparing complete values or expected absences. Counts by owner are 14,422, 14,703, 14,439 and 14,436. The first harness dry run rejected the intentional process exit before reopen. Only runs that completed the live comparison appear here.

The [saved data](results/docker-publication-cuts.jsonl) include the interrupt marker, 20 connection prefixes, the unresolved SETs with attempted and observed versions, counts and SHA-256 digests. Version digests use signed 64-bit little-endian integers by key ID, with −1 for absence. The offline checks reconstruct permitted values and compare digests. The live test performs the byte comparisons.

```sh
python3 -B ci/cut_replay.py --results docs/results/docker-publication-cuts.jsonl
python3 -B tests/cut_replay_results.py
```

## Repeating the live test

Run inside an isolated Linux test container with networking disabled except loopback, CPUs 0 through 11, 1 GiB shared memory and a 2 GiB tmpfs on `/tmp`. The run used ARM64, SPDK v25.05, OpenSSL, Redis for Python and the SPDK RPC scripts. Mount the repository read-only at `/src` and an empty writable output directory at `/out`. No physical device or external client is needed.

```sh
export PATH=/opt/spdk/scripts:$PATH
export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
cmake -S /src -B /out/linux -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
cd /out/linux
cmake --build . -j3 --target towerd_cuts latency_cuts towerd_scratch towerctl
python3 -B /src/ci/cut_trial.py /out/results
python3 -B /src/ci/cut_replay.py --collect /out/results > /out/summary.jsonl
python3 -B /src/ci/cut_replay.py --results /out/summary.jsonl
```

Each case gets fresh certificates and a sparse temporary image. The [rotation fixture](descriptor-rotation.md#format-boundary) reserves the same space for both layouts. The target runs on CPU 1, the four owners on 2, 4, 6 and 8, the driver on 9 and the client on 10 and 11. Cleaning starts at 93% with asynchronous reclaim, packing, expiry and groups of up to eight SETs. Before creating a target, the driver checks for rejection of missing, malformed or unsupported selectors, a different target port and a client with the wrong load. The separate interruption executable requires the local test target, durable mode and request tracing. Normal builds omit the interruption hooks.
