# Checking interrupted writes before restart

**All 72,000 key states agreed across twelve interruptions.** The client confirmed 17,586 SETs. Another 39 SETs had no verified reply. Thirteen keys still held the previous value and 26 held the attempted value. All twenty inspections of stopped source and replacement namespaces recorded zero writes. These are recovery results from file-backed SPDK NVMe/TCP devices. Every interrupted performance run remains a failure.

## How to check a stopped fixture

Use a dedicated [capacity workload](live-churn.md), a complete journal and the surviving client's original sealed log. Require the [interruption diagnostic and final checksum](live-interruption.md#procedure). Keep the journal, credentials and log protected on an independent host. The checksum detects accidental changes, and anyone able to replace both the evidence and the checksum can change the result.

1. Fence the source and stop every writer. Confirm device identity, mapping, key limit and clock. Preserve the original bytes before starting anything that can expire or reclaim data. Follow the [stopped inspection instructions](offline-live.md#how-to-use-it) for transport and build options. Use `--cut` for a sealed interruption, `--stream` for fully drained traffic and neither flag only for the untouched load.
2. On the storage host, run the inspection on the stopped fixture. This example uses a four-owner circular log. Use the actual original mapping and key limit.

```sh
python3 -B tools/offline_live.py set "$run/test.set" "$run/ids.db" \
  --towerctl ./build/towerctl --shards 4 --keys 4063 --index dense \
  --cut "$run/stream.txt" > "$run/offline-cut.json"
```

3. Require a successful exit. Preserve the receipt, release the inspection attachment and start the same database in isolation without initialization. With the original authenticated client environment, verify every value and TTL. Compare the receipts with the log on the client.

```sh
python3 -B tools/live_churn.py verify-cut "$run/ids.db" "$run/stream.txt" \
  "$host" "$port" "$certs" --workers 4 > "$run/online-cut.json"
python3 -B tools/compare_cut.py "$run/stream.txt" "$run/offline-cut.json" "$run/online-cut.json"
```

A successful comparison reports `complete=false`. The scan finished, while the original load generator stopped early. Keep the failed performance result. Older network receipts without `pending_outcomes` cannot prove per-ID agreement.

## Which values can survive?

The [client log](../tools/live_cut.py) records the confirmed prefix of each socket. Split sockets keep a given key on one connection, including across wraps. The [offline reader](../tools/live_inspection.hpp) reverses the permutation for each published key. It checks the most recent confirmed version for that socket, or the initial version if the key has no confirmed SET. It also counts all confirmed visits. Only an unresolved SET on the right socket can supply a second candidate. GETs, queued work and explicit refusals never supply one.

For sockets partitioned by owner, the [log checker](../tools/live_schedule.py) hashes each candidate position at most once. It stops each lane at its furthest confirmed prefix or the end of the first permutation, whichever comes first. Each socket still has its own cutoff. In a [synthetic early interruption](../tests/live_versions.py) with 480 sockets, a planned trillion commands and 100 billion IDs, the checker made **670 owner lookups**. It matched the per-socket counts of a shorter drained schedule covering all possible confirmations. This reduces the cost of checking the log. Verification still visits the entire stored population.

The reader compares all 8 KiB of a retained record, verifies the expiry class and rejects a future expiry after the TTL wait. A missing key requires an eligible expired version. The reader checks bitmap holes as well as indexed records. A one-bit-per-ID bitmap, one owner index and at most one pending entry per socket suffice. The bitmap alone is 11.64 GiB at 100 billion keys.

| Offline field | What it records |
|---|---|
| `acknowledged_sets`, `sets`, `changed` | Verified SET replies in total, by owner and as distinct IDs changed by those replies. |
| `pending[].offset` | Zero-based offset from `live.first`. Only unresolved SETs appear. |
| `previous`, `attempted` | Exact version numbers allowed for this ID. Zero denotes the initial load. |
| `physical` | Which bytes remain on the stopped image, or `absent` if neither remains. |
| `outcome` | Which state a network reader should see after expiry. If both candidates expired it reads `indistinguishable`, even if one version remains on disk. |

The [comparison](../tools/compare_cut.py) rechecks the stream checksum, seed fingerprint, schedule, per-owner totals, observed key counts and each unresolved offset and outcome. A later overwrite or expiry can hide earlier data loss. An attempted value on disk does not prove the client received an acknowledgment. The public receipts omit the secret seed and device images, so independently comparing payload bytes requires fresh test data.

## Saved SPDK runs

| Case | Sockets | IDs | Acked SETs | Pending GETs | Previous | Attempted | Both expired | Retained expired | Absent | Source pages read |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| native-6 | 60 | 1,000 | 1,442 | 1 | 0 | 0 | 0 | 0 | 0 | 6,971 |
| seastar-6 | 60 | 1,000 | 1,441 | 25 | 4 | 0 | 0 | 0 | 0 | 6,944 |
| native-8 | 20 | 1,000 | 1,441 | 0 | 1 | 0 | 0 | 1 | 60 | 6,491 |
| seastar-8 | 20 | 1,000 | 1,441 | 17 | 3 | 0 | 0 | 1 | 60 | 6,482 |
| lanes/1-owner | 480 | 16,000 | 602 | 55 | 0 | 9 | 0 | 0 | 39 | 99,977 |
| pause/1-G | 20 | 16,000 | 2,404 | 17 | 0 | 3 | 0 | 0 | 153 | 113,062 |

A [fresh build and six new interruptions](results/offline-cut/repeat) produced 8,815 confirmed SETs and 19 uncertain attempts, following 8,771 confirmations and 20 uncertain attempts in the first six. Both runs used the same ID ranges. The totals count observations across tests, including repeated IDs.

| Case | Sockets | IDs | Acked SETs | Pending GETs | Previous | Attempted | Both expired | Retained expired | Absent | Source pages read |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| native-6 | 60 | 1,000 | 1,441 | 1 | 1 | 0 | 0 | 0 | 0 | 6,935 |
| seastar-6 | 60 | 1,000 | 1,442 | 21 | 2 | 0 | 0 | 0 | 0 | 7,601 |
| native-8 | 20 | 1,000 | 1,441 | 1 | 0 | 0 | 0 | 1 | 60 | 6,509 |
| seastar-8 | 20 | 1,000 | 1,441 | 18 | 2 | 0 | 0 | 1 | 60 | 6,509 |
| lanes/1-owner | 480 | 16,000 | 606 | 53 | 0 | 11 | 0 | 0 | 39 | 99,905 |
| pause/1-G | 20 | 16,000 | 2,444 | 17 | 0 | 3 | 0 | 0 | 153 | 113,701 |

In each run the four single-owner cases used a 1,600 request/s mixed schedule through the same authenticated proxy. The suffix gives the completed window that triggered the stop. The 60-connection runs disabled expiry. The 20-connection runs paused SETs for two seconds and resumed before the interruption. The [test](../ci/live_interruption.py) compared the original bytes with a separate Python replay, restored each backup to another blank virtual namespace and inspected it again. Native and Seastar each opened an independent copy. Both readers removed exactly one expired record in each timed case, writing 8,192 bytes per copy. The source and restored scans matched despite the controller change.

The [four-owner timeout tests](../ci/timeout_trial.py) stopped the server after the first completed window and resumed it before termination. A request can therefore commit after the timeout. The 480-connection run used a 16-request window per owner and compared paired GET/PTTL with an independent Python scan. The 20-connection run timed out before its planned read-only interval and also tested late shutdown confirmation. The tests do not establish when the 26 uncertain writes committed. Both timeout cases matched the stopped checks on each run.

Source pages count replay, the second sequential pass and six descriptor reads per owner in 4 KiB units. The [saved results](results/offline-cut) include separate counters for the original and replacement inspections. The target totals for an entire restart include the stopped inspection on that attachment. A fresh run can stop at a different prefix.

The [file tests](../tests/offline_cut.py) also exercise a missing persistent key, an older version, a wrong key, a refusal, a damaged seal, an unelapsed TTL and both expired candidates. The [schedule test](../tools/offline_schedule.cpp) checks the final possible SET on each of 500 split and 480 owner-routed sockets near the seven-day command limit. This is an arithmetic check. Actual capacity, direct PCIe, physical power interruption, endurance and independent-client tail latency still require separate measurements.

## Reproduce

Check the published receipts and exercise the comparison command without a database.

```sh
python3 -B ci/offline_cut_report.py
python3 -B tests/offline_cut_results.py
f=docs/results/offline-cut/lanes/1-owner
python3 -B tools/compare_cut.py "$f/stream.txt" "$f/offline-cut.json" "$f/reference.json"
```

For fresh images, use the [allocator container](allocator.md#reproduce) with CPUs through 12 available to the guest and no physical devices mounted. The [runner](../ci/offline_cut.sh) builds both runtimes and uses temporary file-backed namespaces.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/offline_cut.sh
```
