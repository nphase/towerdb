# Checking the complete workload before server restart

**The offline and network checks agreed on 36,000 key states after process loss.** Two four-owner runs and four single-owner runtime changes wrote zero bytes during offline inspection. Online recovery then removed 67 expired records that were still present on disk. Inspecting first preserves that evidence.

The [earlier unexplained audit](join-cleanup.md#one-unexplained-cold-audit) lost its original controller counters. A quiet restart can trigger cleaning or expire keys without a client write. A clean rerun cannot determine which happened previously. The new [runner](../ci/recovery_audit.py) saves the full offline result before starting the server and still enforces the separate cold activity audit.

## How to use it

This checker is specific to the [capacity workload](live-churn.md) and a complete SQLite journal from `live_capacity.py load --checkpoint-keys`. Keep the original journal and completed, refusal-free client log on independent storage. Use only the journal for an untouched initial load. For a mutated image supply the corresponding stream from one fully drained `live_churn.py run`. An interrupted client has unresolved writes. Use [interruption verification](live-interruption.md) for that case.

**Stop all writers and fence the source until inspection exits.** Confirm the transport, device identities, owner count and per-owner key limit. Synchronize the clock with the original host. Supply the server file prefix for a file set, including a one-shard set. For NVMe use an SPDK build on the storage host. These examples assume a build with OpenSSL.

```sh
cmake --build build --target towerctl

# Before churn, files named db.4.0 through db.4.3
python3 -B tools/offline_live.py file "$run/db" "$run/ids.db" \
  --towerctl ./build/towerctl --shards 4 --keys 4063

# After churn and process loss, before starting the network service
python3 -B tools/offline_live.py set "$run/test.set" "$run/ids.db" \
  --towerctl ./build/towerctl --shards 4 --keys 4063 \
  --index dense --stream "$run/stream.txt"
```

Use `tcp` or `pcie` and one transport string for a single namespace. Standard slots are the default. Use `compact` or `dense` only for circular logs. An index choice here is independent of the writer. Size memory for the largest owner and the coverage bitmap. The seed goes to the subprocess on standard input. Treat both the journal and the stream as private benchmark records.

Keep the successful JSON output with the test results, then start the server and repeat the [online verification](verification.md#using-the-checker). The online check exercises routing, RESP, visibility and expiry on the real service. A successful offline check proves the expected final state at inspection time. It cannot certify physical power loss, earlier superseded acknowledgments, exact historical expiry times, or arbitrary application data.

## What is checked

1. [The wrapper](../tools/offline_live.py) checks the journal cursor and checksum, binds the completed stream to the original seed, owner count and ID range, and waits one TTL interval before inspecting timed data.
2. [The inspector](../tools/inspection.hpp) opens files read-only with exclusive locks or attaches through SPDK. It checks all layouts and records both descriptors on each owner. Its replay device rejects writes and flushes. Other hosts must remain fenced even when local locks are available.
3. [Replay](../src/engine.cpp) validates record checksums and routing and rebuilds one index at a time. A second pass scans the same committed extents in log order. It selects current records by exact address in the index, skipping tombstones, superseded versions, wrap padding and unpublished pages. Every indexed record must be visited. A replay may fetch earlier values to resolve duplicate keys. The second pass reads each committed data page once.
4. [The value checker](../tools/live_inspection.hpp) recovers the final write version from the ID and regenerates all 8,192 value bytes. An unexpired key must be present with no TTL. A final timed SET may be absent or physically retained with the expected bytes and a positive deadline already elapsed when inspection began. The checker rejects wrong values, duplicate IDs, unexpected IDs, misplaced keys and missing persistent IDs.
5. One bit per ID tracks coverage across all owners. Every missing ID must have a final timed write. The independent Python schedule checks the expected total. All descriptors are read again before publishing any result. The runner checks controller writes independently and compares per-owner counts with the subsequent network scan.

## Results

The [saved receipts](results/offline-live) came from disposable file-backed SPDK NVMe/TCP devices on a shared ARM64 Linux guest. The four-owner tests used byte-identical starting images, four controllers, one target poller, 20 mTLS connections and no page cache. Each scheduled 153,000 GETs and 27,000 SETs over one minute. Both reached one full span of SET payload on every owner by cutoff. Both missed the 250 µs GET p99 target in every second. Two different runs cannot isolate a latency effect of the writer index.

Offline time includes stream validation, the TTL wait, attach, replay, byte verification and detach. Page counts use 4 KiB pages. The target also reads both descriptor pages three times per owner outside the replay view. Single-owner tests distinguish baseline reads on unused namespaces. The single-owner writers used dense slots, the first offline check used compact slots, and the other runtime reopened with standard slots. A second inspection followed shutdown. Hashes of the source image matched before and after each offline scan.

### Four owners after process loss

| Writer index | Persistent | Retained expired | Absent | Replay pages | Second pass pages | Target reads | Offline ms | Online writes B | GET p99 ms | Seconds over budget |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| standard | 15,001 | 0 | 999 | 53,834 | 49,521 | 4,561 | 905.564 | 0 | 1,046.479 | 60 |
| dense | 15,001 | 1 | 998 | 62,793 | 54,052 | 6,321 | 1,037.681 | 8,192 | 1,442.841 | 60 |

### Single-owner runtime changes

| Run | Writer | Persistent | Absent before | Retained expired | Absent after | Online writes B | Generation before | Generation after |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | native | 961 | 21 | 18 | 39 | 147,456 | 750 | 768 |
| 1 | seastar | 961 | 21 | 18 | 39 | 147,456 | 715 | 733 |
| 2 | native | 961 | 21 | 18 | 39 | 147,456 | 765 | 783 |
| 2 | seastar | 961 | 27 | 12 | 39 | 98,304 | 400 | 412 |

### Trigger with one live value

| Initial pages | Final pages | Online writes B | Quiet audit |
|---|---:|---:|---:|
| 15,683 | 15,683 | 0 | pass |
| 15,684 | 15,672 | 4,096 | rejected |

### Full ID range, schedule calculation only

| IDs | Commands | SETs | Changed | Final timed SETs | Version sum mod 2⁶⁴ | Seconds |
|---|---:|---:|---:|---:|---:|---:|
| 100,000,000,000 | 1,000,000,000,000 | 150,000,000,000 | 100,000,000,000 | 6,249,999,999 | 133,584,330,347,126,436 | 382.502 |

## Limits and next checks

The threshold fixture has one current 8 KiB value after thousands of older versions. Both sides passed the offline checks before and after restart. At 15,684 occupied pages the active server reclaimed twelve pages and wrote one descriptor, which correctly failed the quiet audit. The value survived and the inspection itself made no writes.

A full-range bitmap uses 12,500,000,000 bytes (11.64 GiB). The [schedule exercise](../tools/offline_schedule.cpp) walks the online verifier's forward permutation and checks the [reverse mapping](../tools/offline_schedule.hpp) for every resulting ID. It allocates neither the bitmap nor values. The one-trillion-command schedule represents 150 billion SETs. The checker compares final versions for each ID and independently checks counts and the version sum with Python. Actual single-host capacity still needs the full live load, churn, restart and verification. The device path here used NVMe/TCP. Repeat on directly attached storage and under physical power interruption.

## Reproduce

Check the archived tables and the negative tests from the repository root.

```sh
python3 -B ci/offline_report.py
python3 -B tests/offline_results.py
ctest --test-dir build -R '^(offline_fixture|offline_schedule|offline_stride|engine)$' --output-on-failure
```

For a new run use the [allocator image](allocator.md#reproduce) with 12 CPUs and no device mounts. The script builds both runtimes, starts isolated controllers, runs the schedule cross-check and prints new tables.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/offline.sh
```
