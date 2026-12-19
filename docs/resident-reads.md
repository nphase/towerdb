# Resident reads and response delivery

The [descriptor experiment](descriptor-rotation.md) reduced severe stalls on a virtual SSD. Most GETs still exceeded 250 µs. This trial separates two questions. What changes if the owner never has to read from the SSD? How fast can these same connections deliver comparable replies without involving a database?

## Controls

Each database minute uses four owners with 128 MiB of log space each and [512 rotating descriptors](descriptor-rotation.md) per owner. The cache treatment changes one setting, from zero to 128 MiB per owner. Every slot has room for all its data pages. The log still wraps and cleaning still runs. SETs still wait for both flushes. We record backend page reads after startup, including preload, overwrites, expiration and cleaning. In the resident treatment the verifier requires zero backend reads, zero cache misses and a per-owner reconciliation of all scheduled GETs. Missing keys and records staged for publication can be served without requesting a page.

For each trial we use 58,000 keys, 20 persistent mutual TLS sockets, two client pollers and a 60-second open-loop schedule at 16,000 commands per second. There are 816,000 GETs and 144,000 durable SETs, including PX 100 expirations. The ledger checks the actual replies. We kill the process, discard all cache state and check the values and expiries of all 58,000 keys with the cache disabled on restart. The PCIe version requires the same [guarded controller reset](remote-ssd.md#procedure) as earlier SSD trials.

### Response control

Before each measured minute the scratch client replays just the first ten seconds of GET slots on the same established connections. For these 136,000 slots it sends `SIZ`, a test-only request with the same encoded length and key as GET. For the other 24,000 slots it sends nothing. The scratch server returns a deterministic RESP bulk string from the connection's core. The client checks every byte, including the key ID, using the usual polling and TLS path. There are 45,329 replies of 1 KiB, 45,235 of 4 KiB and 45,436 of 8 KiB. These are all full-sized responses, including for keys that might later expire.

This is a delivery control. It includes client scheduling, TLS, sockets, server event processing, parsing and response construction. It omits lookup, owner handoff, concurrent writes and cleaning. Its results are separate from database performance and recovery totals. It runs before the mixed workload, so a change in network conditions within a trial could affect the comparison. Never subtract the two p99 values to estimate a stage duration.

The probe exists only on scratch slots 62–73 after authentication. Production servers have no SIZ command. No GET or SET changes semantics. A full cache for a small test log is a diagnostic control. At 100 billion records, keeping all data resident would defeat the intended storage design.

### Smaller caches

A second schedule uses 64, 124, 124 and 64 MiB per owner in that order. Both budgets allow eviction. It uses no timing recorders. Every owner must serve some GETs from the SSD and some from cache. The three counts for GETs submitted to storage, served by a planned cache lookup and handled without a plan must sum to the owner's scheduled reads. Page hits also include maintenance and overwrite lookups. Report the two populations separately.

## Local check

Both [Docker controls](results/docker-cache.jsonl) used SPDK over NVMe/TCP with a temporary memory filesystem and loopback TLS. The cache eliminated backend reads. The cached run was slower on this host. Each missed the target in five one-second windows. Both verified all replies, accepted all 144,000 durable SETs, then checked 58,000 states on cold restart. Use these two runs to check the fixture. The target itself was in RAM, both ends shared a kernel, and the two controls ran only once.

| Cache MiB | Hits in pages | Backend pages read | SIZ p99 µs | GET p99 µs | SET p99 µs | Late GETs |
|---:|---:|---:|---:|---:|---:|---:|
| 512 | 3,123,438 | 0 | 79.5 | 215.0 | 410.6 | 7,096 |
| 0 | 0 | 3,123,980 | 96.6 | 189.4 | 337.9 | 5,575 |

The two later [partial cache checks](results/docker-partial.jsonl) also recovered all 58,000 states each without a refusal. At 256 MiB total, GET p99 was 30.11 ms and round-trip p99 was 520 µs. At 496 MiB those numbers were 22.84 ms and 400 µs. The second response probe alone had a scheduled p99 of 205.26 ms, before mixed traffic started. The largest GET took 311 ms in the first run, which had 2,151 outstanding requests at the end of second 24. These local runs illustrate how a short pause can affect many subsequent requests. They cannot establish what triggered the [original remote incident](remote-ssd.md#what-caused-the-47-ms-tail).

An initial harness run used a validator loaded before the cache fields were added. A subsequent run found six more successful GETs than planned cache lookups. The [engine](../src/engine.cpp) can read staged records directly. The revised [reactor counters](server.md) separate those reads and absent keys from planned cache hits. The table includes only reruns that reconciled the entire workload.

## Reproduction

In an isolated SPDK test container with CPUs 0–11, no external networking and a 2 GiB temporary memory filesystem for sparse targets, run from the build directory.

```sh
cmake --build . --target towerd_scratch towerctl_scratch latency_scratch rotation_tests
./rotation_tests
python3 -B /src/ci/maintenance_trial.py resident --cache 5
python3 -B /src/ci/maintenance_trial.py uncached --cache 6
python3 -B /src/ci/maintenance_report.py --collect resident uncached > local.jsonl
python3 -B /src/ci/maintenance_report.py --results local.jsonl
```

For two hosts follow the [disposable PCIe procedure](remote-ssd.md#procedure) with `--pcie-cache` in place of `--pcie`. Use `latency_scratch` on the client and a fresh namespace of at least 129 GiB. Keep the controller and serial checks. The eight trials occupy separate 2 GiB reservations beginning at 114 GiB. The per-owner cache sizes are 0, 128, 128, 0, 128, 0, 0 and 128 MiB. Trials 1, 2, 5 and 6 have recording enabled. The harness balances order within each pair of traced and untraced treatments.

```sh
python3 -B ci/wire_report.py --pcie-cache --separate-kernels --collect /out > schedule.jsonl
python3 -B ci/wire_report.py --pcie-cache --separate-kernels --results schedule.jsonl
python3 -B ci/maintenance_report.py --cache /out > intervals.jsonl
python3 -B ci/maintenance_report.py --results intervals.jsonl
python3 -B ci/cache_report.py intervals.jsonl
```

For the four smaller-cache trials use `--pcie-partial` in place of `--pcie-cache`, and `--partial` in place of `--cache` for the maintenance report. These reservations use slots 70–73 starting at 130 GiB and need at least 137 GiB. Keep the two schedules separate. For isolated local controls, use `maintenance_trial.py` with `--cache 9` and `--cache 10`.
