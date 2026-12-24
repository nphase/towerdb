# Making room for one atomic batch

**All 1,600 six-key batches passed with server pacing.** Without pacing, 423 of 1,600 batches returned storage-capacity errors. The improvement came mainly from letting the cleaner catch up during writer-only bursts. The option remains disabled by default. In eight short runs with a concurrent reader, GET p99 ranged from 431 to 851 µs. These closed-loop measurements answer a different question from the [scheduled 85/15 test](trim-prefix.md#where-get-time-went).

## Why an overwrite can fail

An [initial ordered test](trim-prefix.md#ordered-overwrites-on-two-runtimes) hit a capacity error on the Seastar control. At the largest record size each six-key MSET needs 18 new pages before it can obsolete any old ones. A normal cleaning slice processes at most four extents, freeing at most 12 data pages. It can free nothing if the old records still have to move. Group pacing already helped ordinary SETs. A single MSET could still reach the engine's all-or-nothing reservation check before enough obsolete pages had left the log.

With `--ring --async-reclaim --group-sets 8 --pace-groups` and the [normal asynchronous write prerequisites](server.md), the [reactor](../src/reactor.hpp) checks the whole MSET or MSETNX charge. Group sizes above one qualify. It uses the same rounded page count per pair as [batch admission](../src/engine.cpp), plus the existing write reserve. It neither borrows relocation space nor probes keys in this check.

- A batch that fits proceeds normally. A batch that could never fit on an empty log receives no extra cleanup allowance.
- An eligible cleaner can work ahead of the queued batch. A running automatic pass can continue below its trigger if the next bounded slice could still help. In a 64-page test the first slice reduced occupancy from 54 to 42 data pages. That was below the 43-page trigger, yet another slice was necessary to fit 18 pages plus the reserve.
- After at most 16 extra slices the owner hands control back to the foreground. Conflicts, key limits and capacity checks still apply when it executes the command once. A long prefix of entirely live records can exhaust that allowance. No partial batch or internal mutation retry is permitted.
- Check `ring_extra_slices`, `ring_extra_runs`, `ring_extra_max_ns`, `ring_limit_hits` and `storage_refusals`. Extra time excludes the initial cleanup slice. The limit bounds the number of slices. Elapsed time depends on each slice.

## Writer only

Each trial used one owner with an eight-byte index, 512 pages, 120 distinct 256-byte keys, 8 KiB values, no record cache and prefix trimming disabled. The [driver](../ci/batch_pressure.py) pipelined 20 MSETs per lap for ten laps. It sent all 200 commands without checking occupancy or retrying errors. Start is the configured cleaning threshold. Each run used SPDK NVMe/TCP to a temporary file in RAM inside a shared Linux guest. Both runtimes used batched MSET data writes, asynchronous reclamation and combined cleaner reads.

| Owner | Start | Pacing | ACKs | Refused | Extra slices | Longest extra µs | Writer ms | GETs | GET p99 µs | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 95% | off | 77 | 123 | 0 | 0.0 | 59.15 | 0 | — | 120 |
| Native | 95% | on | 200 | 0 | 87 | 128.5 | 78.92 | 0 | — | 120 |
| Seastar | 95% | on | 200 | 0 | 87 | 137.3 | 91.51 | 0 | — | 120 |
| Seastar | 95% | off | 79 | 121 | 0 | 0.0 | 66.05 | 0 | — | 120 |
| Native | 75% | off | 125 | 75 | 0 | 0.0 | 68.95 | 0 | — | 120 |
| Native | 75% | on | 200 | 0 | 53 | 99.1 | 78.35 | 0 | — | 120 |
| Seastar | 75% | on | 200 | 0 | 50 | 720.2 | 273.40 | 0 | — | 120 |
| Seastar | 75% | off | 110 | 90 | 0 | 0.0 | 70.16 | 0 | — | 120 |

At the 95% trigger the two controls refused 244 of 400 commands. Both paced runs used 87 extra slices and accepted all 400. At 75% the two controls refused 165. With pacing, all 400 succeeded. The elapsed writer times include refusals, which are cheaper than successful durable commits. Host work on the fault suite also overlapped part of this comparison. These short runs cannot establish a throughput ranking.

## With one competing reader

A second connection repeatedly fetched the first key while the writer ran. It accepted only complete values for that key from the seeded or generated versions. GET time includes the Python client and local transport. The reader waited for each reply before scheduling the next request. Samples include the handshake GET before the writer starts and any outstanding GET when it finishes.

| Owner | Start | Pacing | ACKs | Refused | Extra slices | Longest extra µs | Writer ms | GETs | GET p99 µs | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Native | 95% | off | 186 | 14 | 0 | 0.0 | 90.94 | 480 | 556.2 | 120 |
| Native | 95% | on | 200 | 0 | 8 | 83.9 | 88.43 | 495 | 482.5 | 120 |
| Seastar | 95% | on | 200 | 0 | 0 | 0.0 | 94.19 | 296 | 682.5 | 120 |
| Seastar | 95% | off | 200 | 0 | 0 | 0.0 | 99.28 | 301 | 647.8 | 120 |
| Native | 75% | off | 200 | 0 | 0 | 0.0 | 85.13 | 483 | 431.0 | 120 |
| Native | 75% | on | 200 | 0 | 0 | 0.0 | 90.74 | 479 | 465.6 | 120 |
| Seastar | 75% | on | 200 | 0 | 0 | 0.0 | 95.58 | 280 | 666.5 | 120 |
| Seastar | 75% | off | 200 | 0 | 0 | 0.0 | 98.24 | 277 | 851.2 | 120 |

The reader made progress in all eight runs. The controls refused only 14 of 800 requests. Pacing used extra slices in just one of the four enabled runs. This sensitivity to interleaving makes a paired sustained test with independent arrival times important before changing defaults.

## Recovery and checks

All 16 runs reopened on the other runtime. Every recovered value matched the last acknowledged batch for its six-key group and had no expiry. Cold checks wrote zero bytes. The [report](../ci/batch_report.py) checks the 120 recovered keys per run, accepted and refused totals, versions, bounded slices, wraps and page accounting from controller writes. The [raw results](results/batch-pressure.jsonl) include the last accepted version for each group.

The [reactor tests](../tests/reactor.cpp) check both commands with mixed-case names, a dependent GET, the all-live refusal case and cold replay. The [crash model](../tests/crash.cpp) checks every key across two cleanup slices, a wrapping six-key publication and another cleanup. It passed 585 flush and 525 descriptor-FUA traces, including 315 interruptions after ACK. A cut before ACK may recover either complete version. After ACK only the new version is valid. Physical power interruption remains untested.

Regenerate both tables with `python3 -B ci/batch_report.py`. For new trials use the [allocator image](allocator.md#reproduce) and a temporary output directory.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash /src/ci/trim_prefix.sh pressure
python3 -B ci/batch_report.py "$out"/trim.*/pressure.jsonl
```
