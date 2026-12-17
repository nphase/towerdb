# Packing live records during cleaning

**Packing reduced average engine page writes by 56.9%** in the [scheduled mixed-size workload](independent.md). SET p99 improved in every pair. GET p99 was higher in three of four pairs. Keep `--pack-reclaim` off by default while testing other distributions, including overwrites of packed keys.

## What changes

The circular cleaner traditionally seals the surviving records from each source extent separately. A short record followed by a 4 KiB value uses three pages across two extents. If the short record and the next header fit in page one, and their combined bytes fit in two pages, they can share the second extent's existing page budget.

The [optional packing policy](../src/engine.cpp) holds at most one partial page of survivors within the current slice. It charges that whole page against the space reserve before scanning another extent. It appends the next group only when its last 16-byte header stays entirely within page one and its original page count can hold both groups. Otherwise the partial page is sealed separately. All output extents remain contiguous and at most three pages long. The owner adjusts byte offsets and preserves expiry hints for every relocated index entry, including at a wrap. The maximum source budget remains four extents per slice.

Each merge saves one page relative to sealing those survivors separately. [INFO](server.md#multicore-nvme-reactors) counts these direct savings after the descriptor's final flush. The larger effect in this test came from moving the same cold records fewer times in subsequent laps. [Combining SPDK submissions](coalesce.md) is a separate option and stayed enabled in both arms. Packing uses the existing disk format, requires `--ring` and works with synchronous and asynchronous reclamation.

## Scheduled trials

We repeated the [independent read test](independent.md#workload) on the same virtualized ARM64 setup with one durable SPDK owner, 16 MiB of RAM-backed NVMe/TCP, scaled cleaning at 93%, 1,716 records, no value cache, 16,000 operations/s and 12 seconds per run. Each pair compares the same runtime and repeat number. **Single** seals survivors from each source extent separately. **Packed** adds `--pack-reclaim`. Runs for each runtime were ordered single, packed, packed, single. Only the first 16 keys were overwritten. All 567 one-page records in the untouched set eventually shared space with other survivors in every packed run.

| Run | Trigger | Refused | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Pages moved | Pages written |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| native-single-1 | 93% | 0 | 56.8 | 0.14 | 463.9 | 0 | 722,271 | 940,111 |
| native-packed-1 | 93% | 0 | 70.9 | 0.37 | 168.4 | 0 | 252,295 | 405,185 |
| native-packed-2 | 93% | 0 | 66.0 | 0.43 | 160.3 | 1 | 252,295 | 405,179 |
| native-single-2 | 93% | 0 | 88.4 | 13.99 | 1,902.6 | 1 | 721,011 | 938,676 |
| seastar-single-1 | 93% | 0 | 55.4 | 0.13 | 412.7 | 0 | 722,472 | 940,341 |
| seastar-packed-1 | 93% | 0 | 63.0 | 0.15 | 146.9 | 0 | 252,295 | 405,191 |
| seastar-packed-2 | 93% | 0 | 73.6 | 0.15 | 151.8 | 0 | 252,295 | 405,194 |
| seastar-single-2 | 93% | 0 | 70.0 | 0.40 | 540.7 | 0 | 722,055 | 939,858 |

The [eight runs](results/docker-packed.jsonl) accepted all 1,536,000 scheduled operations by their original deadlines. All 13,728 values matched after SIGKILL and native reopen with packing disabled. Percentiles start at scheduled arrival. The seconds column counts individual one-second windows that missed 250 µs GET p99.

| Mean per run through the INFO snapshot | Single | Packed |
|---|---:|---:|
| Engine pages read | 1,582,316 | 803,616 |
| Engine pages written | 939,747 | 405,187 |
| Pages relocated | 721,952 | 252,295 |

Counts include the identical preload and subsequent maintenance. Packing cut relocation by 65.1%. A packed run had 567 direct page savings and about 535,000 fewer total page writes on average. Treat this as a result for the specified hot set and immutable neighbors. This measures neither physical SSD write amplification nor NAND endurance. The widest GET p99.9 variation was in the native controls. Neither runtime has been qualified for sustained remote latency.

## Queued bursts

The [paused burst](prefix.md#mixed-record-sizes) put all 320 overwrites into a single backlog. All [eight runs](results/docker-packed-burst.jsonl) accepted every mutation and recovered all versions. Packing reduced average pages written by 16.1% through INFO. More maintenance can finish between the snapshot and process loss. These runs contribute no latency samples.

| Run | Trigger | Accepted | Refused | Limit hits | Joined SETs | Pages relocated | Pages written | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| native-single-1 | 93% | 320 | 0 | 0 | 179 | 3,498 | 10,239 | 1,716 |
| native-packed-1 | 93% | 320 | 0 | 0 | 116 | 1,974 | 8,588 | 1,716 |
| native-packed-2 | 93% | 320 | 0 | 0 | 116 | 1,974 | 8,588 | 1,716 |
| native-single-2 | 93% | 320 | 0 | 0 | 179 | 3,498 | 10,239 | 1,716 |
| seastar-single-1 | 93% | 320 | 0 | 0 | 179 | 3,507 | 10,249 | 1,716 |
| seastar-packed-1 | 93% | 320 | 0 | 0 | 116 | 1,980 | 8,595 | 1,716 |
| seastar-packed-2 | 93% | 320 | 0 | 0 | 116 | 1,974 | 8,588 | 1,716 |
| seastar-single-2 | 93% | 320 | 0 | 0 | 179 | 3,507 | 10,249 | 1,716 |

## Recovery

The [crash tests](../tests/crash.cpp) check the last legal header position, a one-byte overflow, a boundary at exactly two pages, four-way packing, colliding fingerprints, expiry, overwrites, deletes and space at the relocation reserve. All 8,193 allowed value lengths passed with packing on and off, crossing 294 wraps per sweep.

The interruption tests vary the write prefix and interrupt individual transfers, flushes, descriptor publication and reuse near a wrap. Recovery has to return an allowed atomic state and retain every acknowledged update.

| Publication path with packing enabled | Simulated cuts | After ACK |
|---|---:|---:|
| Synchronous | 4,060 | 1,250 |
| Asynchronous | 9,160 | 3,790 |
| Asynchronous with combined submissions | 13,665 | 5,655 |
| Total | 26,885 | 10,695 |

A [two-owner file test](../tests/snapshot.py) waits for both owners to publish packed records, replaces one sibling per owner and deletes another, kills the server and verifies all 128 keys after offline backup and restore with packing off. These checks cover process loss and simulated device faults. Physical power cuts and restoration on independently powered replacement SSDs remain open.

## Reproduce

Use the [same isolated fixture](independent.md#reproduce) with at least twelve guest CPUs. To replay the archived tables and corruption tests, run `python3 -B tests/prefix_results.py`. To collect new results, use a fresh output directory.

```sh
out=$(mktemp -d)
for suite in prefix-width-pack prefix-reads-pack; do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
        towerdb-allocator bash /src/ci/stall.sh "$suite" || exit 1
done
python3 -B ci/prefix_report.py --pack "$out"
python3 -B ci/independent_report.py --pack "$out"
ctest --test-dir build -R '^(crash|snapshot|ops|prefix_results)$' --output-on-failure
```
