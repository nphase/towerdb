# Rotating commit descriptors on disposable storage

The [write-order experiment](write-order.md) identified repeated writes to two pages as a source of long delays on a virtual controller. This test moves the database's two logical commit pages through 512 physical locations. It keeps both flushes and checks acknowledged writes after a process kill.

## Format boundary

Only the explicit `towerd_scratch` and `towerctl_scratch` binaries understand these test regions. The production server still alternates its two original pages. Never point either scratch binary at data you want to keep. There is no migration or in-place conversion.

- Both layouts have the same four 128 MiB logical slices. Logical pages 2 and above retain their original positions. The first two physical pages of each slice stay zero. A separate 8 MiB reservation after the four slices contains 512 pages per owner. The control uses only the first two pages there.
- The [SPDK path](../src/nvme.cpp) translates the generation to a physical slot by taking the remainder modulo 2 or 512. Data, flush, descriptor, flush and the acknowledgment boundary are unchanged. Both synchronous and asynchronous descriptor writes use the same translation.
- The [test codec](../tests/rotation.hpp) checks the engine checksum, generation, owner and logical slot. It stamps a separate magic, trial number, rotation width and CRC32C. A valid page for another owner, trial, width or physical slot is fatal. A write error fences the owner.
- On open, scan all 512 reserved pages per owner, including the control's unused space. Require a consecutive history through the newest intact generation. A torn or empty page is permitted in the next victim slot, which can contain the single interrupted publication. Older holes and multiple damaged pages stop recovery. Translate the most recent logical descriptors back to the engine's on-disk encoding and run its usual geometry and record validation.
- On initialization, require an empty reservation and blank slices. A region can never be initialized again once a descriptor has been published. This experiment assumes at most one interrupted descriptor per owner. It cannot distinguish an interrupted write from a subsequently damaged newest page. A separate acknowledgment ledger and physical fault testing remain necessary.

## Validation

The [fault test](../tests/rotation.cpp) uses the engine's real circular log and a volatile device model. It interrupts an overwrite or a cleaner publication after generations 511, 512 and 513, including both sides of the 512-slot wrap. It covers twelve prefix lengths for torn transfers, both layouts and four interruption points. All **576 simulated interruptions and 144 acknowledged controls** passed. Each recovery also publishes another value and reopens again. Separate checks reject incorrect geometry, identity, placement and discontinuous history.

The [Linux SPDK test](../tests/rotation_tcp.py) places a private NVMe/TCP service over sparse AIO files. It writes maximum-sized keys and values, kills the server, reads the descriptor generations directly from the backing file, then reopens, checks all values, writes again and kills the server a second time. Across the two layouts it checked 4,248 durable SETs, four process kills and 256 recovered values. These are software interruption tests with power maintained.

## Local workload

The [two local minutes](results/docker-rotation.jsonl) used four owners, 20 persistent mutual TLS connections, 58,000 mixed records, 16,000 commands per second and 100 ms expiry on one in sixteen SETs. Both arms had the page cache disabled and active cleaning. Each accepted 144,000 durable SETs without refusals and verified 58,000 key states after SIGKILL. The SPDK AIO files were on a temporary memory filesystem in the same Docker VM as the client.

| Descriptor pages per owner | GET p99 µs | GET p99.9 ms | 8 KiB p99 µs | Worst second p99 ms | Seconds missing 250 µs | SET p99 µs |
|---:|---:|---:|---:|---:|---:|---:|
| 2 | 180.5 | 4.46 | 186.9 | 23.04 | 1 | 321.0 |
| 512 | 236.0 | 9.76 | 242.4 | 46.92 | 9 | 401.9 |

The larger rotation was slower in this single local pair. Both aggregate p99s passed while individual seconds missed. This target does not exercise the virtual PCIe controller that produced the slow descriptor writes. Keep these results as a recovery and timing check.

## First remote verification

After the first two-page trial on [dc98dac](https://github.com/nphase/towerdb/commit/dc98dac2f3a0b278a8f1de6d6f1a40755a7ca266), the summary reader attempted to parse a per-request CLIENT record as a list of counters. The client had delivered its ledger and the database had been killed. Recovery had not yet reattached. The [parser](../ci/fill_report.py) now routes those lines to the trace analyzer for both traced trial names. Untraced cases still reject them. Running verification on the original region and ledger, with the guarded reset, checked 58,000 states. The server and workload binaries stayed unchanged. The interruption extended the gap between the first two trials.

## Reproduction

In an isolated SPDK container with no external networking, run the following from the build directory. Use a fresh temporary memory filesystem with at least 2 GiB available for sparse files, and expose CPUs 0 through 11. The test target can accept unauthenticated loopback connections.

```sh
cmake --build . --target towerd_scratch towerctl_scratch latency_scratch rotation_tests
./rotation_tests
python3 -B /src/tests/rotation_tcp.py
python3 -B /src/ci/maintenance_trial.py control --rotation 1
python3 -B /src/ci/maintenance_trial.py rotating --rotation 2
python3 -B /src/ci/maintenance_report.py --collect control rotating > paired.jsonl
python3 -B /src/ci/maintenance_report.py --results paired.jsonl
```

For separate hosts, follow the [disposable PCIe procedure](remote-ssd.md#procedure), including the explicit serial, isolated controller and external reset hook. Use `--pcie-rotation` everywhere the base procedure uses `--pcie`. Build `latency_scratch` on the client. Slots 54–61 occupy eight separate reservations starting at 98 GiB, with 2 GiB between starts. The run order uses 2, 512, 512, 2, 512, 2, 2 and 512 pages. Trials 1, 2, 5 and 6 record client requests and owner timing. The others measure without recorders. Check the client ledger, recovery and both reports before discarding raw files.

```sh
python3 -B "$ROOT/ci/maintenance_report.py" --rotation "$OUT" > rotated.jsonl
python3 -B "$ROOT/ci/maintenance_report.py" --results rotated.jsonl
```
