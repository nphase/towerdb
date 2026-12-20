# Rotating commit descriptors on disposable storage

The [write-order experiment](write-order.md) identified repeated writes to two pages as a source of long delays on a virtual controller. This test moves the database's two logical commit pages through 512 physical locations. It keeps both flushes and checks acknowledged writes after a process kill.

The native server now has a [separate opt-in layout for NVMe sets](rotated-set.md) with permanent guards, offline conversion and rollback. The results here concern the disposable single-controller fixture.

## Matched remote results

**Rotating through 512 pages cut scheduled GET p99 by 47–50% in all four matched pairs.** On this pair of VMs, the worst second in each rotating run still exceeded 1 ms. The two-page runs missed the 250 µs deadline on 96.26% of GETs and the rotating runs on 96.22%. Keep this a test-only format.

The [eight trials](results/gce-rotation.jsonl) ran on December 19, 2026 on a fresh N2 server and a separate N2 client in us-central1-a. Both used Ubuntu 24.04 with Linux 7.0.0-1021-gcp. The server used SPDK 25.05, one guest Local SSD controller, four owners, no page cache and active cleaning. Each trial scheduled 16,000 commands per second for 60 seconds over 20 persistent mutual TLS connections. The 58,000-key working set included three record sizes and expiry. Each pair held tracing fixed. The second pass reversed the two treatments within each pair.

- All 7,680,000 commands completed, including **1,152,000 durable SETs with zero refusals**. All eight forced restarts after the controlled reset passed 464,000 key checks. The first verification was delayed by the [parser correction](#first-remote-verification).
- **13,548 late descriptor writes in the two-page traces fell to 64 in the rotating traces.** The rate fell from approximately 2.85% to 0.0132%, a 99.54% reduction. The counts come from 475,008–475,010 and 484,148–484,150 publications during complete seconds, respectively. Foreground descriptor stages lasting at least 1 ms fell from 5,031 to zero. Late data writes rose from 359 to 397.
- Total time that GETs waited for earlier replies fell by 79.8–82.6% across pairs. Time behind SETs accounted for 59–61% of cumulative latency in the slowest 1% of GETs on the two-page runs. That share dropped to 24–25% with rotation.
- The [47 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) did not recur. No GET in any of these eight minutes exceeded 12.28 ms. This comparison links descriptor placement to repeatable client delays. It cannot establish the initiating event in the seven earlier bursts.

### What keeps GETs above 250 µs?

**The normal path already exceeds the target.** The four 512-page runs recorded 3,140,658 late GETs out of 3,264,000. For 3,108,889 of those misses the dispatch delay was below 250 µs and the round trip alone reached or exceeded it. The two-page runs recorded 3,142,019 misses. All 480 one-second windows missed the p99 goal.

For the two traced 512-page runs, the [per-request accounting](results/gce-rotation-read-path.jsonl) found the following. These sensitivity checks retain every other duration observed on the same request and then rerank the results. Actual changes could alter the workload and scheduling.

| Time retained | Trial 2 p99 µs | Trial 5 p99 µs |
|---|---:|---:|
| Scheduled GET | 800.8 | 816.1 |
| Round trip only | 699.4 | 705.5 |
| Less owner queue and recorded handoffs | 542.7 | 545.8 |
| Also remove read I/O | 312.3 | 316.9 |
| Round trip less entire recorded server interval | 289.3 | 293.4 |

This last residual alone reached 250 µs on 25,712 and 29,485 GETs. It includes client work, transport, TLS and any server activity outside the timestamps. Send and receive work can overlap. It cannot be attributed entirely to the network. The residual was lower on the [previous pair of hosts](read-path-budget.md). The [resident read trial](resident-reads.md) compares a full cache and a response of the same size without a database lookup on the same endpoints.

### Trial details

The first table uses scheduled arrival through verified reply for GETs and SETs, with separate round-trip and 8 KiB columns for GETs. Changes in the second table use the two-page arm of the same pair as the denominator. The third uses [callback timings](ssd-commands.md) from complete seconds. A late write takes at least 250 µs. Aligned groups are four overlapping late writes with starts spread over at least 250 µs and callbacks less than 50 µs apart. The final two columns cover the slowest 8,160 GETs per run, including bounds on cumulative waiting during the descriptor stage of an earlier SET.

| Trial | Pages | Trace | GET p99 µs | RTT p99 µs | 8 KiB p99 µs | SET p99 µs | GET p99.9 ms | Worst second p99 ms | Late GETs | Missed seconds |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2 | yes | 1,521.7 | 746.5 | 1,554.4 | 3,174.4 | 3.031 | 2.687 | 785,858 | 60 |
| 2 | 512 | yes | 800.8 | 699.4 | 835.6 | 1,863.7 | 1.524 | 1.186 | 785,273 | 60 |
| 3 | 512 | no | 828.4 | 704.5 | 873.5 | 1,923.1 | 1.604 | 1.337 | 784,351 | 60 |
| 4 | 2 | no | 1,652.7 | 752.6 | 1,701.9 | 3,313.7 | 3.469 | 3.342 | 785,512 | 60 |
| 5 | 512 | yes | 816.1 | 705.5 | 849.9 | 1,892.4 | 1.546 | 1.186 | 785,438 | 60 |
| 6 | 2 | yes | 1,546.2 | 739.3 | 1,570.8 | 3,215.4 | 3.080 | 2.224 | 784,744 | 60 |
| 7 | 2 | no | 1,613.8 | 757.8 | 1,640.4 | 3,285.0 | 3.326 | 3.457 | 785,905 | 60 |
| 8 | 512 | no | 806.9 | 703.5 | 848.9 | 1,876.0 | 1.532 | 1.278 | 785,596 | 60 |

| Two-page trial | 512-page trial | GET p99 change | SET p99 change | Total blocked GET time change | Changes in late GET count |
|---:|---:|---:|---:|---:|---:|
| 1 | 2 | -47.4% | -41.3% | -80.4% | -585 |
| 4 | 3 | -49.9% | -42.0% | -81.7% | -1,161 |
| 6 | 5 | -47.2% | -41.1% | -79.8% | +694 |
| 7 | 8 | -50.0% | -42.9% | -82.6% | -309 |

| Trial | Descriptor count bounds | Late descriptors | Late data writes | Aligned / four | Foreground descriptor stages ≥1 ms | Prior SET share | Prior SET descriptor seconds |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 237,421–237,422 | 6,626 | 138 | 162/326 | 2,406 | 59.3% | 2.975–3.301 |
| 2 | 242,179–242,180 | 37 | 185 | 0/0 | 0 | 24.1% | 0.210–0.220 |
| 5 | 241,969–241,970 | 27 | 212 | 0/0 | 0 | 24.7% | 0.216–0.228 |
| 6 | 237,587–237,588 | 6,922 | 221 | 142/320 | 2,625 | 61.3% | 3.145–3.485 |

Both the schedule and the detailed timing report reproduced byte for byte on a second machine from the eight verified summaries and four full recordings. SHA-256 digests are recorded in the [timing archive](results/gce-rotation.jsonl) for each trace.

## Format boundary

The explicit scratch binaries and the [loopback interruption fixture](publication-cuts.md) understand these test regions. The production server still alternates its two original pages. Never point either scratch binary at data you want to keep. There is no migration or in-place conversion.

- Both layouts have the same four 128 MiB logical slices. Logical pages 2 and above retain their original positions. The first two physical pages of each slice stay zero. A separate 8 MiB reservation after the four slices contains 512 pages per owner. The control uses only the first two pages there.
- The [SPDK path](../src/nvme.cpp) translates the generation to a physical slot by taking the remainder modulo 2 or 512. Data, flush, descriptor, flush and the acknowledgment boundary are unchanged. Both synchronous and asynchronous descriptor writes use the same translation.
- The [test codec](../tests/rotation.hpp) checks the engine checksum, generation, owner and logical slot. It stamps a separate magic, trial number, rotation width and CRC32C. A valid page for another owner, trial, width or physical slot is fatal. A write error fences the owner.
- On open, scan all 512 reserved pages per owner, including the control's unused space. Require a consecutive history through the newest intact generation. A torn or empty page is permitted in the next victim slot, which can contain the single interrupted publication. Older holes and multiple damaged pages stop recovery. Translate the most recent logical descriptors back to the engine's on-disk encoding and run its usual geometry and record validation.
- On initialization, require an empty reservation and blank slices. Initialization refuses a region that already contains committed descriptors. This experiment assumes at most one interrupted descriptor per owner. It cannot distinguish an interrupted write from a subsequently damaged newest page. A separate acknowledgment ledger and physical fault testing remain necessary.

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

After the first two-page trial on [dc98dac](https://github.com/nphase/towerdb/commit/dc98dac2f3a0b278a8f1de6d6f1a40755a7ca266), the summary reader attempted to parse a per-request CLIENT record as a list of counters. The client had delivered its ledger and the fixture had killed the database process. Recovery had not yet reattached. The [parser](../ci/fill_report.py) now routes those lines to the trace analyzer for both traced trial names. Untraced cases still reject them. Running verification on the original region and ledger, with the guarded reset, checked 58,000 states. The server and workload binaries stayed unchanged. The interruption extended the gap between the first two trials.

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
python3 -B "$ROOT/ci/rotation_report.py" rotated.jsonl
python3 -B "$ROOT/ci/read_path_budget.py" --rotation --collect "$OUT" > reads.jsonl
python3 -B "$ROOT/ci/read_path_budget.py" --rotation --results reads.jsonl
```
