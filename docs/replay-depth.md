# Bounded read-ahead during SPDK recovery

**Eight reads in flight shortened replay in both single-owner runtimes.** With an added 100 µs per read, native replay fell from 167–169 ms to 74 ms. Seastar fell from 173–192 ms to 78–79 ms. With four native owners, the slowest owner's time fell from 505–672 ms at depth one to 456–490 ms at depth eight. Depth four had the slowest individual run. These are local, process-cold measurements on RAM-backed NVMe/TCP. Keep depth one as the default.

## Using the option

Set `--replay-depth N` on an SPDK reactor when opening an existing database. The accepted range is 1–8. The native server accepts one or many owners. The experimental Seastar server accepts one. A file backend or non-reactor server rejects values above one. Omit the option to revert at the next restart. There is no change to the disk format, commit protocol, client API or foreground `--read-depth`.

- At depth one the owner uses the existing synchronous 32-page scan. At depths two through eight the [queue](../src/replay_queue.hpp) submits up to N windows of at most 32 pages each. One window is 128 KiB. At eight, allow an extra 1 MiB of DMA per owner for the duration of startup, or 64 MiB across 64 owners. The regular decode buffer and the index remain separate.
- The [engine](../src/engine.cpp) bounds each refill by the end of the contiguous committed range. A later window may complete first, but the decoder always consumes the next window in log order. At most two pages of an incomplete record carry over. The scan drains before skipping a wrap gap and never fetches an unused suffix or the other bank.
- [SPDK](../src/nvme.cpp) keeps the callback state and DMA slot for each outstanding window separate from ordinary reads. An index candidate can trigger a synchronous full-key comparison on the same queue pair. Its polls may complete later scan windows without changing their order. A successful open releases the scan DMA before foreground work. An error fences startup. If teardown runs with outstanding reads, the queue pair is freed before the buffers.
- INFO exposes `replay_depth` and per-owner `replay_ns`, `replay_pages`, `replay_windows` and `replay_peak`. With multiple owners prefix the latter four names with `reactor_N_`, using a zero-based owner ID. The timer surrounds engine construction, including allocation, metadata validation and index rebuild. It excludes controller attach, group preflight, TLS and client connection. Peak counts submitted windows awaiting consumption, including those whose callbacks have already run. Pages and windows exclude metadata and full-key probes.

## Identical images across 24 restarts

Each population used 256-byte binary keys, 8 KiB versioned values, a circular log, the eight-byte index and durable acknowledgments. We loaded seven keys at a time per owner with MSETNX and used MSET to replace every 32nd key on that owner, starting at zero. The last batch could be shorter. We killed the writer after the final acknowledgment and restarted the target for each open. Each run began with an empty index and checked the count and every byte returned by MGET against the intended final version. There were **1,703,936 successful key checks** across 24 opens. This counts repeat checks of the same two populations.

| Owners | Keys | Replaced | Generations | Scanned pages | Windows | Extra probes | Target reads | Target bytes |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 | 196,608 | 6,146 | 28,971 | 608,262 | 19,009 | 15 | 25,266 | 2,575,798,272 |
| 1 | 8,192 | 256 | 1,209 | 25,344 | 792 | 1 | 1,063 | 107,139,072 |

The [reporter](../ci/replay_depth.py) reconstructs the per-owner counts, expected generation totals, committed pages and number of refills. It checks the read totals against the fixture's attach probes, descriptor reads and full-key comparisons. Each replaced key needs a full-key check during replay. Extra probes count candidate reads above that number. Totals include the target's startup reads on all four backing files, including unused namespaces. The table uses the no-delay runs. The delay layer adds three startup reads of ten pages in total. Reads and bytes matched at equal settings, the target observed zero writes during recovery or verification and the final image hashes matched.

## Four owners with rotated descriptors

| Run | Depth | Slowest owner ms | Client ready ms | Verified |
|---|---:|---:|---:|---:|
| 1 | 1 | 505.13 | 675.67 | 196,608 |
| 2 | 4 | 1217.67 | 1374.71 | 196,608 |
| 3 | 8 | 456.43 | 647.32 | 196,608 |
| 4 | 2 | 571.63 | 761.37 | 196,608 |
| 5 | 2 | 803.44 | 988.19 | 196,608 |
| 6 | 8 | 490.01 | 663.36 | 196,608 |
| 7 | 4 | 505.28 | 664.12 | 196,608 |
| 8 | 1 | 671.53 | 869.55 | 196,608 |

The four controllers each reserved 512 extra pages for descriptor rotation. Live versions and old values together occupied 608,262 data pages. Each trial opened the same files and authenticated a new client with mutual TLS. The last four runs reverse the first four. Client ready measures process launch through authenticated INFO, before the full verification scan. The independent clock for each owner measures engine construction only. Eight in flight improved the slowest owner's time in both comparisons. The 1,217.67 ms depth-four result illustrates the variation on the shared guest.

## Single-owner runtime comparison

| Run | Runtime | Added µs | Depth | Owner ms | Client ready ms | Verified |
|---|---:|---:|---:|---:|---:|---:|
| 1 | Native | 0 | 1 | 65.56 | 101.30 | 8,192 |
| 2 | Seastar | 0 | 8 | 50.97 | 143.97 | 8,192 |
| 3 | Seastar | 0 | 1 | 67.59 | 156.51 | 8,192 |
| 4 | Native | 0 | 8 | 46.69 | 105.29 | 8,192 |
| 5 | Native | 0 | 8 | 46.54 | 111.05 | 8,192 |
| 6 | Seastar | 0 | 1 | 65.46 | 156.29 | 8,192 |
| 7 | Seastar | 0 | 8 | 52.06 | 134.93 | 8,192 |
| 8 | Native | 0 | 1 | 64.49 | 101.72 | 8,192 |
| 9 | Native | 100 | 1 | 169.36 | 219.84 | 8,192 |
| 10 | Seastar | 100 | 8 | 78.78 | 175.87 | 8,192 |
| 11 | Seastar | 100 | 1 | 173.48 | 266.32 | 8,192 |
| 12 | Native | 100 | 8 | 73.67 | 101.79 | 8,192 |
| 13 | Native | 100 | 8 | 74.38 | 105.67 | 8,192 |
| 14 | Seastar | 100 | 1 | 192.38 | 290.74 | 8,192 |
| 15 | Seastar | 100 | 8 | 78.33 | 171.43 | 8,192 |
| 16 | Native | 100 | 1 | 166.73 | 221.34 | 8,192 |

For both binaries we used password authentication on loopback inside a network-disabled Linux container. The original four-owner pilot passed, then the first Seastar launch rejected the native mTLS option. We corrected the single-owner comparison and repeated the pilot before the measurements. All four-owner runs retained mutual TLS. Both single-owner runtimes read the same native image with two ordinary commit pages. Runs 9–16 use SPDK's delay bdev to impose a 100 µs read delay. This is a sensitivity test. It does not reproduce the behavior of a physical drive.

With no added delay, eight in flight shortened engine construction on the single native owner but both clients took slightly longer to become ready. Keep both clocks when deciding whether the change helps. This startup experiment does not establish a scheduled GET p99 or justify a change of production runtime.

## Interrupting the restart itself

The [interruption trial](results/replay-interrupted.jsonl) used 65,536 keys on a fresh single-owner namespace. The native writer replaced 2,048 values and stopped. Both recovery attempts used depth eight and a 400 µs delay on the target's reads. We sampled the target after attach, waited until the read count increased by at least 100 and killed the opening process. We then sampled the target again. Neither process reported ready.

| Stopped | Reads observed | After SIGKILL | Windows required | Recovered by | Verified |
|---|---:|---:|---:|---:|---:|
| Native | 713 | 919 | 6,336 | Seastar | 65,536 |
| Seastar | 812 | 1,019 | 6,336 | Native | 65,536 |

Even including descriptors and full-key checks, both post-kill read totals were below the number of sequential windows alone required for recovery. The target may finish more requests between sampling and actual process death. We started a fresh target without the delay and checked every value with the other runtime. Both directions passed. The interruption, recovery and corruption checks recorded no target writes. Hashes of the backing files were unchanged after restoring the deliberately damaged byte.

## Failure checks

With each target stopped we flipped one byte of the first superseded value in its temporary file. The native four-owner server and both single-owner runtimes refused to open the damaged image at depth eight. All three reported a record CRC error before readiness. This tests a record that a later overwrite would otherwise hide. The fixture restored the changed byte and verified all file hashes. [Queue tests](../tests/replay_queue.cpp) complete requests in reverse order, inject submission and completion faults at every refill, check record order, carry pages, expiry, tombstones and skipped boundaries, and refuse to reuse a failed queue.

Real power loss under acknowledged writes, sustained physical capacity and restart at 100 billion live records still require separate tests.

## Reproduce

Use the [Linux allocator image](allocator.md#reproduce) with 12 or more guest CPUs and 4 GiB available on the temporary shared-memory filesystem. There is no host device mapping. Run from the repository root.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash -ec '
    cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/build -j3 --target towerd towerd_seastar replay_queue_tests
    /out/build/replay_queue_tests
  '
run_replay_trial() {
  docker run --rm --init --network none --shm-size=4g \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
    -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
    towerdb-allocator python3 -B /src/ci/replay_trial.py "$@"
}
run_replay_trial /out/pilot --pilot
run_replay_trial /out/full
python3 -B ci/replay_depth.py "$out/full"
run_replay_trial /out/stop --interrupt
python3 -B ci/replay_depth.py --interrupt "$out/stop"
```

The [fixture](../ci/replay_trial.py) creates fresh images under `/dev/shm` and accepts no device paths. Use `python3 -B ci/replay_depth.py` to reproduce all four tables from the [startup results](results/replay-depth.jsonl) and [interruption results](results/replay-interrupted.jsonl).
