# Verifying 9,437,184 mixed records after interruption

**Both recovery paths checked every value and expiry after 151,217 acknowledged SETs.** The native scan took 42.1 seconds with four workers. The Python reference took 568.9 seconds on the same files. Both observed the last acknowledged versions for all 43 IDs with interrupted writes. The storage target reported zero writes during reopen and verification.

The largest run in this series covered 0.009437184% of 100 billion live keys. It used RAM-backed storage with fresh server and target processes. Physical power loss, SSD wear and capacity for the complete dataset remain open. A [later interruption at ten million keys](ten-million.md) used the same storage allocation and four native verification passes.

A [follow-up on the server](paired-reads.md) compares synchronous and asynchronous handling of the same seven-key requests after an interruption. Each pass uses a fresh server and 32 client workers.

## What the verifier checks

After stopping all writers, use the [sparse workload journal](sparse-epochs.md) on the surviving client. The original Python verifier remains the default. The optional [native worker](../tools/live_verify.cpp) uses mutual TLS, Redis authentication and the same expected owner count and durable write mode. An error fails the check. There is no automatic downgrade or retry.

1. Replay the sealed client stream and validate the checksums and consecutive replies on each connection. Rebuild the last acknowledged version for each changed ID in a disposable SQLite index. An untouched ID has version zero.
2. Stream the sorted changes to the native process over a pipe. Workers take disjoint blocks of up to 4,096 consecutive IDs from one cursor. Each worker holds one block of versions, at most 32 KiB of version integers, plus network buffers and a partial batch per storage owner. No full-population array or list of every untouched ID is needed. The SQLite file still grows with distinct changes.
3. Rebuild each 256-byte key, route it and derive its expected value from the ID and version. Compare every byte of each [paired value and expiry reply](server.md#reading-a-value-and-its-remaining-lifetime) with the expected RESP encoding. A batch contains at most seven IDs on one owner. The server can return both fields from a single lookup and combine reads for keys sharing a page. Every value in this workload must be persistent.
4. Leave unresolved SETs to Python. For each affected key, compare the recovered bytes and expiry to the confirmed state and the attempted versions. With [pipelined writes](window-pipeline.md#which-writes-can-survive) require a possible prefix of writes on each connection, including repeated changes to the same key. Finally, check the exact database size.

The [Python caller](../tools/native_scan.py) checks coverage, owner rows, bounds on the number of batches and the sums of IDs and confirmed versions modulo 2⁶⁴. These counters catch bookkeeping errors. They supplement full response comparisons. The [encrypted tests](../tests/native_tls.py) include wrong last bytes, wrong versions, unexpected expiry, a hidden extra key, a write order that cannot have occurred and malformed streams.

## Run against a recovered store

Native verification supports [resuming after a client failure](operations.md#resuming-a-recovery-scan) with `--scan-journal PATH`. Each attempt reconstructs expected versions from the witness and hashes sorted ID and version pairs. Unchanged IDs need no rows. Recovery reuses verified ranges only on the same read-only server start, with the same expected versions and pending writes.

For a long recovery check, use a [read-only server](operations.md#read-only-recovery-over-redis) and add `--require-read-only` to the verification command. This binds the value and expiry checks to one protected server start. Earlier archived scans used separate image and controller checks.

Build the verifier with OpenSSL. Keep the existing journal and certificates on the verification host. Use the same private endpoint that the original client used. The store must remain quiescent for the entire scan. Set `TOWER_PASSWORD` in the environment.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target live_verify
python3 -B tools/sparse_epochs.py verify /witness/run01 tower-test 6502 /private/client \
  --continuous --scratch /witness/scratch --native-verifier ./build/live_verify \
  --verify-workers 4 --verify-stats
```

Omit `--continuous` for journals that used separate intervals. `--verify-workers` accepts 1 through 64 connections and defaults to 4 with the native verifier. Omit both native options to use individual GET and PTTL commands over a Python pipeline. A server without `TOWER.MGETPTTL` needs this Python path.

Without `--verify-stats` the output stays the same across implementations. With it, the final result includes `scan.elapsed_ns` from the first server check after replay through the population check and any pending write decisions. The number in `scan.workers` is zero for Python. For native scans, `scan.owners` contains per-owner counts. `checked` and `batches` cover native work only. `skipped` counts distinct IDs passed to Python, and `changed`, `id_sum` and `version_sum` include those IDs. The top-level `checked` covers both paths.

## Live recovery

All runs used the same native server, workload generator and verifier binaries in one ARM64 Linux VM. Four owners used the word index, one RAM-backed SPDK NVMe/TCP namespace apiece, no value cache, packed appends and [cleanup by page count](page-reclaim.md) at 90% occupancy. Sixteen mutually authenticated TLS connections offered 16,000 operations/s with an 85% read probability. Each complete group of 128 IDs has 112 values of 128 bytes, 15 of 512 bytes and one of 8 KiB.

The pilot and large trials allowed 16 outstanding commands per connection and interrupted the writer after seconds 7 and 63 respectively. The full trial used serial dispatch on each connection for 60 seconds, then waited for cleanup to settle. The [fixture](../ci/sparse_epoch_trial.py) killed the server, stopped the storage target, attached the same files to a new target and reopened with a 95% cleaning threshold. The workload client and writer were gone before the scans started.

| Run | Replies | SETs | Changed IDs | Above prior range | Highest changed ID | Unresolved | Pending SETs | Old IDs | New IDs | Checked per pass |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| pilot | 112,071 | 16,795 | 14,801 | 0 | 65,532 | 256 | 36 | 36 | 0 | 65,536 |
| full | 960,000 | 144,130 | 134,751 | 0 | 1,048,572 | 0 | 0 | 0 | 0 | 1,048,576 |
| large | 1,008,071 | 151,217 | 150,030 | 12,528 | 9,437,160 | 256 | 43 | 43 | 0 | 9,437,184 |

**Above prior range** counts distinct acknowledged updates to IDs at or above 8,650,752, the size of the [previous mixed population](sparse-acks.md). Old and new ID counts describe the interrupted SETs. All passes matched the same recovered state. Repeated scans check the same keys.

| Run | Pages/owner | Load pages | Retired ≥ | Min per owner ≥ | Recovered pages | Open s | Reopen writes B |
|---|---:|---:|---:|---:|---:|---:|---:|
| pilot | 4,608 | 9,493 | 31,624 | 7,467 | 14,716 | 0.230 | 0 |
| full | 45,056 | 152,084 | 1,311,655 | 320,773 | 160,332 | 0.558 | 0 |
| large | 405,504 | 1,368,874 | 848,136 | 198,008 | 1,457,944 | 4.287 | 0 |

Each page is 4 KiB. Load pages come from [replaying the key routing and batch packing](../tools/packed_footprint.cpp). Open time runs from server launch to the authenticated connection. It excludes restarting the target and checking the values. All image hashes matched before and after verification.

The final owner counters are unavailable on an interrupted writer. For each owner the [report](../ci/sparse_scan_report.py) subtracts two guard writes, one descriptor per recovered generation and all still-occupied data pages from the controller pages written. After loading, at most one publication per owner is in progress. Charge another 25 pages on interruption for up to eight three-page SETs plus a descriptor. The maximum cleaner batch is smaller. Wrap padding is unwritten and excluded from the occupied data count. The result is a lower bound on retired pages.

In the large run, 12,528 distinct updates affected keys outside the previously verified range. Each owner retired at least 198,008 pages. These bounds establish active cleanup during the test. They do not establish a complete pass through every owner's log.

Only the full, one-million-key run completed its latency schedule. All 144,130 SETs succeeded. Of 815,870 GETs, 30,809 reached 250 µs against an allowance of 8,158. Scheduled GET p99 reached 114.033 ms, dispatch p99 reached 113.246 ms and send-to-verified-reply p99 reached 579.6 µs. These percentiles may describe different requests. The [original stream](results/sparse-scan/full/epochs) includes every one-second window. The verifier ran after the workload ended.

## Recovery scan cost

| Run | Pass | Workers | Scan s | Total s | Keys/s | Read commands | Read bytes |
|---|---:|---:|---:|---:|---:|---:|---:|
| pilot | 1 | Python | 3.883 | 4.076 | 16,879 | 131,074 | 545,267,712 |
| pilot | 2 | 1 | 0.943 | 1.135 | 69,512 | 57,746 | 236,527,616 |
| pilot | 3 | 4 | 0.267 | 0.458 | 245,116 | 57,769 | 236,621,824 |
| pilot | 4 | 4 | 0.272 | 0.471 | 241,244 | 57,775 | 236,646,400 |
| pilot | 5 | 1 | 0.937 | 1.128 | 69,938 | 57,746 | 236,527,616 |
| pilot | 6 | Python | 3.774 | 3.968 | 17,365 | 131,074 | 545,267,712 |
| full | 1 | Python | 62.022 | 63.893 | 16,907 | 2,097,244 | 8,724,529,152 |
| full | 2 | 1 | 14.803 | 16.680 | 70,835 | 890,630 | 3,648,028,672 |
| full | 3 | 4 | 5.382 | 7.246 | 194,843 | 890,787 | 3,648,671,744 |
| full | 4 | 8 | 3.152 | 5.018 | 332,632 | 890,460 | 3,647,332,352 |
| full | 5 | 16 | 3.324 | 5.215 | 315,490 | 890,767 | 3,648,589,824 |
| full | 6 | 32 | 2.826 | 4.681 | 370,993 | 890,707 | 3,648,344,064 |
| full | 7 | 64 | 2.804 | 4.678 | 374,002 | 890,643 | 3,648,081,920 |
| full | 8 | 64 | 2.773 | 4.627 | 378,160 | 890,572 | 3,647,791,104 |
| full | 9 | 32 | 2.746 | 4.616 | 381,857 | 890,732 | 3,648,446,464 |
| full | 10 | 16 | 2.996 | 4.865 | 350,021 | 890,896 | 3,649,118,208 |
| full | 11 | 8 | 3.150 | 5.049 | 332,868 | 890,598 | 3,647,897,600 |
| full | 12 | 4 | 4.097 | 5.954 | 255,911 | 891,126 | 3,650,060,288 |
| full | 13 | 1 | 15.748 | 17.635 | 66,586 | 890,630 | 3,648,028,672 |
| full | 14 | Python | 62.211 | 64.102 | 16,855 | 2,097,244 | 8,724,529,152 |
| large | 1 | 4 | 42.102 | 43.987 | 224,148 | 7,590,114 | 31,089,205,248 |
| large | 2 | Python | 568.854 | 570.780 | 16,590 | 18,875,494 | 78,522,081,280 |

Scan time includes the worker launch, TLS connections, transfer of confirmed versions, checking all values and expiry replies, resolving pending writes and checking the final key count. Total time also includes reading the journal and rebuilding the scratch index. The read counts and bytes are differences in storage target counters measured between passes. All scans ran on a pool of four guest CPUs. Each numeric entry in the Workers column is the number of native connections. Each Python entry uses a single connection with batches of sixteen GETs and sixteen PTTLs.

At 1,048,576 keys, one native worker used 58.2% fewer controller bytes than the Python pipeline. Raising the worker count from one to 32 cut scan time from 14.80 to 2.83 seconds and from 15.75 to 2.75 seconds in the reversed order. The difference between 32 and 64 workers changed direction. Keep the four-worker starting point and measure both scan and replay time before increasing concurrency on a dedicated verification host.

At 9,437,184 keys the four-worker scan checked 224,148 keys/s, 13.5 times the reference rate, and used 60.4% fewer controller bytes. The [archived counters](results/sparse-scan/large/result.json) show that the native workers checked 9,437,141 confirmed IDs. Python checked the 43 uncertain IDs separately and enforced socket order. The reference pass checked all IDs over ordinary GET and PTTL commands. Both passes used the same reconstructed schedule, so agreement between readers cannot rule out a shared journal error.

The pilot and full comparisons reversed the order on the same open server. The large comparison ran the native path first, then Python once. It gives a single observation on the largest population. The server value cache was off. The guest and host still shared CPU time and memory. These measurements apply to recovery verification with writers stopped.

## What remains at 100 billion

A verification budget of 72 hours would require at least 385,803 keys/s for a single scan, before journal replay or server startup. The fastest observed pass reached 381,857 keys/s on just over one million keys. At the larger population we tried only four native workers. Sustaining the smaller test's peak rate over the entire target remains unproven. This sizing example is separate from the [72-hour wear test](validation.md).

Run the same comparison with independent storage and client hosts, physical drives and a journal larger than the SQLite cache. Keep an independent [per-intent witness](operations.md#independent-acknowledgment-ledger) for a power interruption. A successful live scan after a process restart cannot establish physical persistence.

## Reproduce the measurements

To audit the [saved runs](results/sparse-scan) without a storage target, run the following commands at the repository root.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_footprint live_verify towerd
python3 -B ci/sparse_scan_report.py build/packed_footprint
ctest --test-dir build --output-on-failure -R '^(sparse_scan_archive|sparse_verifier)$'
```

To repeat the experiments, use the [offline Linux image](allocator.md#reproduce) and a fresh output directory. The fixture uses guest CPUs 0 through 12. The large test needs room for a 7,200 MiB container. All storage files are temporary. Keep the output directory with the client evidence.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --memory=4000m --memory-swap=4000m \
  -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator bash -ec '
    cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/build -j3 --target towerd latency live_verify packed_footprint
  '
run_sparse_scan() {
    name=$1
    memory=$2
    shm=$3
    shift 3
    docker run --rm --init --network none --shm-size="$shm" --memory="$memory" --memory-swap="$memory" \
      -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" -w /bin-test \
      -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib towerdb-allocator \
      python3 -B /src/ci/sparse_epoch_trial.py "/out/$name" --continuous --page-policy separate \
      --reclaim-window pages --compare-scans "$@"
}
run_sparse_scan pilot 3900m 2g --pilot --pipeline-depth 16
run_sparse_scan large 7200m 6500m --large-scan --pipeline-depth 16
run_sparse_scan full 3900m 2g --drain
python3 -B ci/sparse_scan_report.py build/packed_footprint --folder "$out"
```
