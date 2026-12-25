# Verification, backups and recovery drills

**After an abrupt UIO shutdown, fence users and reset the dedicated controller before any SPDK attachment, including offline verification.** Read the [failure report and startup checks](remote-ssd.md#failed-recovery-on-direct-reattachment) first.

Stop the single-node server first. Keep an independent backup of each shard file. Use the same key capacity and shard count as the original server. A versioned copy is per shard. There is no cross-file online snapshot guarantee.

```sh
./build/towerctl verify build/demo/db.1.0 100000
./build/towerctl copy build/demo/db.1.0 100000 build/demo/repacked.1.0
./build/towerctl verify build/demo/repacked.1.0 100000
```

The tool acquires an exclusive lock on the read-only source, validates the selected commit and replays its records. Copy creates a new file exclusively, streams latest indexed versions, preserves expiry, commits and replays to compare every value. It refuses to overwrite a destination. Failed copies must not be used. Start with --file build/demo/repacked to check the copy. A successful verify does not certify the other bank, hardware integrity or the freshness of the selected commit. Investigate any unexpected rollback in generation. Never edit the original during recovery.

For circular logs, `towerctl --compact-index verify FILE MAX_KEYS` and `towerctl --compact-index copy FILE MAX_KEYS NEW_FILE` use [ten-byte slots](compact-index.md) during offline replay. Replace the flag with `--dense-index` for [nine-byte slots](dense-index.md) or `--word-index` for [eight-byte slots](word-index.md). The same leading flag works with `verify-tcp`, `verify-pcie`, `verify-set` and `verify-live`. The offline live checker accepts `--index word`. Use the original per-owner key limit. All four layouts validate the committed bytes and the full keys. Bank images require the default mode.

A copy keeps the source index and one destination index live. It releases the writer's index before it independently reopens the copy and compares values and expiry deadlines. Allow for two sets of slots and metadata. Direct multi-owner verification checks one owner at a time. The snapshot installer retains its standard index.

[Upgrade test](../ci/upgrade.sh) builds the first disk-backed network version bd71503 from Git history, opens its data with the current binary, checkpoints and verifies an older binary can read the new state. Requires a non-shallow clone. Changes that invalidate this test require a new version and explicit migration plan. The initial volatile Store experiment did not have this disk format.

## Read-only recovery over Redis

Use this mode when an independent client needs to check every key after a restart. A full scan can take hours. A successful overwrite of an already checked key would leave the final key count unchanged. Automatic cleaning can also rewrite a nearly full log during the scan.

1. Preserve the original client ledger. Stop all writers and obtain exclusive control of the recovered devices. Follow the [PCIe reattachment procedure](remote-ssd.md#procedure) on UIO hardware, even for read-only access.
2. Start the server with the original storage layout, owner count, key limit, durability and private connection settings. Add `--read-only`. Omit `--initialize` and `--prefill`. A missing shard file is an error. The server uses read-only file descriptors and keeps the exclusive locks. On SPDK this mode blocks TowerDB data writes and flushes at submission. It cannot prevent a second host, a separate tool or the drive itself from changing the media.
3. Use the original witness and a verification command with `--require-read-only`. Check the final JSON record and exit status. Keep the returned `recovery_id` alongside the image and controller observations. Discard partial results after a restart, even if the same port and storage are reused.
4. Stop the verification process before reopening the server in normal mode. There is no command to enable writes on a running read-only server.

For a completed or interrupted continuous mixed-size workload, run this on the surviving client with the original TLS credentials and `TOWER_PASSWORD` set.

```sh
python3 -B tools/sparse_epochs.py verify /witness/run01 tower-test 6502 /private/client \
    --continuous --scratch /witness/scratch --native-verifier ./build/live_verify \
    --verify-workers 4 --verify-stats --require-read-only
```

Omit `--continuous` for separate intervals. The same check is available for `live_capacity.py verify`, `live_churn.py verify` and `live_churn.py verify-cut`. Choose the tool that wrote the witness. Both Python and native verification work with this flag.

Each read-only start generates a public identifier shared across its owners. The client checks `INFO` for durable mode, read-only state, zero pages written and the same identifier at both ends of the scan. Every authenticated native worker checks `CONFIG GET tower-recovery-id` on its own connection before reading. Python includes that check in every pipeline of values and expiries, including uncertain writes after a native pass. A missing or different identifier fails verification. The identifier detects changes of server process. Use the existing TLS identity checks, device identities, independent ledger and image checks to establish which data was recovered.

Time continues to pass during verification. Expired keys disappear from reads at their deadlines. The bounded expiry sweep removes their index entries in memory, so `DBSIZE` may lag. The on-media history stays intact. Use a reliable clock across restarts. A read-only process restart exercises replay and network verification. Physical power interruption and an independent restore are separate tests.

## Resuming a recovery scan

To keep completed work if a verification client dies, add `--scan-journal` to a native verification command. Keep the journal on a trusted local disk on the surviving client. Choose a fresh path separate from the workload witness, load checkpoint and scratch directory. Leave the recovered server running with `--read-only` throughout.

```sh
python3 -B tools/sparse_epochs.py verify /witness/run01 tower-test 6502 /private/client \
    --continuous --scratch /witness/scratch --native-verifier ./build/live_verify \
    --verify-workers 4 --verify-stats --scan-journal /witness/run01.scan
```

The same option works with `live_capacity.py verify`, `live_churn.py verify` and `live_churn.py verify-cut`. It implies `--require-read-only`. Run the same command again after a client interruption. The verifier checks the server start, native executable, expected data and scan settings before reusing any work. A new server start requires a new journal and a complete scan. If the journal is damaged, preserve it for investigation and use a fresh path. Keep the original witness in every case.

By default each range covers 16,777,216 positions. Set `--scan-chunk-keys` before the first run to trade the amount of repeated work for more frequent connections and commits. For churn, a position follows the original workload permutation. Each successful nonfinal range commits the next position and cumulative per-owner counts in a single SQLite row. The client then prints `scan_checkpoint` to standard error. Sparse verification still rebuilds the expected versions from the witness and reads the sorted changed IDs to match the journal.

Only a successful exit with the final report counts as a pass. Every invocation rechecks the last range, resolves every uncertain write against the ledger, checks the final key count and confirms the same read-only start. Even rerunning a successful command repeats these checks. To reread every byte, use a fresh journal or omit the option.

In the final JSON, `scan_resume.previous_positions` includes positions deferred for uncertain writes. `reused_checks` excludes them and `current_checks` includes them. Owner totals cover the full population. Use the current checks with the current invocation's elapsed time when calculating throughput.

## Offline shard-set backup and restore

Use [snapshot.py](../tools/snapshot.py) with Python 3.8+ and the matching build of towerctl. Stop the file-backed server and keep it stopped until backup completes. Supply the original per-shard capacity and shard count. Use new paths under trusted directories. In this example the original files are db.2.0 and db.2.1, with 4,096 pages and 1,024 keys per shard.

```sh
python3 tools/snapshot.py backup build/demo/db /backup/run01 --towerctl build/towerctl --keys 1024 --shards 2
python3 tools/snapshot.py restore /backup/run01 /recovery/run01 --towerctl build/towerctl --keys 1024 --shards 2
./build/towerd --file /recovery/run01/data/db --keys 1024 --shards 2 --pages 4096 --durability durable
```

Backup takes exclusive, nonblocking locks on every regular file before copying. The tool refuses a missing shard, a final path component that is a symlink, inconsistent lengths and an existing destination directory. It copies both banks, checks SHA-256 over all bytes of the source and staged copy and runs towerctl verify on each staged file. The manifest records shard IDs, file lengths, digests, selected commit generations, page counts, index counts and the supplied geometry. Restore requires a byte-for-byte match against the regenerated manifest. It never uses input manifest fields for paths or memory limits.

Files are synced before publishing the complete set by renaming the staging directory to data within a new private destination. Check the exit status. A failed operation may leave an unusable directory. Investigate it and retry with a fresh path. Keep the backup on independent storage. Verify the reported page count, expected generations and application data before directing traffic to the restored prefix. Keep the original and the verified backup until the recovery is accepted.

The [drill](../tests/snapshot.py) deletes both disposable original files after backup, restores the set, starts a new server and checks binary 256-byte keys, 8 KiB values, deletion and TTL. It also checks lock refusal, incomplete sets, symlinks, altered manifests, changed capacity and a one-byte error at the end of an unused bank.

The manifest detects accidental changes. An attacker able to replace both data and manifest could forge the set. Protect backups separately and encrypt them at rest. Raw copies include deleted and superseded data. The tool cannot detect stale but internally valid originals, prove that all files came from the same server, or protect against actors bypassing advisory locks. This test is local and covers stopped file databases only. See the [SPDK export drill](#offline-spdk-export) for raw namespaces. Recovery across independent physical failure domains, live snapshots and replicated groups require separate drills.

## Inspecting a stopped NVMe database

**Stop TowerDB and fence every other writer to the namespaces.** Keep them fenced until verification exits. Use the original transport or ordered [controller map](nvme-set.md#set-file), shard count and per-shard capacity with an SPDK build. Choose the command for your layout.

```sh
./build/towerctl verify-tcp "$transport" 1 128
./build/towerctl verify-pcie "$pcie_transport" 1 128
./build/towerctl verify-set test.set 4 2048
```

The [verifier](../tools/inspection.hpp) reads both commit pages per owner and checks layout and format. It rebuilds one owner's index at a time, checking committed records, checksums and key placement, then rereads all commit pages. The replay device refuses writes and flushes. A changed commit, bad record or insufficient capacity fails the entire command. Check the exit status before using any output. A successful scan prints one line per owner, for example

```text
owner=0 format=TOWERR02 generation=97 pages=288 indexed=96
```

`indexed` includes expired entries awaiting removal. Compare generations with earlier observations and verify application state against an independent ledger. A stable descriptor cannot prove freshness, exclusive access or survival of every acknowledged write. For a single transport confirm the device identity yourself. Use [backup](#offline-spdk-export) to retain a separate recovery copy.

The [Linux SPDK drill](../ci/inspect_trial.py) used one and four file-backed NVMe/TCP controllers with both the bank and ring formats. Each run wrote 96 full 8 KiB values over mutual TLS, killed the server and restarted the storage service. All four scans matched the expected populations and generations. Each rejected a key limit of two and a one-byte error in a committed value on the last controller, with no partial output. Target counters measured zero bytes written during all scans. Run `python3 -B /src/ci/inspect_trial.py` from the Linux build directory containing `towerd` and `towerctl` in the [test environment](nvme-set.md#reproduce). The [device tests](../tests/replacement.cpp) also cover a wrapped log, a misplaced record later deleted and a commit change during the scan. Direct PCIe and physical power loss remain untested here.

For a checkpointed capacity fixture, [verify every value while the service is stopped](offline-live.md). Run `tools/offline_live.py` before any server restart, with the sealed client stream for a completed churn run. It distinguishes retained expired records from deleted ones and compares full values with the independent journal. Preserve the receipt before checking the normal service.

## Offline SPDK export

Use [backup-set and restore-set](nvme-set.md#backup-and-replacement) for multiple controllers. The commands below use one controller.

**Stop TowerDB and fence all other writers to namespace 1 before exporting.** Keep access exclusive until the command succeeds. A raw namespace has no file lock. A descriptor comparison can detect a changed commit during copying, but cannot provide an online snapshot. Use a matching Linux SPDK build of towerctl. Pass the original transport, owner count and per-owner key limit. Only the operator knows the configured key limit. The descriptor stores the geometry and lacks a capacity field.

For example, the following commands use an isolated TCP test target with four owners of 4,096 pages and 2,048 keys each. Start with new destination directories under trusted parents. Use the actual pages per shard printed at backup time when starting the recovered server. For PCIe, select `backup-pcie` and supply the explicit PCIe transport from the stopped server.

```sh
transport='trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:nqn.2025-01.io.towerdb:stall'
python3 tools/snapshot.py backup-tcp "$transport" /backup/spdk01 --towerctl build/towerctl --keys 2048 --shards 4
python3 tools/snapshot.py restore /backup/spdk01 /recovery/spdk01 --towerctl build/towerctl --keys 2048 --shards 4
./build/towerd --file /recovery/spdk01/data/db --pages 4096 --keys 2048 --shards 4 --reactor --durability durable
```

The [exporter](../tools/export.hpp) preflights every owner and selects the same committed generation as recovery. It reads only the two descriptor pages and the selected bank's committed prefix. A new sparse file retains the source page count, bank offset and generation. The [format conversion](../src/engine.cpp) replaces the slice descriptor with a standalone TOWER001 descriptor and a fresh CRC32C. The alternate descriptor, retired bank and unused tail stay zero. Superseded records in the retained prefix may contain sensitive data. Protect exports like the original database.

The exporter reads each written extent back, flushes data before publishing the descriptor, flushes again and checks the descriptor. After copying all owners it rechecks both original descriptor slots per owner. The [snapshot tool](../tools/snapshot.py) independently hashes the entire logical file, including holes, and replays every shard before publishing the existing version 1 manifest and completed directory. Always use the snapshot tool for backup. Its internal towerctl export command alone leaves intermediate files and performs no manifest verification. Budget for hashing the entire logical namespace and rebuilding an index for one shard at a time.

The `restore` operation creates new file-backed shards. For an offline restore to a fully zeroed replacement namespace, follow the [replacement NVMe procedure](replacement.md). Both paths recover the selected generation. Buffered or periodic writes beyond the last successful publication may be absent. Absolute expirations continue to elapse during downtime. If the newest descriptor is torn, the same fallback to an older valid descriptor applies as on ordinary startup.

The [post-turnover restore drill](mset-runs.md#restoring-both-layouts-after-turnover) exported a stopped four-controller set before its first online reopen. Both fresh layouts reproduced the manifest. Read-only inspection before and after each online verification attributed all six newly written pages to three pending expiry deletions.

### Export validation

The [engine tests](../tests/engine.cpp) check a torn alternate, a corrupt shard that stops the set before the first copy, wrong owner order, unchanged source write counts, omitted retired pages, existing output refusal and a concurrent publication on an earlier owner during a later copy. The descriptor race test must reject the entire export.

To reproduce the [end-to-end drill](../tests/spdk_export.py), use the [SPDK test image](../ci/Dockerfile) with CPUs 0 through 8 available. It creates a new 64 MiB RAM-backed NVMe/TCP target for each owner count on loopback. It requires no host devices.

```sh
docker run --rm --network none -v "$PWD:/src:ro" towerdb-spdk bash /src/ci/stall.sh export-test
```

Each pass writes six versions of 512 binary 256-byte keys with 8 KiB values. It deletes one key and sets an expiry on another per owner before killing the server. It exports twice, compares manifests, reopens the original namespace and restores a separate file server. Both servers must return the expected values, deletions and remaining TTL. The restored server must also accept a new write. The drill rejects a blank source, an incompatible owner count, an undersized recovery index, an existing backup destination and a damaged backup. SPDK target counters must show reads with zero bytes written or unmapped during the export attempts.

[Nine completed passes](results/docker-export.txt) on Linux ARM64 covered one, two and four owners three times each. They crossed 21 bank switches in total and checked 4,608 keys on the original endpoints and another 4,608 after file restore. Export attempts in every pass left both write and unmap byte counters unchanged. These tests cover the RAM-backed TCP target. [Replacement drills](replacement.md#what-was-tested) also cover a second RAM namespace. Physical PCIe, independent hosts, live snapshots and replacement SSDs still need qualification.

Each single-owner burst encountered 22 capacity refusals before the checkpoint freed space. Two- and four-owner passes had none. The test retries only explicitly rejected idempotent SETs with a 25 ms delay and an eight-second limit per batch. It fails on ambiguous responses and timeouts. This is a recovery test with a reproducible burst-pressure case. It does not show uninterrupted write admission.

## Restore on a second kernel

The [recovery test](../tests/restore_peer.py) writes three versions of 512 binary records with 256-byte keys and 8 KiB values to two pinned file reactors. It requires at least two bank switches, deletes 47 keys, sets two expiration deadlines and kills the server after the final acknowledgment. The source job creates the offline backup, verifies it and removes the original temporary directory. Only synthetic files are used.

On pushes to main the [workflow](../.github/workflows/test.yml) transfers a synthetic fixture for each layout as a one-day artifact. A second job builds its own binaries and checks each manifest and receipt digest against the corresponding source job output. A matching kernel boot identity rejects the test. The receiver verifies all 512 keys, changes a value durably and reopens with pinned reactors to verify all keys again. Only the bank fixture uses file workers for the first pass. One short deadline must have elapsed and one long TTL must remain live. A successful test requires the restore job to pass.

Local runs between Linux ARM64 in Docker and macOS ARM64 passed all 1,024 key checks in both directions after three bank switches on each source. A [two-runner GitHub drill](https://github.com/nphase/towerdb/actions/runs/50027362294/job/154217446968) also passed the transfer and post-restore write checks. A restore attempt on the source kernel and a separate attempt with a wrong digest were both rejected. These checks cover cold recovery after a process kill and transfer between kernels. They do not establish power-loss safety, physical failure-domain independence or recovery of an SPDK namespace.

The [circular log](ring.md) fixture uses 2,048 pages per shard. Both descriptors selected by offline replay must identify retained records on both sides of the physical end. A process kill on macOS ARM64 and a restore on Linux ARM64 in Docker passed 1,024 key checks. The reverse direction passed the same checks. Both source servers reported 134 reclamation commits before the final TTL updates. A same-kernel restore failed as expected. The two kernels shared one physical host.

A separate run enabled [log-order caching](ring-cache.md) at 6 MiB per shard on each writer. Both writers reported 4,962 page hits and 134 reclamation commits before the TTL writes. The macOS-to-Linux and Linux-to-macOS restores each passed all 1,024 checks with both cache settings disabled on the receiver. This is a local option for the source process. To reproduce it, pass `--ring --ring-cache` to `create` and only `--ring` to `restore`. The usual CI fixture keeps caching disabled.

To repeat manually, build towerd and towerctl on both systems. Start on a Linux test host with at least two allowed CPUs. Pass a new directory as BUNDLE. Transfer the resulting bundle to the second host and convey the printed digest independently. Complete the drill within 24 hours for the long TTL. For the circular test use a separate bundle and append `--ring` to both commands.

```sh
# Source
python3 -B tests/restore_peer.py ./build/towerd ./build/towerctl create "$BUNDLE"
# Receiver
TOWER_BACKUP_SHA256="$DIGEST" python3 -B tests/restore_peer.py ./build/towerd ./build/towerctl restore "$BUNDLE"
```

## Interrupted capacity loads

For a long initial population on an isolated server use the [resumable load procedure](live-capacity.md#resumable-initial-loads). A journal commit covers a completed chunk. On restart the loader validates that prefix, reuses surviving values in the incomplete chunk and adds missing IDs with SET NX. It cannot certify individual acknowledgments in the last incomplete chunk. Use the independent ledger below to evaluate that guarantee.

When restarting an existing SPDK database, [compare bounded read-ahead](replay-depth.md) at the usual depth one and higher depths through eight. Keep the controller layout and namespace identifiers fixed. Check `replay_peak` and `replay_ns` on every owner alongside time to authenticated INFO, then verify acknowledged values. The scan depth does not change the [controller reset procedure after process loss](nvme.md#pcie-restart-safety). Never add `--initialize` to a recovery command.

## Independent acknowledgment ledger

For a multi-connection workload with 256-byte keys and three value sizes, the [sparse interval driver](sparse-epochs.md#run-on-a-dedicated-fixture) records verified prefixes on a surviving client. It can check an interrupted workload after a server restart. It saves evidence between intervals and on a recognized disconnect. The [continuous option](continuous.md#run-on-a-dedicated-fixture) keeps connections open across intervals and requires every SET to succeed. It saves the verified prefixes when the client stops. The serial witness below records each intent before transmission and each observed success before issuing the next write.

After recovery and with writers stopped, [parallel value and expiry checks](sparse-scan.md#run-against-a-recovered-store) can use the same sparse journal. Run them on the verification client with the matching owner count. A nonzero exit or missing final `checked` count invalidates the scan. Retain the separate per-intent witness for physical power tests.

[powercheck.py](../tools/powercheck.py) runs on a separate client that stays powered. Use a disposable empty database with durable acknowledgments, exclusive access, private mutual TLS, AUTH and at least the requested key capacity. The client needs Python 3, redis-py with Retry support and a reliable filesystem for its SQLite ledger. Set TOWER_PASSWORD securely. Supply a directory containing server-ca.crt, client.crt and client.key. The host name must match the server certificate.

```sh
python3 tools/powercheck.py write /witness/run01.db tower-test 6502 /private/client --keys 2048 --writes 100000
# After the writer has stopped and the original server has recovered
python3 tools/powercheck.py verify /witness/run01.db tower-test 6502 /private/client
```

The writer creates an exclusive new ledger, cycles through random-namespace 256-byte keys and writes deterministic 8 KiB values. Each SET has a different version. The writer commits an intent locally before sending, then commits the observed success before issuing the next write. At most one SET can be unresolved. Automatic retries are disabled. The tool does not control power or restart the database.

For a hardware drill, interrupt only the isolated server during the write run using independent power control. Record the device, cache and power-loss-protection configuration and the cut time. Stop the client if it has not already failed. Preserve the ledger and the device. Restart from the same namespace without initialization, isolate other writers and run verify. Compare generations and checkpoint progress as well. Use fresh fixtures and ledger paths for independent repetitions. A disconnect alone proves nothing about power retention.

The verifier checks ledger integrity and sequence, then compares every slot with the exact bytes of its last recorded success. The [shared recovery reader](../tools/recovery_reads.py) also checks PTTL. Every surviving key must be persistent (`-1`) and a permitted missing key must return `-2`. Leave all other writers stopped, since the non-transactional pipeline observes the bytes and expiry status separately. For the one possible unresolved operation, it also accepts the exact issued value. For an unresolved first insertion the key may also be absent. Once those outcomes are known, DBSIZE must equal the number of values observed in the scan. The [witness tests](../tests/witness.py) cover both first-insert outcomes and reject unrelated keys. An acknowledgment received immediately before a failure but never recorded in the ledger counts as unresolved. Use equal keys and writes to retain every version as a separate key. Repeated overwrites test the latest required state per key. The ledger records one serial client and excludes TTL, deletes, concurrent writers and cross-key atomicity. It is intentionally slow and unsuitable for measuring P99.

A negative control replaced an acknowledged value with the same bytes and a 60-second TTL. The prior byte-only scan passed before that deadline. The new scan rejects it, including both admissible versions of an unresolved overwrite. This is a verifier regression test. It does not demonstrate a storage engine failure.

The [four-owner benchmark checker](../ci/cycle_trial.py) now applies the same population check after each isolated mixed-size run, allowing five seconds for expiry sweeping. A [400-key test](../tests/live_range.py) inserts one unrelated key when expected absences leave room below the preload size. Verification fails immediately with the wait set to zero and succeeds after deletion. Earlier archived PCIe results cover the scheduled keys only.

The [Linux process-loss test](../tests/witness.py) killed a reactor after 63 recorded writes and a 64th in flight at the ledger boundary. It verified all eight slots on recovery, accepted either permitted final version and rejected a stale value, missing key, damaged value and a ledger gap. The [TLS tests](../tests/tls.py) also executed the CLI on one- and two-owner fixtures. Physical power loss remains untested.

## Concurrent group witness

Use [group_witness.py](../tools/group_witness.py) for owner-local atomicity during the same isolated power-loss procedure. Keep the witness machine powered, supply private mTLS credentials and `TOWER_PASSWORD`, and give the client exclusive access to an empty durable test server. Reserve one run key plus seven keys per group **on every owner** and space for the circular log to reclaim overwritten data. The example uses 113 keys per owner. The tool creates a new SQLite file exclusively. It cannot interrupt power.

```sh
python3 -B tools/group_witness.py write /witness/groups-01.db tower-test 6502 /private/client --groups 16 --rounds 1000
# After the writer stops and the same database restarts without initialization
python3 -B tools/group_witness.py verify /witness/groups-01.db tower-test 6502 /private/client
```

Each round issues one command per owner on disjoint keys. A full pass over the groups inserts with MSETNX, the next pass overwrites with MSET and the third deletes with DEL. The sequence repeats using new versions. A random run seed determines the 256-byte keys and 8 KiB payloads. The client also writes an immutable run identifier on each owner so an empty replacement store cannot pass after a delete sweep.

The client commits every intent for a round locally before sending. It records successes one at a time, including replies from unaffected owners if a peer disconnects. It never retries the mutation. A known rejection invalidates the run. Lost connections stop the writer, leaving at most one unresolved command per owner in the last round. A reply received before an interruption but missing from the ledger also counts as unresolved. Preserve the client log and ledger, and investigate any unexpected client or storage errors before drawing conclusions.

Verification reads every group, checks the identifiers and checks the total key count. Each owner-local MGET and every run identifier also gets a PTTL check for each key. A recorded success requires the exact resulting state unless superseded by a later write. An unresolved command allows the whole previous group or the whole new group. A mix is a failure even if every individual value is one of those two versions. Different owners may commit independently. `recorded` excludes identifier writes. `prior` and `applied` split unresolved commands by observed outcome. `prior_owners` lists owners that kept the previous group. `live` excludes the run identifiers.

The [negative controls](../tests/group_witness.py) interrupt inserts, overwrites and deletes on two owners. They exercise both outcomes, deliberately tear a group and damage an older acknowledged key. The [encrypted CLI test](../tests/native_tls.py) also restarts the server between writing and checking. These checks cover process loss. Only an independently witnessed hardware cut can establish retention across power failure.

### Four-controller interruption results

The [rotated set trials](rotated-set.md#independent-acknowledgment-checks) targeted generations 511–514 on the new descriptor layout. All 8,160 recorded group acknowledgments and eight unresolved operations agreed with restart. A separate check recovered the latest states after 8,192 recorded SETs.

The [SPDK drill](../ci/group_cut.py) runs four pinned native owners with mutual TLS, AUTH, durable writes and a 1,024-page circular log on each of four disposable file-backed NVMe/TCP controllers. Each owner has eight groups of seven keys plus its run identifier. All four clients reach the final round. The driver receives three complete successes, hides the third from the ledger, transmits the fourth request over TLS, then kills the server without reading the fourth reply. It kills the storage target and restarts both processes against the same files without initialization.

| Interrupted command | Round | Recorded successes | Unresolved | Applied / prior | Live data keys | States checked |
|---|---:|---:|---:|---:|---:|---:|
| MSETNX | 49 | 194 | 2 | 1 / 1 | 21 | 224 |
| MSET | 57 | 226 | 2 | 1 / 1 | 224 | 224 |
| DEL | 65 | 258 | 2 | 1 / 1 | 203 | 224 |

Across [three runs](results/docker-group-cut.jsonl) the ledger recorded 678 successful commands. Each restart preserved the complete third operation, whose success the driver had observed separately. Owner 3 retained its prior group each time. The fourth request may have been interrupted before reaching the engine. A complete new group on that owner would also be legal. All 672 data key states and 12 run identifiers matched. The machine and filesystem stayed powered.

To reproduce, use the [allocator image](allocator.md#reproduce) with a fresh output directory and CPUs 0 through 9 available. No host storage device or external network is involved.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j4 --target towerd
    python3 -B /src/ci/group_cut.py > /out/drill.jsonl'
```

## Checking versions across SPDK export and restore

The [four-owner burst drill](wide.md#versioned-crash-and-restore) checks the last acknowledged value per key on a dense circular log or two-bank target. It compares grouped overwrites, explicit storage refusals and a wave with unread replies across the original namespace and an offline file restore. Its expectations live in the test client process. Use the independent ledger above for a power interruption.

The [capacity benchmark](fill.md) uses a fixed payload per key. A previous version with the same bytes could pass its restart check. The [versioned drill](../tests/spdk_export.py) writes two distinct 8 KiB values for each binary 256-byte key in sequence using the [client ledger](#independent-acknowledgment-ledger). A new random seed determines each run's keys and values. The client stores intent and acknowledgment separately and waits 1 ms before each SET. The repeat series explicitly disables client retries on the SPDK connection. Each owner must report one asynchronous commit per write and one full-key overwrite probe per existing key.

Each test uses a new 64 MiB RAM-backed NVMe/TCP namespace, durable publication, asynchronous checkpoint and overwrite reads, deferred mirrors, work budgets and a 10% checkpoint step. A single owner holds 2,304 keys at 84.4% live fill. Two and four owners share 2,048 keys at about 75% mean fill, leaving space for hash imbalance. The [run records](results/docker-witness.txt) include the largest owner population and switch count.

Both series passed for all three owner counts. Together they recorded **25,600 acknowledged SETs** on 12,800 distinct slots across 442 bank switches. No SET failed. The test kills the server after the final ledger update and INFO sample, then exports the stopped namespace before reopening it. Target counters showed reads with zero writes or unmaps during each export.

Each run checked every latest value on the original namespace, on the restored file server and after a second file restart. Between the two file checks the test deliberately overwrote one restored key with its older valid bytes. All six attempts failed verification at that exact slot. Rewriting the acknowledged version restored agreement. These are serial recovery checks on one Linux VM. They exclude power loss, independent device failures and latency under concurrent writes.

Use the [SPDK image and CPU allocation](#offline-spdk-export) on a fresh isolated fixture.

```sh
docker run --rm --network none -v "$PWD:/src:ro" towerdb-spdk bash /src/ci/stall.sh witness
```

## Failure and wear experiments

- Run ctest --test-dir build --output-on-failure for commit cuts, stale reads, corruption, checkpoint races, process loss, multi-owner network requests, offline verification and copy tests.
- Run bash ci/fuzz.sh with Clang and its Linux libFuzzer runtime. It seeds the parser with RESP frames, mutates arbitrary binary input and checks Store recovery under ASan and UBSan. Set RUNS to extend beyond the 100,000-case smoke run.
- Run ./build/soak 10000000 with an available temporary filesystem. A fixed seed drives uniform reads and overwrites on 2,048 keys with 128-byte values. A reference array checks reads. Commits occur every 512 operations, checkpoint maintenance every 64 and full comparison on reopen every 500,000 and at the end.
- For real power-loss acceptance, use a dedicated disposable host, a separate client-side ledger of durable acknowledgements and independent power control. Interrupt at randomized points including bank flips. Restart and check every acknowledged operation against the ledger. Repeat with volatile cache and device failure scenarios. Simulated cuts and process kills do not establish this guarantee.

The [Linux integration job](../.github/workflows/test.yml) runs the release suite, client and restart checks, then upgrade and rollback. On pushes to main it also creates the two fixtures for restoration on another kernel. [Run 339](https://github.com/nphase/towerdb/actions/runs/51470431892) passed 181 CTests and printed a successful upgrade and rollback before the job reached its 15-minute cutoff. The backup steps and dependent restore were skipped. The integration job now allows 25 minutes. Individual tests, assertion coverage and fuzzing inputs are unchanged.

The [Linux sanitizer job](../.github/workflows/test.yml) runs the full suite serially and then fuzzes 100,000 inputs. [Run 220](https://github.com/nphase/towerdb/actions/runs/50517004827) passed all 111 tests in 842.61 seconds under ASan and UBSan. Including the build, the 15-minute job limit expired before fuzzing. The first increase to 20 minutes allowed the suite and fuzzing to finish in [run 338](https://github.com/nphase/towerdb/actions/runs/51468808593) with 179 sanitizer tests.

With 232 sanitizer tests, [the 25-minute cutoff](https://github.com/nphase/towerdb/actions/runs/51712078907/job/159858368945) interrupted `fill_client` after the first 226 tests passed. Fuzzing was skipped. The [preceding run](https://github.com/nphase/towerdb/actions/runs/51710413719/job/159852981120) completed 231 tests and fuzzing in about 23 minutes including the build. The sanitizer job now allows 35 minutes with the same serial execution, per-test limits and fuzzing workload.

A macOS ARM64 run with F_FULLFSYNC completed 10 million operations in 246.28 seconds. It applied 1,501,758 overwrites, completed 93 bank copies and verified 21 reopens. Engine writes totaled 376,840,192 bytes for 227,763,066 encoded mutation bytes, or 1.655×. This includes engine metadata but excludes filesystem and internal flash amplification. The run exercises repeated reclamation on a small keyspace. Long, high-fill hardware endurance qualification remains open.

The publication test (build/crash_tests) enumerates 130 fault traces. It varies the interruption point and retained byte prefix of failing writes during an ordinary group or a checkpoint with concurrent mutations. It requires the complete old or new group after recovery and the new group after successful acknowledgement. Separate tests fill a small bank, check that cleanup backs off when most records are still live and verify that a deletion can release space.

Two more deterministic cases pause an asynchronous periodic publication at its first barrier and write a later 8 KiB value. Recovery must expose only the sealed extent. An injected error publishing its descriptor must reach the caller and leave the prior commit readable. See [crash tests](../tests/crash.cpp).

## High-fill endurance and bank reuse

**Maintaining 80% initial live occupancy increased measured engine write amplification to 12.00×.** The same schedule at 50% initial occupancy measured 4.76×. Each run applied 751,303 updates and started with 2,048 full-size records. The higher-fill run copied banks 2,528 times, versus 709 at lower fill. More frequent copying of live records consumes most of the extra writes.

| Initial fill | Max fill | Updates | TTL writes | Reclaimed | Bank switches | Engine GB | Overall WA | WA windows 2–10 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 50% | 76.59% | 751,303 | 5,890 | 4,407 | 709 | 30.29 | 4.76× | 4.74–4.79× |
| 80% | 93.45% | 751,303 | 5,890 | 4,405 | 2,528 | 76.34 | 12.00× | 11.98–12.01× |

The [endurance tool](../tools/endurance.cpp) runs the same seeded 85/15 stream for each geometry. Every key is 256 binary bytes. Every value is 8 KiB and includes its version. The engine commits each foreground write, runs maintenance for up to 32 slots every four operations and commits any maintenance changes. A subset of writes sets a TTL of 4,096 logical ticks. Time advances one tick per operation. An independent model checks every read. After each 500,000-operation window the tool destroys the engine, closes and reopens its file with a cold cache, checks the generation and verifies all 2,048 keys including expirations. A lost file or a capacity error fails the run. The two independent runs verified 40,960 key states across 20 reopens, in addition to foreground reads.

The [window data](results/docker-endurance.txt) record engine page writes including descriptors, foreground updates and cleaning. Engine GB uses decimal units. WA divides these bytes by logical record bytes including headers, keys, values and expiry tombstones. Preload, restart and verification are outside the measurement windows. Peak occupancy is sampled at the end of each operation. Reclaimed counts removals observed during maintenance. TTL writes can be replaced before expiry. The last column gives the range after the first window.

These measurements use a Linux ARM64 container with a RAM filesystem and a 1 MiB TowerDB cache. Flushes exercise the publication sequence but do not reach physical storage. NAND writes, controller caching, a power interruption and sustained SSD wear require a device test. The results argue for retaining free space and measuring write cost at the intended live fill before choosing capacity.

To repeat after building the Linux image, use the following commands. The tool creates and removes its own temporary file. The two workloads together write about 107 GB at the engine interface.

```sh
docker run --rm --network none --tmpfs /scratch:rw,size=192m -v "$PWD:/src:ro" towerdb-linux bash -ec '
  cmake -S /src -B . -G Ninja -DCMAKE_BUILD_TYPE=Release
  cmake --build . -j5 --target endurance
  export TMPDIR=/scratch
  ./endurance 50 500000 10
  ./endurance 80 500000 10' > endurance.log
python3 -B ci/endurance_report.py endurance.log
```

## Checkpoint interruption and extent reuse

The [asynchronous checkpoint sweep](async-checkpoint.md#correctness) adds interrupted source reads and stale completion checks to the coverage below. The [selective mirroring model and tests](mirrors.md#validation) separately cover deferring updates ahead of a planned window.

The [checkpoint model](../model/Checkpoint.tla) follows one logical record through a bank switch and reuse of its old extent. A foreground overwrite or deletion can finish on the source before or after the copy cursor reaches the key. A reader can hold a source plan and the new descriptor can reach stable storage before its flush returns. At every crash the model checks that recovery preserves the acknowledged value or deletion. A live read must never observe reuse of its extent.

A second checkpoint request during a copy joins the current work. It must preserve the copy cursor and the destination. The model admits up to two such requests during the copy. TLC explored **252 distinct states** and found no violation with the normal rules. Six controls dropped the foreground mirror, skipped the destination flush, reused the old bank before the new descriptor was durable, allowed reuse with a live read, reset the cursor or erased the destination on a retry. Each produced the expected counterexample. A reachability test requires both retries, successful deletion, release, reuse and recovery in one execution. The [CI runner](../ci/publication-model.sh) checks this model alongside [single-group publication](redpanda.md#checking-publication-order-with-tla).

The [C++ crash test](../tests/crash.cpp) covers 342 cases per configuration. Each of 36 sweeps ends with a successful completion, leaving 306 actual interruptions. The four combinations of on-demand or reserved indexes and single or repeated requests give **1,224 simulated cuts and 144 successful completions**. A local negative control changed a temporary copy of Engine::checkpoint to set the cursor to zero when already copying. The single-request tests still passed and both repeated-request tests failed when the remaining half of the copy budget ran out.

The test places an 8 KiB record before or after the copy cursor, acknowledges its update or deletion, then interrupts the switch or the next reuse of the original bank. It drops volatile bytes, varies torn-write prefixes from zero to three pages, reopens and checks the acknowledged record and an unrelated sentinel. A separate [reactor test](../tests/reactor.cpp) holds reads across maintenance deadlines. The model abstracts foreground publication as an already durable operation. It does not prove equivalence to the implementation or storage controller.

## Reserving checkpoint memory

**Keep the reservation off by default.** With a ten-million-key capacity the new option eliminated a 5.13–5.78 ms allocation at each checkpoint in a sparse microbenchmark. At one-million-key capacity it gave slower client GET P99 on both SPDK traffic passes. Neither test represents full-scale storage.

With `--reserve-checkpoint` each owner allocates both banks before accepting traffic. This reserves roughly 30 bytes per configured key for slots alone, plus two sets of expiry bounds. On successful publication the previous active index becomes a spare. If copying instead runs out of space, the engine recycles the abandoned destination. Neither can be read as a spare. On the next checkpoint each maintenance budget unit resets one group of up to 256 slots and its expiry bound. Once all groups are clear, normal copying starts at slot zero. During reset, writes only change the active bank. During copying, the usual mirroring rules apply.

This moves work into startup and the beginning of cleaning. A delayed copy may leave less space for incoming writes. Budget limits bound slots per call, with no bound on elapsed time. The [engine test](../tests/engine.cpp) interrupts resets, modifies and deletes keys, checks TTL and repeatedly reopens across switches. The [checkpoint fault suite](../tests/crash.cpp) runs 342 cases per mode with single requests and again with repeated requests.

### Allocation and reset timing

The [microbenchmark](../tools/checkpoint_bench.cpp) used a memory device with 128 live 8 KiB values and 12.5 million slots. The owner started three checkpoints on each fresh engine. Startup includes initial allocation. Begin times the checkpoint call itself. The longest step is the maximum of all eight-unit maintenance calls, including publication. The two later switches in each reserved run needed 6,104 reset calls apiece, including the last partial group. All values were checked after each switch. [Raw measurements](results/docker-checkpoint.txt)

| Policy | Startup ms | Begin µs | Longest step µs | Longest reset step µs | Total ms |
|---|---:|---:|---:|---:|---:|
| default-1 | 5.577 | 5,423.541–5,675.417 | 372.584 | — | 63.454–64.022 |
| reserved-1 | 11.217 | 0.125–0.166 | 65.333 | 20.458 | 55.963–60.529 |
| reserved-2 | 10.762 | 0.125–0.167 | 46.792 | 29.000 | 56.112–59.454 |
| default-2 | 5.513 | 5,134.375–5,775.084 | 393.083 | — | 61.955–62.671 |

### Client latency during cleaning

These four untraced runs used the [same isolated SPDK setup](stalls.md#yielding-between-read-batches) and 192 MiB RAM namespaces. Index capacity was one million keys, with 4,096 preloaded 8 KiB values, durable writes, 16 connections and 4,500 scheduled operations/sec at 85/15. All 144,000 replies were checked and each run switched twice. Times are µs from scheduled arrival. The [client metrics](results/docker-reserve.jsonl) cover only this workload. They do not prove which individual operations were delayed by cleaning.

| Policy | GET P99 | P99.9 | Max GET | SET P99 | In window | Switches | Server vCPU |
|---|---:|---:|---:|---:|---:|---:|---:|
| default-1 | 221.7 | 589.8 | 2,534.6 | 297.0 | 36,000 | 2 | 0.245 |
| reserved-1 | 237.3 | 404.5 | 4,748.2 | 300.5 | 36,000 | 2 | 0.237 |
| reserved-2 | 246.8 | 745.5 | 5,389.6 | 300.5 | 36,000 | 2 | 0.239 |
| default-2 | 226.8 | 443.9 | 1,530.7 | 277.0 | 36,000 | 2 | 0.243 |

Both experiments ran on Linux ARM64 in Docker. Reproduce in a fresh container with at least eight available CPUs.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash -ec '
  bash /src/ci/stall.sh reserve
  cmake --build . -j5 --target checkpoint_bench
  LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib taskset -c 2 ./checkpoint_bench 10000000 > /out/index.log'
python3 -B ci/checkpoint_report.py "$out/index.log" "$out"
```

## Measuring controller and media writes

Use an SPDK build of [towerctl](../tools/ctl.cpp) on an isolated test machine with the database stopped. Specify the same [controller map](nvme-set.md) and owner count as the workload. Keep the drives, namespaces, firmware and ordering fixed. Exclude other traffic on the controllers and endurance groups. Their totals may cover multiple namespaces. Raw snapshots contain hardware identifiers including serial numbers. Keep them private.

```sh
set -eu
umask 077
out=$(mktemp -d)
./build/towerctl health-set "$MAP" 4 > "$out/before"
# Run the versioned workload below, collect server counters, then stop towerd.
./build/towerctl health-set "$MAP" 4 > "$out/after"
python3 -B tools/nvme_wear.py "$out/before" "$out/after" --require-media
```

For one device use `health-pcie "$TRANSPORT" "$SERIAL"` or `health-tcp "$TRANSPORT" "$SERIAL"` at both endpoints. These commands connect to the named controller and use namespace 1 for identification. They issue [SPDK admin log reads](https://spdk.io/doc/nvme_8h.html) without opening a TowerDB database. The tool requests controller SMART page `02h`, plus page `09h` if the controller advertises endurance groups and the namespace has a group ID. Both requests retain asynchronous events. A command failure invalidates the sample.

The [comparison](../tools/nvme_wear.py) checks identities and subtracts 128-bit counters per member. It records warnings, percentage used, power cycles, unsafe shutdowns and media errors alongside three different measures of writes.

- Compute **engine amplification** separately from TowerDB page bytes divided by logical update bytes. Keep foreground, cleaning and checkpoint traffic in the total. The full-value [capacity driver](live-churn.md#engine-writes-during-the-capacity-run) accepts `--engine-writes` to record the INFO deltas and use the acknowledged client key and value bytes as the denominator. Match measurement intervals before comparing counters. A drive snapshot that includes preload covers more traffic than this driver interval.
- The [SMART host counter](https://learn.microsoft.com/windows/win32/api/nvme/ns-nvme-nvme_health_info_log) counts thousands of 512-byte units, rounded up. Multiplying its change by 512,000 estimates bytes sent to the controller. An unchanged counter produces no byte estimate.
- [Endurance group host and media counters](https://learn.microsoft.com/windows/win32/api/nvme/ns-nvme-nvme_endurance_group_log) use [rounded decimal GB](https://www.snia.org/sites/default/files/technical-work/swordfish/release/v1.2.5a/html/NVMeMapping/Swordfish_v1.2.5a_NVMeMappingGuide.html). Media writes include controller work such as garbage collection. Divide changes within the same group. Use long intervals covering many GB to reduce rounding error. Check how the drive vendor reports physical NAND writes before drawing wear conclusions.

With `--require-media`, missing or unchanged group counters fail the comparison even if the command printed partial results. Without the option, inspect `null` fields for unavailable estimates. Both modes reject empty SMART pages, mismatched identities and decreasing or saturated write counters. Inspect all warnings and errors separately. Success only establishes counter coverage.

The [SPDK 25.05 fixture](../ci/health_probe.py) checked a single controller against the same member of a four-controller set, rejected a different serial and saw no change in namespace read or write counters. The file-backed target returned all-zero SMART pages. The comparison rejected them. [Synthetic tests](../tests/nvme_wear.py) cover nonzero counters across the 64-bit boundary and invalid samples. Physical SSD endurance remains unmeasured.

## Server loss during live traffic

Use the [interrupted capacity workload procedure](live-interruption.md) when the server stops during an active 85/15 schedule. Keep the client and its journal outside the fault domain. Check the original and the restored copy with the same sealed record. The interrupted schedule cannot qualify latency or endurance.

## Longer qualification runs

The native load generator accepts durations up to seven days. For a 72-hour experiment on an isolated Linux test machine, use a monitored local durable test volume, an empty database and a configured write budget. A four-shard periodic example appears below. Estimate available SSD endurance, leave sufficient disk capacity and monitor INFO plus host write counters during the run.

```sh
./build/towerd --file /mnt/tower/qualification --shards 4 --keys 2048 --pages 16384 --durability periodic
```

For [versioned hot-key traffic](protect-cache.md#versions-and-recovery), use `./build/latency --versioned-capacity --windows --poll-workers 2 --auth 6380 16 16000 60 8192 8192 512 90` against a disposable empty instance with the appropriate `TOWER_PASSWORD`. This preloads 8,192 keys and mutates the population. It schedules 90% of requests to 512 hot keys. The number of keys in each range must be divisible by the connection count. The driver checks every GET against the most recent acknowledgment on the owning connection. The accompanying SPDK runner also checks the final values on restart.

For full-width versioned streams, [interpret the new UNBLOCKED counters](commit-timing.md#which-gets-still-missed) alongside scheduled GET p99. A high `rtt_only` count puts the delay after the client starts sending. This includes client and network work as well as server time.

For a longer run, replace `--windows` with `--windows-stream` and save standard output. The [streaming procedure](versioned-stream.md#how-to-check-a-run) checks that all scheduled reads and writes completed, reconstructs every expected version and verifies every recovered value and expiry. Use a fresh, dedicated durable instance and the [separate acknowledgment ledger](#independent-acknowledgment-ledger) for cuts during active writes.

From another shell on the same host run `./build/latency 6380 4 5000 259200`. At full rate this schedules 1.296 billion requests, approximately 194 million updates. The load generator fails on a mismatched reply or timeout. This is a hot-set endurance test only. Run separate high-fill and cold-data trials before extrapolating. The command documents a future experiment and is not a recorded result.

### Versioned 72-hour workload

For the separate full 8 KiB capacity workload, [check the planned owner turnover](live-churn.md#can-the-schedule-turn-over-every-log) before reserving device time. At 100 billion records, a 72-hour test at 16,000 commands/s cannot fill every log with new client writes. For a separate turnover test, size the fixture using the [per-owner replay](live-churn.md#checking-each-owner), then use `live_churn.py verify --require-turnover` with the original journal and client log. Keep the report even if coverage fails. Check `sets_in_window` for each owner, the final backlog, scheduled GET p99 and the measured drive writes. A successful final-state check after draining leaves deadline coverage open. The mixed-width example below uses a different record distribution.

Use [streaming windows](stream.md) to rotate writes over the whole population, verify the bytes on each GET and check the last version of every key after a restart. This is a separate proposed hardware run. Use a disposable empty target, a durable server and a separate load host. Reserve the device write budget before starting. At 16,000 commands/s for 259,200 seconds this schedules 4,147,200,000 commands and 622,080,000 SETs plus preload. Record drive counters before, during and after the run. Server page counts measure engine writes. They cannot establish physical NAND wear.

Set HOST to the private name from the server certificate, CERTS to the client certificate directory and TOWER_PASSWORD in the client environment. Both the [proxy](network.md) and [native TLS listener](native-tls.md) accept this client. Use the same termination point before and after restart and record which process performs TLS. The example uses 7,820 records and the [mixed-width workload](cycle.md). Match the live population and spare space to the target device before interpreting wear. Keep the log on the client and check the driver exit code.

```sh
set -eu
out=$(mktemp -d)
echo "$out"
./build/latency --churn-ms 100 --windows-stream --poll-workers 2 \
  --tls "$HOST" "$CERTS/server-ca.crt" "$CERTS/client.crt" "$CERTS/client.key" \
  6502 20 16000 259200 7820 > "$out/client"
python3 -B tools/stream_check.py --deadlines "$out/client"
```

After the schedule drains, stop all writers. Restart TowerDB with the original storage geometry. Keep other writers off the recovered instance and run the following command using the same client log. Repeat against a restored copy with its own host and credentials.

```sh
python3 -B tools/powercheck.py verify-stream "$out/client" "$HOST" 6502 "$CERTS" --exact-population
```

The verifier waits out timed writes, then pipelines GET and PTTL in batches of at most 16 keys. It checks every value against the ledger and rejects any remaining TTL. A logically expired record must return both a missing value and PTTL `-2`.

Use `--exact-population` on the dedicated server and on its restored copy. It reports `persistent` and `expired` and requires DBSIZE to equal the persistent count. Counts between that target and the preload size can include expired entries awaiting a sweep. The checker waits up to five seconds for those to clear. Set `--expiry-wait-ms 0` for an immediate check or lengthen the timeout for large populations. Counts outside that range fail immediately. Without the flag, `verify-stream` checks just the named keys so a shared fixture can contain other data. The [encrypted regression](../tests/native_tls.py) verifies that an unexpected key fails the dedicated check.

Require checked to match the key count, a zero exit from each command and [an exact GET p99 pass](deadlines.md#exact-deadline-test) under 250,000 ns from scheduled arrival. Check p99.9, individual slow seconds, missed deadlines and backlog separately. The command waits out the final TTL and reads every expected key over authenticated TLS. It requires the complete client log and rejects any storage refusal. Use the [separate acknowledgment witness](#independent-acknowledgment-ledger) when interrupting power during writes. A completed schedule cannot witness an in-flight write.

## Cache and expiration regression tests

[Two 10M-operation runs](results/cache-soak.txt) on ARM64 Linux in Docker used the same deterministic stream on separate temporary files. Run `./build/soak 10000000 --cache` and `./build/soak 10000000`. The cache variant allocates 256 pages (1 MiB) and clears the cache before every recovery. Both runs applied 1,501,758 updates, performed 93 bank switches and verified all 2,048 keys against the model on 21 reopens. Both wrote 376,840,192 bytes at 1.655× engine write amplification.

| TowerDB cache | Backend pages read, including recovery | Elapsed |
|---|---:|---:|
| 1 MiB | 626,635 | 38.36 s |
| Disabled | 10,371,003 | 59.61 s |

The cache avoided about 94% of backend page reads on this small working set. The file backend also used the OS page cache. These are engine counters and a single timing sample per configuration. They do not measure physical NAND traffic or network latency.

[Idle sweep measurements](results/ttl-idle.txt) used a shared O_DIRECT file, 512 keys with one-hour TTLs, 128-byte values, a single shard, periodic publication and no TowerDB cache. In two seconds of idle time, revision 9b568b9 read 2,290 and 2,304 pages across the two trials. The [regional expiry bounds](storage.md#expiration-and-foreground-requests) reduced both counts to zero. This test excludes keys that expire during the interval.

To reproduce the idle comparison on Linux, first build the current revision as described in the README. Use an empty build-ttl directory and a temporary filesystem that supports direct I/O.

```sh
mkdir -p build-ttl/previous
git archive 9b568b9 -- src tools CMakeLists.txt tests | tar -xf - -C build-ttl/previous
cmake -S build-ttl/previous -B build-ttl/old -DCMAKE_BUILD_TYPE=Release
cmake --build build-ttl/old --target towerd --parallel 4
python3 -B tests/ttl_idle.py ./build-ttl/old/towerd ./build/towerd ./build/towerd ./build-ttl/old/towerd
```

With a single current binary, the test asserts zero idle reads. The [engine tests](../tests/read_path.cpp) cover expiry at the deadline, stale bounds after replay, a shortened TTL behind the scan cursor, interrupted checkpoints and a partial final region.

## Durable publication and concurrent recovery

The [barrier test](../tests/overlap.cpp) blocks the file publisher at the first and second flush. During each pause an unrelated GET can complete. The test verifies that changed keys, deleted keys, TTL removals, a hash collision and ineligible commands block the queue. Separate runs inject errors into each flush and the descriptor write. A failed publication must leave the generation unchanged and propagate the failure to the owner.

The [TCP crash test](../tests/concurrent_restart.py) runs three writers and four readers on a single shard. Each writer updates two keys to the same increasing version using MSET. Readers check monotonic single-key results and an unrelated 8 KiB value. When a writer reaches 96 acknowledgments the test interrupts the server with SIGKILL. Recovery uses the default server path with the page cache disabled. For every pair, both versions must match, be at least as high as the last acknowledged and observed values and be no greater than the highest issued version. This permits an operation that reached storage just before a lost reply. The oracle checks final state for each writer. Intermediate operations can be overwritten before verification.

[Ten ARM64 Linux trials](results/concurrent-restart.txt) on disposable Docker O_DIRECT files exercised 2,861 acknowledged pair updates with prefill and overlap enabled. Five used a 1 MiB cache and five disabled it. All recovered pairs satisfied the bounds. Reproduce from a Linux build with a direct-I/O-capable temporary filesystem.

```sh
ctest --test-dir build -R '^overlap$' --repeat until-fail:20 --output-on-failure
for i in 1 2 3 4 5; do
  python3 -B tests/concurrent_restart.py ./build/towerd --direct || exit 1
done
python3 -B tests/restart.py ./build/towerd ./build/latency --direct --overlap-reads --prefill
```

The last command checks a separate sequence of 768 acknowledged writes and deletes, including binary keys and values up to 8 KiB. On macOS ARM64, the original barrier test in 7686862 passed 20 ThreadSanitizer repetitions, and both concurrent TCP cache variants passed with the instrumented server. These process tests leave the OS and drive powered on.

## Single-shard reactor recovery

The [reactor tests](../tests/reactor.cpp) use two simulated asynchronous slots and deliberately finish the newest request first. They verify that an outstanding GET sees the original record before a replacement write, then reopen the updated bank after a checkpoint. Other cases inject a read failure, corrupt a record and fail each commit barrier. They require the writer's reply buffer to remain empty on failure.

The [Linux direct I/O test](../tests/concurrent_restart.py) ran the same three writers and four readers with the file reactor enabled. It checked the recovered version bounds and atomic pairs after a kill, reopening with the default server. This run verified 286 acknowledged updates with the cache disabled and 261 with it enabled. The number varies with scheduling.

```sh
python3 -B tests/concurrent_restart.py ./build/towerd --direct --reactor
```

The [SPDK test](../tests/nvme.py) used a RAM namespace with the cache disabled and with a 1 MiB cache. Both cases ran with synchronous publication and again with asynchronous publication. Each run verified 20 successive acknowledged atomic updates to two version fields and one 8 KiB value. Twelve clients queried the same key during every update. In each run all 240 overlapping reads returned either the complete previous version or the complete new one. All 240 reads submitted after acknowledgment returned the new one. After queuing additional reads the test killed the server during the pipeline and recovered both version fields and the last 8 KiB value through the default worker. The four runs ended at versions 20, 40, 60 and 80. Only the uncached hot-key runs submitted asynchronous GETs before the final pipeline. This tests server process loss while the storage target remains available. Testing host power loss requires separate equipment.

A separate cold-start check in the same suite opens 17 connections, each pipelining two reads of its own 8 KiB key. The first reads submitted 17 asynchronous requests for 51 pages. The second reads hit all 51 pages. A following MGET and another hot GET used no additional device reads. The [simulated device](../tests/reactor.cpp) also verifies a hot hit while all slots are occupied, a partial hit, detached completion, expiry, two bank switches and exclusion of failed and corrupt completions from the cache.

The same deterministic harness runs 10,000 seeded commands in each of durable and buffered modes against 16 binary keys of 256 bytes. Eight clients share two read slots and eight cache pages. Values range from empty to 8 KiB. Each reply is checked against an in-memory model, including deletions, overwrites and reads queued before writes. The test requires evictions, saturation and repeated bank switches, then shuts down cleanly, disables the cache and compares every key after replay. This checks graceful buffered shutdown. A crash can still lose buffered acknowledgments.

## Asynchronous commit tests

The [reactor tests](../tests/reactor.cpp) inject a submission and a completion failure at each of two data writes, the data flush, descriptor write and final flush. Each of the ten failures withholds the pending write acknowledgment and the dependent read. A successful sequence lets a warm and a cold GET finish before the writer, fences both members of an MSET and checks deletion, reuse of a disconnected writer’s reply target, shutdown and replay. A further 10,000 seeded operations exercise overlap with cache eviction and repeated bank switches.

The [power-loss model](../tests/crash.cpp) runs 90 recovery traces across two MSETs. The first updates an 8 KiB field and a short field. A dependent GET, a second MSET of the same keys and another dependent GET wait in order. An unrelated GET can complete during the first commit. Nine tear lengths from zero through 12 KiB cross nine operation boundaries and the successful path. Each trace discards volatile writes and the entire page cache. The test checks both write acknowledgments, both dependent replies and the recovered pair. Recovery may include the next unacknowledged write in full. It must preserve every acknowledged change until superseded and must never mix versions. This model cannot establish physical drive power-loss behavior.

The [SPDK integration suite](../tests/nvme.py) queues a writer with a pipelined read, a cached GET, a cold GET and a dependent GET on four sockets. The test checks the reply values and requires both independent reads to start during publication, at least one reply to finish during publication and the dependent read to wait. It also checks that each asynchronous hot-key run completes 21 publications before the process kill. See the [SPDK integration instructions](storage.md#reproduce-the-linux-integration-test).

### Delayed write completion and socket ordering

The [delayed-target test](../tests/nvme_delay.py) uses a separate 32 MiB RAM namespace with a 500 ms completion delay on each write. One client issues an MSET while two others request unrelated 8 KiB values, one cached and one uncached. A fourth connection reads a changed key. The server sees the writer first. This deliberately extreme delay crosses the 10 ms maintenance interval.

In the first implementation the warm reply reached its socket at about 500 ms. The reactor prepared the cold reply during publication, then drained the commit for maintenance before it could send that reply. The cold reply reached its client around 1,001 ms, when the writer's acknowledgment was already available. Counting internal completions alone missed this behavior.

The reactor now defers due maintenance until publication completes and checks for deferred work before the next mutation. The [deterministic test](../tests/reactor.cpp) forces a checkpoint during a commit and verifies that the next writer cannot starve the work. In two delayed-target checks both read replies arrived 500–504 ms after release with overlap and about 1,000 ms without it. The assertions compare socket readiness and impose no latency threshold. With overlap, both replies arrived before the writer's acknowledgment was readable. A dependent GET waited for publication. In this earlier implementation the remaining half-second was the synchronous data write.

A final repetition killed the server after both unrelated replies arrived but before the write acknowledgment. The original worker reopened the namespace and checked that both fields agreed and both unrelated values survived. The first recovery returned the last acknowledged pair (2, 2). The repeat returned the unacknowledged pair (3, 3). An unacknowledged write can either persist completely or be absent. These artificial delays test ordering and do not estimate normal drive performance.

### Queued commands and socket progress

The [eight-connection case](../tests/nvme_delay.py) puts the dependent requests first. With the server paused, clients send an MSET, a dependent GET with a pipelined second GET, DBSIZE, INFO, another writer with a pipelined GET, a GET for that writer's new key and finally two independent 8 KiB GETs. The server visits the connections in that order. Each write completion on the RAM target is delayed by 500 ms.

On [8c92e83](https://github.com/nphase/towerdb/commit/8c92e83607aeaace0b9c74f5fb671e90a1029e12) the two independent replies took about 2,001 ms. The reactor waited for both publications while processing the earlier sockets. On the [first queued implementation](https://github.com/nphase/towerdb/commit/101b67393614a046a60848865db511c725d7ecf4), both replies arrived after about 500 ms in two runs. At that point none of the six earlier sockets had a readable reply. Only the synchronous data write had to finish. The test asserts socket readiness and values, so its outcome does not depend on a timing threshold.

In those runs the queue peaked at five commands. INFO saw four keys, one completed commit and two commands still waiting. After the second writer finished, INFO saw five keys, two commits and an empty queue. Both pipelined GETs saw the expected versions. The [simulated tests](../tests/reactor.cpp) separately exercise a full queue with disconnected readers, rejection of a new write, an independent GET while full, reuse of a disconnected writer's connection object, multi-key dependencies and graceful shutdown. These tests use injected delays or simulated storage. They do not measure physical NVMe latency.

### Asynchronous data writes

With asynchronous data writes enabled through `--overlap-reads --async-writes`, the [delayed target](../tests/nvme_delay.py) still holds each write completion for 500 ms. In the four-connection check both independent GET replies arrived within 1.16 ms in one run and 0.21 ms in another. The synchronous control took about 1,000 ms. Both crash repetitions recovered the last acknowledged pair (2, 2). The test checks the paired values after recovery and allows the entire unacknowledged update to survive.

The eight-connection check now writes the same additional key twice in the first MSET. The first copy has an 8 KiB value and the second has a 4 KiB value. The command produces two extents totaling five pages. The frame fits in one 16 KiB receive so the server can parse the writer before later sockets. In two runs, the independent GETs arrived after 0.24 and 2.87 ms while all six earlier sockets were still waiting. INFO confirmed both GET replies were prepared during the data writes. It reported five keys after the first commit and six after the next. A separate worker reopened the namespace and verified the last copy of the repeated key and the other committed values.

The [deterministic collision test](../tests/reactor.cpp) uses two keys that share an initial slot and a 32-bit fingerprint but select distinct mutation bits. While the writer replaces one key twice, the other still returns its old value. The test checks that staged pages stay out of the cache until publication, repeats with caching disabled and verifies both values after reopening. The injected delays establish ordering. Use a separate benchmark for latency estimates.
