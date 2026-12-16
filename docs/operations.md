# Verification, backups and recovery drills

Stop the single-node server first. Keep an independent backup of each shard file. Use the same key capacity and shard count as the original server. A versioned copy is per shard. There is no cross-file online snapshot guarantee.

```sh
./build/towerctl verify build/demo/db.1.0 100000
./build/towerctl copy build/demo/db.1.0 100000 build/demo/repacked.1.0
./build/towerctl verify build/demo/repacked.1.0 100000
```

The tool acquires an exclusive lock on the read-only source, validates the selected commit and replays its records. Copy creates a new file exclusively, streams latest indexed versions, preserves expiry, commits and replays to compare every value. It refuses to overwrite a destination. Failed copies must not be used. Start with --file build/demo/repacked to check the copy. A successful verify does not certify the other bank, hardware integrity or the freshness of the selected commit. Investigate any unexpected rollback in generation. Never edit the original during recovery.

[Upgrade test](../ci/upgrade.sh) builds the first disk-backed network version bd71503 from Git history, opens its data with the current binary, checkpoints and verifies an older binary can read the new state. Requires a non-shallow clone. Changes that invalidate this test require a new version and explicit migration plan. The initial volatile Store experiment did not have this disk format.

## Failure and wear experiments

- Run ctest --test-dir build --output-on-failure for commit cuts, stale reads, corruption, checkpoint races, process loss, multi-owner network requests, offline verification and copy tests.
- Run bash ci/fuzz.sh with Clang and its Linux libFuzzer runtime. It seeds the parser with RESP frames, mutates arbitrary binary input and checks Store recovery under ASan and UBSan. Set RUNS to extend beyond the 100,000-case smoke run.
- Run ./build/soak 10000000 with an available temporary filesystem. A fixed seed drives uniform reads and overwrites on 2,048 keys with 128-byte values. A reference array checks reads. Commits occur every 512 operations, checkpoint maintenance every 64 and full comparison on reopen every 500,000 and at the end.
- For real power-loss acceptance, use a dedicated disposable host, a separate client-side ledger of durable acknowledgements and independent power control. Interrupt at randomized points including bank flips. Restart and check every acknowledged operation against the ledger. Repeat with volatile cache and device failure scenarios. Simulated cuts and process kills do not establish this guarantee.

A macOS ARM64 run with F_FULLFSYNC completed 10 million operations in 246.28 seconds. It applied 1,501,758 overwrites, completed 93 bank copies and verified 21 reopens. Engine writes totaled 376,840,192 bytes for 227,763,066 encoded mutation bytes, or 1.655×. This includes engine metadata but excludes filesystem and internal flash amplification. The run exercises repeated reclamation on a small keyspace. Long, high-fill hardware endurance qualification remains open.

The publication test (build/crash_tests) enumerates 130 fault traces. It varies the interruption point and retained byte prefix of failing writes during an ordinary group or a checkpoint with concurrent mutations. It requires the complete old or new group after recovery and the new group after successful acknowledgement. Separate tests fill a small bank, check that cleanup backs off when most records are still live and verify that a deletion can release space.
