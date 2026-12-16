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

Two more deterministic cases pause an asynchronous periodic publication at its first barrier and write a later 8 KiB value. Recovery must expose only the sealed extent. An injected error publishing its descriptor must reach the caller and leave the prior commit readable. See [crash tests](../tests/crash.cpp).

## Longer qualification runs

The native load generator accepts durations up to seven days. For a 72-hour experiment on an isolated Linux test machine, use a monitored local durable test volume, an empty database and a configured write budget. A four-shard periodic example appears below. Estimate available SSD endurance, leave sufficient disk capacity and monitor INFO plus host write counters during the run.

```sh
./build/towerd --file /mnt/tower/qualification --shards 4 --keys 2048 --pages 16384 --durability periodic
```

From another shell on the same host run `./build/latency 6380 4 5000 259200`. At full rate this schedules 1.296 billion requests, approximately 194 million updates. The load generator fails on a mismatched reply or timeout. This is a hot-set endurance test only. Run separate high-fill and cold-data trials before extrapolating. The command documents a future experiment and is not a recorded result.
