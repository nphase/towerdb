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
