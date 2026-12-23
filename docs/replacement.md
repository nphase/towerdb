# Restoring a backup to replacement NVMe

For multiple controllers use the [replacement set procedure](nvme-set.md#backup-and-replacement). The steps below cover one target controller.

**Experimental, offline only.** [Six replacement drills](results/docker-replacement.txt) on Linux ARM64 recovered all versions, deletes and live TTLs on a different RAM-backed NVMe/TCP namespace. Four additional process kills left the incomplete group closed to both startup and initialization. These are small tests on one machine. Physical PCIe, power interruption, controller caching and independently powered hosts still need qualification.

[Four interrupted 85/15 workloads](live-interruption.md#restoring-an-interrupted-image-onto-a-blank-namespace) passed backup, restore to a different file-backed SPDK namespace, re-export and full scans on native and Seastar. Inspect and export before starting the server. In a separate diagnostic, opening a high-occupancy image at 95% caused automatic cleanup to write 178 pages during an otherwise read-only scan.

## Operator procedure

1. Keep a trusted, complete [snapshot](operations.md#offline-shard-set-backup-and-restore) with its version 1 manifest, original owner count and per-owner key limit. Protect it from changes through the entire restore. A malicious writer able to replace the manifest and files can forge a set. Use the same build and hashing rules as the original server.
2. Stop TowerDB on the destination. Fence all other initiators and writers, including any OS driver, until verification finishes. Confirm the transport, **controller serial** and namespace 1 from an independent inventory. A serial alone does not establish exclusive access or identity. The tool has no reservation protocol.
3. Supply a dedicated, fully zeroed replacement with exactly the original pages per owner and no fractional page or remainder after slicing. A replacement may have a different serial from the original. The tool will not wipe, shrink, grow or merge a namespace. A deallocated region may read as nonzero. Discarding data is outside this procedure.
4. Use a matching Linux SPDK build of `towerctl`. The [snapshot tool](../tools/snapshot.py) accepts `restore-tcp` or `restore-pcie`. The second positional argument after the operation is the **destination transport**. The serial must match the controller at that transport. The following example uses the isolated four-owner bank fixture, 4,096 pages per owner and its synthetic serial.

```sh
replacement='trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:nqn.2025-01.io.towerdb:stall.replacement'
python3 -B tools/snapshot.py restore-tcp /backup/image "$replacement" \
    --towerctl build/towerctl --shards 4 --keys 1024 --expect-serial TOWER0002
```

5. Require a zero exit status. For an independent check, [export the replacement](operations.md#offline-spdk-export) into a fresh directory before any server opens it. An original SPDK export and this export should have identical manifests, including the SHA-256 digest of every logical image. A regular file backup may include unused bytes or an alternate descriptor that the exporter omits. In that case compare the selected commits and verify the data against an independent ledger.
6. Start the server with the original format, owner count and capacity. Add `--ring` for circular logs. Omit `--initialize`. Verify application keys and absolute expiry times, then test a durable update and cold restart before serving traffic. Expirations continue during downtime. Buffered and periodic writes after the backed-up generation may be absent.

```sh
./build/towerd --reactor --nvme-tcp "$replacement" --shards 4 --keys 1024 --durability durable
```

**After any failure or lost response, keep the target fenced.** A crash after the final descriptor has reached storage can leave a complete set even if the command never returned success. Inspect it offline. Do not initialize a partial device or attempt to resume by editing headers. A fresh attempt needs a separately confirmed, fully zeroed destination. Retain the original backup.

## Verification and publication order

- The parent locks the manifest and all regular files, checks the exact canonical manifest, hashes every file including holes and passes read-only file descriptors to [towerctl](../tools/ctl.cpp). The same open files are used through readback. Locks are advisory. Paths, geometry and allocation limits never come from the manifest.
- [Preflight](../tools/replacement.hpp) checks the selected commit, format, pages, generation, indexed count and every retained record's CRC and owner during replay. It allocates one recovery index at a time. This catches swapped owners, including a misplaced key later deleted. All source checks precede connecting to the target.
- The [driver](../src/nvme.cpp) checks the target serial, sector alignment and geometry. Every destination page, including any retired bank, must read as zero before the first write. The scan batches up to 32 page reads. The checks cannot exclude a competing initiator.
- The installer writes an invalid `TDBRSTR!` marker to the slot that will hold owner zero's selected descriptor, flushes it and checks it. An interrupted group with nonzero slices must never look like a blank, single-owner device. This page cannot pass descriptor validation or the blank check for initialization.
- The installer copies only committed extents. It preserves the active bank or both sides of a wrapped log, omits the wrap gap and leaves the alternate slot empty. It flushes every owner, reads the installed ranges back without a cache, compares them with the backup and rechecks the source and destination headers before publishing.
- Descriptors preserve generation, position, occupancy and circular padding. The [format conversion](../src/engine.cpp) adds the new slice coordinates and CRC32C when needed. Publication runs in reverse order, with a flush and descriptor readback per owner. The final owner zero descriptor replaces the marker. Converting the selected descriptor back to the standalone format must give the original bytes. The marker protects startup. There is no atomic multi-device commit.

Space costs include one index, the original backup and a matching new namespace. There is no second staging copy of the full backup. Time costs include hashing all logical bytes, replaying the source, scanning the whole destination and rereading retained records for verification. The [100 billion key sizing model](route-capacity.md) illustrates why the full scan alone could be expensive. Recovery time at that scale is unknown.

## What was tested

The [drill](../tests/replace_nvme.py) fills a fresh device with three versions of each binary 256-byte key and 8 KiB value, deletes one key and applies an expiry per owner, then kills the server. It takes the source subsystem offline after backup. The replacement uses another RAM device, subsystem and serial on the same SPDK target. The test re-exports before serving, verifies all hashes, reads every key, writes a new durable version per owner, kills the replacement server and verifies every key again. Single-owner bank restores cross from native to Seastar, and circular restores from Seastar to native.

| Layout | Owners | Key positions tested | Versioned SETs | Checks after restore and restart | Wrap gap pages |
|---|---:|---:|---:|---:|---:|
| Banks | 1 | 256 | 768 | 512 | 0 |
| Banks | 2 | 512 | 1,536 | 1,024 | 0 |
| Banks | 4 | 1,024 | 3,072 | 2,048 | 0 |
| Circular | 1 | 288 | 864 | 576 | 1 |
| Circular | 2 | 576 | 1,728 | 1,152 | 2 |
| Circular | 4 | 1,152 | 3,456 | 2,304 | 4 |

In all, 11,424 versioned SETs preceded backup. There were 14 deletions, 14 live TTLs and 14 post-restore durable updates. All 7,616 value or absence checks passed. Each trial rejected the wrong serial, an edited manifest, a false commit claim, a changed shard and a second install on nonblank media. Target counters showed zero writes and unmaps across those rejected attempts. No backup operation wrote to the original device.

The [fault test](../tests/replacement.cpp) covers 393 simulated interruptions at writes and flushes across the same six layouts. At a failed write it retains zero bytes, the first 512 bytes or the whole transfer. At a failed flush it models loss of unflushed data or persistence of the pending set. In 48 cases some owners had valid commits while owner zero remained unreadable. In 12 cases all owners were recoverable despite an interrupted final write or flush. Every readable shard matched the expected generation, value and expiry. The test also rejects a nonzero final byte in a later slice, changed source headers, bad routing and geometry, mixed formats and corrupted readback.

The [process interruption drill](../tests/replace_interrupt.py) kills the installer after the marker flush and after one, two or three of four descriptor flushes. It uses a test-only executable on a separate 4 MiB RAM target. After each kill, the regular server tries to open and to initialize with four, two and one owners. All 24 attempts failed without changing the target's write or unmap counters. The test keeps the storage process running throughout.

## Reproduce

Use the [Seastar fixture](runtime.md#reproduce) with CPUs 0 through 8 available. Both commands create their own disposable subsystems. Do not attach any host device.

```sh
docker run --rm --network none -v "$PWD:/src:ro" towerdb-seastar bash /src/ci/stall.sh replace-interrupt
docker run --rm --network none -v "$PWD:/src:ro" towerdb-seastar bash /src/ci/stall.sh replace-test
```

The portable simulator also runs as the `replacement` CTest without SPDK.
