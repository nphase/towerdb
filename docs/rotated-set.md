# Rotating descriptors on NVMe sets

The native SPDK server has an experimental, opt-in layout for circular logs on [sets of two or more controllers](nvme-set.md). It spreads successive commit writes over 512 locations per owner. The existing two-page layout remains the default. File images, single-controller attachments and the [disposable rotation experiment](descriptor-rotation.md) retain their existing formats. Seastar currently serves a single owner and cannot open a set.

**Why try this?** On one virtual controller, repeatedly writing the same two addresses produced [bursts of slow completions](write-bursts.md). The scratch experiment reduced scheduled GET p99 by 47–50% in four remote comparisons. This layout uses a separate tail on each owner and binds the descriptors to the entire set. The [comparison on four file-backed controllers](set-layout.md) passed both restart checks on both layouts and missed the latency target. Compare on dedicated drives before changing the default. The seven bursts in the original [47 ms run](ssd-staging.md) lack a complete command recording.

**Use blank test media with exclusive access.** Keep client traffic fenced through conversion, verification and cutover. Retain the original media and an independent backup. These tests cover software interruptions. Physical power loss, controller write caches, media wear and replacement on independent SSDs are still open.

## Select the layout

Choose `tcp-rotate512` or `pcie-rotate512` as the first field of a **new** [set file](nvme-set.md#set-file). Retain the exact ID, owner count, order, serials and namespace identities after installation. Use a fresh nonzero set ID for each installation. The transport addresses can change. A map for two disposable targets could start with this line, followed by the two normal serial and transport rows.

```text
tcp-rotate512 aabfed0123456789aabfed0123456789 4 2
```

Specify `--nvme-set` and `--ring` on the native durable reactor. For a new empty database, use `--initialize` once. For a migration, use the restore procedure below and omit `--initialize` entirely. A change to the map header alone cannot convert a database. Banks are rejected.

Every physical slice must have at least 544 whole 4 KiB pages. If the desired logical file has L pages, each rotated slice needs exactly L + 512 physical pages. Multiply by owners per controller to size each namespace. For four owners on two controllers with 4,096 logical pages each, use **9,216 physical pages per controller**, or 36 MiB. The ordinary layout uses 32 MiB for the same logical capacity. The reservation adds 128 MiB across 64 owners.

In INFO, `nvme_namespace_pages` and `nvme_set_pages` count physical pages. `nvme_shard_pages` counts logical pages per owner including two logical descriptor addresses. A rotated set reports `nvme_rotated_pages_per_owner=512`. Cache and cleaner calculations use L − 2 data pages. The [health check](operations.md#measuring-controller-and-media-writes) reads controller logs without scanning the database.

## Convert and roll back offline

Use the original per-owner key limit and original shard count for every operation. This example starts with an ordinary ring on a set. Provision the blank destination with 512 extra pages per owner. The serial argument is an independent check against the replacement controllers. All output directories must be new.

```sh
set -eu
ctl=./build/towerctl
snapshot() {
  python3 -B tools/snapshot.py "$@" --towerctl "$ctl" --shards 4 --keys 2048
}
"$ctl" verify-set original.set 4 2048 > original.commits
snapshot backup-set original.set before
snapshot restore-set before rotated.set --expect-serial TOWER0003,TOWER0004
"$ctl" verify-set rotated.set 4 2048 > converted.commits
cmp original.commits converted.commits
snapshot backup-set rotated.set converted
cmp before/data/manifest.json converted/data/manifest.json
```

Verify the restored service on an isolated network before permitting traffic. With the example geometry, start it with the following options and the same authentication and TLS settings as the original service.

```sh
./build/towerd --reactor --shards 4 --nvme-set rotated.set --keys 2048 --ring \
  --durability durable --read-depth 8 --overlap-reads --async-writes
```

For rollback before taking any new writes, the untouched original remains available. **After accepting writes on the rotated set, returning to the old copy would discard them.** Stop clients and writers, fence the set and export a fresh backup. Restore into new blank ordinary media with L physical pages per owner. A file restore is also possible using the [normal snapshot procedure](operations.md).

```sh
"$ctl" verify-set rotated.set 4 2048 > current.commits
snapshot backup-set rotated.set current
snapshot restore-set current rollback.set --expect-serial TOWER0005,TOWER0006
"$ctl" verify-set rollback.set 4 2048 > rollback.commits
cmp current.commits rollback.commits
snapshot backup-set rollback.set rolled-back
cmp current/data/manifest.json rolled-back/data/manifest.json
```

For incomplete installation or verification failure, keep the target fenced. Preserve the source and failure evidence. Repeat the restore on a separate blank target. There is no erase, resize or in-place retry. After an abnormal UIO process exit, follow the [controller reset procedure](remote-ssd.md#failed-recovery-on-direct-reattachment) before reattachment.

## Physical format version 1

All offsets below are bytes within a 4 KiB page. Integers are little-endian. The last four bytes hold CRC32C over bytes 0–4091. The [mapping](../src/set_device.hpp) retains the ordinary logical set descriptor for the engine and uses a separate encoding on media.

| Physical page in each slice | Purpose |
|---|---|
| 0 and 1 | Permanent guards with magic `TWRGRD01`, first generation at offset 8, width 512 at 16 and guard ordinal at 24 |
| 2 through L − 1 | Ordinary circular record data at unchanged logical offsets |
| L through L + 511 | `TWRROT01` descriptors at L + (generation modulo 512), with the first generation at offset 4056 |

Each guard and descriptor records L at offset 32, aggregate **logical** pages at 40, owner count at 48, global owner ID at 56 and the [complete set identity](nvme-set.md#durable-identity) beginning at 72. Both guards are checked byte for byte. The descriptor preserves generation, head, occupied pages and wrap gap. Unused guard fields are zero. The first generation is 1 on initialization or the source generation on restore. This distinguishes a legitimate one-entry restore from a gap in history. Export emits a normal standalone `TOWERR02` ring image with the same generation, data ranges and expiry timestamps.

1. Before installation, scan all physical slices for nonzero bytes. Flush and read back both guards on each owner before copying records. Their nonzero, distinct magic prevents an ordinary initializer from treating the set as empty. A guarded slice without a valid publication fails on restart.
2. On [restore](../tools/replacement.hpp), verify source records and placement, copy and read back committed ranges, recheck guards and publish owner zero last. A partial set cannot enter service. On normal writes the order stays data, flush, descriptor, flush, acknowledgment. A storage error fences the owner.
3. On attach, scan all 512 locations per owner. Validate generation, position, checksum, start generation and identity. Require consecutive history up to 512 entries or the initial generation. Only the next victim may be torn or zero. Reject a gap elsewhere, two damaged entries, mismatched guards or a misplaced intact entry. Decode the latest two logical slots, then apply normal geometry, record checksums and routing checks. Offline verification and export rescan the directory at the end so a new publication in a previously unused slot cannot escape the comparison.
4. Recovery assumes one interrupted publication per owner. A subsequently damaged newest page can resemble an unacknowledged interrupted write. A complete log rollback or a clone with identical identities can also evade local checks. Retain an external acknowledgment ledger for power-cut testing.

## Validation

The [device model](../tests/replacement.cpp) stopped a two-owner restore at all 28 writes and barriers with five retention lengths each. Of 140 interruptions, 10 left only the nonzero owner readable and six left the full image valid. Owner zero never opened alone. It checked the newest values and expiry timestamps wherever publication succeeded. Another 32 cuts and eight acknowledged controls exercised the next durable overwrite and a subsequent restart. Tests also cover a missing or torn next victim after wrap, earlier holes, multiple damaged slots, a changed generation during verification, mismatched identity and legacy startup.

The [Linux SPDK test](../tests/rotated_set.py) ran two pairs of file-backed NVMe/TCP controllers. It restored at generation 531 per owner, checked both manifests, wrote another 530 versions per owner and killed the database and storage target. It checked every guard and all 2,048 physical descriptor slots at generation 1,061 before restarting. It wrote once more on each owner, killed the database again and rolled back the **current** backup to a fresh ordinary set. A fresh rotating set then ran through cleaning and log wrap with another process kill. The test verified all 64 maximum-size keys and 8 KiB values after recovery. Across all stages it acknowledged 10,000 SETs and killed four server processes. It checked that six invalid opens or installs produced no device writes.

### Independent acknowledgment checks

The [encrypted interruption test](../ci/rotated_cut.py) used four file-backed NVMe/TCP controllers, one owner per controller and a separate SQLite ledger. It killed the server and target in every trial, reopened the same files, checked each generation with `towerctl verify-set` and compared every recovered key with the witness. Device counters recorded zero bytes written during verification and restart. The client, server and target shared one powered Linux VM.

For each [multi-key trial](results/docker-rotated-cut.jsonl), four owners first received one anchor key each. A round then updated seven maximum-size records per owner using one command. With a single group per owner the sequence repeats MSETNX, MSET and DEL. Initialization and the anchor consume generations one and two. No cleaning intervened. The cut round therefore selected an exact generation and physical slot.

| Cut command | Round | Generation on owners 0–2 | Physical slot | Owner 3 generation | Ledger successes | Unresolved | Live group keys |
|---|---:|---:|---:|---:|---:|---:|---:|
| MSET | 509 | 511 | 511 | 510 | 2,034 | 2 | 28 |
| DEL | 510 | 512 | 0 | 511 | 2,038 | 2 | 7 |
| MSETNX | 511 | 513 | 1 | 512 | 2,042 | 2 | 21 |
| MSET | 512 | 514 | 2 | 513 | 2,046 | 2 | 28 |

The ledger recorded 8,160 successful group commands and eight unresolved outcomes. On each final round the driver withheld the third success from the ledger, sent the fourth request, then killed the server without reading that reply. The third group always survived completely. The fourth always retained its prior state. That request could have been interrupted before admission. All 112 group key states and 16 anchors matched across the four trials.

A fifth trial recorded 8,192 SET acknowledgments across 512 keys using [powercheck](../tools/powercheck.py). It verified the latest 8 KiB value for every 256-byte key after restart. Each key was overwritten 15 times. The per-owner generations were 1,873, 2,081, 2,241 and 2,001, including initialization. Neither witness substitutes for [physical power cuts with an independent powered client](operations.md#four-controller-interruption-results).

### Reproduction

Run the model in any standard build. Use the [isolated Linux SPDK image](allocator.md#reproduce) for the other checks with the source at `/src`, SPDK RPC tools on PATH and a private network namespace. The Python fixtures start private controllers over temporary files and need no raw device access.

```sh
cmake --build . --target towerd towerctl replacement_tests
./replacement_tests
python3 -B /src/tests/rotated_set.py
python3 -B /src/ci/rotated_cut.py
python3 -B /src/ci/health_probe.py
```
