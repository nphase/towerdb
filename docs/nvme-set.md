# Multiple NVMe controllers on one node

The native Linux server can split its owners across **2 to 64 explicitly named controllers**. Each owner has one queue pair, one contiguous range on namespace 1 of one controller and one pinned reactor. The request path still selects its owner from the high 16 bits of the key hash. The extra placement calculation runs at startup. No request spans drives within an owner.

This layout adds capacity. It provides no redundancy. Keep an independent backup and fence other initiators. A missing member prevents startup. A device failure during service can stop the group. There is no degraded serving mode, online resize, automatic rebuild or disk hot swap.

[Experimental descriptor rotation](rotated-set.md) is available on newly provisioned sets with circular logs. It changes the map header and needs 512 additional physical pages per owner. The rest of this page describes the default two-page layout.

## Live capacity

A separate [five-minute test with native TLS](native-tls.md#larger-working-set) preloaded 300,000 mixed-width records on four controllers. After 720,000 durable updates the server recovered all 282,981 surviving values and 17,019 expected absences. Scheduled GET p99 exceeded the goal. The boundary tests below use the maximum value size for every key.

[Two runs](results/docker-live-set.jsonl) used four 1 GiB RAM-backed NVMe/TCP controllers in one Linux ARM64 VM. Each owner had 262,144 pages and space for 65,534 keys. We kept the 75% cleaning trigger. Each SET carried an eight-byte little-endian ID and 8 KiB of generated data. The [bounded client](live-capacity.md) read back every byte after killing and restarting the server on the same surviving storage.

| First ID | Live records | Owner counts in order | Spare positions | Refused ID | Reopen seconds |
|---:|---:|---|---:|---:|---:|
| 0 | 261,224 | 65,064 / 65,364 / 65,262 / 65,534 | 912 | 261,224 | 3.85 |
| 99,999,738,820 | 261,180 | 65,007 / 65,534 / 65,116 / 65,523 | 956 | 99,999,738,819 | 3.56 |

Each adjacent key mapped to an owner already at its limit. Both were refused and remained absent after restart. Each device reported exactly one initialization page plus four written pages per key assigned to it. Neither run entered cleaning. The [test](../tests/route_capacity.py) checks the saved populations with both the production routing scan and an independent hash. Reopen includes launch, replay, connection and authentication. The two populations were loaded separately. The largest working set had 2,139,947,008 value bytes.

At [100 billion IDs with 8 KiB values](route-capacity.md#initial-load-sizing), 64 owners on 64 controllers would each need at least 6,250,437,160 pages, or 25.60 decimal TB. This is the initial circular-log sizing model. A [unit test](../tests/replacement.cpp) checks the last mapping and the maximum descriptor width. We have not connected 64 devices or loaded all 100 billion records. Physical PCIe, sustained admission and power-loss tests remain open.

The [capacity tool](route-capacity.md#physical-capacity-of-controller-sets) can also report exact namespace sizes with and without the rotated tail for each controller count.

## Set file

Use a private, trusted regular file. The first line holds the lowercase transport (`tcp` or `pcie`), a fresh nonzero 32-digit lowercase hexadecimal set ID, the total owner count and the number of controllers. Separate these fields with one space. Generate a new set ID for every fresh installation and retain the file across restarts. Each subsequent line holds the exact serial number, one tab and an explicit SPDK transport string. End every line with LF. Here is an example for disposable test targets.

```sh
id=$(python3 -c 'import secrets; print(secrets.token_hex(16))')
printf 'tcp %s 4 2\n' "$id" > test.set
printf 'TOWER0001\t%s\n' 'trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:nqn.2025-01.io.towerdb:stall' >> test.set
printf 'TOWER0002\t%s\n' 'trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:nqn.2025-01.io.towerdb:stall.2' >> test.set
```

All controllers must use the same transport. Serial numbers must be unique printable ASCII, one to 20 bytes, without commas or leading or trailing spaces. The [parser](../src/nvme_layout.hpp) limits each member line to 1,024 bytes. Use namespace 1 of equal size on each device. The owner count must match the server and divide evenly among controllers. Each device must divide into whole equal slices of 4 KiB pages. In the example, owners 0 and 1 occupy the first controller. Owners 2 and 3 occupy the second. Every device must have independent backing storage.

For PCIe use `pcie` and an explicit `trtype:PCIe traddr:DOMAIN:BUS:DEVICE.FUNCTION` address per controller. The [SPDK backend](../src/nvme.cpp) builds an allowlist from the named devices and initializes one shared environment. The main thread services TCP admin queues during startup, replay, idle time and shutdown. Address changes are permitted when the physical identities and placement match. These checks detect accidental misconfiguration. They cannot authenticate a target, detect every alias, or distinguish a stale clone that reports the original identifiers.

## Initialization and startup

**Use only dedicated blank test namespaces with exclusive access.** Stop all other writers. Check the mapped serials and geometry independently. Initialization reads the entire set to reject any nonzero page before writing the first descriptor. At large capacities this scan alone can take substantial time. Storage that returns indeterminate bytes after deallocation may fail the blank check.

```sh
build/towerd --reactor --shards 4 --nvme-set test.set --keys 2048 --ring \
  --durability durable --read-depth 8 --overlap-reads --async-writes --initialize
```

For normal startup **omit** `--initialize`. Keep the set ID, member order, shard count and format unchanged. The native server checks every slice before starting parallel replay. Each reactor also checks the owner of every replayed key. New INFO fields include `nvme_set_members`, `nvme_set_pages` and the accepting owner's zero-based `nvme_member`. The namespace page count refers to one controller. The set page count is the total. The single-shard Seastar experiment cannot serve a set.

## Durable identity

Existing files and single-controller formats retain their original descriptor bytes. Multi-controller banks use `TOWERMB1` and circular logs use `TOWERRM1`. Bytes 40–63 hold the aggregate page count, total owners and global owner ID as three little-endian 64-bit numbers. Bytes 64–71 retain the ring gap or zeroes. A little-endian 16-bit length at offset 72 precedes the set identity at offset 74.

The identity contains one byte of member count, 32 ASCII bytes of set ID and 60 bytes per controller in order. Each member stores the serial padded with zeroes to 20 bytes, UUID (16), NGUID (16) and EUI-64 (8). Unavailable fields are zero. Duplicate nonzero values of the same identifier type fail before formatting. The existing page CRC32C covers the identity. Both valid commit slots must agree with the requested layout, including the older alternate. A torn page can still fall back to a valid alternate. Legacy single-device startup cannot interpret a set descriptor as an ordinary shard.

## Backup and replacement

Use [offline verification](operations.md#inspecting-a-stopped-nvme-database) to check the original ordered set and its committed records before exporting or after restoring. Keep every writer fenced for the whole scan.

Use the [offline procedure](operations.md#offline-spdk-export) with a stopped server and exclusive access to **all** members. The export removes physical placement from each file and preserves the committed data, generation, owner order and format. The existing backup manifest and file restore commands work unchanged. A new replacement may use a different number of controllers if the owner count and per-owner size remain identical.

```sh
python3 -B tools/snapshot.py backup-set test.set "$backup" --towerctl build/towerctl --keys 2048 --shards 4
python3 -B tools/snapshot.py restore-set "$backup" replacement.set --towerctl build/towerctl \
  --keys 2048 --shards 4 --expect-serial TOWER0003,TOWER0004,TOWER0005,TOWER0006
```

Supply a fresh set file and the independently checked replacement serials in order. The example uses four blank drives, each half the size of one original. The tool verifies the manifest, checks every source record's routing, compares the serial list and verifies every destination byte is zero. Start the new server with the replacement set file and **without** initialization. A failed operation may leave a partial installation. Preserve the backup and investigate before selecting fresh blank media. Never retry by forcing startup.

### Restore ordering

[Installation](../tools/replacement.hpp) flushes a non-commit marker in the first slice on **each** controller before copying data. This prevents a legacy initializer from mistaking the start of a partially restored drive for an empty device. The installer copies, flushes and checks the committed extents before publishing replacement descriptors in reverse owner order. It publishes global owner zero last. The [interruption test](../tests/replacement.cpp) simulated 354 cuts across two and four owners and both formats, including 512-byte partial writes. Whenever owner zero reopened, every other owner was valid. These are software fault injections.

### Disconnect during a write

The [disconnect test](../tests/set_disconnect.py) uses two controllers, four owners, 256-byte keys and 8 KiB values. One controller delays data and descriptor writes by 300 ms. The client records one successful SET on each owner, submits a new value for a key on the delayed controller and waits for the server to report an in-flight publication. The fixture removes that controller's NVMe/TCP subsystem while keeping its RAM storage alive.

In [both completed drills](results/docker-set-disconnect.jsonl) the server fenced the group and exited with status 2. The client received no complete acknowledgment for the outstanding update. A reattachment with the right serial and a changed namespace UUID failed without writing. After restoring the original UUID, the test waited 13 seconds with no traffic and read all four previously acknowledged values. The unacknowledged update was absent. Four more durable writes survived another process loss. A missing reply in general leaves an unknown outcome.

An intermediate run stopped at the log check after the server exited with status 2. The management thread could exit without printing the reason. It now reports the exception before fencing. This intermediate run did not reach value verification. These drills test transport loss with intact media. They do not measure host power failure or lost controller caches.

## Measurement results

The [integration test](../tests/nvme_set.py) ran the 85/15 client with 2,400 mixed-size keys, 20 connections, 100 ms expiry on selected writes, durable ACKs and 16,000 commands/s for six seconds on authenticated loopback. Four native owners used two 32 MiB NVMe/TCP controllers. Both formats performed cleaning. The test stopped the server with SIGKILL, exported the stopped set, verified the reopened values, removed the second source controller, then installed the backup on four 16 MiB controllers. Re-export produced the same manifest, including every file hash. A new durable write also survived another process loss.

| Run | Format | GET p99 µs | GET p99.9 ms | SET p99 µs | Late GETs | Reopened | Restored |
|---|---|---:|---:|---:|---:|---:|---:|
| 0 | banks | 151.8 | 1.677 | 233.0 | 224 | — | — |
| 1 | banks | 104,857.6 | 126.747 | 105,250.8 | 6,538 | 2,400 | 2,400 |
| 1 | ring | 160.0 | 0.713 | 220.9 | 259 | 2,400 | 2,400 |
| 2 | banks | 150.3 | 1.466 | 229.6 | 334 | 2,400 | 2,400 |
| 2 | ring | 263.7 | 4.915 | 382.0 | 863 | 2,400 | 2,400 |

[All five client logs](results/docker-nvme-set.jsonl) include late and refused operations. All 480,000 commands completed successfully. The pilot (run 0) used serials and a set ID and stopped on a test assertion after reopening. It compared device write counters across an online restart and an offline export together. The recovery columns omit that pilot. Run 1 separated the steps. Online maintenance wrote 18 pages with banks and 21 with the ring. Offline export left the write counters unchanged. Run 2 added persistent namespace identifiers and the duplicate UUID control. Four completed drills each verified 2,400 records on the original storage and the same 2,400 on its replacement.

The largest scheduled GET p99 was 104.86 ms. Neither format stayed below the 250 µs target on every run. These short trials shared the VM and overlapped other local tests. They establish recovery behavior under load. They do not establish comparative performance on dedicated hardware.

The test checks device write counters around negative cases including duplicated serials, duplicated transport strings, swapped routes, duplicate UUIDs, unequal sizes, reordered members, a different set ID, a mix of blank and initialized media, single-controller startup, a disconnected source and repeated installation. The replacement serial check runs before the first destination write. The original targets and replacements share one RAM-backed process. Physical failure independence remains untested.

## Reproduce

Use the [allocator test image](allocator.md#reproduce) and a disposable Linux VM with at least twelve CPUs and enough free memory for the 5 GiB target process plus clients and server. Neither suite needs host devices or published ports. Use a fresh output directory for each run.

```sh
set -eu
for suite in nvme-set nvme-set-faults live-set
do
  out=$(mktemp -d)
  docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
    towerdb-allocator bash /src/ci/stall.sh "$suite"
  cat "$out"/*/result
done
python3 -B ci/nvme_set_report.py
```

The current fixture runs both layouts with namespace ID checks. The [report](../ci/nvme_set_report.py) verifies the archived schedules and device totals, including the earlier trials. The raw live capacity measurements are separate from the latency register.
