# Which acknowledged records survived the failed SSD restart?

**Fifteen acknowledged, non-expiring values were absent from the entire captured database region.** Another 35 final records had complete copies only outside the ranges selected by the latest descriptors. The server refused to reopen the database. There was no successful recovery of this image.

This is the [original failed direct UIO reattachment](remote-ssd.md#failed-recovery-on-direct-reattachment) on a virtual PCIe controller. The archive was captured **after** the attempted restart. There is no earlier image to establish when the damage occurred. The later [57 guarded trials](remote-ssd.md#recovery-coverage) all passed after fencing and an operator reset. None of these trials removed power from a physical drive.

The [live interruption comparison](publication-cuts.md) reissued the same logical writes on fresh memory-backed targets, stopped the server during publication and matched each connection’s actual replies against the reopened keys. In a [separate cleanup test](relocation-cuts.md), we interrupted the move of one retired-only key version and checked both locations against the committed log. The earlier capture predates these tests and remains damaged.

## Checking all final versions

The original client completed 960,000 scheduled operations, including 144,000 durable SETs, with no refusals. Each key stayed on one serial connection. Every successful update encoded its slot plus one in the value. Version zero identifies the preloaded value. The [ledger replay](../ci/cycle_ledger.py) agrees with all 58,000 entries in the archived client's final version line and its [saved digest](results/gce-pcie-failure.json).

Exclude 3,286 keys whose last version had a 100 ms expiry. This avoids inferring loss from an expired record. Of the 54,714 remaining keys, the scan found 54,664 complete final records in the selected logs, 35 only outside and 15 nowhere. Three of the 35 outside were preload versions. All 15 absent values were timed SETs.

| Owner | Expected | Inside log | Outside only | Absent | Pages before head | Misplaced descriptors |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 13,589 | 13,589 | 0 | 0 | — | 0 |
| 1 | 13,860 | 13,845 | 12 | 3 | 71–106 | 7 |
| 2 | 13,621 | 13,605 | 9 | 7 | 43–72 | 13 |
| 3 | 13,644 | 13,625 | 14 | 5 | 56–90 | 11 |

A descriptor defines the head and occupied length of one owner's circular log. **Inside log** requires the full record to fit within that range on the correct owner. **Pages before head** measures the distance from the page containing the start of a surviving outside copy to that owner's head. Those copies are on retired pages. Normal restart cannot use them. A complete record inside a log establishes byte presence only. Corrupt pages can prevent the engine from reaching it or verifying later operations.

The three affected owners contained all 31 misplaced copies of their latest commit descriptors within the selected ranges. Owner 0 had none and all its expected final records were present. There is no mapping from each missing key to a damaged page in the archive. Scanning retired pages to rebuild a database could revive overwritten or deleted values.

## Timing relative to the 47 ms tail

**These 15 SETs came too late to initiate the seven latency bursts.** They were 15 of the 19 writes scheduled between 59.9723125 and 59.9798125 seconds, a span of 7.5 ms. The times below are scheduled arrivals on the client clock. The time of damage is unknown. Key IDs and request slots start at zero.

| SET slot | Due time s | Key ID | Owner | Value bytes |
|---:|---:|---:|---:|---:|
| 959,557 | 59.9723125 | 21,417 | 3 | 8,192 |
| 959,569 | 59.9730625 | 50,469 | 3 | 8,192 |
| 959,576 | 59.9735000 | 47,976 | 2 | 8,192 |
| 959,581 | 59.9738125 | 39,021 | 2 | 8,192 |
| 959,588 | 59.9742500 | 45,288 | 3 | 8,192 |
| 959,600 | 59.9750000 | 31,900 | 2 | 1,024 |
| 959,607 | 59.9754375 | 36,027 | 1 | 8,192 |
| 959,614 | 59.9758750 | 40,914 | 3 | 8,192 |
| 959,626 | 59.9766250 | 41,946 | 1 | 8,192 |
| 959,633 | 59.9770625 | 37,313 | 2 | 4,096 |
| 959,639 | 59.9774375 | 18,279 | 1 | 8,192 |
| 959,645 | 59.9778125 | 16,385 | 2 | 4,096 |
| 959,652 | 59.9782500 | 42,712 | 2 | 1,024 |
| 959,658 | 59.9786250 | 26,438 | 2 | 4,096 |
| 959,677 | 59.9798125 | 13,037 | 3 | 4,096 |

For each [one-second window](remote-ssd.md#what-caused-the-47-ms-tail) with a GET reaching the 47,185,920 ns bin floor, take the last possible due time and add the largest GET duration in that window. The latest such bound across the entire minute is 59.049187758 s. Second 59 ends at 59 s. Its last possible due time is 62,500 ns earlier and its longest GET took 49,250,258 ns.

The earliest of the 15 absent writes was due at least **923.124742 ms later**. No clock alignment between hosts is required. The same underlying fault could still affect different operations at different times. This comparison rules out those writes as direct predecessors of the long GETs.

## How to verify

The [read-only scanner](../ci/pcie_image.py) checks the SHA-256 digest of the 512 MiB region, both descriptor generations per owner, the latest descriptor bytes and every misplaced copy. It searches every byte offset for the [record header](../src/engine.cpp), independent of page alignment, packing and the damaged log walk. A match requires the expected key, full value, zero expiry and correct CRC32C. For each absent record a second search ignores record framing and looks for the 16-byte little-endian key ID and version prefix anywhere in the region. All 15 prefixes were absent.

The [compact results](results/gce-pcie-image.json) retain the source digests, log geometry, total matches by key and each exception as a key ID, final version and list of absolute record offsets. An empty list means no complete copy and no matching value prefix. Run the following to verify the retained results against the replayed client ledger, log boundaries, timing and documentation.

```sh
python3 -B ci/pcie_image.py --results docs/results/gce-pcie-image.json
python3 -B tests/pcie_image_results.py
```

Only the original raw bytes can independently establish absence. With the private archive containing both `client` and `first.raw`, repeat the byte scan and compare with the retained file. This command opens a captured file read-only. Never reattach a controller to obtain this comparison.

```sh
python3 -B ci/pcie_image.py --capture "$ARCHIVE/first.raw" | cmp - docs/results/gce-pcie-image.json
```
