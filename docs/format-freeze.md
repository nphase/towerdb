# TowerDB v1.0 Binary Format & Wire Protocol Freeze

This document freezes the on-disk binary formats and peer-to-peer replication wire protocols for TowerDB **v1.0.x**. Every format listed below is locked by byte-exact golden vectors and round-trip/corruption assertions in [`tests/format_compat.cpp`](../tests/format_compat.cpp) (CTest target `format_compat`).

## Compatibility Policy (v1.0.x Rolling Upgrades)

1. **No silent wire or on-disk drift:** Existing magic headers (`TWRWM01`, `TWRG0_1`, `EXT2`, `TWRPB01`, `TWRACK1`, `TWRLIVE1`) MUST NOT change field order, integer width, endianness (little-endian), or checksum algorithms in any v1.0.x release.
2. **Additive evolution only:** Any future incompatible layout MUST allocate a new magic version (e.g., `TWRPB02`, `EXT3`) and maintain dual-decode support for at least one minor release cycle so zero-downtime rolling upgrades remain safe.
3. **CI Enforcement:** `ctest -R "^format_compat$"` verifies byte-for-byte decoding and re-encoding of all frozen v1.0 golden vectors on every commit.

---

## 1. `WatermarkFile` (`TWRWM01`)

- **Source:** `src/repl_watermark.hpp`
- **File Size:** Fixed `128` bytes consisting of two `64`-byte slots: **Slot A** (`[0..63]`) and **Slot B** (`[64..127]`).
- **Durability Model:** Double-buffered A/B persistence. Each `save()` writes to the alternate slot via `pwrite` + `fsync` with a strictly increasing `seq >= 1`. On open, both slots are validated and the valid slot with the highest `seq` wins.

### Per-Slot Layout (64 bytes, Little-Endian)

| Offset | Size | Field | Description |
|-------:|-----:|-------|-------------|
| `0` | `8` | `magic` | `{'T','W','R','W','M','0','1','\0'}` |
| `8` | `8` | `epoch` | `uint64_t` LE replication epoch |
| `16` | `8` | `lsn` | `uint64_t` LE committed/applied LSN |
| `24` | `4` | `partition_id` | `uint32_t` LE partition ID |
| `28` | `4` | `flags` | `uint32_t` LE reserved flags (`0` in v1.0) |
| `32` | `8` | `seq` | `uint64_t` LE monotonic slot sequence (`>= 1`) |
| `40` | `4` | `crc32c` | `uint32_t` LE CRC32C over bytes `[0..39]` |
| `44` | `20` | `reserved` | Zero-filled padding (`0x00`) |

---

## 2. `Group0State` Snapshot (`TWRG0_1` + optional `EXT2`)

- **Source:** `src/group0.hpp`
- **Endianness:** Little-Endian throughout.
- **Trailer:** Trailing `8`-byte `uint64_t` LE FNV-1a (`hash_key`) computed over all preceding bytes.

### Base Layout (`TWRG0_1`)

1. **Header:**
   - `magic` (`7` bytes): `"TWRG0_1"`
   - `slot_scheme` (`uint8_t`): `0` = `fnv1a_1024`, `1` = `crc16_16384`
   - `topology_epoch` (`uint64_t`)
   - `partition_count` (`uint32_t`)
   - `replication_factor` (`uint32_t`)
   - `default_lease_ms` (`uint64_t`)
   - `heartbeat_timeout_ms` (`uint64_t`)
2. **Nodes (`std::map<int, NodeInfo>`, sorted by `node_id` ascending):**
   - `node_count` (`uint32_t`)
   - Per node: `node_id` (`u32`), `host_len` (`u32`), `host` (`host_len` bytes), `client_port` (`u32`), `repl_port` (`u32`), `owner_cores` (`u32`), `alive` (`u8`, `0|1`), `last_heartbeat_ms` (`u64`)
3. **Namespaces (`std::map<std::string, NamespacePolicyMeta>`, sorted by `name` ascending):**
   - `ns_count` (`uint32_t`)
   - Per namespace: `name_len` (`u32`), `name` (`name_len` bytes), `durability` (`u8`: `0`=durable, `1`=periodic, `2`=async), `flush_interval_ms` (`u64`), `default_ttl_ms` (`u64`)
4. **Partitions (`partition_id = 0 .. partition_count - 1`):**
   - `part_count` (`uint32_t`, equals `partition_count`)
   - Per partition: `partition_id` (`u32`), `epoch` (`u64`), `primary_node` (`u32`), `owner_core` (`u32`), `lease_until_ms` (`u64`), `replica_count` (`u32`), `replicas[replica_count]` (`u32`), `isr_count` (`u32`), `isr[isr_count]` (`u32`)

### Optional `EXT2` Extension Section

Emitted immediately before the 8-byte trailer when explicit slot ranges (`has_explicit_slots`) or active slot migrations (`!migrating_slots.empty()`) are present:

- `ext_magic` (`4` bytes): `"EXT2"`
- `ext_part_count` (`uint32_t`, equals `part_count`)
- Per partition: `has_explicit_slots` (`u8`, `0|1`), `slot_lo` (`u32`), `slot_hi` (`u32`)
- `migrating_count` (`uint32_t`)
- Per migrating slot (sorted by `slot` ascending): `slot` (`u32`), `dst_pid` (`u32`)

---

## 3. `ReplBatch` Wire Frame (`TWRPB01`)

- **Source:** `src/primary_backup.hpp`
- **Header (`32` bytes):**
  - `[0..6]` (`7` bytes): magic `"TWRPB01"`
  - `[7]` (`u8`): `tier` (`0`=durable, `1`=periodic, `2`=async)
  - `[8..11]` (`u32`): `partition_id`
  - `[12..19]` (`u64`): `epoch`
  - `[20..27]` (`u64`): `lsn`
  - `[28..31]` (`u32`): `mutation_count` (`<= 65536`)
- **Mutations (`mutation_count` entries):**
  - `op` (`u8`: `0`=set, `1`=del)
  - `flags` (`u8`: `0` for set, `1` for del)
  - `key_len` (`u16`, `<= 256`)
  - `val_len` (`u32`, `<= 8192`; `0` for del)
  - `expires` (`u64`, ms timestamp; `0` for del)
  - `key` (`key_len` bytes)
  - `value` (`val_len` bytes; omitted for del)
- **Trailer (`12` bytes):**
  - `crc32c(body)` (`u32` LE)
  - `hash_key(body || crc32c)` (`u64` LE)

---

## 4. `Ack` Wire Frame (`TWRACK1`)

- **Source:** `src/primary_backup.hpp`
- **Fixed Size:** `44` bytes (`32`-byte header + `12`-byte trailer).

| Offset | Size | Field | Description |
|-------:|-----:|-------|-------------|
| `0` | `7` | `magic` | `"TWRACK1"` |
| `7` | `1` | `durable` | `uint8_t` (`0` = memory ACK, `1` = durable ACK) |
| `8` | `4` | `node_id` | `uint32_t` LE positive replica node ID |
| `12` | `4` | `partition_id` | `uint32_t` LE partition ID |
| `16` | `8` | `epoch` | `uint64_t` LE replication epoch |
| `24` | `8` | `lsn` | `uint64_t` LE acknowledged LSN |
| `32` | `4` | `crc32c` | `uint32_t` LE CRC32C over `[0..31]` |
| `36` | `8` | `hash_key` | `uint64_t` LE FNV-1a over `[0..35]` |

---

## 5. `LivePartitionChunk` Wire Frame (`TWRLIVE1`)

- **Source:** `src/primary_backup.hpp`
- **Header (`37` bytes including `record_count`):**
  - `[0..7]` (`8` bytes): magic `"TWRLIVE1"`
  - `[8..11]` (`u32`): `partition_id`
  - `[12..19]` (`u64`): `epoch`
  - `[20..27]` (`u64`): `base_lsn`
  - `[28..31]` (`u32`): `chunk_index`
  - `[32]` (`u8`): `final_chunk` (`0|1`)
  - `[33..36]` (`u32`): `record_count` (`<= 262144`)
- **Records (`record_count` entries, live non-tombstone records only):**
  - `expires` (`u64` LE)
  - `key_len` (`u16` LE, `<= 256`)
  - `val_len` (`u32` LE, `<= 8192`)
  - `key` (`key_len` bytes)
  - `value` (`val_len` bytes)
- **Trailer (`12` bytes):**
  - `crc32c(body)` (`u32` LE)
  - `hash_key(body || crc32c)` (`u64` LE)

---

## Frozen Golden Vectors Verification

Run the golden vector compatibility suite:

```bash
cmake --build build --target format_compat_tests
ctest --test-dir build -R "^format_compat$" --output-on-failure
```
