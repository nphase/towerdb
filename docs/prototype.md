# The first experiment

Can a fixed-size index distinguish colliding binary keys and reconstruct the latest state from a partially persisted append log while using about 15 bytes of slots per live key?

## API

[Store](../src/store.hpp) has a single owner and a fixed maximum number of live keys. This example runs entirely in memory.

```cpp
#include "store.hpp"
#include <cassert>

int main() {
    tower::Store db(1000);
    db.put("profile", "v1", tower::Ack::durable);
    db.put("profile", "v2");
    assert(db.get("profile") == "v2");
    db.crash();
    assert(db.get("profile") == "v1");
    db.erase("profile");
    db.flush();
    db.crash();
    assert(!db.get("profile"));
}
```

A missing key returns an empty optional. An empty value is a present string. A missing delete returns false without appending or flushing. Oversized keys or values and insertion past capacity throw std::length_error before modifying the log. Overwriting at capacity works. A zero capacity or null hash is invalid.

## Index and record format

[Implementation](../src/store.cpp) allocates N + ceil(N/4) slots once. Each 12-byte slot contains a 32-bit tag and two 32-bit halves of a byte address. Zero means never used, one means deleted and higher addresses encode log offset + 2. Start at hash modulo capacity, probe linearly with wraparound and stop at an unused slot or after a full pass. Remember the first reusable slot while checking for an existing key. A matching high 32-bit tag requires a full key comparison. Even identical hashes must coexist.

The default non-cryptographic hash uses FNV-1a followed by a mixing step. It is unsuitable for untrusted traffic. Delete-heavy workloads can leave long chains of deleted slots. This model has no online rebuild, compaction, eviction or concurrency.

| Byte offset | Encoding |
|---|---|
| 0 | uint16 little-endian key length |
| 2 | uint16 little-endian value length, 65535 for delete |
| 4 | Raw key followed by value, no value for delete |
| 4 + payload bytes | Low 32 bits of hash_key over lengths and payload, little-endian |

The 8-byte overhead is specific to this experiment. The future device format needs sequence, expiry, framing and version information. The simulator uses log order as sequence. The checksum detects accidental damage during replay and provides no authentication.

## Crash contract

Buffered writes are immediately visible. A durable mutation advances the stable byte boundary through all earlier appends. Explicit flush does the same. Crash with argument K retains the stable prefix plus up to K additional bytes. Replay starts from an empty index, applies complete checksummed records in order, discards an incomplete suffix and makes the recovered prefix stable. Invalid lengths or a checksum failure raise an error. Discard the instance after a recovery error.

The model assumes ordered prefix persistence. It cannot establish behavior under arbitrary sector reordering, loss of a device, volatile controller caches, or power failure during real DMA. The separate [device simulator](experiments.md#device-fault-model) exercises independent submit, complete and persist events.

[Tests](../tests/store.cpp) force identical hashes and wraparound, reuse deleted slots, exercise empty and maximum fields, reject overflow, check durable deletion, cut a pending overwrite at every byte and append after replay. A seeded 20,000-operation run checks 20 recovered states against a reference map.

## First measurement

Local ARM64 macOS, AppleClang 21, CMake Release. [Driver](../tools/bench.cpp) preloads decimal string keys, flushes, then samples uniform keys with replacement using mt19937_64 seed 42. Writes replace an existing value with the same bytes. Reads copy and verify each value. The clock includes key generation, random selection and verification, excluding preload.

```text
./build/tower_bench 1000000 1000000 128
simulation keys=1000000 reads=849771 writes=150229 slot_bytes=15000000 bytes/key=15 log_bytes=163204792 ops/s=2.16333e+06
```

One local run measured 15 bytes per live key for slot allocation alone. The log byte count is logical length, excluding allocator slack. Neither number measures resident process memory. Throughput varies with host load and includes no network, disk, contention, expiration or cleaning. No latency percentile or production throughput can be inferred. Both original CTest cases passed in Release and under AddressSanitizer plus UndefinedBehaviorSanitizer.
