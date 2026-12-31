# TowerDB Fuzz Harnesses

This directory contains `libFuzzer` targets and a deterministic CTest smoke runner covering TowerDB's RESP parser/executor, binary replication/cluster wire codecs, and crash-safe A/B watermark persistence:

| Target | Entry Point | Scope |
| --- | --- | --- |
| `fuzz_resp.cpp` | `fuzz_resp_one` / `LLVMFuzzerTestOneInput` | `tower::parse` + `tower::execute` on an in-memory `Engine` (`GET`, `SET`, `INCRLIMIT`, `CAS`, `GETMETA`, `TOUCHTTL`, `MGET`, `MSET`, `DEL`, `EXPIRE`, etc.) |
| `fuzz_wire.cpp` | `fuzz_wire_one` / `LLVMFuzzerTestOneInput` | `ReplBatch::decode` (`TWRPB01`), `Ack::decode` (`TWRACK1`), `LivePartitionChunk::decode` (`TWRLIVE1`), `Group0State::restore` (`TWRG0_1`), `SlotTransfer::decode` (`TWRXFER1`/`TWRXFER2`) |
| `fuzz_watermark.cpp` | `fuzz_watermark_one` / `LLVMFuzzerTestOneInput` | `WatermarkFile::open` / `load` / `save` on arbitrary 0..256-byte payloads |
| `fuzz_smoke.cpp` | `fuzz_smoke` CTest binary | Runs 3,000+ deterministic seeded, boundary, bit-flipped, and re-sealed inputs through all 3 targets in < 2s |

## Running the Deterministic Smoke Suite (CTest)

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target fuzz_smoke -j
ctest --test-dir build -R "^fuzz_smoke$" --output-on-failure
```

With ASan + UBSan:

```bash
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer"
cmake --build build-asan --target fuzz_smoke -j
ctest --test-dir build-asan -R "^fuzz_smoke$" --output-on-failure
```

## Running Full `libFuzzer` Targets

Requires a `clang++` toolchain with `libFuzzer` runtime support (e.g., Linux LLVM/Clang or Homebrew LLVM on macOS):

```bash
# 1. RESP parser + executor
clang++ -std=c++23 -O1 -g -fsanitize=fuzzer,address,undefined -Isrc \
  tests/fuzz/fuzz_resp.cpp src/store.cpp src/sim_device.cpp src/io.cpp src/engine.cpp src/resp.cpp \
  -o /tmp/fuzz_resp
/tmp/fuzz_resp -max_total_time=60

# 2. Replication & cluster wire codecs
clang++ -std=c++23 -O1 -g -fsanitize=fuzzer,address,undefined -Isrc \
  tests/fuzz/fuzz_wire.cpp src/store.cpp src/sim_device.cpp src/io.cpp src/engine.cpp src/resp.cpp \
  -o /tmp/fuzz_wire
/tmp/fuzz_wire -max_total_time=60

# 3. Double-buffered A/B watermark persistence
clang++ -std=c++23 -O1 -g -fsanitize=fuzzer,address,undefined -Isrc \
  tests/fuzz/fuzz_watermark.cpp \
  -o /tmp/fuzz_watermark
/tmp/fuzz_watermark -max_len=256 -max_total_time=60
```
