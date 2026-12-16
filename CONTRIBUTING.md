# Contributing to TowerDB

Build and test using the [quick start](README.md#run-locally). For memory safety checks with Clang or GCC, use a separate build directory.

```sh
cmake -S . -B build-san -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer"
cmake --build build-san --parallel
ctest --test-dir build-san --output-on-failure
```

Include a reproducing test for correctness fixes. Preserve binary-safe key comparisons, probe-chain continuity and recovery of acknowledged durable operations. Record the seed and crash boundary for simulation failures. Update the format description with any encoding change. For performance claims, include the commit, toolchain, hardware, workload, durability and raw results. Keep simulated and device results separate.
