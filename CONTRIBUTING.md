# Contributing to TowerDB

Review the [TowerDB license](LICENSE) before contributing. Keep the `SPDX-License-Identifier: BUSL-1.1` header on TowerDB source files. Preserve third-party license notices. Include the full [license](LICENSE) and [change license](LICENSES/Apache-2.0.txt) when distributing copies.

Build and test using the [quick start](docs/getting-started.md). For memory safety checks with Clang or GCC, use a separate build directory.

```sh
cmake -S . -B build-san -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer"
cmake --build build-san --parallel
ctest --test-dir build-san --output-on-failure
```

Include a reproducing test for correctness fixes. Preserve binary-safe key comparisons, probe-chain continuity and recovery of acknowledged durable operations. Record the seed and crash boundary for simulation failures. Update the format description with any encoding change. For performance claims, include the commit, toolchain, hardware, workload, durability and raw results. Keep simulated and device results separate.
