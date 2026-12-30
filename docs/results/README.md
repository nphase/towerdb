# Benchmark Result Archives (`docs/results/`)

This directory holds raw trial artifacts (`.jsonl`, `.json`, `.txt`, `.gz`, ~281 MiB across ~2,670 files) verified by the archive-replay test suite in `CMakeLists.txt`.

## Running Live Tests Without Archive Replay

To run only the C++ unit, crash, endurance, and live runtime tests without the static archive-replay scripts:

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DTOWER_ARCHIVE_TESTS=OFF
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

Default CMake configuration keeps `TOWER_ARCHIVE_TESTS=ON` so full CI verification remains unchanged.

## Decoupling From the Main Git Working Tree

To shrink clones of the core source repository without losing historical evidence, migrate `docs/results/` using one of two approaches:

1. **Companion archive repository (recommended):** Move `docs/results/` into a separate `towerdb-results` repository (or Git submodule) and keep `-DTOWER_ARCHIVE_TESTS=OFF` as the default for source-only checkouts.
2. **Git LFS:** Track compressed captures (`docs/results/**/*.gz`, `docs/results/**/*.jsonl`) via `.gitattributes` and `git lfs migrate import --include="docs/results/**"`.
