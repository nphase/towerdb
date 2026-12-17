// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <cstdint>

namespace tower::meter {
struct Counts {
    uint64_t calls = 0, bytes = 0, frees = 0, cross = 0, cross_bytes = 0;
    uint64_t wide = 0, wide_cross = 0;
};
Counts sample();
bool mimalloc();
} // namespace tower::meter
