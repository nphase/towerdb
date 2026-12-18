// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <cstdint>
#include <cstdlib>
#include <stdexcept>
#include <string_view>

namespace tower::scratch {
// Test binary only. Keep the start of the namespace out of bounds, and
// give each arm a different 512 MiB region. No erase or reuse between arms.
constexpr uint64_t pages = 131072;
struct Region {
    uint64_t slot, total;
    uint64_t base() const { return slot * pages; }
};
inline Region region{};
inline Region select(std::string_view expected, std::string_view actual,
                     std::string_view index, uint64_t total) {
    if (expected.empty() || expected != actual || index.size() != 1 ||
        index.front() < '1' || index.front() > '8')
        throw std::invalid_argument("invalid scratch serial or trial number");
    auto slot = uint64_t(index.front() - '0');
    if (total / pages <= slot)
        throw std::invalid_argument("scratch trial outside namespace");
    return {slot, total};
}
inline std::string_view setting(const char* name) {
    auto* value = std::getenv(name);
    return value ? value : "";
}
} // namespace tower::scratch
