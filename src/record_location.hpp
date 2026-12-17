// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "page_cache.hpp"
#include <stdexcept>

namespace tower {
// A bank occupies at most 2^51 bytes. The two reserved index sentinels
// fit alongside the offset in 52 bits. These hints never go on disk.
constexpr uint64_t max_bank_bytes = ((1ULL << 39) - 1) * page;
constexpr uint64_t address_mask = (1ULL << 52) - 1;
constexpr uint64_t has_ttl = 1ULL << 54;
constexpr size_t position(uint64_t entry) {
    return (entry & address_mask) - 2;
}
constexpr size_t extent(uint64_t entry) {
    return 1 + ((entry >> 52) & 3);
}
constexpr uint64_t location(size_t pos, size_t bytes, uint64_t expires) {
    static_assert(max_bank_bytes + 1 <= address_mask);
    if (!bytes || bytes > 3 * page || pos >= max_bank_bytes || bytes > max_bank_bytes - pos)
        throw std::runtime_error("invalid record location");
    const uint64_t extra = (pos % page + bytes - 1) / page;
    if (extra > 2)
        throw std::runtime_error("invalid record extent");
    return (pos + 2) | (extra << 52) | (expires ? has_ttl : 0);
}
} // namespace tower
