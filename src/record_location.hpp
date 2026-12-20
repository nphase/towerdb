// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "page_cache.hpp"
#include <algorithm>
#include <array>
#include <stdexcept>

namespace tower {
// The two reserved index sentinels still fit alongside the offset in
// 51 bits. The high nine bits of the slot remain available to the index.
// These hints are rebuilt on replay and never go on disk.
constexpr uint64_t max_bank_bytes = ((1ULL << 39) - 1) * page;
constexpr uint64_t address_mask = (1ULL << 51) - 1;
constexpr uint64_t has_ttl = 1ULL << 54;
constexpr size_t position(uint64_t entry) {
    return (entry & address_mask) - 2;
}
// Upper bounds relative to the beginning of the first page. Include
// every page boundary so page counts stay exact. The shorter classes
// cover common values plus header, key and checksum.
constexpr std::array<size_t, 8> read_ends{512, 1536, page, page+512, page+2048,
                                          2*page, 2*page+512, 3*page};
constexpr size_t read_end(uint64_t entry) {
    return read_ends[(entry >> 51) & 7];
}
constexpr size_t extent(uint64_t entry) {
    return 1 + (read_end(entry) - 1) / page;
}
constexpr uint64_t location(size_t pos, size_t bytes, uint64_t expires) {
    static_assert(max_bank_bytes + 1 <= address_mask);
    if (!bytes || bytes > 3 * page || pos >= max_bank_bytes || bytes > max_bank_bytes - pos)
        throw std::runtime_error("invalid record location");
    const auto end = pos % page + bytes;
    if (end > 3 * page)
        throw std::runtime_error("invalid record extent");
    const auto bin = std::lower_bound(read_ends.begin(), read_ends.end(), end) - read_ends.begin();
    return (pos + 2) | (uint64_t(bin) << 51) | (expires ? has_ttl : 0);
}

struct ReadRange {
    size_t skip, bytes;
    bool operator==(const ReadRange&) const = default;
};
constexpr ReadRange read_range(uint64_t entry, size_t sector) {
    if (!sector || page % sector)
        throw std::logic_error("invalid read sector");
    const auto offset = position(entry) % page;
    const auto begin = offset / sector * sector;
    const auto end = (read_end(entry) + sector - 1) / sector * sector;
    if (offset >= end)
        throw std::logic_error("invalid read end");
    return {begin, end - begin};
}
} // namespace tower
