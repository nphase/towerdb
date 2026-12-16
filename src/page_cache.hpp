// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <array>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <vector>

namespace tower {
constexpr size_t page = 4096;

// One cache per device owner. Only the owner writes data blocks. Commit
// pages 0 and 1 can also be updated by a publisher, so always bypass them.
class PageCache {
    struct Tag {
        uint64_t block = 0, touched = 0;
    };
    static constexpr size_t ways = 8;
    std::vector<std::array<Tag, ways>> sets;
    std::vector<std::array<char, page>> data;
    uint64_t tick = 0;

  public:
    explicit PageCache(size_t pages = 0) : sets(pages / ways), data(pages) {
        if (pages % ways)
            throw std::invalid_argument("page cache requires complete sets");
    }
    bool enabled() const { return !sets.empty(); }
    const char* find(uint64_t block) {
        if (block < 2 || sets.empty())
            return nullptr;
        size_t set = block % sets.size();
        for (size_t i = 0; i < ways; ++i) {
            auto& tag = sets[set][i];
            if (tag.block == block) {
                tag.touched = ++tick;
                return data[set * ways + i].data();
            }
        }
        return nullptr;
    }
    void install(uint64_t block, const char* bytes) {
        if (block < 2 || sets.empty())
            return;
        size_t set = block % sets.size(), victim = 0;
        auto& tags = sets[set];
        for (size_t i = 0; i < ways; ++i) {
            if (tags[i].block == block) {
                victim = i;
                break;
            }
            if (tags[i].touched < tags[victim].touched)
                victim = i;
        }
        tags[victim] = {block, ++tick};
        std::memcpy(data[set * ways + victim].data(), bytes, page);
    }
};
} // namespace tower
