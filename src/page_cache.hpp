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
    // Keep tags physical, but distribute a wrapped live interval across
    // sets exactly as if the log continued past the end of the device.
    uint64_t span = 0, head = 2, offset = 0;
    size_t set_for(uint64_t block) const {
        return (block + offset + (block < head ? span : 0)) % sets.size();
    }

  public:
    explicit PageCache(size_t pages = 0, uint64_t ring_span = 0, uint64_t start = 0)
        : sets(pages / ways), data(pages), span(ring_span), head(2 + start) {
        if (span ? (!pages || start >= span || span > (1ULL << 40)) : start != 0)
            throw std::invalid_argument("invalid ring cache geometry");
        if (pages % ways)
            throw std::invalid_argument("page cache requires complete sets");
    }
    bool enabled() const { return !sets.empty(); }
    bool ring_order() const { return span != 0; }
    // Called only after the new descriptor is durable. Release padding
    // too. Moving the origin at wrap leaves every surviving tag in place.
    void retire(uint64_t pages, uint64_t next) {
        if (!span)
            return;
        if (pages > span || (head - 2 + pages) % span != next)
            throw std::logic_error("ring cache head mismatch");
        for (uint64_t i = 0; i < pages; ++i) {
            for (auto& tag : sets[set_for(head)]) {
                if (tag.block == head) {
                    tag = {};
                    break;
                }
            }
            if (++head == span + 2) {
                head = 2;
                offset = (offset + span) % sets.size();
            }
        }
    }
    const char* find(uint64_t block) {
        if (block < 2 || sets.empty())
            return nullptr;
        size_t set = set_for(block);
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
        size_t set = set_for(block), victim = 0;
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
