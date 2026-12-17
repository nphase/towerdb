// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <algorithm>
#include <cstdint>
#include <limits>
#include <numeric>
#include <stdexcept>
#include <vector>

namespace tower {
enum class Layout { linear, bucket4 };

// Single owner. A Probe is valid only until the next mutation.
// Addresses 0 and 1 mark never-used and deleted slots respectively.
class Index {
    struct Slot {
        uint32_t tag, low, high;
        uint64_t address() const { return (uint64_t(high) << 32) | low; }
    };
    static_assert(sizeof(Slot) == 12);
    size_t width_, deleted_ = 0;
    std::vector<Slot> slots_;

    // Engine resets only an inaccessible, retired index. It must finish
    // every region before publishing this index to readers or writers.
    friend class Engine;
    void reset_region(size_t start, size_t width) {
        std::fill_n(slots_.begin() + start, std::min(width, slots_.size() - start), Slot{});
        if (!start)
            deleted_ = 0;
    }

  public:
    struct Probe {
        size_t pos;
        uint32_t tag;
        bool found;
        size_t probes;
    };

    explicit Index(size_t keys, Layout layout = Layout::linear)
        : width_(layout == Layout::linear ? 1 : 4) {
        if (!keys || keys > std::numeric_limits<size_t>::max() / 2)
            throw std::invalid_argument("invalid capacity");
        auto n = keys + (keys + 3) / 4;
        slots_.resize((n + width_ - 1) / width_ * width_);
    }
    size_t deleted() const { return deleted_; }
    void clear() {
        deleted_ = 0;
        std::fill(slots_.begin(), slots_.end(), Slot{});
    }
    size_t slots() const { return slots_.size(); }
    uint64_t at(size_t i) const { return slots_.at(i).address(); }
    size_t bytes() const { return slots_.capacity() * sizeof(Slot); }
    uint64_t address(Probe p) const { return slots_.at(p.pos).address(); }
    void set(Probe p, uint64_t addr) {
        if (addr < 2)
            throw std::invalid_argument("reserved address");
        if (slots_.at(p.pos).address() == 1)
            --deleted_;
        slots_.at(p.pos) = {p.tag, uint32_t(addr), uint32_t(addr >> 32)};
    }
    void erase(Probe p) {
        if (p.found) {
            slots_.at(p.pos) = {0, 1, 0};
            ++deleted_;
        }
    }

    template <class Match> Probe find(uint64_t hash, Match matches) const {
        const auto tag = uint32_t(hash >> 32);
        const size_t n = slots_.size(), groups = n / width_;
        size_t group = hash % groups, stride = 1, free = n, probes = 0;
        for (size_t step = 0; step < groups; ++step) {
            for (size_t j = 0; j < width_; ++j) {
                ++probes;
                const auto i = group * width_ + j;
                const auto slot = slots_[i];
                const auto addr = slot.address();
                if (addr < 2) {
                    if (free == n)
                        free = i;
                    if (!addr)
                        return {free, tag, false, probes};
                } else if (slot.tag == tag && matches(addr)) {
                    return {i, tag, true, probes};
                }
            }
            // Derive a full-cycle secondary stride only on bucket overflow.
            if (width_ > 1 && !step && groups > 1) {
                stride = 1 + tag % (groups - 1);
                while (std::gcd(stride, groups) != 1)
                    ++stride;
            }
            group += stride;
            if (group >= groups)
                group -= groups;
        }
        return {free, tag, false, probes};
    }
};
} // namespace tower
