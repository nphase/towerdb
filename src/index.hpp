// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <limits>
#include <numeric>
#include <stdexcept>
#include <vector>

namespace tower {
enum class Layout { linear, bucket4, counted_linear, compact_linear };

// Single owner. A Probe is valid only until the next mutation.
// Addresses 0 and 1 mark never-used and deleted slots respectively.
class Index {
    struct Slot {
        uint32_t tag, low, high;
        uint64_t address() const { return (uint64_t(high) << 32) | low; }
    };
    static_assert(sizeof(Slot) == 12);
    // Keep a single contiguous probe stream. The locator and path count
    // retain all 64 bits, with no unaligned uint64_t pointer access.
    struct CompactSlot {
        uint16_t tag;
        std::array<uint16_t, 4> words;
        uint64_t address() const { return std::bit_cast<uint64_t>(words); }
    };
    static_assert(sizeof(CompactSlot) == 10);
    size_t width_, deleted_ = 0;
    std::vector<Slot> slots_;
    std::vector<CompactSlot> compact_;
    bool compact() const { return !compact_.empty(); }
    Slot load(size_t i) const {
        if (!compact())
            return slots_.at(i);
        const auto& slot = compact_.at(i);
        const auto addr = slot.address();
        return {slot.tag, uint32_t(addr), uint32_t(addr >> 32)};
    }
    void store(size_t i, Slot slot) {
        if (!compact())
            slots_[i] = slot;
        else
            compact_[i] = {uint16_t(slot.tag), std::bit_cast<std::array<uint16_t, 4>>(slot.address())};
    }
    // Circular engine locations use 55 bits. Count live probe paths that
    // continue beyond this slot in the other nine. A saturated count is
    // conservative until replay. Never decrement it and risk a false miss.
    static constexpr uint32_t crossing = 1U << 23;
    static constexpr uint32_t count_mask = ~(crossing - 1);
    uint64_t mask_;
    bool counted() const { return mask_ != UINT64_MAX; }
    void adjust_path(size_t home, size_t pos, bool insert) {
        const auto n = slots();
        if (home >= n)
            throw std::logic_error("missing linear probe origin");
        for (size_t i = home; i != pos; i = i + 1 == n ? 0 : i + 1) {
            auto slot = load(i);
            auto count = slot.high & count_mask;
            if (count == count_mask)
                continue;
            if (insert) {
                slot.high += crossing;
            } else {
                if (!count)
                    throw std::logic_error("missing linear probe dependency");
                slot.high -= crossing;
                if (slot.address() == 1) {
                    // This was the final dependency of a deleted slot.
                    slot = {};
                    --deleted_;
                }
            }
            store(i, slot);
        }
    }

    // Engine resets only an inaccessible, retired index. It must finish
    // every region before publishing this index to readers or writers.
    friend class Engine;
    void reset_region(size_t start, size_t width) {
        if (compact())
            std::fill_n(compact_.begin() + start, std::min(width, slots() - start), CompactSlot{});
        else
            std::fill_n(slots_.begin() + start, std::min(width, slots() - start), Slot{});
        if (!start)
            deleted_ = 0;
    }

  public:
    struct Probe {
        size_t pos;
        uint32_t tag;
        bool found;
        size_t probes;
        size_t home = SIZE_MAX;
    };

    static constexpr uint64_t location_mask = (uint64_t(crossing) << 32) - 1;
    explicit Index(size_t keys, Layout layout = Layout::linear)
        : width_(layout == Layout::bucket4 ? 4 : 1),
          mask_(layout == Layout::counted_linear || layout == Layout::compact_linear
                    ? location_mask : UINT64_MAX) {
        if (!keys || keys > std::numeric_limits<size_t>::max() / 2)
            throw std::invalid_argument("invalid capacity");
        auto n = keys + (keys + 3) / 4;
        if (layout == Layout::compact_linear)
            compact_.resize(n);
        else
            slots_.resize((n + width_ - 1) / width_ * width_);
    }
    size_t deleted() const { return deleted_; }
    void clear() { reset_region(0, slots()); }
    size_t slots() const { return compact() ? compact_.size() : slots_.size(); }
    uint64_t at(size_t i) const { return load(i).address() & mask_; }
    size_t bytes() const {
        return slots_.capacity() * sizeof(Slot) + compact_.capacity() * sizeof(CompactSlot);
    }
    uint64_t address(Probe p) const { return at(p.pos); }
    void set(Probe p, uint64_t addr) {
        if (addr < 2 || addr > mask_)
            throw std::invalid_argument("reserved address");
        auto slot = load(p.pos);
        if (counted() && !p.found)
            adjust_path(p.home, p.pos, true);
        if ((slot.address() & mask_) == 1)
            --deleted_;
        addr |= slot.address() & ~mask_;
        store(p.pos, {p.tag, uint32_t(addr), uint32_t(addr >> 32)});
    }
    void erase(Probe p) {
        if (!p.found)
            return;
        auto slot = load(p.pos);
        if (counted()) {
            adjust_path(p.home, p.pos, false);
            if (!(slot.high & count_mask)) {
                store(p.pos, {});
                return;
            }
        }
        store(p.pos, {0, 1, counted() ? slot.high & count_mask : 0});
        ++deleted_;
    }

    template <class Match> Probe find(uint64_t hash, Match matches) const {
        const auto tag = uint32_t(hash >> 32);
        // The low bits of the upper 16 route to an owner. Use bits
        // 32..47 and fold the top byte into the bits most likely to
        // overlap a large, power-of-two home modulus.
        if (compact())
            return probe(compact_, 1, hash, uint16_t(tag ^ (tag >> 24)), matches);
        return probe(slots_, width_, hash, tag, matches);
    }

  private:
    template <class Slots, class Match>
    Probe probe(const Slots& slots, size_t width, uint64_t hash, uint32_t tag, Match& matches) const {
        const size_t n = slots.size(), groups = n / width;
        const size_t home = hash % groups;
        size_t group = home, stride = 1, free = n, probes = 0;
        for (size_t step = 0; step < groups; ++step) {
            for (size_t j = 0; j < width; ++j) {
                ++probes;
                const auto i = group * width + j;
                const auto slot = slots[i];
                const auto addr = slot.address() & mask_;
                if (addr < 2) {
                    if (free == n)
                        free = i;
                    if (!addr)
                        return {free, tag, false, probes, home};
                } else if (slot.tag == tag && matches(addr)) {
                    return {i, tag, true, probes, home};
                }
            }
            // Derive a full-cycle secondary stride only on bucket overflow.
            if (width > 1 && !step && groups > 1) {
                stride = 1 + tag % (groups - 1);
                while (std::gcd(stride, groups) != 1)
                    ++stride;
            }
            group += stride;
            if (group >= groups)
                group -= groups;
        }
        return {free, tag, false, probes, home};
    }
};
} // namespace tower
