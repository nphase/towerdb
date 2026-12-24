// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "record_location.hpp"
#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <limits>
#include <numeric>
#include <stdexcept>
#include <vector>

namespace tower {
enum class Layout { linear, bucket4, counted_linear, compact_linear, dense_linear };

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
    // One tag byte is always present. Borrow up to eight more bits
    // from the unused high offset bits for this owner's entire log.
    // TTL, extent and crossing count keep their original positions.
    struct DenseSlot {
        uint8_t tag;
        std::array<uint8_t, 8> words;
    };
    static_assert(sizeof(DenseSlot) == 9);
    size_t width_, deleted_ = 0;
    std::vector<Slot> slots_;
    std::vector<CompactSlot> compact_;
    std::vector<DenseSlot> dense_;
    uint64_t spare_ = 0;
    unsigned offset_bits_ = 51;
    bool compact() const { return !compact_.empty(); }
    bool dense() const { return !dense_.empty(); }
    static Slot unpack(Slot slot) { return slot; }
    static CompactSlot unpack(CompactSlot slot) { return slot; }
    Slot unpack(DenseSlot slot) const {
        const auto raw = std::bit_cast<uint64_t>(slot.words);
        const auto tag = slot.tag | uint32_t(((raw & spare_) >> offset_bits_) << 8);
        const auto addr = raw & ~spare_;
        return {tag, uint32_t(addr), uint32_t(addr >> 32)};
    }
    Slot load(size_t i) const {
        if (dense())
            return unpack(dense_.at(i));
        if (!compact())
            return slots_.at(i);
        const auto& slot = compact_.at(i);
        const auto addr = slot.address();
        return {slot.tag, uint32_t(addr), uint32_t(addr >> 32)};
    }
    void store(size_t i, Slot slot) {
        if (dense()) {
            const auto ext = (uint64_t(slot.tag >> 8) << offset_bits_) & spare_;
            dense_[i] = {uint8_t(slot.tag), std::bit_cast<std::array<uint8_t, 8>>(slot.address() | ext)};
        } else if (!compact())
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
        if (dense())
            std::fill_n(dense_.begin() + start, std::min(width, slots() - start), DenseSlot{});
        else if (compact())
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
    static size_t linear_slots(size_t keys, Layout layout) {
        if (!keys || keys > std::numeric_limits<size_t>::max() / 2)
            throw std::invalid_argument("invalid capacity");
        return keys + (layout == Layout::dense_linear ? (keys + 5) / 6 : (keys + 3) / 4);
    }
    explicit Index(size_t keys, Layout layout = Layout::linear, uint64_t span = max_bank_bytes / page)
        : width_(layout == Layout::bucket4 ? 4 : 1),
          mask_(layout == Layout::counted_linear || layout == Layout::compact_linear ||
                        layout == Layout::dense_linear
                    ? location_mask : UINT64_MAX) {
        const auto n = linear_slots(keys, layout);
        if (layout == Layout::dense_linear) {
            if (!span || span > max_bank_bytes / page)
                throw std::invalid_argument("invalid dense index span");
            // The last possible byte plus two reserved sentinels must
            // still fit, even at an exact power-of-two boundary.
            offset_bits_ = std::max(43u, unsigned(std::bit_width(span * page + 1)));
            spare_ = address_mask & ~((uint64_t(1) << offset_bits_) - 1);
            dense_.resize(n);
            return;
        }
        if (layout == Layout::compact_linear)
            compact_.resize(n);
        else
            slots_.resize((n + width_ - 1) / width_ * width_);
    }
    size_t deleted() const { return deleted_; }
    void clear() { reset_region(0, slots()); }
    size_t slots() const { return dense() ? dense_.size() : compact() ? compact_.size() : slots_.size(); }
    unsigned tag_bits() const { return dense() ? 8 + 51 - offset_bits_ : compact() ? 16 : 32; }
    uint64_t at(size_t i) const { return load(i).address() & mask_; }
    size_t bytes() const {
        return slots_.capacity() * sizeof(Slot) + compact_.capacity() * sizeof(CompactSlot) +
               dense_.capacity() * sizeof(DenseSlot);
    }
    uint64_t address(Probe p) const { return at(p.pos); }
    void set(Probe p, uint64_t addr) {
        if (addr < 2 || addr > mask_ || (addr & spare_))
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
        return search<false>(hash, matches);
    }
    // A miss here supplies no insertion slot. Even an occupied slot
    // ends a lookup if no live probe continues beyond it.
    template <class Match> Probe lookup(uint64_t hash, Match matches) const {
        return search<true>(hash, matches);
    }

  private:
    template <bool read_only, class Match> Probe search(uint64_t hash, Match& matches) const {
        const auto tag = uint32_t(hash >> 32);
        // The low bits of the upper 16 route to an owner. Use bits
        // 32..47 and fold the top byte into the bits most likely to
        // overlap a large, power-of-two home modulus.
        if (dense())
            return probe<read_only>(dense_, 1, hash, (tag ^ (tag >> 24)) & ((1u << tag_bits()) - 1), matches);
        if (compact())
            return probe<read_only>(compact_, 1, hash, uint16_t(tag ^ (tag >> 24)), matches);
        return probe<read_only>(slots_, width_, hash, tag, matches);
    }

    template <bool read_only, class Slots, class Match>
    Probe probe(const Slots& slots, size_t width, uint64_t hash, uint32_t tag, Match& matches) const {
        const size_t n = slots.size(), groups = n / width;
        const size_t home = hash % groups;
        size_t group = home, stride = 1, free = n, probes = 0;
        for (size_t step = 0; step < groups; ++step) {
            for (size_t j = 0; j < width; ++j) {
                ++probes;
                const auto i = group * width + j;
                const auto slot = unpack(slots[i]);
                const auto addr = slot.address() & mask_;
                if (addr < 2) {
                    if (free == n)
                        free = i;
                    if (!addr)
                        return {read_only ? n : free, tag, false, probes, home};
                } else if (slot.tag == tag && matches(addr)) {
                    return {i, tag, true, probes, home};
                }
                if constexpr (read_only) {
                    if (counted() && !(slot.address() & ~mask_))
                        return {n, tag, false, probes, home};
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
        return {read_only ? n : free, tag, false, probes, home};
    }
};
} // namespace tower
