// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "io.hpp"
#include "scratch.hpp"
#include <iterator>

namespace tower::probe {
constexpr size_t owners = 4;
constexpr size_t half = scratch::pages / owners / 2;
constexpr uint64_t period = 1'000'000; // one pair per millisecond per owner
constexpr uint64_t pairs = 30'000;

struct Pattern {
    uint64_t first, second, stride = 1;
    bool reverse = false;
    uint64_t interval = period, offset = 0, stagger = 0;

    uint64_t block(size_t stage, uint64_t seq, size_t owner = 0) const {
        return (stage ^ reverse) * half +
               (stage ? (seq % second) * stride : (seq + offset + owner * stagger) % first);
    }
};
inline Pattern pattern(uint64_t trial) {
    constexpr Pattern order[] = {{8192, 2}, {2, 8192}, {8192, 8192}, {2, 2},
                                 {8192, 512}, {8192, 8}, {8192, 2, 4096}, {8192, 64}};
    if (!trial || trial > 2 * std::size(order))
        throw std::invalid_argument("probe order");
    const bool reverse = trial > std::size(order);
    auto p = order[reverse ? 2 * std::size(order) - trial : trial - 1];
    p.reverse = reverse;
    return p;
}

inline Pattern phase_pattern(uint64_t trial) {
    if (trial < 1 || trial > 16)
        throw std::invalid_argument("phase order");
    const bool reverse = trial > 8;
    const auto i = reverse ? 16 - trial : trial - 1;
    // Cross both rates with aligned, shifted, staggered and rotated controls.
    Pattern p{8192, i % 4 == 3 ? 512ULL : 2ULL};
    p.reverse = reverse;
    p.interval = i >= 4 ? 1'250'000 : period;
    p.offset = i % 4 == 1 ? 96 : 0;
    p.stagger = i % 4 == 2 ? 64 : 0;
    return p;
}
#ifdef TOWER_PHASE_PROBE
constexpr auto schedule = phase_pattern;
constexpr size_t tag_offset = 16;
#else
constexpr auto schedule = pattern;
constexpr size_t tag_offset = 0;
#endif

using Page = std::array<uint64_t, page / sizeof(uint64_t)>;
// Every word identifies the trial, owner, write position and generation.
// The payload is independent of where the two writes go in this trial.
inline Page payload(uint64_t trial, size_t owner, size_t stage, uint64_t seq) {
    Page bytes;
    const auto tag = ((((trial + tag_offset) * owners + owner) * 2 + stage) * pairs + seq) * bytes.size();
    for (size_t i = 0; i < bytes.size(); ++i)
        bytes[i] = (tag + i) * 0x9e3779b97f4a7c15ULL;
    return bytes;
}

// Read every byte, including unwritten pages in both halves. Preflight
// all four owners with count=0 before giving any owner permission to write.
inline void verify(Device& io, uint64_t trial, size_t owner, uint64_t count) {
    auto p = schedule(trial);
    if (io.blocks != half * 2 || owner >= owners || count > pairs)
        throw std::invalid_argument("probe bounds");
    std::vector<uint64_t> last(io.blocks);
    for (uint64_t seq = 0; seq < count; ++seq)
        for (size_t stage = 0; stage < 2; ++stage)
            last[p.block(stage, seq, owner)] = 1 + seq;
    static_assert(half % Device::replay_pages == 0);
    std::array<Page, Device::replay_pages> pages;
    for (uint64_t b = 0; b < io.blocks; b += pages.size()) {
        io.transfer(b, reinterpret_cast<char*>(pages.data()), pages.size(), false);
        for (size_t i = 0; i < pages.size(); ++i) {
            const auto generation = last[b + i];
            const auto stage = (b / half) ^ p.reverse;
            auto expected = generation ? payload(trial, owner, stage, generation - 1) : Page{};
            if (pages[i] != expected)
                throw std::runtime_error(std::string(count ? "readback mismatch" : "nonempty probe region") +
                                         " owner " + std::to_string(owner) + " page " + std::to_string(b + i));
        }
    }
}
} // namespace tower::probe
