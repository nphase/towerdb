// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iterator>

namespace tower::testing {
// One writer per owner. Sample slow intervals outside socket polling,
// with periodic position and retirement counters even on a quiet owner.
// The parent only consumes published rows after the server has exited.
struct alignas(64) PollGaps {
    static constexpr uint64_t threshold = 250'000, period = 100'000'000;
    struct Row {
        uint64_t start, end, turns, retired, moved, previous_retired;
    };
    uint64_t count = 0, lost = 0, turns = 0, last = 0;
    uint64_t returned = 0, prior = 0, reserved[2]{};
    static constexpr std::size_t capacity = 1 << 17;
    Row rows[capacity];

    void before_poll(uint64_t now, uint64_t retired, uint64_t moved) {
        if (returned) {
            ++turns;
            if (now - returned >= threshold || now - last >= period) {
                if (count == std::size(rows)) {
                    ++lost;
                } else {
                    auto i = count;
                    rows[i] = {returned, now, turns, retired, moved, prior};
                    std::atomic_ref(count).store(i + 1, std::memory_order_release);
                }
                last = now;
            }
        }
        prior = retired;
    }
};
static_assert(sizeof(PollGaps) == 64 + (48 << 17));
} // namespace tower::testing
