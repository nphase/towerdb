// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "record_location.hpp"
#include <chrono>
#include <cstdint>
#include <string_view>

namespace tower::testing {
// Only the separate diagnostic server records wall-clock samples. Record
// the clock actually passed to the engine, bracketed on the owner's
// monotonic clock. No keys or values go into the shared recording.
struct ExpiryDecision {
    enum Kind : uint64_t {
        none, timed_set, planned_hit, planned_expired, inline_hit, inline_miss,
        collision_hit, collision_miss
    };
    uint64_t before = 0, after = 0, wall = 0, deadline = 0;
    Kind kind = none;

    template<class Clock> uint64_t sample(Clock& clock) {
        auto ns = [&] {
            using namespace std::chrono;
            return duration_cast<nanoseconds>(clock.now().time_since_epoch()).count();
        };
        before = ns();
        wall = clock.wall_ms();
        after = ns();
        return wall;
    }
    // Called only for a matching key after the engine checked the header
    // and CRC. Read the stored deadline before the cache can evict the page.
    void planned(uint64_t address, std::string_view first, bool expired) {
        auto offset = position(address) % page + 8;
        deadline = 0;
        for (size_t i = 0; i < 8; ++i)
            deadline |= uint64_t(uint8_t(first.at(offset+i))) << (8*i);
        kind = expired ? planned_expired : planned_hit;
    }
};
static_assert(sizeof(ExpiryDecision) == 5 * sizeof(uint64_t));
} // namespace tower::testing
