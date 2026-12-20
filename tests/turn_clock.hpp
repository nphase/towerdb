// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <array>
#include <chrono>
#include <cstdint>
#include <stdexcept>

namespace tower::testing {
// Per-owner elapsed time in the last observed state. Waiting commands
// share the same integral, so no queue walk is needed on a poll.
struct TurnClock {
    using Time = std::chrono::steady_clock::time_point;
    enum State {
        single, group, probe, stage, relocate, retire, ttl_read, ttl_write,
        readers, maintenance, ack, drained, budget, next, other, states
    };
    using Counters = std::array<uint64_t, states>;
    struct Sample {
        uint64_t start = 0, depth = 0, turns = 0;
        Counters ns{};
    };
    uint64_t last = 0, turns = 0;
    State current = other;
    Counters ns{};

    void mark(Time now, State state) {
        auto stamp = std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch());
        if (uint64_t(stamp.count()) < last)
            throw std::logic_error("unordered queue clock");
        ns[current] += stamp.count() - last;
        current = state;
        last = stamp.count();
    }
    void enter(Sample& sample, Time now, uint64_t depth, State state) {
        mark(now, state);
        sample = {last, depth, turns, ns};
    }
    void leave(Sample& sample, Time issued) {
        if (!sample.start)
            return;
        mark(issued, stage);
        sample.turns = turns - sample.turns;
        for (size_t i = 0; i < states; ++i)
            sample.ns[i] = ns[i] - sample.ns[i];
    }
};
} // namespace tower::testing
