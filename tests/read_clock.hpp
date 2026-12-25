// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "socket_trace.hpp"

namespace tower::testing {
// Only the four-owner loopback fixture enables these marks. A queue
// belongs to one owner throughout a run. Several pending reads may
// therefore refer to overlapping portions of the same poll history.
struct ReadClock {
    uint64_t queue, cid, sector, blocks, issue, callback, first, checks;
};
struct PollHistory {
#ifndef TOWER_PACKED_CLOCK
    static constexpr size_t limit = 4 << 20;
#endif
    uint64_t count;
#ifndef TOWER_PACKED_CLOCK
    uint64_t starts[limit];
#endif
};

inline std::span<PollHistory> histories;
inline thread_local ReadClock* posting;
inline thread_local PollHistory* history;
inline thread_local size_t outstanding;

struct AttachRead {
    AttachRead(ReadClock* sample, size_t owner) {
        if (!sample)
            return;
        if (owner >= histories.size() || posting || (history && history != &histories[owner]))
            throw std::logic_error("misrouted read recording");
        history = &histories[owner];
        posting = sample;
    }
    ~AttachRead() { posting = nullptr; }
};

inline void poll_start(uint64_t at) {
    if (!outstanding)
        return;
#ifdef TOWER_PACKED_CLOCK
    (void)at;
    ++history->count;
#else
    if (history->count >= PollHistory::limit)
        throw std::runtime_error("poll recording overflow");
    history->starts[history->count++] = at;
#endif
}
} // namespace tower::testing
