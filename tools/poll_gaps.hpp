// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <cstdint>
#include <ostream>

namespace bench {

// One per socket. Keep the first exchange in an unbroken run of
// responses that finished after the next scheduled arrival on this socket.
struct PollHead {
    int64_t finish = 0, dispatch = 0, gap = 0;
    bool get = false;
};

// Aggregate on the client after the timed run. Gaps include socket work
// and time spent servicing other sockets, not just thread descheduling.
struct PollWindow {
    static constexpr int64_t budget = 250000, tight = 50000;
    int64_t slow = 0, slow_tight = 0, slow_gap = 0, max_rtt = 0, max_rtt_gap = 0;
    int64_t head_get = 0, head_set = 0, head_gap = 0, head_dispatch = 0, head_tight = 0;

    void add(PollHead& head, bool get, int64_t due, int64_t sent, int64_t finish, int64_t gap) {
        if (head.finish <= due)
            head = {finish, sent - due, gap, get};
        else {
            head.finish = finish;
            if (get && finish - due >= budget) {
                ++(head.get ? head_get : head_set);
                head_gap += head.gap >= budget;
                head_dispatch += head.dispatch >= budget;
                head_tight += head.gap < tight && head.dispatch < tight;
            }
        }
        if (!get)
            return;
        const auto rtt = finish - sent;
        if (rtt > max_rtt) {
            max_rtt = rtt;
            max_rtt_gap = gap;
        }
        if (rtt >= budget) {
            ++slow;
            slow_tight += gap < tight;
            slow_gap += gap >= budget;
        }
    }

    friend std::ostream& operator<<(std::ostream& out, const PollWindow& w) {
        return out << " slow_rtt=" << w.slow << " slow_tight=" << w.slow_tight
                   << " slow_gap=" << w.slow_gap << " max_rtt_ns=" << w.max_rtt
                   << " max_rtt_gap_ns=" << w.max_rtt_gap
                   << " head_get=" << w.head_get << " head_set=" << w.head_set
                   << " head_gap=" << w.head_gap << " head_dispatch=" << w.head_dispatch
                   << " head_tight=" << w.head_tight;
    }
};

} // namespace bench
