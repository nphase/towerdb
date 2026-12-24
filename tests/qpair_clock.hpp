// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <cstdint>
#include <stdexcept>

namespace tower::testing {
// One owner processes a given qpair. An "empty" poll is a call that
// returned zero completions for the whole qpair. Processing another
// request alone does not establish that our read was still unavailable.
struct ReadPoll {
    uint64_t issue = 0, last_empty = 0, returned = 0, poll = 0, callback = 0;
    uint64_t checks = 0, empty = 0, max_gap = 0;
};
static_assert(sizeof(ReadPoll) == 8 * sizeof(uint64_t));

struct QueueClock {
    uint64_t current = 0, zeros = 0, last_empty = 0, returned = 0;

    void begin(uint64_t at) { current = at; }

    void end(int completed, uint64_t at) {
        if (!completed) {
            ++zeros;
            last_empty = current;
            returned = at;
        }
    }
};

// The recorder allocates request rows once and never recycles them.
// A Completion can outlive its client socket, but never needs the socket.
inline thread_local ReadPoll* posting_poll;

struct AttachPoll {
    explicit AttachPoll(ReadPoll* row) {
        if (posting_poll)
            throw std::logic_error("nested read submission");
        posting_poll = row;
    }
    ~AttachPoll() { posting_poll = nullptr; }
};

struct PendingPoll {
    ReadPoll* row = nullptr;
    const QueueClock* clock = nullptr;
    uint64_t before = 0;

    void issue(const QueueClock& q, uint64_t at) {
        row = posting_poll;
        if (!row)
            return;
        if (row->issue)
            throw std::logic_error("poll recording requires a single transfer per GET");
        clock = &q;
        before = q.zeros;
        row->issue = at;
    }

    void finish(uint64_t at, uint64_t checks, uint64_t gap) {
        if (!row)
            return;
        row->poll = clock->current;
        row->callback = at;
        row->checks = checks;
        row->max_gap = gap;
        row->empty = clock->zeros - before;
        if (row->empty) {
            row->last_empty = clock->last_empty;
            row->returned = clock->returned;
        }
        row = nullptr;
    }
};
} // namespace tower::testing
