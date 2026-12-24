// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "write_shared.h"
#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <memory>
#include <stdexcept>
#include <string_view>

namespace tower::testing {
static_assert(sizeof(write_record) == 8*sizeof(uint64_t));
static_assert(sizeof(write_lane) == (write_limit+1)*sizeof(write_record));
static_assert(__atomic_always_lock_free(sizeof(uint64_t), nullptr));

class WriteClock {
    static write_map* mapping() {
        static auto* map = [] {
            const auto* value = std::getenv("TOWER_WRITE_FD");
            if (!value)
                throw std::invalid_argument("missing write recording");
            std::string_view input(value);
            int fd = -1;
            auto end = value+input.size();
            auto [last, ec] = std::from_chars(value,end,fd);
            auto* p = ec == std::errc{} && last == end ? map_writes(fd) : nullptr;
            if (!p)
                throw std::invalid_argument("bad write recording");
            return p;
        }();
        return map;
    }
    // Reuse the same poll history for each new command. The other
    // end of the TCP connection never reads or writes these timestamps.
    static constexpr size_t limit = 1 << 20;
    std::unique_ptr<uint64_t[]> polls;
    write_lane* lane = nullptr;
    write_record* active = nullptr;
    size_t n = 0;

  public:
    void attach(size_t owner) {
        if (owner >= write_owners || lane)
            throw std::logic_error("incorrect write clock owner");
        lane = &mapping()->lanes[owner];
        if (lane->count || lane->state)
            throw std::logic_error("reused write clock");
        polls = std::make_unique<uint64_t[]>(limit);
    }
    void post(char kind, uint64_t qid, uint64_t sector, uint64_t blocks, uint64_t at) {
        if (!lane || active || lane->count >= write_limit || !qid ||
            __atomic_load_n(&lane->state,__ATOMIC_ACQUIRE))
            throw std::logic_error("write clock overflow or overlap");
        lane->qid = qid;
        lane->sector = sector;
        lane->blocks = blocks;
        active = &lane->records[lane->count];
        active->op = kind;
        active->issue = at;
        n = 0;
        __atomic_store_n(&lane->state,1,__ATOMIC_RELEASE);
    }
    void poll(uint64_t at) {
        if (active && !active->callback) {
            if (n == limit)
                throw std::runtime_error("write poll history full");
            polls[n++] = at;
        }
    }
    void finish(uint64_t cid, uint64_t at) {
        if (!active || !n || __atomic_load_n(&lane->state,__ATOMIC_ACQUIRE) != 3 ||
            lane->cid != cid || active->complete > at || active->begin < active->issue)
            std::abort();
        auto* last = polls.get()+n;
        auto* p = std::lower_bound(polls.get(),last,active->complete);
        // Completion inside an already running poll has zero next-poll
        // wait. Keep a distinct sentinel to count those cases.
        active->poll = p == last ? 0 : *p;
        active->callback = at;
        active->checks = n;
    }
    void consume(uint64_t at) {
        if (!active || !active->callback || at < active->callback)
            throw std::logic_error("missing write callback");
        active->consume = at;
        active = nullptr;
        ++lane->count;
        __atomic_store_n(&lane->state,0,__ATOMIC_RELEASE);
    }
};
} // namespace tower::testing
