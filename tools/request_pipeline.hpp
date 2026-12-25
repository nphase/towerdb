// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "latency_connection.hpp"
#include <chrono>
#include <cstdint>
#include <vector>

namespace bench {
// Exactly one worker owns the socket. Every slot owns its request and
// expected reply until verification. Never move a string under a TLS retry.
template<class Lane> class RequestPipeline {
    using Clock = std::chrono::steady_clock;
    struct Slot {
        Lane lane;
        uint64_t version = 0;
        bool reading = false;
        explicit Slot(int i) : lane(i) {}
    };
    std::vector<Slot> slots;
    size_t head = 0, size = 0;
    int64_t next = 0;
    bool sending = false, retry_read = false;
    Slot& at(size_t offset) { return slots[(head + offset) % slots.size()]; }

    void prepare_next(int i, int64_t operations, auto& prepare) {
        if (size == slots.size() || next >= operations)
            return;
        auto& item = at(size);
        auto& l = item.lane;
        l.slot = next;
        prepare(i, l);
        // Continuous schedules already carry the predicted version for
        // this exact slot. Only churn workloads need a mutable key state.
        item.version = l.state ? l.state->version : 0;
        item.reading = false;
    }

  public:
    static constexpr size_t limit = 16;
    uint64_t peak = 0, overlapped = 0, refreshed = 0;
    void init(int i, size_t depth, int64_t operations, Connection& socket, auto& prepare) {
        if (!depth || depth > limit || !slots.empty())
            throw std::invalid_argument("invalid pipeline depth");
        slots.reserve(depth);
        for (size_t j = 0; j < depth; ++j)
            slots.emplace_back(i).lane.socket = &socket;
        next = i;
        prepare_next(i, operations, prepare);
    }
    bool active(int64_t operations) const { return size || next < operations; }
    // Inspect only attempted commands after joining all workers. A
    // prepared but unsent tail slot never belongs to the uncertain set.
    size_t outstanding() const { return size; }
    bool partial_send() const { return sending; }
    void pending(auto&& visit) const {
        for (size_t i = 0; i < size; ++i)
            visit(slots[(head + i) % slots.size()].lane);
    }
    // One nonblocking transfer per visit. Prefer a due send when there is
    // room. A partial write always stays at the tail until fully written.
    void visit(int i, int stride, int64_t operations, auto& prepare, auto& value,
               auto& wall_ms, const std::string& ok, auto&& complete) {
        const auto now = Clock::now();
        if (!sending && !retry_read && size < slots.size() && next < operations &&
            now >= at(size).lane.target) {
            auto& l = at(size).lane;
            l.sent = l.last_check = now;
            if (l.ttl)
                l.wall_sent_ms = wall_ms();
            l.pending.emplace(l.command, l.read ? l.data : ok, !l.read, true, now);
            overlapped += size != 0;
            peak = std::max<uint64_t>(peak, ++size);
            next += stride;
            sending = true;
        }
        if (!size)
            return;
        auto& item = at(sending ? size - 1 : 0);
        auto& l = item.lane;
        auto& exchange = *l.pending;
        if (!sending && !item.reading) {
            // An earlier SET, including a refused SET, has now been
            // resolved. Derive the expected version from the ACK ledger
            // only when this GET reaches the front of the socket.
            if (l.read && l.state) {
                if (item.version != l.state->version) {
                    l.data = value(l.slot, l.state->version);
                    exchange.expected = l.data;
                    ++refreshed;
                }
                exchange.may_miss = l.state->expiring;
            }
            item.reading = true;
        }
        pollfd hint{-1,0,0};
        auto done = l.socket->advance(exchange, now, l.last_check, nullptr, &hint, true);
        l.last_check = now;
        if (sending) {
            if (exchange.remaining.empty()) {
                sending = false;
                prepare_next(i, operations, prepare);
            }
            return;
        }
        // A TLS read that needs output must itself be retried first.
        retry_read = hint.events == POLLOUT;
        if (done) {
            const auto finish = Clock::now();
            complete(l, exchange.accepted, finish);
            l.pending.reset();
            const bool was_full = size == slots.size();
            head = (head + 1) % slots.size();
            --size;
            if (was_full)
                prepare_next(i, operations, prepare);
        }
    }
};
} // namespace bench
