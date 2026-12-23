// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <atomic>
#include <cstdint>
#include <stdexcept>

namespace bench::live {
// A due exchange gets a ticket once, even when a worker must visit the
// socket repeatedly. Completed requests return capacity in any order.
// A window of N admits ticket t only after t+1-N completions. Thus the
// number of issued but unverified exchanges can never exceed N.
class alignas(64) OwnerWindow {
    std::atomic<uint64_t> next{0}, done{0}, active{0}, high{0};
    std::atomic<uint64_t> waited{0}, delay{0}, writes{0};

  public:
    struct Ticket {
        uint64_t number = 0, since = 0;
        bool issued = false;
    };
    struct Summary {
        uint64_t commands, sets, peak, deferred, wait_ns;
    };

    // One worker owns the ticket. The shared atomics count work only,
    // never publish command data or response buffers to another worker.
    bool admit(Ticket& t, uint64_t limit, uint64_t now) {
        constexpr auto order = std::memory_order_relaxed;
        if (t.issued || !limit)
            throw std::logic_error("invalid owner window admission");
        const bool fresh = !t.number;
        if (fresh) {
            t.number = next.fetch_add(1, order) + 1;
            t.since = now;
        }
        if (t.number > done.load(std::memory_order_acquire) + limit)
            return false;
        if (!fresh) {
            waited.fetch_add(1, order);
            delay.fetch_add(now - t.since, order);
        }
        const auto n = active.fetch_add(1, order) + 1;
        if (n > limit)
            throw std::logic_error("owner window exceeded");
        auto peak = high.load(order);
        while (n > peak && !high.compare_exchange_weak(peak, n, order)) {}
        t.issued = true;
        return true;
    }

    void complete(Ticket& t, bool write) {
        constexpr auto order = std::memory_order_relaxed;
        if (!t.issued)
            throw std::logic_error("owner window completion without admission");
        if (write)
            writes.fetch_add(1, order);
        active.fetch_sub(1, order);
        done.fetch_add(1, std::memory_order_release);
        t = {};
    }

    Summary summary() const {
        if (active || done != next)
            throw std::logic_error("owner window did not drain");
        return {done, writes, high, waited, delay};
    }
};
} // namespace bench::live
