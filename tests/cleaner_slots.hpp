// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <atomic>
#include <chrono>
#include <memory>
#include <optional>
#include <stdexcept>

namespace tower::testing {
// The scratch fixture has one controller and four owners. There are no
// waiters to wake, locks to acquire or data to publish between owners.
struct CleanerGroup {
    static constexpr unsigned limit = 2;
    std::atomic<unsigned> active{0};
    const std::chrono::microseconds delay;

    explicit CleanerGroup(std::chrono::microseconds wait) : delay(wait) {
        if (wait.count() <= 0 || wait.count() > 10000)
            throw std::invalid_argument("cleaner wait must be 1 to 10000 us");
    }
};

class CleanerSlot {
    using Time = std::chrono::steady_clock::time_point;
    std::shared_ptr<CleanerGroup> group;
    std::optional<Time> deadline;
    bool held = false;

public:
    size_t deferred = 0, elapsed = 0, urgent = 0;
    CleanerSlot() = default;
    CleanerSlot(const CleanerSlot&) = delete;
    CleanerSlot& operator=(const CleanerSlot&) = delete;
    ~CleanerSlot() { finish(); }
    void enable(const std::shared_ptr<CleanerGroup>& peers) {
        if (!peers || group)
            throw std::invalid_argument("invalid cleaner group");
        group = peers;
    }
    bool enabled() const { return bool(group); }
    bool waiting() const { return deadline.has_value(); }

    // At most one CAS per pass. A lost race yields the rest of the pass
    // to foreground work. Never extend the first deadline on retry.
    bool start(Time now, bool force) {
        if (!group)
            return true;
        if (held)
            throw std::logic_error("duplicate cleaner reservation");
        auto n = group->active.load(std::memory_order_relaxed);
        if (n >= CleanerGroup::limit ||
            !group->active.compare_exchange_strong(n, n + 1, std::memory_order_relaxed)) {
            if (!force && (!deadline || now < *deadline)) {
                if (!deadline) {
                    deadline = now + group->delay;
                    ++deferred;
                }
                return false;
            }
            // Count forced work too. New ordinary slices must observe it.
            group->active.fetch_add(1, std::memory_order_relaxed);
            urgent += force;
            elapsed += !force;
        }
        held = true;
        deadline.reset();
        return true;
    }
    void finish() {
        if (held) {
            group->active.fetch_sub(1, std::memory_order_relaxed);
            held = false;
        }
    }
};
} // namespace tower::testing
