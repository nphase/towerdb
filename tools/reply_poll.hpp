// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "live_capture.hpp"
#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <ostream>
#include <poll.h>
#include <stdexcept>

namespace bench::live {
// One per worker in the fixed 20-connection comparison. A sweep observes
// every live lane before deciding whether the worker may yield.
struct alignas(64) ReplyPoll {
    enum Policy { disabled, spin, replies, idle, both };
    using Clock = std::chrono::steady_clock;
    using Time = Clock::time_point;
    using Ns = std::chrono::nanoseconds;
    static constexpr Ns guard{75'000}, limit{250'000};

    std::array<pollfd, 10> fds{};
    size_t used = 0;
    Time next = Time::max(), start{};
    bool progress = false;
    int64_t attempts = 0, want_read = 0, want_write = 0, cpu_ns = 0, wall_ns = 0;
    int64_t idle_waits = 0, reply_waits = 0, ready = 0, timeouts = 0, interrupts = 0;
    int64_t wait_ns = 0, max_wait_ns = 0, late_wakes = 0, max_late_ns = 0;

    void begin() {
        start = Clock::now();
        cpu_ns = WorkerVisits::thread_ns();
    }
    void finish() {
        cpu_ns = WorkerVisits::thread_ns() - cpu_ns;
        wall_ns = Ns(Clock::now() - start).count();
    }
    void sweep() {
        next = Time::max();
        used = 0;
        progress = false;
    }
    void arrival(Time when) { next = std::min(next, when); }
    void visit(pollfd hint) {
        ++attempts;
        if (hint.events == POLLIN)
            ++want_read;
        else if (hint.events == POLLOUT)
            ++want_write;
        else {
            progress = true;
            return;
        }
        if (hint.fd < 0)
            progress = true; // OpenSSL already has application data.
        else
            fds.at(used++) = hint;
    }
    Ns budget(Policy policy, Time now) const {
        if (progress || (policy != both && policy != (used ? replies : idle)) ||
            next <= now + guard)
            return Ns::zero();
        return std::min(limit, Ns(next - (now + guard)));
    }
    void wait(Policy policy) {
#ifdef __linux__
        if (policy == spin || progress)
            return;
        auto before = Clock::now();
        Ns duration = budget(policy, before);
        if (!duration.count())
            return;
        timespec timeout{0, static_cast<long>(duration.count())};
        int rc = ::ppoll(fds.data(), used, &timeout, nullptr);
        int error = errno;
        auto after = Clock::now();
        ++(used ? reply_waits : idle_waits);
        if (rc > 0)
            ++ready; // Includes hangup/error. Let TLS handle it on the next sweep.
        else if (!rc)
            ++timeouts;
        else if (error == EINTR)
            ++interrupts;
        else
            throw std::runtime_error("TLS readiness wait failed");
        int64_t elapsed = Ns(after - before).count();
        wait_ns += elapsed;
        max_wait_ns = std::max(max_wait_ns, elapsed);
        if (after > next) {
            ++late_wakes;
            max_late_ns = std::max<int64_t>(max_late_ns, Ns(after - next).count());
        }
#else
        (void)policy;
        throw std::runtime_error("TLS readiness comparison requires Linux");
#endif
    }
    void publish(std::ostream& out, int w) const {
        out << " cpu_ns" << w << '=' << cpu_ns << " wall_ns" << w << '=' << wall_ns
            << " attempts" << w << '=' << attempts << " want_read" << w << '=' << want_read
            << " want_write" << w << '=' << want_write << " idle_waits" << w << '=' << idle_waits
            << " reply_waits" << w << '=' << reply_waits << " ready" << w << '=' << ready
            << " timeouts" << w << '=' << timeouts << " interrupts" << w << '=' << interrupts
            << " wait_ns" << w << '=' << wait_ns << " max_wait_ns" << w << '=' << max_wait_ns
            << " late_wakes" << w << '=' << late_wakes << " max_late_ns" << w << '=' << max_late_ns;
    }
};
} // namespace bench::live
