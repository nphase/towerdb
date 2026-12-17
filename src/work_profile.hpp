// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <array>
#include <chrono>
#include <cstdint>
#include <cstddef>

namespace tower {
// One recorder per native reactor. Charge each nanosecond to the innermost
// scope, so a synchronous probe inside a forwarded command is counted once.
struct alignas(64) WorkProfile {
    using Clock = std::chrono::steady_clock;
    using Time = Clock::time_point;
    enum Part : size_t {
        other, sockets, inbox, progress, command, drain, maintenance,
        source_probe, shadow_probe, shadow_append, shadow_publish, parts
    };
    using Counters = std::array<uint64_t, parts>;
    struct Sample {
        Counters ns{}, calls{};
        uint64_t active_ns = 0, passes = 0;
    } sample, total;
    Time last{};
    Part part = other;
    bool running = false;
    static uint64_t ns(Time t) {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
    }
    void begin(Time now) {
        last = now;
        part = other;
        sample = {};
        running = true;
    }
    void change(Part next, Time now) {
        sample.ns[part] += ns(now) - ns(last);
        last = now;
        part = next;
    }
    void end(Time begin, Time now) {
        change(other, now);
        running = false;
        ++total.passes;
        total.active_ns += ns(now) - ns(begin);
        for (size_t i = 0; i < parts; ++i) {
            total.ns[i] += sample.ns[i];
            total.calls[i] += sample.calls[i];
        }
    }
    struct Scope {
        WorkProfile* log;
        Part previous = other;
        Scope(WorkProfile* profile, Part next) : log(profile && profile->running ? profile : nullptr) {
            if (log) {
                previous = log->part;
                log->change(next, Clock::now());
                ++log->sample.calls[next];
            }
        }
        Scope(const Scope&) = delete;
        Scope& operator=(const Scope&) = delete;
        ~Scope() {
            if (log)
                log->change(previous, Clock::now());
        }
    };
};
} // namespace tower
