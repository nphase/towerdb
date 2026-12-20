// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "socket_trace.hpp"
#include <array>
#include <atomic>

namespace tower::scratch {
// Confined to towerd_pulse and the local RAM target. Delay consumption of a
// successful asynchronous descriptor completion. The queue pair stays live.
struct DescriptorPulse {
    static constexpr unsigned rounds = 8, length = 79;
    static constexpr uint64_t second = 1000000000;
    struct Record {
        uint64_t origin, sequence, observed, delay, released;
    };
    static_assert(sizeof(Record) == 40);

    // The local test has one reactor per owner thread. On descriptor
    // polls it reports the active writer, group size or retired pages,
    // and current local queue depth. No keys or values are recorded.
    enum Role : uint64_t { any = 0, foreground = 1, cleanup = 2, expiry = 3 };
    struct Context {
        Role role;
        uint64_t units, queued;
    };
    static inline thread_local Context current{};
    struct Publication {
        Context context;
        uint64_t observed, released, flushed;
    };
    static_assert(sizeof(Publication) == 48);
    static constexpr unsigned capacity = 32768;
    struct Plan {
        SocketTrace<Record, 4 * length * rounds> log{"TOWER_PULSE_FD"};
        SocketTrace<Publication, 4 * capacity> publications{"TOWER_PULSE_CLASSES_FD"};
        unsigned target = any;
        // Test a time window once, without moving it to a later command.
        struct Interval {
            uint64_t start, stop;
        };
        bool timed = false;
        std::array<unsigned, 4> count{};
        std::array<std::array<Interval, rounds*length>, 4> windows{};
        std::atomic<uint64_t> origin{0};
        std::array<uint64_t, length> delays{};
        unsigned stride = 1, copies = 1;

        Plan() {
            const auto* raw = std::getenv("TOWER_PULSE_PLAN");
            if (!raw || log.samples().empty())
                throw std::invalid_argument("missing pulse plan");
            std::string_view text(raw);
            auto take = [&](auto& value) {
                auto p = text.data();
                auto end = p + text.size();
                auto r = std::from_chars(p, end, value);
                if (r.ec != std::errc{} || r.ptr == end || *r.ptr != ',')
                    throw std::invalid_argument("invalid pulse plan");
                text.remove_prefix(r.ptr - p + 1);
            };
            if (text.starts_with("timed,")) {
                timed = true;
                text.remove_prefix(6);
                if (publications.samples().empty())
                    throw std::invalid_argument("missing timed publication trace");
                for (unsigned owner = 0; owner < count.size(); ++owner) {
                    take(count[owner]);
                    if (count[owner] > windows[owner].size())
                        throw std::invalid_argument("too many descriptor intervals");
                    uint64_t last = 0;
                    for (unsigned i = 0; i < count[owner]; ++i) {
                        auto& interval = windows[owner][i];
                        take(interval.start);
                        take(interval.stop);
                        if (interval.start < last || interval.start >= interval.stop ||
                            interval.stop > rounds*second)
                            throw std::invalid_argument("invalid descriptor interval");
                        last = interval.stop;
                    }
                }
                if (!text.empty())
                    throw std::invalid_argument("extra descriptor intervals");
                return;
            }
            take(copies);
            take(stride);
            if ((stride != 1 && stride != 6) || (copies != 1 && copies != 2))
                throw std::invalid_argument("invalid pulse spacing");
            for (auto& ns : delays) {
                take(ns);
                if (ns > 4000000)
                    throw std::invalid_argument("invalid pulse duration");
            }
            if (!publications.samples().empty()) {
                take(target);
                if (target > cleanup || copies != 2 || stride != 1)
                    throw std::invalid_argument("invalid publication class");
            }
            if (!text.empty())
                throw std::invalid_argument("extra pulse durations");
        }
    };
    static Plan& schedule() {
        static Plan plan;
        return plan;
    }
    Plan& plan = schedule();
    Record* waiting = nullptr;
    Publication* active = nullptr;
    void flushed() {
        if (active) {
            active->flushed = stamp();
            active = nullptr;
        }
    }
    uint64_t sequence = 0;
    unsigned round = 0, index = 0, skip = 0;

    bool ready(size_t owner) {
        if (waiting) {
            auto now = stamp();
            if (now - waiting->observed < waiting->delay)
                return false;
            waiting->released = now;
            if (active)
                active->released = now;
            waiting = nullptr;
            return true;
        }
        auto publications = plan.publications.samples();
        if (round == rounds && publications.empty())
            return true;
        ++sequence;
        auto now = stamp();
        if (!publications.empty()) {
            if (active || current.role == any || owner >= 4 || sequence > capacity)
                throw std::logic_error("unexpected descriptor context");
            active = &publications[owner * capacity + sequence - 1];
            *active = {current, now, now, 0};
        }
        if (round == rounds)
            return true;
        auto origin = plan.origin.load();
        // Preload finishes below 3000 per owner. The first owner across
        // that mark arms all four. Confirm against the client clock later.
        if (!origin && sequence == 3000) {
            plan.origin.compare_exchange_strong(origin, now);
            origin = plan.origin.load();
        }
        if (!origin || now < origin + (round / plan.copies) * plan.copies * second)
            return true;
        if (plan.timed) {
            // Each owner sees the same clock origin but its own SSD trace.
            // If no descriptor completes during a window it has no effect.
            const auto dt = now-origin;
            const auto& windows = plan.windows[owner];
            while (index < plan.count[owner] && windows[index].stop <= dt)
                ++index;
            if (index == plan.count[owner] || dt < windows[index].start)
                return true;
            auto& row = plan.log.samples()[owner * rounds * length + index];
            row = {origin, sequence, now, windows[index].stop-dt, 0};
            ++index;
            active->released = 0;
            waiting = &row;
            return false;
        }
        if (plan.target && current.role != plan.target)
            return true;
        if (skip) {
            --skip;
            return true;
        }
        auto& row = plan.log.samples()[(owner * rounds + round) * length + index];
        row = {origin, sequence, now, plan.delays[index], 0};
        if (++index == length) {
            index = 0;
            ++round;
        }
        if (index || round % plan.copies) {
            skip = plan.stride - 1;
        }
        if (!row.delay) {
            row.released = now;
            return true;
        }
        if (active)
            active->released = 0;
        waiting = &row;
        return false;
    }
};
} // namespace tower::scratch
