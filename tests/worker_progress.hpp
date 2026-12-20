// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "scratch.hpp"
#include <ctime>

namespace tower::scratch {
// Record only unusually long steps. Visits to a single socket can be
// separated by work on all nine other sockets on this client thread.
struct WorkerLog {
#ifdef TOWER_POLL_STEPS
    static constexpr uint64_t threshold = 250'000;
#else
    static constexpr uint64_t threshold = 1'000'000;
#endif
    static constexpr uint64_t capacity = 65536;
    struct Event {
        uint64_t kind, slot, begin, end, cpu_upper;
    };
    struct Worker {
        uint64_t first, last, marks, count;
        Event events[capacity];
    };
    Worker threads[2];
    uint64_t gap_end[trace_limit]; // schedule-relative, just like the client file
};
static_assert(sizeof(WorkerLog) == 8*(2*(4+5*WorkerLog::capacity)+trace_limit));

class WorkerProgress {
    WorkerLog::Worker* sink;
    uint64_t prior_cpu = 0, sampled_cpu = 0, refreshed = 0;
    uint64_t previous_slot = 0, previous_kind = 0;
    static uint64_t cpu() {
        timespec t{};
        if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t))
            throw std::runtime_error("worker CPU clock failed");
        return uint64_t(t.tv_sec)*1'000'000'000 + t.tv_nsec;
    }

  public:
    explicit WorkerProgress(WorkerLog::Worker* output) : sink(output) {
        if (sink)
            prior_cpu = sampled_cpu = cpu();
    }
    void mark(uint64_t at, size_t slot, char kind) {
        if (!sink)
            return;
        auto& w = *sink;
        if (!w.marks)
            w.first = at;
        const bool slow = w.marks && at-w.last >= WorkerLog::threshold;
        // A CPU sample taken after the previous mark could miss a pause
        // inside that call. Use an older sample that preceded the mark.
        auto before = prior_cpu;
        prior_cpu = sampled_cpu;
        if (slow || at-refreshed >= 100'000) {
            sampled_cpu = cpu();
            refreshed = at;
        }
        if (slow) {
            if (w.count >= WorkerLog::capacity)
                throw std::runtime_error("worker recording overflow");
            w.events[w.count++] = {previous_kind, previous_slot, w.last, at, sampled_cpu-before};
        }
        ++w.marks;
        w.last = at;
        previous_slot = slot;
        previous_kind = kind;
    }
};
} // namespace tower::scratch
