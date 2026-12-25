// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "poll_gaps.hpp"
#include "socket_trace.hpp"
#include <sys/resource.h>
#include <ctime>

namespace tower::testing {
// Diagnostic target only. The two resource samples surround the whole
// interval. A reused baseline can include part of an earlier turn.
struct alignas(64) GapCpu {
    struct Sample {
        uint64_t wall, cpu, voluntary, involuntary;
    };
    struct Row {
        uint64_t start, end;
        Sample before, after;
    };
    uint64_t count = 0;
    Sample baseline{};
    uint64_t reserved[3]{};
    Row rows[PollGaps::capacity];

    static Sample sample(uint64_t before = 0) {
        timespec t{};
        rusage usage{};
        if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t) || getrusage(RUSAGE_THREAD, &usage))
            throw std::runtime_error("cannot read owner resource counters");
        return {before ? before : scratch::stamp(), uint64_t(t.tv_sec)*1'000'000'000 + t.tv_nsec,
                uint64_t(usage.ru_nvcsw), uint64_t(usage.ru_nivcsw)};
    }

    uint64_t start(uint64_t now) {
        // Only re-read thread counters on the hot path once per 25 us.
        // Start the timed interval after the baseline, even on preemption.
        if (!baseline.wall || now-baseline.wall >= 25'000) {
            baseline = sample(now);
            return scratch::stamp();
        }
        return now;
    }

    void finish(const PollGaps& gaps) {
        if (gaps.count == count)
            return;
        auto end = sample();
        auto i = count;
        if (i >= std::size(rows) || gaps.count != i+1)
            throw std::runtime_error("unpaired owner CPU recording");
        const auto& row = gaps.rows[i];
        rows[i] = {row.start, row.end, baseline, end};
        std::atomic_ref(count).store(i+1, std::memory_order_release);
    }
};
static_assert(sizeof(GapCpu) == 64 + (80 << 17));
} // namespace tower::testing
