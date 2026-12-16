// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "histogram.hpp"
#include <chrono>
#include <string>

namespace tower {
// The socket thread starts the trace. The worker publishes the remaining
// timestamps through the same future that delivers the reply.
struct ReadTrace {
    using Clock = std::chrono::steady_clock;
    Clock::time_point submitted = Clock::now(), started{}, executed{}, published{};
    uint64_t storage_ns = 0;
};

struct ReadProfile {
    struct Stage {
        Histogram samples;
        uint64_t slow_sum = 0;
        void add(uint64_t ns, bool slow) {
            samples.add(ns);
            if (slow)
                slow_sum += ns;
        }
    };
    Stage queue, storage, execution, batch, pickup, total;
    uint64_t slow_count = 0, storage_over_budget = 0;

    void record(const ReadTrace& trace, ReadTrace::Clock::time_point end) {
        auto ns = [](auto d) {
            return uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(d).count());
        };
        auto elapsed = ns(end - trace.submitted);
        auto work = ns(trace.executed - trace.started);
        constexpr uint64_t threshold = 250000;
        bool slow = elapsed >= threshold;
        slow_count += slow;
        storage_over_budget += trace.storage_ns >= threshold;
        queue.add(ns(trace.started - trace.submitted), slow);
        storage.add(trace.storage_ns, slow);
        execution.add(work - trace.storage_ns, slow);
        batch.add(ns(trace.published - trace.executed), slow);
        pickup.add(ns(end - trace.published), slow);
        total.add(elapsed, slow);
    }
    template <class Emit> void report(Emit field) const {
        field("get_samples", total.samples.count);
        field("get_slow_count", slow_count);
        field("get_storage_over_budget", storage_over_budget);
        auto emit = [&](std::string prefix, const Stage& stage) {
            field(prefix + "_sum_ns", stage.samples.sum);
            field(prefix + "_slow_sum_ns", stage.slow_sum);
            field(prefix + "_p50_ns", stage.samples.percentile(5000));
            field(prefix + "_p99_ns", stage.samples.percentile(9900));
            field(prefix + "_p999_ns", stage.samples.percentile(9990));
        };
        emit("get_queue", queue);
        emit("get_storage", storage);
        emit("get_execution", execution);
        emit("get_batch", batch);
        emit("get_pickup", pickup);
        emit("get_total", total);
    }
};
} // namespace tower
