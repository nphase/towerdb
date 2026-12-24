// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "owner_watch.hpp"
#include <array>
#include <atomic>
#include <cstdint>
#include <string>

namespace tower {
// One qpair writer. INFO can read from another owner while I/O progresses.
// Derive nested counts from a single read of each disjoint bucket.
class NvmeStats {
  public:
    static constexpr size_t tickets = 80;
  private:
    using Value = std::atomic<uint64_t>;
    static constexpr auto relaxed = std::memory_order_relaxed;
    static constexpr uint64_t slow = OwnerWatch::threshold;
    static constexpr uint64_t late = OwnerWatch::budget;
    struct Counts {
        Value fast{}, late_only{}, late_gap{}, slow_only{}, slow_gap{};
        Value total{}, maximum{};
        // Stable ticket slots, independent of completion order. Each
        // atomic holds a start time until release, including in submit.
        std::array<Value, tickets> starts{};
        static void add(Value& counter, uint64_t amount) {
            counter.store(counter.load(relaxed) + amount, relaxed);
        }
        void record(uint64_t elapsed, uint64_t gap) {
            auto& counter = elapsed < late ? fast :
                            elapsed < slow ? (gap < late ? late_only : late_gap) :
                                             (gap < late ? slow_only : slow_gap);
            add(counter, 1);
            add(total, elapsed);
            if (elapsed > maximum.load(relaxed))
                maximum.store(elapsed, relaxed);
        }
        template<class Field>
        void report(const std::string& prefix, uint64_t now, Field& field) const {
            const auto long_gap = slow_gap.load(relaxed);
            const auto long_count = slow_only.load(relaxed) + long_gap;
            const auto gap = late_gap.load(relaxed);
            const auto delayed = late_only.load(relaxed) + gap + long_count;
            field(prefix + "commands", fast.load(relaxed) + delayed);
            field(prefix + "late", delayed);
            field(prefix + "late_gap", gap + long_gap);
            field(prefix + "slow", long_count);
            field(prefix + "slow_gap", long_gap);
            field(prefix + "total_ns", total.load(relaxed));
            field(prefix + "max_ns", maximum.load(relaxed));
            uint64_t pending = 0, oldest = now;
            for (const auto& slot : starts) {
                if (auto start = slot.load(relaxed)) {
                    ++pending;
                    if (start < oldest)
                        oldest = start;
                }
            }
            field(prefix + "pending", pending);
            field(prefix + "oldest_ns", now - oldest);
        }
    };
    std::array<Counts, 4> counts{};
    Counts& kind(char op, bool descriptor) {
        return counts[op == 'R' ? 0 : op == 'F' ? 3 : descriptor ? 2 : 1];
    }

  public:
    void mark(char op, bool descriptor, size_t slot, uint64_t start) {
        kind(op, descriptor).starts[slot].store(start, relaxed);
    }
    void record(char op, bool descriptor, uint64_t elapsed, uint64_t gap) {
        kind(op, descriptor).record(elapsed, gap);
    }
    template<class Field>
    void report(const std::string& prefix, uint64_t now, Field&& field) const {
        constexpr const char* names[] = {"nvme_read_", "nvme_data_", "nvme_descriptor_", "nvme_flush_"};
        for (size_t i = 0; i < counts.size(); ++i)
            counts[i].report(prefix + names[i], now, field);
    }
};
} // namespace tower
