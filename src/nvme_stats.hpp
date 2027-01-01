// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "owner_watch.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <string>

namespace tower {
// One qpair writer. INFO can read from another owner while I/O progresses.
// Derive nested counts from a single read of each disjoint bucket.
class NvmeStats {
  public:
    static constexpr size_t tickets = 128;
    const bool phases;
    explicit NvmeStats(bool detailed = false) : phases(detailed) {}

    // Per command. A gap starts after submission or the preceding poll
    // returned. Time inside SPDK is never included in a gap here.
    struct Polls {
        uint64_t submitted = 0, outside = 0, longest = 0, longest_poll = 0;
        void enter(uint64_t at, uint64_t previous_return, uint64_t last, bool polled) {
            const auto ns = at - std::max(submitted, previous_return);
            outside += ns;
            longest = std::max(longest, ns);
            if (polled)
                longest_poll = std::max(longest_poll, previous_return - last);
        }
    };
  private:
    using Value = std::atomic<uint64_t>;
    static constexpr auto relaxed = std::memory_order_relaxed;
    static constexpr uint64_t slow = OwnerWatch::threshold;
    static constexpr uint64_t late = OwnerWatch::budget;
    static void add(Value& counter, uint64_t amount) {
        counter.store(counter.load(relaxed) + amount, relaxed);
    }
    struct Times {
        Value submit{}, outside{}, earlier{}, final_poll{}, checks{};
        void record(uint64_t submission, uint64_t gaps, uint64_t other, uint64_t last, uint64_t n) {
            add(submit, submission);
            add(outside, gaps);
            add(earlier, other);
            add(final_poll, last);
            add(checks, n);
        }
        template<class Field>
        void report(const std::string& prefix, Field& field) const {
            field(prefix + "submit_ns", submit.load(relaxed));
            field(prefix + "outside_ns", outside.load(relaxed));
            field(prefix + "prior_polls_ns", earlier.load(relaxed));
            field(prefix + "final_poll_ns", final_poll.load(relaxed));
            field(prefix + "checks", checks.load(relaxed));
        }
    };
    struct Counts {
        Value fast{}, late_only{}, late_gap{}, slow_only{}, slow_gap{};
        Value total{}, maximum{};
        // Stable ticket slots, independent of completion order. Each
        // atomic holds a start time until release, including in submit.
        std::array<Value, tickets> starts{};
        Times all, delayed;
        Value untimed{}, slow_outside_half{}, slow_prior_half{}, slow_final_half{}, slow_submit_half{};
        Value consumed{}, handoff{}, handoff_late{}, handoff_slow{}, handoff_max{};
        void split(uint64_t start, const Polls& p, uint64_t last, uint64_t end, uint64_t n) {
            // Keep callbacks without a normal submission and poll sequence
            // visible, without attributing fabricated times to their phases.
            if (!n || p.submitted < start || last < p.submitted || end < last ||
                p.outside > last - p.submitted || p.longest_poll > last - p.submitted - p.outside) {
                add(untimed, 1);
                return;
            }
            const auto pre = p.submitted - start, earlier = last - p.submitted - p.outside;
            const auto final = end - last, ns = end - start;
            all.record(pre, p.outside, earlier, final, n);
            if (ns >= slow) {
                delayed.record(pre, p.outside, earlier, final, n);
                // Strict majority makes the four categories disjoint.
                if (p.longest > ns / 2)
                    add(slow_outside_half, 1);
                if (p.longest_poll > ns / 2)
                    add(slow_prior_half, 1);
                if (final > ns / 2)
                    add(slow_final_half, 1);
                if (pre > ns / 2)
                    add(slow_submit_half, 1);
            }
        }
        void consume(uint64_t ns) {
            add(consumed, 1);
            add(handoff, ns);
            if (ns >= late)
                add(handoff_late, 1);
            if (ns >= slow)
                add(handoff_slow, 1);
            if (ns > handoff_max.load(relaxed))
                handoff_max.store(ns, relaxed);
        }
        template<class Field>
        void report_phases(const std::string& prefix, Field& field) const {
            all.report(prefix, field);
            delayed.report(prefix + "slow_", field);
            field(prefix + "untimed", untimed.load(relaxed));
            field(prefix + "slow_outside_half", slow_outside_half.load(relaxed));
            field(prefix + "slow_prior_half", slow_prior_half.load(relaxed));
            field(prefix + "slow_final_half", slow_final_half.load(relaxed));
            field(prefix + "slow_submit_half", slow_submit_half.load(relaxed));
            field(prefix + "consumed", consumed.load(relaxed));
            field(prefix + "handoff_ns", handoff.load(relaxed));
            field(prefix + "handoff_late", handoff_late.load(relaxed));
            field(prefix + "handoff_slow", handoff_slow.load(relaxed));
            field(prefix + "handoff_max_ns", handoff_max.load(relaxed));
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
    // The completion owns this sample. A new submission can reuse the
    // ticket immediately, before a reader inspects this completion.
    struct Handoff {
        Counts* counts = nullptr;
        uint64_t at = 0;
        void consume(uint64_t now) {
            if (counts) {
                counts->consume(now - at);
                counts = nullptr;
            }
        }
    };
    Handoff split(char op, bool descriptor, uint64_t start, const Polls& p,
                  uint64_t last, uint64_t end, uint64_t checks) {
        auto& counts = kind(op, descriptor);
        counts.split(start, p, last, end, checks);
        return {&counts, end};
    }
    void mark(char op, bool descriptor, size_t slot, uint64_t start) {
        kind(op, descriptor).starts[slot].store(start, relaxed);
    }
    void record(char op, bool descriptor, uint64_t elapsed, uint64_t gap) {
        kind(op, descriptor).record(elapsed, gap);
    }
    template<class Field>
    void report(const std::string& prefix, uint64_t now, Field&& field) const {
        constexpr const char* names[] = {"nvme_read_", "nvme_data_", "nvme_descriptor_", "nvme_flush_"};
        for (size_t i = 0; i < counts.size(); ++i) {
            counts[i].report(prefix + names[i], now, field);
            if (phases)
                counts[i].report_phases(prefix + names[i], field);
        }
    }
};
} // namespace tower
