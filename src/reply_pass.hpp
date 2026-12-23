// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <stdexcept>
#include <string_view>

namespace tower {

// The control pays for the same per-turn measurements, without the scan.
enum class ReplyPass { disabled, control, scan, collect, send };

inline ReplyPass reply_pass(std::string_view mode) {
    if (mode == "control") return ReplyPass::control;
    if (mode == "scan") return ReplyPass::scan;
    if (mode == "collect") return ReplyPass::collect;
    if (mode == "send") return ReplyPass::send;
    throw std::invalid_argument("--trace-reply-pass expects control, scan, collect or send");
}

struct ReplyTurn {
    using Clock = std::chrono::steady_clock;
    uint64_t visits = 0, checks = 0, local = 0, remote = 0, deferred = 0;
    uint64_t sends = 0, partial = 0, failed = 0;
    uint64_t pass_ns = 0, ready_ns = 0, send_ns = 0;

    static uint64_t ns(Clock::duration elapsed) {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count();
    }
};

struct ReplyTotals : ReplyTurn {
    uint64_t turns = 0, max_ns = 0, gap_ns = 0, slow = 0, depth = 0;
};

// One producer per socket owner. Publish complete turns without holding
// any lock across future checks, TLS, polling or INFO formatting.
class ReplyPassLog {
    std::mutex mutex;
    ReplyTotals totals;

  public:
    void record(const ReplyTurn& turn, uint64_t gap, uint64_t depth) {
        std::lock_guard lock(mutex);
        auto& t = totals;
        ++t.turns;
        t.visits += turn.visits;
        t.checks += turn.checks;
        t.local += turn.local;
        t.remote += turn.remote;
        t.deferred += turn.deferred;
        t.sends += turn.sends;
        t.partial += turn.partial;
        t.failed += turn.failed;
        t.pass_ns += turn.pass_ns;
        t.ready_ns += turn.ready_ns;
        t.send_ns += turn.send_ns;
        t.max_ns = std::max(t.max_ns, turn.pass_ns);
        t.gap_ns = std::max(t.gap_ns, gap);
        t.slow += gap >= 250'000;
        t.depth = std::max(t.depth, depth);
    }

    ReplyTotals sample() {
        std::lock_guard lock(mutex);
        return totals;
    }
};
} // namespace tower
