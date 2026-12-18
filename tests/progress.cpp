// SPDX-License-Identifier: BUSL-1.1
#include "progress_trace.hpp"
#include <memory>
#include <sstream>

using tower::ProgressTrace;

void require(bool ok) {
    if (!ok)
        throw std::runtime_error("progress trace mismatch");
}

int main() {
    constexpr auto tick = ProgressTrace::quantum;
    for (size_t size : {size_t(0), size_t(-1)}) {
        try {
            ProgressTrace invalid(size);
            require(false);
        } catch (const std::invalid_argument&) {}
    }
    ProgressTrace trace(3);
    auto buffer = std::make_unique<tower::OwnerWatch::Buffer>();
    using tower::OwnerWatch;
    auto timeline = std::make_unique<OwnerWatch::Timeline>();
    OwnerWatch watch(buffer.get(), timeline.get());
    trace.owner_watch = &watch;
    auto* a = trace.issue('R', tick + 10);
    auto* b = trace.issue('F', tick + 20);
    trace.turn(tick + 30, 2, 0, 0);
    trace.poll_begin(tick + 40);
    b->finish(tick + 50);
    trace.poll_end(tick + 40, tick + 60);
    auto* c = trace.issue('W', tick + 70);
    trace.poll_begin(tick + 80);
    a->finish(tick + 90);
    trace.poll_end(tick + 80, tick + 100);
    // The W spans a complete empty window. Finishing the first active
    // request must preserve the moved ticket's poll count and start time.
    trace.poll_begin(3 * tick + 110);
    c->finish(3 * tick + 120);
    trace.poll_end(3 * tick + 110, 3 * tick + 130);
    trace.turn(3 * tick + 140, 1, 1, 3);
    require(buffer->count == 1 && !buffer->lost);
    auto& event = buffer->entries[0];
    require(event.kind == 'W' && event.start == tick + 70 && event.end == 3*tick + 120);
    require(event.cpu_or_checks == 2 && event.gap_end == 3*tick + 110 && event.gap == 2*tick + 30);
    auto& initial = timeline->seconds[0];
    require(initial.io[0].total == 1 && initial.io[2].total == 1 && !initial.io[0].late);
    require(initial.io[1].total == 1 && initial.io[1].late == 1 && initial.io[1].slow == 1 &&
            initial.io[1].wide_gap == 1);
    constexpr uint64_t sec = 1'000'000'000, budget = OwnerWatch::budget;
    watch.io('R', sec - budget, sec - 1, 0, sec - 1, budget - 1);
    watch.io('R', sec - budget, sec, 1, sec, budget / 2);
    watch.io('R', sec, sec + budget, 0, sec + budget, budget);
    auto& next = timeline->seconds[1];
    require(initial.io[0].total == 2 && !initial.io[0].late && next.tick == 1);
    require(next.io[0].total == 2 && next.io[0].late == 2 && next.io[0].wide_gap == 1 &&
            !next.io[0].slow && buffer->count == 1);
    for (char phase : {'A', 'I', 'P', 'S'}) {
        timeline->phase(phase, sec, budget - 1);
        timeline->phase(phase, sec, budget);
    }
    timeline->phase('S', sec, OwnerWatch::threshold);
    require(next.phases[0] == 1 && next.phases[1] == 1 && next.phases[2] == 1 &&
            next.phases[3] == 2 && next.slow_phases == 1);
    // Expired bins must never donate their counts to a later second.
    timeline->command('F', 513*sec, 1, 1);
    require(next.tick == 513 && !next.io[0].total && !next.phases[3] && !next.slow_phases &&
            next.io[2].total == 1 && initial.io[0].total == 2);
    buffer->count = std::size(buffer->entries);
    watch.io('R', 0, tick, 1, tick, tick);
    require(buffer->count == std::size(buffer->entries) && buffer->lost == 1);
    trace.owner_watch = nullptr;
    size_t visited = 0;
    trace.visit([&](auto& w) {
        if (visited++ == 0) {
            require(w.tick == 1 && w.turns == 1 && w.queued == 2 && w.inflight == 2);
            require(w.reads == 1 && w.flushes == 1 && !w.writes && w.polls == 2);
            require(w.io.ns == 80 && w.op == 'R' && w.checks == 2 && w.gap == 40);
        } else {
            require(w.tick == 3 && w.turns == 1 && w.poll.ns == 20 && w.writes == 1);
            require(w.io.ns == 2*tick + 50 && w.checks == 2 && w.gap == 2*tick + 30);
            require(w.loop.ns == 2*tick + 110 && w.groups == 1 && w.cleanings == 3);
        }
    });
    require(visited == 2);
    // Reuse every slot, then jump far enough to evict the entire history.
    for (uint64_t t = 4; t < 11; ++t) {
        std::array<ProgressTrace::Watch*, ProgressTrace::tickets> pending{};
        for (size_t j = 0; j < pending.size(); ++j)
            trace.issue('W', t*tick)->release();
        for (auto& ticket : pending)
            ticket = trace.issue('R', t*tick);
        try {
            trace.issue('W', t*tick);
            require(false);
        } catch (const std::logic_error&) {}
        trace.poll_begin(t*tick + 1);
        for (auto* ticket : pending)
            ticket->finish(t*tick + 2);
        trace.poll_end(t*tick + 1, t*tick + 3);
    }
    visited = 0;
    trace.visit([&](auto& w) {
        require(w.tick == 8 + visited++ && w.reads == 80 && !w.writes && w.inflight == 80 && w.polls == 1);
    });
    require(visited == 3);
    trace.turn(20*tick, 7, 5, 6);
    std::ostringstream out;
    trace.dump(out, 2);
    require(out.str() == "PROGRESS 2 20 1 0 7 0 0 0 0 4 3 200000000 169999860 0 0 - 0 0 0 0\n");
}
