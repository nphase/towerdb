// SPDX-License-Identifier: BUSL-1.1
#include "reactor_media.hpp"
#include <numeric>

using namespace tower;
using namespace tower::testing;

namespace {
struct Manual {
    uint64_t& step;
    auto now() const {
        return ReadTrace::Clock::time_point{} + std::chrono::microseconds(100 * step);
    }
    uint64_t wall_ms() const { return 1000; }
    ReclaimTrace::Point point() const { return {now(), 0}; }
};
} // namespace

int main() {
    constexpr uint64_t tick = 100000;
    uint64_t step = 1;
    Manual clock{step};
    Media io;
    Engine db(io, 16, true, Engine::Format::ring);
    db.put({"a", "initial"});
    db.commit();
    BasicReactor<Manual> r(io, db, nullptr, "durable", 10, 4, true, true, clock, true, 2, true,
                           false, true, false, true);
    std::array<RequestSample, 3> samples{};
    RequestLog log(1, false, false, false, false, samples);
    ReplyTarget reader, writes[3];
    send(r, reader, {"GET", "a"});
    for (size_t i = 0; i < 3; ++i) {
        writes[i].request = log.start(i+1, 0, false, clock.now());
        send(r, writes[i], {"SET", std::string(1, 'a'+i), "new"});
    }
    require(r.waiting() == 3);
    for (++step; step <= 24; ++step) {
        r.advance();
        if (step < 12)
            require(writes[0].output.empty() && writes[1].output.empty());
    }
    require(!r.waiting() && !r.publishing() && r.joined_sets == 1 && io.sequence == "DFWFDFWF");
    for (size_t i = 0; i < 3; ++i) {
        require(writes[i].output == "+OK\r\n" && !samples[i].complete);
        log.sent(*writes[i].request, clock.now());
        auto& w = samples[i].wait;
        require(samples[i].complete == 1 && w.depth == i+1 && w.start == tick);
        require(w.ns[TurnClock::readers] == tick && w.ns[TurnClock::drained] == tick);
        require(w.ns[TurnClock::probe] == (i ? tick : 0));
        require(w.ns[TurnClock::group] == (i == 2 ? 8*tick : 0));
        require(w.ns[TurnClock::ack] == (i == 2 ? tick : 0));
        auto elapsed = std::accumulate(w.ns.begin(), w.ns.end(), uint64_t(0));
        require(elapsed == samples[i].issued-w.start && elapsed == tick*w.turns);
    }
    Engine reopened(io, 16, false, Engine::Format::ring);
    for (auto k : {"a", "b", "c"})
        require(reopened.get(k, 1000)->value == "new");
    try {
        r.enable_group_probes();
        require(false);
    } catch (const std::invalid_argument&) {
    }
}
