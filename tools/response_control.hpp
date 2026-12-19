// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "histogram.hpp"
#include "latency_connection.hpp"
#include "mixed_records.hpp"
#include <array>
#include <chrono>
#include <thread>
#include <future>
#include <optional>
#include <sstream>
#include <vector>

namespace bench {
// Run only the GET slots of the first ten seconds. Same connections, request
// and bulk response lengths. SIZ has no key lookup, owner handoff or writes.
inline std::string response_control(auto& sockets, const auto& key, const auto& value) {
    using namespace std::chrono;
    using Clock = steady_clock;
    constexpr int lanes = mixed::clients, workers = 2, limit = 16000 * 10;
    struct Lane {
        int slot = 0;
        unsigned width = 0;
        Clock::time_point due, sent, previous;
        std::string request, reply;
        std::optional<Connection::Exchange> pending;
    };
    struct Counts {
        tower::Histogram elapsed, rtt;
        uint64_t late = 0;
    };
    std::vector<Counts> stats(4 * workers);
    auto start = Clock::now() + milliseconds(300);
    auto poll = [&](int worker) {
        std::array<Lane, lanes> state;
        auto prepare = [&](Lane& l, int slot) {
            while (slot < limit && mixed::churn_write(slot))
                slot += lanes;
            l.slot = slot;
            if (slot >= limit)
                return false;
            auto id = mixed::churn_key(slot, 58000);
            l.width = mixed::width(id);
            l.due = start + nanoseconds(62500LL * slot);
            l.request = "*2\r\n$3\r\nSIZ\r\n" + key(id);
            l.reply = value(id);
            return true;
        };
        int active = 0;
        for (int i = worker; i < lanes; i += workers)
            active += prepare(state[i], i);
        std::this_thread::sleep_until(start - milliseconds(1));
        while (active) {
            for (int i = worker; i < lanes; i += workers) {
                auto& l = state[i];
                if (l.slot >= limit)
                    continue;
                auto now = Clock::now();
                if (!l.pending) {
                    if (now < l.due)
                        continue;
                    l.previous = l.sent = now;
                    l.pending.emplace(l.request, l.reply, false, true, now);
                }
                auto previous = l.previous;
                l.previous = now;
                if (!sockets[i]->advance(*l.pending, now, previous))
                    continue;
                auto end = Clock::now();
                l.pending.reset();
                for (auto index : {l.width, 3u}) {
                    auto& c = stats[4 * worker + index];
                    c.elapsed.add(duration_cast<nanoseconds>(end - l.due).count());
                    c.rtt.add(duration_cast<nanoseconds>(end - l.sent).count());
                    c.late += end - l.due >= microseconds(250);
                }
                if (!prepare(l, l.slot + lanes))
                    --active;
            }
        }
    };
    auto other = std::async(std::launch::async, poll, 1);
    poll(0);
    other.get();
    std::ostringstream result;
    result << "SIZ seconds=10";
    for (unsigned i = 0; i < 4; ++i) {
        auto& c = stats[i];
        c.elapsed.merge(stats[i+4].elapsed);
        c.rtt.merge(stats[i+4].rtt);
        auto prefix = i == 3 ? std::string{} : std::to_string(mixed::value_sizes[i]) + "_";
        result << ' ' << prefix << "samples=" << c.elapsed.count
               << ' ' << prefix << "p99_ns=" << c.elapsed.percentile(9900)
               << ' ' << prefix << "rtt_p99_ns=" << c.rtt.percentile(9900)
               << ' ' << prefix << "late=" << c.late + stats[i+4].late;
    }
    return result.str() + "\n";
}
} // namespace bench
