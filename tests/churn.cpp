// SPDX-License-Identifier: BUSL-1.1
#include "../tools/latency_connection.hpp"
#include "../tools/mixed_records.hpp"

using namespace std::chrono_literals;
using bench::mixed::State;

void require(bool ok) {
    if (!ok)
        throw std::runtime_error("invalid churn measurement");
}

void reject(auto fn) {
    try {
        fn();
    } catch (const std::runtime_error&) {
        return;
    }
    require(false);
}

int main() {
    // All byte boundaries, including after the common '$' prefix.
    constexpr std::string_view hit = "$3\r\nnew\r\n", nil = "$-1\r\n";
    for (auto frame : {hit, nil}) {
        for (size_t i = 1; i < frame.size(); ++i) {
            bench::Connection::Exchange e{{}, hit, false};
            e.may_miss = true;
            e.consume(frame.substr(0, i));
            require(!e.expected.empty());
            e.consume(frame.substr(i));
            require(e.expected.empty() && e.missed == (frame == nil));
        }
    }
    for (auto bad : {"$-2\r\n", "$-1\r\nx", "$3\r\nold\r\n", "-ERR\r\n", ""}) {
        bench::Connection::Exchange e{{}, hit, false};
        e.may_miss = true;
        reject([&] { e.consume(bad); });
    }
    reject([&] { bench::Connection::Exchange{{}, hit, false}.consume(nil); });

    State s;
    State::Time t{};
    reject([&] { s.check(true, t, t); });
    s.acknowledge(1, 100, t, t + 5ms);
    reject([&] { s.check(true, t + 90ms, t + 98ms); });
    require(!s.check(false, t + 90ms, t + 98ms));
    require(s.check(false, t + 98ms, t + 99ms));
    reject([&] { s.check(false, t + 106ms, t + 107ms); });
    require(s.check(true, t + 101ms, t + 102ms));
    reject([&] { s.check(false, t + 103ms, t + 104ms); });
    require(!s.check(true, t + 104ms, t + 105ms));
    s.acknowledge(6, 0, t + 110ms, t + 111ms);
    require(s.version == 6 && !s.check(false, t + 1s, t + 2s));
    reject([&] { s.check(true, t + 2s, t + 3s); });
}
