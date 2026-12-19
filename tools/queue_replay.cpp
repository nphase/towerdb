// SPDX-License-Identifier: BUSL-1.1
// Reuse the live reporter with recorded 20-connection churn schedules.
#include "mixed_records.hpp"
#include "queue_origins.hpp"
#include <charconv>
#include <iostream>
#include <string_view>

int main(int argc, char** argv) try {
    if (argc != 4) {
        std::cerr << "queue_replay RATE SECONDS OUTPUT < client\n";
        return 2;
    }
    auto number = [](std::string_view input, int limit) {
        int n{};
        auto end = input.data() + input.size();
        auto [p, ec] = std::from_chars(input.data(), end, n);
        if (p != end || ec != std::errc{} || n <= 0 || n > limit)
            throw std::invalid_argument("invalid replay argument");
        return n;
    };
    const int rate = number(argv[1], 10000000), seconds = number(argv[2], 604800);
    constexpr int lanes = bench::mixed::clients;
    if (rate % lanes)
        return 2;
    const int64_t total = int64_t(rate) * seconds;
    bench::QueueOrigins recorder(argv[3], lanes);
    int64_t slot = 0;
    std::ios::sync_with_stdio(false);
    for (std::string line; std::getline(std::cin, line);) {
        if (!line.starts_with("CLIENT "))
            continue;
        std::istringstream input(line.substr(7));
        int64_t lane, seq, due, sent, finish;
        std::string op, extra;
        bool write = bench::mixed::churn_write(slot);
        if (slot >= total || !(input >> lane >> seq >> op >> due >> sent >> finish) || input >> extra ||
            lane != slot % lanes + 1 || seq != slot / lanes ||
            due != slot/rate * 1000000000 + slot%rate * 1000000000 / rate ||
            (write ? op != "SET" && op != "REFUSED" : op != "GET"))
            throw std::runtime_error("invalid client record at slot " + std::to_string(slot));
        recorder.add(lane - 1, slot, !write, op != "REFUSED", due, sent, finish);
        if (++slot % rate == 0)
            recorder.report(int(slot/rate));
    }
    if (std::cin.bad() || slot != total)
        throw std::runtime_error("incomplete replay");
    recorder.close();
} catch (const std::exception& e) {
    std::cerr << "queue_replay: " << e.what() << '\n';
    return 1;
}
