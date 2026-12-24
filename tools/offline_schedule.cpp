// SPDX-License-Identifier: BUSL-1.1
// A schedule cross-check, without an index, per-ID allocation or SSD traffic.
#include "offline_schedule.hpp"
#include <future>
#include <iostream>
#include <vector>

using namespace bench::live;

struct Counts {
    uint64_t keys = 0, changed = 0, sets = 0, expired = 0, sum = 0;
};

static uint64_t number(std::string_view arg, uint64_t maximum) {
    uint64_t n;
    auto end = arg.data() + arg.size();
    auto [p, ec] = std::from_chars(arg.data(), end, n);
    if (ec != std::errc{} || p != end || !n || n > maximum)
        throw std::invalid_argument("invalid schedule size");
    return n;
}

int main(int argc, char** argv) try {
    if (argc != 4)
        throw std::invalid_argument("offline_schedule COUNT COMMANDS WORKERS");
    const auto count = number(argv[1], limit);
    const auto commands = number(argv[2], 604800ULL * 10000000);
    const auto workers = number(argv[3], 64);
    if (commands % 20 || count % 20)
        throw std::invalid_argument("expected complete rounds");
    Schedule forward(limit - count, count);
    OfflineSchedule reverse(limit - count, count);
    auto begin = std::chrono::steady_clock::now();
    std::vector<std::future<Counts>> tasks;
    for (uint64_t i = 0; i < workers; ++i) {
        tasks.push_back(std::async(std::launch::async, [&, i] {
            Counts c;
            for (auto n = i * count / workers; n < (i+1) * count / workers; ++n) {
                // Use the existing online checker in forward permutation
                // order. The offline reader sees only the resulting key.
                auto expected = forward.recovered(n, commands, {}, false);
                auto v = reverse.version(expected.offset, commands);
                if (v != expected.version || v > commands)
                    throw std::runtime_error("wrong final version");
                ++c.keys;
                c.sets += expected.visits;
                c.changed += v != 0;
                c.expired += v && bench::mixed::timed(v-1);
                c.sum += v;
            }
            return c;
        }));
    }
    Counts total;
    for (auto& task : tasks) {
        auto c = task.get();
        total.keys += c.keys;
        total.sets += c.sets;
        total.changed += c.changed;
        total.expired += c.expired;
        total.sum += c.sum;
    }
    if (total.keys != count || total.sets != commands / 20 * 3)
        throw std::runtime_error("incomplete schedule");
    auto elapsed = std::chrono::steady_clock::now() - begin;
    std::cout << "{\"count\":" << total.keys << ",\"commands\":" << commands
              << ",\"workers\":" << workers << ",\"sets\":" << total.sets
              << ",\"changed\":" << total.changed << ",\"expired\":" << total.expired
              << ",\"version_sum\":" << total.sum << ",\"elapsed_ns\":"
              << std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count() << "}\n";
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
