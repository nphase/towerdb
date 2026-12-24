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

// Probe the largest supported socket sets after many wraps at the
// seven-day command limit. This tests arithmetic only, without any I/O.
static void interrupted_bounds(uint64_t sockets, uint64_t owners) {
    constexpr uint64_t rounds = 604800ULL * 10000000 / 20;
    // A nonzero first ID and a width not divisible by the group count.
    Schedule order(20, limit-20, owners);
    OfflineSchedule reverse(20, limit-20, owners);
    std::vector<uint64_t> prefix(sockets);
    for (uint64_t socket = 0; socket < sockets; ++socket) {
        auto lane = socket % 20;
        auto next = Schedule::prior(lane, rounds) - 1;
        // Pick a possible interruption just before this socket's final SET.
        while (order.group(lane, next % order.width, sockets/20) != socket/20) {
            if (next + 100000 < Schedule::prior(lane, rounds))
                throw std::logic_error("missing test socket");
            --next;
        }
        prefix[socket] = next;
    }
    for (uint64_t socket = 0; socket < sockets; ++socket) {
        auto lane = socket % 20, next = prefix[socket];
        auto key = order.offset(lane, next % order.width);
        auto attempted = Schedule::write_round(lane, next)*20 + lane + 1;
        auto previous = Schedule::write_round(lane, next-order.width)*20 + lane + 1;
        auto got = reverse.confirmed(key, prefix);
        if (got.offset != key || got.version != previous || got.visits != next/order.width ||
            !reverse.next_write(key, attempted, prefix) || reverse.next_write(key, previous, prefix) ||
            reverse.next_write((key+20) % (limit-20), attempted, prefix))
            throw std::logic_error("wrong interrupted version");
    }
}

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
    interrupted_bounds(500, 0);
    interrupted_bounds(480, 4);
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
