// SPDX-License-Identifier: BUSL-1.1
// Project a half-open interval of the capacity schedule onto the server's
// owners. A round is 20 requests. Only visits to distinct written IDs are
// hashed, even when an interval spans many complete overwrites.
#include "live_schedule.hpp"
#include "store.hpp"
#include <algorithm>
#include <iostream>
#include <thread>
#include <vector>

namespace {
using bench::live::Schedule;
struct Counts {
    uint64_t sets = 0, changed = 0;
    int64_t expired_delta = 0;
};
using Owners = std::vector<Counts>;

uint64_t number(std::string_view text) {
    uint64_t n;
    const auto end = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), end, n);
    if (parsed.ec != std::errc{} || parsed.ptr != end)
        throw std::invalid_argument("expected unsigned integer");
    return n;
}

void replay(const Schedule& schedule, uint64_t first_round, uint64_t end_round,
            size_t worker, size_t workers, Owners& counts) {
    for (uint64_t lane = 0; lane < 20; ++lane) {
        const auto begin = Schedule::prior(lane, first_round);
        const auto end = Schedule::prior(lane, end_round);
        const auto distinct = std::min(end - begin, schedule.width);
        const auto stop = begin + distinct * (worker + 1) / workers;
        for (auto i = begin + distinct * worker / workers; i < stop; ++i) {
            const auto id = schedule.first + schedule.offset(lane, i % schedule.width);
            char key[8];
            for (int j = 0; j < 8; ++j)
                key[j] = char(id >> (8 * j));
            auto& out = counts[tower::owner_for({key, sizeof(key)}, counts.size())];
            const auto repeats = (end - 1 - i) / schedule.width;
            out.sets += 1 + repeats;
            // Only the last visit determines the state after all TTLs
            // have elapsed. Undo any deadline from before this interval.
            const auto timed = [lane](uint64_t ordinal) {
                return bench::mixed::timed(Schedule::write_round(lane, ordinal) * 20 + lane);
            };
            out.expired_delta += timed(i + repeats * schedule.width);
            if (i >= schedule.width)
                out.expired_delta -= timed(i - schedule.width);
            else
                ++out.changed;
        }
    }
}
} // namespace

int main(int argc, char** argv) try {
    if (argc != 7)
        throw std::invalid_argument("churn_routes FIRST COUNT WORKERS OWNERS FIRST_ROUND END_ROUND");
    const Schedule schedule(number(argv[1]), number(argv[2]));
    const auto workers = number(argv[3]), owners = number(argv[4]);
    const auto begin = number(argv[5]), end = number(argv[6]);
    if (!workers || workers > 128 || !owners || owners > 64 || begin >= end || end > 604800ULL * 10000000 / 20)
        throw std::invalid_argument("invalid replay geometry");
    std::vector<Owners> partial(workers, Owners(owners));
    std::vector<std::jthread> pool;
    for (size_t w = 0; w < workers; ++w)
        pool.emplace_back([&, w] { replay(schedule, begin, end, w, workers, partial[w]); });
    pool.clear();
    std::cout << '[';
    for (size_t i = 0; i < owners; ++i) {
        Counts total;
        for (const auto& row : partial) {
            total.sets += row[i].sets;
            total.changed += row[i].changed;
            total.expired_delta += row[i].expired_delta;
        }
        std::cout << (i ? "," : "") << "{\"sets\":" << total.sets << ",\"changed\":" << total.changed
                  << ",\"expired_delta\":" << total.expired_delta << '}';
    }
    std::cout << "]\n";
    return std::cout ? 0 : 1;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 2;
}
