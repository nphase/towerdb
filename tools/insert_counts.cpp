// SPDX-License-Identifier: BUSL-1.1
// Reproduce the checkpointed live_capacity.py MSETNX grouping without
// allocating an index or generating the 8 KiB values.
#include "store.hpp"
#include <algorithm>
#include <array>
#include <charconv>
#include <iostream>
#include <thread>
#include <vector>

namespace {
constexpr uint64_t limit = 100000000000ULL;
constexpr size_t width = 7, batch = 16;
using Groups = std::array<uint64_t, width>;
struct Totals {
    uint64_t id_sum = 0, hash_sum = 0;
    std::array<Groups, 64> groups{};
};

uint64_t number(tower::View text, uint64_t low, uint64_t high) {
    uint64_t n;
    const char* end = text.data() + text.size();
    auto r = std::from_chars(text.data(), end, n);
    if (r.ec != std::errc{} || r.ptr != end || n < low || n > high)
        throw std::invalid_argument("invalid insert plan");
    return n;
}
} // namespace

int main(int argc, char** argv) try {
    if (argc != 7)
        throw std::invalid_argument("insert_counts FIRST COUNT OWNERS LOAD_WORKERS CHECKPOINT_KEYS THREADS");
    const auto first = number(argv[1], 0, limit-1), count = number(argv[2], 1, limit-first);
    const auto owners = number(argv[3], 1, 64), workers = number(argv[4], 1, 64);
    const auto step = number(argv[5], 1, 1 << 20);
    const auto chunks = (count + step - 1) / step;
    const auto threads = std::min(number(argv[6], 1, 128), chunks);
    std::vector<Totals> partial(threads);
    std::vector<std::jthread> pool;
    for (size_t t = 0; t < threads; ++t) {
        pool.emplace_back([&, t] {
            auto& out = partial[t];
            // No command spans workers, checkpoints or owners. A thread
            // owns whole checkpoints, independently of loader parallelism.
            std::array<uint32_t, 64> keys;
            for (auto i = t; i < chunks; i += threads) {
                const auto start = first + i * step;
                const auto stop = std::min(first + count, start + step);
                for (size_t w = 0; w < workers && start + batch*w < stop; ++w) {
                    std::fill_n(keys.begin(), owners, 0);
                    for (auto b = start + batch*w; b < stop; b += batch*workers) {
                        const auto end = std::min(b + batch, stop);
                        for (auto id = b; id < end; ++id) {
                            char key[8];
                            for (size_t j = 0; j < 8; ++j)
                                key[j] = char(id >> (8*j));
                            auto h = tower::hash_key({key, sizeof(key)});
                            ++keys[(h >> 48) % owners];
                            out.id_sum += id;
                            out.hash_sum += h;
                        }
                    }
                    for (size_t j = 0; j < owners; ++j) {
                        out.groups[j].back() += keys[j] / width;
                        if (auto tail = keys[j] % width)
                            ++out.groups[j][tail-1];
                    }
                }
            }
        });
    }
    pool.clear();
    Totals total;
    for (const auto& thread : partial) {
        total.id_sum += thread.id_sum;
        total.hash_sum += thread.hash_sum;
        for (size_t i = 0; i < owners; ++i)
            for (size_t j = 0; j < width; ++j)
                total.groups[i][j] += thread.groups[i][j];
    }
    std::cout << "{\"first\":" << first << ",\"count\":" << count << ",\"owners\":" << owners
              << ",\"workers\":" << workers << ",\"checkpoint_keys\":" << step
              << ",\"threads\":" << threads << ",\"id_sum\":" << total.id_sum
              << ",\"hash_sum\":" << total.hash_sum << ",\"groups\":[";
    for (size_t i = 0; i < owners; ++i) {
        std::cout << (i ? ",\n[" : "[");
        for (size_t j = 0; j < width; ++j)
            std::cout << (j ? "," : "") << total.groups[i][j];
        std::cout << ']';
    }
    std::cout << "]}\n";
    return std::cout ? 0 : 1;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 2;
}
