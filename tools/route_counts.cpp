// SPDX-License-Identifier: BUSL-1.1
// Stream the resident_check ID space into the server's 16-bit partitions.
// Keep only per-thread histograms. No index or payload is allocated here.
#include "store.hpp"
#include <array>
#include <charconv>
#include <iostream>
#include <thread>
#include <vector>

using namespace tower;
namespace {
constexpr uint64_t limit = 100000000000ULL;
constexpr size_t partitions = 1U << 16;
struct Counts {
    std::array<uint64_t, partitions> bins{};
    uint64_t id_sum = 0, hash_sum = 0;
};

uint64_t number(View text) {
    uint64_t result;
    auto end = text.data() + text.size();
    auto parsed = std::from_chars(text.data(), end, result);
    if (parsed.ec != std::errc{} || parsed.ptr != end || result > limit)
        throw std::invalid_argument("invalid range");
    return result;
}
} // namespace

int main(int argc, char** argv) try {
    if (argc != 4)
        throw std::invalid_argument("route_counts FIRST COUNT WORKERS");
    const auto first = number(argv[1]), count = number(argv[2]), workers = number(argv[3]);
    if (!count || first + count > limit || !workers || workers > 128 || workers > count)
        throw std::invalid_argument("invalid partition geometry");
    std::vector<Counts> partial(workers);
    std::vector<std::jthread> pool;
    for (size_t w = 0; w < workers; ++w) {
        pool.emplace_back([&, w] {
            auto& out = partial[w];
            const auto stop = first + count * (w + 1) / workers;
            for (uint64_t id = first + count * w / workers; id < stop; ++id) {
                char key[8];
                for (int i = 0; i < 8; ++i)
                    key[i] = char(id >> (8 * i));
                auto h = hash_key({key, sizeof(key)});
                ++out.bins[h >> 48];
                out.id_sum += id;
                out.hash_sum += h;
            }
        });
    }
    pool.clear();
    auto& total = partial.front();
    for (size_t w = 1; w < workers; ++w) {
        for (size_t i = 0; i < partitions; ++i)
            total.bins[i] += partial[w].bins[i];
        total.id_sum += partial[w].id_sum;
        total.hash_sum += partial[w].hash_sum;
    }
    std::cout << "{\"first\":" << first << ",\"count\":" << count
              << ",\"workers\":" << workers << ",\"id_sum\":" << total.id_sum
              << ",\"hash_sum\":" << total.hash_sum << ",\"bins\":[";
    for (size_t i = 0; i < partitions; ++i)
        std::cout << (i ? "," : "") << (i && i % 64 == 0 ? "\n" : "") << total.bins[i];
    std::cout << "]}\n";
    return std::cout ? 0 : 1;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 2;
}
