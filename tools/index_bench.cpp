// SPDX-License-Identifier: BUSL-1.1
#include "histogram.hpp"
#include "index.hpp"
#include <charconv>
#include <chrono>
#include <iostream>
#include <memory>
#include <random>
#include <string_view>
#include <thread>

using namespace tower;
using Clock = std::chrono::steady_clock;
struct Stats {
    Histogram ns, probes;
};
struct Results {
    Stats stats[4];
    size_t bytes = 0;
};
uint64_t mix(uint64_t x) {
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}

void run(Results& out, Layout layout, size_t part, size_t n, size_t ops) {
    Index index(n, layout);
    out.bytes += index.bytes();
    const uint64_t base = part * n;
    auto find = [&](uint64_t id) {
        return index.find(mix(id), [=](uint64_t addr) { return addr == id + 2; });
    };
    for (size_t i = 0; i < n; ++i) {
        const auto id = base + i;
        index.set(find(id), id + 2);
    }
    std::mt19937_64 rng(42 + part);
    // The churn phase replaces a fresh prefix with IDs in a disjoint range.
    constexpr uint64_t replacement = 1ULL << 60, absent = 1ULL << 61;
    size_t next = 0;
    for (size_t phase = 0; phase < 4; ++phase) {
        auto& stats = out.stats[phase];
        for (size_t j = 0; j < ops; ++j) {
            const bool write = rng() % 100 < 15;
            const bool hot = phase == 2 && rng() % 100 < 90;
            const size_t i = hot ? (rng() % ((n + 99) / 100)) * 100 : rng() % n;
            const bool miss = phase == 1 && !write && rng() % 2;
            const bool churn = phase == 3 && write;
            const size_t local = churn ? next : i;
            const auto id = base + local + (miss ? absent : (local < next ? replacement : 0));
            const auto start = Clock::now();
            auto p = find(id);
            if (p.found == miss)
                throw std::logic_error("lookup mismatch");
            size_t probes = p.probes;
            if (churn) {
                index.erase(p);
                auto q = find(id + replacement);
                if (q.found)
                    throw std::logic_error("duplicate");
                index.set(q, id + replacement + 2);
                probes += q.probes;
                ++next;
            } else if (write)
                index.set(p, id + 2);
            const auto elapsed = Clock::now() - start;
            stats.ns.add(std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
            stats.probes.add(probes);
        }
    }
    for (size_t i = 0; i < next; ++i) {
        if (find(base + i).found || !find(base + i + replacement).found)
            throw std::logic_error("churn verification failed");
    }
}

size_t parse(std::string_view s) {
    size_t n = 0;
    auto end = s.data() + s.size();
    auto r = std::from_chars(s.data(), end, n);
    if (!n || r.ec != std::errc{} || r.ptr != end || n > 100000000000ULL)
        throw std::invalid_argument("expected integer in 1..100000000000");
    return n;
}

int main(int argc, char** argv) try {
    size_t keys = argc > 1 ? parse(argv[1]) : 1000000;
    size_t parts = argc > 2 ? parse(argv[2]) : 4;
    size_t ops = argc > 3 ? parse(argv[3]) : 100000;
    size_t workers = argc > 4 ? parse(argv[4]) : 1;
    if (argc > 5 || keys % parts || ops > keys / parts || workers > parts || workers > 64)
        throw std::invalid_argument(
            "need equal partitions, ops <= keys/partition, workers <= min(64, partitions)");
    std::cout << "layout,phase,keys,parts,workers,slot_bytes,samples,p50_ns,p99_ns,p999_ns,p9999_"
                 "ns,max_ns,p50_slots,p99_slots,max_slots\n";
    for (auto layout : {Layout::linear, Layout::bucket4}) {
        auto results = std::make_unique<Results[]>(workers);
        std::vector<std::jthread> pool;
        for (size_t w = 0; w < workers; ++w)
            pool.emplace_back([&, w] {
                for (size_t p = w; p < parts; p += workers)
                    run(results[w], layout, p, keys / parts, ops);
            });
        pool.clear();
        const char* names[] = {"uniform", "miss", "hot", "churn"};
        for (size_t i = 0; i < 4; ++i) {
            auto total = std::make_unique<Stats>();
            size_t bytes = 0;
            for (size_t w = 0; w < workers; ++w) {
                total->ns.merge(results[w].stats[i].ns);
                total->probes.merge(results[w].stats[i].probes);
                bytes += results[w].bytes;
            }
            auto& t = total->ns;
            auto& p = total->probes;
            std::cout << (layout == Layout::linear ? "linear" : "bucket4") << ',' << names[i] << ','
                      << keys << ',' << parts << ',' << workers << ',' << bytes << ',' << t.count
                      << ',' << t.percentile(5000) << ',' << t.percentile(9900) << ','
                      << t.percentile(9990) << ',' << t.percentile(9999) << ',' << t.maximum << ','
                      << p.percentile(5000) << ',' << p.percentile(9900) << ',' << p.maximum
                      << std::endl;
        }
    }
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 2;
}
