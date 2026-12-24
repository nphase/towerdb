// SPDX-License-Identifier: BUSL-1.1
// Stream every ID, counting the keys at each home of a chosen owner.
// No record addresses or payloads are stored. Only valid for a fresh
// population of distinct keys, before any deletion or relocation.
#include "store.hpp"
#include <atomic>
#include <charconv>
#include <iostream>
#include <optional>
#include <thread>

using namespace tower;
namespace {
constexpr uint64_t limit = 100'000'000'000;
uint64_t number(View text) {
    uint64_t n;
    auto end = text.data() + text.size();
    auto [ptr, ec] = std::from_chars(text.data(), end, n);
    if (ec != std::errc{} || ptr != end || n > limit)
        throw std::invalid_argument("bad profile geometry");
    return n;
}

struct Segments {
    // A segment of length k contributes one miss at each distance 1..k.
    uint64_t length = 0;
    std::vector<uint64_t> counts;
    void visit(bool end) {
        if (++length > 10'000'000)
            throw std::overflow_error("segment too large for profile");
        if (!end)
            return;
        if (length >= counts.size())
            counts.resize(length+1);
        ++counts[length];
        length = 0;
    }
    void print() const {
        if (length)
            throw std::logic_error("bad wrap");
        std::cout << "[";
        for (size_t i = 0; i < counts.size(); ++i)
            std::cout << (i ? "," : "") << counts[i];
        std::cout << "]";
    }
    void verify(std::vector<uint64_t> observed) const {
        observed.resize(std::max(observed.size(), counts.size()), 0);
        uint64_t remaining = 0;
        for (size_t i = observed.size(); i-- > 1;) {
            if (i < counts.size())
                remaining += counts[i];
            if (observed[i] != remaining)
                throw std::logic_error("probe histogram mismatch");
        }
    }
};
uint64_t hash_id(uint64_t id) {
    char key[8];
    for (int b = 0; b < 8; ++b)
        key[b] = char(id >> (8*b));
    return hash_key({key, sizeof key});
}
struct Range {
    uint64_t first, count, owners, owner, keys;
};
struct Profile {
    std::vector<uint8_t> bins;
    Layout layout;
    explicit Profile(size_t keys, Layout mode) : bins(Index::linear_slots(keys, mode)), layout(mode) {}
    bool add(uint64_t hash) {
        return std::atomic_ref<uint8_t>(bins[hash % bins.size()]).fetch_add(
            1, std::memory_order_relaxed) != UINT8_MAX;
    }
    void verify(Range r, uint64_t expected, const Segments& occupied, const Segments& crossed) const {
        Index index(r.keys, layout, (1ULL << 33) - 1);
        uint64_t probes = 0;
        for (auto id = r.first; id < r.first + r.count; ++id) {
            auto h = hash_id(id);
            if ((h >> 48) % r.owners == r.owner) {
                auto p = index.find(h, [](auto) { return false; });
                index.set(p, id+2);
                probes += p.probes;
            }
        }
        if (probes != expected)
            throw std::logic_error("different total insertion work");
        std::vector<uint64_t> full, bounded;
        auto add = [](auto& hist, size_t n) {
            if (n >= hist.size())
                hist.resize(n+1);
            ++hist[n];
        };
        for (size_t h = 0; h < bins.size(); ++h) {
            auto miss = [](auto) { return false; };
            add(full, index.find(h, miss).probes);
            add(bounded, index.lookup(h, miss).probes);
        }
        occupied.verify(full);
        crossed.verify(bounded);
    }
    void print(uint64_t expected, Range r) const {
        // Cut just after the first global minimum of arrivals minus
        // slots. No cluster can cross that empty slot, even at wrap.
        int64_t balance = 0, minimum = 0;
        size_t cut = 0;
        for (size_t i = 0; i < bins.size(); ++i) {
            balance += int(bins[i])-1;
            if (balance < minimum) {
                minimum = balance;
                cut = i+1;
            }
        }
        if (balance != int64_t(expected) - int64_t(bins.size()) || minimum >= 0)
            throw std::logic_error("bad home count");
        Segments occupied, crossed;
        uint64_t active = 0, total = 0, maximum = 0, saturated = 0, empty = 0;
        size_t i = cut;
        for (size_t j = 0; j < bins.size(); ++j) {
            if (i == bins.size())
                i = 0;
            active += bins[i++];
            empty += !active;
            occupied.visit(!active);
            if (active)
                --active;
            crossed.visit(!active);
            total += active;
            saturated += active >= (layout == Layout::word_linear ? 63u : 511u);
            maximum = std::max(maximum, active);
        }
        if (active || empty + expected != bins.size())
            throw std::logic_error("incorrect linear probe coverage");
        if (r.count <= 1'000'000)
            verify(r, expected + total, occupied, crossed);
        std::cout << "{\"slots\":" << bins.size() << ",\"probes\":" << expected + total
                  << ",\"max_crossing\":" << maximum << ",\"saturated\":" << saturated
                  << ",\"until_empty\":";
        occupied.print();
        std::cout << ",\"until_no_crossing\":";
        crossed.print();
        std::cout << "}";
    }
};
struct Counts {
    uint64_t n = 0, hash = 0, ids = 0;
    bool overflow = false;
};
}

int main(int argc, char** argv) try {
    const bool word = argc == 8 && View(argv[7]) == "word";
    if (argc != 7 && !word)
        throw std::invalid_argument("index_profile FIRST COUNT OWNERS OWNER KEYS WORKERS [word]");
    const auto first = number(argv[1]), count = number(argv[2]), owners = number(argv[3]),
               owner = number(argv[4]), keys = number(argv[5]), workers = number(argv[6]);
    if (!count || first + count > limit || !owners || owners > 64 || owner >= owners ||
        !keys || keys > count || !workers || workers > 128 || workers > count)
        throw std::invalid_argument("invalid profile range");
    Profile primary(keys, word ? Layout::word_linear : Layout::compact_linear);
    std::optional<Profile> dense;
    if (!word)
        dense.emplace(keys, Layout::dense_linear);
    std::vector<Counts> sums(workers);
    std::vector<std::jthread> pool;
    for (size_t w = 0; w < workers; ++w) {
        pool.emplace_back([&, w] {
            Counts sum;
            for (uint64_t id = first + count*w/workers; id < first + count*(w+1)/workers; ++id) {
                const auto h = hash_id(id);
                sum.hash += h;
                sum.ids += id;
                if ((h >> 48) % owners == owner) {
                    ++sum.n;
                    if (!primary.add(h) || (dense && !dense->add(h)))
                        sum.overflow = true;
                }
            }
            sums[w] = sum;
        });
    }
    pool.clear();
    Counts all;
    for (auto s : sums) {
        if (s.overflow)
            throw std::overflow_error("profile counter overflow");
        all.n += s.n;
        all.hash += s.hash;
        all.ids += s.ids;
    }
    if (!all.n || all.n > keys)
        throw std::invalid_argument("empty or over capacity");
    std::cout << "{\"first\":" << first << ",\"count\":" << count << ",\"workers\":" << workers
              << ",\"owner\":" << owner << ",\"owners\":" << owners << ",\"keys\":" << keys
              << ",\"routed\":" << all.n << ",\"id_sum\":" << all.ids << ",\"hash_sum\":" << all.hash
              << (word ? ",\"word\":" : ",\"compact\":");
    const Range range{first, count, owners, owner, keys};
    primary.print(all.n, range);
    if (dense) {
        std::cout << ",\"dense\":";
        dense->print(all.n, range);
    }
    std::cout << "}\n";
    return std::cout ? 0 : 1;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 2;
}
