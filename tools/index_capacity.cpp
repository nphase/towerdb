// SPDX-License-Identifier: BUSL-1.1
// Measure production circular indexes with the real partition rule.
// Locations encode synthetic record positions. No value store is allocated.
#include "record_location.hpp"
#include "store.hpp"
#include <exception>
#include <charconv>
#include <fstream>
#include <iostream>
#include <thread>

using namespace tower;

namespace {
constexpr uint64_t limit = 100'000'000'000;
uint64_t number(View text, uint64_t maximum = limit) {
    uint64_t v = 0;
    auto end = text.data() + text.size();
    auto result = std::from_chars(text.data(), end, v);
    if (result.ec != std::errc{} || result.ptr != end || v > maximum)
        throw std::invalid_argument("invalid index geometry");
    return v;
}
uint64_t hash_id(uint64_t id) {
    char key[8];
    for (int i = 0; i < 8; ++i)
        key[i] = char(id >> (8*i));
    return hash_key({key, sizeof key});
}
uint64_t kib(View name) {
    std::ifstream status("/proc/self/status");
    std::string line;
    while (std::getline(status, line))
        if (line.starts_with(name))
            return std::stoull(line.substr(name.size()));
    return 0;
}
struct Sample {
    uint64_t searches = 0, hits = 0, probes = 0, extra = 0, aliased = 0, maximum = 0;
    Index::Probe find(Index& index, uint64_t hash, uint64_t addr, bool present, bool read_only = false) {
        auto matches = [&](uint64_t candidate) {
            if (candidate == addr)
                return true;
            ++extra;
            return false;
        };
        auto before = extra;
        auto p = read_only ? index.lookup(hash, matches) : index.find(hash, matches);
        aliased += extra != before;
        if (p.found != present || (present && index.address(p) != addr))
            throw std::runtime_error("wrong location or membership");
        ++searches;
        hits += p.found;
        probes += p.probes;
        maximum = std::max<uint64_t>(maximum, p.probes);
        return p;
    }
};
} // namespace

int main(int argc, char** argv) try {
    const View mode = argc > 1 ? argv[1] : "";
    const bool packed = mode == "word-shared", word = packed || mode == "word";
    const bool sized = mode == "dense" || word;
    if (argc != (sized ? 7 : 6) || (!sized && mode != "compact" && mode != "standard"))
        throw std::invalid_argument("index_capacity standard|compact|dense|word|word-shared FIRST COUNT OWNERS WORKERS [SPAN_PAGES]");
    const auto layout = word ? Layout::word_linear : mode == "dense" ? Layout::dense_linear :
                        mode == "compact" ? Layout::compact_linear : Layout::counted_linear;
    const auto first = number(argv[2]), count = number(argv[3]);
    const auto owners = number(argv[4]), workers = number(argv[5]);
    const auto span = sized ? number(argv[6], max_bank_bytes / page) : max_bank_bytes / page;
    if (!count || first + count > limit || !owners || owners > 64 || !workers || workers > owners ||
        span < count*3)
        throw std::invalid_argument("invalid index geometry");
    std::vector<uint64_t> counts(owners);
    uint64_t hash_sum = 0;
    for (uint64_t id = first; id < first + count; ++id) {
        auto hash = hash_id(id);
        ++counts[(hash >> 48) % owners];
        hash_sum += hash;
    }
    const auto peak = *std::max_element(counts.begin(), counts.end());
    std::vector<Index> indexes;
    indexes.reserve(owners);
    uint64_t bytes = 0;
    for (size_t i = 0; i < owners; ++i) {
        indexes.emplace_back(peak, layout, span);
        bytes += indexes.back().bytes();
    }
    std::cout << "{\"index\":\"" << argv[1] << "\",\"first\":" << first << ",\"count\":" << count
              << ",\"workers\":" << workers << ",\"hash_sum\":" << hash_sum << ",\"bytes\":" << bytes
              << ",\"counts\":[";
    for (size_t i = 0; i < counts.size(); ++i)
        std::cout << (i ? "," : "") << counts[i];
    std::cout << "]";
    if (sized)
        std::cout << ",\"span\":" << span << ",\"tag_bits\":" << (mode == "word" ? 16 : indexes[0].tag_bits());
    std::cout << std::flush;

    // One worker owns each index. Recompute the routing on every worker
    // rather than allocate a second, per-ID map alongside the measured slots.
    auto phase = [&](View name, bool misses, bool changed_only, auto visit) {
        std::vector<Sample> results(workers);
        std::vector<std::exception_ptr> errors(workers);
        std::vector<std::jthread> pool;
        for (size_t w = 0; w < workers; ++w) {
            pool.emplace_back([&, w] {
                try {
                    Sample sample;
                    for (uint64_t i = 0; i < count; i += changed_only ? 8 : 1) {
                        const auto id = first+i;
                        const auto hash = hash_id(misses ? id + limit : id);
                        const auto owner = (hash >> 48) % owners;
                        if (owner % workers == w)
                            visit(sample, indexes[owner], hash, id, i % 8 == 0);
                    }
                    results[w] = sample;
                } catch (...) {
                    errors[w] = std::current_exception();
                }
            });
        }
        pool.clear();
        for (auto error : errors)
            if (error)
                std::rethrow_exception(error);
        Sample s;
        for (auto& worker : results) {
            s.searches += worker.searches;
            s.hits += worker.hits;
            s.probes += worker.probes;
            s.extra += worker.extra;
            s.aliased += worker.aliased;
            s.maximum = std::max(s.maximum, worker.maximum);
        }
        uint64_t deleted = 0;
        for (auto& index : indexes)
            deleted += index.deleted();
        std::cout << ",\"" << name << "\":{\"searches\":" << s.searches << ",\"hits\":" << s.hits
                  << ",\"extra\":" << s.extra << ",\"probes\":" << s.probes << ",\"maximum\":" << s.maximum
                  << ",\"deleted\":" << deleted << ",\"anon_kib\":" << kib("RssAnon:")
                  << ",\"swap_kib\":" << kib("VmSwap:");
        if (word)
            std::cout << ",\"aliased\":" << s.aliased;
        std::cout << "}" << std::flush;
    };
    auto address = [=](uint64_t id, bool changed = false) {
        const auto block = sized ? span - 3*(first + count - id) : id*3;
        return location(block * page + (packed ? 64 : 0), changed ? 1500 : 8220, (id & 1) ^ changed);
    };
    phase("insert", false, false, [&](Sample& s, Index& index, auto hash, auto id, bool) {
        auto addr = address(id);
        index.set(s.find(index, hash, addr, false), addr);
    });
    phase("lookup", false, false, [&](Sample& s, Index& index, auto hash, auto id, bool) {
        s.find(index, hash, address(id), true, true);
    });
    phase("miss", true, false, [](Sample& s, Index& index, auto hash, auto, bool) {
        s.find(index, hash, 0, false);
    });
    phase("bounded", true, false, [](Sample& s, Index& index, auto hash, auto, bool) {
        s.find(index, hash, 0, false, true);
    });
    phase("erase", false, true, [&](Sample& s, Index& index, auto hash, auto id, bool) {
        index.erase(s.find(index, hash, address(id), true));
    });
    phase("refill", false, true, [&](Sample& s, Index& index, auto hash, auto id, bool) {
        index.set(s.find(index, hash, address(id), false), address(id, true));
    });
    phase("verify", false, false, [&](Sample& s, Index& index, auto hash, auto id, bool changed) {
        s.find(index, hash, address(id, changed), true, true);
    });
    std::cout << "}\n";
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
