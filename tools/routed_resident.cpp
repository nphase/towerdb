// SPDX-License-Identifier: BUSL-1.1
// All owners remain live together. Exercise production slot and expiry
// structures using synthetic three-page addresses, without a payload store.
#include "expiry.hpp"
#include "store.hpp"
#include <array>
#include <barrier>
#include <charconv>
#include <chrono>
#include <fstream>
#include <iostream>
#include <memory>
#include <thread>

using namespace tower;
namespace {
constexpr uint64_t limit = 100'000'000'000;
constexpr uint64_t batch = 1 << 24;
using Clock = std::chrono::steady_clock;

uint64_t number(View text) {
    uint64_t n;
    auto end = text.data() + text.size();
    auto [ptr, ec] = std::from_chars(text.data(), end, n);
    if (ec != std::errc{} || ptr != end || !n || n > limit)
        throw std::invalid_argument("invalid resident range");
    return n;
}
uint64_t hash_id(uint64_t id) {
    char bytes[8];
    for (unsigned j = 0; j < 8; ++j)
        bytes[j] = char(id >> (j * 8));
    return hash_key({bytes, sizeof(bytes)});
}
int64_t kib(View field) {
    std::ifstream file("/proc/self/status");
    for (std::string line; std::getline(file, line);)
        if (line.starts_with(field))
            return std::stoll(line.substr(field.size()));
    return -1;
}
struct Sample {
    uint64_t n = 0, probes = 0, extra = 0, longest = 0, sum = 0, hashes = 0, timed = 0;
    void add(const Sample& s) {
        n += s.n;
        probes += s.probes;
        extra += s.extra;
        longest = std::max(longest, s.longest);
        sum += s.sum;
        hashes += s.hashes;
        timed += s.timed;
    }
};
enum Stage { fill, verify, miss };
struct Owner {
    Index index;
    ExpiryBounds deadlines;
    std::array<Sample, 3> samples{};
    Owner(uint64_t keys, uint64_t span)
        : index(keys, Layout::word_linear, span), deadlines((index.slots() + 255) / 256) {}

    template <Stage stage> void apply(const std::vector<uint64_t>& input, uint64_t keys, uint64_t span) {
        auto& s = samples[stage];
        for (size_t j = 0; j < input.size(); ++j) {
            if (j + 32 < input.size())
                index.prefetch(input[j + 32]);
            const uint64_t h = input[j];
            if (stage != miss && s.n >= keys)
                throw std::runtime_error("owner capacity exceeded");
            // Each owner uses distinct consecutive extents. Recompute
            // the ordinal independently on the second complete pass.
            const uint64_t expiry = s.n % 16 == 0 ? s.n + 1001 : 0;
            const auto addr = stage == miss ? 0 : location((span - 3 * (keys - s.n)) * page, 8220, expiry);
            auto match = [&](uint64_t a) {
                if (stage != miss && a == addr)
                    return true;
                ++s.extra;
                return false;
            };
            auto p = stage == fill ? index.find(h, match) : index.lookup(h, match);
            if constexpr (stage == fill) {
                if (p.found || p.pos >= index.slots())
                    throw std::runtime_error("invalid insertion");
                index.set(p, addr);
                if (expiry)
                    deadlines.note(p.pos / 256, expiry);
            } else if constexpr (stage == verify) {
                if (!p.found || index.address(p) != addr || extent(addr) != 3 ||
                    bool(addr & has_ttl) != bool(expiry))
                    throw std::runtime_error("wrong record location");
                if (expiry) {
                    const auto bound = deadlines.at(p.pos / 256);
                    if (!bound || bound > expiry)
                        throw std::runtime_error("missing expiry bound");
                }
            } else if (p.found)
                throw std::runtime_error("false hit");
            ++s.n;
            s.probes += p.probes;
            s.longest = std::max<uint64_t>(s.longest, p.probes);
            s.sum += addr;
            s.hashes += h;
            s.timed += stage != miss && expiry != 0;
        }
    }
};
} // namespace

int main(int argc, char** argv) try {
    if (argc != 6)
        throw std::invalid_argument("routed_resident COUNT OWNERS KEYS_PER_OWNER SPAN_PAGES WORKERS");
    const auto count = number(argv[1]), owners = number(argv[2]), keys = number(argv[3]),
               span = number(argv[4]), workers = number(argv[5]);
    if (workers > owners || owners > 64 || keys * owners < count || keys > count ||
        span < 3 * keys || span >= (1ULL << 33))
        throw std::invalid_argument("invalid owner geometry");
    const auto start = Clock::now();
    auto elapsed = [&] {
        return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now()-start).count();
    };
    std::vector<std::unique_ptr<Owner>> db(owners);
    // A worker owns both its input range and a fixed subset of indexes.
    // The first barrier hands over hashes. The second permits buffer reuse.
    // Consuming source workers in order makes placement independent of CPU count.
    std::vector<std::vector<std::vector<uint64_t>>> buffers(workers);
    std::barrier barrier(workers);
    std::vector<std::jthread> pool;
    auto report = [&](Stage stage) {
        Sample total;
        uint64_t bytes = 0, expiry = 0;
        for (auto& owner : db) {
            const auto& s = owner->samples[stage];
            total.add(s);
            bytes += owner->index.bytes();
            expiry += owner->deadlines.bytes();
        }
        const auto expected = stage == miss ? (count + 1023) / 1024 : count;
        if (total.n != expected)
            throw std::runtime_error("incomplete scan");
        std::cout << "{\"stage\":\"" << std::array{"fill","verify","miss"}[stage] << "\",\"count\":" << count
                  << ",\"owners\":" << owners << ",\"keys\":" << keys << ",\"workers\":" << workers
                  << ",\"span\":" << span << ",\"slots\":" << db[0]->index.slots() * owners
                  << ",\"bytes\":" << bytes << ",\"expiry_bytes\":" << expiry
                  << ",\"tag_bits\":" << db[0]->index.tag_bits() << ",\"entries\":" << total.n
                  << ",\"hash_sum\":" << total.hashes << ",\"location_sum\":" << total.sum
                  << ",\"expiring\":" << total.timed << ",\"probes\":" << total.probes
                  << ",\"extra\":" << total.extra << ",\"longest\":" << total.longest
                  << ",\"elapsed_ms\":" << elapsed() << ",\"anon_kib\":" << kib("RssAnon:")
                  << ",\"swap_kib\":" << kib("VmSwap:") << ",\"rss_kib\":" << kib("VmRSS:")
                  << ",\"counts\":[";
        for (size_t i = 0; i < owners; ++i)
            std::cout << (i ? "," : "") << db[i]->samples[stage].n;
        std::cout << "]}" << std::endl;
    };
    for (size_t w = 0; w < workers; ++w) {
        pool.emplace_back([&,w] {
            // Any worker failure must terminate this check without a partial pass.
            auto& out = buffers[w];
            out.resize(owners);
            for (size_t i = w; i < owners; i += workers)
                db[i] = std::make_unique<Owner>(keys, span);
            barrier.arrive_and_wait();
            auto pass = [&]<Stage stage>() {
                constexpr uint64_t stride = stage == miss ? 1024 : 1;
                const auto n = (count + stride - 1) / stride;
                for (uint64_t first = 0; first < n; first += batch) {
                    for (auto& bucket : out)
                        bucket.clear();
                    const auto take = std::min(batch, n-first);
                    for (auto j = first + take*w/workers; j < first + take*(w+1)/workers; ++j) {
                        const auto hash = hash_id(j*stride + (stage == miss ? limit : 0));
                        out[(hash >> 48) % owners].push_back(hash);
                    }
                    barrier.arrive_and_wait();
                    for (size_t i = w; i < owners; i += workers)
                        for (auto& src : buffers)
                            db[i]->apply<stage>(src[i], keys, span);
                    barrier.arrive_and_wait();
                    if (!w && (first / batch) % 128 == 0)
                        std::cerr << "phase=" << stage << " completed=" << first+take
                                  << " elapsed_ms=" << elapsed() << std::endl;
                }
                if constexpr (stage == fill) {
                    for (size_t i = w; i < owners; i += workers) {
                        auto& owner = *db[i];
                        owner.deadlines.build();
                        if (owner.deadlines.due(1000) ||
                            owner.deadlines.due(1001) != (owner.samples[fill].n != 0))
                            throw std::runtime_error("invalid expiry hierarchy");
                    }
                }
                barrier.arrive_and_wait();
                if (!w)
                    report(stage);
                barrier.arrive_and_wait();
            };
            pass.template operator()<fill>();
            pass.template operator()<verify>();
            pass.template operator()<miss>();
        });
    }
    pool.clear();
    return std::cout ? 0 : 1;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 2;
}
