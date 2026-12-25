// SPDX-License-Identifier: BUSL-1.1
// Count the exact variable-width MSETNX preload without allocating the
// population. Each of the eight client lanes owns its partial batches.
#include "store.hpp"
#include <array>
#include <charconv>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {
constexpr uint64_t limit = 100000000000ULL;
constexpr size_t lanes = 8, page = 4096;
uint64_t number(tower::View text) {
    uint64_t n;
    auto end = text.data()+text.size();
    auto parsed = std::from_chars(text.data(), end, n);
    if (parsed.ec != std::errc{} || parsed.ptr != end || n > limit)
        throw std::invalid_argument("invalid count");
    return n;
}

// Only the benchmark has this fixed suffix. The low byte selects its
// contribution. In the FNV loop in store.cpp, two inputs differing by a
// multiple of 256 have identical low bytes. XOR with any single byte
// preserves their difference and multiplication scales it by the prime.
// Therefore the table plus one multiplication gives exactly the same
// state after all 248 bytes. Validate against hash_key on every run.
struct Routes {
    static constexpr uint64_t prime = 1099511628211ULL;
    uint64_t factor = 1;
    std::array<uint64_t,256> suffix{};

    Routes() {
        for (size_t i = 0; i < suffix.size(); ++i)
            suffix[i] = i;
        for (size_t byte = 0; byte < 248; ++byte) {
            factor *= prime;
            for (auto& h : suffix)
                h = (h ^ byte) * prime;
        }
    }
    uint64_t operator()(uint64_t id) const {
        uint64_t h = 14695981039346656037ULL;
        for (size_t j = 0; j < 8; ++j)
            h = (h ^ uint8_t(id >> (8*j))) * prime;
        h = (h & ~uint64_t(255)) * factor + suffix[uint8_t(h)];
        h ^= h >> 33;
        h *= 0xff51afd7ed558ccdULL;
        h ^= h >> 33;
        h *= 0xc4ceb9fe1a85ec53ULL;
        return h ^ (h >> 33);
    }
    static uint64_t server(uint64_t id) {
        std::array<char,256> bytes{};
        for (size_t j = 0; j < 8; ++j)
            bytes[j] = char(id >> (8*j));
        for (size_t j = 8; j < bytes.size(); ++j)
            bytes[j] = char(j-8);
        return tower::hash_key({bytes.data(),bytes.size()});
    }
};

struct Layout {
    uint64_t pages = 0, extents = 0, commands = 0;
    size_t used = 0, run = 0;
    void seal() {
        if (used) {
            pages += (used+page-1)/page;
            ++extents;
            if (run++ % 4 == 0)
                ++commands;
            used = 0;
        }
    }
    void append(size_t bytes, size_t budget) {
        if (used+16 > page || used+bytes > budget)
            seal();
        used += bytes;
        if (used >= page)
            seal();
    }
    void add(const Layout& l) {
        pages += l.pages;
        extents += l.extents;
        commands += l.commands;
    }
    void print() const {
        std::cout << "{\"pages\":" << pages << ",\"extents\":" << extents
                  << ",\"commands\":" << commands << "}";
    }
};

struct Owner {
    uint64_t keys = 0, groups = 0, medium = 0, large = 0;
    size_t pairs = 0, wire = 0;
    Layout ordinary, packed;
    void publish() {
        if (!pairs)
            return;
        for (auto* l : {&ordinary, &packed}) {
            l->seal();
            l->run = 0;
        }
        ++groups;
        pairs = wire = 0;
    }
    void append(uint64_t id) {
        const auto slot = (id ^ (id >> 7)) & 127;
        const size_t width = !slot ? 8192 : slot < 16 ? 512 : 128;
        const size_t frame = 256+width+16+(width==8192);
        if (pairs==32 || wire+frame>65536-32)
            publish();
        wire += frame;
        ++pairs;
        ++keys;
        large += width==8192;
        medium += width==512;
        const size_t bytes = width+276;
        ordinary.append(bytes,3*page);
        packed.append(bytes,width==8192 ? 3*page : page);
    }
    void add(const Owner& b) {
        keys += b.keys;
        groups += b.groups;
        large += b.large;
        medium += b.medium;
        ordinary.add(b.ordinary);
        packed.add(b.packed);
    }
    void print() const {
        std::cout << "{\"keys\":" << keys << ",\"groups\":" << groups << ",\"medium\":" << medium
                  << ",\"large\":" << large << ",\"ordinary\":";
        ordinary.print();
        std::cout << ",\"packed\":";
        packed.print();
        std::cout << "}";
    }
};

struct Worker {
    std::array<Owner,64> owners{};
    uint64_t ids = 0, hashes = 0, samples = 0;
    bool mismatch = false;
};
} // namespace

int main(int argc, char** argv) try {
    const bool reference = argc==6 && tower::View(argv[5])=="--reference";
    if (argc!=5 && !reference)
        throw std::invalid_argument("packed_footprint FIRST COUNT OWNERS THREADS [--reference]");
    auto first = number(argv[1]), count = number(argv[2]), n = number(argv[3]), threads = number(argv[4]);
    if (!count || first+count>limit || !n || n>64 || !threads || threads>lanes)
        throw std::invalid_argument("invalid geometry");
    const Routes routes;
    std::array<Worker,lanes> results{};
    std::vector<std::jthread> pool;
    for (size_t thread = 0; thread < threads; ++thread) {
        pool.emplace_back([&, thread] {
            for (size_t lane = thread; lane < lanes; lane += threads) {
                auto& w = results[lane];
                for (uint64_t i = lane; i < count; i += lanes) {
                    const uint64_t id = first+i;
                    const auto h = reference ? Routes::server(id) : routes(id);
                    if (i < 4096 || count-i<=4096 || ((i/lanes) & 65535)==0) {
                        w.mismatch |= routes(id)!=Routes::server(id);
                        ++w.samples;
                    }
                    w.ids += id;
                    w.hashes += h;
                    w.owners[(h >> 48)%n].append(id);
                }
                for (auto& o : w.owners)
                    o.publish();
            }
        });
    }
    pool.clear();
    Worker total;
    for (const auto& w : results) {
        if (w.mismatch)
            throw std::runtime_error("route mismatch");
        total.hashes += w.hashes;
        total.ids += w.ids;
        total.samples += w.samples;
        for (size_t i = 0; i < n; ++i)
            total.owners[i].add(w.owners[i]);
    }
    std::cout << "{\"first\":" << first << ",\"count\":" << count << ",\"id_sum\":" << total.ids
              << ",\"hash_sum\":" << total.hashes << ",\"samples\":" << total.samples << ",\"owners\":[";
    for (size_t i = 0; i < n; ++i) {
        if (i)
            std::cout << ",\n";
        total.owners[i].print();
    }
    std::cout << "]}\n";
    return std::cout ? 0 : 1;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 2;
}
