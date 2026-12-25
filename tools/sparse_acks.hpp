// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <algorithm>
#include <array>
#include <cstdint>
#include <istream>
#include <ostream>
#include <random>
#include <stdexcept>
#include <vector>

namespace bench {
// The first word is the high word for populations above 2^32-1.
// Keep this order in sync with the independent stream replay.
inline uint64_t draw_key(std::mt19937& rng, uint64_t keys) {
    uint64_t k = rng();
    if (keys > UINT32_MAX)
        k = (k << 32) | rng();
    return k;
}

// A versioned socket owns a disjoint stripe of IDs and at most one
// request at a time. Reserve two words per arrival on that socket,
// even if every arrival is a successful write to a different key.
// Zero denotes an untouched key. Other entries contain both the full
// key ID and its last acknowledged one-based schedule position.
class SparseAcks {
    static constexpr unsigned bits = 24;
    static constexpr uint64_t mask = (uint64_t{1} << bits) - 1;
    static_assert((UINT64_MAX >> bits) >= 100000000000ULL);

    struct Stripe {
        size_t first, count;
    };
    std::vector<Stripe> stripes;
    std::vector<uint64_t> words;

    size_t position(size_t lane, uint64_t key) const {
        const auto [first, count] = stripes.at(lane);
        if (!count || key > (UINT64_MAX >> bits))
            throw std::logic_error("invalid sparse acknowledgment lookup");
        size_t i = (key / stripes.size()) % count;
        for (size_t n = 0; n < count; ++n) {
            if (!words[first+i] || (words[first+i] >> bits) == key)
                return first+i;
            if (++i == count)
                i = 0;
        }
        throw std::logic_error("exceeded sparse acknowledgment schedule");
    }
public:
    static constexpr uint64_t max_operations = 4194304;
    static_assert(max_operations <= mask);

    SparseAcks(size_t lanes, uint64_t arrivals) {
        if (!lanes || lanes > 64 || !arrivals || arrivals > max_operations)
            throw std::invalid_argument("invalid sparse acknowledgment schedule");
        size_t offset = 0;
        for (size_t i = 0; i < lanes; ++i) {
            const auto count = 2 * (arrivals / lanes + (i < arrivals % lanes));
            stripes.push_back({offset, size_t(count)});
            offset += count;
        }
        words.resize(offset);
    }
    uint64_t get(size_t lane, uint64_t key) const {
        return words[position(lane,key)] & mask;
    }
    void accept(size_t lane, uint64_t key, uint64_t version) {
        if (!version || version > max_operations)
            throw std::logic_error("invalid sparse acknowledgment version");
        words[position(lane,key)] = (key << bits) | version;
    }
    // Call once after joining every worker. Keep the sort and output
    // outside the timed region. No additional array of changed IDs.
    size_t finish() {
        stripes.clear();
        std::erase(words, uint64_t{0});
        std::sort(words.begin(), words.end());
        return words.size();
    }
    void write(std::ostream& out, uint64_t base_version = 0) const {
        for (size_t base = 0; base < words.size(); base += 128) {
            out << "CHANGES " << base;
            for (size_t i = base; i < std::min(base + 128, words.size()); ++i)
                out << ' ' << (words[i] >> bits) << ' ' << (base_version + (words[i] & mask));
            out << '\n';
        }
    }
};

// Keep the sparse table local to one epoch. On resume the independent
// ledger supplies one prior version per slot before timing begins. A
// verified SET in this epoch takes precedence over that initial value.
struct SparseEpoch {
    static constexpr uint64_t limit = 1 << 21;
    uint64_t index = 0;
    std::vector<uint64_t> prior;

    uint64_t base() const { return index * SparseAcks::max_operations; }
    uint32_t seed() const { return uint32_t(index * 2048); }

    void load(std::istream& in, uint64_t owners, uint64_t keys, uint64_t clients,
              uint64_t rate, uint64_t seconds, uint64_t hot, uint64_t percent) {
        auto word = [&] {
            unsigned char bytes[8];
            if (!in.read(reinterpret_cast<char*>(bytes), sizeof(bytes)))
                throw std::invalid_argument("truncated sparse epoch");
            uint64_t n = 0;
            for (unsigned i = 0; i < 8; ++i)
                n |= uint64_t(bytes[i]) << (8*i);
            return n;
        };
        if (!index || index >= limit || !clients || !rate || !seconds ||
            rate > SparseAcks::max_operations / seconds)
            throw std::invalid_argument("invalid sparse epoch");
        for (auto expected : std::array<uint64_t, 9>{1,index,owners,keys,clients,rate,seconds,hot,percent})
            if (word() != expected)
                throw std::invalid_argument("mismatched sparse epoch plan");
        prior.resize(rate * seconds);
        for (size_t slot = 0; slot < prior.size(); ++slot) {
            auto v = word();
            auto local = (v - 1) % SparseAcks::max_operations;
            if (v && (v > base() || local >= prior.size() || local % clients != slot % clients))
                throw std::invalid_argument("invalid prior sparse version");
            prior[slot] = v;
        }
        if (in.peek() != std::char_traits<char>::eof() || in.bad())
            throw std::invalid_argument("trailing sparse epoch data");
    }
};
} // namespace bench
