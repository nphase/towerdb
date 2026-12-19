// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "crc32c.hpp"
#include "io.hpp"
#include <algorithm>
#include <cstring>

namespace tower::scratch {
// Experimental translation for a disposable four-owner fixture. Do not let
// an ordinary two-slot reader accept a descriptor from this experiment.
class Rotation {
    static constexpr std::string_view magic = "TWRLAB01";
    uint64_t trial, width, newest = 0;
    NamespaceSlice slice;
    static uint64_t number(std::string_view bytes, size_t pos, size_t n = 8) {
        uint64_t x = 0;
        for (size_t i = 0; i < n; ++i)
            x |= uint64_t(static_cast<unsigned char>(bytes.at(pos + i))) << (8 * i);
        return x;
    }
    static void put(char* bytes, size_t pos, uint64_t x, size_t n = 8) {
        for (size_t i = 0; i < n; ++i)
            bytes[pos + i] = char(x >> (8 * i));
    }
    static bool valid(std::string_view s) {
        return s.size() == page && number(s, page - 4, 4) == crc32c::compute(s.substr(0, page - 4));
    }
    static void seal(char* dest) {
        put(dest, page - 4, crc32c::compute({dest, page - 4}), 4);
    }
    void identity(std::string_view s) const {
        if (number(s, 32) != slice.length() ||
            NamespaceSlice{number(s, 40), number(s, 48), number(s, 56)} != slice)
            throw std::runtime_error("rotated owner mismatch");
    }
    uint64_t generation(std::string_view s, uint64_t slot) const {
        if (!s.starts_with(magic) || number(s, 72) != trial || number(s, 80) != width)
            throw std::runtime_error("rotated layout mismatch");
        identity(s);
        auto g = number(s, 8);
        if (!g || g % width != slot)
            throw std::runtime_error("misplaced rotated generation");
        return g;
    }

  public:
    static constexpr uint64_t slots = 512;
    Rotation(uint64_t trial, uint64_t width, NamespaceSlice owner)
        : trial(trial), width(width), slice(owner) {
        if (!trial || (width != 2 && width != slots) || slice.count != 4)
            throw std::invalid_argument("rotation geometry");
        (void)slice.length();
    }
    // Require a continuous committed history. Only the next victim may
    // have been torn by the single in-flight publication on this owner.
    void scan(std::string_view bytes) {
        if (bytes.size() != slots * page || newest)
            throw std::invalid_argument("rotation scan");
        std::array<uint64_t, slots> seen{};
        uint64_t high = 0, torn = slots;
        static constexpr char blank[page] = {};
        for (uint64_t i = 0; i < slots; ++i) {
            auto s = bytes.substr(i * page, page);
            if (s == std::string_view(blank, page))
                continue;
            if (i >= width)
                throw std::runtime_error("unexpected descriptor outside rotation");
            if (!valid(s)) {
                if (torn != slots)
                    throw std::runtime_error("multiple damaged descriptors");
                torn = i;
                continue;
            }
            seen[i] = generation(s, i);
            high = std::max(high, seen[i]);
        }
        if (torn != slots && (!high || torn != (high % width + 1) % width))
            throw std::runtime_error("damage outside next publication");
        for (uint64_t delta = 0; delta < width; ++delta) {
            const auto g = delta < high ? high - delta : 0;
            const auto i = (high % width + width - delta) % width;
            // A torn or zero next slot can replace the oldest entry.
            if (seen[i] != g && (delta != width - 1 || seen[i]))
                throw std::runtime_error("discontinuous rotated history");
        }
        newest = high;
    }
    uint64_t latest() const { return newest; }
    // Logical slots are still addressed by parity. A missing slot is
    // possible only at initialization or after a torn two-slot write.
    uint64_t expected(uint64_t parity) const {
        if (parity > 1)
            throw std::out_of_range("descriptor parity");
        return !newest || newest % 2 == parity ? newest : newest - 1;
    }
    uint64_t location(uint64_t g) const { return g % width; }
    uint64_t prepare(char* data, uint64_t parity) {
        std::string_view s(data, page);
        auto g = number(s, 8);
        if (!valid(s) || !s.starts_with("TOWERRS2") || !g || g != newest + 1 || g % 2 != parity ||
            number(s, 72) || number(s, 80))
            throw std::runtime_error("unexpected rotation publication");
        identity(s);
        std::memcpy(data, magic.data(), magic.size());
        put(data, 72, trial);
        put(data, 80, width);
        seal(data);
        newest = g; // As with the engine, any submission or completion error fences the owner.
        return location(g);
    }
    void decode(char* data, uint64_t g) const {
        std::string_view s(data, page);
        if (!valid(s)) {
            if (width != 2 || g == newest)
                throw std::runtime_error("damaged rotation read");
            std::memset(data, 0, page);
            return;
        }
        if (generation(s, location(g)) != g)
            throw std::runtime_error("stale rotation read");
        std::memcpy(data, "TOWERRS2", 8);
        put(data, 72, 0);
        put(data, 80, 0);
        seal(data);
    }
};
} // namespace tower::scratch
