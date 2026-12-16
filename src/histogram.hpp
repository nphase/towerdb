// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <stdexcept>

namespace tower {
// Exact bins through 1023, then powers of two with 512 subdivisions.
struct Histogram {
    std::array<uint64_t, 512 * 56> bins{};
    uint64_t count = 0, maximum = 0, sum = 0;
    void add(uint64_t x) {
        const auto shift = std::max(0, int(std::bit_width(x)) - 10);
        ++bins[shift * 512 + (x >> shift)];
        ++count;
        sum += x;
        maximum = std::max(maximum, x);
    }
    void merge(const Histogram& h) {
        for (size_t i = 0; i < bins.size(); ++i)
            bins[i] += h.bins[i];
        count += h.count;
        sum += h.sum;
        maximum = std::max(maximum, h.maximum);
    }
    uint64_t percentile(unsigned basis_points) const {
        if (!basis_points || basis_points > 10000)
            throw std::invalid_argument("percentile");
        auto rank = (count * basis_points + 9999) / 10000;
        for (size_t i = 0; i < bins.size(); ++i) {
            if (bins[i] >= rank) {
                auto shift = i < 1024 ? 0 : i / 512 - 1;
                return std::min(maximum, ((uint64_t(i - shift * 512 + 1) << shift) - 1));
            }
            rank -= bins[i];
        }
        return maximum;
    }
};
} // namespace tower
