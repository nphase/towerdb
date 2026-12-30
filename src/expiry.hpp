// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

namespace tower {
// Conservative minimum absolute expiry per index region. Zero means no
// known TTL. A stale early deadline costs one rescan, never a false miss.
class ExpiryBounds {
    using Level = std::vector<uint64_t>;
    static constexpr size_t width = 64;
    Level leaves;
    std::vector<Level> parents;

    const Level& level(size_t depth) const { return depth ? parents[depth - 1] : leaves; }
    static uint64_t minimum(const Level& row, size_t parent) {
        uint64_t bound = 0;
        auto end = std::min(row.size(), (parent + 1) * width);
        for (auto i = parent * width; i < end; ++i)
            if (row[i] && (!bound || row[i] < bound))
                bound = row[i];
        return bound;
    }
    // Search the remainder of one sibling group, then skip whole groups
    // using their parents. At most two groups are inspected per level.
    size_t seek(size_t depth, size_t start, uint64_t now) const {
        const auto& row = level(depth);
        if (start >= row.size())
            return row.size();
        auto end = std::min(row.size(), (start / width + 1) * width);
        for (auto i = start; i < end; ++i)
            if (row[i] && row[i] <= now)
                return i;
        if (end < row.size()) {
            auto next = seek(depth + 1, end / width, now);
            for (auto i = next * width; i < row.size() && i < (next + 1) * width; ++i)
                if (row[i] && row[i] <= now)
                    return i;
        }
        return row.size();
    }

  public:
    explicit ExpiryBounds(size_t regions) : leaves(regions) {}
    size_t size() const { return leaves.size(); }
    size_t bytes() const {
        size_t entries = leaves.capacity();
        for (const auto& row : parents)
            entries += row.capacity();
        return entries * sizeof(uint64_t);
    }
    uint64_t at(size_t i) const { return leaves[i]; }

    // Built once after replay, before serving traffic. No allocation on
    // the mutation or expiry path. Ordinary sweeps only need the leaves.
    void build() {
        while (level(parents.size()).size() > 1) {
            const auto& row = level(parents.size());
            Level parent((row.size() + width - 1) / width);
            for (size_t i = 0; i < parent.size(); ++i)
                parent[i] = minimum(row, i);
            parents.push_back(std::move(parent));
        }
    }
    void note(size_t i, uint64_t expires) {
        if (!expires || (leaves[i] && leaves[i] <= expires))
            return;
        leaves[i] = expires;
        for (auto& row : parents) {
            i /= width;
            if (row[i] && row[i] <= expires)
                break;
            row[i] = expires;
        }
    }
    void clear(size_t i) {
        uint64_t prior = leaves[i];
        leaves[i] = 0;
        for (size_t d = 0; d < parents.size(); ++d) {
            i /= width;
            auto& bound = parents[d][i];
            if (bound != prior)
                break;
            auto replacement = minimum(level(d), i);
            if (replacement == bound)
                break;
            bound = replacement;
        }
    }
    // Only the indexed sweep calls these two methods, after build().
    bool due(uint64_t now) const {
        auto first = level(parents.size()).front();
        return first && first <= now;
    }
    size_t next(size_t start, uint64_t now) const {
        if (!due(now))
            return size();
        auto result = seek(0, start, now);
        return result == size() ? seek(0, 0, now) : result;
    }
};

// Anchor Unix epoch milliseconds to monotonic steady_clock once at process
// start so in-process TTL deadlines (EX/PX/EXPIRE/PTTL/expiry sweeps) are
// immune to NTP or VM wall-clock steps while on-disk deadlines stay Unix ms.
inline uint64_t monotonic_wall_ms() {
    using namespace std::chrono;
    static const auto origin_steady = steady_clock::now();
    static const int64_t origin_wall =
        duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    const auto elapsed = duration_cast<milliseconds>(steady_clock::now() - origin_steady).count();
    const auto now = origin_wall + elapsed;
    return now > 0 ? uint64_t(now) : 0;
}
} // namespace tower
