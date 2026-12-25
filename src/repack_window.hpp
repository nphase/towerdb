// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "io.hpp"
#include <algorithm>

namespace tower {
// An alternative layout for the survivors of one automatic cleanup.
// Nothing outside the current window can move. Keep the original layout
// unless this one saves at least one whole data page.
class RepackWindow {
    static constexpr size_t max_bins = AsyncCommit::max_reclaim_pages;
    struct Item {
        uint16_t bytes, index;
    };
    struct Bin {
        size_t available, first;
    };
  public:
    static constexpr size_t limit = 128;

  private:
    std::array<Item, limit> items;
    std::array<Bin, max_bins> bins;
    std::array<size_t, limit> next;
    size_t count = 0, pages = 0, used = 0;

  public:
    // Construct at most one plan. Indices refer to the caller's input.
    bool plan(std::span<const size_t> lengths, size_t original) {
        if (lengths.empty() || lengths.size() > limit || original < 2 || original > max_bins)
            return false;
        count = pages = used = 0;
        size_t total = 0;
        for (size_t n : lengths) {
            if (n < 20 || n > 3 * page)
                return false;
            total += n;
            items[count] = {uint16_t(n), uint16_t(count)};
            ++count;
        }
        if (total > (original - 1) * page)
            return false;
        // Longest first, breaking ties in the original order. Each
        // short record enters the tightest extent with sufficient room.
        std::sort(items.begin(), items.begin() + count, [](Item a, Item b) {
            return a.bytes != b.bytes ? a.bytes > b.bytes : a.index < b.index;
        });
        for (size_t i = 0; i < count; ++i) {
            const auto [bytes, index] = items[i];
            size_t best = used;
            if (bytes <= page)
                for (size_t j = 0; j < used; ++j)
                    if (bins[j].available >= bytes &&
                        (best == used || bins[j].available < bins[best].available))
                        best = j;
            if (best == used) {
                const size_t extent = (bytes + page - 1) / page;
                pages += extent;
                if (pages >= original)
                    return false;
                // Only the last record may spill. Prepend shorter
                // records and always leave its header on page one.
                bins[used++] = {std::min(extent * page - bytes, page - 16), index};
                next[index] = limit;
            } else {
                next[index] = bins[best].first;
                bins[best].first = index;
                bins[best].available -= bytes;
            }
        }
        return true;
    }
    size_t page_count() const { return pages; }
    size_t extents() const { return used; }
    template<class F> void visit(size_t bin, F fn) const {
        for (size_t i = bins[bin].first; i != limit; i = next[i])
            fn(i);
    }
};
} // namespace tower
