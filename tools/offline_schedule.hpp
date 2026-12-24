// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "live_schedule.hpp"

namespace bench::live {
// Translate a recovered ID in physical log order to its last acknowledged
// version in a fully drained client stream, without a version table.
class OfflineSchedule {
    Schedule order;
    uint64_t factor = 1;

  public:
    OfflineSchedule(uint64_t first, uint64_t count) : order(first, count) {
        // For position x, solve stride * ordinal = x + k * width.
        // The stride and width are coprime. Compute the factor once
        // modulo the stride to keep every product below 2^64
        // even when width reaches five billion.
        while ((order.width * factor) % order.stride != order.stride - 1)
            ++factor;
    }

    uint64_t version(uint64_t offset, uint64_t commands) const {
        auto lane = offset % 20;
        auto x = (offset / 20 + order.width - (lane * 31337) % order.width) % order.width;
        auto k = x * factor % order.stride;
        auto ordinal = (x + k * order.width) / order.stride;
        auto target = order.lookup(lane, commands / 20, ordinal);
        if (ordinal >= order.width || target.offset != offset)
            throw std::logic_error("invalid live permutation");
        return target.version;
    }
};
} // namespace bench::live
