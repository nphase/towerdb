// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "live_schedule.hpp"

namespace bench::live {
// Translate a recovered ID in physical log order to its last acknowledged
// version in a drained or interrupted client stream, without a version table.
class OfflineSchedule {
    Schedule order;
    uint64_t factor = 1;

    uint64_t position(uint64_t offset) const {
        auto lane = offset % 20;
        auto x = (offset / 20 + order.width - (lane * 31337) % order.width) % order.width;
        auto k = x * factor % order.stride;
        auto ordinal = (x + k * order.width) / order.stride;
        if (ordinal >= order.width || order.offset(lane, ordinal) != offset)
            throw std::logic_error("invalid live permutation");
        return ordinal;
    }

  public:
    OfflineSchedule(uint64_t first, uint64_t count, uint64_t owners = 0) : order(first, count, owners) {
        // For position x, solve stride * ordinal = x + k * width.
        // The stride and width are coprime. Compute the factor once
        // modulo the stride to keep every product below 2^64
        // even when width reaches five billion.
        while ((order.width * factor) % order.stride != order.stride - 1)
            ++factor;
    }

    uint64_t version(uint64_t offset, uint64_t commands) const {
        return order.lookup(offset % 20, commands / 20, position(offset)).version;
    }

    Schedule::Recovered confirmed(uint64_t offset, std::span<const uint64_t> prefix) const {
        return order.recovered(position(offset)*20 + offset%20, 0, prefix, true);
    }

    bool next_write(uint64_t offset, uint64_t attempted, std::span<const uint64_t> prefix) const {
        auto lane = offset % 20, ordinal = position(offset);
        auto socket = lane + 20 * order.group(lane, ordinal, prefix.size()/20);
        auto writes = prefix[socket];
        return ordinal == writes % order.width && attempted == Schedule::write_round(lane, writes)*20 + lane + 1;
    }
};
} // namespace bench::live
