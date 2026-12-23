// SPDX-License-Identifier: BUSL-1.1
#pragma once

#include <algorithm>
#include <array>
#include <cstdint>

namespace bench::live {

// Two workers with ten private sockets each. The visit order is fixed
// before the first socket attempt. Even a newly due lane can be visited
// only once, and retries always retain their relative order.
struct alignas(64) DueSends {
    static constexpr int workers = 2, width = 10, limit = 2;
    std::array<int, width> order;
    uint64_t turns = 0, doubles = 0, gets = 0, sets = 0;

    void plan(int worker, const auto& lanes, int64_t end, auto now) {
        int first = -1, moved = 0;
        for (int pos = 0; pos < width; ++pos) {
            const int i = worker + workers * pos;
            order[pos] = i;
            const auto& lane = lanes[i];
            if (lane.slot >= end || moved == limit)
                continue;
            if (lane.pending) {
                if (first < 0)
                    first = pos;
            } else if (first >= 0 && !lane.waiting_value && lane.target <= now) {
                std::move_backward(order.begin() + first, order.begin() + pos,
                                   order.begin() + pos + 1);
                order[first++] = i;
                ++moved;
                ++(lane.read ? gets : sets);
            }
        }
        turns += moved != 0;
        doubles += moved == limit;
    }
};
} // namespace bench::live
