// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <array>
#include <cstdint>

namespace bench::mixed {
// One request in flight per socket. Separate read and write sockets prevent
// a slow write from directly holding up the next GET on the same connection.
constexpr int clients = 20;
constexpr int writers = 3;
constexpr int mutable_keys = 16;
constexpr std::array<int, 3> key_sizes{8, 64, 256};
constexpr std::array<int, 3> value_sizes{1024, 4096, 8192};

inline uint8_t width(uint64_t id) {
    return id < mutable_keys ? 2 : (id - mutable_keys) % 3;
}

// Return the hot key for slots 0, 7 and 14 in each block, or -1 on a read.
// Each hot key has one writer, so successful versions are totally ordered
// even if different connections finish in the opposite order.
inline int write_key(int64_t slot) {
    const int lane = slot % clients;
    if (lane % 7)
        return -1;
    const int writer = lane / 7;
    const int count = 1 + (mutable_keys - 1 - writer) / writers;
    return writer + writers * ((slot / clients) % count);
}
} // namespace bench::mixed
