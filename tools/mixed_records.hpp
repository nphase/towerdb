// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>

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

// Rotate the same three writes through all lanes. Each key belongs to one
// lane, which sees every accepted change to that key in connection order.
inline bool churn_write(uint64_t slot) {
    return ((slot % clients + slot / clients) % clients) % 7 == 0;
}

inline bool timed(uint64_t slot) { return slot / clients % 16 == 0; }

inline size_t churn_key(uint64_t slot, size_t count) {
    // SplitMix64 of the absolute slot, replayable without per-thread RNG state.
    uint64_t z = slot + 0x9e3779b97f4a7c15ULL;
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    z ^= z >> 31;
    return slot % clients + clients * (z % (count / clients));
}

struct State {
    using Time = std::chrono::steady_clock::time_point;
    uint64_t version = 0;
    Time earliest{}, latest{};
    // Diagnostics only. The longest run is seven days, well below
    // half the range of this wrapping millisecond counter.
    uint32_t wall_sent_ms = 0;
    bool expiring = false, missing = false;

    void acknowledge(uint64_t v, int ttl_ms, Time sent, Time finish, uint32_t wall = 0) {
        using std::chrono::milliseconds;
        version = v;
        wall_sent_ms = wall;
        missing = false;
        expiring = ttl_ms != 0;
        // The server samples millisecond wall time within the request.
        // Only durations are compared across hosts. Allow one millisecond
        // of rounding at either edge, assuming no clock jumps during a TTL.
        earliest = sent + milliseconds(ttl_ms - 1);
        latest = finish + milliseconds(ttl_ms + 1);
    }
    std::string context(int ttl_ms, Time sent, Time finish, uint32_t wall) const {
        using namespace std::chrono;
        auto info = " version=" + std::to_string(version) + " ttl_ms=" +
                    std::to_string(expiring ? ttl_ms : 0) + " prior_miss=" + std::to_string(missing);
        if (!expiring)
            return info;
        auto set = earliest - milliseconds(ttl_ms - 1);
        auto ack = latest - milliseconds(ttl_ms + 1);
        return info + " set_to_reply_ns=" + std::to_string(duration_cast<nanoseconds>(finish - set).count()) +
               " ack_to_get_ns=" + std::to_string(duration_cast<nanoseconds>(sent - ack).count()) +
               " client_wall_ms=" + std::to_string(int32_t(wall - wall_sent_ms));
    }
    bool check(bool nil, Time sent, Time finish) {
        if (nil && (!expiring || finish < earliest))
            throw std::runtime_error("premature expiry");
        if (!nil && expiring && (missing || sent >= latest))
            throw std::runtime_error("expired version returned");
        const bool uncertain = expiring && !missing && sent < latest && finish >= earliest;
        missing = nil;
        return uncertain;
    }
};
} // namespace bench::mixed
