// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <array>
#include <cstdint>
#include <cstring>
#include <string_view>

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
#include <nmmintrin.h>
#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32) && defined(__AARCH64EL__)
#include <arm_acle.h>
#endif

namespace tower {
namespace crc32c {
using Bytes = std::string_view;

inline uint32_t portable(Bytes s) {
    static constexpr auto table = [] {
        std::array<uint32_t, 256> entries{};
        for (unsigned i = 0; i < entries.size(); ++i) {
            uint32_t v = i;
            for (int j = 0; j < 8; ++j)
                v = (v >> 1) ^ ((v & 1) ? 0x82f63b78u : 0);
            entries[i] = v;
        }
        return entries;
    }();
    uint32_t v = ~0u;
    for (unsigned char c : s)
        v = table[(v ^ c) & 255] ^ (v >> 8);
    return ~v;
}

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
__attribute__((target("sse4.2"))) inline uint32_t accelerated(Bytes s) {
    uint64_t v = ~0u;
    while (s.size() >= 8) {
        uint64_t word;
        std::memcpy(&word, s.data(), sizeof(word));
        v = _mm_crc32_u64(v, word);
        s.remove_prefix(8);
    }
    for (unsigned char c : s)
        v = _mm_crc32_u8(v, c);
    return ~uint32_t(v);
}
inline bool available() {
    return __builtin_cpu_supports("sse4.2");
}
#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32) && defined(__AARCH64EL__)
inline uint32_t accelerated(Bytes s) {
    uint32_t v = ~0u;
    while (s.size() >= 8) {
        uint64_t word;
        std::memcpy(&word, s.data(), sizeof(word));
        v = __crc32cd(v, word);
        s.remove_prefix(8);
    }
    for (unsigned char c : s)
        v = __crc32cb(v, c);
    return ~v;
}
inline bool available() {
    return true;
}
#else
inline bool available() {
    return false;
}
inline uint32_t accelerated(Bytes s) {
    return portable(s);
}
#endif

inline uint32_t compute(Bytes s) {
    return available() ? accelerated(s) : portable(s);
}
} // namespace crc32c
} // namespace tower
