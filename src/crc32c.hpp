// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <array>
#include <cstdint>
#include <cstring>
#include <string_view>

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
#include <nmmintrin.h>
#elif defined(__aarch64__) && defined(__AARCH64EL__)
#if defined(__linux__) && (defined(__GNUC__) || defined(__clang__))
#include <asm/hwcap.h>
#include <sys/auxv.h>
#include <arm_acle.h>
#define TOWER_ARM_CRC_RUNTIME
#elif defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#endif
#endif

namespace tower {
namespace crc32c {
using Bytes = std::string_view;

inline uint32_t portable_extend(uint32_t crc, Bytes s) {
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
    uint32_t v = ~crc;
    for (unsigned char c : s)
        v = table[(v ^ c) & 255] ^ (v >> 8);
    return ~v;
}

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
__attribute__((target("sse4.2"))) inline uint32_t accelerated_extend(uint32_t crc, Bytes s) {
    uint64_t v = ~crc;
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
#elif defined(TOWER_ARM_CRC_RUNTIME) || \
    (defined(__aarch64__) && defined(__ARM_FEATURE_CRC32) && defined(__AARCH64EL__))
// Keep CRC instructions inside this function in generic Linux ARM64 builds.
#ifdef TOWER_ARM_CRC_RUNTIME
#ifdef __clang__
__attribute__((target("crc")))
#else
__attribute__((target("+crc")))
#endif
#endif
inline uint32_t accelerated_extend(uint32_t crc, Bytes s) {
    uint32_t v = ~crc;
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
#ifdef TOWER_ARM_CRC_RUNTIME
    static const bool supported = (getauxval(AT_HWCAP) & HWCAP_CRC32) != 0;
    return supported;
#undef TOWER_ARM_CRC_RUNTIME
#else
    return true;
#endif
}
#else
inline bool available() {
    return false;
}
inline uint32_t accelerated_extend(uint32_t crc, Bytes s) {
    return portable_extend(crc, s);
}
#endif

inline uint32_t portable(Bytes s) {
    return portable_extend(0, s);
}
inline uint32_t extend(uint32_t crc, Bytes s) {
    return available() ? accelerated_extend(crc, s) : portable_extend(crc, s);
}
inline uint32_t compute(Bytes s) {
    return extend(0, s);
}
} // namespace crc32c
} // namespace tower
