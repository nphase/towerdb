// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "mixed_records.hpp"
#include "store.hpp"
#include <charconv>
#include <memory>
#include <numeric>
#include <span>
#include <string_view>
#ifdef TOWER_CLIENT_TLS
#include <openssl/evp.h>
#endif

namespace bench::live {
constexpr uint64_t limit = 100000000000ULL;
inline std::string little(uint64_t n);

// Each lane owns its keys in connection order. SETs walk a permutation
// without replacement. GETs sample that permutation with replacement.
// This lets us find the last SET for any GET in constant space and time.
struct Schedule {
    uint64_t first, width, stride = 1000003, owner_lanes;
    Schedule(uint64_t start, uint64_t count, uint64_t owners = 0)
        : first(start), width(count / mixed::clients), owner_lanes(owners) {
        if (start >= limit || count > limit - start || !width || count % mixed::clients)
            throw std::invalid_argument("invalid capacity range");
        while (std::gcd(stride, width) != 1)
            ++stride;
    }
    static uint64_t prefix(uint64_t n) {
        return n / 20 * 3 + (n % 20 > 0) + (n % 20 > 7) + (n % 20 > 14);
    }
    static uint64_t prior(uint64_t lane, uint64_t round) {
        return prefix(lane + round) - prefix(lane);
    }
    uint64_t offset(uint64_t lane, uint64_t ordinal) const {
        return ((stride * ordinal + lane * 31337) % width) * 20 + lane;
    }
    // Zero-based round of a lane's zero-based write. Invert the rotated
    // 0,7,14 pattern, including visits after the first full permutation.
    static uint64_t write_round(uint64_t lane, uint64_t ordinal) {
        const auto index = ordinal + prefix(lane);
        return index / 3 * 20 + index % 3 * 7 - lane;
    }
    struct Target {
        uint64_t offset, version;
    };
    uint64_t position(uint64_t slot) const {
        return mixed::churn_write(slot) ? prior(slot % 20, slot / 20) % width
                                        : mixed::churn_key(slot, width * 20) / 20;
    }
    // Partition the original lane by position in its permutation. Modulo
    // width comes first so a key stays on one socket after wraparound.
    uint64_t group(uint64_t lane, uint64_t ordinal, uint64_t groups) const {
        if (!owner_lanes)
            return ordinal % groups;
        if (!groups || groups % owner_lanes)
            throw std::invalid_argument("unequal socket groups per owner");
        const auto key = little(first + offset(lane, ordinal));
        return (ordinal % (groups / owner_lanes)) * owner_lanes + tower::owner_for(key, owner_lanes);
    }
    uint64_t socket(uint64_t slot, uint64_t groups) const {
        return slot % 20 + 20 * group(slot % 20, position(slot), groups);
    }
    Target target(uint64_t slot) const {
        return lookup(slot % 20, slot / 20, position(slot));
    }
    Target lookup(uint64_t lane, uint64_t round, uint64_t ordinal) const {
        const auto writes = prior(lane, round);
        const auto key = offset(lane, ordinal);
        if (ordinal >= writes)
            return {key, 0};
        // The internal version is slot + 1, with zero denoting the initial load.
        const auto last = writes - 1 - (writes - 1 - ordinal) % width;
        return {key, write_round(lane, last) * 20 + lane + 1};
    }
    struct Recovered {
        uint64_t offset, version, visits, within;
    };
    Recovered recovered(uint64_t n, uint64_t commands, std::span<const uint64_t> prefix, bool cut) const {
        // Walk the permutation forward once. A position stays on the
        // same socket across wraps, even when width % groups != 0.
        const auto ordinal = n / 20, lane = n % 20;
        const auto cutoff = prefix.empty() ? 0 : prefix[lane + 20 * group(lane, ordinal, prefix.size() / 20)];
        const auto total = cut ? cutoff : Schedule::prior(lane, commands / 20);
        auto visits = [&](uint64_t end) {
            return end <= ordinal ? 0 : 1 + (end - 1 - ordinal) / width;
        };
        const auto sets = visits(total);
        uint64_t version = 0;
        if (sets)
            version = 1 + lane + 20 * Schedule::write_round(lane, ordinal + (sets - 1) * width);
        return {offset(lane, ordinal), version, sets, visits(cutoff)};
    }
};

// Pause the mixed schedule but keep the same connections busy reading.
// All boundaries are whole rounds. The mixed version ledger, TTL decisions
// and keys are identical to an uninterrupted run of the two mixed halves.
struct ReadInterval {
    uint64_t begin = 0, end = 0;
    bool contains(uint64_t slot) const { return begin <= slot && slot < end; }
    uint64_t mixed_slot(uint64_t slot) const {
        return slot < end ? slot : slot - (end - begin);
    }
    Schedule::Target target(const Schedule& schedule, uint64_t slot) const {
        if (!contains(slot))
            return schedule.target(mixed_slot(slot));
        // Draw from the slots beyond the two mixed halves. Every lookup
        // in the interval sees exactly the first half of its lane's writes.
        auto position = mixed::churn_key(slot + begin, schedule.width * 20) / 20;
        return schedule.lookup(slot % 20, begin / 20, position);
    }
};

// Only expiring writes need the actual send/ack interval. Never evict
// a possible live interval. Each lane is touched by exactly one worker.
struct History {
    using State = mixed::State;
    std::array<State, 4096> timed{};
    State scratch;
    uint64_t writes = 0;
    State& entry(uint64_t version) {
        return timed[((version - 1) / 20 / 16) % timed.size()];
    }
    void acknowledge(uint64_t version, int ttl, State::Time sent, State::Time finish, uint32_t wall) {
        if (ttl) {
            auto& prev = entry(version);
            if (prev.version && sent < prev.latest)
                throw std::runtime_error("live TTL history exhausted");
            prev.acknowledge(version, ttl, sent, finish, wall);
        }
        ++writes;
    }
    State& before(uint64_t version, int ttl) {
        scratch = {};
        scratch.version = version;
        if (ttl && version && mixed::timed(version - 1)) {
            auto& record = entry(version);
            if (record.version == version)
                return record;
            if (record.version < version)
                throw std::runtime_error("missing live write acknowledgment");
            // A newer interval could only replace this one after its deadline.
            scratch.expiring = scratch.missing = true;
        }
        return scratch;
    }
};

inline std::string little(uint64_t n) {
    std::string out(8, '\0');
    for (size_t i = 0; i < 8; ++i)
        out[i] = static_cast<char>(n >> (8 * i));
    return out;
}

struct Values {
    std::string seed;
    std::array<uint64_t, 4> fingerprint{};
    explicit Values(std::string_view hex) {
#ifdef TOWER_CLIENT_TLS
        if (hex.size() != 64)
            throw std::invalid_argument("expected 32-byte capacity seed");
        for (auto p = hex.data(); p != hex.data() + hex.size(); p += 2) {
            unsigned byte;
            auto [end, err] = std::from_chars(p, p + 2, byte, 16);
            if (err != std::errc{} || end != p + 2)
                throw std::invalid_argument("invalid capacity seed");
            seed += static_cast<char>(byte);
        }
        unsigned char digest[32];
        if (!EVP_Digest(seed.data(), seed.size(), digest, nullptr, EVP_sha256(), nullptr))
            throw std::runtime_error("capacity seed fingerprint failed");
        for (size_t i = 0; i < sizeof(digest); ++i)
            fingerprint[i / 8] |= uint64_t(digest[i]) << (8 * (i % 8));
#else
        throw std::invalid_argument("live capacity requires an OpenSSL build");
#endif
    }
    std::string payload(uint64_t id, uint64_t version) const {
#ifdef TOWER_CLIENT_TLS
        // Match powercheck.value(seed, id, seq). Initial sequence is 1.
        const auto input = seed + "value" + little(id) + little(version + 1);
        std::string out(8192, '\0');
        std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> ctx(EVP_MD_CTX_new(), EVP_MD_CTX_free);
        if (!ctx || !EVP_DigestInit_ex(ctx.get(), EVP_shake256(), nullptr) ||
            !EVP_DigestUpdate(ctx.get(), input.data(), input.size()) ||
            !EVP_DigestFinalXOF(ctx.get(), reinterpret_cast<unsigned char*>(out.data()), out.size()))
            throw std::runtime_error("capacity value generation failed");
        return out;
#else
        throw std::invalid_argument("live capacity requires an OpenSSL build");
#endif
    }
};
} // namespace bench::live
