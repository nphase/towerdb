// SPDX-License-Identifier: BUSL-1.1
// Platform-independent multi-group cluster topology, leader leases, and slot transfer codec.
#pragma once
#include "engine.hpp"
#include "resp.hpp"
#include <algorithm>
#include <array>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace tower::cluster {

enum class SlotScheme : uint8_t {
    hash65536 = 0,
    crc16_16384 = 1,
};

inline constexpr size_t total_slots = 65536;
inline constexpr size_t redis_cluster_slots = 16384;
inline constexpr size_t max_groups = 64;
inline constexpr size_t voters_per_group = 3;

inline constexpr size_t slot_count(SlotScheme scheme) noexcept {
    return scheme == SlotScheme::crc16_16384 ? redis_cluster_slots : total_slots;
}

inline constexpr const char* slot_scheme_name(SlotScheme scheme) noexcept {
    return scheme == SlotScheme::crc16_16384 ? "crc16_16384" : "hash65536";
}

// Standard Redis Cluster CRC16-CCITT (XMODEM: poly 0x1021, init 0x0000, no reflection/xorout).
inline constexpr std::array<uint16_t, 256> make_crc16_xmodem_table() noexcept {
    std::array<uint16_t, 256> table{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint16_t crc = static_cast<uint16_t>(i << 8);
        for (int bit = 0; bit < 8; ++bit) {
            if (crc & 0x8000u)
                crc = static_cast<uint16_t>((crc << 1) ^ 0x1021u);
            else
                crc = static_cast<uint16_t>(crc << 1);
        }
        table[i] = crc;
    }
    return table;
}

inline constexpr std::array<uint16_t, 256> crc16_xmodem_table = make_crc16_xmodem_table();

inline constexpr uint16_t crc16_xmodem(View data) noexcept {
    uint16_t crc = 0x0000u;
    for (char ch : data) {
        auto b = static_cast<uint8_t>(static_cast<unsigned char>(ch));
        crc = static_cast<uint16_t>((crc << 8) ^ crc16_xmodem_table[((crc >> 8) ^ b) & 0xffu]);
    }
    return crc;
}

// Redis Cluster hash-tag extraction: first '{' and first '}' after it with non-empty interior.
inline constexpr View hash_tag(View key) noexcept {
    auto open = key.find('{');
    if (open == View::npos)
        return key;
    auto close = key.find('}', open + 1);
    if (close == View::npos || close == open + 1)
        return key;
    return key.substr(open + 1, close - open - 1);
}

inline uint16_t slot_of(View key, SlotScheme scheme = SlotScheme::hash65536) {
    if (scheme == SlotScheme::crc16_16384)
        return static_cast<uint16_t>(crc16_xmodem(hash_tag(key)) & (redis_cluster_slots - 1));
    return static_cast<uint16_t>(hash_key(key) >> 48);
}

inline int client_port(int base_port, int voter_id) {
    return base_port + 10 + voter_id;
}

// Group 0 uses base + 1..3 (preserving single-group tower_cluster port layout).
// Additional groups use stride 16: base + g*16 + 1..3 (avoiding base + 11..13).
inline int raft_port(int base_port, size_t group_id, int voter_id) {
    return base_port + static_cast<int>(group_id) * 16 + voter_id;
}

inline void append_u16(std::string& out, uint16_t v) {
    out.push_back(static_cast<char>(v & 0xff));
    out.push_back(static_cast<char>((v >> 8) & 0xff));
}

inline void append_u32(std::string& out, uint32_t v) {
    for (int i = 0; i < 4; ++i)
        out.push_back(static_cast<char>((v >> (i * 8)) & 0xff));
}

inline void append_u64(std::string& out, uint64_t v) {
    for (int i = 0; i < 8; ++i)
        out.push_back(static_cast<char>((v >> (i * 8)) & 0xff));
}

inline uint16_t take_u16(View& data) {
    if (data.size() < 2)
        throw std::runtime_error("short u16");
    uint16_t v = static_cast<uint16_t>(static_cast<unsigned char>(data[0])) |
                 (static_cast<uint16_t>(static_cast<unsigned char>(data[1])) << 8);
    data.remove_prefix(2);
    return v;
}

inline uint32_t take_u32(View& data) {
    if (data.size() < 4)
        throw std::runtime_error("short u32");
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i)
        v |= static_cast<uint32_t>(static_cast<unsigned char>(data[i])) << (i * 8);
    data.remove_prefix(4);
    return v;
}

inline uint64_t take_u64(View& data) {
    if (data.size() < 8)
        throw std::runtime_error("short u64");
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i)
        v |= static_cast<uint64_t>(static_cast<unsigned char>(data[i])) << (i * 8);
    data.remove_prefix(8);
    return v;
}

inline bool is_read_only_command(View op) {
    return op == "GET" || op == "MGET" || op == "EXISTS" || op == "PTTL" || op == "TTL" ||
           op == "TOWER.SLOT" || op == "TOWER.OWNER" || op == "TOWER.GROUP";
}

inline bool is_keyed_command(View op) {
    return op == "GET" || op == "SET" || op == "DEL" || op == "UNLINK" || op == "EXISTS" ||
           op == "INCR" || op == "DECR" || op == "EXPIRE" || op == "PEXPIRE" || op == "TTL" ||
           op == "PTTL" || op == "MGET" || op == "MSET" || op == "MSETNX" ||
           op == "TOWER.SLOT" || op == "TOWER.OWNER" || op == "TOWER.GROUP" || op == "TOWER.MOVE";
}

struct SlotRange {
    uint16_t start = 0;
    uint16_t end = 0;
    uint8_t group = 0;
};

struct ClusterTopology {
    size_t group_count = 1;
    uint64_t epoch = 1;
    int base_port = 17000;
    std::array<std::string, voters_per_group> hosts{"127.0.0.1", "127.0.0.1", "127.0.0.1"};
    SlotScheme scheme = SlotScheme::hash65536;
    std::vector<uint8_t> slot_group;

    explicit ClusterTopology(size_t groups = 1, int base = 17000,
                             std::array<std::string, voters_per_group> peer_hosts = {
                                 "127.0.0.1", "127.0.0.1", "127.0.0.1"},
                             SlotScheme slot_scheme = SlotScheme::hash65536)
        : group_count(groups), epoch(1), base_port(base), hosts(std::move(peer_hosts)),
          scheme(slot_scheme), slot_group(slot_count(slot_scheme), 0) {
        if (!groups || groups > max_groups)
            throw std::invalid_argument("invalid cluster group count");
        const size_t nslots = slot_group.size();
        for (size_t s = 0; s < nslots; ++s)
            slot_group[s] = static_cast<uint8_t>((s * group_count) / nslots);
    }

    size_t num_slots() const { return slot_group.size(); }
    uint16_t slot_for_key(View key) const { return slot_of(key, scheme); }

    uint8_t group_of_slot(uint16_t slot) const {
        if (slot >= slot_group.size())
            throw std::out_of_range("slot out of range for topology scheme");
        return slot_group[slot];
    }

    uint8_t group_of_key(View key) const { return slot_group[slot_of(key, scheme)]; }

    bool reassign_slot(uint16_t slot, uint8_t dst_group, uint64_t new_epoch) {
        if (slot >= slot_group.size())
            throw std::out_of_range("invalid slot for topology scheme");
        if (dst_group >= group_count)
            throw std::invalid_argument("invalid target group");
        if (new_epoch <= epoch)
            return false;
        slot_group[slot] = dst_group;
        epoch = new_epoch;
        return true;
    }

    std::string moved_reply(uint16_t slot, int leader_id) const {
        if (slot >= slot_group.size())
            throw std::out_of_range("slot out of range for topology scheme");
        if (leader_id < 1 || leader_id > static_cast<int>(voters_per_group))
            return "-TRYAGAIN contact elected leader\r\n";
        return "-MOVED " + std::to_string(slot) + " " + hosts[leader_id - 1] + ":" +
               std::to_string(client_port(base_port, leader_id)) + "\r\n";
    }

    std::string moved_error(uint16_t slot, int leader_id) const {
        return moved_reply(slot, leader_id);
    }

    std::vector<SlotRange> ranges() const {
        std::vector<SlotRange> out;
        const size_t nslots = slot_group.size();
        size_t s = 0;
        while (s < nslots) {
            uint8_t g = slot_group[s];
            size_t e = s;
            while (e + 1 < nslots && slot_group[e + 1] == g)
                ++e;
            out.push_back({static_cast<uint16_t>(s), static_cast<uint16_t>(e), g});
            s = e + 1;
        }
        return out;
    }

    std::vector<SlotRange> slot_ranges() const { return ranges(); }

    // Format standard Redis CLUSTER SLOTS RESP2 array using per-group leader IDs (1..3, or 0 if unknown).
    std::string cluster_slots_resp(const std::vector<int>& group_leaders) const {
        auto r = ranges();
        std::string out = "*" + std::to_string(r.size()) + "\r\n";
        for (const auto& seg : r) {
            int leader = seg.group < group_leaders.size() ? group_leaders[seg.group] : 0;
            // Ordered voter list: leader first (if known), followed by replicas.
            std::vector<int> order;
            if (leader >= 1 && leader <= static_cast<int>(voters_per_group))
                order.push_back(leader);
            for (int v = 1; v <= static_cast<int>(voters_per_group); ++v)
                if (v != leader)
                    order.push_back(v);
            out += "*" + std::to_string(2 + order.size()) + "\r\n";
            out += integer(seg.start);
            out += integer(seg.end);
            for (int v : order) {
                std::string node_id = "g" + std::to_string(seg.group) + "-n" + std::to_string(v);
                out += "*3\r\n";
                out += bulk(hosts[v - 1]);
                out += integer(client_port(base_port, v));
                out += bulk(node_id);
            }
        }
        return out;
    }

    std::string summary(const std::vector<int>& group_leaders) const {
        std::string text = "epoch=" + std::to_string(epoch) +
                           " groups=" + std::to_string(group_count) +
                           " scheme=" + slot_scheme_name(scheme) +
                           " slots=" + std::to_string(slot_group.size()) + "\n";
        for (const auto& seg : ranges()) {
            int leader = seg.group < group_leaders.size() ? group_leaders[seg.group] : 0;
            text += "slot=" + std::to_string(seg.start) + "-" + std::to_string(seg.end) +
                    " group=" + std::to_string(seg.group) +
                    " leader=" + std::to_string(leader) + "\n";
        }
        return text;
    }

    std::string serialize_map() const {
        const size_t nslots = slot_group.size();
        std::string out;
        out.reserve(16 + nslots);
        append_u64(out, epoch);
        append_u64(out, group_count);
        out.append(reinterpret_cast<const char*>(slot_group.data()), nslots);
        return out;
    }

    void restore_map(View& data) {
        auto saved_epoch = take_u64(data);
        auto saved_groups = take_u64(data);
        const size_t nslots = slot_count(scheme);
        if (saved_groups != group_count || data.size() < nslots)
            throw std::runtime_error("cluster topology mismatch");
        slot_group.resize(nslots);
        for (size_t i = 0; i < nslots; ++i) {
            auto g = static_cast<unsigned char>(data[i]);
            if (g >= group_count)
                throw std::runtime_error("invalid slot group in snapshot");
            slot_group[i] = g;
        }
        data.remove_prefix(nslots);
        epoch = saved_epoch;
    }
};

// Monotonic leader lease anchored on monotonic_wall_ms() to serve linearizable reads
// without Raft log appends when the lease is bounded strictly below election timeout.
struct LeaderLease {
    uint64_t lease_ms = 0;
    uint64_t term = 0;
    uint64_t valid_until_ms = 0;

    explicit LeaderLease(uint64_t duration_ms = 0) : lease_ms(duration_ms) {}

    void renew(uint64_t current_term, uint64_t now_ms) {
        if (!lease_ms || !current_term)
            return;
        if (current_term != term) {
            term = current_term;
            valid_until_ms = now_ms + lease_ms;
            return;
        }
        valid_until_ms = std::max(valid_until_ms, now_ms + lease_ms);
    }

    bool active(uint64_t current_term, bool is_leader, uint64_t now_ms) const {
        return lease_ms > 0 && is_leader && current_term > 0 && current_term == term &&
               now_ms < valid_until_ms;
    }

    void revoke() {
        term = 0;
        valid_until_ms = 0;
    }
};

// Checksummed binary payload for cross-group slot transfer (TOWER.FENCE -> TOWER.IMPORT).
struct SlotTransfer {
    uint16_t slot = 0;
    uint8_t src_group = 0;
    uint8_t dst_group = 0;
    uint64_t new_epoch = 0;
    SlotScheme scheme = SlotScheme::hash65536;
    std::vector<Record> records;

    std::string encode() const {
        std::string out = (scheme == SlotScheme::hash65536) ? "TWRXFER1" : "TWRXFER2";
        if (scheme != SlotScheme::hash65536)
            out.push_back(static_cast<char>(static_cast<uint8_t>(scheme)));
        append_u16(out, slot);
        out.push_back(static_cast<char>(src_group));
        out.push_back(static_cast<char>(dst_group));
        append_u64(out, new_epoch);
        append_u64(out, records.size());
        for (const auto& r : records) {
            append_u64(out, r.expires);
            append_u64(out, r.key.size());
            append_u64(out, r.value.size());
            out += r.key;
            out += r.value;
        }
        append_u64(out, hash_key(out));
        return out;
    }

    static SlotTransfer decode(View data, std::optional<SlotScheme> expected_scheme = std::nullopt) {
        const bool v1 = data.starts_with("TWRXFER1");
        const bool v2 = data.starts_with("TWRXFER2");
        const size_t min_size = 8 + (v2 ? 1 : 0) + 2 + 2 + 8 + 8 + 8;
        if ((!v1 && !v2) || data.size() < min_size)
            throw std::runtime_error("invalid slot transfer header");
        auto trailer = data.substr(data.size() - 8);
        data.remove_suffix(8);
        if (take_u64(trailer) != hash_key(data))
            throw std::runtime_error("slot transfer checksum mismatch");
        data.remove_prefix(8);
        SlotTransfer out;
        if (v2) {
            auto raw_scheme = static_cast<uint8_t>(static_cast<unsigned char>(data[0]));
            data.remove_prefix(1);
            if (raw_scheme > static_cast<uint8_t>(SlotScheme::crc16_16384))
                throw std::runtime_error("invalid slot scheme in slot transfer");
            out.scheme = static_cast<SlotScheme>(raw_scheme);
        } else {
            out.scheme = SlotScheme::hash65536;
        }
        if (expected_scheme.has_value() && out.scheme != *expected_scheme)
            throw std::runtime_error("slot transfer scheme mismatch");
        out.slot = take_u16(data);
        if (out.slot >= slot_count(out.scheme))
            throw std::runtime_error("slot transfer slot out of range for scheme");
        out.src_group = static_cast<uint8_t>(static_cast<unsigned char>(data[0]));
        out.dst_group = static_cast<uint8_t>(static_cast<unsigned char>(data[1]));
        data.remove_prefix(2);
        out.new_epoch = take_u64(data);
        auto count = take_u64(data);
        out.records.reserve(static_cast<size_t>(std::min<uint64_t>(count, 1000000)));
        for (uint64_t i = 0; i < count; ++i) {
            auto exp = take_u64(data);
            auto klen = take_u64(data);
            auto vlen = take_u64(data);
            if (klen > 256 || vlen > 8192 || klen + vlen > data.size())
                throw std::runtime_error("corrupt record in slot transfer");
            auto k = data.substr(0, klen);
            auto v = data.substr(klen, vlen);
            data.remove_prefix(klen + vlen);
            if (slot_of(k, out.scheme) != out.slot)
                throw std::runtime_error("slot transfer key belongs to wrong slot");
            out.records.push_back({std::string(k), std::string(v), exp, false});
        }
        if (!data.empty())
            throw std::runtime_error("trailing bytes in slot transfer");
        return out;
    }
};

inline std::string encode_raft_payload(uint64_t now_ms, View resp_frame) {
    std::string payload;
    payload.reserve(((8 + resp_frame.size() + 7) / 8) * 8);
    append_u64(payload, now_ms);
    payload.append(resp_frame.data(), resp_frame.size());
    payload.resize((payload.size() + 7) / 8 * 8, 0);
    return payload;
}

} // namespace tower::cluster
