// SPDX-License-Identifier: BUSL-1.1
// Platform-independent Raft Group 0 metadata control-plane state machine.
// Manages cluster membership, namespace durability policies, declustered core-affine
// partition placement, ISR tracking, lease-fenced failover, and atomic rebalancing.
#pragma once
#include "cluster_topology.hpp"
#include <algorithm>
#include <charconv>
#include <cstdint>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace tower::cluster {

enum class DurabilityTier : uint8_t {
    durable = 0,
    periodic = 1,
    async = 2,
};

inline constexpr const char* durability_tier_name(DurabilityTier tier) noexcept {
    switch (tier) {
    case DurabilityTier::durable:
        return "durable";
    case DurabilityTier::periodic:
        return "periodic";
    case DurabilityTier::async:
        return "async";
    }
    return "unknown";
}

inline std::optional<DurabilityTier> parse_durability_tier(View s) {
    auto u = upper(s);
    if (u == "DURABLE" || u == "SC")
        return DurabilityTier::durable;
    if (u == "PERIODIC")
        return DurabilityTier::periodic;
    if (u == "ASYNC" || u == "AP")
        return DurabilityTier::async;
    return std::nullopt;
}

struct NodeInfo {
    int node_id = 0;
    std::string host;
    int client_port = 0;
    int repl_port = 0;
    uint32_t owner_cores = 1;
    bool alive = true;
    uint64_t last_heartbeat_ms = 0;

    bool operator==(const NodeInfo&) const = default;
};

struct NamespacePolicyMeta {
    std::string name;
    DurabilityTier durability = DurabilityTier::durable;
    uint64_t flush_interval_ms = 0;
    uint64_t default_ttl_ms = 0;

    bool operator==(const NamespacePolicyMeta&) const = default;
};

struct PartitionPlacement {
    uint32_t partition_id = 0;
    uint64_t epoch = 1;
    int primary_node = 0;
    uint32_t owner_core = 0;
    std::vector<int> replicas; // All replicas holding this partition (primary first, unique)
    std::vector<int> isr;      // In-Sync Replicas (non-empty subset of replicas)
    uint64_t lease_until_ms = 0;
    uint16_t slot_lo = 0;
    uint16_t slot_hi = 0;
    bool has_explicit_slots = false;

    bool operator==(const PartitionPlacement&) const = default;
};

struct Group0State {
    static constexpr View snapshot_magic = "TWRG0_1";
    static constexpr View ext_magic = "EXT2";
    static constexpr uint32_t max_owner_cores = 1024;
    static constexpr size_t max_host_len = 256;
    static constexpr size_t max_ns_name_len = 128;

    uint64_t topology_epoch = 0;
    SlotScheme slot_scheme = SlotScheme::crc16_16384;
    uint32_t partition_count = 0;
    uint32_t replication_factor = 3;
    uint64_t default_lease_ms = 500;
    uint64_t heartbeat_timeout_ms = 3000;

    std::map<int, NodeInfo> nodes;
    std::map<std::string, NamespacePolicyMeta> namespaces;
    std::vector<PartitionPlacement> partitions;
    std::map<uint16_t, uint32_t> migrating_slots; // slot -> target partition_id for -ASK redirection

    explicit Group0State(SlotScheme scheme = SlotScheme::crc16_16384,
                         uint64_t lease_ms = 500,
                         uint64_t hb_timeout_ms = 3000)
        : slot_scheme(scheme), default_lease_ms(lease_ms), heartbeat_timeout_ms(hb_timeout_ms) {}

    bool operator==(const Group0State&) const = default;

    // Exact bijection between slot [0..S-1] and partition [0..P-1].
    uint32_t partition_of_slot(uint16_t slot) const {
        if (partitions.empty())
            throw std::runtime_error("partitions not initialized");
        const size_t nslots = slot_count(slot_scheme);
        if (slot >= nslots)
            throw std::out_of_range("slot out of range for Group0 slot scheme");
        if (partitions[0].has_explicit_slots) {
            for (const auto& p : partitions) {
                if (slot >= p.slot_lo && slot <= p.slot_hi)
                    return p.partition_id;
            }
        }
        return static_cast<uint32_t>((static_cast<uint64_t>(slot) * partitions.size()) / nslots);
    }

    uint32_t partition_of_key(View key) const {
        return partition_of_slot(slot_of(key, slot_scheme));
    }

    std::pair<uint16_t, uint16_t> slot_range_of_partition(uint32_t pid) const {
        if (pid >= partitions.size())
            throw std::out_of_range("partition_id out of range");
        if (partitions[pid].has_explicit_slots)
            return {partitions[pid].slot_lo, partitions[pid].slot_hi};
        const uint64_t S = slot_count(slot_scheme);
        const uint64_t P = partitions.size();
        const uint64_t start = pid == 0 ? 0 : (static_cast<uint64_t>(pid) * S + P - 1) / P;
        const uint64_t end = ((static_cast<uint64_t>(pid) + 1) * S + P - 1) / P - 1;
        return {static_cast<uint16_t>(start), static_cast<uint16_t>(end)};
    }

    std::string ask_reply(uint16_t slot) const {
        auto mit = migrating_slots.find(slot);
        if (mit == migrating_slots.end() || mit->second >= partitions.size())
            return moved_reply(slot);
        const auto& dst = partitions[mit->second];
        auto nit = nodes.find(dst.primary_node);
        if (nit == nodes.end())
            return "-TRYAGAIN migration target unknown\r\n";
        return "-ASK " + std::to_string(slot) + " " + nit->second.host + ":" +
               std::to_string(nit->second.client_port) + "\r\n";
    }

    std::string moved_reply(uint16_t slot) const {
        if (partitions.empty())
            return "-TRYAGAIN partitions not initialized\r\n";
        const size_t nslots = slot_count(slot_scheme);
        if (slot >= nslots)
            throw std::out_of_range("slot out of range for Group0 slot scheme");
        const auto& part = partitions[partition_of_slot(slot)];
        auto it = nodes.find(part.primary_node);
        if (it == nodes.end())
            return "-TRYAGAIN primary node unknown\r\n";
        return "-MOVED " + std::to_string(slot) + " " + it->second.host + ":" +
               std::to_string(it->second.client_port) + "\r\n";
    }

    std::string moved_error(uint16_t slot) const { return moved_reply(slot); }

    std::string topology_summary() const {
        std::string out = "topology_epoch=" + std::to_string(topology_epoch) +
                          " scheme=" + slot_scheme_name(slot_scheme) +
                          " slots=" + std::to_string(slot_count(slot_scheme)) +
                          " partitions=" + std::to_string(partitions.size()) +
                          " rf=" + std::to_string(replication_factor) +
                          " nodes=" + std::to_string(nodes.size()) +
                          " namespaces=" + std::to_string(namespaces.size()) + "\n";
        for (const auto& [id, n] : nodes) {
            out += "node=" + std::to_string(id) +
                   " host=" + n.host +
                   " client_port=" + std::to_string(n.client_port) +
                   " repl_port=" + std::to_string(n.repl_port) +
                   " cores=" + std::to_string(n.owner_cores) +
                   " alive=" + std::string(n.alive ? "1" : "0") +
                   " heartbeat_ms=" + std::to_string(n.last_heartbeat_ms) + "\n";
        }
        for (const auto& [name, ns] : namespaces) {
            out += "ns=" + name +
                   " durability=" + durability_tier_name(ns.durability) +
                   " flush_ms=" + std::to_string(ns.flush_interval_ms) +
                   " default_ttl_ms=" + std::to_string(ns.default_ttl_ms) + "\n";
        }
        for (const auto& p : partitions) {
            auto [s, e] = slot_range_of_partition(p.partition_id);
            out += "part=" + std::to_string(p.partition_id) +
                   " slots=" + std::to_string(s) + "-" + std::to_string(e) +
                   " epoch=" + std::to_string(p.epoch) +
                   " primary=" + std::to_string(p.primary_node) + ":" + std::to_string(p.owner_core) +
                   " replicas=" + join_ints(p.replicas) +
                   " isr=" + join_ints(p.isr) +
                   " lease_until=" + std::to_string(p.lease_until_ms) + "\n";
        }
        return out;
    }

    static std::string cluster_node_hex_id(int node_id) {
        static constexpr char kHex[] = "0123456789abcdef";
        std::string out(40, '0');
        uint64_t v = static_cast<uint32_t>(node_id);
        for (size_t i = 0; i < 8; ++i) {
            out[39 - i] = kHex[v & 0xfu];
            v >>= 4;
        }
        return out;
    }

    // Standard Redis Cluster CLUSTER NODES RESP2 bulk string.
    std::string cluster_nodes_resp(int self_node_id) const {
        std::string body;
        for (const auto& [id, n] : nodes) {
            std::vector<std::pair<uint16_t, uint16_t>> owned_ranges;
            int first_master = 0;
            for (const auto& p : partitions) {
                if (p.primary_node == id) {
                    owned_ranges.push_back(slot_range_of_partition(p.partition_id));
                } else if (first_master == 0 && contains_id(p.replicas, id) && p.primary_node > 0) {
                    first_master = p.primary_node;
                }
            }

            const bool is_master = partitions.empty() || !owned_ranges.empty() || first_master == 0;
            const int cport = n.repl_port > 0 ? n.repl_port : (n.client_port + 10000);

            std::string flags;
            if (id == self_node_id)
                flags += "myself,";
            flags += is_master ? "master" : "slave";
            if (!n.alive)
                flags += ",fail";

            std::string master_id = "-";
            if (!is_master && first_master > 0)
                master_id = cluster_node_hex_id(first_master);

            body += cluster_node_hex_id(id);
            body.push_back(' ');
            body += n.host + ":" + std::to_string(n.client_port) + "@" + std::to_string(cport);
            body.push_back(' ');
            body += flags;
            body.push_back(' ');
            body += master_id;
            body += " 0 ";
            body += std::to_string(n.last_heartbeat_ms);
            body.push_back(' ');
            body += std::to_string(topology_epoch);
            body.push_back(' ');
            body += n.alive ? "connected" : "disconnected";
            if (is_master) {
                for (const auto& [s, e] : owned_ranges) {
                    body.push_back(' ');
                    if (s == e)
                        body += std::to_string(s);
                    else
                        body += std::to_string(s) + "-" + std::to_string(e);
                }
            }
            body.push_back('\n');
        }
        return bulk(body);
    }

    // Standard Redis Cluster CLUSTER INFO RESP2 bulk string.
    std::string cluster_info_resp() const {
        uint64_t slots_assigned = 0;
        uint64_t slots_ok = 0;
        uint64_t slots_fail = 0;
        std::set<int> masters;
        for (const auto& p : partitions) {
            auto [s, e] = slot_range_of_partition(p.partition_id);
            const uint64_t nslots = static_cast<uint64_t>(e) - static_cast<uint64_t>(s) + 1;
            slots_assigned += nslots;
            if (p.primary_node > 0)
                masters.insert(p.primary_node);
            auto it = nodes.find(p.primary_node);
            if (it != nodes.end() && it->second.alive)
                slots_ok += nslots;
            else
                slots_fail += nslots;
        }
        const bool ok = !partitions.empty() && slots_fail == 0;
        std::string body;
        body += "cluster_state:" + std::string(ok ? "ok" : "fail") + "\r\n";
        body += "cluster_slots_assigned:" + std::to_string(slots_assigned) + "\r\n";
        body += "cluster_slots_ok:" + std::to_string(slots_ok) + "\r\n";
        body += "cluster_slots_pfail:0\r\n";
        body += "cluster_slots_fail:" + std::to_string(slots_fail) + "\r\n";
        body += "cluster_known_nodes:" + std::to_string(nodes.size()) + "\r\n";
        body += "cluster_size:" + std::to_string(masters.size()) + "\r\n";
        body += "cluster_current_epoch:" + std::to_string(topology_epoch) + "\r\n";
        body += "cluster_my_epoch:" + std::to_string(topology_epoch) + "\r\n";
        return bulk(body);
    }

    // Deterministically picks the lowest-ID alive node in p.isr other than p.primary_node (or 0).
    int pick_failover_target(uint32_t pid) const {
        if (pid >= partitions.size())
            return 0;
        const auto& p = partitions[pid];
        int best = 0;
        for (int cand : p.isr) {
            if (cand == p.primary_node)
                continue;
            auto it = nodes.find(cand);
            if (it != nodes.end() && it->second.alive) {
                if (best == 0 || cand < best)
                    best = cand;
            }
        }
        return best;
    }

    // Returns partition IDs whose primary is dead/timed-out, lease has expired,
    // and at least one other alive node exists in p.isr.
    std::vector<uint32_t> stale_primaries_for_failover(uint64_t now_ms) const {
        std::vector<uint32_t> stale;
        for (const auto& p : partitions) {
            if (p.lease_until_ms > now_ms)
                continue;
            bool primary_dead = false;
            auto it = nodes.find(p.primary_node);
            if (it == nodes.end() || !it->second.alive) {
                primary_dead = true;
            } else if (heartbeat_timeout_ms > 0 && it->second.last_heartbeat_ms > 0 &&
                       now_ms > it->second.last_heartbeat_ms &&
                       (now_ms - it->second.last_heartbeat_ms) > heartbeat_timeout_ms) {
                primary_dead = true;
            }
            if (!primary_dead)
                continue;
            if (pick_failover_target(p.partition_id) != 0)
                stale.push_back(p.partition_id);
        }
        return stale;
    }

    // Standard Redis Cluster CLUSTER SLOTS RESP2 array.
    std::string cluster_slots_resp() const {
        std::string out = "*" + std::to_string(partitions.size()) + "\r\n";
        for (const auto& p : partitions) {
            auto [s, e] = slot_range_of_partition(p.partition_id);
            std::vector<int> ordered;
            if (nodes.contains(p.primary_node))
                ordered.push_back(p.primary_node);
            for (int r : p.replicas) {
                if (r != p.primary_node && nodes.contains(r))
                    ordered.push_back(r);
            }
            out += "*" + std::to_string(2 + ordered.size()) + "\r\n";
            out += integer(s);
            out += integer(e);
            for (size_t i = 0; i < ordered.size(); ++i) {
                const auto& info = nodes.at(ordered[i]);
                std::string nid = "n" + std::to_string(info.node_id);
                if (i == 0 && info.node_id == p.primary_node)
                    nid += "-c" + std::to_string(p.owner_core);
                out += "*3\r\n";
                out += bulk(info.host);
                out += integer(info.client_port);
                out += bulk(nid);
            }
        }
        return out;
    }

    // Deterministic replicated command applier.
    std::string apply(const Args& args, uint64_t now_ms) {
        if (args.empty())
            return "-ERR empty group0 command\r\n";
        const std::string op = upper(args[0]);
        if (op == "G0.REGISTER")
            return apply_register(args, now_ms);
        if (op == "G0.HEARTBEAT")
            return apply_heartbeat(args, now_ms);
        if (op == "G0.SWEEP_DEAD")
            return apply_sweep_dead(args, now_ms);
        if (op == "G0.CONFIGURE_NS")
            return apply_configure_ns(args);
        if (op == "G0.INIT_PARTITIONS")
            return apply_init_partitions(args);
        if (op == "G0.SET_ISR")
            return apply_set_isr(args);
        if (op == "G0.JOIN_ISR")
            return apply_join_isr(args);
        if (op == "G0.ADD_REPLICA")
            return apply_add_replica(args);
        if (op == "G0.REMOVE_REPLICA")
            return apply_remove_replica(args);
        if (op == "G0.RENEW_LEASE")
            return apply_renew_lease(args, now_ms);
        if (op == "G0.PROMOTE" || op == "G0.FAILOVER")
            return apply_promote(args, now_ms);
        if (op == "G0.REBALANCE")
            return apply_rebalance(args);
        if (op == "G0.SPLIT_PARTITION")
            return apply_split_partition(args);
        if (op == "G0.SET_MIGRATING")
            return apply_set_migrating(args);
        if (op == "G0.CLEAR_MIGRATING")
            return apply_clear_migrating(args);
        if (op == "G0.TOPOLOGY")
            return args.size() == 1 ? bulk(topology_summary()) : "-ERR wrong number of arguments\r\n";
        if (op == "G0.CLUSTER_SLOTS")
            return args.size() == 1 ? cluster_slots_resp() : "-ERR wrong number of arguments\r\n";
        if (op == "G0.CLUSTER_NODES") {
            if (args.size() == 1)
                return cluster_nodes_resp(0);
            if (args.size() == 2) {
                int self_id = 0;
                if (!parse_int(args[1], self_id))
                    return "-ERR invalid node_id\r\n";
                return cluster_nodes_resp(self_id);
            }
            return "-ERR wrong number of arguments\r\n";
        }
        if (op == "G0.CLUSTER_INFO")
            return args.size() == 1 ? cluster_info_resp() : "-ERR wrong number of arguments\r\n";
        return "-ERR unknown group0 command\r\n";
    }

    // Deterministic binary snapshot with TWRG0_1 magic and trailing 64-bit checksum.
    std::string snapshot() const {
        std::string out;
        out.append(snapshot_magic.data(), snapshot_magic.size());
        out.push_back(static_cast<char>(static_cast<uint8_t>(slot_scheme)));
        append_u64(out, topology_epoch);
        append_u32(out, partition_count);
        append_u32(out, replication_factor);
        append_u64(out, default_lease_ms);
        append_u64(out, heartbeat_timeout_ms);

        append_u32(out, static_cast<uint32_t>(nodes.size()));
        for (const auto& [id, n] : nodes) {
            append_u32(out, static_cast<uint32_t>(id));
            append_u32(out, static_cast<uint32_t>(n.host.size()));
            out.append(n.host.data(), n.host.size());
            append_u32(out, static_cast<uint32_t>(n.client_port));
            append_u32(out, static_cast<uint32_t>(n.repl_port));
            append_u32(out, n.owner_cores);
            out.push_back(static_cast<char>(n.alive ? 1 : 0));
            append_u64(out, n.last_heartbeat_ms);
        }

        append_u32(out, static_cast<uint32_t>(namespaces.size()));
        for (const auto& [name, ns] : namespaces) {
            append_u32(out, static_cast<uint32_t>(name.size()));
            out.append(name.data(), name.size());
            out.push_back(static_cast<char>(static_cast<uint8_t>(ns.durability)));
            append_u64(out, ns.flush_interval_ms);
            append_u64(out, ns.default_ttl_ms);
        }

        append_u32(out, static_cast<uint32_t>(partitions.size()));
        for (const auto& p : partitions) {
            append_u32(out, p.partition_id);
            append_u64(out, p.epoch);
            append_u32(out, static_cast<uint32_t>(p.primary_node));
            append_u32(out, p.owner_core);
            append_u64(out, p.lease_until_ms);
            append_u32(out, static_cast<uint32_t>(p.replicas.size()));
            for (int r : p.replicas)
                append_u32(out, static_cast<uint32_t>(r));
            append_u32(out, static_cast<uint32_t>(p.isr.size()));
            for (int r : p.isr)
                append_u32(out, static_cast<uint32_t>(r));
        }

        const bool has_ext =
            (!partitions.empty() && partitions[0].has_explicit_slots) || !migrating_slots.empty();
        if (has_ext) {
            out.append(ext_magic.data(), ext_magic.size());
            append_u32(out, static_cast<uint32_t>(partitions.size()));
            for (const auto& p : partitions) {
                const auto [lo, hi] = slot_range_of_partition(p.partition_id);
                out.push_back(static_cast<char>(p.has_explicit_slots ? 1 : 0));
                append_u32(out, lo);
                append_u32(out, hi);
            }
            append_u32(out, static_cast<uint32_t>(migrating_slots.size()));
            for (const auto& [slot, dst_pid] : migrating_slots) {
                append_u32(out, slot);
                append_u32(out, dst_pid);
            }
        }

        append_u64(out, hash_key(out));
        return out;
    }

    // Strongly exception-safe binary restore validating magic, checksum, bounds, and invariants.
    void restore(View data) {
        constexpr size_t min_size = snapshot_magic.size() + 1 + 8 + 4 + 4 + 8 + 8 + 4 + 4 + 4 + 8;
        if (data.size() < min_size || !data.starts_with(snapshot_magic))
            throw std::runtime_error("invalid group0 snapshot header");
        auto trailer = data.substr(data.size() - 8);
        data.remove_suffix(8);
        if (take_u64(trailer) != hash_key(data))
            throw std::runtime_error("group0 snapshot checksum mismatch");
        data.remove_prefix(snapshot_magic.size());

        Group0State tmp;
        auto raw_scheme = take_u8(data);
        if (raw_scheme > static_cast<uint8_t>(SlotScheme::crc16_16384))
            throw std::runtime_error("invalid slot scheme in group0 snapshot");
        tmp.slot_scheme = static_cast<SlotScheme>(raw_scheme);
        tmp.topology_epoch = take_u64(data);
        tmp.partition_count = take_u32(data);
        tmp.replication_factor = take_u32(data);
        tmp.default_lease_ms = take_u64(data);
        tmp.heartbeat_timeout_ms = take_u64(data);

        const uint32_t n_nodes = take_u32(data);
        if (n_nodes > 65536)
            throw std::runtime_error("excessive node count in group0 snapshot");
        for (uint32_t i = 0; i < n_nodes; ++i) {
            NodeInfo n;
            uint32_t raw_id = take_u32(data);
            if (raw_id == 0 || raw_id > static_cast<uint32_t>(std::numeric_limits<int>::max()))
                throw std::runtime_error("invalid node_id in group0 snapshot");
            n.node_id = static_cast<int>(raw_id);
            uint32_t hlen = take_u32(data);
            if (hlen == 0 || hlen > max_host_len || hlen > data.size())
                throw std::runtime_error("invalid host in group0 snapshot");
            n.host.assign(data.data(), hlen);
            data.remove_prefix(hlen);
            uint32_t cp = take_u32(data);
            uint32_t rp = take_u32(data);
            if (cp == 0 || cp > 65535 || rp == 0 || rp > 65535)
                throw std::runtime_error("invalid port in group0 snapshot");
            n.client_port = static_cast<int>(cp);
            n.repl_port = static_cast<int>(rp);
            n.owner_cores = take_u32(data);
            if (n.owner_cores == 0 || n.owner_cores > max_owner_cores)
                throw std::runtime_error("invalid owner_cores in group0 snapshot");
            uint8_t alive_b = take_u8(data);
            if (alive_b > 1)
                throw std::runtime_error("invalid alive flag in group0 snapshot");
            n.alive = alive_b != 0;
            n.last_heartbeat_ms = take_u64(data);
            if (!tmp.nodes.emplace(n.node_id, std::move(n)).second)
                throw std::runtime_error("duplicate node_id in group0 snapshot");
        }

        const uint32_t n_ns = take_u32(data);
        if (n_ns > 65536)
            throw std::runtime_error("excessive namespace count in group0 snapshot");
        for (uint32_t i = 0; i < n_ns; ++i) {
            NamespacePolicyMeta ns;
            uint32_t nlen = take_u32(data);
            if (nlen == 0 || nlen > max_ns_name_len || nlen > data.size())
                throw std::runtime_error("invalid namespace name in group0 snapshot");
            ns.name.assign(data.data(), nlen);
            data.remove_prefix(nlen);
            uint8_t tier = take_u8(data);
            if (tier > static_cast<uint8_t>(DurabilityTier::async))
                throw std::runtime_error("invalid durability tier in group0 snapshot");
            ns.durability = static_cast<DurabilityTier>(tier);
            ns.flush_interval_ms = take_u64(data);
            ns.default_ttl_ms = take_u64(data);
            if (!tmp.namespaces.emplace(ns.name, std::move(ns)).second)
                throw std::runtime_error("duplicate namespace in group0 snapshot");
        }

        const uint32_t n_parts = take_u32(data);
        if (n_parts != tmp.partition_count || n_parts > slot_count(tmp.slot_scheme))
            throw std::runtime_error("partition count mismatch in group0 snapshot");
        if (static_cast<size_t>(n_parts) * 32 > data.size())
            throw std::runtime_error("truncated partitions in group0 snapshot");
        if (n_parts > 0 && tmp.replication_factor == 0)
            throw std::runtime_error("invalid replication_factor in group0 snapshot");
        tmp.partitions.reserve(n_parts);
        for (uint32_t i = 0; i < n_parts; ++i) {
            PartitionPlacement p;
            p.partition_id = take_u32(data);
            if (p.partition_id != i)
                throw std::runtime_error("non-sequential partition_id in group0 snapshot");
            p.epoch = take_u64(data);
            if (p.epoch == 0)
                throw std::runtime_error("invalid partition epoch in group0 snapshot");
            uint32_t raw_primary = take_u32(data);
            if (raw_primary == 0 || raw_primary > static_cast<uint32_t>(std::numeric_limits<int>::max()))
                throw std::runtime_error("invalid primary_node in group0 snapshot");
            p.primary_node = static_cast<int>(raw_primary);
            auto nit = tmp.nodes.find(p.primary_node);
            if (nit == tmp.nodes.end())
                throw std::runtime_error("unknown primary_node in group0 snapshot");
            p.owner_core = take_u32(data);
            if (p.owner_core >= nit->second.owner_cores)
                throw std::runtime_error("owner_core out of range in group0 snapshot");
            p.lease_until_ms = take_u64(data);

            uint32_t rcount = take_u32(data);
            if (rcount == 0 || rcount > tmp.nodes.size())
                throw std::runtime_error("invalid replica count in group0 snapshot");
            std::set<int> rset;
            p.replicas.reserve(rcount);
            for (uint32_t r = 0; r < rcount; ++r) {
                uint32_t raw_r = take_u32(data);
                if (raw_r == 0 || raw_r > static_cast<uint32_t>(std::numeric_limits<int>::max()))
                    throw std::runtime_error("invalid replica id in group0 snapshot");
                int rid = static_cast<int>(raw_r);
                if (!tmp.nodes.contains(rid) || !rset.insert(rid).second)
                    throw std::runtime_error("unknown or duplicate replica in group0 snapshot");
                p.replicas.push_back(rid);
            }
            if (!rset.contains(p.primary_node))
                throw std::runtime_error("primary_node missing from replicas in group0 snapshot");

            uint32_t icount = take_u32(data);
            if (icount == 0 || icount > rcount)
                throw std::runtime_error("invalid isr count in group0 snapshot");
            std::set<int> iset;
            p.isr.reserve(icount);
            for (uint32_t r = 0; r < icount; ++r) {
                uint32_t raw_i = take_u32(data);
                if (raw_i == 0 || raw_i > static_cast<uint32_t>(std::numeric_limits<int>::max()))
                    throw std::runtime_error("invalid isr id in group0 snapshot");
                int iid = static_cast<int>(raw_i);
                if (!rset.contains(iid) || !iset.insert(iid).second)
                    throw std::runtime_error("isr member not in replicas in group0 snapshot");
                p.isr.push_back(iid);
            }
            tmp.partitions.push_back(std::move(p));
        }

        if (data.starts_with(ext_magic)) {
            data.remove_prefix(ext_magic.size());
            const uint32_t ext_parts = take_u32(data);
            if (ext_parts != tmp.partitions.size())
                throw std::runtime_error("ext partition count mismatch in group0 snapshot");
            for (uint32_t i = 0; i < ext_parts; ++i) {
                uint8_t exp = take_u8(data);
                uint32_t lo = take_u32(data);
                uint32_t hi = take_u32(data);
                if (exp > 1 || lo > hi || hi >= slot_count(tmp.slot_scheme))
                    throw std::runtime_error("invalid slot range in group0 snapshot");
                tmp.partitions[i].has_explicit_slots = (exp != 0);
                tmp.partitions[i].slot_lo = static_cast<uint16_t>(lo);
                tmp.partitions[i].slot_hi = static_cast<uint16_t>(hi);
            }
            const uint32_t n_mig = take_u32(data);
            if (n_mig > slot_count(tmp.slot_scheme))
                throw std::runtime_error("excessive migrating slots in group0 snapshot");
            for (uint32_t i = 0; i < n_mig; ++i) {
                uint32_t s = take_u32(data);
                uint32_t dst = take_u32(data);
                if (s >= slot_count(tmp.slot_scheme) || dst >= tmp.partitions.size())
                    throw std::runtime_error("invalid migrating slot in group0 snapshot");
                tmp.migrating_slots[static_cast<uint16_t>(s)] = dst;
            }
        }

        if (!data.empty())
            throw std::runtime_error("trailing bytes in group0 snapshot");
        *this = std::move(tmp);
    }

  private:
    static uint8_t take_u8(View& data) {
        if (data.empty())
            throw std::runtime_error("short u8");
        auto v = static_cast<uint8_t>(static_cast<unsigned char>(data[0]));
        data.remove_prefix(1);
        return v;
    }

    template <class T> static bool parse_int(View s, T& out) {
        if (s.empty())
            return false;
        auto end = s.data() + s.size();
        auto r = std::from_chars(s.data(), end, out);
        return r.ec == std::errc{} && r.ptr == end;
    }

    static std::string join_ints(const std::vector<int>& vals) {
        std::string s;
        for (size_t i = 0; i < vals.size(); ++i) {
            if (i)
                s.push_back(',');
            s += std::to_string(vals[i]);
        }
        return s;
    }

    static bool contains_id(const std::vector<int>& vals, int id) {
        return std::find(vals.begin(), vals.end(), id) != vals.end();
    }

    static bool valid_token(View s, size_t max_len) {
        if (s.empty() || s.size() > max_len)
            return false;
        for (char c : s) {
            auto uc = static_cast<unsigned char>(c);
            if (uc <= 0x20 || uc == 0x7f)
                return false;
        }
        return true;
    }

    uint32_t least_loaded_core(int node_id) const {
        const auto& info = nodes.at(node_id);
        std::vector<uint32_t> loads(info.owner_cores, 0);
        for (const auto& p : partitions) {
            if (p.primary_node == node_id && p.owner_core < loads.size())
                ++loads[p.owner_core];
        }
        return static_cast<uint32_t>(
            std::distance(loads.begin(), std::min_element(loads.begin(), loads.end())));
    }

    // G0.REGISTER <node_id> <host> <client_port> <repl_port> <owner_cores>
    std::string apply_register(const Args& args, uint64_t now_ms) {
        if (args.size() != 6)
            return "-ERR usage: G0.REGISTER node_id host client_port repl_port owner_cores\r\n";
        int node_id = 0, cport = 0, rport = 0;
        uint32_t cores = 0;
        if (!parse_int(args[1], node_id) || node_id <= 0)
            return "-ERR invalid node_id\r\n";
        if (!valid_token(args[2], max_host_len))
            return "-ERR invalid host\r\n";
        if (!parse_int(args[3], cport) || cport < 1 || cport > 65535)
            return "-ERR invalid client_port\r\n";
        if (!parse_int(args[4], rport) || rport < 1 || rport > 65535)
            return "-ERR invalid repl_port\r\n";
        if (!parse_int(args[5], cores) || cores == 0 || cores > max_owner_cores)
            return "-ERR invalid owner_cores\r\n";

        // Do not shrink owner_cores below an already assigned partition owner_core on this node.
        for (const auto& p : partitions) {
            if (p.primary_node == node_id && p.owner_core >= cores)
                return "-ERR owner_cores smaller than active partition owner_core\r\n";
        }

        nodes[node_id] = NodeInfo{node_id, args[2], cport, rport, cores, true, now_ms};
        ++topology_epoch;
        return "+OK\r\n";
    }

    // G0.HEARTBEAT <node_id>
    std::string apply_heartbeat(const Args& args, uint64_t now_ms) {
        if (args.size() != 2)
            return "-ERR usage: G0.HEARTBEAT node_id\r\n";
        int node_id = 0;
        if (!parse_int(args[1], node_id))
            return "-ERR invalid node_id\r\n";
        auto it = nodes.find(node_id);
        if (it == nodes.end())
            return "-ERR unknown node\r\n";
        it->second.last_heartbeat_ms = std::max(it->second.last_heartbeat_ms, now_ms);
        it->second.alive = true;

        if (heartbeat_timeout_ms > 0) {
            for (auto& [other_id, info] : nodes) {
                if (other_id == node_id)
                    continue;
                if (now_ms > info.last_heartbeat_ms &&
                    (now_ms - info.last_heartbeat_ms) >= heartbeat_timeout_ms)
                    info.alive = false;
            }
        }
        return "+OK\r\n";
    }

    // G0.SWEEP_DEAD [now_ms]
    std::string apply_sweep_dead(const Args& args, uint64_t now_ms) {
        if (args.size() != 1 && args.size() != 2)
            return "-ERR usage: G0.SWEEP_DEAD [now_ms]\r\n";
        uint64_t sweep_now = now_ms;
        if (args.size() == 2) {
            if (!parse_int(args[1], sweep_now))
                return "-ERR invalid now_ms\r\n";
        }
        int64_t marked = 0;
        if (heartbeat_timeout_ms > 0) {
            for (auto& [id, info] : nodes) {
                (void)id;
                if (info.alive && info.last_heartbeat_ms > 0 &&
                    sweep_now > info.last_heartbeat_ms &&
                    (sweep_now - info.last_heartbeat_ms) > heartbeat_timeout_ms) {
                    info.alive = false;
                    ++marked;
                }
            }
        }
        return integer(marked);
    }

    // G0.CONFIGURE_NS <name> <durability> <flush_interval_ms> <default_ttl_ms>
    std::string apply_configure_ns(const Args& args) {
        if (args.size() != 5)
            return "-ERR usage: G0.CONFIGURE_NS name durability flush_interval_ms default_ttl_ms\r\n";
        if (!valid_token(args[1], max_ns_name_len))
            return "-ERR invalid namespace name\r\n";
        auto tier = parse_durability_tier(args[2]);
        if (!tier)
            return "-ERR invalid durability tier\r\n";
        uint64_t flush_ms = 0, ttl_ms = 0;
        if (!parse_int(args[3], flush_ms) || !parse_int(args[4], ttl_ms))
            return "-ERR invalid namespace timing value\r\n";
        namespaces[args[1]] = NamespacePolicyMeta{args[1], *tier, flush_ms, ttl_ms};
        ++topology_epoch;
        return "+OK\r\n";
    }

    // G0.INIT_PARTITIONS <partition_count> <replication_factor> [CRC16_16384|HASH65536]
    std::string apply_init_partitions(const Args& args) {
        if (args.size() != 3 && args.size() != 4)
            return "-ERR usage: G0.INIT_PARTITIONS partition_count replication_factor [scheme]\r\n";
        uint32_t pcount = 0, rf = 0;
        if (!parse_int(args[1], pcount) || pcount == 0)
            return "-ERR invalid partition_count\r\n";
        if (!parse_int(args[2], rf) || rf == 0)
            return "-ERR invalid replication_factor\r\n";

        SlotScheme chosen_scheme = slot_scheme;
        if (args.size() == 4) {
            auto s = upper(args[3]);
            if (s == "CRC16_16384" || s == "16384")
                chosen_scheme = SlotScheme::crc16_16384;
            else if (s == "HASH65536" || s == "65536")
                chosen_scheme = SlotScheme::hash65536;
            else
                return "-ERR invalid slot scheme\r\n";
        }
        if (pcount > slot_count(chosen_scheme))
            return "-ERR partition_count exceeds slot_count\r\n";

        std::vector<int> active_nodes;
        active_nodes.reserve(nodes.size());
        for (const auto& [id, info] : nodes) {
            if (info.alive)
                active_nodes.push_back(id);
        }
        if (active_nodes.empty())
            return "-ERR no alive nodes registered\r\n";
        if (rf > active_nodes.size())
            return "-ERR replication_factor exceeds alive node count\r\n";

        const size_t N = active_nodes.size();
        ++topology_epoch;
        slot_scheme = chosen_scheme;
        partition_count = pcount;
        replication_factor = rf;
        partitions.clear();
        partitions.reserve(pcount);

        // Declustered placement:
        // - Spread primaries evenly across all alive nodes and across each node's owner_cores.
        // - Spread each primary's backups evenly across all (N - 1) peers by minimizing
        //   (pair_count[primary][peer], total_replicas[peer], cyclic distance) so single-node
        //   loss distributes parallel rebuild traffic uniformly across the entire cluster.
        std::vector<uint32_t> primary_per_node(N, 0);
        std::vector<uint32_t> total_replicas(N, 0);
        std::vector<std::vector<uint32_t>> pair_count(N, std::vector<uint32_t>(N, 0));

        for (uint32_t p = 0; p < pcount; ++p) {
            const size_t pidx = p % N;
            const int pnode = active_nodes[pidx];
            const uint32_t pcores = nodes.at(pnode).owner_cores;
            const uint32_t core = primary_per_node[pidx] % pcores;
            ++primary_per_node[pidx];
            ++total_replicas[pidx];

            PartitionPlacement pl;
            pl.partition_id = p;
            pl.epoch = topology_epoch;
            pl.primary_node = pnode;
            pl.owner_core = core;
            pl.replicas.reserve(rf);
            pl.replicas.push_back(pnode);

            std::vector<bool> picked(N, false);
            picked[pidx] = true;
            for (uint32_t r = 1; r < rf; ++r) {
                size_t best = N;
                for (size_t j = 0; j < N; ++j) {
                    if (picked[j])
                        continue;
                    if (best == N) {
                        best = j;
                        continue;
                    }
                    const auto cur_key = std::tuple{
                        pair_count[pidx][j], total_replicas[j], (j + N - pidx) % N};
                    const auto best_key = std::tuple{
                        pair_count[pidx][best], total_replicas[best], (best + N - pidx) % N};
                    if (cur_key < best_key)
                        best = j;
                }
                picked[best] = true;
                ++pair_count[pidx][best];
                ++total_replicas[best];
                pl.replicas.push_back(active_nodes[best]);
            }
            pl.isr = pl.replicas;
            pl.lease_until_ms = 0;
            partitions.push_back(std::move(pl));
        }
        return "+OK\r\n";
    }

    // G0.SET_ISR <partition_id> <node_id_1> [node_id_2 ...]
    std::string apply_set_isr(const Args& args) {
        if (args.size() < 3)
            return "-ERR usage: G0.SET_ISR partition_id node_id [node_id ...]\r\n";
        uint32_t pid = 0;
        if (!parse_int(args[1], pid) || pid >= partitions.size())
            return "-ERR invalid partition_id\r\n";
        auto& part = partitions[pid];

        std::vector<int> next_isr;
        std::set<int> seen;
        next_isr.reserve(args.size() - 2);
        for (size_t i = 2; i < args.size(); ++i) {
            int nid = 0;
            if (!parse_int(args[i], nid))
                return "-ERR invalid node_id in ISR\r\n";
            if (!contains_id(part.replicas, nid))
                return "-ERR node is not a replica of partition\r\n";
            if (!seen.insert(nid).second)
                return "-ERR duplicate node_id in ISR\r\n";
            next_isr.push_back(nid);
        }
        part.isr = std::move(next_isr);
        ++topology_epoch;
        return "+OK\r\n";
    }

    // G0.JOIN_ISR <partition_id> <node_id>
    std::string apply_join_isr(const Args& args) {
        if (args.size() != 3)
            return "-ERR usage: G0.JOIN_ISR partition_id node_id\r\n";
        uint32_t pid = 0;
        int nid = 0;
        if (!parse_int(args[1], pid) || pid >= partitions.size())
            return "-ERR invalid partition_id\r\n";
        if (!parse_int(args[2], nid) || nid <= 0)
            return "-ERR invalid node_id\r\n";
        if (!nodes.contains(nid))
            return "-ERR unknown node\r\n";
        auto& part = partitions[pid];
        if (!contains_id(part.replicas, nid))
            return "-ERR node is not a replica of partition\r\n";
        if (!contains_id(part.isr, nid))
            part.isr.push_back(nid);
        ++topology_epoch;
        return "+OK\r\n";
    }

    // G0.ADD_REPLICA <partition_id> <node_id>
    std::string apply_add_replica(const Args& args) {
        if (args.size() != 3)
            return "-ERR usage: G0.ADD_REPLICA partition_id node_id\r\n";
        uint32_t pid = 0;
        int nid = 0;
        if (!parse_int(args[1], pid) || pid >= partitions.size())
            return "-ERR invalid partition_id\r\n";
        if (!parse_int(args[2], nid) || nid <= 0)
            return "-ERR invalid node_id\r\n";
        if (!nodes.contains(nid))
            return "-ERR unknown node\r\n";
        auto& part = partitions[pid];
        if (!contains_id(part.replicas, nid))
            part.replicas.push_back(nid);
        ++topology_epoch;
        return "+OK\r\n";
    }

    // G0.REMOVE_REPLICA <partition_id> <node_id>
    std::string apply_remove_replica(const Args& args) {
        if (args.size() != 3)
            return "-ERR usage: G0.REMOVE_REPLICA partition_id node_id\r\n";
        uint32_t pid = 0;
        int nid = 0;
        if (!parse_int(args[1], pid) || pid >= partitions.size())
            return "-ERR invalid partition_id\r\n";
        if (!parse_int(args[2], nid) || nid <= 0)
            return "-ERR invalid node_id\r\n";
        auto& part = partitions[pid];
        if (nid == part.primary_node)
            return "-ERR cannot remove primary\r\n";
        if (part.isr.size() == 1 && part.isr[0] == nid)
            return "-ERR cannot leave ISR empty\r\n";
        std::erase(part.replicas, nid);
        std::erase(part.isr, nid);
        ++topology_epoch;
        return "+OK\r\n";
    }

    // G0.RENEW_LEASE <partition_id> <node_id> <expected_epoch> [lease_ms]
    std::string apply_renew_lease(const Args& args, uint64_t now_ms) {
        if (args.size() != 4 && args.size() != 5)
            return "-ERR usage: G0.RENEW_LEASE partition_id node_id expected_epoch [lease_ms]\r\n";
        uint32_t pid = 0;
        int nid = 0;
        uint64_t expected_epoch = 0;
        if (!parse_int(args[1], pid) || pid >= partitions.size())
            return "-ERR invalid partition_id\r\n";
        if (!parse_int(args[2], nid))
            return "-ERR invalid node_id\r\n";
        if (!parse_int(args[3], expected_epoch))
            return "-ERR invalid expected_epoch\r\n";
        uint64_t duration = default_lease_ms;
        if (args.size() == 5) {
            if (!parse_int(args[4], duration) || duration == 0)
                return "-ERR invalid lease_ms\r\n";
        }
        if (duration == 0)
            return "-ERR lease duration disabled\r\n";

        auto& part = partitions[pid];
        if (part.primary_node != nid)
            return "-ERR not partition primary\r\n";
        if (part.epoch != expected_epoch)
            return "-ERR stale partition epoch\r\n";
        if (now_ms > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) - duration)
            return "-ERR lease timestamp overflow\r\n";

        part.lease_until_ms = std::max(part.lease_until_ms, now_ms + duration);
        if (auto it = nodes.find(nid); it != nodes.end()) {
            it->second.last_heartbeat_ms = std::max(it->second.last_heartbeat_ms, now_ms);
            it->second.alive = true;
        }
        return integer(static_cast<int64_t>(part.lease_until_ms));
    }

    // G0.PROMOTE / G0.FAILOVER <partition_id> [target_node_id] [FORCE]
    std::string apply_promote(const Args& args, uint64_t now_ms) {
        if (args.size() < 2 || args.size() > 4)
            return "-ERR usage: G0.PROMOTE partition_id [target_node_id] [FORCE]\r\n";
        uint32_t pid = 0;
        if (!parse_int(args[1], pid) || pid >= partitions.size())
            return "-ERR invalid partition_id\r\n";

        std::optional<int> target;
        bool forced = false;
        for (size_t i = 2; i < args.size(); ++i) {
            if (upper(args[i]) == "FORCE") {
                if (forced)
                    return "-ERR duplicate FORCE flag\r\n";
                forced = true;
            } else {
                if (target.has_value())
                    return "-ERR unexpected argument\r\n";
                int nid = 0;
                if (!parse_int(args[i], nid) || nid <= 0)
                    return "-ERR invalid target_node_id\r\n";
                target = nid;
            }
        }

        auto& part = partitions[pid];
        if (!forced && now_ms < part.lease_until_ms)
            return "-ERR primary lease still active\r\n";

        int chosen = 0;
        if (target.has_value()) {
            if (*target == part.primary_node)
                return "-ERR target is already primary\r\n";
            if (!nodes.contains(*target))
                return "-ERR unknown target node\r\n";
            if (!contains_id(part.isr, *target))
                return "-ERR target node is not in ISR\r\n";
            chosen = *target;
        } else {
            for (int cand : part.isr) {
                if (cand == part.primary_node)
                    continue;
                auto it = nodes.find(cand);
                if (it != nodes.end() && it->second.alive) {
                    chosen = cand;
                    break;
                }
            }
            if (chosen == 0) {
                for (int cand : part.isr) {
                    if (cand != part.primary_node && nodes.contains(cand)) {
                        chosen = cand;
                        break;
                    }
                }
            }
            if (chosen == 0)
                return "-ERR no eligible ISR member for failover\r\n";
        }

        const int old_primary = part.primary_node;
        part.primary_node = chosen;
        part.owner_core = least_loaded_core(chosen);
        part.lease_until_ms = 0;

        // Place new primary first in replicas and fence old primary out of ISR until catch-up.
        auto rit = std::find(part.replicas.begin(), part.replicas.end(), chosen);
        if (rit != part.replicas.end())
            std::rotate(part.replicas.begin(), rit, rit + 1);
        std::erase(part.isr, old_primary);
        if (!contains_id(part.isr, chosen))
            part.isr.push_back(chosen);

        ++topology_epoch;
        ++part.epoch;
        return integer(static_cast<int64_t>(part.epoch));
    }

    // G0.REBALANCE <partition_id> <target_node> <target_owner_core> [FORCE]
    std::string apply_rebalance(const Args& args) {
        if (args.size() != 4 && args.size() != 5)
            return "-ERR usage: G0.REBALANCE partition_id target_node target_owner_core [FORCE]\r\n";
        uint32_t pid = 0, target_core = 0;
        int target_node = 0;
        if (!parse_int(args[1], pid) || pid >= partitions.size())
            return "-ERR invalid partition_id\r\n";
        if (!parse_int(args[2], target_node) || target_node <= 0)
            return "-ERR invalid target_node\r\n";
        if (!parse_int(args[3], target_core))
            return "-ERR invalid target_owner_core\r\n";
        bool forced = false;
        if (args.size() == 5) {
            if (upper(args[4]) != "FORCE")
                return "-ERR invalid rebalance option\r\n";
            forced = true;
        }

        auto nit = nodes.find(target_node);
        if (nit == nodes.end())
            return "-ERR unknown target node\r\n";
        if (!forced && !nit->second.alive)
            return "-ERR target node is not alive\r\n";
        if (target_core >= nit->second.owner_cores)
            return "-ERR target owner_core out of range\r\n";

        auto& part = partitions[pid];
        if (part.primary_node == target_node && part.owner_core == target_core)
            return "-ERR partition already at target placement\r\n";

        const int old_primary = part.primary_node;
        if (target_node != old_primary) {
            if (!contains_id(part.replicas, target_node)) {
                part.replicas.insert(part.replicas.begin(), target_node);
                if (part.replicas.size() > replication_factor) {
                    // Preserve replication_factor by retiring old_primary from the replica set.
                    std::erase(part.replicas, old_primary);
                    std::erase(part.isr, old_primary);
                }
            } else {
                auto rit = std::find(part.replicas.begin(), part.replicas.end(), target_node);
                std::rotate(part.replicas.begin(), rit, rit + 1);
            }
            if (!contains_id(part.isr, target_node))
                part.isr.push_back(target_node);
        }

        part.primary_node = target_node;
        part.owner_core = target_core;
        part.lease_until_ms = 0;
        ++topology_epoch;
        ++part.epoch;
        return integer(static_cast<int64_t>(part.epoch));
    }

    // G0.SPLIT_PARTITION <src_pid> [split_slot]
    // Splits src_pid's slot range [lo, hi] into [lo, mid] (src_pid) and [mid+1, hi] (new_pid).
    std::string apply_split_partition(const Args& args) {
        if (args.size() != 2 && args.size() != 3)
            return "-ERR usage: G0.SPLIT_PARTITION src_pid [split_slot]\r\n";
        uint32_t src_pid = 0;
        if (!parse_int(args[1], src_pid) || src_pid >= partitions.size())
            return "-ERR invalid src_pid\r\n";
        if (partitions.size() >= slot_count(slot_scheme))
            return "-ERR maximum partition count reached\r\n";

        // Materialize explicit slot ranges on all existing partitions before splitting.
        for (uint32_t i = 0; i < partitions.size(); ++i) {
            if (!partitions[i].has_explicit_slots) {
                auto [lo, hi] = slot_range_of_partition(i);
                partitions[i].slot_lo = lo;
                partitions[i].slot_hi = hi;
                partitions[i].has_explicit_slots = true;
            }
        }
        auto& src = partitions[src_pid];
        if (src.slot_hi <= src.slot_lo)
            return "-ERR partition holds only one slot and cannot be split\r\n";
        uint32_t mid = (static_cast<uint32_t>(src.slot_lo) + static_cast<uint32_t>(src.slot_hi)) / 2;
        if (args.size() == 3) {
            if (!parse_int(args[2], mid) || mid < src.slot_lo || mid >= src.slot_hi)
                return "-ERR split_slot must be in [slot_lo, slot_hi - 1]\r\n";
        }

        const uint32_t new_pid = static_cast<uint32_t>(partitions.size());
        PartitionPlacement child;
        child.partition_id = new_pid;
        child.epoch = 1;
        child.primary_node = src.primary_node;
        child.owner_core = src.owner_core;
        child.replicas = src.replicas;
        child.isr = src.isr;
        child.lease_until_ms = src.lease_until_ms;
        child.slot_lo = static_cast<uint16_t>(mid + 1);
        child.slot_hi = src.slot_hi;
        child.has_explicit_slots = true;

        src.slot_hi = static_cast<uint16_t>(mid);
        ++src.epoch;
        partitions.push_back(std::move(child));
        partition_count = static_cast<uint32_t>(partitions.size());
        ++topology_epoch;
        return integer(static_cast<int64_t>(new_pid));
    }

    // G0.SET_MIGRATING <slot> <dst_pid>
    std::string apply_set_migrating(const Args& args) {
        if (args.size() != 3)
            return "-ERR usage: G0.SET_MIGRATING slot dst_pid\r\n";
        uint32_t slot = 0, dst_pid = 0;
        if (!parse_int(args[1], slot) || slot >= slot_count(slot_scheme))
            return "-ERR invalid slot\r\n";
        if (!parse_int(args[2], dst_pid) || dst_pid >= partitions.size())
            return "-ERR invalid dst_pid\r\n";
        migrating_slots[static_cast<uint16_t>(slot)] = dst_pid;
        ++topology_epoch;
        return "+OK\r\n";
    }

    // G0.CLEAR_MIGRATING <slot>
    std::string apply_clear_migrating(const Args& args) {
        if (args.size() != 2)
            return "-ERR usage: G0.CLEAR_MIGRATING slot\r\n";
        uint32_t slot = 0;
        if (!parse_int(args[1], slot) || slot >= slot_count(slot_scheme))
            return "-ERR invalid slot\r\n";
        migrating_slots.erase(static_cast<uint16_t>(slot));
        ++topology_epoch;
        return "+OK\r\n";
    }
};

} // namespace tower::cluster
