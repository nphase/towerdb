// SPDX-License-Identifier: BUSL-1.1
// Operational CLI helpers for `towerctl cluster <subcommand>` over plain TCP or TLS 1.3 mTLS.
#pragma once
#include "expiry.hpp"
#include "primary_backup.hpp"
#include "rebalance.hpp"
#include <fcntl.h>
#include <unistd.h>
#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace tower::cluster_admin {

struct G0NodeEntry {
    int node_id = 0;
    std::string host;
    int client_port = 0;
    int repl_port = 0;
    uint32_t owner_cores = 1;
    bool alive = false;
    uint64_t heartbeat_ms = 0;
};

struct G0NamespaceEntry {
    std::string name;
    std::string durability;
    uint64_t flush_ms = 0;
    uint64_t default_ttl_ms = 0;
};

struct G0PartitionEntry {
    uint32_t partition_id = 0;
    uint16_t slot_start = 0;
    uint16_t slot_end = 0;
    uint64_t epoch = 0;
    int primary_node = 0;
    uint32_t owner_core = 0;
    std::vector<int> replicas;
    std::vector<int> isr;
    uint64_t lease_until_ms = 0;
};

struct G0Topology {
    uint64_t topology_epoch = 0;
    std::string scheme;
    uint32_t slots = 0;
    uint32_t partition_count = 0;
    uint32_t rf = 0;
    std::map<int, G0NodeEntry> nodes;
    std::vector<G0NamespaceEntry> namespaces;
    std::vector<G0PartitionEntry> partitions;
};

namespace detail {

template <typename T>
inline bool parse_num(View s, T& out) {
    if (s.empty())
        return false;
    T val{};
    auto r = std::from_chars(s.data(), s.data() + s.size(), val);
    if (r.ec != std::errc{} || r.ptr != s.data() + s.size())
        return false;
    out = val;
    return true;
}

inline std::vector<int> parse_int_csv(const std::string& csv) {
    std::vector<int> out;
    if (csv.empty())
        return out;
    size_t pos = 0;
    while (pos <= csv.size()) {
        auto comma = csv.find(',', pos);
        auto tok = comma == std::string::npos ? csv.substr(pos) : csv.substr(pos, comma - pos);
        if (!tok.empty()) {
            int v = 0;
            if (!parse_num(tok, v))
                throw std::runtime_error("invalid integer in topology list: " + tok);
            out.push_back(v);
        }
        if (comma == std::string::npos)
            break;
        pos = comma + 1;
    }
    return out;
}

inline std::string join_ids(const std::vector<int>& ids) {
    std::string out;
    for (size_t i = 0; i < ids.size(); ++i) {
        if (i)
            out += ',';
        out += std::to_string(ids[i]);
    }
    return out;
}

inline std::map<std::string, std::string> parse_kv_tokens(const std::string& line) {
    std::map<std::string, std::string> kv;
    std::istringstream ls(line);
    std::string tok;
    while (ls >> tok) {
        auto eq = tok.find('=');
        if (eq != std::string::npos)
            kv[tok.substr(0, eq)] = tok.substr(eq + 1);
    }
    return kv;
}

inline bool is_all_digits(View s) {
    if (s.empty())
        return false;
    for (char c : s) {
        if (c < '0' || c > '9')
            return false;
    }
    return true;
}

} // namespace detail

inline G0Topology parse_g0_topology(View text) {
    G0Topology topo;
    std::istringstream iss{std::string(text)};
    std::string line;
    bool saw_header = false;
    while (std::getline(iss, line)) {
        if (!line.empty() && line.back() == '\r')
            line.pop_back();
        if (line.empty())
            continue;
        auto kv = detail::parse_kv_tokens(line);
        if (line.starts_with("topology_epoch=")) {
            saw_header = true;
            if (auto it = kv.find("topology_epoch"); it != kv.end())
                (void)detail::parse_num(it->second, topo.topology_epoch);
            if (auto it = kv.find("scheme"); it != kv.end())
                topo.scheme = it->second;
            if (auto it = kv.find("slots"); it != kv.end())
                (void)detail::parse_num(it->second, topo.slots);
            if (auto it = kv.find("partitions"); it != kv.end())
                (void)detail::parse_num(it->second, topo.partition_count);
            if (auto it = kv.find("rf"); it != kv.end())
                (void)detail::parse_num(it->second, topo.rf);
        } else if (line.starts_with("node=")) {
            G0NodeEntry n;
            if (auto it = kv.find("node"); it != kv.end())
                (void)detail::parse_num(it->second, n.node_id);
            if (auto it = kv.find("host"); it != kv.end())
                n.host = it->second;
            if (auto it = kv.find("client_port"); it != kv.end())
                (void)detail::parse_num(it->second, n.client_port);
            if (auto it = kv.find("repl_port"); it != kv.end())
                (void)detail::parse_num(it->second, n.repl_port);
            if (auto it = kv.find("cores"); it != kv.end())
                (void)detail::parse_num(it->second, n.owner_cores);
            if (auto it = kv.find("alive"); it != kv.end())
                n.alive = (it->second == "1");
            if (auto it = kv.find("heartbeat_ms"); it != kv.end())
                (void)detail::parse_num(it->second, n.heartbeat_ms);
            topo.nodes[n.node_id] = std::move(n);
        } else if (line.starts_with("ns=")) {
            G0NamespaceEntry ns;
            if (auto it = kv.find("ns"); it != kv.end())
                ns.name = it->second;
            if (auto it = kv.find("durability"); it != kv.end())
                ns.durability = it->second;
            if (auto it = kv.find("flush_ms"); it != kv.end())
                (void)detail::parse_num(it->second, ns.flush_ms);
            if (auto it = kv.find("default_ttl_ms"); it != kv.end())
                (void)detail::parse_num(it->second, ns.default_ttl_ms);
            topo.namespaces.push_back(std::move(ns));
        } else if (line.starts_with("part=")) {
            G0PartitionEntry p;
            if (auto it = kv.find("part"); it != kv.end())
                (void)detail::parse_num(it->second, p.partition_id);
            if (auto it = kv.find("slots"); it != kv.end()) {
                auto dash = it->second.find('-');
                if (dash != std::string::npos) {
                    (void)detail::parse_num(it->second.substr(0, dash), p.slot_start);
                    (void)detail::parse_num(it->second.substr(dash + 1), p.slot_end);
                }
            }
            if (auto it = kv.find("epoch"); it != kv.end())
                (void)detail::parse_num(it->second, p.epoch);
            if (auto it = kv.find("primary"); it != kv.end()) {
                auto colon = it->second.find(':');
                if (colon != std::string::npos) {
                    (void)detail::parse_num(it->second.substr(0, colon), p.primary_node);
                    (void)detail::parse_num(it->second.substr(colon + 1), p.owner_core);
                } else {
                    (void)detail::parse_num(it->second, p.primary_node);
                }
            }
            if (auto it = kv.find("replicas"); it != kv.end())
                p.replicas = detail::parse_int_csv(it->second);
            if (auto it = kv.find("isr"); it != kv.end())
                p.isr = detail::parse_int_csv(it->second);
            if (auto it = kv.find("lease_until"); it != kv.end())
                (void)detail::parse_num(it->second, p.lease_until_ms);
            topo.partitions.push_back(std::move(p));
        }
    }
    if (!saw_header)
        throw std::runtime_error("invalid G0.TOPOLOGY response");
    return topo;
}

inline rebalance::RespValue call_g0(const rebalance::Endpoint& ep,
                                    const rebalance::ClientTlsOptions& tls,
                                    const std::string& password,
                                    const std::vector<std::string>& args) {
    rebalance::RespValue last;
    for (int attempt = 0; attempt < 8; ++attempt) {
        rebalance::ClusterConn conn(ep.host, ep.port, tls, password);
        last = conn.call(args);
        if (last.kind == rebalance::RespValue::Kind::error &&
            last.text.starts_with("TRYAGAIN")) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }
        return last;
    }
    return last;
}

inline std::string format_resp_reply(const rebalance::RespValue& r) {
    using K = rebalance::RespValue::Kind;
    switch (r.kind) {
    case K::simple:
    case K::bulk:
        return r.text;
    case K::integer:
        return std::to_string(r.number);
    case K::nil:
        return "(nil)";
    case K::error:
        return "ERR " + r.text;
    case K::array: {
        std::string out = "[";
        for (size_t i = 0; i < r.items.size(); ++i) {
            if (i)
                out += ", ";
            out += format_resp_reply(r.items[i]);
        }
        out += "]";
        return out;
    }
    }
    return "";
}

inline void print_status(const G0Topology& topo, std::ostream& os) {
    size_t alive_nodes = 0;
    for (const auto& [_, n] : topo.nodes) {
        if (n.alive)
            ++alive_nodes;
    }
    os << "Cluster Status:\n"
       << "  topology_epoch: " << topo.topology_epoch << '\n'
       << "  slot_scheme:    " << topo.scheme << " (" << topo.slots << " slots)\n"
       << "  partitions:     " << topo.partitions.size() << " (rf=" << topo.rf << ")\n"
       << "  nodes:          " << alive_nodes << "/" << topo.nodes.size() << " alive\n";
    os << "Nodes:\n";
    for (const auto& [id, n] : topo.nodes) {
        os << "  node " << id << "  " << n.host << ':' << n.client_port
           << " (repl=" << n.repl_port << ", cores=" << n.owner_cores << ")  "
           << (n.alive ? "alive" : "dead") << '\n';
    }
    if (!topo.namespaces.empty()) {
        os << "Namespaces:\n";
        for (const auto& ns : topo.namespaces) {
            os << "  " << ns.name << "  durability=" << ns.durability
               << "  flush_ms=" << ns.flush_ms << "  default_ttl_ms=" << ns.default_ttl_ms
               << '\n';
        }
    }
    os << "Partitions:\n";
    for (const auto& p : topo.partitions) {
        os << "  part " << p.partition_id << "  slots=" << p.slot_start << '-' << p.slot_end
           << "  primary=" << p.primary_node << ':' << p.owner_core << "  epoch=" << p.epoch
           << "  isr=[" << detail::join_ids(p.isr) << "]"
           << "  replicas=[" << detail::join_ids(p.replicas) << "]\n";
    }
}

inline int pick_drain_target(const G0Topology& topo, const G0PartitionEntry& part, int drain_node) {
    int best = 0;
    for (int cand : part.isr) {
        if (cand == drain_node)
            continue;
        auto it = topo.nodes.find(cand);
        if (it != topo.nodes.end() && it->second.alive) {
            if (best == 0 || cand < best)
                best = cand;
        }
    }
    return best;
}

inline void usage_error() {
    throw std::invalid_argument(
        "usage: towerctl cluster <status|add-replica|remove-replica|rebalance|split|migrate-slots|failover|drain> "
        "[--tls CA CERT KEY] [--password PASS] HOST PORT [args...]");
}

inline int run_cli(int argc, char** argv) {
    if (argc < 3)
        usage_error();

    const std::string sub = argv[2];
    rebalance::ClientTlsOptions tls;
    std::string password;
    if (auto* p = std::getenv("TOWER_PASSWORD"); p && *p)
        password = p;

    std::vector<std::string> pos;
    for (int i = 3; i < argc; ++i) {
        View a(argv[i]);
        if (a == "--tls") {
            if (i + 3 >= argc)
                throw std::invalid_argument("--tls requires CA CERT KEY");
            tls.ca_file = argv[++i];
            tls.cert_file = argv[++i];
            tls.key_file = argv[++i];
        } else if (a == "--password") {
            if (i + 1 >= argc)
                throw std::invalid_argument("--password requires an argument");
            password = argv[++i];
        } else {
            pos.emplace_back(argv[i]);
        }
    }

    if (pos.size() < 2)
        usage_error();

    int port = 0;
    if (!detail::parse_num(pos[1], port) || port <= 0 || port > 65535)
        throw std::invalid_argument("invalid port: " + pos[1]);
    const rebalance::Endpoint ep{pos[0], port};

    auto require_ok = [](const std::string& cmd, const rebalance::RespValue& r) {
        if (r.kind == rebalance::RespValue::Kind::error)
            throw std::runtime_error(cmd + " failed: " + r.text);
    };

    if (sub == "status") {
        if (pos.size() != 2)
            throw std::invalid_argument("usage: towerctl cluster status [--tls CA CERT KEY] [--password PASS] HOST PORT");
        auto r = call_g0(ep, tls, password, {"G0.TOPOLOGY"});
        require_ok("G0.TOPOLOGY", r);
        if (r.kind != rebalance::RespValue::Kind::bulk)
            throw std::runtime_error("unexpected G0.TOPOLOGY reply type");
        auto topo = parse_g0_topology(r.text);
        print_status(topo, std::cout);
        return 0;
    }

    if (sub == "add-replica") {
        if (pos.size() != 4)
            throw std::invalid_argument("usage: towerctl cluster add-replica HOST PORT PID NODE_ID");
        uint32_t pid = 0;
        int nid = 0;
        if (!detail::parse_num(pos[2], pid))
            throw std::invalid_argument("invalid PID: " + pos[2]);
        if (!detail::parse_num(pos[3], nid) || nid <= 0)
            throw std::invalid_argument("invalid NODE_ID: " + pos[3]);
        auto r = call_g0(ep, tls, password, {"G0.ADD_REPLICA", std::to_string(pid), std::to_string(nid)});
        require_ok("G0.ADD_REPLICA", r);
        std::cout << "add-replica part=" << pid << " node=" << nid << " reply=" << format_resp_reply(r) << '\n';
        return 0;
    }

    if (sub == "remove-replica") {
        if (pos.size() != 4)
            throw std::invalid_argument("usage: towerctl cluster remove-replica HOST PORT PID NODE_ID");
        uint32_t pid = 0;
        int nid = 0;
        if (!detail::parse_num(pos[2], pid))
            throw std::invalid_argument("invalid PID: " + pos[2]);
        if (!detail::parse_num(pos[3], nid) || nid <= 0)
            throw std::invalid_argument("invalid NODE_ID: " + pos[3]);
        auto r = call_g0(ep, tls, password, {"G0.REMOVE_REPLICA", std::to_string(pid), std::to_string(nid)});
        require_ok("G0.REMOVE_REPLICA", r);
        std::cout << "remove-replica part=" << pid << " node=" << nid << " reply=" << format_resp_reply(r) << '\n';
        return 0;
    }

    if (sub == "rebalance") {
        if (pos.size() < 4 || pos.size() > 6)
            throw std::invalid_argument(
                "usage: towerctl cluster rebalance HOST PORT PID NEW_PRIMARY [OWNER_CORE] [FORCE]");
        uint32_t pid = 0;
        int new_primary = 0;
        uint32_t owner_core = 0;
        bool forced = false;
        if (!detail::parse_num(pos[2], pid))
            throw std::invalid_argument("invalid PID: " + pos[2]);
        if (!detail::parse_num(pos[3], new_primary) || new_primary <= 0)
            throw std::invalid_argument("invalid NEW_PRIMARY: " + pos[3]);
        for (size_t i = 4; i < pos.size(); ++i) {
            if (upper(pos[i]) == "FORCE") {
                forced = true;
            } else if (!detail::parse_num(pos[i], owner_core)) {
                throw std::invalid_argument("invalid rebalance argument: " + pos[i]);
            }
        }
        std::vector<std::string> cmd = {
            "G0.REBALANCE", std::to_string(pid), std::to_string(new_primary), std::to_string(owner_core)};
        if (forced)
            cmd.push_back("FORCE");
        auto r = call_g0(ep, tls, password, cmd);
        require_ok("G0.REBALANCE", r);
        std::cout << "rebalance part=" << pid << " primary=" << new_primary << ':' << owner_core
                  << " epoch=" << format_resp_reply(r) << '\n';
        return 0;
    }

    if (sub == "split") {
        if (pos.size() != 3 && pos.size() != 4)
            throw std::invalid_argument(
                "usage: towerctl cluster split HOST PORT SRC_PID [SPLIT_SLOT]");
        uint32_t src_pid = 0;
        if (!detail::parse_num(pos[2], src_pid))
            throw std::invalid_argument("invalid SRC_PID: " + pos[2]);
        std::vector<std::string> cmd = {"G0.SPLIT_PARTITION", std::to_string(src_pid)};
        if (pos.size() == 4) {
            uint32_t split_slot = 0;
            if (!detail::parse_num(pos[3], split_slot))
                throw std::invalid_argument("invalid SPLIT_SLOT: " + pos[3]);
            cmd.push_back(std::to_string(split_slot));
        }
        auto r = call_g0(ep, tls, password, cmd);
        require_ok("G0.SPLIT_PARTITION", r);
        std::cout << "split src_part=" << src_pid << " new_part=" << format_resp_reply(r) << '\n';
        return 0;
    }

    if (sub == "migrate-slots") {
        if (pos.size() != 6)
            throw std::invalid_argument(
                "usage: towerctl cluster migrate-slots HOST PORT SRC_PID DST_PID SLOT_LO SLOT_HI");
        uint32_t src_pid = 0, dst_pid = 0, slot_lo = 0, slot_hi = 0;
        if (!detail::parse_num(pos[2], src_pid))
            throw std::invalid_argument("invalid SRC_PID: " + pos[2]);
        if (!detail::parse_num(pos[3], dst_pid))
            throw std::invalid_argument("invalid DST_PID: " + pos[3]);
        if (!detail::parse_num(pos[4], slot_lo))
            throw std::invalid_argument("invalid SLOT_LO: " + pos[4]);
        if (!detail::parse_num(pos[5], slot_hi))
            throw std::invalid_argument("invalid SLOT_HI: " + pos[5]);
        if (src_pid == dst_pid)
            throw std::invalid_argument("SRC_PID and DST_PID must be different");
        if (slot_lo > slot_hi)
            throw std::invalid_argument("SLOT_LO must be <= SLOT_HI");

        auto tr = call_g0(ep, tls, password, {"G0.TOPOLOGY"});
        require_ok("G0.TOPOLOGY", tr);
        if (tr.kind != rebalance::RespValue::Kind::bulk)
            throw std::runtime_error("unexpected G0.TOPOLOGY reply type");
        auto topo = parse_g0_topology(tr.text);
        const uint32_t max_slots = topo.slots ? topo.slots : cluster::redis_cluster_slots;
        if (slot_hi >= max_slots)
            throw std::invalid_argument("SLOT_HI out of range for cluster slot count");

        const G0PartitionEntry* src_part = nullptr;
        const G0PartitionEntry* dst_part = nullptr;
        for (const auto& p : topo.partitions) {
            if (p.partition_id == src_pid)
                src_part = &p;
            if (p.partition_id == dst_pid)
                dst_part = &p;
        }
        if (!src_part)
            throw std::runtime_error("source partition not found: " + std::to_string(src_pid));
        if (!dst_part)
            throw std::runtime_error("destination partition not found: " + std::to_string(dst_pid));

        auto src_it = topo.nodes.find(src_part->primary_node);
        auto dst_it = topo.nodes.find(dst_part->primary_node);
        if (src_it == topo.nodes.end() || !src_it->second.alive)
            throw std::runtime_error("source primary node unavailable for partition " +
                                     std::to_string(src_pid));
        if (dst_it == topo.nodes.end() || !dst_it->second.alive)
            throw std::runtime_error("destination primary node unavailable for partition " +
                                     std::to_string(dst_pid));

        auto make_g0_conn = [&]() {
            return std::make_unique<rebalance::ClusterConn>(ep.host, ep.port, tls, password);
        };
        auto g0_conn = make_g0_conn();
        auto call_g0_reused = [&](const std::vector<std::string>& args) {
            rebalance::RespValue last;
            for (int attempt = 0; attempt < 8; ++attempt) {
                try {
                    last = g0_conn->call(args);
                } catch (const std::exception&) {
                    if (attempt == 7)
                        throw;
                    std::this_thread::sleep_for(std::chrono::milliseconds(50));
                    g0_conn = make_g0_conn();
                    continue;
                }
                if (last.kind == rebalance::RespValue::Kind::error &&
                    last.text.starts_with("TRYAGAIN")) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(100));
                    continue;
                }
                return last;
            }
            return last;
        };

        const std::string dst_pid_str = std::to_string(dst_pid);
        uint32_t marked_end = slot_lo;
        try {
            // 1. Mark [slot_lo, slot_hi] migrating to dst_pid.
            for (uint32_t s = slot_lo; s <= slot_hi; ++s) {
                auto r = call_g0_reused({"G0.SET_MIGRATING", std::to_string(s), dst_pid_str});
                require_ok("G0.SET_MIGRATING", r);
                marked_end = s + 1;
            }

            // 2. Export live keys in [slot_lo, slot_hi] from SRC_PID primary.
            rebalance::ClusterConn src_conn(src_it->second.host, src_it->second.client_port,
                                            tls, password);
            auto exp = src_conn.call({"TOWER.SLOT.EXPORT", std::to_string(slot_lo),
                                      std::to_string(slot_hi), std::to_string(src_pid)});
            require_ok("TOWER.SLOT.EXPORT", exp);
            if (exp.kind != rebalance::RespValue::Kind::array)
                throw std::runtime_error("unexpected TOWER.SLOT.EXPORT reply type");

            // 3. Import exported TWRLIVE1 frames onto DST_PID primary.
            rebalance::ClusterConn dst_conn(dst_it->second.host, dst_it->second.client_port,
                                            tls, password);
            int64_t imported = 0;
            for (const auto& item : exp.items) {
                if (item.kind != rebalance::RespValue::Kind::bulk)
                    throw std::runtime_error("unexpected frame entry type in TOWER.SLOT.EXPORT");
                auto imp = dst_conn.call({"TOWER.BACKUP.IMPORT", item.text});
                require_ok("TOWER.BACKUP.IMPORT", imp);
                if (imp.kind != rebalance::RespValue::Kind::integer)
                    throw std::runtime_error("unexpected TOWER.BACKUP.IMPORT reply type");
                imported += imp.number;
            }

            // 4. Clear migrating state for [slot_lo, slot_hi].
            for (uint32_t s = slot_lo; s <= slot_hi; ++s) {
                auto r = call_g0_reused({"G0.CLEAR_MIGRATING", std::to_string(s)});
                require_ok("G0.CLEAR_MIGRATING", r);
            }
            marked_end = slot_lo;

            // 5. Prune migrated keys from SRC_PID primary.
            auto pr = src_conn.call({"TOWER.SLOT.PRUNE", std::to_string(slot_lo),
                                     std::to_string(slot_hi), std::to_string(src_pid)});
            require_ok("TOWER.SLOT.PRUNE", pr);
            if (pr.kind != rebalance::RespValue::Kind::integer)
                throw std::runtime_error("unexpected TOWER.SLOT.PRUNE reply type");

            std::cout << "migrate-slots src_part=" << src_pid << " dst_part=" << dst_pid
                      << " slots=" << slot_lo << '-' << slot_hi
                      << " frames=" << exp.items.size()
                      << " imported=" << imported
                      << " pruned=" << pr.number << '\n';
            return 0;
        } catch (...) {
            for (uint32_t s = slot_lo; s < marked_end; ++s) {
                try {
                    (void)call_g0_reused({"G0.CLEAR_MIGRATING", std::to_string(s)});
                } catch (...) {
                }
            }
            throw;
        }
    }

    if (sub == "failover") {
        if (pos.size() < 4 || pos.size() > 5)
            throw std::invalid_argument(
                "usage: towerctl cluster failover HOST PORT PID NEW_PRIMARY [NOW_MS|FORCE]");
        uint32_t pid = 0;
        int new_primary = 0;
        if (!detail::parse_num(pos[2], pid))
            throw std::invalid_argument("invalid PID: " + pos[2]);
        if (!detail::parse_num(pos[3], new_primary) || new_primary <= 0)
            throw std::invalid_argument("invalid NEW_PRIMARY: " + pos[3]);
        std::vector<std::string> cmd = {"G0.FAILOVER", std::to_string(pid), std::to_string(new_primary)};
        if (pos.size() == 5) {
            if (upper(pos[4]) == "FORCE") {
                cmd.push_back("FORCE");
            } else if (detail::is_all_digits(pos[4])) {
                cmd.push_back(pos[4]);
            } else {
                throw std::invalid_argument("invalid failover option: " + pos[4]);
            }
        } else {
            cmd.push_back(std::to_string(monotonic_wall_ms()));
        }
        auto r = call_g0(ep, tls, password, cmd);
        require_ok("G0.FAILOVER", r);
        std::cout << "failover part=" << pid << " primary=" << new_primary
                  << " epoch=" << format_resp_reply(r) << '\n';
        return 0;
    }

    if (sub == "drain") {
        if (pos.size() != 3)
            throw std::invalid_argument("usage: towerctl cluster drain HOST PORT NODE_ID");
        int drain_node = 0;
        if (!detail::parse_num(pos[2], drain_node) || drain_node <= 0)
            throw std::invalid_argument("invalid NODE_ID: " + pos[2]);
        auto tr = call_g0(ep, tls, password, {"G0.TOPOLOGY"});
        require_ok("G0.TOPOLOGY", tr);
        if (tr.kind != rebalance::RespValue::Kind::bulk)
            throw std::runtime_error("unexpected G0.TOPOLOGY reply type");
        auto topo = parse_g0_topology(tr.text);

        struct Plan {
            uint32_t pid;
            int target_node;
        };
        std::vector<Plan> plans;
        for (const auto& p : topo.partitions) {
            if (p.primary_node != drain_node)
                continue;
            int target = pick_drain_target(topo, p, drain_node);
            if (target == 0) {
                throw std::runtime_error("drain aborted: partition " + std::to_string(p.partition_id) +
                                         " has no eligible alive ISR backup (primary=" +
                                         std::to_string(drain_node) + ")");
            }
            plans.push_back({p.partition_id, target});
        }
        if (plans.empty()) {
            std::cout << "drain node=" << drain_node << " moved=0\n";
            return 0;
        }
        for (const auto& pl : plans) {
            auto r = call_g0(ep, tls, password,
                             {"G0.REBALANCE", std::to_string(pl.pid), std::to_string(pl.target_node), "0"});
            require_ok("G0.REBALANCE", r);
            std::cout << "drained part=" << pl.pid << " from=" << drain_node
                      << " to=" << pl.target_node << " epoch=" << format_resp_reply(r) << '\n';
        }
        return 0;
    }

    throw std::invalid_argument("unknown cluster subcommand: " + sub);
}

inline constexpr std::string_view kBackupMagic = "TWRBAK01";

inline void append_u32_le(std::string& out, uint32_t v) {
    for (int i = 0; i < 4; ++i)
        out.push_back(static_cast<char>((v >> (8 * i)) & 0xFFu));
}

inline uint32_t read_u32_le(View data, size_t off) {
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i)
        v |= static_cast<uint32_t>(static_cast<unsigned char>(data[off + i])) << (8 * i);
    return v;
}

inline void write_file_fsync(const std::string& path, const std::string& content) {
    int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        throw std::runtime_error("cannot open backup output file: " + path);
    const char* p = content.data();
    size_t rem = content.size();
    while (rem > 0) {
        ssize_t n = ::write(fd, p, rem);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            ::close(fd);
            throw std::runtime_error("write failed for backup file: " + path);
        }
        p += n;
        rem -= static_cast<size_t>(n);
    }
    if (::fsync(fd) != 0) {
        ::close(fd);
        throw std::runtime_error("fsync failed for backup file: " + path);
    }
    if (::close(fd) != 0)
        throw std::runtime_error("close failed for backup file: " + path);
}

inline std::vector<std::string> decode_backup_file(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in)
        throw std::runtime_error("cannot open backup input file: " + path);
    std::ostringstream buf;
    buf << in.rdbuf();
    if (!in.eof() && in.fail())
        throw std::runtime_error("failed reading backup file: " + path);
    const std::string data = buf.str();
    if (data.size() < 12)
        throw std::runtime_error("truncated TWRBAK01 backup file");
    if (View(data).substr(0, 8) != kBackupMagic)
        throw std::runtime_error("invalid TWRBAK01 backup magic");
    const uint32_t frame_count = read_u32_le(data, 8);
    size_t off = 12;
    std::vector<std::string> frames;
    frames.reserve(frame_count);
    for (uint32_t i = 0; i < frame_count; ++i) {
        if (off + 4 > data.size())
            throw std::runtime_error("truncated frame length in TWRBAK01 backup");
        const uint32_t len = read_u32_le(data, off);
        off += 4;
        if (off + len > data.size())
            throw std::runtime_error("truncated frame payload in TWRBAK01 backup");
        std::string frame = data.substr(off, len);
        off += len;
        // Validate TWRLIVE1 magic, structure, and CRC32C checksum before sending.
        (void)repl::LivePartitionChunk::decode(frame);
        frames.push_back(std::move(frame));
    }
    if (off != data.size())
        throw std::runtime_error("trailing bytes in TWRBAK01 backup file");
    return frames;
}

inline std::unique_ptr<rebalance::ClusterConn> connect_backup_client(
    const std::string& host, int port, const rebalance::ClientTlsOptions& tls,
    const std::string& user, const std::string& password) {
    if (!user.empty()) {
        auto conn = std::make_unique<rebalance::ClusterConn>(host, port, tls, "");
        auto r = conn->call({"AUTH", user, password});
        if (r.kind == rebalance::RespValue::Kind::error)
            throw std::runtime_error("AUTH failed: " + r.text);
        return conn;
    }
    return std::make_unique<rebalance::ClusterConn>(host, port, tls, password);
}

inline int run_backup_cli(int argc, char** argv) {
    rebalance::ClientTlsOptions tls;
    std::string user;
    std::string password;
    if (auto* p = std::getenv("TOWER_PASSWORD"); p && *p)
        password = p;

    std::vector<std::string> pos;
    for (int i = 2; i < argc; ++i) {
        View a(argv[i]);
        if (a == "--tls") {
            if (i + 3 >= argc)
                throw std::invalid_argument("--tls requires CA CERT KEY");
            tls.ca_file = argv[++i];
            tls.cert_file = argv[++i];
            tls.key_file = argv[++i];
        } else if (a == "--user") {
            if (i + 1 >= argc)
                throw std::invalid_argument("--user requires an argument");
            user = argv[++i];
        } else if (a == "--password") {
            if (i + 1 >= argc)
                throw std::invalid_argument("--password requires an argument");
            password = argv[++i];
        } else {
            pos.emplace_back(argv[i]);
        }
    }
    if (pos.size() != 3)
        throw std::invalid_argument(
            "usage: towerctl backup [--tls CA CERT KEY] [--user USER] [--password PASS] HOST PORT OUT_FILE");
    int port = 0;
    if (!detail::parse_num(pos[1], port) || port <= 0 || port > 65535)
        throw std::invalid_argument("invalid port: " + pos[1]);
    const std::string& host = pos[0];
    const std::string& out_file = pos[2];

    auto conn = connect_backup_client(host, port, tls, user, password);
    auto r = conn->call({"TOWER.BACKUP.EXPORT"});
    if (r.kind == rebalance::RespValue::Kind::error)
        throw std::runtime_error("TOWER.BACKUP.EXPORT failed: " + r.text);
    if (r.kind != rebalance::RespValue::Kind::array)
        throw std::runtime_error("unexpected TOWER.BACKUP.EXPORT reply type");

    std::string payload;
    payload.append(kBackupMagic.data(), kBackupMagic.size());
    append_u32_le(payload, static_cast<uint32_t>(r.items.size()));
    for (const auto& item : r.items) {
        if (item.kind != rebalance::RespValue::Kind::bulk)
            throw std::runtime_error("unexpected frame entry type in TOWER.BACKUP.EXPORT");
        (void)repl::LivePartitionChunk::decode(item.text);
        append_u32_le(payload, static_cast<uint32_t>(item.text.size()));
        payload.append(item.text);
    }
    write_file_fsync(out_file, payload);
    std::cout << "backup ok frames=" << r.items.size() << " bytes=" << payload.size()
              << " file=" << out_file << '\n';
    return 0;
}

inline int run_restore_cli(int argc, char** argv) {
    rebalance::ClientTlsOptions tls;
    std::string user;
    std::string password;
    if (auto* p = std::getenv("TOWER_PASSWORD"); p && *p)
        password = p;

    std::vector<std::string> pos;
    for (int i = 2; i < argc; ++i) {
        View a(argv[i]);
        if (a == "--tls") {
            if (i + 3 >= argc)
                throw std::invalid_argument("--tls requires CA CERT KEY");
            tls.ca_file = argv[++i];
            tls.cert_file = argv[++i];
            tls.key_file = argv[++i];
        } else if (a == "--user") {
            if (i + 1 >= argc)
                throw std::invalid_argument("--user requires an argument");
            user = argv[++i];
        } else if (a == "--password") {
            if (i + 1 >= argc)
                throw std::invalid_argument("--password requires an argument");
            password = argv[++i];
        } else {
            pos.emplace_back(argv[i]);
        }
    }
    if (pos.size() != 3)
        throw std::invalid_argument(
            "usage: towerctl restore [--tls CA CERT KEY] [--user USER] [--password PASS] HOST PORT IN_FILE");
    int port = 0;
    if (!detail::parse_num(pos[1], port) || port <= 0 || port > 65535)
        throw std::invalid_argument("invalid port: " + pos[1]);
    const std::string& host = pos[0];
    const std::string& in_file = pos[2];

    auto frames = decode_backup_file(in_file);
    auto conn = connect_backup_client(host, port, tls, user, password);
    int64_t total_records = 0;
    for (const auto& frame : frames) {
        auto r = conn->call({"TOWER.BACKUP.IMPORT", frame});
        if (r.kind == rebalance::RespValue::Kind::error)
            throw std::runtime_error("TOWER.BACKUP.IMPORT failed: " + r.text);
        if (r.kind != rebalance::RespValue::Kind::integer)
            throw std::runtime_error("unexpected TOWER.BACKUP.IMPORT reply type");
        total_records += r.number;
    }
    std::cout << "restore ok frames=" << frames.size() << " records=" << total_records << '\n';
    return 0;
}

} // namespace tower::cluster_admin
