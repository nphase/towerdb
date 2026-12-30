// SPDX-License-Identifier: BUSL-1.1
// Multi-group partitioned Raft cluster node with leader-lease / ReadIndex reads,
// Redis Cluster -MOVED routing, online cross-group slot rebalancing, AUTH, and native TLS 1.3 mTLS.
#include "cluster_topology.hpp"
#include "consensus.h"
#include "namespace_config.hpp"
#include "resp.hpp"
#ifdef TOWER_SERVER_TLS
#include "native_tls.hpp"
#include "peer_tls.hpp"
#endif
#include <arpa/inet.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/file.h>
#include <unistd.h>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <system_error>
#include <vector>

using namespace tower;
using namespace tower::cluster;

namespace {
uint64_t time_ms() { return monotonic_wall_ms(); }

size_t env_size(const char* name, size_t fallback, size_t lo, size_t hi) {
    auto* v = std::getenv(name);
    if (!v || !*v)
        return fallback;
    size_t n = std::stoull(v);
    if (n < lo || n > hi)
        throw std::invalid_argument(std::string("out-of-range ") + name);
    return n;
}

bool constant_time_equal(View a, View b) {
    if (a.size() != b.size())
        return false;
    unsigned char diff = 0;
    for (size_t i = 0; i < a.size(); ++i)
        diff |= static_cast<unsigned char>(a[i]) ^ static_cast<unsigned char>(b[i]);
    return diff == 0;
}

SlotScheme parse_slot_scheme(View raw) {
    auto s = upper(raw);
    if (s == "HASH65536" || s == "65536")
        return SlotScheme::hash65536;
    if (s == "CRC16" || s == "CRC16_16384" || s == "16384")
        return SlotScheme::crc16_16384;
    throw std::invalid_argument("--slot-scheme must be hash65536 or crc16");
}

bool is_cluster_read_only(View op) {
    return is_read_only_command(op) || op == "GETMETA";
}

bool is_cluster_keyed(View op) {
    return is_keyed_command(op) || op == "GETMETA" || op == "INCRLIMIT" || op == "TOUCHTTL" ||
           op == "CAS" || op == "GETDEL" || op == "PERSIST" || op == "INCRBY" || op == "DECRBY";
}

bool parse_valid_slot(View raw, size_t num_slots, uint16_t& out) {
    if (raw.empty())
        return false;
    uint32_t v = 0;
    auto end = raw.data() + raw.size();
    auto r = std::from_chars(raw.data(), end, v);
    if (r.ec != std::errc{} || r.ptr != end || v >= num_slots)
        return false;
    out = static_cast<uint16_t>(v);
    return true;
}

struct Shard {
    std::string path;
    std::unique_ptr<Device> io;
    std::unique_ptr<Engine> db;
    size_t pages = 131072, max_keys = 8192, cache_mib = 0;
    bool direct = false;
    bool external_device = false;
    Engine::RingIndex index_layout = Engine::RingIndex::standard;

    void reset() {
        // Persist circular-log data inside the group's data directory (or re-initialize
        // the group's dedicated SPDK NVMe slice) when bootstrapping or restoring a snapshot.
        db.reset();
        if (!external_device) {
            io.reset();
            if (!path.empty())
                unlink(path.c_str());
            io = open_file(path, pages, direct);
        }
        if (cache_mib)
            io->configure_cache(cache_mib * (1048576 / page));
        db = std::make_unique<Engine>(*io, max_keys, true, Engine::Format::ring,
                                      std::nullopt, index_layout);
        db->enable_expiry_budget(8);
    }
};

struct ClusterNode;

struct GroupState {
    size_t group_id = 0;
    ClusterNode* node = nullptr;
    std::vector<Shard> shards;
    std::string owners = std::string(total_slots, 0);
    std::set<uint16_t> fenced_slots;
    std::string reply;
    uint64_t replicated_ops = 0;

    GroupState(size_t gid, ClusterNode* owner_node, const std::string& gdir,
               size_t shard_count, size_t pages, size_t max_keys, size_t cache_mib, bool direct,
               Engine::RingIndex index_layout, std::vector<std::unique_ptr<Device>> nvme_slices = {})
        : group_id(gid), node(owner_node), shards(shard_count) {
        if (!shard_count || shard_count > 2)
            throw std::invalid_argument("shards-per-group must be 1 or 2");
        if (!nvme_slices.empty() && nvme_slices.size() != shard_count)
            throw std::invalid_argument("NVMe slice count mismatch");
        for (size_t i = 0; i < owners.size(); ++i)
            owners[i] = static_cast<char>(i % shard_count);
        for (size_t i = 0; i < shards.size(); ++i) {
            auto& shard = shards[i];
            shard.pages = pages;
            shard.max_keys = max_keys;
            shard.cache_mib = cache_mib;
            shard.direct = direct;
            shard.index_layout = index_layout;
            if (!nvme_slices.empty()) {
                shard.io = std::move(nvme_slices[i]);
                shard.external_device = true;
            } else {
                shard.path = gdir + "/shard_" + std::to_string(i) + ".db";
            }
            shard.reset();
        }
    }

    uint16_t partition(View key) const;
    size_t shard_owner(View key) const { return static_cast<unsigned char>(owners.at(partition(key))); }

    size_t live_keys() const {
        size_t total = 0;
        for (const auto& s : shards)
            total += s.db->size();
        return total;
    }

    std::string read_local(const Args& a, uint64_t now) const;

    std::string apply(const Args& a, uint64_t now);

    void compact(uint64_t now) {
        for (auto& s : shards)
            if (s.db->needs_cleaning() || s.db->copying()) {
                s.db->checkpoint();
                while (s.db->copying())
                    s.db->maintain(now, 64);
            }
    }

    std::string snapshot() const;
    void restore(View image);
};

struct GroupRuntime {
    size_t id = 0;
    std::unique_ptr<GroupState> state;
    ConsensusGroup* raft = nullptr;
    LeaderLease lease;
    uint64_t lease_reads = 0;
    uint64_t barrier_reads = 0;

    explicit GroupRuntime(size_t gid, uint64_t lease_ms) : id(gid), lease(lease_ms) {}
};

struct ClusterNode {
    int node_id = 1;
    int base_port = 17000;
    bool emit_moved = false;
    bool direct = false;
    bool word_index = false;
    size_t shards_per_group = 2;
    size_t cache_mib = 0;
    uint64_t lease_ms = 0;
    ClusterTopology topology;
    NamespaceTable namespaces;
    std::vector<std::unique_ptr<GroupRuntime>> groups;
#ifdef TOWER_SPDK
    std::shared_ptr<NvmeAdmin> nvme_admin;
#endif
#ifdef TOWER_SERVER_TLS
    std::unique_ptr<PeerTlsBridge> peer_tls;
#endif

    ClusterNode(int id, int base, size_t group_count, uint64_t lease_duration_ms,
                std::array<std::string, voters_per_group> hosts, bool force_moved,
                SlotScheme slot_scheme = SlotScheme::hash65536)
        : node_id(id), base_port(base), emit_moved(force_moved || group_count > 1),
          lease_ms(lease_duration_ms), topology(group_count, base, std::move(hosts), slot_scheme) {}

    std::vector<int> leader_ids() const {
        std::vector<int> ids;
        ids.reserve(groups.size());
        for (const auto& g : groups)
            ids.push_back(consensus_leader_id(g->raft));
        return ids;
    }

    void sync_slot_assignment(uint16_t slot, uint8_t dst_group, uint64_t new_epoch) {
        if (dst_group < topology.group_count)
            topology.reassign_slot(slot, dst_group, new_epoch);
    }

    std::string redirect_reply(uint16_t slot, size_t gid) const {
        if (!emit_moved)
            return "-TRYAGAIN contact elected leader\r\n";
        int lid = consensus_leader_id(groups[gid]->raft);
        return topology.moved_reply(slot, lid);
    }
};

uint16_t GroupState::partition(View key) const {
    return slot_of(key, node->topology.scheme);
}

std::string GroupState::read_local(const Args& a, uint64_t now) const {
    auto op = upper(a[0]);
    if (a.size() < 2)
        return "-ERR expected key\r\n";
    if (op == "TOWER.SLOT")
        return integer(int64_t(partition(a[1])));
    if (op == "TOWER.GROUP")
        return integer(int64_t(group_id));
    size_t src = shard_owner(a[1]);
    if (op == "TOWER.OWNER")
        return integer(int64_t(src));
    if (auto stride = multi_key_stride(op))
        for (size_t i = 1; i < a.size(); i += stride)
            if (shard_owner(a[i]) != src)
                return "-CROSSSLOT shard boundary\r\n";
    return execute(*shards[src].db, a, now, false, &node->namespaces);
}

std::string GroupState::apply(const Args& a, uint64_t now) {
    ++replicated_ops;
    auto op = upper(a[0]);
    if (op == "TOWER.SWEEP" && a.size() <= 2) {
        size_t budget = a.size() == 2 ? std::min<size_t>(1024, std::stoull(a[1])) : 64;
        uint64_t before = 0, after = 0;
        for (auto& s : shards) {
            before += s.db->expired;
            s.db->maintain(now, budget);
            after += s.db->expired;
        }
        return integer(int64_t(after - before));
    }
    // Phase 1 of online cross-group rebalancing: fence slot & export live records.
    if (op == "TOWER.FENCE" && a.size() == 4) {
        uint16_t slot = 0;
        if (!parse_valid_slot(a[1], node->topology.num_slots(), slot))
            return "-ERR invalid slot\r\n";
        uint8_t dst_group = static_cast<uint8_t>(std::stoul(a[2]));
        uint64_t new_epoch = std::stoull(a[3]);
        if (dst_group >= node->topology.group_count || dst_group == group_id)
            return "-ERR invalid destination group\r\n";
        if (new_epoch <= node->topology.epoch)
            return "-ERR stale topology epoch\r\n";
        fenced_slots.insert(slot);
        SlotTransfer tx;
        tx.slot = slot;
        tx.src_group = static_cast<uint8_t>(group_id);
        tx.dst_group = dst_group;
        tx.new_epoch = new_epoch;
        tx.scheme = node->topology.scheme;
        for (auto& s : shards)
            for (const auto& r : s.db->records())
                if (partition(r.key) == slot && (!r.expires || r.expires > now))
                    tx.records.push_back(r);
        return bulk(tx.encode());
    }
    // Phase 2 of online cross-group rebalancing: import checksummed records & bump epoch.
    if (op == "TOWER.IMPORT" && a.size() == 2) {
        SlotTransfer tx;
        try {
            tx = SlotTransfer::decode(a[1], node->topology.scheme);
        } catch (const std::exception& e) {
            return std::string("-ERR ") + e.what() + "\r\n";
        }
        if (tx.dst_group != group_id)
            return "-ERR wrong destination group\r\n";
        std::vector<std::vector<Record>> batches(shards.size());
        for (auto& r : tx.records) {
            if (!r.expires || r.expires > now)
                batches[shard_owner(r.key)].push_back(std::move(r));
        }
        for (size_t i = 0; i < shards.size(); ++i)
            if (batches[i].size() + shards[i].db->size() > shards[i].max_keys)
                return "-OOM target shard full\r\n";
        for (size_t i = 0; i < shards.size(); ++i)
            if (!batches[i].empty())
                shards[i].db->batch(std::move(batches[i]));
        fenced_slots.erase(tx.slot);
        node->sync_slot_assignment(tx.slot, tx.dst_group, tx.new_epoch);
        return integer(int64_t(tx.records.size()));
    }
    // Phase 3 of online cross-group rebalancing: cut over slot & tombstone source records.
    if (op == "TOWER.COMMIT_MOVE" && a.size() == 5) {
        uint16_t slot = 0;
        if (!parse_valid_slot(a[1], node->topology.num_slots(), slot))
            return "-ERR invalid slot\r\n";
        uint8_t src_group = static_cast<uint8_t>(std::stoul(a[2]));
        uint8_t dst_group = static_cast<uint8_t>(std::stoul(a[3]));
        uint64_t new_epoch = std::stoull(a[4]);
        if (src_group != group_id || dst_group >= node->topology.group_count || dst_group == src_group)
            return "-ERR invalid source or destination group\r\n";
        for (auto& s : shards) {
            std::vector<Record> remove;
            for (const auto& r : s.db->records())
                if (partition(r.key) == slot)
                    remove.push_back({r.key, "", 0, true});
            if (!remove.empty())
                s.db->batch(std::move(remove));
        }
        fenced_slots.erase(slot);
        node->sync_slot_assignment(slot, dst_group, new_epoch);
        return integer(1);
    }
    if (op == "TOWER.TOPOLOGY_SYNC" && a.size() == 4) {
        uint16_t slot = 0;
        if (!parse_valid_slot(a[1], node->topology.num_slots(), slot))
            return "-ERR invalid slot\r\n";
        uint8_t dst_group = static_cast<uint8_t>(std::stoul(a[2]));
        uint64_t new_epoch = std::stoull(a[3]);
        node->sync_slot_assignment(slot, dst_group, new_epoch);
        return "+OK\r\n";
    }
    if (a.size() < 2)
        return "-ERR expected key\r\n";
    uint16_t slot = partition(a[1]);
    if (op == "TOWER.SLOT")
        return integer(int64_t(slot));
    if (op == "TOWER.GROUP")
        return integer(int64_t(node->topology.group_of_slot(slot)));
    if (node->topology.group_of_slot(slot) != group_id)
        return node->redirect_reply(slot, node->topology.group_of_slot(slot));
    if (!is_cluster_read_only(op) && fenced_slots.contains(slot))
        return "-TRYAGAIN slot migrating\r\n";

    size_t src = shard_owner(a[1]);
    auto& db = *shards[src].db;
    if (op == "TOWER.OWNER")
        return integer(int64_t(src));
    if (op == "TOWER.MOVE" && a.size() == 3 && (a[2] == "0" || a[2] == "1")) {
        size_t target = static_cast<size_t>(a[2][0] - '0');
        if (target >= shards.size())
            return "-ERR invalid target shard\r\n";
        if (src == target)
            return integer(0);
        auto& dst = *shards[target].db;
        std::vector<Record> move, remove;
        for (auto& r : db.records())
            if (partition(r.key) == slot) {
                if (r.expires && r.expires <= now) {
                    remove.push_back({r.key, "", 0, true});
                    continue;
                }
                move.push_back(r);
                remove.push_back({r.key, "", 0, true});
            }
        if (move.size() + dst.size() > shards[target].max_keys)
            return "-OOM target full\r\n";
        if (!move.empty())
            dst.batch(std::move(move));
        if (!remove.empty())
            db.batch(std::move(remove));
        owners[slot] = static_cast<char>(target);
        return integer(1);
    }
    if (op.starts_with("TOWER.") || op == "INFO" || op == "DBSIZE")
        return "-ERR unsupported\r\n";
    if (auto stride = multi_key_stride(op))
        for (size_t i = 1; i < a.size(); i += stride) {
            if (node->topology.group_of_key(a[i]) != group_id)
                return "-CROSSSLOT group boundary\r\n";
            if (shard_owner(a[i]) != src)
                return "-CROSSSLOT shard boundary\r\n";
        }
    return execute(db, a, now, false, &node->namespaces);
}

std::string GroupState::snapshot() const {
    // TWRRAFT2 includes topology map and fenced slots for multi-group durability.
    std::string image = "TWRRAFT2" + owners;
    image += node->topology.serialize_map();
    append_u64(image, fenced_slots.size());
    for (uint16_t s : fenced_slots)
        append_u16(image, s);
    for (const auto& shard : shards)
        for (const auto& r : shard.db->records()) {
            append_u64(image, r.expires);
            append_u64(image, r.key.size());
            append_u64(image, r.value.size());
            image += r.key;
            image += r.value;
        }
    append_u64(image, hash_key(image));
    return image;
}

void GroupState::restore(View image) {
    const bool v2 = image.starts_with("TWRRAFT2");
    if ((!v2 && !image.starts_with("TWRRAFT1")) || image.size() < 65552)
        throw std::runtime_error("invalid cluster snapshot");
    auto end = image.substr(image.size() - 8);
    image.remove_suffix(8);
    if (take_u64(end) != hash_key(image))
        throw std::runtime_error("cluster checksum");
    owners = std::string(image.substr(8, total_slots));
    for (char& c : owners) {
        if (static_cast<unsigned char>(c) > 1)
            throw std::runtime_error("invalid owner");
        if (shards.size() == 1)
            c = 0;
    }
    image.remove_prefix(8 + total_slots);
    fenced_slots.clear();
    if (v2) {
        ClusterTopology snap_topo(node->topology.group_count, node->base_port, node->topology.hosts,
                                  node->topology.scheme);
        snap_topo.restore_map(image);
        if (snap_topo.epoch > node->topology.epoch) {
            node->topology.slot_group = std::move(snap_topo.slot_group);
            node->topology.epoch = snap_topo.epoch;
        }
        auto fenced_n = take_u64(image);
        for (uint64_t i = 0; i < fenced_n; ++i)
            fenced_slots.insert(take_u16(image));
    }
    for (auto& s : shards)
        s.reset();
    while (!image.empty()) {
        auto expires = take_u64(image), k = take_u64(image), v = take_u64(image);
        if (k > 256 || v > 8192 || k + v > image.size())
            throw std::runtime_error("bad record");
        auto key = image.substr(0, k);
        shards[shard_owner(key)].db->put(
            {std::string(key), std::string(image.substr(k, v)), expires});
        image.remove_prefix(k + v);
    }
}

int fsm_apply_cb(void* ctx, const char* bytes, size_t n, void** result) {
    auto& state = *static_cast<GroupState*>(ctx);
    View data(bytes, n);
    auto now = take_u64(data);
    Args args;
    if (!parse(data, args))
        return 1;
    state.compact(now);
    try {
        state.reply = state.apply(args, now);
    } catch (const Full&) {
        state.reply = "-OOM shard full\r\n";
    }
    *result = &state.reply;
    return 0;
}

int fsm_snapshot_cb(void* ctx, void** out, size_t* n) {
    auto image = static_cast<GroupState*>(ctx)->snapshot();
    *out = consensus_alloc(image.size());
    if (!*out)
        return 1;
    std::memcpy(*out, image.data(), image.size());
    *n = image.size();
    return 0;
}

int fsm_restore_cb(void* ctx, const char* data, size_t n) {
    static_cast<GroupState*>(ctx)->restore({data, n});
    return 0;
}

struct Peer {
    std::string in, out;
    bool pending = false;
    bool auth = false;
#ifdef TOWER_SERVER_TLS
    std::unique_ptr<NativeTls> tls;
#endif
};

struct SubmitCtx {
    std::shared_ptr<Peer> peer;
    GroupRuntime* group = nullptr;
    uint64_t term = 0;
};

struct BarrierReadCtx {
    std::shared_ptr<Peer> peer;
    GroupRuntime* group = nullptr;
    Args args;
    uint64_t term = 0;
    uint64_t started_ms = 0;
};

struct AdminChangeCtx {
    std::shared_ptr<Peer> peer;
};

void on_submit_done(void* ctx, int status, const void* result) {
    std::unique_ptr<SubmitCtx> ptr(static_cast<SubmitCtx*>(ctx));
    ptr->peer->pending = false;
    if (status || !result) {
        if (ptr->group)
            ptr->group->lease.revoke();
        ptr->peer->out = "-TRYAGAIN quorum unavailable\r\n";
    } else {
        if (ptr->group && consensus_is_leader(ptr->group->raft))
            ptr->group->lease.renew(consensus_term(ptr->group->raft), time_ms());
        ptr->peer->out = *static_cast<const std::string*>(result);
    }
}

void on_barrier_read_done(void* ctx, int status) {
    std::unique_ptr<BarrierReadCtx> ptr(static_cast<BarrierReadCtx*>(ctx));
    ptr->peer->pending = false;
    auto* g = ptr->group;
    if (status || !consensus_is_leader(g->raft) || consensus_term(g->raft) != ptr->term) {
        g->lease.revoke();
        ptr->peer->out = "-TRYAGAIN quorum unavailable\r\n";
        return;
    }
    const auto now = time_ms();
    g->lease.renew(ptr->term, now);
    ++g->barrier_reads;
    try {
        ptr->peer->out = g->state->read_local(ptr->args, now);
    } catch (const std::exception& e) {
        ptr->peer->out = std::string("-ERR ") + e.what() + "\r\n";
    }
}

void on_admin_change_done(void* ctx, int status) {
    std::unique_ptr<AdminChangeCtx> ptr(static_cast<AdminChangeCtx*>(ctx));
    ptr->peer->pending = false;
    ptr->peer->out = status ? "-TRYAGAIN configuration change failed\r\n" : "+OK\r\n";
}

std::string cluster_password() {
    auto* p = std::getenv("TOWER_PASSWORD");
    return p ? std::string(p) : std::string();
}

std::string format_info(const ClusterNode& node, bool tls_enabled) {
    std::string body;
    auto field = [&](const std::string& k, auto v) {
        body += k + ":" + std::to_string(v) + "\r\n";
    };
    size_t leader_groups = 0, total_keys = 0;
    uint64_t lease_reads = 0, barrier_reads = 0, replicated = 0;
    uint64_t storage_reads = 0, storage_writes = 0, cache_hits = 0, cache_misses = 0;
    bool using_nvme = false;
    for (const auto& g : node.groups) {
        if (consensus_is_leader(g->raft))
            ++leader_groups;
        total_keys += g->state->live_keys();
        lease_reads += g->lease_reads;
        barrier_reads += g->barrier_reads;
        replicated += g->state->replicated_ops;
        for (const auto& s : g->state->shards) {
            using_nvme |= s.external_device;
            storage_reads += s.io->reads;
            storage_writes += s.io->writes;
            cache_hits += s.io->cache_hits;
            cache_misses += s.io->cache_misses;
        }
    }
    body += "# Cluster\r\n";
    field("node_id", node.node_id);
    field("groups", node.groups.size());
    field("shards_per_group", node.shards_per_group);
    body += std::string("storage_backend:") + (using_nvme ? "nvme" : "file") + "\r\n";
    body += std::string("slot_scheme:") + slot_scheme_name(node.topology.scheme) + "\r\n";
    field("leader_groups", leader_groups);
    field("topology_epoch", node.topology.epoch);
    field("lease_ms", node.lease_ms);
    field("lease_reads", lease_reads);
    field("barrier_reads", barrier_reads);
    field("replicated_ops", replicated);
    field("storage_pages_read", storage_reads);
    field("storage_pages_written", storage_writes);
    field("cache_page_hits", cache_hits);
    field("cache_page_misses", cache_misses);
    field("tls_enabled", tls_enabled ? 1 : 0);
    field("storage_direct", node.direct ? 1 : 0);
    field("word_index", node.word_index ? 1 : 0);
    field("cache_mib", node.cache_mib);
#ifdef TOWER_SERVER_TLS
    field("peer_tls_enabled", node.peer_tls ? 1 : 0);
    if (node.peer_tls) {
        field("peer_tls_inbound", node.peer_tls->inbound_ok.load());
        field("peer_tls_outbound", node.peer_tls->outbound_ok.load());
        field("peer_tls_rejected", node.peer_tls->rejected.load());
    }
#else
    field("peer_tls_enabled", 0);
#endif
    field("keys", total_keys);
    body += node.namespaces.info_summary();
    for (const auto& g : node.groups) {
        std::string p = "group_" + std::to_string(g->id) + "_";
        body += p + "role:" + (consensus_is_leader(g->raft) ? "leader" : "follower") + "\r\n";
        field(p + "leader", consensus_leader_id(g->raft));
        field(p + "term", consensus_term(g->raft));
        field(p + "last_applied", consensus_last_applied(g->raft));
        field(p + "keys", g->state->live_keys());
        field(p + "lease_reads", g->lease_reads);
        field(p + "barrier_reads", g->barrier_reads);
    }
    return bulk(body);
}

void submit_to_group(std::shared_ptr<Peer> c, GroupRuntime& grp, View frame) {
    auto payload = encode_raft_payload(time_ms(), frame);
    auto* ctx = new SubmitCtx{c, &grp, consensus_term(grp.raft)};
    c->pending = true;
    int rc = consensus_submit(grp.raft, payload.data(), payload.size(), ctx, on_submit_done);
    if (rc) {
        c->pending = false;
        c->out = "-TRYAGAIN command rejected\r\n";
        delete ctx;
    }
}

void handle(std::shared_ptr<Peer> c, ClusterNode& node, const std::string& password, bool tls_enabled) {
    Args args;
    auto n = parse(c->in, args);
    if (!n)
        return;
    auto frame = c->in.substr(0, n);
    c->in.erase(0, n);
    const auto op = upper(args[0]);

    if (!password.empty() && !c->auth) {
        if (op == "AUTH" && args.size() == 2 && constant_time_equal(args[1], password)) {
            c->auth = true;
#ifdef TOWER_SERVER_TLS
            if (c->tls)
                c->tls->authenticated();
#endif
            c->out = "+OK\r\n";
        } else {
            c->out = op == "AUTH" ? "-WRONGPASS invalid password\r\n"
                                  : "-NOAUTH Authentication required.\r\n";
        }
        return;
    }
    if (op == "AUTH") {
        c->out = password.empty() ? "-ERR Client sent AUTH, but no password is set\r\n" : "+OK\r\n";
        return;
    }
    if (op == "PING") {
        c->out = args.size() == 2 ? bulk(args[1]) : "+PONG\r\n";
        return;
    }
    if (op == "INFO") {
        c->out = format_info(node, tls_enabled);
        return;
    }
    if (op == "CLUSTER" && args.size() >= 2 && upper(args[1]) == "SLOTS") {
        c->out = node.topology.cluster_slots_resp(node.leader_ids());
        return;
    }
    if (op == "TOWER.TOPOLOGY") {
        c->out = bulk(node.topology.summary(node.leader_ids()));
        return;
    }
    if (op == "TOWER.ROLES") {
        std::string text;
        for (const auto& g : node.groups) {
            text += "g" + std::to_string(g->id) + ":" +
                    (consensus_is_leader(g->raft) ? "leader" : "follower") +
                    ":term=" + std::to_string(consensus_term(g->raft)) +
                    ":applied=" + std::to_string(consensus_last_applied(g->raft)) +
                    ":leader_id=" + std::to_string(consensus_leader_id(g->raft)) + "\n";
        }
        c->out = bulk(text);
        return;
    }
    if (op == "ROLE") {
        size_t gid = 0;
        if (args.size() == 2) {
            gid = std::stoull(args[1]);
            if (gid >= node.groups.size()) {
                c->out = "-ERR invalid group\r\n";
                return;
            }
        }
        c->out = consensus_is_leader(node.groups[gid]->raft) ? "+leader\r\n" : "+follower\r\n";
        return;
    }
    if (op == "TOWER.CLUSTER" && args.size() >= 2) {
        auto sub = upper(args[1]);
        if (sub == "VOTERS") {
            size_t gid = args.size() >= 3 ? std::stoull(args[2]) : 0;
            if (gid >= node.groups.size()) {
                c->out = "-ERR invalid group\r\n";
                return;
            }
            char buf[1024];
            auto len = consensus_voters(node.groups[gid]->raft, buf, sizeof(buf));
            c->out = bulk(View(buf, len));
            return;
        }
        if (sub == "ADD-VOTER" && args.size() == 5) {
            size_t gid = std::stoull(args[2]);
            int vid = std::stoi(args[3]);
            if (gid >= node.groups.size() || vid < 1) {
                c->out = "-ERR invalid group or voter id\r\n";
                return;
            }
            auto& grp = *node.groups[gid];
            if (!consensus_is_leader(grp.raft)) {
                c->out = "-TRYAGAIN contact elected leader\r\n";
                return;
            }
            auto* ctx = new AdminChangeCtx{c};
            c->pending = true;
            if (consensus_add_voter(grp.raft, vid, args[4].c_str(), ctx, on_admin_change_done)) {
                c->pending = false;
                c->out = "-TRYAGAIN add-voter rejected\r\n";
                delete ctx;
            }
            return;
        }
        if (sub == "REMOVE-VOTER" && args.size() == 4) {
            size_t gid = std::stoull(args[2]);
            int vid = std::stoi(args[3]);
            if (gid >= node.groups.size() || vid < 1) {
                c->out = "-ERR invalid group or voter id\r\n";
                return;
            }
            auto& grp = *node.groups[gid];
            if (!consensus_is_leader(grp.raft)) {
                c->out = "-TRYAGAIN contact elected leader\r\n";
                return;
            }
            auto* ctx = new AdminChangeCtx{c};
            c->pending = true;
            if (consensus_remove_voter(grp.raft, vid, ctx, on_admin_change_done)) {
                c->pending = false;
                c->out = "-TRYAGAIN remove-voter rejected\r\n";
                delete ctx;
            }
            return;
        }
        c->out = "-ERR unknown TOWER.CLUSTER subcommand\r\n";
        return;
    }

    // Cross-group rebalancing commands target an explicit group by slot or payload.
    if (op == "TOWER.FENCE" && args.size() == 4) {
        uint16_t slot = 0;
        if (!parse_valid_slot(args[1], node.topology.num_slots(), slot)) {
            c->out = "-ERR invalid slot\r\n";
            return;
        }
        size_t gid = node.topology.group_of_slot(slot);
        auto& grp = *node.groups[gid];
        if (!consensus_is_leader(grp.raft)) {
            c->out = node.redirect_reply(slot, gid);
            return;
        }
        submit_to_group(c, grp, frame);
        return;
    }
    if (op == "TOWER.IMPORT" && args.size() == 2) {
        SlotTransfer tx;
        try {
            tx = SlotTransfer::decode(args[1], node.topology.scheme);
        } catch (const std::exception& e) {
            c->out = std::string("-ERR ") + e.what() + "\r\n";
            return;
        }
        if (tx.dst_group >= node.groups.size()) {
            c->out = "-ERR invalid destination group\r\n";
            return;
        }
        auto& grp = *node.groups[tx.dst_group];
        if (!consensus_is_leader(grp.raft)) {
            c->out = node.redirect_reply(tx.slot, tx.dst_group);
            return;
        }
        submit_to_group(c, grp, frame);
        return;
    }
    if (op == "TOWER.COMMIT_MOVE" && args.size() == 5) {
        uint16_t slot = 0;
        if (!parse_valid_slot(args[1], node.topology.num_slots(), slot)) {
            c->out = "-ERR invalid slot\r\n";
            return;
        }
        size_t gid = std::stoull(args[2]);
        if (gid >= node.groups.size()) {
            c->out = "-ERR invalid source group\r\n";
            return;
        }
        auto& grp = *node.groups[gid];
        if (!consensus_is_leader(grp.raft)) {
            c->out = node.redirect_reply(slot, gid);
            return;
        }
        submit_to_group(c, grp, frame);
        return;
    }
    if (op == "TOWER.TOPOLOGY_SYNC" && args.size() == 5) {
        uint16_t slot = 0;
        if (!parse_valid_slot(args[1], node.topology.num_slots(), slot)) {
            c->out = "-ERR invalid slot\r\n";
            return;
        }
        size_t gid = std::stoull(args[4]);
        if (gid >= node.groups.size()) {
            c->out = "-ERR invalid group\r\n";
            return;
        }
        auto& grp = *node.groups[gid];
        if (!consensus_is_leader(grp.raft)) {
            c->out = "-TRYAGAIN contact elected leader\r\n";
            return;
        }
        // Replicate 4-arg TOWER.TOPOLOGY_SYNC <slot> <dst_group> <epoch> into group gid.
        std::string sync_frame = "*4\r\n" + bulk("TOWER.TOPOLOGY_SYNC") + bulk(args[1]) +
                                 bulk(args[2]) + bulk(args[3]);
        submit_to_group(c, grp, sync_frame);
        return;
    }
    if (op == "TOWER.SWEEP" && args.size() <= 3) {
        size_t gid = args.size() == 3 ? std::stoull(args[2]) : 0;
        if (gid >= node.groups.size()) {
            c->out = "-ERR invalid group\r\n";
            return;
        }
        auto& grp = *node.groups[gid];
        if (!consensus_is_leader(grp.raft)) {
            c->out = "-TRYAGAIN contact elected leader\r\n";
            return;
        }
        std::string sweep_frame = args.size() >= 2
                                      ? "*2\r\n" + bulk("TOWER.SWEEP") + bulk(args[1])
                                      : "*1\r\n" + bulk("TOWER.SWEEP");
        submit_to_group(c, grp, sweep_frame);
        return;
    }

    // Route keyed commands to their owning consensus group.
    size_t gid = 0;
    uint16_t slot = 0;
    const bool keyed = args.size() >= 2 && is_cluster_keyed(op);
    if (keyed) {
        slot = slot_of(args[1], node.topology.scheme);
        gid = node.topology.group_of_slot(slot);
        if (auto stride = multi_key_stride(op))
            for (size_t i = 1; i < args.size(); i += stride)
                if (node.topology.group_of_key(args[i]) != gid) {
                    c->out = "-CROSSSLOT group boundary\r\n";
                    return;
                }
    }

    auto& grp = *node.groups[gid];
    if (!consensus_is_leader(grp.raft)) {
        grp.lease.revoke();
        c->out = keyed ? node.redirect_reply(slot, gid)
                       : "-TRYAGAIN contact elected leader\r\n";
        return;
    }

    // Fast path: leader-lease or ReadIndex (raft_barrier) read without Raft log append.
    if (node.lease_ms > 0 && is_cluster_read_only(op) && args.size() >= 2) {
        const auto now = time_ms();
        const auto term = consensus_term(grp.raft);
        if (grp.lease.active(term, true, now)) {
            ++grp.lease_reads;
            c->out = grp.state->read_local(args, now);
            return;
        }
        auto* ctx = new BarrierReadCtx{c, &grp, std::move(args), term, now};
        c->pending = true;
        if (consensus_barrier(grp.raft, ctx, on_barrier_read_done)) {
            c->pending = false;
            c->out = "-TRYAGAIN barrier rejected\r\n";
            delete ctx;
        }
        return;
    }

    submit_to_group(c, grp, frame);
}

void verify_identity(int dir, int id, int base, size_t groups, SlotScheme scheme,
                     const char* const hosts[]) {
    std::string expected = (groups == 1 ? "tower-raft-1 " : "tower-raft-2 ") +
                           std::to_string(id) + " " + std::to_string(base);
    if (groups > 1)
        expected += " g=" + std::to_string(groups);
    if (scheme != SlotScheme::hash65536)
        expected += std::string(" s=") + slot_scheme_name(scheme);
    for (int i = 0; i < 3; ++i)
        expected += " " + std::string(hosts[i]);
    expected += "\n";
    int fd = openat(dir, "tower.identity", O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd >= 0) {
        if (write(fd, expected.data(), expected.size()) != ssize_t(expected.size()) || fsync(fd) ||
            fsync(dir))
            throw std::runtime_error("persist voter identity");
    } else {
        fd = openat(dir, "tower.identity", O_RDONLY | O_NOFOLLOW);
        if (fd < 0)
            throw std::runtime_error("open voter identity");
        char bytes[256];
        auto n = read(fd, bytes, sizeof(bytes));
        if (n < 0 || View(bytes, n) != expected)
            throw std::runtime_error("voter identity or peer configuration changed");
    }
    close(fd);
}

void serve(ClusterNode& node, const std::string& bind_ip, int port) {
    const std::string password = cluster_password();
    in_addr bind_addr{};
    bind_addr.s_addr = htonl(INADDR_LOOPBACK);
    bool tls_enabled = false;
#ifdef TOWER_SERVER_TLS
    NativeTls::Context tls_ctx;
    TlsAdmission admission(64, false);
    if (auto* pem = std::getenv("TOWER_SERVER_PEM"); pem && *pem) {
        tls_ctx = NativeTls::configure(bind_ip, bind_addr, !password.empty());
        tls_enabled = true;
    } else
#endif
    {
        if (inet_pton(AF_INET, bind_ip.c_str(), &bind_addr) != 1)
            throw std::invalid_argument("invalid --bind IPv4 address");
    }

    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0), one = 1;
    if (fd < 0 || setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)))
        throw std::system_error(errno, std::generic_category(), "create client listener");
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr = bind_addr;
    addr.sin_port = htons(port);
    if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)))
        throw std::system_error(errno, std::generic_category(),
                                "bind client port " + std::to_string(port));
    if (listen(fd, 64))
        throw std::system_error(errno, std::generic_category(),
                                "listen on client port " + std::to_string(port));

    std::map<int, std::shared_ptr<Peer>> peers;
    while (true) {
        consensus_poll();
#ifdef TOWER_SPDK
        if (node.nvme_admin)
            node.nvme_admin->service();
#endif
        bool buffered = false;
        std::vector<pollfd> pollset{{fd, POLLIN, 0}};
        std::vector<int> fds;
        fds.reserve(peers.size());
        for (auto& [sock, p] : peers) {
            short mask = static_cast<short>(p->pending ? 0 : p->out.empty() ? POLLIN : POLLOUT);
#ifdef TOWER_SERVER_TLS
            if (p->tls)
                mask = p->tls->events(mask, buffered);
#endif
            pollset.push_back({sock, mask, 0});
            fds.push_back(sock);
        }
        poll(pollset.data(), pollset.size(), buffered ? 0 : 1);
        if (pollset[0].revents & POLLIN) {
            int client = accept4(fd, nullptr, nullptr, SOCK_NONBLOCK);
            if (client >= 0) {
                if (peers.size() < 128) {
                    auto p = std::make_shared<Peer>();
#ifdef TOWER_SERVER_TLS
                    if (tls_enabled) {
                        p->tls = NativeTls::open(tls_ctx.get(), client, admission);
                        if (!p->tls) {
                            close(client);
                            continue;
                        }
                    }
#endif
                    peers.emplace(client, std::move(p));
                } else {
                    close(client);
                }
            }
        }
        for (size_t i = 0; i < fds.size(); ++i) {
            int sock = fds[i];
            short events = pollset[i + 1].revents;
            auto p = peers.at(sock);
            bool drop = (events & (POLLERR | POLLNVAL)) != 0;
#ifdef TOWER_SERVER_TLS
            if (!drop && p->tls) {
                auto step = p->tls->advance(events, p->auth);
                if (step == NativeTls::Step::close)
                    drop = true;
                else if (step == NativeTls::Step::yield)
                    continue;
                if (!drop && p->tls->retrying_write() && !p->out.empty()) {
                    if (!p->tls->send(p->out))
                        drop = true;
                    continue;
                }
            }
#endif
            if (!drop && (events & POLLHUP) && !(events & POLLIN))
                drop = true;
            if (!drop && (events & POLLIN)) {
                char data[16384];
#ifdef TOWER_SERVER_TLS
                if (p->tls) {
                    ssize_t n = 0;
                    auto step = p->tls->receive(data, sizeof(data), n);
                    if (step == NativeTls::Step::close || n == 0)
                        drop = true;
                    else if (step == NativeTls::Step::proceed && n > 0)
                        p->in.append(data, static_cast<size_t>(n));
                } else
#endif
                {
                    auto n = recv(sock, data, sizeof(data), 0);
                    if (n <= 0)
                        drop = true;
                    else
                        p->in.append(data, static_cast<size_t>(n));
                }
            }
            if (!drop && !p->out.empty() && ((events & POLLOUT) || tls_enabled)) {
#ifdef TOWER_SERVER_TLS
                if (p->tls) {
                    if (p->tls->can_start_write() && !p->tls->send(p->out))
                        drop = true;
                } else
#endif
                {
                    auto n = send(sock, p->out.data(), p->out.size(), MSG_NOSIGNAL);
                    if (n <= 0)
                        drop = true;
                    else
                        p->out.erase(0, static_cast<size_t>(n));
                }
            }
            if (p->in.size() > 262144)
                drop = true;
            if (!drop && !p->pending && p->out.empty() && !p->in.empty()) {
                try {
                    handle(p, node, password, tls_enabled);
                } catch (const ProtocolError&) {
                    drop = true;
                }
                if (!drop && !p->out.empty()) {
#ifdef TOWER_SERVER_TLS
                    if (p->tls) {
                        if (p->tls->can_start_write() && !p->tls->send(p->out))
                            drop = true;
                    } else
#endif
                    {
                        auto n = send(sock, p->out.data(), p->out.size(), MSG_NOSIGNAL);
                        if (n > 0)
                            p->out.erase(0, static_cast<size_t>(n));
                        else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK)
                            drop = true;
                    }
                }
            }
            if (drop) {
                close(sock);
                peers.erase(sock);
            }
        }
    }
}
} // namespace

int main(int argc, char** argv) try {
    size_t group_count = env_size("TOWER_CLUSTER_GROUPS", 1, 1, max_groups);
    uint64_t lease_ms = env_size("TOWER_CLUSTER_LEASE_MS", 0, 0, 5000);
    size_t cache_mib = env_size("TOWER_CLUSTER_CACHE_MIB", 0, 0, 65536);
    std::optional<size_t> shards_per_group_opt;
    bool direct = env_size("TOWER_CLUSTER_DIRECT", 0, 0, 1) != 0;
    bool word_index = env_size("TOWER_CLUSTER_WORD_INDEX", 0, 0, 1) != 0;
    std::string bind_ip = "127.0.0.1";
    std::string nvme_pcie, nvme_tcp, nvme_set, config_path;
    SlotScheme slot_scheme = SlotScheme::hash65536;
    bool force_moved = false;
    std::vector<const char*> pos;
    for (int i = 1; i < argc; ++i) {
        View arg(argv[i]);
        if (arg == "--groups" && i + 1 < argc) {
            group_count = std::stoull(argv[++i]);
        } else if (arg == "--shards-per-group" && i + 1 < argc) {
            shards_per_group_opt = std::stoull(argv[++i]);
        } else if (arg == "--slot-scheme" && i + 1 < argc) {
            slot_scheme = parse_slot_scheme(argv[++i]);
        } else if (arg == "--config" && i + 1 < argc) {
            config_path = argv[++i];
        } else if (arg == "--lease-ms" && i + 1 < argc) {
            lease_ms = std::stoull(argv[++i]);
        } else if (arg == "--cache-mib" && i + 1 < argc) {
            cache_mib = std::stoull(argv[++i]);
        } else if (arg == "--direct") {
            direct = true;
        } else if (arg == "--word-index") {
            word_index = true;
        } else if (arg == "--bind" && i + 1 < argc) {
            bind_ip = argv[++i];
        } else if (arg == "--nvme-pcie" && i + 1 < argc) {
            nvme_pcie = argv[++i];
        } else if (arg == "--nvme-tcp" && i + 1 < argc) {
            nvme_tcp = argv[++i];
        } else if (arg == "--nvme-set" && i + 1 < argc) {
            nvme_set = argv[++i];
        } else if (arg == "--moved") {
            force_moved = true;
        } else {
            pos.push_back(argv[i]);
        }
    }
    const int nvme_targets = (!nvme_pcie.empty()) + (!nvme_tcp.empty()) + (!nvme_set.empty());
    if (nvme_targets > 1)
        throw std::invalid_argument("specify at most one of --nvme-pcie, --nvme-tcp, --nvme-set");
    const size_t shards_per_group = shards_per_group_opt.value_or(nvme_targets ? 1 : 2);
    if (!shards_per_group || shards_per_group > 2)
        throw std::invalid_argument("--shards-per-group must be 1 or 2");
    if (pos.size() != 3 && pos.size() != 6)
        throw std::runtime_error(
            "tower_cluster [--groups N] [--shards-per-group 1|2] [--slot-scheme hash65536|crc16] "
            "[--config PATH] [--lease-ms MS] [--cache-mib N] [--direct] [--word-index] "
            "[--nvme-pcie TR | --nvme-tcp TR | --nvme-set MAP] [--bind IP] [--moved] "
            "ID BASE_PORT RAFT_DIRECTORY [IP1 IP2 IP3]");
    int id = std::stoi(pos[0]), base = std::stoi(pos[1]);
    if (!group_count || group_count > max_groups)
        throw std::invalid_argument("groups must be 1..64");
    const bool want_peer_tls =
        std::getenv("TOWER_PEER_PEM") && *std::getenv("TOWER_PEER_PEM");
    const int max_port = want_peer_tls
                             ? (base + 1024 + 3 * 256)
                             : (base + static_cast<int>(group_count) * 16 + 16);
    if (id < 1 || id > 3 || base < 1024 || max_port > 65535)
        throw std::runtime_error("id or port");

    std::filesystem::create_directories(pos[2]);
    int lock = open(pos[2], O_DIRECTORY | O_RDONLY);
    if (lock < 0 || flock(lock, LOCK_EX | LOCK_NB))
        throw std::runtime_error("directory lock");
    signal(SIGPIPE, SIG_IGN);

    const char* hosts[] = {"127.0.0.1", "127.0.0.1", "127.0.0.1"};
    if (pos.size() == 6) {
        for (unsigned i = 0; i < 3; ++i) {
            in_addr ip{};
            if (inet_pton(AF_INET, pos[i + 3], &ip) != 1)
                throw std::invalid_argument("IPv4 peer address");
            auto a = ntohl(ip.s_addr);
            if ((a >> 24) != 10 && (a >> 20) != 0xac1 && (a >> 16) != 0xc0a8 && (a >> 24) != 127)
                throw std::invalid_argument("use an isolated private network");
            hosts[i] = pos[i + 3];
        }
    }

    verify_identity(lock, id, base, group_count, slot_scheme, hosts);

    const size_t pages = env_size("TOWER_CLUSTER_PAGES", group_count > 1 ? 32768 : 131072, 1024, 1ULL << 26);
    const size_t max_keys = env_size("TOWER_CLUSTER_KEYS", 8192, 64, 1ULL << 24);
    const auto idx_layout = word_index ? Engine::RingIndex::word : Engine::RingIndex::standard;

    ClusterNode node(id, base, group_count, lease_ms, {hosts[0], hosts[1], hosts[2]}, force_moved,
                     slot_scheme);
    if (!config_path.empty())
        node.namespaces = NamespaceTable::load_file(config_path);
    node.direct = direct;
    node.word_index = word_index;
    node.shards_per_group = shards_per_group;
    node.cache_mib = cache_mib;

    std::vector<std::unique_ptr<Device>> nvme_owners;
    if (nvme_targets) {
#ifdef TOWER_SPDK
        const size_t total_shards = group_count * shards_per_group;
        NvmeSet nvme = !nvme_set.empty()
                           ? open_nvme_layout(nvme_set, total_shards)
                           : open_nvme_set(!nvme_tcp.empty() ? nvme_tcp : nvme_pcie, 1,
                                           !nvme_tcp.empty(), total_shards);
        node.nvme_admin = nvme.admin;
        nvme_owners = std::move(nvme.owners);
#else
        throw std::invalid_argument("NVMe cluster backend requires a TOWER_SPDK build");
#endif
    }

#ifdef TOWER_SERVER_TLS
    if (want_peer_tls) {
        auto* peer_pem = std::getenv("TOWER_PEER_PEM");
        auto* peer_ca = std::getenv("TOWER_PEER_CA");
        if (!peer_ca || !*peer_ca)
            throw std::invalid_argument("peer mTLS requires both TOWER_PEER_PEM and TOWER_PEER_CA");
        node.peer_tls = std::make_unique<PeerTlsBridge>(
            peer_pem, peer_ca, id, base, group_count, node.topology.hosts);
    }
#endif
    node.groups.reserve(group_count);
    for (size_t g = 0; g < group_count; ++g) {
        auto grp = std::make_unique<GroupRuntime>(g, lease_ms);
        std::string gdir = group_count == 1 ? std::string(pos[2])
                                            : (std::string(pos[2]) + "/g" + std::to_string(g));
        std::filesystem::create_directories(gdir);
        std::vector<std::unique_ptr<Device>> slice_vec;
        if (!nvme_owners.empty()) {
            slice_vec.reserve(shards_per_group);
            for (size_t s = 0; s < shards_per_group; ++s)
                slice_vec.push_back(std::move(nvme_owners[g * shards_per_group + s]));
        }
        grp->state = std::make_unique<GroupState>(g, &node, gdir, shards_per_group, pages, max_keys,
                                                  cache_mib, direct, idx_layout, std::move(slice_vec));
        std::array<std::string, 3> pub_strs;
        const char* pub_ptrs[3];
#ifdef TOWER_SERVER_TLS
        std::array<std::string, 3> tls_strs;
        const char* tls_ptrs[3];
#endif
        for (int v = 1; v <= 3; ++v) {
            pub_strs[v - 1] = std::string(hosts[v - 1]) + ":" +
                              std::to_string(raft_port(base, g, v));
            pub_ptrs[v - 1] = pub_strs[v - 1].c_str();
#ifdef TOWER_SERVER_TLS
            if (node.peer_tls) {
                tls_strs[v - 1] = "127.0.0.1:" +
                                  std::to_string(peer_tls_internal_port(base, id, g, v));
                tls_ptrs[v - 1] = tls_strs[v - 1].c_str();
            }
#endif
        }
        const char* const* override_ptrs = nullptr;
#ifdef TOWER_SERVER_TLS
        if (node.peer_tls)
            override_ptrs = tls_ptrs;
#endif
        grp->raft = consensus_open(id, pub_ptrs, override_ptrs, gdir.c_str(), grp->state.get(),
                                   fsm_apply_cb, fsm_snapshot_cb, fsm_restore_cb);
        node.groups.push_back(std::move(grp));
    }

    serve(node, bind_ip, client_port(base, id));
} catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
}
