// SPDX-License-Identifier: BUSL-1.1
// Lightweight zero-hop adapter embedding tower::repl::PartitionReplica directly into BasicReactor.
#pragma once

#include "namespace_config.hpp"
#include "primary_backup.hpp"
#include "reply_target.hpp"
#include "resp.hpp"
#include <algorithm>
#include <cstdint>
#include <deque>
#include <functional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace tower::repl {

struct ReactorReplConfig {
    bool enabled = false;
    int node_id = 1;
    uint32_t partition_id = 0;
    uint64_t initial_epoch = 1;
    uint64_t lease_ms = 500;
    ReplicaRole role = ReplicaRole::primary;
    std::vector<int> isr = {1};
    size_t tail_entries = 1024;
    size_t tail_bytes = 64ULL << 20;
    const NamespaceTable* namespaces = nullptr;
};

// Zero-hop outbound replication callback invoked directly on the owning reactor thread.
using ReplSendFn = std::function<void(uint32_t partition_id, View encoded_frame)>;

struct ReactorReplStats {
    uint64_t batches_sent = 0;
    uint64_t batches_applied = 0;
    uint64_t acks_received = 0;
    uint64_t stale_epoch_rejects = 0;
    uint64_t lease_read_rejects = 0;
    uint64_t lease_reads = 0;
    uint64_t pending_replies = 0;
    uint64_t delta_catchups = 0;
    uint64_t last_lsn = 0;
    uint64_t durable_lsn = 0;
    uint64_t committed_lsn = 0;
    uint64_t current_epoch = 0;
    ReplicaRole role = ReplicaRole::backup;
    size_t isr_size = 0;
};

struct ReactorReplState {
    struct PendingReplReply {
        ReplyTarget* target = nullptr;
        uint64_t epoch = 0;
        uint64_t lsn = 0;
        ReplTier tier = ReplTier::durable;
        std::string reply;
        std::vector<std::string> keys;
    };

    struct TurnDurableWaiter {
        ReplyTarget* target = nullptr;
        std::string reply;
        std::vector<std::string> keys;
    };

    PartitionReplica replica;
    QuorumTracker quorum;
    ReplSendFn on_send;
    const NamespaceTable* namespaces = nullptr;
    std::deque<PendingReplReply> pending_replies;
    std::unordered_map<std::string, uint32_t> inflight_key_refs;
    std::vector<ReplMutation> turn_durable_mutations;
    std::vector<TurnDurableWaiter> turn_durable_waiters;
    uint64_t turn_durable_wall_ms = 0;
    std::vector<ReplMutation> turn_periodic_mutations;
    std::vector<TurnDurableWaiter> turn_periodic_waiters;
    uint64_t turn_periodic_wall_ms = 0;
    std::vector<ReplMutation> turn_async_mutations;
    uint64_t turn_async_wall_ms = 0;

    void track_pending_keys(const std::vector<std::string>& keys) {
        for (const auto& k : keys)
            ++inflight_key_refs[k];
    }

    void untrack_pending_keys(const std::vector<std::string>& keys) {
        for (const auto& k : keys) {
            auto it = inflight_key_refs.find(k);
            if (it != inflight_key_refs.end()) {
                if (it->second <= 1)
                    inflight_key_refs.erase(it);
                else
                    --it->second;
            }
        }
    }

    bool has_inflight_key(View key) const {
        if (inflight_key_refs.empty())
            return false;
        return inflight_key_refs.find(std::string(key)) != inflight_key_refs.end();
    }

    // Returns the latest uncommitted write entry touching any key referenced by
    // `args`, or nullptr if all referenced keys are already quorum-committed.
    const PendingReplReply* find_key_barrier(const Args& args, View op) const {
        if (inflight_key_refs.empty() || args.size() < 2)
            return nullptr;
        const size_t stride = multi_key_stride(op);
        const auto key_is_inflight = [&](const std::string& k) {
            return inflight_key_refs.find(k) != inflight_key_refs.end();
        };
        bool hit = false;
        if (stride > 0) {
            for (size_t i = 1; i < args.size(); i += stride) {
                if (key_is_inflight(args[i])) {
                    hit = true;
                    break;
                }
            }
        } else if (key_is_inflight(args[1])) {
            hit = true;
        }
        if (!hit)
            return nullptr;
        for (auto it = pending_replies.rbegin(); it != pending_replies.rend(); ++it) {
            if (it->keys.empty())
                continue;
            if (stride > 0) {
                for (size_t i = 1; i < args.size(); i += stride) {
                    if (std::find(it->keys.begin(), it->keys.end(), args[i]) != it->keys.end())
                        return &(*it);
                }
            } else if (std::find(it->keys.begin(), it->keys.end(), args[1]) != it->keys.end()) {
                return &(*it);
            }
        }
        return pending_replies.empty() ? nullptr : &pending_replies.back();
    }

    // Monotonic telemetry counters owned exclusively by the reactor thread.
    uint64_t batches_sent = 0;
    uint64_t batches_applied = 0;
    uint64_t acks_received = 0;
    uint64_t stale_epoch_rejects = 0;
    uint64_t lease_read_rejects = 0;
    uint64_t delta_catchups = 0;

    ReactorReplState(Engine& db, const ReactorReplConfig& cfg, uint64_t now_ms,
                     ReplSendFn send = {})
        : replica(cfg.node_id, cfg.partition_id, db, cfg.role, cfg.initial_epoch, cfg.lease_ms,
                  cfg.tail_entries, cfg.tail_bytes),
          quorum(cfg.node_id, cfg.isr), on_send(std::move(send)), namespaces(cfg.namespaces) {
        if (cfg.role == ReplicaRole::primary)
            replica.promote_primary(cfg.initial_epoch, now_ms);
    }

    ReactorReplStats stats() const noexcept {
        return ReactorReplStats{
            batches_sent,
            batches_applied,
            acks_received,
            stale_epoch_rejects,
            lease_read_rejects,
            replica.stats().lease_reads,
            pending_replies.size(),
            delta_catchups,
            replica.last_lsn(),
            replica.durable_lsn(),
            quorum.committed_lsn(),
            replica.current_epoch(),
            replica.role(),
            quorum.isr_size(),
        };
    }
};

// Maps NamespaceDurability for a key's prefix to ReplTier, falling back to `fallback`.
inline ReplTier resolve_repl_tier(View key, const NamespaceTable* namespaces,
                                  ReplTier fallback) noexcept {
    if (!namespaces)
        return fallback;
    const auto* policy = namespaces->match(key);
    if (!policy)
        return fallback;
    switch (policy->durability) {
    case NamespaceDurability::durable:
        return ReplTier::durable;
    case NamespaceDurability::periodic:
        return ReplTier::periodic;
    case NamespaceDurability::async:
        return ReplTier::async;
    }
    return fallback;
}

// Returns true if the key's namespace defines a positive default_ttl_ms.
inline bool has_default_ttl(View key, const NamespaceTable* namespaces) noexcept {
    if (!namespaces)
        return false;
    const auto* policy = namespaces->match(key);
    return policy && policy->default_ttl_ms > 0;
}

// Strongest (lowest enum value: durable < periodic < async) tier across all mutations.
inline ReplTier strongest_repl_tier(const std::vector<ReplMutation>& mutations,
                                    const NamespaceTable* namespaces,
                                    ReplTier fallback) noexcept {
    if (mutations.empty())
        return fallback;
    ReplTier best = ReplTier::async;
    for (const auto& m : mutations) {
        const auto t = resolve_repl_tier(m.key, namespaces, fallback);
        if (static_cast<uint8_t>(t) < static_cast<uint8_t>(best))
            best = t;
    }
    return best;
}

// Commands that bypass role/lease fencing (control & liveness).
inline bool is_repl_bypass_command(View op) noexcept {
    return op == "PING" || op == "SELECT" || op == "DBSIZE" || op == "TOWER.COMMIT" ||
           op == "TOWER.CHECKPOINT";
}

// Non-mutating data read commands gated by LeaderLease.
inline bool is_repl_read_command(View op) noexcept {
    return op == "GET" || op == "GETMETA" || op == "TTL" || op == "PTTL" || op == "EXISTS" ||
           op == "MGET" || op == mget_pttl;
}

// Builds exact post-mutation ReplMutations for a command executed on `db`.
// Returns an empty vector for read-only commands, errors, and no-op writes
// (e.g. failed SET NX/XX, CAS :0, INCRLIMIT :0, DEL :0, TOUCHTTL :0, EXPIRE :0, PERSIST :0).
inline std::vector<ReplMutation> mutations_from_command(const Args& args, const std::string& reply,
                                                        uint64_t /*now_ms*/, Engine& db,
                                                        const NamespaceTable* ns) {
    std::vector<ReplMutation> out;
    if (args.empty() || reply.empty() || reply.front() == '-')
        return out;

    const std::string op = upper(args[0]);
    if (is_repl_bypass_command(op) || is_repl_read_command(op))
        return out;

    if (op == "SET") {
        if (reply != "+OK\r\n" || args.size() < 3)
            return out;
        // Fast path for plain 3-arg SET without namespace default TTL.
        if (args.size() == 3 && (!ns || !ns->match(args[1]) || !ns->match(args[1])->default_ttl_ms)) {
            out.push_back(ReplMutation::make_set(args[1], args[2], 0));
            return out;
        }
        // Read staged record directly from active.pending / staged (no disk read, exact deadline).
        if (auto r = db.get(args[1], 0))
            out.push_back(ReplMutation::make_set(r->key, r->value, r->expires));
        return out;
    }

    if (op == "MSET" || op == "MSETNX") {
        if (op == "MSET" ? (reply != "+OK\r\n") : (reply != ":1\r\n"))
            return out;
        out.reserve(args.size() / 2);
        for (size_t i = 1; i + 1 < args.size(); i += 2)
            out.push_back(ReplMutation::make_set(args[i], args[i + 1], 0));
        return out;
    }

    if (op == "DEL" || op == "UNLINK") {
        if (reply.front() != ':' || reply == ":0\r\n")
            return out;
        out.reserve(args.size() - 1);
        for (size_t i = 1; i < args.size(); ++i) {
            if (std::find(args.begin() + 1, args.begin() + i, args[i]) == args.begin() + i)
                out.push_back(ReplMutation::make_del(args[i]));
        }
        return out;
    }

    if (op == "GETDEL") {
        if (reply == "$-1\r\n" || reply == "_\r\n" || args.size() < 2)
            return out;
        out.push_back(ReplMutation::make_del(args[1]));
        return out;
    }

    if (op == "INCR" || op == "DECR" || op == "INCRBY" || op == "DECRBY") {
        if (reply.front() != ':' || args.size() < 2)
            return out;
        if (auto r = db.get(args[1], 0))
            out.push_back(ReplMutation::make_set(r->key, r->value, r->expires));
        return out;
    }

    if (op == "INCRLIMIT") {
        if (!reply.starts_with("*3\r\n:1\r\n") || args.size() < 2)
            return out;
        if (auto r = db.get(args[1], 0))
            out.push_back(ReplMutation::make_set(r->key, r->value, r->expires));
        return out;
    }

    if (op == "TOUCHTTL") {
        if (reply != ":1\r\n" || args.size() < 2)
            return out;
        if (auto r = db.get(args[1], 0))
            out.push_back(ReplMutation::make_set(r->key, r->value, r->expires));
        return out;
    }

    if (op == "CAS") {
        if (!reply.starts_with("*2\r\n:1\r\n") || args.size() < 2)
            return out;
        if (auto r = db.get(args[1], 0))
            out.push_back(ReplMutation::make_set(r->key, r->value, r->expires));
        return out;
    }

    if (op == "EXPIRE" || op == "PEXPIRE") {
        if (reply != ":1\r\n" || args.size() < 2)
            return out;
        if (auto r = db.get(args[1], 0))
            out.push_back(ReplMutation::make_set(r->key, r->value, r->expires));
        else
            out.push_back(ReplMutation::make_del(args[1]));
        return out;
    }

    if (op == "PERSIST") {
        if (reply != ":1\r\n" || args.size() < 2)
            return out;
        if (auto r = db.get(args[1], 0))
            out.push_back(ReplMutation::make_set(r->key, r->value, 0));
        return out;
    }

    return out;
}

} // namespace tower::repl
