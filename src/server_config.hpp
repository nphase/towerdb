// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "cluster_topology.hpp"
#include "engine.hpp"
#include "namespace_config.hpp"
#include "reactor.hpp"
#include "repl_transport.hpp"
#include "reply_pass.hpp"
#ifdef TOWER_PUBLICATION_CUT
#include "publication_cut.hpp"
#endif
#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <limits>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

namespace tower {
inline size_t number(View v, size_t maximum) {
    size_t i;
    auto r = std::from_chars(v.data(), v.data() + v.size(), i);
    if (r.ec != std::errc{} || r.ptr != v.data() + v.size() || !i || i > maximum)
        throw std::invalid_argument("invalid numeric option");
    return i;
}
inline std::vector<int> parse_node_id_csv(View v) {
    if (v.empty())
        throw std::invalid_argument("invalid node ID list");
    std::vector<int> ids;
    size_t pos = 0;
    while (pos <= v.size()) {
        const size_t comma = v.find(',', pos);
        const View token = comma == View::npos ? v.substr(pos) : v.substr(pos, comma - pos);
        if (token.empty())
            throw std::invalid_argument("empty node ID in list");
        const int id = static_cast<int>(number(token, 0x7fffffff));
        if (std::find(ids.begin(), ids.end(), id) == ids.end())
            ids.push_back(id);
        if (comma == View::npos)
            break;
        pos = comma + 1;
    }
    return ids;
}
struct Config {
#ifdef TOWER_CLEANER_SLOTS
    std::shared_ptr<testing::CleanerGroup> cleaner_group;
#endif
    std::string file, mode = "durable", tcp, pci, nvme_set, mtls_bind, bind_addr, config_file;
    NamespaceTable namespaces;
    int owner_watch_fd = 0, request_watch_fd = 0;
    size_t mtls_pending = 0;
    bool profile_handshakes = false;
    int handshake_cpu = -1;
    size_t port = 6380, shards = 1, keys = 100000, pages = 65536, flush_ms = 10, cache_mib = 0;
    size_t overwrite_cache_mib = 0;
    size_t poll_us = 0, read_depth = 1, group_sets = 1, checkpoint_step_pct = 50;
    size_t replay_depth = 1;
    bool reactor = false, async_writes = false, yield_reads = false, work_budgets = false;
    bool reply_slots = false;
    ReplyPass trace_pass = ReplyPass::disabled;
    bool check_replies() const {
        return early_replies || trace_pass == ReplyPass::scan || trace_pass == ReplyPass::collect;
    }
    bool adaptive_wake = false, rotate_accept = false, reuse_replies = false, early_replies = false;
    bool trace_cpu = false, trace_work = false, trace_capacity = false, trace_progress = false;
    bool nvme_stats = false, nvme_poll_stats = false;
    bool descriptor_fua = false;
    bool profile_get = false, trace_requests = false, trace_owners = false, reserve_checkpoint = false;
    bool async_ttl_sets = false, ttl_probes = false, ttl_reclaim = false;
    bool publish_during_gets = false, reclaim_probes = false, join_reclaim_set = false;
    bool sector_gets = false;
    bool group_probes = false, early_probes = false, async_mget = false, share_gets = false;
    bool poll_gets_before_service = false;
    bool defer_follower_probes = false;
    bool async_probes = false, async_checkpoint = false, defer_mirrors = false, skip_empty = false;
    Engine::Format format = Engine::Format::banks;
    Engine::RingIndex ring_index = Engine::RingIndex::standard;
    size_t ring_start_pct = 0, expiry_budget = 0;
#ifdef TOWER_TRIGGER_TRIAL
    // Only the disposable four-controller comparison uses a nonuniform threshold.
    std::optional<size_t> trial_owner;
    size_t trial_pct(size_t n) const {
        return trial_owner == n ? 75 : ring_start_pct;
    }
#endif
    bool async_appends = false, async_reclaim = false, async_expiry = false;
    bool trace_reclaim_cpu = false, pack_reclaim = false, pack_appends = false, ring_cache = false;
    bool pack_reclaim_records = false, pack_reclaim_set = false, pack_reclaim_window = false;
    bool protect_cache = false;
    bool wide_reclaim = false;
    bool reclaim_by_page = false;
    bool reclaim_headroom = false, trim_prefix = false;
    bool yield_reclaim = false;
    bool allow_shard_checkpoints = false;
    bool coalesce_reclaim = false, pace_groups = false, scale_reclaim = false;
    bool coalesce_sets = false, coalesce_mset = false;
    ResumeGets resume_gets = ResumeGets::off;
    bool direct = false, initialize = false, overlap = false, prefill = false;
    std::string recovery_id;
    int repl_node_id = 0; // 0 = disabled; > 0 enables embedded BasicReactor replication
    uint64_t repl_epoch = 1;
    uint64_t repl_lease_ms = 500;
    repl::ReplicaRole repl_role = repl::ReplicaRole::primary;
    std::vector<int> repl_isr;
    std::string repl_listen;
    std::string repl_host = "127.0.0.1";
    std::vector<repl::ReplEndpoint> repl_peers;
    size_t repl_io_threads = 0; // 0 = auto (2 when shards >= 4, else 1)
    bool cluster_mode = false;
    int g0_voter_id = 0;
    std::vector<repl::ReplEndpoint> g0_voters;
    std::vector<repl::ReplEndpoint> g0_raft_peers;
    std::string g0_dir;
    size_t g0_partitions = 0; // 0 = default to shards
    size_t g0_rf = 3;
    cluster::SlotScheme slot_scheme = cluster::SlotScheme::crc16_16384;
    bool auto_failover = true;
    uint64_t g0_heartbeat_ms = 100;
    uint64_t g0_timeout_ms = 600;
    uint64_t g0_lease_ms = 500;
    std::string watermark_path(size_t owner_id) const {
        if (file.empty() || repl_node_id <= 0)
            return {};
        return file + ".wm." + std::to_string(owner_id);
    }
    bool read_only() const { return !recovery_id.empty(); }
};
inline Config options(int argc, char** argv) {
    Config c;
    bool repl_flags_set = false;
    bool repl_role_set = false;
    bool repl_lease_set = false;
    for (int i = 1; i < argc; ++i) {
        View k = argv[i];
        if (k == "--cluster-mode") {
            c.cluster_mode = true;
            continue;
        }
        if (k == "--auto-failover") {
            c.auto_failover = true;
            continue;
        }
        if (k == "--no-auto-failover") {
            c.auto_failover = false;
            continue;
        }
        if (k == "--read-only") {
            // One public continuity marker shared by every owner of this start.
            std::random_device source;
            c.recovery_id = "r";
            for (int j = 0; j < 32; ++j)
                c.recovery_id += "0123456789abcdef"[source() & 15];
            continue;
        }
        if (k == "--reactor") {
            c.reactor = true;
            continue;
        }
        if (k == "--compact-index" || k == "--dense-index" || k == "--word-index") {
            if (c.ring_index != Engine::RingIndex::standard)
                throw std::invalid_argument("select one index layout");
            c.ring_index = k == "--word-index" ? Engine::RingIndex::word :
                           k == "--dense-index" ? Engine::RingIndex::dense : Engine::RingIndex::compact;
            continue;
        }
        if (k == "--ring") {
            c.format = Engine::Format::ring;
            continue;
        }
        if (k == "--allow-shard-checkpoints") {
            c.allow_shard_checkpoints = true;
            continue;
        }
        if (k == "--ring-cache") {
            c.ring_cache = true;
            continue;
        }
        if (k == "--protect-cache") {
            c.protect_cache = true;
            continue;
        }
        if (k == "--pack-appends") {
            c.pack_appends = true;
            continue;
        }
        if (k == "--pack-reclaim") {
            c.pack_reclaim = true;
            continue;
        }
        if (k == "--pack-reclaim-records") {
            c.pack_reclaim = c.pack_reclaim_records = true;
            continue;
        }
        if (k == "--pack-reclaim-window") {
            c.pack_reclaim = c.pack_reclaim_records = c.pack_reclaim_window = true;
            continue;
        }
        if (k == "--pack-reclaim-set") {
            c.pack_reclaim = c.pack_reclaim_records = c.pack_reclaim_set = c.join_reclaim_set = true;
            continue;
        }
        if (k == "--scale-reclaim") {
            c.scale_reclaim = true;
            continue;
        }
        if (k == "--reclaim-headroom") {
            c.reclaim_headroom = true;
            continue;
        }
        if (k == "--trim-prefix") {
            c.trim_prefix = true;
            continue;
        }
        if (k == "--yield-reclaim") {
            c.yield_reclaim = true;
            continue;
        }
        if (k == "--wide-reclaim") {
            c.wide_reclaim = true;
            continue;
        }
        if (k == "--reclaim-by-page") {
            c.reclaim_by_page = true;
            continue;
        }
        if (k == "--pace-groups") {
            c.pace_groups = true;
            continue;
        }
        if (k == "--coalesce-mset") {
            c.coalesce_mset = true;
            continue;
        }
        if (k == "--coalesce-sets") {
            c.coalesce_sets = true;
            continue;
        }
        if (k == "--coalesce-reclaim") {
            c.coalesce_reclaim = true;
            continue;
        }
        if (k == "--async-expiry") {
            c.async_expiry = true;
            continue;
        }
        if (k == "--async-reclaim") {
            c.async_reclaim = true;
            continue;
        }
        if (k == "--async-appends") {
            c.async_appends = true;
            continue;
        }
        if (k == "--ttl-probes") {
            c.ttl_probes = true;
            continue;
        }
        if (k == "--ttl-reclaim") {
            c.ttl_reclaim = true;
            continue;
        }
        if (k == "--async-ttl-sets") {
            c.async_ttl_sets = true;
            continue;
        }
        if (k == "--sector-gets") {
            c.sector_gets = true;
            continue;
        }
        if (k == "--poll-gets-before-service") {
            c.poll_gets_before_service = true;
            continue;
        }
        if (k == "--share-gets") {
            c.share_gets = true;
            continue;
        }
        if (k == "--async-mget") {
            c.async_mget = true;
            continue;
        }
        if (k == "--publish-during-gets") {
            c.publish_during_gets = true;
            continue;
        }
        if (k == "--join-reclaim-set") {
            c.join_reclaim_set = true;
            continue;
        }
        if (k == "--reclaim-probes") {
            c.reclaim_probes = true;
            continue;
        }
        if (k == "--early-probes") {
            c.early_probes = true;
            continue;
        }
        if (k == "--defer-follower-probes") {
            c.defer_follower_probes = true;
            continue;
        }
        if (k == "--group-probes") {
            c.group_probes = true;
            continue;
        }
        if (k == "--async-probes") {
            c.async_probes = true;
            continue;
        }
        if (k == "--skip-empty") {
            c.skip_empty = true;
            continue;
        }
        if (k == "--defer-mirrors") {
            c.defer_mirrors = true;
            continue;
        }
        if (k == "--async-checkpoint") {
            c.async_checkpoint = true;
            continue;
        }
        if (k == "--reserve-checkpoint") {
            c.reserve_checkpoint = true;
            continue;
        }
        if (k == "--adaptive-wake") {
            c.adaptive_wake = true;
            continue;
        }
        if (k == "--reply-slots") {
            c.reply_slots = true;
            continue;
        }
        if (k == "--early-replies") {
            c.early_replies = true;
            continue;
        }
        if (k == "--reuse-replies") {
            c.reuse_replies = true;
            continue;
        }
        if (k == "--rotate-accept") {
            c.rotate_accept = true;
            continue;
        }
        if (k == "--descriptor-fua") {
            c.descriptor_fua = true;
            continue;
        }
        if (k == "--nvme-stats") {
            c.nvme_stats = true;
            continue;
        }
        if (k == "--nvme-poll-stats") {
            c.nvme_stats = c.nvme_poll_stats = true;
            continue;
        }
        if (k == "--trace-progress") {
            c.trace_progress = true;
            continue;
        }
        if (k == "--trace-work") {
            c.trace_work = c.trace_cpu = true;
            continue;
        }
        if (k == "--trace-reclaim-cpu") {
            c.trace_reclaim_cpu = true;
            continue;
        }
        if (k == "--trace-cpu") {
            c.trace_cpu = true;
            continue;
        }
        if (k == "--trace-owners") {
            c.trace_owners = true;
            continue;
        }
        if (k == "--trace-capacity") {
            c.trace_capacity = true;
            continue;
        }
        if (k == "--trace-requests") {
            c.trace_requests = true;
            continue;
        }
#ifdef TOWER_SERVER_TLS
        if (k == "--profile-handshakes") {
            c.profile_handshakes = true;
            continue;
        }
#endif
        if (k == "--profile-get") {
            c.profile_get = true;
            continue;
        }
        if (k == "--prefill") {
            c.prefill = true;
            continue;
        }
        if (k == "--work-budgets") {
            c.work_budgets = c.yield_reads = true;
            continue;
        }
        if (k == "--yield-reads") {
            c.yield_reads = true;
            continue;
        }
        if (k == "--async-writes") {
            c.async_writes = true;
            continue;
        }
        if (k == "--overlap-reads") {
            c.overlap = true;
            continue;
        }
        if (k == "--direct") {
            c.direct = true;
            continue;
        }
        if (k == "--initialize") {
            c.initialize = true;
            continue;
        }
        if (++i == argc)
            throw std::invalid_argument("missing option value");
        View v = argv[i];
        if (k == "--trace-reply-pass") {
            if (c.trace_pass != ReplyPass::disabled)
                throw std::invalid_argument("specify one --trace-reply-pass");
            c.trace_pass = reply_pass(v);
        } else if (k == "--file")
            c.file = v;
        else if (k == "--config") {
            if (v.empty() || !c.config_file.empty())
                throw std::invalid_argument("specify one --config path");
            c.config_file = std::string(v);
        }
#ifdef TOWER_SERVER_TLS
#ifdef __linux__
        else if (k == "--handshake-cpu") {
            if (c.handshake_cpu >= 0)
                throw std::invalid_argument("specify one --handshake-cpu");
            c.handshake_cpu = v == "0" ? 0 : int(number(v, CPU_SETSIZE - 1));
        }
#endif
        else if (k == "--mtls-pending") {
            if (c.mtls_pending)
                throw std::invalid_argument("specify one --mtls-pending limit");
            c.mtls_pending = number(v, ReactorGroup::max_clients);
        } else if (k == "--mtls-bind") {
            if (v.empty() || !c.mtls_bind.empty())
                throw std::invalid_argument("specify one --mtls-bind address");
            c.mtls_bind = v;
        }
#endif
#if defined(__linux__) && !defined(TOWER_SEASTAR)
        else if (k == "--owner-watch-fd")
            c.owner_watch_fd = number(v, 0x7fffffff);
        else if (k == "--request-watch-fd")
            c.request_watch_fd = number(v, 0x7fffffff);
#endif
        else if (k == "--bind") {
            if (v.empty())
                throw std::invalid_argument("--bind requires an IPv4 address");
            c.bind_addr = v;
        } else if (k == "--port")
            c.port = number(v, 65535);
        else if (k == "--shards")
            c.shards = number(v, 64);
        else if (k == "--keys")
            c.keys = number(v, 100000000000ULL);
        else if (k == "--pages")
            c.pages = number(v, 1ULL << 40);
        else if (k == "--cache-mib")
            c.cache_mib = v == "0" ? 0 : number(v, 1ULL << 20);
        else if (k == "--overwrite-cache-mib")
            c.overwrite_cache_mib = v == "0" ? 0 : number(v, 1ULL << 20);
        else if (k == "--expiry-budget")
            c.expiry_budget = number(v, 32);
        else if (k == "--resume-gets") {
            if (v == "clean")
                c.resume_gets = ResumeGets::clean;
            else if (v == "commit")
                c.resume_gets = ResumeGets::commit;
            else if (v == "queued")
                c.resume_gets = ResumeGets::queued;
            else if (v == "probes")
                c.resume_gets = ResumeGets::probes;
            else if (v == "probe-scan")
                c.resume_gets = ResumeGets::probe_scan;
            else if (v == "independent")
                c.resume_gets = ResumeGets::independent;
            else if (v == "maintenance")
                c.resume_gets = ResumeGets::maintenance;
            else
                throw std::invalid_argument("--resume-gets expects clean, commit, queued, probes, probe-scan, independent or maintenance");
        } else if (k == "--ring-start-pct")
            c.ring_start_pct = number(v, 95);
#ifdef TOWER_TRIGGER_TRIAL
        else if (k == "--trial-clean-owner") {
            if (c.trial_owner)
                throw std::invalid_argument("select one trial owner");
            c.trial_owner = number(v, 4) - 1;
        }
#endif
#ifdef TOWER_CLEANER_SLOTS
        else if (k == "--scratch-cleaner-delay-us")
            c.cleaner_group = std::make_shared<testing::CleanerGroup>(microseconds(number(v, 10000)));
#endif
        else if (k == "--checkpoint-step-pct")
            c.checkpoint_step_pct = number(v, 50);
        else if (k == "--group-sets")
            c.group_sets = number(v, 8);
        else if (k == "--read-depth")
            c.read_depth = number(v, AsyncReader::limit);
        else if (k == "--replay-depth")
            c.replay_depth = number(v, ReplayQueue::limit);
        else if (k == "--poll-us")
            c.poll_us = v == "0" ? 0 : number(v, 10000);
        else if (k == "--flush-ms")
            c.flush_ms = number(v, 60000);
        else if (k == "--repl-node-id")
            c.repl_node_id = static_cast<int>(number(v, 0x7fffffff));
        else if (k == "--repl-epoch") {
            repl_flags_set = true;
            c.repl_epoch = number(v, std::numeric_limits<uint64_t>::max());
        } else if (k == "--repl-lease-ms") {
            repl_flags_set = true;
            repl_lease_set = true;
            c.repl_lease_ms = number(v, 30000);
            if (c.repl_lease_ms < 50)
                throw std::invalid_argument("--repl-lease-ms must be between 50 and 30000");
        } else if (k == "--repl-role") {
            repl_flags_set = true;
            repl_role_set = true;
            if (v == "primary")
                c.repl_role = repl::ReplicaRole::primary;
            else if (v == "backup")
                c.repl_role = repl::ReplicaRole::backup;
            else
                throw std::invalid_argument("--repl-role expects primary or backup");
        } else if (k == "--repl-isr") {
            repl_flags_set = true;
            c.repl_isr = parse_node_id_csv(v);
        } else if (k == "--repl-listen") {
            repl_flags_set = true;
            c.repl_listen = v;
        } else if (k == "--repl-host") {
            c.repl_host = std::string(v);
        } else if (k == "--repl-peers") {
            repl_flags_set = true;
            c.repl_peers = repl::parse_repl_peers_csv(v);
        } else if (k == "--repl-io-threads") {
            repl_flags_set = true;
            c.repl_io_threads = number(v, 16);
        } else if (k == "--g0-voters") {
            c.g0_voters = repl::parse_repl_peers_csv(v);
        } else if (k == "--g0-voter-id") {
            c.g0_voter_id = static_cast<int>(number(v, 0x7fffffff));
        } else if (k == "--g0-raft-peers") {
            c.g0_raft_peers = repl::parse_repl_peers_csv(v);
        } else if (k == "--g0-dir") {
            c.g0_dir = std::string(v);
        } else if (k == "--g0-partitions") {
            c.g0_partitions = number(v, 4096);
        } else if (k == "--g0-rf") {
            c.g0_rf = number(v, 64);
        } else if (k == "--slot-scheme") {
            auto s = upper(v);
            if (s == "CRC16" || s == "CRC16_16384" || s == "16384")
                c.slot_scheme = cluster::SlotScheme::crc16_16384;
            else if (s == "HASH65536" || s == "65536")
                c.slot_scheme = cluster::SlotScheme::hash65536;
            else
                throw std::invalid_argument("--slot-scheme expects crc16 or hash65536");
        } else if (k == "--g0-heartbeat-ms") {
            c.g0_heartbeat_ms = number(v, 60000);
        } else if (k == "--g0-timeout-ms") {
            c.g0_timeout_ms = number(v, 300000);
        } else if (k == "--g0-lease-ms") {
            c.g0_lease_ms = number(v, 30000);
            if (c.g0_lease_ms < 50)
                throw std::invalid_argument("--g0-lease-ms must be between 50 and 30000");
        } else if (k == "--durability")
            c.mode = v;
#ifdef TOWER_SPDK
        else if (k == "--nvme-tcp" || k == "--nvme-pcie" || k == "--nvme-set") {
            if (v.empty() || !c.tcp.empty() || !c.pci.empty() || !c.nvme_set.empty())
                throw std::invalid_argument("specify one explicit NVMe target or set");
            (k == "--nvme-tcp" ? c.tcp : k == "--nvme-pcie" ? c.pci : c.nvme_set) = v;
        }
#endif
        else
            throw std::invalid_argument("unknown option");
    }
    if (c.handshake_cpu >= 0 && (!c.reactor || c.mtls_bind.empty()))
        throw std::invalid_argument("--handshake-cpu requires --reactor and --mtls-bind");
    if ((c.mtls_pending || c.profile_handshakes) && c.mtls_bind.empty())
        throw std::invalid_argument("handshake options require --mtls-bind");
    if (c.mode != "durable" && c.mode != "periodic" && c.mode != "buffered")
        throw std::invalid_argument("unknown durability");
    if (c.read_only() && (c.initialize || c.prefill || c.mode != "durable"))
        throw std::invalid_argument("--read-only requires durable storage without --initialize or --prefill");
    if ((!c.file.empty() + !c.tcp.empty() + !c.pci.empty() + !c.nvme_set.empty()) != 1 ||
        (c.file.empty() && (c.direct || c.prefill)))
        throw std::invalid_argument("choose --file PATH or one explicit NVMe target");
    if (!c.nvme_set.empty() && (c.shards < 2 || !c.reactor))
        throw std::invalid_argument("--nvme-set requires multiple reactors");
    if (c.file.empty() && c.shards > 1 && !c.reactor)
        throw std::invalid_argument("multiple NVMe shards require --reactor");
    if (c.async_expiry && (!c.async_reclaim || !c.expiry_budget ||
                           c.expiry_budget > AsyncReader::copy_slots))
        throw std::invalid_argument("--async-expiry requires --async-reclaim and --expiry-budget 1 to 8");
    if (c.ring_index == Engine::RingIndex::compact && c.format != Engine::Format::ring)
        throw std::invalid_argument("--compact-index requires --ring");
    if (c.ring_index == Engine::RingIndex::dense && c.format != Engine::Format::ring)
        throw std::invalid_argument("--dense-index requires --ring");
    if (c.ring_index == Engine::RingIndex::word && c.format != Engine::Format::ring)
        throw std::invalid_argument("--word-index requires --ring");
    if (c.expiry_budget && c.format != Engine::Format::ring)
        throw std::invalid_argument("--expiry-budget requires --ring");
    if (c.ring_start_pct && (c.ring_start_pct < 75 || c.format != Engine::Format::ring))
        throw std::invalid_argument("--ring-start-pct requires --ring and a value from 75 to 95");
#ifdef TOWER_TRIGGER_TRIAL
    if (c.shards != 4 || c.nvme_set.empty() || c.initialize || c.mtls_bind != "127.0.0.1" ||
        !c.async_reclaim || !c.ring_start_pct || (c.trial_owner && c.ring_start_pct <= 75))
        throw std::invalid_argument("trigger trial requires four loaded loopback owners and a deferred control");
#endif
    if (c.format == Engine::Format::ring &&
        (!c.reactor || c.mode != "durable" || c.async_checkpoint ||
         c.reserve_checkpoint || c.checkpoint_step_pct != 50))
        throw std::invalid_argument("--ring requires a durable reactor without bank options");
    if (resume_during_probe(c.resume_gets) && !c.async_probes)
        throw std::invalid_argument(c.resume_gets == ResumeGets::probes ?
            "--resume-gets probes requires --async-probes" : "--resume-gets probe-scan requires --async-probes");
    if (c.resume_gets != ResumeGets::off && (!c.async_reclaim || !c.work_budgets))
        throw std::invalid_argument("--resume-gets requires --async-reclaim and --work-budgets");
    if (c.allow_shard_checkpoints && (c.format != Engine::Format::ring || c.shards < 2))
        throw std::invalid_argument("--allow-shard-checkpoints requires --ring and multiple shards");
    if (c.ring_cache && (c.format != Engine::Format::ring || !c.cache_mib))
        throw std::invalid_argument("--ring-cache requires --ring and a positive --cache-mib");
    if (c.protect_cache && (!c.ring_cache || !c.async_reclaim))
        throw std::invalid_argument("--protect-cache requires --ring-cache and --async-reclaim");
    if (c.pack_reclaim && c.format != Engine::Format::ring)
        throw std::invalid_argument("--pack-reclaim requires --ring");
    if (c.pack_appends && c.format != Engine::Format::ring)
        throw std::invalid_argument("--pack-appends requires --ring");
    if (c.reclaim_headroom && c.format != Engine::Format::ring)
        throw std::invalid_argument("--reclaim-headroom requires --ring");
    if (c.trim_prefix && (c.format != Engine::Format::ring || c.mode != "durable"))
        throw std::invalid_argument("--trim-prefix requires a durable circular log");
    if (c.scale_reclaim && (!c.async_reclaim || (c.group_sets > 1 && !c.pace_groups)))
        throw std::invalid_argument("--scale-reclaim requires --async-reclaim and --pace-groups for grouped SETs");
    if (c.pace_groups && (!c.async_reclaim || c.group_sets < 2))
        throw std::invalid_argument("--pace-groups requires --async-reclaim and --group-sets above 1");
    if (c.yield_reclaim && (!c.async_reclaim || !c.work_budgets || (c.group_sets > 1 && !c.pace_groups)))
        throw std::invalid_argument("--yield-reclaim requires --async-reclaim, --work-budgets and --pace-groups for grouped SETs");
    if (c.wide_reclaim && !c.coalesce_reclaim)
        throw std::invalid_argument("--wide-reclaim requires --coalesce-reclaim");
    if (c.reclaim_by_page && (!c.coalesce_reclaim || c.wide_reclaim))
        throw std::invalid_argument("--reclaim-by-page requires --coalesce-reclaim and excludes --wide-reclaim");
    if (c.pack_reclaim_window && !c.reclaim_by_page)
        throw std::invalid_argument("--pack-reclaim-window requires --reclaim-by-page");
    if (c.coalesce_reclaim && !c.async_reclaim)
        throw std::invalid_argument("--coalesce-reclaim requires --async-reclaim");
    if (c.async_reclaim && (c.format != Engine::Format::ring || !c.async_writes))
        throw std::invalid_argument("--async-reclaim requires --ring and --async-writes");
    if (c.async_ttl_sets && !c.async_probes && !c.async_reclaim)
        throw std::invalid_argument("--async-ttl-sets requires --async-probes or --async-reclaim");
    if (c.ttl_probes && !c.async_probes)
        throw std::invalid_argument("--ttl-probes requires --async-probes");
    if (c.ttl_reclaim && !c.async_reclaim)
        throw std::invalid_argument("--ttl-reclaim requires --async-reclaim");
    if (c.async_ttl_sets) {
        c.ttl_probes = c.async_probes;
        c.ttl_reclaim = c.async_reclaim;
    }
    if (c.sector_gets && (!c.reactor || c.read_depth < 2 || !c.file.empty() || c.cache_mib))
        throw std::invalid_argument("--sector-gets requires SPDK, --reactor, --read-depth at least 2 and no page cache");
    if (c.poll_gets_before_service && (!c.reactor || c.read_depth < 2 || !c.file.empty()))
        throw std::invalid_argument("--poll-gets-before-service requires SPDK, --reactor and --read-depth at least 2");
#ifdef TOWER_IO_URING
    constexpr bool file_async_io = true;
#else
    constexpr bool file_async_io = false;
#endif
    if (c.share_gets && (!c.reactor || c.read_depth < 2 || (!c.file.empty() && !file_async_io)))
        throw std::invalid_argument("--share-gets requires SPDK (or Linux io_uring), --reactor and --read-depth at least 2");
    if (c.async_mget && (!c.yield_reads || !c.overlap || c.read_depth < 2 || (!c.file.empty() && !file_async_io)))
        throw std::invalid_argument("--async-mget requires SPDK (or Linux io_uring), --overlap-reads, --read-depth at least 2 and --yield-reads or --work-budgets");
    if (c.overwrite_cache_mib && (!c.async_probes || c.format != Engine::Format::ring))
        throw std::invalid_argument("--overwrite-cache-mib requires --ring and --async-probes");
    if (c.publish_during_gets && (c.format != Engine::Format::ring || !c.async_probes || !c.work_budgets))
        throw std::invalid_argument("--publish-during-gets requires --ring --async-probes --work-budgets");
    if (c.reclaim_probes && (!c.async_reclaim || !c.async_probes || !c.work_budgets))
        throw std::invalid_argument("--reclaim-probes requires --async-reclaim --async-probes --work-budgets");
    if (c.early_probes && (!c.async_probes || !c.work_budgets))
        throw std::invalid_argument("--early-probes requires --async-probes and --work-budgets");
    if (c.defer_follower_probes && (!c.group_probes || c.format != Engine::Format::ring))
        throw std::invalid_argument("--defer-follower-probes requires --ring and --group-probes");
    if (c.group_probes && (!c.async_probes || c.group_sets < 2 || c.read_depth < 3))
        throw std::invalid_argument("--group-probes requires --async-probes, --group-sets above 1 and --read-depth at least 3");
    if (c.async_probes && !c.async_writes)
        throw std::invalid_argument("--async-probes requires --async-writes");
    if (c.async_appends && !c.async_checkpoint)
        throw std::invalid_argument("--async-appends requires --async-checkpoint");
    if (c.skip_empty && !c.async_checkpoint)
        throw std::invalid_argument("--skip-empty requires --async-checkpoint");
    if (c.defer_mirrors && !c.async_checkpoint)
        throw std::invalid_argument("--defer-mirrors requires --async-checkpoint");
    if (c.async_checkpoint && !c.async_writes)
        throw std::invalid_argument("--async-checkpoint requires --async-writes");
    if (c.coalesce_mset && (!c.async_writes || c.format != Engine::Format::ring))
        throw std::invalid_argument("--coalesce-mset requires --ring and --async-writes");
    if (c.coalesce_sets && c.group_sets < 2)
        throw std::invalid_argument("--coalesce-sets requires --group-sets above 1");
    if (c.group_sets > 1 && !c.async_writes)
        throw std::invalid_argument("--group-sets requires --async-writes");
    if (c.descriptor_fua && (!c.async_writes || !c.reactor || c.mode != "durable" ||
                             c.format != Engine::Format::ring || !c.file.empty()))
        throw std::invalid_argument("descriptor FUA requires --ring and durable SPDK --async-writes");
    if (c.descriptor_fua && !c.tcp.empty())
        throw std::invalid_argument("descriptor FUA requires direct PCIe");
    if (c.async_writes && (!c.overlap || (!c.file.empty() && !file_async_io)))
        throw std::invalid_argument("--async-writes requires SPDK (or Linux io_uring) and --overlap-reads");
    if (c.overlap &&
        (c.mode != "durable" ||
         ((c.file.empty() || (file_async_io && c.reactor)) ? !c.reactor || c.read_depth < 2 : c.reactor)))
        throw std::invalid_argument(
            "--overlap-reads requires durable mode and a file worker or concurrent SPDK/io_uring reactor");
    if (c.yield_reads && (!c.reactor || !c.overlap))
        throw std::invalid_argument("--yield-reads and --work-budgets require --reactor and --overlap-reads");
    if (c.adaptive_wake && (!c.reactor || c.shards < 2))
        throw std::invalid_argument("--adaptive-wake requires multiple reactors");
    if (c.reply_slots && (!c.reactor || c.shards < 2))
        throw std::invalid_argument("--reply-slots requires multiple reactors");
    if (c.trace_pass != ReplyPass::disabled) {
        if (c.early_replies || !c.reactor || c.shards < 2)
            throw std::invalid_argument("--trace-reply-pass requires multiple reactors without --early-replies");
        c.early_replies = c.trace_pass == ReplyPass::send;
    }
    if (c.early_replies && (!c.reactor || c.shards < 2))
        throw std::invalid_argument("--early-replies requires multiple reactors");
    if (c.reuse_replies && (!c.reactor || !c.file.empty() || c.shards < 2))
        throw std::invalid_argument("--reuse-replies requires multiple SPDK reactors");
    if (c.rotate_accept && (!c.reactor || c.shards < 2))
        throw std::invalid_argument("--rotate-accept requires multiple reactors");
    // Capacity sets the larger maintenance and reclamation trace bounds.
    // With --trace-owners, keep the multicore route log and shared lanes.
    if (c.trace_capacity && !c.trace_owners)
        c.trace_requests = true;
    if (c.trace_reclaim_cpu && (!c.async_reclaim || (!c.trace_requests && !c.trace_owners)))
        throw std::invalid_argument("--trace-reclaim-cpu requires --async-reclaim and tracing");
    if (c.trace_work && !c.trace_owners)
        throw std::invalid_argument("--trace-work requires --trace-owners");
    if (c.trace_cpu && !c.trace_owners)
        throw std::invalid_argument("--trace-cpu requires --trace-owners");
    if (c.trace_owners && (!c.reactor || c.shards < 2))
        throw std::invalid_argument("--trace-owners requires multiple reactors");
    if (c.owner_watch_fd && (!c.reactor || c.trace_progress))
        throw std::invalid_argument("--owner-watch-fd requires a native reactor without --trace-progress");
    if (c.request_watch_fd && (!c.trace_owners || c.request_watch_fd == c.owner_watch_fd ||
                               c.trace_work || c.trace_cpu || c.trace_reclaim_cpu || c.trace_capacity))
        throw std::invalid_argument("request recording requires --trace-owners and a separate descriptor");
    if (c.nvme_stats && (!c.reactor || !c.file.empty() || c.mode != "durable" ||
                         c.trace_progress || c.owner_watch_fd))
        throw std::invalid_argument(
            "--nvme-stats requires a durable SPDK reactor without --trace-progress or --owner-watch-fd");
    if (c.trace_progress && (!c.reactor || !c.file.empty()))
        throw std::invalid_argument("--trace-progress requires a reactor on SPDK");
    if (c.join_reclaim_set && (!c.coalesce_reclaim || !c.async_probes || !c.work_budgets ||
                               c.trace_requests || c.trace_owners))
        throw std::invalid_argument("--join-reclaim-set requires --coalesce-reclaim --async-probes --work-budgets without request tracing");
    if (c.trace_requests && !c.reactor)
        throw std::invalid_argument("--trace-requests requires --reactor");
    if (c.reactor && c.shards > 1 && (c.profile_get || c.trace_requests))
        throw std::invalid_argument("request profiling requires one reactor");
    if (c.read_depth > 1 && (!c.reactor || (!c.file.empty() && !file_async_io)))
        throw std::invalid_argument("concurrent reads require --reactor and SPDK (or Linux io_uring)");
    if (c.replay_depth > 1 && (!c.reactor || !c.file.empty()))
        throw std::invalid_argument("--replay-depth above one requires --reactor and SPDK");
#ifdef TOWER_SCRATCH
    if (!c.file.empty() || !c.nvme_set.empty() || c.shards != 4 || !c.reactor ||
        c.mode != "durable" || c.format != Engine::Format::ring)
        throw std::invalid_argument("scratch requires four durable ring reactors on one NVMe controller");
#ifdef TOWER_CLEANER_SLOTS
    if (c.cleaner_group && !c.async_reclaim)
        throw std::invalid_argument("cleaner slots require unpaced async reclamation");
#endif
#endif
#ifdef TOWER_PUBLICATION_CUT
    if (!c.initialize || !c.async_writes || !c.request_watch_fd || c.mtls_bind != "127.0.0.1" ||
        c.tcp != "trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:nqn.2025-01.io.towerdb:stall")
        throw std::invalid_argument("publication interruption requires the local NVMe/TCP test fixture");
    tower::testing::publication_cut.configure();
#endif
#ifdef TOWER_WRITE_CLOCK
    if (c.shards != 4 || c.nvme_set.empty() || !c.initialize || !c.async_writes || !c.nvme_stats ||
        !c.request_watch_fd || c.mtls_bind != "127.0.0.1")
        throw std::invalid_argument("write recording requires the four-owner test fixture");
#endif
    if (c.repl_node_id == 0 && repl_flags_set)
        throw std::invalid_argument("replication options require --repl-node-id");
    if (c.repl_node_id > 0) {
        if (!c.reactor || c.format != Engine::Format::ring)
            throw std::invalid_argument("--repl-node-id requires --reactor and --ring");
        if (c.repl_lease_ms < 50 || c.repl_lease_ms > 30000)
            throw std::invalid_argument("--repl-lease-ms must be between 50 and 30000");
        if (c.repl_isr.empty())
            c.repl_isr.push_back(c.repl_node_id);
        if (!c.repl_listen.empty())
            (void)repl::parse_repl_endpoint(c.repl_listen, false);
        if (!c.repl_peers.empty() && c.repl_listen.empty())
            throw std::invalid_argument("--repl-peers requires --repl-listen");
    }
    if (c.cluster_mode) {
        if (c.repl_node_id <= 0)
            throw std::invalid_argument("--cluster-mode requires --repl-node-id");
        if (c.repl_listen.empty())
            throw std::invalid_argument("--cluster-mode requires --repl-listen");
        if (c.g0_partitions == 0)
            c.g0_partitions = c.shards;
        if (c.g0_partitions > repl::ReplTransport::kMaxPartitions)
            throw std::invalid_argument("--g0-partitions exceeds maximum (4096)");
        if (!repl_lease_set)
            c.repl_lease_ms = c.g0_lease_ms;
        if (!repl_role_set)
            c.repl_role = repl::ReplicaRole::backup;
        if (c.g0_voters.empty() && c.g0_voter_id > 0) {
            c.g0_voters.push_back(
                repl::ReplEndpoint{c.g0_voter_id, c.repl_host, static_cast<int>(c.port)});
        }
        if (c.g0_voters.empty())
            throw std::invalid_argument("--cluster-mode requires --g0-voters or --g0-voter-id");
    }
    if (!c.config_file.empty())
        c.namespaces = NamespaceTable::load_file(c.config_file);
    return c;
}
} // namespace tower
