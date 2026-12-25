// SPDX-License-Identifier: BUSL-1.1
#include "overlap.hpp"
#ifdef TOWER_SERVER_TLS
#include "native_tls.hpp"
#ifdef __linux__
#include "handshake_worker.hpp"
#endif
#endif
#include "set_device.hpp"
#ifdef TOWER_SPDK
#include "nvme_layout.hpp"
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK) || defined(TOWER_GAP_CLOCK)
#include "socket_trace.hpp"
#endif
#ifdef TOWER_GAP_CLOCK
#include "gap_cpu.hpp"
#endif
#endif
#include "reactor.hpp"
#include "reactor_group.hpp"
#include "request_watch.hpp"
#include "crc32c.hpp"
#ifdef TOWER_ALLOC_METER
#include "../tools/alloc_meter.hpp"
#endif
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <unistd.h>
#include <time.h>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <future>
#include <iostream>
#include <thread>
#include <stop_token>
#include <system_error>
#include <map>
#include <list>
#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <random>

using namespace tower;
using namespace std::chrono;
namespace {
std::atomic<bool> stopping = false;
#ifndef TOWER_SEASTAR
// Block before creating any workers. Even a lock-free atomic store inside
// an asynchronous handler can re-enter a sanitizer runtime lock.
std::jthread wait_for_shutdown() {
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    if (int rc = pthread_sigmask(SIG_BLOCK, &signals, nullptr))
        throw std::system_error(rc, std::generic_category(), "block termination signals");
    // A parent shell may have launched the server with SIGINT ignored.
    signal(SIGINT, SIG_DFL);
    signal(SIGTERM, SIG_DFL);
    return std::jthread([signals](std::stop_token token) {
        // Startup errors must also release this thread. Keep the wakeup
        // directed at this waiter, including when stop precedes sigwait.
        std::stop_callback wake(token, [self = pthread_self()] { pthread_kill(self, SIGTERM); });
        int received;
        int rc;
        do {
            rc = sigwait(&signals, &received);
        } while (rc == EINTR);
        if (rc) {
            std::cerr << "sigwait failed: " << rc << std::endl;
            std::_Exit(2);
        }
        stopping = true;
    });
}
#endif
uint64_t now_ms() {
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
size_t number(View v, size_t maximum) {
    size_t i;
    auto r = std::from_chars(v.data(), v.data() + v.size(), i);
    if (r.ec != std::errc{} || r.ptr != v.data() + v.size() || !i || i > maximum)
        throw std::invalid_argument("invalid numeric option");
    return i;
}
struct Config {
#ifdef TOWER_CLEANER_SLOTS
    std::shared_ptr<testing::CleanerGroup> cleaner_group;
#endif
    std::string file, mode = "durable", tcp, pci, nvme_set, mtls_bind;
    int owner_watch_fd = 0, request_watch_fd = 0;
    std::optional<size_t> request_first_round;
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
    size_t reclaim_idle_ms = 0, reclaim_read_duty_pct = 0;
    size_t ring_start_pct = 0, expiry_budget = 0, reclaim_pause_us = 0, reclaim_duty_pct = 0;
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
    bool coalesce_reclaim_reads = false, pace_reclaim = false, wide_reclaim = false;
    bool reclaim_by_page = false;
    bool reclaim_feedback = false, reclaim_headroom = false, trim_prefix = false;
    bool yield_reclaim = false, reuse_reclaim_reads = false;
    bool allow_shard_checkpoints = false;
    bool coalesce_reclaim = false, pace_groups = false, scale_reclaim = false;
    bool coalesce_sets = false, coalesce_mset = false;
    ResumeGets resume_gets = ResumeGets::off;
    bool direct = false, initialize = false, overlap = false, prefill = false;
    std::string recovery_id;
    bool read_only() const { return !recovery_id.empty(); }
};
Config options(int argc, char** argv) {
    Config c;
    for (int i = 1; i < argc; ++i) {
        View k = argv[i];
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
        if (k == "--reclaim-feedback") {
            c.reclaim_feedback = true;
            continue;
        }
        if (k == "--pace-reclaim") {
            c.pace_reclaim = true;
            continue;
        }
        if (k == "--pace-groups") {
            c.pace_groups = true;
            continue;
        }
        if (k == "--reuse-reclaim-reads") {
            c.reuse_reclaim_reads = true;
            continue;
        }
        if (k == "--coalesce-reclaim-reads") {
            c.coalesce_reclaim_reads = true;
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
#ifdef TOWER_FUA_LOOPBACK
        if (k == "--test-descriptor-fua") {
#else
        if (k == "--descriptor-fua") {
#endif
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
        else if (k == "--request-watch-first-round") {
            if (c.request_first_round)
                throw std::invalid_argument("duplicate request window");
            c.request_first_round = v == "0" ? 0 : number(v, 604800ULL * 10000000 / 20);
        }
#endif
        else if (k == "--port")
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
        else if (k == "--reclaim-idle-ms")
            c.reclaim_idle_ms = number(v, 1000);
        else if (k == "--reclaim-read-duty-pct")
            c.reclaim_read_duty_pct = number(v, 99);
        else if (k == "--reclaim-duty-pct")
            c.reclaim_duty_pct = number(v, 99);
#ifdef TOWER_CLEANER_SLOTS
        else if (k == "--scratch-cleaner-delay-us")
            c.cleaner_group = std::make_shared<testing::CleanerGroup>(microseconds(number(v, 10000)));
#endif
        else if (k == "--reclaim-pause-us")
            c.reclaim_pause_us = number(v, 10000);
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
        else if (k == "--durability")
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
    if (c.reclaim_duty_pct && (!c.async_reclaim || c.pace_reclaim || c.reclaim_pause_us))
        throw std::invalid_argument("--reclaim-duty-pct requires --async-reclaim without --pace-reclaim or --reclaim-pause-us");
    if (c.reclaim_read_duty_pct && !c.reclaim_idle_ms)
        throw std::invalid_argument("--reclaim-read-duty-pct requires --reclaim-idle-ms");
    if (c.reclaim_feedback && !c.pace_reclaim)
        throw std::invalid_argument("--reclaim-feedback requires --pace-reclaim");
    if (c.reclaim_idle_ms && !c.pace_reclaim)
        throw std::invalid_argument("--reclaim-idle-ms requires --pace-reclaim");
    if (c.pace_reclaim && (!c.async_reclaim || c.reclaim_pause_us))
        throw std::invalid_argument("--pace-reclaim requires --async-reclaim without --reclaim-pause-us");
    if (c.reclaim_pause_us && !c.async_reclaim)
        throw std::invalid_argument("--reclaim-pause-us requires --async-reclaim");
    if (c.scale_reclaim && (!c.async_reclaim || (c.group_sets > 1 && !c.pace_groups)))
        throw std::invalid_argument("--scale-reclaim requires --async-reclaim and --pace-groups for grouped SETs");
    if (c.pace_groups && (!c.async_reclaim || c.group_sets < 2))
        throw std::invalid_argument("--pace-groups requires --async-reclaim and --group-sets above 1");
    if (c.reuse_reclaim_reads && !c.async_reclaim)
        throw std::invalid_argument("--reuse-reclaim-reads requires --async-reclaim");
    if (c.coalesce_reclaim_reads && !c.async_reclaim)
        throw std::invalid_argument("--coalesce-reclaim-reads requires --async-reclaim");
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
    if (c.share_gets && (!c.reactor || c.read_depth < 2 || !c.file.empty()))
        throw std::invalid_argument("--share-gets requires SPDK, --reactor and --read-depth at least 2");
    if (c.async_mget && (!c.yield_reads || !c.overlap || c.read_depth < 2 || !c.file.empty()))
        throw std::invalid_argument("--async-mget requires SPDK, --overlap-reads, --read-depth at least 2 and --yield-reads or --work-budgets");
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
#ifndef TOWER_FUA_LOOPBACK
    if (c.descriptor_fua && !c.tcp.empty())
        throw std::invalid_argument("descriptor FUA requires direct PCIe");
#endif
    if (c.async_writes && (!c.overlap || !c.file.empty()))
        throw std::invalid_argument("--async-writes requires SPDK and --overlap-reads");
    if (c.overlap &&
        (c.mode != "durable" || (c.file.empty() ? !c.reactor || c.read_depth < 2 : c.reactor)))
        throw std::invalid_argument(
            "--overlap-reads requires durable mode and a file worker or concurrent SPDK reactor");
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
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK) || defined(TOWER_PUBLICATION_CUT)
    if (c.request_first_round)
        throw std::invalid_argument("this test server requires a complete request recording");
#endif
    if (c.request_first_round && !c.request_watch_fd)
        throw std::invalid_argument("request window requires --request-watch-fd");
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
    if (c.read_depth > 1 && (!c.reactor || !c.file.empty()))
        throw std::invalid_argument("concurrent reads require --reactor and SPDK");
    if (c.replay_depth > 1 && (!c.reactor || !c.file.empty()))
        throw std::invalid_argument("--replay-depth above one requires --reactor and SPDK");
#ifdef TOWER_SCRATCH
    if (!c.file.empty() || !c.nvme_set.empty() || c.shards != 4 || !c.reactor ||
        c.mode != "durable" || c.format != Engine::Format::ring)
        throw std::invalid_argument("scratch requires four durable ring reactors on one NVMe controller");
#ifdef TOWER_CLEANER_SLOTS
    if (c.cleaner_group && (!c.async_reclaim || c.pace_reclaim || c.reclaim_duty_pct || c.reclaim_pause_us))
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
        !c.request_watch_fd || c.request_first_round || c.mtls_bind != "127.0.0.1")
        throw std::invalid_argument("write recording requires the four-owner test fixture");
#endif
    return c;
}
void pin(size_t id) {
#ifdef __linux__
    cpu_set_t allowed;
    if (sched_getaffinity(0, sizeof(allowed), &allowed))
        throw std::runtime_error("get affinity");
    auto nth = id % CPU_COUNT(&allowed);
    for (int i = 0; i < CPU_SETSIZE; ++i)
        if (CPU_ISSET(i, &allowed) && nth-- == 0) {
            cpu_set_t cpu;
            CPU_ZERO(&cpu);
            CPU_SET(i, &cpu);
            if (sched_setaffinity(0, sizeof(cpu), &cpu))
                throw std::runtime_error("pin worker");
            break;
        }
#else
    (void)id;
#endif
}
std::unique_ptr<Device> open_shard(const Config& cfg, size_t id) {
    if (!cfg.file.empty()) {
        auto path = cfg.file + "." + std::to_string(cfg.shards) + "." + std::to_string(id);
        return open_file(path, cfg.pages, cfg.direct,
                         cfg.read_only() ? OpenMode::existing : OpenMode::regular, cfg.prefill);
    }
#ifdef TOWER_SPDK
    return open_nvme(cfg.tcp.empty() ? cfg.pci : cfg.tcp, 1, !cfg.tcp.empty());
#else
    throw std::invalid_argument("SPDK unavailable");
#endif
}
struct Worker : JobQueue {
    std::promise<void> ready;
    std::atomic<size_t> count = 0, reads = 0, writes = 0, commits = 0, gc = 0, logical = 0;
    std::atomic<size_t> hits = 0, misses = 0, storage_refusals = 0, key_limit_refusals = 0;
    std::jthread thread;
    Worker(const Config& cfg, size_t id, int wake) {
        thread = std::jthread([&, id, wake](std::stop_token token) {
            try {
                pin(id);
                auto io = open_shard(cfg, id);
                if (cfg.read_only())
                    io->prohibit_writes();
                Engine db(*io, cfg.keys, io->created || (cfg.file.empty() && cfg.initialize));
                db.checkpoint_step(cfg.checkpoint_step_pct);
                if (cfg.reserve_checkpoint)
                    db.reserve_checkpoint();
                io->profile_reads = cfg.profile_get;
                io->configure_cache(cfg.cache_mib * (1048576 / page));
                std::unique_ptr<OverlapPublisher> helper;
                if (cfg.overlap && !cfg.read_only())
                    helper = std::make_unique<OverlapPublisher>(db, *this, *io, wake);
                count = db.size();
                reads = io->reads;
                writes = io->writes;
                ready.set_value();
                auto tick = steady_clock::now() + milliseconds(10);
                auto next_flush = cfg.mode == "periodic"
                                      ? steady_clock::now() + milliseconds(cfg.flush_ms)
                                      : steady_clock::time_point::max();
                for (;;) {
                    std::deque<Job> batch;
                    {
                        std::unique_lock lock(mutex);
                        if (!db.copying())
                            cv.wait_until(lock, std::min(tick, next_flush),
                                          [&] { return token.stop_requested() || !jobs.empty(); });
                        if (token.stop_requested() && jobs.empty())
                            break;
                        while (!jobs.empty() && batch.size() < 64) {
                            batch.push_back(std::move(jobs.front()));
                            jobs.pop_front();
                        }
                        waiting.store(!jobs.empty(), std::memory_order_relaxed);
                    }
                    std::vector<std::string> replies;
                    for (auto& job : batch) {
                        try {
                            replies.push_back(job.run(db, now_ms()));
                        } catch (const Full& failure) {
                            ++storage_refusals;
                            if (failure.limit == Full::Limit::keys)
                                ++key_limit_refusals;
                            replies.push_back("-OOM storage capacity reached\r\n");
                        }
                    }
                    bool due = steady_clock::now() >= tick;
                    if (cfg.mode == "durable")
                        db.commit(helper.get());
                    else if (steady_clock::now() >= next_flush) {
                        db.periodic();
                        next_flush = steady_clock::now() + milliseconds(cfg.flush_ms);
                    }
                    count = db.size();
                    reads = io->reads;
                    writes = io->writes;
                    commits = db.epoch();
                    gc = db.cleaned;
                    logical = db.logical_bytes;
                    hits = io->cache_hits;
                    misses = io->cache_misses;
                    for (size_t j = 0; j < batch.size(); ++j)
                        batch[j].complete(std::move(replies[j]));
                    if (!batch.empty()) {
                        char c = 0;
                        (void)!write(wake, &c, 1);
                    }
                    if (due || db.copying() || db.needs_cleaning()) {
                        if (due)
                            tick = steady_clock::now() + milliseconds(10);
                        db.maintain(now_ms(), db.copying() ? 128 : 32, &waiting);
                    }
                    // Spin only after useful work, outside the queue lock.
                    // Deadline checks keep periodic publication and TTL work live.
                    if (cfg.poll_us && !batch.empty() && !db.copying()) {
                        const auto until = std::min(
                            {steady_clock::now() + microseconds(cfg.poll_us), tick, next_flush});
                        while (!waiting.load(std::memory_order_relaxed) &&
                               !token.stop_requested() && steady_clock::now() < until) {
#if defined(__x86_64__)
                            __builtin_ia32_pause();
#elif defined(__aarch64__)
                            asm volatile("yield");
#endif
                        }
                    }
                }
                db.commit();
            } catch (const std::exception& e) {
                std::cerr << "storage worker fenced: " << e.what() << std::endl;
                std::_Exit(2);
            }
        });
        ready.get_future().get();
    }
};
#ifdef TOWER_SCRATCH
// Sample only the measured socket. The next positive TLS read bounds the
// previous response, including retransmissions after SSL_write returned.
uint32_t sample_replies(int fd, uint64_t& start, uint64_t& end) {
    tcp_info info{};
    socklen_t size = sizeof(info);
    start = scratch::stamp();
    if (getsockopt(fd, IPPROTO_TCP, TCP_INFO, &info, &size) ||
        size < offsetof(tcp_info, tcpi_total_retrans) + sizeof(info.tcpi_total_retrans))
        throw std::runtime_error("missing server TCP_INFO retransmission counter");
    end = scratch::stamp();
    return info.tcpi_total_retrans;
}
#endif
struct Client : ReplyTarget {
#ifdef TOWER_SCRATCH
    scratch::ReplyTcp tcp;
#endif
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
    scratch::ServerSocket timing;
#endif
    size_t lane = 0, sequence = 0;
    bool early_candidate = false;
    SharedReplySlot slot;
    bool remote_pending() const { return slot ? slot->busy() : pending.valid(); }
    bool busy() const { return awaiting_reply || remote_pending(); }
    std::string input;
    bool resp3 = false, auth = false, quit = false, eof = false, needs_parse = false;
    std::future<std::string> pending;
    std::shared_ptr<ReadTrace> trace;
#ifdef TOWER_SERVER_TLS
    std::unique_ptr<NativeTls> tls;
#endif
    bool parse_ready() const {
        // Never append to or move a buffer retained by SSL_write. As with
        // traced lanes, finish this reply before admitting the next command.
#ifdef TOWER_SERVER_TLS
        if (tls && !output.empty())
            return false;
#endif
        return !busy() && !quit && needs_parse && output.size() < 65536 && (!lane || output.empty());
    }
};
void nonblocking(int fd) {
    if (fd < 0 || fcntl(fd, F_SETFL, O_NONBLOCK) < 0)
        throw std::runtime_error("nonblocking socket");
}
struct Server {
    const Config& cfg;
    ReactorGroup* group = nullptr;
    size_t owner = 0;
    Inbox* inbox = nullptr;
    std::vector<std::unique_ptr<Worker>> workers;
#ifdef TOWER_SERVER_TLS
    NativeTls::Context tls_context;
    // Declared before clients so all pending reservations are released first.
    std::shared_ptr<TlsAdmission> admission;
#ifdef __linux__
    std::shared_ptr<HandshakeWorker> handshakes;
#endif
#endif
    std::map<int, Client> clients;
    size_t negotiating = 0;
    std::string password;
    std::unique_ptr<ReadProfile> profile;
    std::shared_ptr<RequestLog> requests;
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
    std::span<scratch::ServerSocket> sockets;
    uint64_t poll_start = 0, poll_end = 0;
#endif
#ifdef TOWER_ADMISSION_CLOCK
    uint64_t previous_start = 0, previous_end = 0, wait_ms = 0;
#endif
#ifdef TOWER_SCRATCH
    std::span<scratch::ReplyTcp> reply_tcp;
    std::span<OwnerWatch::PublicationLog> publications;
#endif
    std::unique_ptr<Device> device;
    std::unique_ptr<Engine> engine;
    std::unique_ptr<Reactor> reactor;
    // Stable across asynchronous reads, publication and origin disconnects.
    struct Delivery {
        size_t origin;
        ReplyPromise reply;
        ReplyTarget target;
    };
    std::list<Delivery> deliveries;
    // Only owning pointers move on compaction. The reactor holds stable
    // target addresses through DMA, deferred work and durable publication.
    std::vector<SharedReplySlot> slot_deliveries;
    size_t commands = 0, rejected = 0;
    size_t shard(View key) const { return owner_for(key, cfg.shards); }
    void snapshot() {
        auto [keys, logical] = reactor->visible_counts();
        if (inbox->keys.load(std::memory_order_relaxed) != keys)
            inbox->keys = keys;
        if (inbox->logical.load(std::memory_order_relaxed) != logical)
            inbox->logical = logical;
        if (cfg.expiry_budget && inbox->expiry_interleaves.load(std::memory_order_relaxed) !=
                                     reactor->expiry_interleaves)
            inbox->expiry_interleaves = reactor->expiry_interleaves;
        if (cfg.async_expiry) {
            inbox->expiry_reads = reactor->expiry_reads;
            inbox->expiry_commits = reactor->expiry_commits;
            inbox->gets_during_expiry_reads = reactor->gets_during_expiry_reads;
            inbox->gets_during_expiry_commit = reactor->gets_during_expiry_commit;
        }
        inbox->publishing = reactor->publishing();
        if (inbox->storage_refusals.load(std::memory_order_relaxed) != reactor->storage_refusals) {
            inbox->storage_refusals = reactor->storage_refusals;
            inbox->key_limit_refusals = reactor->key_limit_refusals;
        }
        inbox->submitted = reactor->submitted;
        if (cfg.sector_gets) {
            inbox->get_sector_bytes = reactor->get_sector_bytes();
            inbox->trimmed_gets = reactor->trimmed_gets;
            inbox->get_bytes_saved = reactor->get_bytes_saved;
        }
        if (cfg.poll_gets_before_service) {
            inbox->extra_get_polls = reactor->extra_get_polls;
            inbox->useful_get_polls = reactor->useful_get_polls;
            inbox->extra_get_completions = reactor->extra_get_completions;
        }
        if (cfg.share_gets) {
            inbox->shared_gets = reactor->shared_gets;
            inbox->shared_get_pages = reactor->shared_get_pages;
        }
        if (cfg.cache_mib) {
            inbox->cached_gets = reactor->cached_gets;
            inbox->unplanned_gets = reactor->unplanned_gets;
            inbox->cached_expiry_sources = reactor->cached_expiry_sources;
        }
        if (inbox->mset_commits.load(std::memory_order_relaxed) != reactor->mset_commits) {
            inbox->mset_extents = reactor->mset_extents;
            inbox->mset_pages = reactor->mset_pages;
            inbox->mset_commands = reactor->mset_commands;
            inbox->mset_commits = reactor->mset_commits;
        }
        if (inbox->joined_sets.load(std::memory_order_relaxed) != reactor->joined_sets) {
            inbox->group_extents = reactor->group_extents;
            inbox->group_commands = reactor->group_commands;
            inbox->joined_sets = reactor->joined_sets;
        }
        if (cfg.async_appends) {
            inbox->append_extents = reactor->append_extents;
            inbox->gets_during_append = reactor->gets_during_append;
        }
        if (cfg.pack_reclaim)
            inbox->packed_pages_saved.store(engine->ring_stats.packed_pages_saved,
                                            std::memory_order_relaxed);
        if (cfg.pack_reclaim_records) {
            inbox->repack_splits.store(engine->ring_stats.repack_splits, std::memory_order_relaxed);
            inbox->repack_shrunk_pages.store(engine->ring_stats.repack_shrunk_pages, std::memory_order_relaxed);
        }
        if (cfg.pack_reclaim_set)
            inbox->packed_sets.store(engine->ring_stats.packed_sets, std::memory_order_relaxed);
        if (cfg.pack_reclaim_window) {
            inbox->repacked_windows = engine->ring_stats.repacked_windows;
            inbox->window_pages_saved = engine->ring_stats.window_pages_saved;
        }
        if (cfg.async_reclaim || cfg.allow_shard_checkpoints || cfg.reclaim_headroom || cfg.trim_prefix) {
            // Sample ring occupancy only between publications. While a
            // descriptor is staged its new head cannot be used for sizing.
            const bool busy = reactor->publishing();
            if (!busy) {
                inbox->ring_data_pages.store(engine->pages() - engine->gap_pages(), std::memory_order_relaxed);
                if (cfg.trim_prefix) {
                    inbox->trim_commits.store(engine->ring_stats.trim_commits, std::memory_order_relaxed);
                    inbox->trim_extents.store(engine->ring_stats.trim_extents, std::memory_order_relaxed);
                    inbox->trim_pages.store(engine->ring_stats.trim_pages, std::memory_order_relaxed);
                }
                if (cfg.reclaim_headroom) {
                    inbox->ring_trigger_pages.store(engine->cleaning_trigger(), std::memory_order_relaxed);
                    inbox->ring_indexed_pages.store(engine->indexed_pages(), std::memory_order_relaxed);
                }
                inbox->ring_wraps.store(engine->ring_stats.wraps, std::memory_order_relaxed);
                inbox->retired_pages.store(engine->checkpoints.retired_pages, std::memory_order_relaxed);
                inbox->min_free_pages.store(engine->checkpoints.min_free_pages, std::memory_order_relaxed);
                inbox->relocated_pages.store(engine->ring_stats.relocated, std::memory_order_relaxed);
            }
            inbox->ring_cleanup_pending.store(busy || engine->copying() || engine->needs_cleaning(),
                                              std::memory_order_release);
        }
        if (cfg.async_reclaim) {
            inbox->extra_slices.store(reactor->reclaim_extra_slices, std::memory_order_relaxed);
            inbox->early_slices.store(reactor->reclaim_early_slices, std::memory_order_relaxed);
            inbox->scaled_slices.store(reactor->reclaim_scaled_slices, std::memory_order_relaxed);
            inbox->limit_hits.store(reactor->reclaim_limit_hits, std::memory_order_relaxed);
            if (inbox->extra_runs.load(std::memory_order_relaxed) != reactor->extra_runs) {
                inbox->extra_ns.store(reactor->extra_ns, std::memory_order_relaxed);
                inbox->extra_max_ns.store(reactor->extra_max_ns, std::memory_order_relaxed);
                inbox->extra_ge_250us.store(reactor->extra_ge_250us, std::memory_order_relaxed);
                inbox->extra_runs.store(reactor->extra_runs, std::memory_order_release);
            }
            inbox->reclaim_commits = reactor->reclaim_commits;
            if (cfg.join_reclaim_set) {
                inbox->reclaim_sets = reactor->reclaim_sets;
                inbox->reclaim_set_probes = reactor->reclaim_set_probes;
            }
            inbox->reclaim_extents = reactor->reclaim_extents;
            if (cfg.yield_reclaim)
                inbox->reclaim_yields = reactor->reclaim_yields;
            if (cfg.wide_reclaim)
                inbox->wide_commits = reactor->wide_commits;
            if (cfg.reclaim_by_page) {
                inbox->page_extended_commits = reactor->page_extended_commits;
                inbox->page_extra_extents = reactor->page_extra_extents;
            }
            inbox->reclaim_reads = reactor->copy_reads;
            inbox->reclaim_read_pages = reactor->reclaim_read_pages;
            inbox->reclaim_reused_pages = reactor->reclaim_reused_pages;
            inbox->reclaim_reads_saved = reactor->reclaim_reads_saved;
#ifdef TOWER_CLEANER_SLOTS
            if (cfg.cleaner_group) {
                inbox->cleaner_deferred = reactor->cleaner_slot.deferred;
                inbox->cleaner_elapsed = reactor->cleaner_slot.elapsed;
                inbox->cleaner_urgent = reactor->cleaner_slot.urgent;
            }
#endif
            if (cfg.pace_reclaim || cfg.reclaim_duty_pct) {
                inbox->reclaim_growth = reactor->reclaim_growth_slices;
                inbox->reclaim_timer = reactor->reclaim_timer_slices;
                inbox->reclaim_pressure = reactor->reclaim_pressure_slices;
            }
            if (cfg.reclaim_feedback) {
                inbox->reclaim_extended = reactor->feedback->extended;
                inbox->reclaim_shortened = reactor->feedback->shortened;
            }
            if (cfg.reclaim_read_duty_pct) {
                inbox->reclaim_read_pauses = reactor->reclaim_read_pauses;
                inbox->reclaim_read_pause_ns = reactor->reclaim_read_pause_ns;
            }
            inbox->reclaim_writes = reactor->reclaim_writes;
            inbox->completed_during_reclaim = reactor->completed_during_reclaim;
            inbox->inline_gets = reactor->reclaim_inline_gets;
            if (resume_during_probe(cfg.resume_gets)) {
                inbox->queued_probe_gets = reactor->queued_probe_gets;
                inbox->queued_probe_reads = reactor->queued_probe_reads;
            }
            if (cfg.resume_gets == ResumeGets::probe_scan) {
                inbox->probe_scan_gets = reactor->probe_scan_gets;
                inbox->probe_scan_checks = reactor->probe_scan_checks;
            }
            if (cfg.resume_gets == ResumeGets::maintenance) {
                inbox->maintenance_gets = reactor->maintenance_gets;
                inbox->maintenance_checks = reactor->maintenance_checks;
            }
            if (cfg.resume_gets >= ResumeGets::independent) {
                inbox->independent_gets = reactor->independent_gets;
                inbox->independent_checks = reactor->independent_checks;
            }
            if (cfg.resume_gets >= ResumeGets::queued)
                inbox->queued_commit_gets = reactor->queued_commit_gets;
            if (cfg.resume_gets >= ResumeGets::commit)
                inbox->before_clean_gets = reactor->before_clean_gets;
            if (cfg.resume_gets != ResumeGets::off)
                inbox->resumed_gets = reactor->resumed_gets;
            if (cfg.pace_groups)
                inbox->paced_groups = reactor->paced_groups;
        }
        if (cfg.async_mget) {
            inbox->mgets = reactor->multi.commands;
            inbox->mget_paired = reactor->multi.paired;
            inbox->mget_reads = reactor->multi.reads;
            inbox->mget_read_bytes = reactor->multi.read_bytes;
            inbox->mget_trimmed_reads = reactor->multi.trimmed;
            inbox->mget_bytes_saved = reactor->multi.bytes_saved;
            inbox->mget_shared = reactor->multi.shared;
            inbox->mget_collisions = reactor->multi.collisions;
            inbox->mget_gets = reactor->multi.gets;
        }
        if (cfg.overwrite_cache_mib)
            inbox->overwrite_hits = engine->overwrite_hits;
        if (cfg.publish_during_gets) {
            inbox->overlap_publications = reactor->overlap_publications;
            inbox->overlap_readers = reactor->overlap_readers;
            inbox->overlap_unchecked = reactor->overlap_unchecked;
            inbox->overlap_checked_prefix = reactor->overlap_checked_prefix;
            inbox->overlap_conflicts = reactor->overlap_conflicts;
        }
        if (cfg.reclaim_probes) {
            inbox->reclaim_probe_reads = reactor->reclaim_probe_reads;
            inbox->reclaim_probe_ready = reactor->reclaim_probe_ready;
        }
        if (cfg.early_probes) {
            inbox->early_probe_reads = reactor->early_probe_reads;
            inbox->early_probe_cached = reactor->early_probe_cached;
        }
        if (cfg.group_probes) {
            inbox->group_probe_reads = reactor->group_probe_reads;
            inbox->group_probe_cached = reactor->group_probe_cached;
            inbox->group_probe_joins = reactor->group_probe_joins;
            if (cfg.defer_follower_probes)
                inbox->deferred_follower_probes = reactor->deferred_follower_probes;
        }
        if (cfg.async_probes) {
            inbox->probes = reactor->probe_reads;
            inbox->ttl_probes = reactor->ttl_probe_reads;
            inbox->concurrent_gets = reactor->gets_during_probe;
        }
        inbox->commits = reactor->commits;
        inbox->reads = device->reads;
        inbox->writes = device->writes;
        inbox->epoch = engine->epoch();
        inbox->cleaned = engine->cleaned;
        inbox->hits = device->cache_hits;
        inbox->misses = device->cache_misses;
    }
    void deliver() {
        if (cfg.reply_slots) {
            std::erase_if(slot_deliveries, [&](const auto& slot) {
                if (slot->target.awaiting_reply)
                    return false;
                --inbox->inflight;
                if (slot->target.request)
                    slot->target.request->released = steady_clock::now();
                auto& origin = group->inboxes[slot->origin];
                slot->publish();
                origin.wake();
                return true;
            });
            return;
        }
        for (auto it = deliveries.begin(); it != deliveries.end();) {
            if (it->target.awaiting_reply) {
                ++it;
                continue;
            }
            --inbox->inflight;
            if (it->target.request)
                it->target.request->released = steady_clock::now();
            it->reply.set_value(std::move(it->target.output));
            group->inboxes[it->origin].wake();
            it = deliveries.erase(it);
        }
    }
    void receive(size_t budget) {
        while (budget--) {
            auto job = inbox->pop();
            if (!job)
                break;
            auto& target = cfg.reply_slots
                ? slot_deliveries.emplace_back(std::get<SharedReplySlot>(std::move(job->reply)))->target
                : deliveries.emplace_back(job->origin, std::get<ReplyPromise>(std::move(job->reply)), ReplyTarget{}).target;
            if (cfg.reuse_replies)
                target.output.swap(job->spare);
            target.request = job->request;
            bool publishing = reactor->publishing();
            if (!reactor->dispatch(target, job->args, job->resp3, job->get)) {
                inbox->rejected = ++rejected;
                target.append("-BUSY shard queue full\r\n");
            }
            // Dispatch can poll a different writer to completion while
            // reserving a GET slot. Publish its counts before waking anyone.
            if (!target.awaiting_reply || (publishing && !reactor->publishing()))
                snapshot();
        }
        deliver();
    }
    std::string info(bool size_only) {
        size_t keys = 0, r = 0, w = 0, c = 0, g = 0, l = 0;
        size_t hits = 0, misses = 0, overlapped = 0, deferred = 0;
        size_t storage_refusals = 0, key_limit_refusals = 0;
        std::vector<size_t> worker_keys;
        if (!size_only && workers.size() > 1)
            worker_keys.reserve(workers.size());
        for (auto& worker : workers) {
            const size_t count = worker->count;
            keys += count;
            if (!size_only && workers.size() > 1)
                worker_keys.push_back(count);
            r += worker->reads;
            w += worker->writes;
            c += worker->commits;
            g += worker->gc;
            l += worker->logical;
            storage_refusals += worker->storage_refusals;
            key_limit_refusals += worker->key_limit_refusals;
            hits += worker->hits;
            misses += worker->misses;
            overlapped += worker->overlapped;
            deferred += worker->deferred;
        }
        size_t total = commands, errors = rejected, routed = 0, depth = 0;
        // Read shared counters once for both the totals and the detail.
        // Do no extra publication work on the normal command path.
        struct Sample {
            size_t keys, logical, epoch, cleaned, commits, joined_sets, expiry_commits,
                reclaim_commits, storage_refusals, key_limit_refusals, forwarded, writes,
                relocated_pages;
        };
        std::vector<Sample> samples;
        if (group) {
            // A queued query can run inside advance() before the next
            // socket pass refreshes this owner's counters.
            snapshot();
            total = errors = 0;
            if (!size_only)
                samples.reserve(cfg.shards);
            for (auto& peer : group->inboxes) {
                if (size_only) {
                    keys += peer.keys;
                    continue;
                }
                auto& sample = samples.emplace_back();
                // Each owner advances independently. Retry a publication
                // crossing the sample, but never wait on a paused reactor.
                for (int attempt = 0; attempt < 3; ++attempt) {
                    const size_t epoch = peer.epoch;
                    sample = {peer.keys, peer.logical, peer.epoch, peer.cleaned, peer.commits,
                              peer.joined_sets, peer.expiry_commits, peer.reclaim_commits,
                              peer.storage_refusals, peer.key_limit_refusals, peer.forwarded,
                              peer.writes, peer.relocated_pages};
                    if (epoch == sample.epoch && epoch == peer.epoch &&
                        (!cfg.async_reclaim || sample.cleaned == sample.reclaim_commits))
                        break;
                }
                keys += sample.keys;
                r += peer.reads;
                w += sample.writes;
                c += sample.epoch;
                g += sample.cleaned;
                l += sample.logical;
                storage_refusals += sample.storage_refusals;
                key_limit_refusals += sample.key_limit_refusals;
                hits += peer.hits;
                misses += peer.misses;
                total += peer.commands;
                errors += peer.rejected;
                routed += sample.forwarded;
                depth += peer.depth;
            }
        } else if (reactor) {
            storage_refusals = reactor->storage_refusals;
            key_limit_refusals = reactor->key_limit_refusals;
            overlapped = reactor->overlapped;
            deferred = reactor->deferred;
            keys = engine->size();
            r = device->reads;
            w = device->writes;
            c = engine->epoch();
            g = engine->cleaned;
            l = engine->logical_bytes;
            hits = device->cache_hits;
            misses = device->cache_misses;
        }
        if (size_only)
            return integer(keys);
        std::string s = "# Server\r\ntowerdb_version:0.1\r\ndurability:" + cfg.mode + "\r\n";
        auto field = [&](View name, size_t value) {
            s += std::string(name) + ":" + std::to_string(value) + "\r\n";
        };
#ifdef TOWER_ALLOC_METER
        const auto m = meter::sample();
        field("meter_mimalloc", meter::mimalloc());
        field("meter_calls", m.calls);
        field("meter_bytes", m.bytes);
        field("meter_frees", m.frees);
        field("meter_cross", m.cross);
        field("meter_cross_bytes", m.cross_bytes);
        field("meter_wide", m.wide);
        field("meter_wide_cross", m.wide_cross);
#endif
        if (cfg.read_only()) {
            field("read_only", 1);
            s += "recovery_id:" + cfg.recovery_id + "\r\n";
        }
        field("connected_clients", group ? group->connected.load() : clients.size() + negotiating);
        field("total_commands_processed", total);
        field("rejected_commands", errors);
        field("storage_refusals", storage_refusals);
        field("key_limit_refusals", key_limit_refusals);
        if (group) {
            field("adaptive_wake", cfg.adaptive_wake);
            field("rotate_accept", cfg.rotate_accept);
            field("reuse_replies", cfg.reuse_replies);
            field("early_replies", cfg.early_replies);
            if (cfg.trace_pass != ReplyPass::disabled)
                field("trace_reply_pass", static_cast<size_t>(cfg.trace_pass));
            field("reply_slots", cfg.reply_slots);
            field("reactor_owner", owner);
            field("reactor_forwarded", routed);
            field("reactor_inbox_depth", depth);
            for (size_t n = 0; n < cfg.shards; ++n) {
                auto& peer = group->inboxes[n];
                const auto& sample = samples[n];
                std::string prefix = "reactor_" + std::to_string(n) + "_";
                if (cfg.file.empty()) {
                    field(prefix + "replay_ns", peer.replay_stats.ns);
                    field(prefix + "replay_pages", peer.replay_stats.pages);
                    field(prefix + "replay_windows", peer.replay_stats.windows);
                    field(prefix + "replay_peak", peer.replay_stats.peak);
                }
                if (cfg.nvme_stats)
                    peer.nvme_stats->report(prefix, ProgressTrace::now(), field);
                if (peer.cpu >= 0)
                    field(prefix + "cpu", peer.cpu);
                if (cfg.adaptive_wake)
                    field(prefix + "pipe_signals", peer.pipe_signals);
                field(prefix + "accepted", peer.accepted);
                if (cfg.reply_slots)
                    field(prefix + "reply_slots", peer.reply_slots);
                field(prefix + "keys", sample.keys);
                if (cfg.async_writes) {
                    field(prefix + "mset_commits", peer.mset_commits);
                    field(prefix + "mset_extents", peer.mset_extents);
                    field(prefix + "mset_pages", peer.mset_pages);
                    field(prefix + "mset_commands", peer.mset_commands);
                }
#ifdef TOWER_TRIGGER_TRIAL
                field(prefix + "trial_pct", cfg.trial_pct(n));
#endif
                if (cfg.expiry_budget)
                    field(prefix + "expiry_interleaves", peer.expiry_interleaves);
                if (cfg.async_expiry) {
                    field(prefix + "expiry_reads", peer.expiry_reads);
                    field(prefix + "expiry_commits", sample.expiry_commits);
                    field(prefix + "gets_during_expiry_reads", peer.gets_during_expiry_reads);
                    field(prefix + "gets_during_expiry_commit", peer.gets_during_expiry_commit);
                }
                field(prefix + "storage_refusals", sample.storage_refusals);
                field(prefix + "key_limit_refusals", sample.key_limit_refusals);
                if (cfg.async_appends) {
                    field(prefix + "append_extents", peer.append_extents);
                    field(prefix + "gets_during_append", peer.gets_during_append);
                }
                if (cfg.pack_reclaim)
                    field(prefix + "ring_packed_pages_saved", peer.packed_pages_saved);
                if (cfg.pack_reclaim_records) {
                    field(prefix + "ring_repack_splits", peer.repack_splits);
                    field(prefix + "ring_repack_shrunk_pages", peer.repack_shrunk_pages);
                }
                if (cfg.pack_reclaim_set)
                    field(prefix + "ring_packed_sets", peer.packed_sets);
                if (cfg.pack_reclaim_window) {
                    field(prefix + "ring_repacked_windows", peer.repacked_windows);
                    field(prefix + "ring_window_pages_saved", peer.window_pages_saved);
                }
                if (cfg.reclaim_headroom) {
                    field(prefix + "ring_trigger_pages", peer.ring_trigger_pages);
                    field(prefix + "ring_indexed_pages", peer.ring_indexed_pages);
                }
                if (cfg.trim_prefix) {
                    field(prefix + "ring_trim_commits", peer.trim_commits);
                    field(prefix + "ring_trim_extents", peer.trim_extents);
                    field(prefix + "ring_trim_pages", peer.trim_pages);
                }
                if (cfg.async_reclaim || cfg.allow_shard_checkpoints || cfg.trim_prefix) {
                    field(prefix + "ring_cleanup_pending", peer.ring_cleanup_pending);
                    field(prefix + "ring_data_pages", peer.ring_data_pages);
                    field(prefix + "ring_retired_pages", peer.retired_pages);
                    field(prefix + "ring_min_free_pages", peer.min_free_pages);
                    field(prefix + "ring_relocated_pages", sample.relocated_pages);
                    field(prefix + "ring_wraps", peer.ring_wraps);
                    field(prefix + "commit_generations", sample.epoch);
                    field(prefix + "pages_written", sample.writes);
                }
                if (cfg.async_reclaim) {
                    field(prefix + "ring_extra_slices", peer.extra_slices);
                    field(prefix + "ring_early_slices", peer.early_slices);
                    field(prefix + "ring_scaled_slices", peer.scaled_slices);
                    field(prefix + "ring_limit_hits", peer.limit_hits);
                    field(prefix + "ring_extra_runs", peer.extra_runs);
                    field(prefix + "ring_extra_ns", peer.extra_ns);
                    field(prefix + "ring_extra_max_ns", peer.extra_max_ns);
                    field(prefix + "ring_extra_ge_250us", peer.extra_ge_250us);
                    field(prefix + "ring_async_commits", sample.reclaim_commits);
                    if (cfg.join_reclaim_set) {
                        field(prefix + "reclaim_sets", peer.reclaim_sets);
                        field(prefix + "reclaim_set_probes", peer.reclaim_set_probes);
                    }
                    if (cfg.yield_reclaim)
                        field(prefix + "ring_reclaim_yields", peer.reclaim_yields);
                    if (cfg.wide_reclaim)
                        field(prefix + "ring_wide_commits", peer.wide_commits);
                    if (cfg.reclaim_by_page) {
                        field(prefix + "ring_page_extended_commits", peer.page_extended_commits);
                        field(prefix + "ring_page_extra_extents", peer.page_extra_extents);
                    }
                    field(prefix + "ring_async_extents", peer.reclaim_extents);
                    field(prefix + "ring_async_reads", peer.reclaim_reads);
                    field(prefix + "ring_reclaim_read_pages", peer.reclaim_read_pages);
                    field(prefix + "ring_reclaim_reused_pages", peer.reclaim_reused_pages);
                    field(prefix + "ring_async_reads_saved", peer.reclaim_reads_saved);
                    field(prefix + "ring_async_writes", peer.reclaim_writes);
#ifdef TOWER_CLEANER_SLOTS
                    if (cfg.cleaner_group) {
                        field(prefix + "cleaner_deferred", peer.cleaner_deferred);
                        field(prefix + "cleaner_elapsed", peer.cleaner_elapsed);
                        field(prefix + "cleaner_urgent", peer.cleaner_urgent);
                    }
#endif
                    if (cfg.pace_reclaim || cfg.reclaim_duty_pct) {
                        field(prefix + "ring_reclaim_growth", peer.reclaim_growth);
                        field(prefix + "ring_reclaim_timer", peer.reclaim_timer);
                        field(prefix + "ring_reclaim_pressure", peer.reclaim_pressure);
                    }
                    if (cfg.reclaim_feedback) {
                        field(prefix + "ring_reclaim_extended", peer.reclaim_extended);
                        field(prefix + "ring_reclaim_shortened", peer.reclaim_shortened);
                    }
                    if (cfg.reclaim_read_duty_pct) {
                        field(prefix + "ring_reclaim_read_pauses", peer.reclaim_read_pauses);
                        field(prefix + "ring_reclaim_read_pause_ns", peer.reclaim_read_pause_ns);
                    }
                    field(prefix + "ring_gets_completed", peer.completed_during_reclaim);
                    field(prefix + "ring_inline_gets", peer.inline_gets);
                    if (resume_during_probe(cfg.resume_gets)) {
                        field(prefix + "ring_queued_probe_gets", peer.queued_probe_gets);
                        field(prefix + "ring_queued_probe_reads", peer.queued_probe_reads);
                    }
                    if (cfg.resume_gets == ResumeGets::probe_scan) {
                        field(prefix + "ring_probe_scan_gets", peer.probe_scan_gets);
                        field(prefix + "ring_probe_scan_checks", peer.probe_scan_checks);
                    }
                    if (cfg.resume_gets == ResumeGets::maintenance) {
                        field(prefix + "ring_maintenance_gets", peer.maintenance_gets);
                        field(prefix + "ring_maintenance_checks", peer.maintenance_checks);
                    }
                    if (cfg.resume_gets >= ResumeGets::independent) {
                        field(prefix + "ring_independent_gets", peer.independent_gets);
                        field(prefix + "ring_independent_checks", peer.independent_checks);
                    }
                    if (cfg.resume_gets >= ResumeGets::queued)
                        field(prefix + "ring_queued_commit_gets", peer.queued_commit_gets);
                    if (cfg.resume_gets >= ResumeGets::commit)
                        field(prefix + "ring_before_clean_gets", peer.before_clean_gets);
                    if (cfg.resume_gets != ResumeGets::off)
                        field(prefix + "ring_resumed_gets", peer.resumed_gets);
                    if (cfg.pace_groups)
                        field(prefix + "ring_paced_groups", peer.paced_groups);
                }
                field(prefix + "async_gets", peer.submitted);
                if (cfg.sector_gets) {
                    field(prefix + "get_sector_bytes", peer.get_sector_bytes);
                    field(prefix + "trimmed_gets", peer.trimmed_gets);
                    field(prefix + "get_bytes_saved", peer.get_bytes_saved);
                }
                if (cfg.poll_gets_before_service) {
                    field(prefix + "extra_get_polls", peer.extra_get_polls);
                    field(prefix + "useful_get_polls", peer.useful_get_polls);
                    field(prefix + "extra_get_completions", peer.extra_get_completions);
                }
                if (cfg.share_gets) {
                    field(prefix + "shared_gets", peer.shared_gets);
                    field(prefix + "shared_get_pages", peer.shared_get_pages);
                }
                if (cfg.cache_mib) {
                    field(prefix + "cached_gets", peer.cached_gets);
                    field(prefix + "unplanned_gets", peer.unplanned_gets);
                    field(prefix + "cached_expiry_sources", peer.cached_expiry_sources);
                }
                field(prefix + "joined_sets", sample.joined_sets);
                if (cfg.group_sets > 1) {
                    field(prefix + "group_extents", peer.group_extents);
                    field(prefix + "group_commands", peer.group_commands);
                }
                if (cfg.async_mget) {
                    field(prefix + "mgets", peer.mgets);
                    field(prefix + "mget_paired", peer.mget_paired);
                    field(prefix + "mget_reads", peer.mget_reads);
                    field(prefix + "mget_read_bytes", peer.mget_read_bytes);
                    field(prefix + "mget_trimmed_reads", peer.mget_trimmed_reads);
                    field(prefix + "mget_bytes_saved", peer.mget_bytes_saved);
                    field(prefix + "mget_shared", peer.mget_shared);
                    field(prefix + "mget_collisions", peer.mget_collisions);
                    field(prefix + "gets_during_mget", peer.mget_gets);
                }
                if (cfg.group_probes) {
                    field(prefix + "group_probe_reads", peer.group_probe_reads);
                    field(prefix + "group_probe_cached", peer.group_probe_cached);
                    field(prefix + "group_probe_joins", peer.group_probe_joins);
                    if (cfg.defer_follower_probes)
                        field(prefix + "deferred_follower_probes", peer.deferred_follower_probes);
                }
                if (cfg.publish_during_gets) {
                    field(prefix + "overlap_publications", peer.overlap_publications);
                    field(prefix + "overlap_readers", peer.overlap_readers);
                    field(prefix + "overlap_unchecked", peer.overlap_unchecked);
                    field(prefix + "overlap_checked_prefix", peer.overlap_checked_prefix);
                    field(prefix + "overlap_conflicts", peer.overlap_conflicts);
                }
                if (cfg.reclaim_probes) {
                    field(prefix + "reclaim_probe_reads", peer.reclaim_probe_reads);
                    field(prefix + "reclaim_probe_ready", peer.reclaim_probe_ready);
                }
                if (cfg.early_probes) {
                    field(prefix + "early_probe_reads", peer.early_probe_reads);
                    field(prefix + "early_probe_cached", peer.early_probe_cached);
                }
                if (cfg.overwrite_cache_mib)
                    field(prefix + "overwrite_hits", peer.overwrite_hits);
                field(prefix + "probe_reads", peer.probes);
                field(prefix + "ttl_probe_reads", peer.ttl_probes);
                field(prefix + "gets_during_probe", peer.concurrent_gets);
                field(prefix + "async_commits", sample.commits);
                field(prefix + "publishing", peer.publishing);
                field(prefix + "inflight", peer.inflight);
                field(prefix + "forwarded", sample.forwarded);
                if (cfg.trace_pass != ReplyPass::disabled) {
                    auto t = peer.reply_log.sample();
                    field(prefix + "reply_turns", t.turns);
                    field(prefix + "reply_visits", t.visits);
                    field(prefix + "reply_checks", t.checks);
                    field(prefix + "reply_local", t.local);
                    field(prefix + "reply_remote", t.remote);
                    field(prefix + "reply_deferred", t.deferred);
                    field(prefix + "reply_sends", t.sends);
                    field(prefix + "reply_partial", t.partial);
                    field(prefix + "reply_failed", t.failed);
                    field(prefix + "reply_pass_ns", t.pass_ns);
                    field(prefix + "reply_ready_ns", t.ready_ns);
                    field(prefix + "reply_send_ns", t.send_ns);
                    field(prefix + "reply_max_ns", t.max_ns);
                    field(prefix + "reply_gap_ns", t.gap_ns);
                    field(prefix + "reply_slow", t.slow);
                    field(prefix + "reply_depth", t.depth);
                }
                if (cfg.early_replies) {
                    field(prefix + "early_local", peer.early_local);
                    field(prefix + "early_forwarded", peer.early_forwarded);
                    field(prefix + "early_partial", peer.early_partial);
                    field(prefix + "early_failed", peer.early_failed);
                }
                if (cfg.reuse_replies)
                    field(prefix + "reply_loans", peer.loans);
            }
        }
        for (size_t n = 0; n < worker_keys.size(); ++n)
            field("worker_" + std::to_string(n) + "_keys", worker_keys[n]);
        field("keys", keys);
        field("shards", cfg.shards);
        field("key_limit_per_shard", cfg.keys);
        if (device)
            field("pages_per_shard", device->blocks);
        field("native_mtls", !cfg.mtls_bind.empty());
#ifdef TOWER_SERVER_TLS
        if (admission)
            admission->report(field);
#ifdef __linux__
        if (handshakes)
            handshakes->report(field);
#endif
#endif
        field("reactor", cfg.reactor);
        if (cfg.nvme_stats) {
            field("nvme_stats", 1);
            if (cfg.nvme_poll_stats)
                field("nvme_poll_stats", 1);
            if (!group)
                device->progress_trace->stats->report("", ProgressTrace::now(), field);
        }
#ifdef TOWER_SEASTAR
        field("seastar", 1);
#endif
        field("read_depth", cfg.read_depth);
        if (reactor && cfg.file.empty()) {
            field("replay_depth", cfg.replay_depth);
            if (!group) {
                field("replay_ns", device->replay_stats.ns);
                field("replay_pages", device->replay_stats.pages);
                field("replay_windows", device->replay_stats.windows);
                field("replay_peak", device->replay_stats.peak);
            }
        }
        field("async_gets", reactor ? reactor->submitted : 0);
        field("sector_gets", cfg.sector_gets);
        if (cfg.sector_gets && !group) {
            field("get_sector_bytes", reactor->get_sector_bytes());
            field("trimmed_gets", reactor->trimmed_gets);
            field("get_bytes_saved", reactor->get_bytes_saved);
        }
        field("poll_gets_before_service", cfg.poll_gets_before_service);
        if (cfg.poll_gets_before_service && !group) {
            field("extra_get_polls", reactor->extra_get_polls);
            field("useful_get_polls", reactor->useful_get_polls);
            field("extra_get_completions", reactor->extra_get_completions);
        }
        field("share_gets", cfg.share_gets);
        if (cfg.share_gets && !group) {
            field("shared_gets", reactor->shared_gets);
            field("shared_get_pages", reactor->shared_get_pages);
        }
        if (reactor && cfg.cache_mib) {
            field("cached_gets", reactor->cached_gets);
            field("unplanned_gets", reactor->unplanned_gets);
            field("cached_expiry_sources", reactor->cached_expiry_sources);
        }
        field("async_read_peak", reactor ? reactor->peak : 0);
        field("async_read_full", reactor ? reactor->full : 0);
        field("poll_us", cfg.poll_us);
        field("profile_get", cfg.profile_get);
        field("overlap_reads", cfg.overlap);
        field("gets_during_commit", overlapped);
        field("async_writes", cfg.async_writes);
        field("descriptor_fua", cfg.descriptor_fua);
        field("async_probes", cfg.async_probes);
        field("async_mget", cfg.async_mget);
        if (cfg.async_mget && !group) {
            field("mgets", reactor->multi.commands);
            field("mget_paired", reactor->multi.paired);
            field("mget_reads", reactor->multi.reads);
            field("mget_read_bytes", reactor->multi.read_bytes);
            field("mget_trimmed_reads", reactor->multi.trimmed);
            field("mget_bytes_saved", reactor->multi.bytes_saved);
            field("mget_shared", reactor->multi.shared);
            field("mget_collisions", reactor->multi.collisions);
            field("gets_during_mget", reactor->multi.gets);
        }
        if (cfg.overwrite_cache_mib) {
            field("overwrite_cache_mib", cfg.overwrite_cache_mib);
            field("overwrite_cache_bytes", engine->overwrite_cache_bytes());
            if (!group)
                field("overwrite_hits", engine->overwrite_hits);
        }
        field("publish_during_gets", cfg.publish_during_gets);
        if (cfg.publish_during_gets && !group) {
            field("overlap_publications", reactor->overlap_publications);
            field("overlap_readers", reactor->overlap_readers);
            field("overlap_unchecked", reactor->overlap_unchecked);
            field("overlap_checked_prefix", reactor->overlap_checked_prefix);
            field("overlap_conflicts", reactor->overlap_conflicts);
        }
        field("join_reclaim_set", cfg.join_reclaim_set);
        if (cfg.join_reclaim_set && !group) {
            field("reclaim_sets", reactor->reclaim_sets);
            field("reclaim_set_probes", reactor->reclaim_set_probes);
        }
        field("reclaim_probes", cfg.reclaim_probes);
        if (cfg.reclaim_probes && !group) {
            field("reclaim_probe_reads", reactor->reclaim_probe_reads);
            field("reclaim_probe_ready", reactor->reclaim_probe_ready);
        }
        field("early_probes", cfg.early_probes);
        if (cfg.early_probes && !group) {
            field("early_probe_reads", reactor->early_probe_reads);
            field("early_probe_cached", reactor->early_probe_cached);
        }
        field("group_probes", cfg.group_probes);
        field("defer_follower_probes", cfg.defer_follower_probes);
        if (cfg.defer_follower_probes && !group)
            field("deferred_follower_probes", reactor->deferred_follower_probes);
        if (cfg.group_probes && !group) {
            field("group_probe_reads", reactor->group_probe_reads);
            field("group_probe_cached", reactor->group_probe_cached);
            field("group_probe_joins", reactor->group_probe_joins);
        }
        field("async_ttl_sets", cfg.ttl_probes || cfg.ttl_reclaim);
        field("ttl_probes", cfg.ttl_probes);
        field("ttl_reclaim", cfg.ttl_reclaim);
        field("probe_reads", reactor ? reactor->probe_reads : 0);
        field("ttl_probe_reads", reactor ? reactor->ttl_probe_reads : 0);
        field("gets_during_probe", reactor ? reactor->gets_during_probe : 0);
        field("yield_reads", cfg.yield_reads);
        field("work_budgets", cfg.work_budgets);
        field("expiry_budget", cfg.expiry_budget);
        field("async_expiry", cfg.async_expiry);
        field("reactor_read_budget_stops", reactor ? reactor->read_budget_stops : 0);
        field("reactor_group_budget_stops", reactor ? reactor->group_budget_stops : 0);
        field("reserve_checkpoint", cfg.reserve_checkpoint);
        field("checkpoint_step_pct", cfg.checkpoint_step_pct);
        field("async_checkpoint", cfg.async_checkpoint);
        field("async_appends", cfg.async_appends);
        field("async_reclaim", cfg.async_reclaim);
        field("coalesce_reclaim", cfg.coalesce_reclaim);
        field("coalesce_reclaim_reads", cfg.coalesce_reclaim_reads);
        field("resume_gets", cfg.resume_gets != ResumeGets::off);
        field("commit_gets", cfg.resume_gets >= ResumeGets::commit);
        field("queued_commit_gets", cfg.resume_gets >= ResumeGets::queued);
        field("queued_probe_gets", resume_during_probe(cfg.resume_gets));
        if (!group && resume_during_probe(cfg.resume_gets)) {
            field("ring_queued_probe_gets", reactor->queued_probe_gets);
            field("ring_queued_probe_reads", reactor->queued_probe_reads);
        }
        field("probe_scan", cfg.resume_gets == ResumeGets::probe_scan);
        if (!group && cfg.resume_gets == ResumeGets::probe_scan) {
            field("ring_probe_scan_gets", reactor->probe_scan_gets);
            field("ring_probe_scan_checks", reactor->probe_scan_checks);
        }
        field("independent_gets", cfg.resume_gets >= ResumeGets::independent);
        field("maintenance_gets", cfg.resume_gets == ResumeGets::maintenance);
        if (!group && cfg.resume_gets == ResumeGets::maintenance) {
            field("ring_maintenance_gets", reactor->maintenance_gets);
            field("ring_maintenance_checks", reactor->maintenance_checks);
        }
        if (!group && cfg.resume_gets >= ResumeGets::independent) {
            field("ring_independent_gets", reactor->independent_gets);
            field("ring_independent_checks", reactor->independent_checks);
        }
        if (!group && cfg.resume_gets >= ResumeGets::queued)
            field("ring_queued_commit_gets", reactor->queued_commit_gets);
        if (!group && cfg.resume_gets >= ResumeGets::commit)
            field("ring_before_clean_gets", reactor->before_clean_gets);
        if (!group && cfg.resume_gets != ResumeGets::off)
            field("ring_resumed_gets", reactor->resumed_gets);
        field("scale_reclaim", cfg.scale_reclaim);
        field("reclaim_pause_us", cfg.reclaim_pause_us);
        field("reclaim_idle_ms", cfg.reclaim_idle_ms);
        field("reclaim_read_duty_pct", cfg.reclaim_read_duty_pct);
        field("reclaim_duty_pct", cfg.reclaim_duty_pct);
#ifdef TOWER_CLEANER_SLOTS
        if (cfg.cleaner_group)
            field("scratch_cleaner_delay_us", cfg.cleaner_group->delay.count());
#endif
        field("allow_shard_checkpoints", cfg.allow_shard_checkpoints);
        field("pace_reclaim", cfg.pace_reclaim);
        field("reclaim_feedback", cfg.reclaim_feedback);
        field("reclaim_headroom", cfg.reclaim_headroom);
        if (cfg.trim_prefix) {
            field("trim_prefix", 1);
            field("prefix_bytes_per_shard", engine->prefix_bytes());
            if (!group) {
                field("ring_trim_commits", engine->ring_stats.trim_commits);
                field("ring_trim_extents", engine->ring_stats.trim_extents);
                field("ring_trim_pages", engine->ring_stats.trim_pages);
            }
        }
        if (cfg.reclaim_headroom && !group) {
            field("ring_trigger_pages", engine->cleaning_trigger());
            field("ring_indexed_pages", engine->indexed_pages());
        }
        field("wide_reclaim", cfg.wide_reclaim);
        field("reclaim_by_page", cfg.reclaim_by_page);
        field("reuse_reclaim_reads", cfg.reuse_reclaim_reads);
        field("yield_reclaim", cfg.yield_reclaim);
        field("pack_reclaim", cfg.pack_reclaim);
        field("pack_reclaim_records", cfg.pack_reclaim_records);
        field("pack_reclaim_window", cfg.pack_reclaim_window);
        field("pack_reclaim_set", cfg.pack_reclaim_set);
        field("pack_appends", cfg.pack_appends);
        field("pace_groups", cfg.pace_groups);
        if (!group && cfg.pace_groups)
            field("ring_paced_groups", reactor->paced_groups);
        field("trace_reclaim_cpu", cfg.trace_reclaim_cpu);
        field("ring", cfg.format == Engine::Format::ring);
        if (cfg.format == Engine::Format::ring) {
            field("compact_index", cfg.ring_index == Engine::RingIndex::compact);
            field("dense_index", cfg.ring_index == Engine::RingIndex::dense);
            if (cfg.ring_index == Engine::RingIndex::word) {
                field("word_index", 1);
                field("index_aligned_tag_bits", 16);
            }
            field("index_tag_bits", engine->index_tag_bits());
            field("index_bytes_per_shard", engine->index_bytes());
        }
        if (cfg.format == Engine::Format::ring)
            field("ring_start_pct", cfg.ring_start_pct ? cfg.ring_start_pct : 75);
        field("append_batches", reactor ? reactor->append_batches : 0);
        field("append_extents", reactor ? reactor->append_extents : 0);
        field("append_peak", reactor ? reactor->append_peak : 0);
        field("gets_during_append", reactor ? reactor->gets_during_append : 0);
        field("defer_mirrors", cfg.defer_mirrors);
        field("skip_empty", cfg.skip_empty);
        field("checkpoint_reads", reactor ? reactor->copy_reads : 0);
        field("checkpoint_read_peak", reactor ? reactor->copy_peak : 0);
        field("checkpoint_read_pending", reactor ? reactor->copy_inflight() : 0);
        field("checkpoint_changed_slots", reactor ? reactor->copy_changed : 0);
        field("checkpoint_read_yields", reactor ? reactor->copy_yields : 0);
        field("reactor_read_yields", reactor ? reactor->read_yields : 0);
        field("reactor_maintenance_yields", reactor ? reactor->maintenance_yields : 0);
        field("group_sets", cfg.group_sets);
        field("coalesce_sets", cfg.coalesce_sets);
        field("coalesce_mset", cfg.coalesce_mset);
        if (cfg.async_writes && !group) {
            field("mset_commits", reactor->mset_commits);
            field("mset_extents", reactor->mset_extents);
            field("mset_pages", reactor->mset_pages);
            field("mset_commands", reactor->mset_commands);
        }
        field("group_extents", reactor ? reactor->group_extents : 0);
        field("group_commands", reactor ? reactor->group_commands : 0);
        field("shared_commits", reactor ? reactor->shared_commits : 0);
        field("joined_sets", reactor ? reactor->joined_sets : 0);
        field("largest_shared_commit", reactor ? reactor->largest_group : 0);
        field("async_commits", reactor ? reactor->commits : 0);
        field("async_data_writes", reactor ? reactor->data_writes : 0);
        field("async_data_pages", reactor ? reactor->data_pages : 0);
        field("reactor_gets_completed_during_data", reactor ? reactor->completed_during_data : 0);
        field("reactor_gets_completed_during_commit",
              reactor ? reactor->completed_during_commit : 0);
        field("commit_queue_stops", deferred);
        field("reactor_commands_deferred", reactor ? reactor->queued : 0);
        field("reactor_queue_depth", reactor ? reactor->waiting() : 0);
        field("reactor_queue_peak", reactor ? reactor->queue_peak : 0);
        field("hardware_crc32c", crc32c::available());
        field("cache_mib", cfg.cache_mib * cfg.shards);
        field("ring_cache", cfg.ring_cache);
        if (cfg.protect_cache)
            field("protect_cache", 1);
        field("cache_page_hits", hits);
        field("cache_page_misses", misses);
        field("pages_read", r);
        field("pages_written", w);
        field("periodic_flush_ms", cfg.mode == "periodic" ? cfg.flush_ms : 0);
        field("commit_generations", c);
        field("checkpoints", g);
        if (device && device->slice) {
            const auto members = device->member_count();
            const auto reserved = device->rotated() ? SetDevice::slots * cfg.shards : 0;
            field("nvme_namespace_pages", (device->slice->pages + reserved) / members);
            if (reserved)
                field("nvme_rotated_pages_per_owner", SetDevice::slots);
            if (members > 1) {
                field("nvme_set_members", members);
                field("nvme_set_pages", device->slice->pages + reserved);
                field("nvme_member", owner / (cfg.shards / members));
            }
            field("nvme_shard_pages", device->blocks);
#ifdef TOWER_SCRATCH
            field("scratch_slot", scratch::region.slot);
            if (scratch::region.rotation)
                field("scratch_descriptor_pages", scratch::region.rotation);
            field("scratch_device_pages", scratch::region.total);
            field("scratch_pcie", !cfg.pci.empty());
#endif
        }
        if (reactor && !group) {
            field("reactor_expired", engine->expired);
            if (cfg.expiry_budget)
                field("reactor_expiry_interleaves", reactor->expiry_interleaves);
            if (cfg.async_expiry) {
                field("reactor_expiry_reads", reactor->expiry_reads);
                field("reactor_expiry_commits", reactor->expiry_commits);
                field("reactor_gets_during_expiry_reads", reactor->gets_during_expiry_reads);
                field("reactor_gets_during_expiry_commit", reactor->gets_during_expiry_commit);
            }
            auto& stats = engine->checkpoints;
            if (cfg.format == Engine::Format::ring) {
                auto& log = engine->ring_stats;
                field("ring_deleted_slots", engine->deleted_slots());
                field("ring_async_commits", reactor->reclaim_commits);
                field("ring_async_extents", reactor->reclaim_extents);
                if (cfg.yield_reclaim)
                    field("ring_reclaim_yields", reactor->reclaim_yields);
                if (cfg.wide_reclaim)
                    field("ring_wide_commits", reactor->wide_commits);
                if (cfg.reclaim_by_page) {
                    field("ring_page_extended_commits", reactor->page_extended_commits);
                    field("ring_page_extra_extents", reactor->page_extra_extents);
                }
                field("ring_async_reads", reactor->copy_reads);
                field("ring_reclaim_read_pages", reactor->reclaim_read_pages);
                field("ring_reclaim_reused_pages", reactor->reclaim_reused_pages);
                field("ring_async_reads_saved", reactor->reclaim_reads_saved);
                field("ring_async_writes", reactor->reclaim_writes);
                if (cfg.pace_reclaim || cfg.reclaim_duty_pct) {
                    field("ring_reclaim_growth", reactor->reclaim_growth_slices);
                    field("ring_reclaim_timer", reactor->reclaim_timer_slices);
                    field("ring_reclaim_pressure", reactor->reclaim_pressure_slices);
                }
                if (cfg.reclaim_feedback) {
                    field("ring_reclaim_extended", reactor->feedback->extended);
                    field("ring_reclaim_shortened", reactor->feedback->shortened);
                }
                if (cfg.reclaim_read_duty_pct) {
                    field("ring_reclaim_read_pauses", reactor->reclaim_read_pauses);
                    field("ring_reclaim_read_pause_ns", reactor->reclaim_read_pause_ns);
                }
                field("ring_extra_slices", reactor->reclaim_extra_slices);
                field("ring_early_limit", Reactor::early_limit);
                field("ring_early_slices", reactor->reclaim_early_slices);
                field("ring_scaled_slices", reactor->reclaim_scaled_slices);
                field("ring_limit_hits", reactor->reclaim_limit_hits);
                field("ring_extra_runs", reactor->extra_runs);
                field("ring_extra_ns", reactor->extra_ns);
                field("ring_extra_max_ns", reactor->extra_max_ns);
                field("ring_extra_ge_250us", reactor->extra_ge_250us);
                field("ring_gets_during_reclaim", reactor->gets_during_reclaim);
                field("ring_gets_completed", reactor->completed_during_reclaim);
                field("ring_inline_gets", reactor->reclaim_inline_gets);
                field("ring_extents", engine->ring_extents());
                field("ring_scanned_extents", log.scanned);
                field("ring_relocated_pages", log.relocated);
                if (cfg.pack_reclaim)
                    field("ring_packed_pages_saved", log.packed_pages_saved);
                if (cfg.pack_reclaim_records) {
                    field("ring_repack_splits", log.repack_splits);
                    field("ring_repack_shrunk_pages", log.repack_shrunk_pages);
                }
                if (cfg.pack_reclaim_set)
                    field("ring_packed_sets", log.packed_sets);
                if (cfg.pack_reclaim_window) {
                    field("ring_repacked_windows", log.repacked_windows);
                    field("ring_window_pages_saved", log.window_pages_saved);
                }
                field("ring_wraps", log.wraps);
                field("ring_skipped_pages", log.skipped_pages);
                field("ring_released_padding", log.released_padding);
                field("ring_gap_pages", engine->gap_pages());
            }
            field("checkpoint_bank_pages", engine->bank_pages());
            field("checkpoint_active_pages", engine->pages());
            field("checkpoint_skipped_slots", stats.skipped);
            field("checkpoint_copied_records", stats.copied);
            field("checkpoint_mirrored_records", stats.mirrored);
            field("checkpoint_deferred_records", stats.deferred);
            field("checkpoint_shadow_pages", stats.shadow_pages);
            field("checkpoint_aborts", stats.aborted);
            field("checkpoint_retired_pages", stats.retired_pages);
            field("checkpoint_published_pages", stats.published_pages);
            field("checkpoint_min_free_pages", stats.min_free_pages);
        }
        field("logical_bytes", l);
        if (profile) {
            profile->report(field);
            if (reactor)
                reactor->timing.report(field);
        }
        return bulk(s);
    }
    bool matches_password(View candidate) const {
#ifdef TOWER_SERVER_TLS
        if (tls_context)
            return candidate.size() == password.size() &&
                   CRYPTO_memcmp(candidate.data(), password.data(), password.size()) == 0;
#endif
        return candidate == password;
    }
    void dispatch(Client& client, Args a) {
        auto op = upper(a[0]);
        auto& out = client.output;
        ++commands;
        if (inbox)
            inbox->commands = commands;
        if (op == "AUTH") {
            if (password.empty())
                out += "-ERR password not configured\r\n";
            else if ((a.size() == 2 || (a.size() == 3 && a[1] == "default")) &&
                     matches_password(a.back())) {
#ifdef TOWER_SERVER_TLS
                if (client.tls)
                    client.tls->authenticated();
#endif
                client.auth = true;
                out += "+OK\r\n";
            } else
                out += "-WRONGPASS invalid credentials\r\n";
            return;
        }
        if (!password.empty() && !client.auth) {
            out += "-NOAUTH Authentication required\r\n";
            return;
        }
#ifdef TOWER_SCRATCH
        // Explicit response-size probe on the cache test slices only. No
        // database operation, tracing slot or write acknowledgement.
        if (op == "SIZ" && scratch::region.slot >= 62 && scratch::region.slot <= 73) {
            auto n = a.size() == 2 ? a[1].size() : 0;
            if (n != 8 && n != 64 && n != 256) {
                out += "-ERR invalid response probe\r\n";
                return;
            }
            std::string payload(n == 8 ? 1024 : n == 64 ? 4096 : 8192, 'x');
            payload.replace(0, 8, a[1].data(), 8);
            payload.replace(8, 8, 8, '\0');
            out += bulk(payload);
            return;
        }
#endif
        if (requests && op == "TOWER.TRACE") {
            size_t lane = 0;
            if (!client.lane && a.size() == 2) {
                auto end = a[1].data() + a[1].size();
                auto result = std::from_chars(a[1].data(), end, lane);
                if (result.ec == std::errc{} && result.ptr == end && requests->claim(lane)) {
                    client.lane = lane;
                    out += "+OK\r\n";
                    return;
                }
            }
            out += "-ERR invalid or duplicate trace lane\r\n";
            return;
        }
        if (op == "CONFIG" && a.size() == 3 && upper(a[1]) == "GET") {
            std::string fields;
            int n = 0;
            for (auto& [key, value] : std::map<std::string, std::string>{
                     {"port", std::to_string(cfg.port)},
                     {"databases", "1"},
                     {"maxclients", std::to_string(ReactorGroup::max_clients)},
                     {"tower-durability", cfg.mode},
                     {"tower-recovery-id", cfg.recovery_id},
                     {"tower-cache-mib", std::to_string(cfg.cache_mib)},
                     {"tower-flush-ms", std::to_string(cfg.flush_ms)},
                     {"tower-shards", std::to_string(cfg.shards)}}) {
                if (!value.empty() && (a[2] == "*" || upper(a[2]) == upper(key))) {
                    fields += bulk(key) + bulk(value);
                    ++n;
                }
            }
            out += (client.resp3 ? "%" : "*") + std::to_string(client.resp3 ? n : n * 2) + "\r\n" +
                   fields;
            return;
        }
        if (op == "HELLO" && a.size() <= 2) {
            if (a.size() == 2 && a[1] != "2" && a[1] != "3") {
                out += "-NOPROTO unsupported protocol\r\n";
                return;
            }
            if (a.size() == 2)
                client.resp3 = a[1] == "3";
            out += client.resp3 ? "%4\r\n" : "*8\r\n";
            out += bulk("server") + bulk("towerdb") + bulk("version") + bulk("0.1.0") +
                   bulk("proto") + integer(client.resp3 ? 3 : 2) + bulk("mode") +
                   bulk("standalone");
            return;
        }
        // PING tests this authenticated connection. It has no storage
        // key, even when the caller supplied a binary message to echo.
        if (group && op == "PING" && a.size() <= 2) {
            out += a.size() == 2 ? bulk(a[1]) : "+PONG\r\n";
            return;
        }
        if (op == "QUIT") {
            out += "+OK\r\n";
            client.quit = true;
            return;
        }
        if (op == "INFO" || op == "DBSIZE") {
            bool size_only = op == "DBSIZE";
            if (!reactor)
                out += info(size_only);
            else if (!reactor->dispatch(client, a, client.resp3, false,
                                        [this, size_only] { return info(size_only); })) {
                ++rejected;
                if (inbox)
                    inbox->rejected = rejected;
                out += "-BUSY shard queue full\r\n";
            }
            return;
        }
        // Check before routing so no worker, local or forwarded reactor can
        // execute a mutation. New storage commands require explicit review.
        if (cfg.read_only() && op != "GET" && op != "MGET" && op != mget_pttl &&
            op != "EXISTS" && op != "TTL" && op != "PTTL" && op != "PING" && op != "SELECT") {
            ++rejected;
            if (inbox)
                inbox->rejected = rejected;
            out += "-READONLY TowerDB recovery is read-only\r\n";
            return;
        }
        const bool maintenance = cfg.shards > 1 && op.starts_with("TOWER.") && op != mget_pttl;
        if (maintenance) {
            if (!cfg.allow_shard_checkpoints || op != "TOWER.CHECKPOINT" || a.size() != 2) {
                out += "-ERR maintenance commands require one shard\r\n";
                return;
            }
            if (a[1].size() > 256) {
                out += "-ERR key exceeds 256 bytes\r\n";
                return;
            }
        }
        size_t id = a.size() > 1 ? shard(a[1]) : 0;
        if (maintenance) {
            // Only the owning reactor handles the existing maintenance
            // command. The binary routing key is never read or stored.
            a.pop_back();
        }
        if (auto stride = multi_key_stride(op)) {
            for (size_t i = 1; i < a.size(); i += stride)
                if (shard(a[i]) != id) {
                    out += "-CROSSSLOT keys in different shards\r\n";
                    return;
                }
        }
        bool get = op == "GET" && a.size() == 2 && a[1].size() <= 256;
        if (client.lane && (get || op == "SET")) {
            const auto sequence = client.sequence++;
#ifdef TOWER_WRITE_CLOCK
            // Preserve every sequence number while bounding request
            // storage by the number of writes on the long schedule.
            client.request = get ? nullptr :
#else
            client.request =
#endif
                requests->start(client.lane, sequence, get,
                                             steady_clock::now(), owner, id);
        }
        if (group && id != owner) {
            auto& destination = group->inboxes[id];
            auto* spare = cfg.reuse_replies ? &out : nullptr;
            if (cfg.reply_slots) {
                if (!client.slot) {
                    client.slot = std::make_shared<ReplySlot>(owner);
                    inbox->reply_slots.fetch_add(1, std::memory_order_relaxed);
                }
                if (destination.post_slot(client.slot, std::move(a), client.resp3, get, client.request, spare))
                    return;
            } else {
                client.pending = destination.post(owner, std::move(a), client.resp3, get, client.request, spare);
                if (client.pending.valid())
                    return;
            }
            inbox->rejected = ++rejected;
            out += "-BUSY reactor inbox full\r\n";
            return;
        }
        if (reactor) {
            if (!reactor->dispatch(client, a, client.resp3, get)) {
                ++rejected;
                out += "-BUSY shard queue full\r\n";
            }
            if (inbox) {
                inbox->rejected = rejected;
                snapshot();
            }
            return;
        }
        if (profile && get)
            client.trace = std::make_shared<ReadTrace>();
        client.pending = workers[id]->submit(std::move(a), client.resp3, client.trace);
        if (!client.pending.valid()) {
            client.trace.reset();
            ++rejected;
            out += "-BUSY shard queue full\r\n";
        }
    }
    void collect_reply(Client& c) {
        if (c.slot) {
            c.slot->collect(c);
        } else if (c.pending.valid() && c.pending.wait_for(seconds(0)) == std::future_status::ready) {
            auto reply = c.pending.get();
            if (c.request)
                c.request->received = steady_clock::now();
            if (c.trace) {
                profile->record(*c.trace, steady_clock::now());
                c.trace.reset();
            }
            c.append(std::move(reply));
        }
    }
    bool send_reply(int fd, Client& c) {
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
        const bool timing = !sockets.empty() && c.lane;
#endif
        if (!c.output.empty()) {
#ifdef TOWER_SERVER_TLS
            if (c.tls) {
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
#ifdef TOWER_SCRATCH
                if (!reply_tcp.empty() && c.request && !c.timing.write.calls)
                    c.tcp.at_send = sample_replies(fd, c.tcp.send_start, c.tcp.send_end);
#endif
                auto bytes = c.output.size();
                auto at = timing ? scratch::stamp() : 0;
#endif
                if (!c.tls->send(c.output))
                    return false;
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
                if (timing)
                    c.timing.write.record(at, bytes - c.output.size());
#endif
            } else
#endif
            {
                auto n = send(fd, c.output.data(), c.output.size(), 0);
                if (n < 0 && errno != EAGAIN && errno != EINTR)
                    return false;
                if (n > 0)
                    c.output.erase(0, n);
            }
            if (c.request && c.output.empty()) {
                requests->sent(*c.request, steady_clock::now());
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
                if (timing) {
                    if (c.lane > 20 || !c.sequence || c.sequence > sockets.size()/20)
                        throw std::runtime_error("invalid socket recording slot");
                    const auto slot = (c.sequence - 1)*20 + c.lane - 1;
                    c.timing.slot = slot + 1;
                    sockets[slot] = c.timing;
#ifdef TOWER_SCRATCH
                    if (!reply_tcp.empty()) {
                        c.tcp.slot = slot + 1;
                        reply_tcp[slot] = c.tcp;
                    }
#endif
                }
#endif
                c.request = nullptr;
            }
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
            // Trace registration and SIZ probes must not enter the next GET.
            if (timing && c.output.empty()) {
                c.timing = {};
#ifdef TOWER_SCRATCH
                if (!reply_tcp.empty())
                    c.tcp = {};
#endif
            }
#endif
        }
        return true;
    }
    void drop_client(int fd) {
        if (reactor)
            reactor->disconnect(clients.at(fd));
        close(fd);
        clients.erase(fd);
        if (group)
            --group->connected;
    }
    // Spend at most four extra nonblocking writes on sixteen sockets.
    // Keep a descriptor, never a client pointer, across turns. Normal
    // socket service still runs for every connection after poll().
    int early_cursor = -1;
    template<bool trace>
    void send_ready_replies(ReplyTurn* turn) {
        auto next = clients.upper_bound(early_cursor);
        size_t visits = std::min<size_t>(16, clients.size()), attempts = 0;
        for (size_t i = 0; i < visits && attempts < 4; ++i) {
            if (next == clients.end())
                next = clients.begin();
            auto& [fd, c] = *next++;
            early_cursor = fd;
            if constexpr (trace)
                ++turn->visits;
            if (!c.early_candidate || c.awaiting_reply)
                continue;
#ifdef TOWER_SERVER_TLS
            if (c.tls && (!c.auth || !c.tls->can_start_write()))
                continue;
#endif
            const bool forwarded = c.remote_pending();
            steady_clock::time_point began, sending;
            if constexpr (trace) {
                began = steady_clock::now();
                turn->checks += forwarded;
                // A future cannot expose its result size without consuming
                // it. Count a ready future as one scan opportunity even if
                // ordinary service will later find a large reply.
                if (cfg.trace_pass == ReplyPass::scan) {
                    if (forwarded && !(c.slot ? c.slot->ready() :
                            c.pending.wait_for(seconds(0)) == std::future_status::ready))
                        continue;
                    ++attempts;
                    ++(forwarded ? turn->remote : turn->local);
                    turn->ready_ns += ReplyTurn::ns(steady_clock::now() - began);
                    continue;
                }
            }
            if (forwarded)
                collect_reply(c);
            if (c.remote_pending())
                continue;
            c.early_candidate = false;
            // An 8 KiB bulk value plus RESP framing fits. Large arrays
            // go through normal service to bound extra TLS work.
            if (c.output.empty() || c.output.size() > 8192 + 16) {
                if constexpr (trace)
                    ++turn->deferred;
                continue;
            }
            ++attempts;
            if constexpr (trace) {
                ++(forwarded ? turn->remote : turn->local);
                if (cfg.trace_pass == ReplyPass::collect) {
                    turn->ready_ns += ReplyTurn::ns(steady_clock::now() - began);
                    continue;
                }
                sending = steady_clock::now();
                ++turn->sends;
            }
            const bool ok = send_reply(fd, c);
            if constexpr (trace) {
                auto finished = steady_clock::now();
                turn->ready_ns += ReplyTurn::ns(finished - began);
                turn->send_ns += ReplyTurn::ns(finished - sending);
                turn->failed += !ok;
                turn->partial += ok && !c.output.empty();
            }
            if (!ok) {
                ++inbox->early_failed;
                drop_client(fd);
            } else if (!c.output.empty()) {
                ++inbox->early_partial;
            } else if (forwarded) {
                ++inbox->early_forwarded;
            } else {
                ++inbox->early_local;
            }
        }
    }
    bool service(int fd, Client& c, short events) {
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
        const bool timing = !sockets.empty() && c.lane;
        const bool readable = events & POLLIN; // before SSL_pending can synthesize readiness
#endif
        if (events & (POLLERR | POLLNVAL))
            return false;
#ifdef TOWER_SERVER_TLS
        if (c.tls) {
            auto step = c.tls->advance(events, c.auth);
            if (step != NativeTls::Step::proceed)
                return step == NativeTls::Step::yield;
        }
#endif
        if (!c.eof && !c.quit && c.input.size() < 65536 && (events & (POLLIN | POLLHUP))) {
            char buffer[16384];
            ssize_t n;
#ifdef TOWER_SERVER_TLS
            if (c.tls) {
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
                if (timing && !c.timing.read.calls) {
                    c.timing.poll_start = poll_start;
                    c.timing.poll_end = poll_end;
                    c.timing.readable = readable;
#ifdef TOWER_ADMISSION_CLOCK
                    c.timing.previous_start = previous_start;
                    c.timing.previous_end = previous_end;
                    c.timing.wait_ms = wait_ms;
#ifdef TOWER_RX_CLOCK
                    c.timing.rx.peek(fd);
#endif
#endif
                }
#ifdef TOWER_RX_CLOCK
                auto wire = timing ? c.tls->wire_read() : 0;
#endif
                auto at = timing ? scratch::stamp() : 0;
#endif
                auto step = c.tls->receive(buffer, sizeof(buffer), n);
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
                if (timing)
                    c.timing.read.record(at, step == NativeTls::Step::proceed && n > 0 ? n : 0);
#ifdef TOWER_RX_CLOCK
                if (timing)
                    c.timing.rx.consumed += c.tls->wire_read() - wire;
#endif
#ifdef TOWER_SCRATCH
                if (!reply_tcp.empty() && timing && c.timing.read.positive && !c.tcp.read_end)
                    c.tcp.at_read = sample_replies(fd, c.tcp.read_start, c.tcp.read_end);
#endif
#endif
                if (step != NativeTls::Step::proceed)
                    return step == NativeTls::Step::yield;
            } else
#endif
            {
                n = recv(fd, buffer, sizeof(buffer), 0);
                if (n < 0 && errno != EAGAIN && errno != EINTR)
                    return false;
            }
            if (!n)
                c.eof = true;
            if (n > 0) {
                c.input.append(buffer, n);
                c.needs_parse = true;
            }
        }
        collect_reply(c);
        if (c.parse_ready()) {
            try {
                Args a;
#ifdef TOWER_ADMISSION_CLOCK
                if (timing)
                    c.timing.parse_start = scratch::stamp();
#endif
                size_t used = parse(c.input, a);
                if (used) {
#ifdef TOWER_ADMISSION_CLOCK
                    if (timing)
                        c.timing.parsed = scratch::stamp();
#endif
                    c.input.erase(0, used);
                    dispatch(c, std::move(a));
                } else if (c.input.size() >= 65536)
                    throw ProtocolError("frame too large");
                c.needs_parse = used && !c.input.empty();
            } catch (const ProtocolError&) {
                c.output += "-ERR protocol error\r\n";
                c.quit = true;
            }
        }
        if (!send_reply(fd, c))
            return false;
        // Arm only an outstanding operation with no older queued bytes.
        // A partial write or a TLS retry stays on the ordinary poll path.
        if (cfg.check_replies())
            c.early_candidate = !c.quit && !c.eof && c.output.empty() && c.busy();
        if (c.eof && !c.busy() && !c.needs_parse)
            c.quit = true;
#ifdef TOWER_SERVER_TLS
        if (c.tls && c.quit && c.output.empty())
            return c.tls->close_notify();
#endif
        return !c.quit || !c.output.empty();
    }
    OwnerWatch::Buffer* watch_buffer = nullptr;
    OwnerWatch::Timeline* watch_timeline = nullptr;
    OwnerWatch::PublicationLog* watch_publications = nullptr;
#ifdef TOWER_GAP_CLOCK
    testing::PollGaps* poll_gaps = nullptr;
    testing::GapCpu* gap_cpu = nullptr;
#endif
    void run() {
#ifdef TOWER_GAP_CLOCK
        scratch::SocketTrace<testing::PollGaps, 4> gaps("TOWER_GAP_FD");
        scratch::SocketTrace<testing::GapCpu, 4> resources("TOWER_GAP_CPU_FD");
        if (!resources.samples().empty() && !cfg.owner_watch_fd)
            throw std::invalid_argument("socket CPU timing requires an owner recording");
        if (gaps.samples().empty() || cfg.shards != 4 || !cfg.reactor || cfg.nvme_set.empty() ||
            cfg.mtls_bind != "127.0.0.1" || cfg.format != Engine::Format::ring)
            throw std::invalid_argument("poll gap timing requires four loopback ring owners");
#endif
#ifdef __linux__
        WatchMapping watches(cfg.owner_watch_fd, cfg.shards,
                             !cfg.nvme_set.empty() && cfg.format == Engine::Format::ring &&
                             cfg.mode == "durable");
        watch_buffer = watches.slice(0);
        watch_timeline = watches.timeline(0);
#endif
#ifdef TOWER_ADMISSION_CLOCK
        scratch::SocketTrace<scratch::ServerSocket, scratch::arrival_limit> socket_trace("TOWER_TEST_SOCKET_FD");
        sockets = socket_trace.samples();
        if (sockets.empty() || !watch_buffer || !cfg.request_watch_fd || cfg.shards != 4 ||
            cfg.mtls_bind != "127.0.0.1" || !cfg.file.empty() || !cfg.nvme_set.empty())
            throw std::invalid_argument("arrival tracing requires the loopback four-owner test fixture");
#endif
#ifdef TOWER_SCRATCH
        scratch::SocketTrace<scratch::ServerSocket> socket_trace;
        sockets = socket_trace.samples();
        scratch::SocketTrace<scratch::ReplyTcp> tcp_trace("TOWER_SCRATCH_REPLY_TCP_FD");
        reply_tcp = tcp_trace.samples();
        if (!reply_tcp.empty() && sockets.empty())
            throw std::invalid_argument("reply TCP tracing requires server socket tracing");
        scratch::SocketTrace<OwnerWatch::PublicationLog, 4> commands("TOWER_SCRATCH_PUBLICATION_FD");
        publications = commands.samples();
        if (!publications.empty() && (cfg.shards != publications.size() || !watch_timeline ||
                                      !cfg.request_watch_fd || !cfg.async_reclaim || !cfg.file.empty()))
            throw std::invalid_argument("publication tracing requires the four-owner NVMe request fixture");
        if (!sockets.empty() && (!cfg.request_watch_fd || cfg.mtls_bind.empty()))
            throw std::invalid_argument("socket tracing requires mTLS and request recording");
#endif
#ifdef TOWER_READ_CLOCK
        scratch::SocketTrace<testing::PollHistory, 4> polls("TOWER_TEST_POLL_FD");
        testing::histories = polls.samples();
        if (cfg.shards != 4 || testing::histories.size() != 4 || !watch_buffer ||
            !cfg.request_watch_fd || cfg.share_gets || cfg.cache_mib || cfg.mtls_bind.empty())
            throw std::invalid_argument("poll tracing requires the four-owner uncached test server");
#endif
        RequestWatch recording(cfg.request_watch_fd);
        if (cfg.trace_requests || cfg.trace_owners)
            requests = std::make_shared<RequestLog>(cfg.shards, cfg.trace_cpu, cfg.trace_work,
                                                    cfg.trace_capacity, cfg.async_reclaim && !cfg.request_watch_fd,
                                                    recording.samples(), cfg.request_first_round);
        if (cfg.profile_get)
            profile = std::make_unique<ReadProfile>();
        int wake[2] = {-1, -1};
        if (!cfg.reactor && pipe(wake))
            throw std::runtime_error("pipe");
        if (!cfg.reactor) {
            nonblocking(wake[0]);
            nonblocking(wake[1]);
        }
        if (auto p = getenv("TOWER_PASSWORD"))
            password = p;
        int listener = socket(AF_INET, SOCK_STREAM, 0), one = 1;
        nonblocking(listener);
        setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(cfg.port);
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
#ifdef TOWER_SERVER_TLS
        if (!cfg.mtls_bind.empty()) {
            tls_context = NativeTls::configure(cfg.mtls_bind, addr.sin_addr, !password.empty());
            admission = std::make_shared<TlsAdmission>(
                cfg.mtls_pending ? cfg.mtls_pending : ReactorGroup::max_clients, cfg.profile_handshakes);
#ifdef __linux__
            if (cfg.handshake_cpu >= 0)
                handshakes = std::make_shared<HandshakeWorker>(cfg.shards, cfg.handshake_cpu);
#endif
        }
#endif
        if (bind(listener, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)))
            throw std::runtime_error(cfg.mtls_bind.empty() ? "bind loopback failed" : "bind mTLS failed");
        if (!cfg.file.empty()) {
            size_t existing = 0;
            for (size_t i = 0; i < cfg.shards; ++i)
                existing += std::filesystem::exists(cfg.file + "." + std::to_string(cfg.shards) +
                                                    "." + std::to_string(i));
            if (existing && existing != cfg.shards)
                throw std::runtime_error("incomplete shard set");
        }
        if (cfg.reactor && cfg.shards > 1) {
#ifdef __linux__
            cpu_set_t allowed;
            if (sched_getaffinity(0, sizeof(allowed), &allowed) ||
                size_t(CPU_COUNT(&allowed)) < cfg.shards)
                throw std::runtime_error("one allowed CPU required per reactor");
#endif
            ReactorGroup peers(cfg.shards, cfg.adaptive_wake);
#ifdef TOWER_SPDK
            NvmeSet nvme;
            std::atomic<size_t> running = cfg.shards;
            if (cfg.file.empty()) {
                // Initializing DPDK pins this thread. Children must inherit
                // the original affinity, including noncontiguous cpusets.
                pin(0);
                if (!cfg.nvme_set.empty())
                    nvme = open_nvme_layout(cfg.nvme_set, cfg.shards);
                else
                    nvme = open_nvme_set(cfg.tcp.empty() ? cfg.pci : cfg.tcp, 1,
                                         !cfg.tcp.empty(), cfg.shards);
                // Check layouts in order before parallel recovery or any writes.
                for (auto& io : nvme.owners) {
                    nvme.admin->service();
                    if (cfg.read_only())
                        io->prohibit_writes();
                    if (cfg.descriptor_fua)
                        io->enable_descriptor_fua();
                    if (io->rotated() && cfg.format != Engine::Format::ring)
                        throw std::invalid_argument("rotate512 requires --ring");
                    Engine::preflight_slice(*io, cfg.initialize, cfg.format);
                }
                if (cfg.initialize) {
#ifdef TOWER_SCRATCH
                    constexpr bool scan_all = true;
#else
                    const bool scan_all = !cfg.nvme_set.empty();
#endif
                    if (scan_all)
                        check_blank(nvme.owners, [&] { nvme.admin->service(); });
                    for (auto& io : nvme.owners) {
                        if (auto* area = io->rotated()) {
                            nvme.admin->service();
                            area->reserve(1);
                        }
                    }
                    // Publish owner zero first so a partial format cannot
                    // subsequently open as a blank single-owner namespace.
                    for (auto& io : nvme.owners) {
                        nvme.admin->service();
                        Engine empty(*io, 1, true, cfg.format);
                    }
                }
                if (sched_setaffinity(0, sizeof(allowed), &allowed))
                    throw std::runtime_error("restore reactor affinity");
            }
#endif
            std::vector<std::jthread> threads;
            try {
                for (size_t i = 0; i < cfg.shards; ++i) {
                    threads.emplace_back([&, i] {
                        try {
                            Server shard{cfg, &peers, i, &peers.inboxes[i]};
                            shard.requests = requests;
#ifdef TOWER_GAP_CLOCK
                            shard.poll_gaps = &gaps.samples()[i];
                            if (!resources.samples().empty())
                                shard.gap_cpu = &resources.samples()[i];
#endif
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
                            shard.sockets = sockets;
#endif
#ifdef TOWER_SCRATCH
                            shard.reply_tcp = reply_tcp;
                            shard.publications = publications;
#endif
#ifdef __linux__
                            shard.watch_buffer = watches.slice(i);
                            shard.watch_timeline = watches.timeline(i);
                            shard.watch_publications = watches.publications(i);
#endif
#ifdef TOWER_SERVER_TLS
                            shard.tls_context = tls_context;
                            shard.admission = admission;
#ifdef __linux__
                            shard.handshakes = handshakes;
#endif
#endif
#ifdef TOWER_SPDK
                            if (nvme.admin)
                                shard.device = std::move(nvme.owners[i]);
#endif
                            shard.loop(listener);
#ifdef TOWER_SPDK
                            if (nvme.admin) {
                                // Free qpairs serially after every owner exits.
                                shard.reactor.reset();
                                shard.engine.reset();
                                nvme.owners[i] = std::move(shard.device);
                                --running;
                            }
#endif
                        } catch (const std::exception& e) {
                            std::cerr << "reactor fenced: " << e.what() << std::endl;
                            std::_Exit(2);
                        }
                    });
                }
#ifdef TOWER_SPDK
                // Exactly one TCP admin poller, including during parallel
                // recovery, startup barriers and the final shutdown drain.
                if (nvme.admin) {
                    pin(0);
                    while (running) {
                        nvme.admin->service();
                        std::this_thread::sleep_for(milliseconds(20));
                    }
                }
#endif
            } catch (const std::exception& e) {
                // This thread also services every controller after startup.
                std::cerr << "reactor group fenced: " << e.what() << std::endl;
                std::_Exit(2);
            } catch (...) {
                // A partially started group cannot cross the startup barrier.
                std::_Exit(2);
            }
            threads.clear();
        } else {
            loop(listener, wake[0], wake[1]);
        }
        close(listener);
        if (requests && !cfg.request_watch_fd)
            requests->dump(std::cout);
    }
    void start_reactor() {
        if (!device) {
            device = open_shard(cfg, owner);
            if (cfg.descriptor_fua)
                device->enable_descriptor_fua();
        }
        if (cfg.read_only())
            device->prohibit_writes();
        const auto replay_start = steady_clock::now();
        if (cfg.replay_depth > 1)
            device->configure_replay(cfg.replay_depth);
        engine = std::make_unique<Engine>(
            *device, cfg.keys, device->created || (!group && cfg.file.empty() && cfg.initialize),
            cfg.format, device->set_identity.empty()
                            ? std::nullopt
                            : std::optional{Engine::ReplayOwner{owner, cfg.shards}}, cfg.ring_index,
            cfg.reclaim_headroom, cfg.trim_prefix);
        if (cfg.replay_depth > 1)
            device->configure_replay(1);
        device->replay_stats.ns = duration_cast<nanoseconds>(steady_clock::now() - replay_start).count();
        if (group)
            inbox->replay_stats = device->replay_stats;
        engine->checkpoint_step(cfg.checkpoint_step_pct);
        if (cfg.expiry_budget)
            engine->enable_expiry_budget(cfg.expiry_budget);
        if (cfg.pack_reclaim)
            engine->enable_reclaim_packing(cfg.pack_reclaim_records, cfg.pack_reclaim_set,
                                           cfg.pack_reclaim_window);
        if (cfg.pack_appends)
            engine->enable_append_packing();
#ifdef TOWER_TRIGGER_TRIAL
        engine->ring_start(cfg.trial_pct(owner));
#else
        if (cfg.ring_start_pct)
            engine->ring_start(cfg.ring_start_pct);
#endif
        if (cfg.reserve_checkpoint)
            engine->reserve_checkpoint();
        if (cfg.defer_mirrors)
            engine->defer_mirrors();
        if (cfg.skip_empty)
            engine->skip_empty_slots();
        if (cfg.trace_progress)
            device->progress_trace = std::make_shared<ProgressTrace>();
        if (cfg.nvme_stats) {
            device->progress_trace = std::make_shared<ProgressTrace>(1);
            auto& stats = device->progress_trace->stats;
            stats = std::make_shared<NvmeStats>(cfg.nvme_poll_stats);
            // Publish once before the group crosses its startup barrier.
            if (group)
                inbox->nvme_stats = stats;
        }
        device->profile_reads = cfg.profile_get;
        const size_t cache_pages = cfg.cache_mib * (1048576 / page);
        if (cfg.overwrite_cache_mib)
            engine->configure_overwrite_cache(cfg.overwrite_cache_mib * 1048576);
        if (cfg.ring_cache)
            engine->configure_ring_cache(cache_pages, cfg.protect_cache);
        else
            device->configure_cache(cache_pages);
        reactor = std::make_unique<Reactor>(*device, *engine, profile.get(), cfg.mode,
                                            cfg.flush_ms, cfg.read_depth, cfg.overlap,
                                            cfg.async_writes, ReactorClock{cfg.trace_reclaim_cpu},
                                            cfg.yield_reads,
                                            SetGroup{cfg.group_sets, cfg.coalesce_sets, cfg.coalesce_mset},
                                            cfg.work_budgets, cfg.async_checkpoint,
                                            cfg.async_probes, cfg.async_appends, cfg.async_reclaim,
                                            cfg.coalesce_reclaim, cfg.pace_groups, cfg.async_expiry);
        if (cfg.sector_gets)
            reactor->enable_sector_gets();
        if (cfg.share_gets)
            reactor->enable_shared_gets();
        if (cfg.async_mget)
            reactor->enable_async_mget();
        if (cfg.publish_during_gets)
            reactor->enable_publish_during_gets();
        if (cfg.reclaim_probes)
            reactor->enable_reclaim_probes();
        if (cfg.join_reclaim_set)
            reactor->enable_join_reclaim_set();
        if (cfg.early_probes)
            reactor->enable_early_probes();
        if (cfg.group_probes)
            reactor->enable_group_probes(cfg.defer_follower_probes);
        if (cfg.ttl_probes || cfg.ttl_reclaim)
            reactor->enable_async_ttl_sets(cfg.ttl_probes, cfg.ttl_reclaim);
        if (cfg.reuse_reclaim_reads)
            reactor->enable_reclaim_reuse();
        if (cfg.coalesce_reclaim_reads)
            reactor->enable_coalesced_reclaim_reads();
        if (cfg.wide_reclaim)
            reactor->enable_wide_reclaim();
        if (cfg.reclaim_by_page)
            reactor->enable_reclaim_by_page();
        if (cfg.yield_reclaim)
            reactor->enable_yield_reclaim();
        if (cfg.scale_reclaim)
            reactor->enable_scaled_reclaim();
        if (cfg.pace_reclaim)
            reactor->enable_page_pacing(cfg.reclaim_idle_ms, cfg.reclaim_read_duty_pct, cfg.reclaim_feedback);
        if (cfg.reclaim_duty_pct)
            reactor->set_reclaim_duty(cfg.reclaim_duty_pct);
#ifdef TOWER_CLEANER_SLOTS
        if (cfg.cleaner_group)
            reactor->cleaner_slot.enable(cfg.cleaner_group);
#endif
        if (cfg.reclaim_pause_us)
            reactor->set_reclaim_pause(cfg.reclaim_pause_us);
        if (cfg.resume_gets != ResumeGets::off)
            reactor->enable_resume_gets(cfg.resume_gets);
        if (requests)
            engine->work = requests->profile(owner);
        reactor->requests = requests.get();
        reactor->trace_owner = owner;
    }
    bool attach(int fd) {
        nonblocking(fd);
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
#ifdef TOWER_RX_CLOCK
        if (setsockopt(fd, SOL_SOCKET, SO_TIMESTAMPNS, &one, sizeof(one)))
            throw std::runtime_error("cannot enable receive timestamps");
#endif
#ifdef TOWER_SERVER_TLS
        std::unique_ptr<NativeTls> tls;
        if (tls_context) {
            tls = NativeTls::open(tls_context.get(), fd, *admission);
            if (!tls)
                return false;
        }
#ifdef __linux__
        if (handshakes) {
            handshakes->submit(fd, owner, std::move(tls));
            ++negotiating;
        } else
#endif
            clients.try_emplace(fd).first->second.tls = std::move(tls);
#else
        clients.try_emplace(fd);
#endif
        if (inbox)
            ++inbox->accepted;
        return true;
    }
    void loop(int listener, int read_fd = -1, int write_fd = -1) {
        int wake[] = {read_fd, write_fd};
        if (inbox) {
            wake[0] = inbox->event[0];
            if (auto p = std::getenv("TOWER_PASSWORD"))
                password = p;
        }
        if (cfg.reactor) {
            pin(owner);
            start_reactor();
        } else {
            for (size_t i = 0; i < cfg.shards; ++i)
                workers.emplace_back(std::make_unique<Worker>(cfg, i, wake[1]));
        }
        if (group) {
            if (cfg.reply_slots)
                slot_deliveries.reserve(Inbox::limit);
#ifdef __linux__
            inbox->cpu = sched_getcpu();
            if (inbox->cpu < 0)
                throw std::runtime_error("get reactor CPU");
#endif
            snapshot();
            group->fence.arrive_and_wait();
        }
        if (!owner) {
            if (listen(listener, 128))
                throw std::runtime_error("listen failed");
            std::cout << "TowerDB ready "
                      << (cfg.mtls_bind.empty() ? "127.0.0.1" : "mtls://" + cfg.mtls_bind)
                      << ":" << cfg.port << " shards=" << cfg.shards
                      << std::endl;
        }
        if (group)
            group->fence.arrive_and_wait();
        std::optional<OwnerWatch> watch;
        if (watch_buffer) {
#ifdef TOWER_POLL_STEPS
            watch.emplace(watch_buffer, watch_timeline, 250'000);
#else
            watch.emplace(watch_buffer, watch_timeline);
#endif
            if (watch_publications)
                watch->record_publications(*watch_publications);
            if (watch_timeline && cfg.request_watch_fd && cfg.async_reclaim) {
#ifdef TOWER_SCRATCH
                watch->enable_slices(scratch::region.slot >= 34);
                if (!publications.empty())
                    watch->record_publications(publications[owner]);
#else
                watch->enable_slices();
#endif
                reactor->slice_watch = &*watch;
            }
            if (cfg.file.empty()) {
                device->progress_trace = std::make_shared<ProgressTrace>(1);
                device->progress_trace->owner_watch = &*watch;
            }
        }
        auto poll_until = steady_clock::time_point::min();
        if (cfg.poll_us && !reactor)
            pin(cfg.shards);
        const bool time_pass = reactor && profile;
        const bool trace_pass = cfg.trace_pass != ReplyPass::disabled;
        std::optional<steady_clock::time_point> previous_poll;
        std::optional<steady_clock::time_point> poll_return;
        uint64_t cpu_at_return = 0;
        // A pending NVMe command may keep the owner polling for many turns.
        // Keep one descriptor array per owner and rebuild its contents each
        // time so neither stale events nor closed sockets survive a turn.
        std::vector<pollfd> fds;
        fds.reserve(3 + ReactorGroup::max_clients);
        auto* work = cfg.trace_work ? engine->work : nullptr;
        while (!stopping) {
            steady_clock::time_point started, before_poll, after_poll;
            if (time_pass)
                started = steady_clock::now();
            if (watch)
                watch->mark('S'); // prior socket service through this turn
            if (reactor)
                reactor->advance();
            if (watch)
                watch->mark('A');
            const bool accepting = !cfg.rotate_accept ||
                                   group->accept_turn.load(std::memory_order_acquire) == owner;
            fds.clear();
            fds.push_back({accepting ? listener : -1, POLLIN, 0});
            fds.push_back({wake[0], POLLIN, 0});
#if defined(TOWER_SERVER_TLS) && defined(__linux__)
            if (negotiating)
                fds.push_back({handshakes->event(owner), POLLIN, 0});
#endif
            const auto first_client = fds.size();
            std::optional<ReplyTurn> measurement;
            size_t initial_depth = 0;
            if (inbox) {
                WorkProfile::Scope servicing(work, WorkProfile::inbox);
                snapshot();
                if (trace_pass)
                    initial_depth = inbox->depth.load(std::memory_order_relaxed);
                receive(16);
                if (trace_pass) {
                    auto& turn = measurement.emplace();
                    auto begin = steady_clock::now();
                    if (cfg.check_replies())
                        send_ready_replies<true>(&turn);
                    turn.pass_ns = ReplyTurn::ns(steady_clock::now() - begin);
                } else if (cfg.early_replies)
                    send_ready_replies<false>(nullptr);
            }
            bool buffered = inbox && inbox->depth;
            for (auto& [fd, c] : clients) {
                short mask = c.input.size() < 65536 && !c.quit && !c.eof ? POLLIN : 0;
                if (!c.output.empty())
                    mask |= POLLOUT;
#ifdef TOWER_SERVER_TLS
                if (c.tls)
                    mask = c.tls->events(mask, buffered);
#endif
                if (c.parse_ready())
                    buffered = true;
                fds.push_back({fd, mask, 0});
            }
            int events;
            if (watch)
                watch->mark('I'); // inbox, routing and poll preparation
            // Bracket both CPU samples with the wall clock. Only the diagnostic
            // run pays for two thread clock reads per poll interval.
            uint64_t cpu_ns = cfg.trace_cpu && poll_return ? ReactorClock::thread_cpu_ns() - cpu_at_return : 0;
            if (time_pass || requests || trace_pass)
                before_poll = steady_clock::now();
            if (poll_return)
                requests->gap(*poll_return, before_poll, owner, cpu_ns);
#ifdef TOWER_GAP_CLOCK
            poll_gaps->before_poll(scratch::stamp(), engine->checkpoints.retired_pages,
                                   engine->ring_stats.relocated);
            if (gap_cpu)
                gap_cpu->finish(*poll_gaps);
#endif
            do {
                bool spin = cfg.poll_us && steady_clock::now() < poll_until;
                auto timeout = reactor ? reactor->timeout_ms() : 100;
                int wait = buffered || spin ? 0 : timeout;
                if (cfg.adaptive_wake && wait && !inbox->arm())
                    wait = 0;
#ifdef TOWER_ADMISSION_CLOCK
                previous_start = poll_start;
                previous_end = poll_end;
                wait_ms = wait;
#endif
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
                if (!sockets.empty())
                    poll_start = scratch::stamp();
#endif
                events = poll(fds.data(), fds.size(), wait);
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
                if (!sockets.empty() && events >= 0)
                    poll_end = scratch::stamp();
#endif
                if (events || buffered || !spin || (reactor && timeout == 0))
                    break;
                if (cfg.adaptive_wake && inbox->notified())
                    break;
            } while (!stopping);
#ifdef TOWER_GAP_CLOCK
            poll_gaps->returned = gap_cpu ? gap_cpu->start(scratch::stamp()) : scratch::stamp();
#endif
            if (watch)
                watch->mark('P'); // includes intentional waiting
            if (time_pass || requests || trace_pass)
                after_poll = steady_clock::now();
            if (measurement) {
                auto gap = previous_poll ? ReplyTurn::ns(before_poll - *previous_poll) : 0;
                inbox->reply_log.record(*measurement, gap, initial_depth);
                previous_poll = after_poll;
            }
            if (cfg.trace_cpu)
                cpu_at_return = ReactorClock::thread_cpu_ns();
            if (requests)
                poll_return = after_poll;
            if (work)
                work->begin(after_poll);
            WorkProfile::Scope io(work, WorkProfile::sockets);
            if (events < 0) {
                if (errno == EINTR)
                    continue;
                throw std::runtime_error("poll failed");
            }
            // EINTR leaves the state intact. An outstanding arm forces a
            // nonblocking retry, so no reply is consumed without service().
            bool notified = cfg.adaptive_wake && inbox->finish_poll();
            if (cfg.poll_gets_before_service && reactor->poll_gets_before_service() && inbox) {
                // Forward newly ready GET replies without accepting a second
                // batch of commands. Local outputs are serviced below.
                snapshot();
                deliver();
            }
            if (cfg.poll_us && (events > 0 || notified))
                poll_until = steady_clock::now() + microseconds(cfg.poll_us);
            if (fds[1].revents & POLLIN) {
                char buf[512];
                while (read(wake[0], buf, sizeof(buf)) > 0) {
                }
            }
#if defined(TOWER_SERVER_TLS) && defined(__linux__)
            // One return per turn bounds the cost of a burst. The worker
            // owns the fd until collection, even on failure or shutdown.
            if (negotiating && (fds[2].revents & POLLIN)) {
                auto job = handshakes->collect(owner);
                --negotiating;
                if (job->ready) {
                    clients.try_emplace(job->fd).first->second.tls = std::move(job->tls);
                    job->fd = -1;
                } else if (group)
                    --group->connected;
            }
#endif
            if (fds[0].revents & POLLIN) {
                int fd = accept(listener, nullptr, nullptr);
                if (fd >= 0) {
                    if (group ? !group->admit() : clients.size() + negotiating >= ReactorGroup::max_clients)
                        close(fd);
                    else if (!attach(fd)) {
                        close(fd);
                        if (group)
                            --group->connected;
                    }
                    if (cfg.rotate_accept)
                        group->rotate(owner);
                }
            }
            for (size_t i = first_client; i < fds.size(); ++i) {
                auto fd = fds[i].fd;
                if (!service(fd, clients.at(fd), fds[i].revents))
                    drop_client(fd);
            }
            if (time_pass)
                reactor->timing.active.add((before_poll - started) +
                                           (steady_clock::now() - after_poll));
        }
        if (group) {
            // No producer can enqueue after the fence. Drain all previously
            // accepted requests before the last commit and before pipes close.
            group->fence.arrive_and_wait();
            reactor->shutdown();
            snapshot();
            deliver();
            receive(Inbox::limit);
        }
        if (reactor)
            reactor->shutdown();
        if (group) {
            snapshot();
            deliver();
            if (inbox->depth || inbox->inflight || !deliveries.empty() || !slot_deliveries.empty())
                throw std::logic_error("incomplete reactor drain");
        }
        if (watch && device->progress_trace)
            device->progress_trace.reset();
        if (reactor && cfg.trace_progress)
            device->progress_trace->dump(std::cout, owner);
        for (auto& [fd, c] : clients)
            close(fd);
        workers.clear();
        if (!reactor) {
            close(wake[0]);
            close(wake[1]);
        }
    }
};
} // namespace
#ifdef TOWER_SEASTAR
#include "seastar_runtime.hpp"
#endif
int main(int argc, char** argv) try {
    signal(SIGPIPE, SIG_IGN);
#ifdef TOWER_SEASTAR
    auto cfg = options(argc, argv);
    return run_seastar(cfg);
#else
    auto shutdown = wait_for_shutdown();
    auto cfg = options(argc, argv);
    Server server{cfg};
    server.run();
#endif
} catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
}
