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
#include "cluster_coord.hpp"
#include "reactor.hpp"
#include "reactor_group.hpp"
#include "repl_watermark.hpp"
#include "server_config.hpp"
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
#include <set>
#include <list>
#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <random>

using namespace tower;
using namespace std::chrono;
namespace {
std::atomic<bool> stopping = false;
std::atomic<bool> reload_tls_requested = false;
#ifndef TOWER_SEASTAR
// Block before creating any workers. Even a lock-free atomic store inside
// an asynchronous handler can re-enter a sanitizer runtime lock.
std::jthread wait_for_shutdown() {
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    sigaddset(&signals, SIGHUP);
    if (int rc = pthread_sigmask(SIG_BLOCK, &signals, nullptr))
        throw std::system_error(rc, std::generic_category(), "block termination signals");
    // A parent shell may have launched the server with SIGINT ignored.
    signal(SIGINT, SIG_DFL);
    signal(SIGTERM, SIG_DFL);
    signal(SIGHUP, SIG_DFL);
    return std::jthread([signals](std::stop_token token) {
        // Startup errors must also release this thread. Keep the wakeup
        // directed at this waiter, including when stop precedes sigwait.
        std::stop_callback wake(token, [self = pthread_self()] { pthread_kill(self, SIGTERM); });
        for (;;) {
            int received = 0;
            int rc;
            do {
                rc = sigwait(&signals, &received);
            } while (rc == EINTR);
            if (rc) {
                std::cerr << "sigwait failed: " << rc << std::endl;
                std::_Exit(2);
            }
            if (received == SIGHUP) {
                reload_tls_requested.store(true, std::memory_order_release);
                continue;
            }
            stopping = true;
            break;
        }
    });
}
#endif
uint64_t now_ms() { return monotonic_wall_ms(); }
#include "server_worker.hpp"
struct Server {
    const Config& cfg;
    ReactorGroup* group = nullptr;
    size_t owner = 0;
    Inbox* inbox = nullptr;
    explicit Server(const Config& c, ReactorGroup* g = nullptr, size_t o = 0, Inbox* in = nullptr)
        : cfg(c), group(g), owner(o), inbox(in) {}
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
    std::shared_ptr<repl::ReplTransport> repl_transport;
    std::shared_ptr<cluster::ClusterCoordinator> cluster_coord;
    std::optional<repl::WatermarkFile> watermark_file;
    uint64_t persisted_wm_epoch = 0;
    uint64_t persisted_wm_lsn = 0;
    uint64_t last_wm_save_ms = 0;
    struct LiveImportState {
        static constexpr size_t kMaxImportBytes = 256ULL << 20; // 256 MiB hard cap
        bool active = false;
        bool ready_to_apply = false;
        uint32_t partition_id = 0;
        int from_node = 0;
        uint64_t epoch = 0;
        uint64_t base_lsn = 0;
        uint64_t last_chunk_ms = 0;
        size_t total_bytes = 0;
        std::vector<std::string> chunks;

        void reset() {
            active = false;
            ready_to_apply = false;
            total_bytes = 0;
            chunks.clear();
            chunks.shrink_to_fit();
        }
    };
    LiveImportState live_import;
    struct OutboundLiveStream {
        uint32_t partition_id = 0;
        uint64_t epoch = 0;
        uint64_t base_lsn = 0;
        repl::LiveExportCursor cursor;
        std::deque<std::string> window;
        size_t window_base = 0;
        size_t next_to_send = 0;
        size_t acked_up_to = 0;
        size_t total_chunks = 0;
        bool eof = false;
        uint64_t last_progress_ms = 0;
    };
    static constexpr size_t kLiveStreamWindow = 8;
    static constexpr size_t kLiveStreamMaxRecords = 256;
    static constexpr size_t kLiveStreamMaxChunkBytes = 256ULL * 1024;
    std::map<int, OutboundLiveStream> outbound_live_streams;
    std::map<int, uint64_t> last_live_export_ms;
    std::map<int, uint64_t> last_delta_catchup_ms;

    void pump_live_stream(int peer_id, uint64_t now) {
        auto it = outbound_live_streams.find(peer_id);
        if (it == outbound_live_streams.end() || !repl_transport)
            return;
        auto& st = it->second;
        auto* rep = reactor ? reactor->repl_replica() : nullptr;
        if (!rep || rep->role() != repl::ReplicaRole::primary ||
            rep->current_epoch() != st.epoch || active_partition_id() != st.partition_id) {
            outbound_live_streams.erase(it);
            return;
        }
        const size_t evict_to = std::min(st.acked_up_to, st.next_to_send);
        while (!st.window.empty() && st.window_base < evict_to) {
            st.window.pop_front();
            ++st.window_base;
        }
        const size_t window_limit = st.acked_up_to + kLiveStreamWindow;
        // Generate at most 1 chunk per event-loop turn so client accepts, INFO,
        // heartbeats, and live_acks are never starved on large datasets.
        if (!st.eof && st.window_base + st.window.size() < window_limit) {
            auto res = rep->next_live_chunk(st.cursor, now, kLiveStreamMaxRecords,
                                            kLiveStreamMaxChunkBytes);
            if (!res.ok) {
                outbound_live_streams.erase(it);
                return;
            }
            st.last_progress_ms = now;
            if (!res.has_chunk) {
                st.eof = true;
                st.total_chunks = st.window_base + st.window.size();
            } else {
                st.window.push_back(std::move(res.encoded_chunk));
                if (res.final_chunk) {
                    st.eof = true;
                    st.total_chunks = st.window_base + st.window.size();
                }
            }
        }
        const size_t avail_end = st.window_base + st.window.size();
        const size_t send_limit = std::min(avail_end, window_limit);
        while (st.next_to_send < send_limit) {
            const size_t idx = st.next_to_send - st.window_base;
            repl_transport->send_live_chunk(peer_id, st.partition_id, st.epoch,
                                            static_cast<uint64_t>(st.next_to_send),
                                            st.window[idx]);
            ++st.next_to_send;
            st.last_progress_ms = now;
        }
        if (st.eof && st.next_to_send == st.total_chunks && st.acked_up_to >= st.total_chunks) {
            repl_transport->send_live_end(peer_id, st.partition_id, st.epoch, st.base_lsn);
            outbound_live_streams.erase(it);
        }
    }
    bool pump_active_live_streams() {
        bool more_work = false;
        if (!outbound_live_streams.empty()) {
            const uint64_t now = now_ms();
            std::vector<int> peers;
            peers.reserve(outbound_live_streams.size());
            for (const auto& [pid, _] : outbound_live_streams)
                peers.push_back(pid);
            for (int pid : peers) {
                pump_live_stream(pid, now);
                auto it = outbound_live_streams.find(pid);
                if (it != outbound_live_streams.end()) {
                    const auto& st = it->second;
                    const size_t window_limit = st.acked_up_to + kLiveStreamWindow;
                    if (!st.eof && st.window_base + st.window.size() < window_limit)
                        more_work = true;
                }
            }
        }
        if (live_import.ready_to_apply && reactor && engine) {
            reactor->drain_for_live_import();
            live_import.ready_to_apply = false;
            live_import.active = false;
            repl::LivePartitionStream stream;
            stream.partition_id = live_import.partition_id;
            stream.epoch = live_import.epoch;
            stream.base_lsn = live_import.base_lsn;
            stream.encoded_chunks = std::move(live_import.chunks);
            const int from_node = live_import.from_node;
            live_import.reset();
            if (auto* rep = reactor->repl_replica()) {
                auto res = repl::import_live_partition(*rep, stream, stream.epoch, now_ms());
                if (res.ok() && res.ack) {
                    maybe_persist_watermark();
                    repl_catchup_needed = false;
                    repl_force_live_catchup = false;
                    if (from_node > 0 && repl_transport)
                        repl_transport->send_ack(from_node, *res.ack);
                    if (cluster_coord)
                        cluster_coord->request_join_isr(active_partition_id());
                }
            }
        }
        return more_work || live_import.ready_to_apply;
    }
    std::vector<int> last_reconciled_isr;
    uint64_t last_g0_lease_until = 0;
    uint64_t last_reconcile_ms = 0;
    uint64_t last_catchup_req_ms = 0;
    bool repl_catchup_needed = false;
    bool repl_force_live_catchup = false;
    int wake_write_fd = -1;
    std::set<int> readonly_clients;
    std::set<int> asking_clients;
    std::map<int, const AclUser*> client_acls;
    struct PendingBackup {
        bool is_import = false;
        bool has_local = false;
        bool done_set = false;
        ReplyTarget local_target;
        std::vector<std::future<std::string>> remotes;
        std::promise<std::string> done;
    };
    std::list<PendingBackup> pending_backups;
    std::map<uint32_t, int> repl_primary_of_part; // backup tracking for catchup requests
    std::vector<repl::ReplInboundEvent> repl_drain_buf;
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
    uint32_t active_partition_id() const noexcept {
        if (reactor && reactor->repl_enabled()) {
            if (const auto* rep = reactor->repl_replica())
                return rep->partition_id();
        }
        return static_cast<uint32_t>(owner);
    }
    size_t shard(View key) const {
        if (cluster_coord) {
            auto snap = cluster_coord->snapshot();
            if (snap && !snap->partitions.empty()) {
                const uint32_t pid = snap->partition_of_key(key);
                if (repl_transport) {
                    const int32_t own = repl_transport->owner_for_partition(pid);
                    if (own >= 0 && static_cast<size_t>(own) < cfg.shards)
                        return static_cast<size_t>(own);
                }
                return pid % cfg.shards;
            }
        }
        return owner_for(key, cfg.shards);
    }
#include "server_info.hpp"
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
    std::string exec_repl_cmd(const Args& a, bool broadcast) {
        if (!reactor || !reactor->repl_enabled())
            return "-ERR replication not enabled\r\n";
        const std::string op = upper(a[0]);
        try {
            if (cfg.repl_node_id > 0 && reactor && reactor->repl_enabled() &&
                op == "TOWER.REPL.CATCHUP") {
                if (a.size() != 3 || !repl_transport)
                    return "-ERR TOWER.REPL.CATCHUP requires <peer_id> <after_lsn> and --repl-listen\r\n";
                const int peer_id = static_cast<int>(number(a[1], 0x7fffffff));
                const uint64_t after_lsn = a[2] == "0" ? 0 : number(a[2], std::numeric_limits<uint64_t>::max());
                const auto* rep = reactor->repl_replica();
                repl_transport->send_catchup_req(peer_id, active_partition_id(),
                                                 rep ? rep->current_epoch() : cfg.repl_epoch,
                                                 after_lsn);
                return "+OK\r\n";
            }
            if (op == "TOWER.REPL.STATS") {
                if (a.size() > 2)
                    return "-ERR wrong number of arguments for 'TOWER.REPL.STATS'\r\n";
                const auto rs = reactor->repl_stats();
                const auto* rep = reactor->repl_replica();
                const bool lease_ok = rep && rep->lease_active(now_ms());
                std::string s;
                auto kv = [&](View k, uint64_t v) {
                    s += std::string(k) + ":" + std::to_string(v) + "\r\n";
                };
                kv("node_id", static_cast<uint64_t>(cfg.repl_node_id));
                kv("owner", owner);
                kv("partition_id", active_partition_id());
                kv("shards", cfg.shards);
                s += std::string("role:") +
                     (rs.role == repl::ReplicaRole::primary ? "primary" : "backup") + "\r\n";
                kv("epoch", rs.current_epoch);
                kv("isr_size", rs.isr_size);
                kv("lease_active", lease_ok ? 1 : 0);
                kv("last_lsn", rs.last_lsn);
                kv("durable_lsn", rs.durable_lsn);
                kv("committed_lsn", rs.committed_lsn);
                kv("batches_sent", rs.batches_sent);
                kv("batches_applied", rs.batches_applied);
                kv("acks_received", rs.acks_received);
                kv("stale_epoch_rejects", rs.stale_epoch_rejects);
                kv("lease_reads", rs.lease_reads);
                kv("lease_read_rejects", rs.lease_read_rejects);
                kv("pending_replies", rs.pending_replies);
                kv("delta_catchups", rs.delta_catchups);
                if (repl_transport) {
                    kv("repl_tls", repl_transport->tls_enabled() ? 1 : 0);
                    kv("transport_sent", repl_transport->frames_sent.load(std::memory_order_relaxed));
                    kv("transport_received", repl_transport->frames_received.load(std::memory_order_relaxed));
                }
                return bulk(s);
            }
            if (op == "TOWER.REPL.RENEW") {
                if (a.size() > 2)
                    return "-ERR wrong number of arguments for 'TOWER.REPL.RENEW'\r\n";
                const uint64_t anchor =
                    a.size() == 2 ? number(a[1], std::numeric_limits<uint64_t>::max()) : now_ms();
                reactor->renew_repl_lease(anchor);
                if (broadcast && group) {
                    Args fwd = {"TOWER.REPL.RENEW", std::to_string(anchor)};
                    if (!broadcast_repl_cmd(fwd))
                        return "-BUSY reactor inbox full\r\n";
                }
                return "+OK\r\n";
            }
            if (op == "TOWER.REPL.PROMOTE") {
                if (a.size() != 3)
                    return "-ERR wrong number of arguments for 'TOWER.REPL.PROMOTE'\r\n";
                const uint64_t epoch = number(a[1], std::numeric_limits<uint64_t>::max());
                const auto isr = parse_node_id_csv(a[2]);
                reactor->promote_repl_primary(epoch, isr);
                if (broadcast && group && !broadcast_repl_cmd(a))
                    return "-BUSY reactor inbox full\r\n";
                return "+OK\r\n";
            }
            if (op == "TOWER.REPL.STEPDOWN") {
                if (a.size() != 2)
                    return "-ERR wrong number of arguments for 'TOWER.REPL.STEPDOWN'\r\n";
                const uint64_t epoch = number(a[1], std::numeric_limits<uint64_t>::max());
                reactor->step_down_repl(epoch);
                if (broadcast && group && !broadcast_repl_cmd(a))
                    return "-BUSY reactor inbox full\r\n";
                return "+OK\r\n";
            }
            return "-ERR unknown TOWER.REPL subcommand\r\n";
        } catch (const std::exception& e) {
            return std::string("-ERR ") + e.what() + "\r\n";
        }
    }
    bool broadcast_repl_cmd(const Args& cmd) {
        if (!group)
            return true;
        bool ok = true;
        for (size_t i = 0; i < cfg.shards; ++i) {
            if (i == owner)
                continue;
            auto& dest = group->inboxes[i];
            if (cfg.reply_slots) {
                auto slot = std::make_shared<ReplySlot>(owner);
                if (!dest.post_slot(slot, cmd, false, false))
                    ok = false;
            } else {
                auto fut = dest.post(owner, cmd, false, false);
                if (!fut.valid())
                    ok = false;
            }
        }
        return ok;
    }
    void maybe_persist_watermark(bool force = false) {
        if (!watermark_file || !reactor || !reactor->repl_enabled())
            return;
        const auto* rep = reactor->repl_replica();
        if (!rep)
            return;
        const uint64_t ep = rep->current_epoch();
        const uint64_t lsn = rep->durable_lsn();
        if (ep == persisted_wm_epoch && lsn == persisted_wm_lsn)
            return;
        const uint64_t now = now_ms();
        if (!force && ep == persisted_wm_epoch && last_wm_save_ms != 0 &&
            now < last_wm_save_ms + 250)
            return;
        if (watermark_file->save(active_partition_id(), ep, lsn)) {
            persisted_wm_epoch = ep;
            persisted_wm_lsn = lsn;
            last_wm_save_ms = now;
        }
    }
    void reconcile_cluster_state() {
        if (!cluster_coord || !reactor || !reactor->repl_enabled())
            return;
        const uint64_t now = now_ms();
        if (last_reconcile_ms != 0 && now < last_reconcile_ms + 25)
            return;
        last_reconcile_ms = now;
        auto snap = cluster_coord->snapshot();
        if (!snap || snap->partitions.empty())
            return;
        auto* rep = reactor->repl_replica();
        if (!rep)
            return;
        uint32_t pid = static_cast<uint32_t>(owner);
        if (repl_transport && snap->partitions.size() > cfg.shards) {
            // Decoupled mode: bind only partitions assigned to this node onto free local shards.
            const int32_t cur_pid = repl_transport->partition_for_owner(owner);
            if (cur_pid >= 0 && static_cast<size_t>(cur_pid) < snap->partitions.size()) {
                const auto& cur_p = snap->partitions[static_cast<size_t>(cur_pid)];
                const bool still_member =
                    std::find(cur_p.replicas.begin(), cur_p.replicas.end(), cfg.repl_node_id) !=
                    cur_p.replicas.end();
                if (!still_member) {
                    if (rep->role() == repl::ReplicaRole::primary)
                        reactor->step_down_repl(cur_p.epoch);
                    repl_transport->release_partition_owner(static_cast<uint32_t>(cur_pid), owner);
                }
            }
            for (size_t pi = 0; pi < snap->partitions.size(); ++pi) {
                const auto& part = snap->partitions[pi];
                if (std::find(part.replicas.begin(), part.replicas.end(), cfg.repl_node_id) !=
                    part.replicas.end()) {
                    (void)repl_transport->ensure_partition_owner(static_cast<uint32_t>(pi));
                }
            }
            const int32_t my_pid = repl_transport->partition_for_owner(owner);
            if (my_pid < 0 || static_cast<size_t>(my_pid) >= snap->partitions.size()) {
                if (rep->role() == repl::ReplicaRole::primary)
                    reactor->step_down_repl(rep->current_epoch());
                return;
            }
            pid = static_cast<uint32_t>(my_pid);
            if (rep->partition_id() != pid) {
                rep->set_partition_id(pid);
                last_g0_lease_until = 0;
                last_reconciled_isr.clear();
                repl_catchup_needed = true;
                repl_force_live_catchup = true;
                last_catchup_req_ms = 0;
            }
        } else if (owner >= snap->partitions.size()) {
            return;
        }
        const auto& p = snap->partitions[pid];
        // Ignore stale Group 0 snapshots if a higher-epoch peer batch already
        // fenced/stepped down this replica (e.g. during an asymmetric partition).
        if (p.epoch < rep->current_epoch())
            return;
        if (p.primary_node == cfg.repl_node_id) {
            if (rep->role() != repl::ReplicaRole::primary || rep->current_epoch() < p.epoch) {
                reactor->promote_repl_primary(p.epoch, p.isr);
                last_reconciled_isr = p.isr;
                last_g0_lease_until = p.lease_until_ms;
                repl_catchup_needed = false;
                repl_force_live_catchup = false;
                maybe_persist_watermark();
            } else {
                if (p.isr != last_reconciled_isr) {
                    reactor->promote_repl_primary(rep->current_epoch(), p.isr);
                    last_reconciled_isr = p.isr;
                }
                if (p.lease_until_ms > last_g0_lease_until) {
                    last_g0_lease_until = p.lease_until_ms;
                    reactor->renew_repl_lease(now);
                }
            }
        } else {
            if (rep->role() == repl::ReplicaRole::primary || rep->current_epoch() < p.epoch) {
                const bool was_primary = (rep->role() == repl::ReplicaRole::primary);
                reactor->step_down_repl(p.epoch);
                last_g0_lease_until = 0;
                last_reconciled_isr.clear();
                repl_catchup_needed = true;
                if (was_primary)
                    repl_force_live_catchup = true;
                last_catchup_req_ms = 0;
                maybe_persist_watermark();
            }
            const bool in_replicas =
                std::find(p.replicas.begin(), p.replicas.end(), cfg.repl_node_id) !=
                p.replicas.end();
            const bool in_isr =
                std::find(p.isr.begin(), p.isr.end(), cfg.repl_node_id) != p.isr.end();
            if (in_replicas && (repl_catchup_needed || !in_isr) && p.primary_node > 0 &&
                p.primary_node != cfg.repl_node_id && repl_transport) {
                // Don't spam catchup_req while a TWRLIVE1 import is actively receiving chunks.
                const bool import_in_progress =
                    live_import.active && now < live_import.last_chunk_ms + 5000;
                if (!import_in_progress &&
                    (last_catchup_req_ms == 0 || now >= last_catchup_req_ms + 200)) {
                    last_catchup_req_ms = now;
                    const uint64_t after_lsn = repl_force_live_catchup ? 0 : rep->last_lsn();
                    repl_transport->send_catchup_req(p.primary_node, pid,
                                                     rep->current_epoch(), after_lsn);
                }
            }
        }
    }
    void drain_repl_inbound() {
        if (!repl_transport || !reactor || !reactor->repl_enabled())
            return;
        repl_drain_buf.clear();
        if (!repl_transport->queue(owner).drain(repl_drain_buf, 128))
            return;
        bool applied_batch = false;
        int deferred_durable_from = 0;
        for (size_t idx = 0; idx < repl_drain_buf.size(); ++idx) {
            const auto& ev = repl_drain_buf[idx];
            switch (ev.type) {
            case repl::ReplWireType::batch: {
                const bool was_primary =
                    reactor->repl_replica() &&
                    reactor->repl_replica()->role() == repl::ReplicaRole::primary;
                const bool next_is_same_batch =
                    (idx + 1 < repl_drain_buf.size() &&
                     repl_drain_buf[idx + 1].type == repl::ReplWireType::batch &&
                     repl_drain_buf[idx + 1].from_node == ev.from_node &&
                     repl_drain_buf[idx + 1].partition_id == ev.partition_id);
                auto res = reactor->apply_repl_batch(ev.payload, next_is_same_batch);
                if (res.ok() && res.ack && ev.from_node > 0) {
                    applied_batch = true;
                    repl_primary_of_part[ev.partition_id] = ev.from_node;
                    if (next_is_same_batch) {
                        deferred_durable_from = ev.from_node;
                    } else if (deferred_durable_from == ev.from_node) {
                        auto cum_ack = reactor->flush_deferred_repl_backup();
                        deferred_durable_from = 0;
                        repl_transport->send_ack(ev.from_node, cum_ack);
                    } else {
                        repl_transport->send_ack(ev.from_node, *res.ack);
                    }
                } else {
                    if (deferred_durable_from > 0) {
                        auto cum_ack = reactor->flush_deferred_repl_backup();
                        repl_transport->send_ack(deferred_durable_from, cum_ack);
                        deferred_durable_from = 0;
                    }
                    if (was_primary) {
                        repl_catchup_needed = true;
                        repl_force_live_catchup = true;
                    }
                    if (res.status == repl::ApplyStatus::out_of_order_lsn && ev.from_node > 0) {
                        const uint64_t now = now_ms();
                        if (last_catchup_req_ms == 0 || now >= last_catchup_req_ms + 200) {
                            last_catchup_req_ms = now;
                            const auto* rep = reactor->repl_replica();
                            if (rep) {
                                const uint64_t after_lsn =
                                    repl_force_live_catchup ? 0 : rep->last_lsn();
                                repl_transport->send_catchup_req(ev.from_node, ev.partition_id,
                                                                 rep->current_epoch(), after_lsn);
                            }
                        }
                    }
                }
                break;
            }
            case repl::ReplWireType::ack: {
                if (auto ack = repl::Ack::try_decode(ev.payload)) {
                    const auto* rep = reactor->repl_replica();
                    if (rep && rep->role() == repl::ReplicaRole::primary) {
                        (void)reactor->on_repl_ack(*ack);
                    } else if (rep && ack->epoch == rep->current_epoch() &&
                               ack->lsn == rep->last_lsn()) {
                        repl_catchup_needed = false;
                        if (cluster_coord) {
                            const uint32_t my_pid = active_partition_id();
                            auto snap = cluster_coord->snapshot();
                            if (snap && my_pid < snap->partitions.size()) {
                                const auto& p = snap->partitions[my_pid];
                                const bool in_rep =
                                    std::find(p.replicas.begin(), p.replicas.end(),
                                              cfg.repl_node_id) != p.replicas.end();
                                const bool in_isr =
                                    std::find(p.isr.begin(), p.isr.end(), cfg.repl_node_id) !=
                                    p.isr.end();
                                if (in_rep && !in_isr)
                                    cluster_coord->request_join_isr(my_pid);
                            }
                        }
                    }
                }
                break;
            }
            case repl::ReplWireType::catchup_req: {
                if (ev.from_node <= 0)
                    break;
                auto* rep = reactor->repl_replica();
                if (!rep || rep->role() != repl::ReplicaRole::primary)
                    break;
                const bool force_live = (ev.after_lsn == 0);
                auto slice = force_live
                                 ? repl::ReplTailLog::Slice{repl::TailStatus::truncated, 0,
                                                            rep->last_lsn(), {}}
                                 : reactor->catchup_repl_tail(ev.after_lsn);
                if (slice.status == repl::TailStatus::ok) {
                    if (slice.frames.empty()) {
                        repl_transport->send_ack(
                            ev.from_node,
                            repl::Ack{cfg.repl_node_id, rep->current_epoch(), rep->last_lsn(), true,
                                      active_partition_id()});
                    } else {
                        const uint64_t now = now_ms();
                        auto& last = last_delta_catchup_ms[ev.from_node];
                        if (last != 0 && now < last + 150)
                            break;
                        last = now;
                        constexpr size_t kMaxDeltaCatchupBurst = 64;
                        const size_t n = std::min(slice.frames.size(), kMaxDeltaCatchupBurst);
                        for (size_t i = 0; i < n; ++i)
                            repl_transport->send_batch_to(ev.from_node, slice.frames[i]);
                    }
                } else {
                    if (!engine->can_visit_committed())
                        break;
                    const uint64_t now = now_ms();
                    // If a paced TWRLIVE1 stream is already in flight to this peer, re-pump it
                    // instead of re-exporting and overflowing ReplTransport's kMaxBuf.
                    if (auto sit = outbound_live_streams.find(ev.from_node);
                        sit != outbound_live_streams.end() &&
                        sit->second.epoch == rep->current_epoch() &&
                        now < sit->second.last_progress_ms + 15000) {
                        pump_live_stream(ev.from_node, now);
                        break;
                    }
                    auto& last = last_live_export_ms[ev.from_node];
                    if (last != 0 && now < last + 250)
                        break;
                    last = now;
                    reactor->drain_for_live_import();
                    auto cursor = rep->begin_live_export(now);
                    maybe_persist_watermark();
                    repl_transport->send_live_begin(ev.from_node, cursor.partition_id, cursor.epoch,
                                                    cursor.base_lsn);
                    OutboundLiveStream ols;
                    ols.partition_id = cursor.partition_id;
                    ols.epoch = cursor.epoch;
                    ols.base_lsn = cursor.base_lsn;
                    ols.cursor = std::move(cursor);
                    ols.last_progress_ms = now;
                    outbound_live_streams[ev.from_node] = std::move(ols);
                    pump_live_stream(ev.from_node, now);
                }
                break;
            }
            case repl::ReplWireType::live_begin: {
                live_import.reset();
                live_import.active = true;
                live_import.partition_id = ev.partition_id;
                live_import.from_node = ev.from_node;
                live_import.epoch = ev.epoch;
                live_import.base_lsn = ev.after_lsn;
                live_import.last_chunk_ms = now_ms();
                break;
            }
            case repl::ReplWireType::live_chunk: {
                if (live_import.active && ev.epoch == live_import.epoch &&
                    ev.from_node == live_import.from_node) {
                    live_import.last_chunk_ms = now_ms();
                    if (ev.after_lsn == live_import.chunks.size()) {
                        if (live_import.total_bytes + ev.payload.size() >
                            LiveImportState::kMaxImportBytes) {
                            live_import.reset();
                            break;
                        }
                        live_import.total_bytes += ev.payload.size();
                        live_import.chunks.push_back(ev.payload);
                    }
                    if (ev.from_node > 0) {
                        repl_transport->send_live_ack(
                            ev.from_node, ev.partition_id, ev.epoch,
                            static_cast<uint64_t>(live_import.chunks.size()));
                    }
                }
                break;
            }
            case repl::ReplWireType::live_ack: {
                if (ev.from_node > 0) {
                    auto it = outbound_live_streams.find(ev.from_node);
                    if (it != outbound_live_streams.end() && it->second.epoch == ev.epoch &&
                        it->second.partition_id == ev.partition_id) {
                        const size_t acked =
                            std::min(static_cast<size_t>(ev.after_lsn), it->second.next_to_send);
                        if (acked > it->second.acked_up_to) {
                            it->second.acked_up_to = acked;
                            it->second.last_progress_ms = now_ms();
                        }
                        pump_live_stream(ev.from_node, now_ms());
                    }
                }
                break;
            }
            case repl::ReplWireType::live_end: {
                if (live_import.active && ev.epoch == live_import.epoch &&
                    ev.after_lsn == live_import.base_lsn &&
                    ev.from_node == live_import.from_node) {
                    live_import.partition_id = ev.partition_id;
                    live_import.ready_to_apply = true;
                }
                break;
            }
            case repl::ReplWireType::hello:
                break;
            }
        }
        if (deferred_durable_from > 0) {
            auto cum_ack = reactor->flush_deferred_repl_backup();
            repl_transport->send_ack(deferred_durable_from, cum_ack);
        }
        if (applied_batch && cluster_coord) {
            repl_catchup_needed = false;
            const uint32_t my_pid = active_partition_id();
            auto snap = cluster_coord->snapshot();
            if (snap && my_pid < snap->partitions.size()) {
                const auto& p = snap->partitions[my_pid];
                const bool in_rep =
                    std::find(p.replicas.begin(), p.replicas.end(), cfg.repl_node_id) !=
                    p.replicas.end();
                const bool in_isr =
                    std::find(p.isr.begin(), p.isr.end(), cfg.repl_node_id) != p.isr.end();
                if (in_rep && !in_isr)
                    cluster_coord->request_join_isr(my_pid);
            }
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
            bool accepted = false;
            if (cfg.repl_node_id > 0 && reactor && reactor->repl_enabled() &&
                !job->args.empty() && job->args[0] == "TOWER.REPL.RO" && job->args.size() >= 2) {
                Args ro_cmd(job->args.begin() + 1, job->args.end());
                const bool ro_resp3 = job->resp3;
                accepted = reactor->dispatch(
                    target, ro_cmd, ro_resp3, false, [this, cmd = ro_cmd, ro_resp3] {
                        return execute(*engine, cmd, now_ms(), ro_resp3,
                                       cfg.namespaces.empty() ? nullptr : &cfg.namespaces);
                    });
            } else if (reactor && !job->args.empty() && job->args[0] == "TOWER.BACKUP.EXPORT_SHARD") {
                accepted = reactor->dispatch(target, job->args, false, false,
                                             [this] { return exec_local_backup_export(false); });
            } else if (reactor && !job->args.empty() && job->args[0] == "TOWER.BACKUP.IMPORT_SHARD" &&
                       job->args.size() == 2) {
                std::string frame = job->args[1];
                accepted = reactor->dispatch(target, job->args, false, false,
                                             [this, frame = std::move(frame)] {
                                                 return exec_local_backup_import(frame);
                                             });
            } else if (reactor && !job->args.empty() && job->args[0] == "TOWER.SLOT.EXPORT_SHARD" &&
                       (job->args.size() == 3 || job->args.size() == 4)) {
                uint16_t slo = 0, shi = 0;
                std::optional<uint32_t> fpid;
                if (!parse_slot_range_args(job->args, slo, shi, fpid)) {
                    target.append("-ERR invalid slot range\r\n");
                    accepted = true;
                } else {
                    accepted = reactor->dispatch(target, job->args, false, false,
                                                 [this, slo, shi, fpid] {
                                                     return exec_local_slot_export(slo, shi, fpid, false);
                                                 });
                }
            } else if (reactor && !job->args.empty() && job->args[0] == "TOWER.SLOT.PRUNE_SHARD" &&
                       (job->args.size() == 3 || job->args.size() == 4)) {
                uint16_t slo = 0, shi = 0;
                std::optional<uint32_t> fpid;
                if (!parse_slot_range_args(job->args, slo, shi, fpid)) {
                    target.append("-ERR invalid slot range\r\n");
                    accepted = true;
                } else {
                    accepted = reactor->dispatch(target, job->args, false, false,
                                                 [this, slo, shi, fpid] {
                                                     return exec_local_slot_prune(slo, shi, fpid);
                                                 });
                }
            } else if (cfg.repl_node_id > 0 && reactor && reactor->repl_enabled() &&
                !job->args.empty() && upper(job->args[0]).starts_with("TOWER.REPL.")) {
                Args cmd = job->args;
                accepted = reactor->dispatch(target, job->args, job->resp3, false,
                                             [this, cmd = std::move(cmd)] {
                                                 return exec_repl_cmd(cmd, false);
                                             });
            } else {
                accepted = reactor->dispatch(target, job->args, job->resp3, job->get);
            }
            if (!accepted) {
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
    static std::vector<std::string> export_engine_backup_frames(Engine& eng, uint32_t partition_id,
                                                                uint64_t epoch, uint64_t now) {
        while (eng.copying())
            eng.maintain(now, 64);
        eng.commit();

        constexpr size_t kMaxChunkBytes = 48 * 1024;
        constexpr size_t kMaxChunkRecords = 512;
        std::vector<std::string> frames;
        repl::LivePartitionChunk current;
        current.partition_id = partition_id;
        current.epoch = epoch ? epoch : 1;
        current.base_lsn = 0;
        current.chunk_index = 0;
        current.final_chunk = false;
        size_t est_bytes = repl::LivePartitionChunk::min_encoded_bytes;

        eng.visit([&](const Record& r) {
            if (r.deleted || (r.expires && r.expires <= now))
                return;
            const size_t rec_bytes = 14 + r.key.size() + r.value.size();
            if (!current.records.empty() &&
                (current.records.size() >= kMaxChunkRecords || est_bytes + rec_bytes > kMaxChunkBytes)) {
                frames.push_back(current.encode());
                current.records.clear();
                ++current.chunk_index;
                est_bytes = repl::LivePartitionChunk::min_encoded_bytes;
            }
            current.records.push_back(r);
            est_bytes += rec_bytes;
        });

        current.final_chunk = true;
        frames.push_back(current.encode());
        return frames;
    }
    static std::string pack_backup_frames_internal(const std::vector<std::string>& frames) {
        std::string out;
        auto append_u32 = [&](uint32_t v) {
            for (int i = 0; i < 4; ++i)
                out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
        };
        append_u32(static_cast<uint32_t>(frames.size()));
        for (const auto& f : frames) {
            append_u32(static_cast<uint32_t>(f.size()));
            out.append(f);
        }
        return out;
    }
    static bool unpack_backup_frames_internal(View blob, std::vector<std::string>& out) {
        if (blob.size() < 4)
            return false;
        auto take_u32 = [&]() -> uint32_t {
            uint32_t v = 0;
            for (int i = 0; i < 4; ++i)
                v |= static_cast<uint32_t>(static_cast<unsigned char>(blob[i])) << (8 * i);
            blob.remove_prefix(4);
            return v;
        };
        const uint32_t n = take_u32();
        for (uint32_t i = 0; i < n; ++i) {
            if (blob.size() < 4)
                return false;
            const uint32_t len = take_u32();
            if (blob.size() < len)
                return false;
            out.emplace_back(blob.substr(0, len));
            blob.remove_prefix(len);
        }
        return blob.empty();
    }
    static std::string encode_backup_resp_array(const std::vector<std::string>& frames) {
        std::string out = "*" + std::to_string(frames.size()) + "\r\n";
        for (const auto& f : frames)
            out += bulk(f);
        return out;
    }
    std::string exec_local_backup_export(bool as_resp) {
        try {
            uint64_t ep = 1;
            if (reactor && reactor->repl_enabled() && reactor->repl_replica())
                ep = std::max<uint64_t>(1, reactor->repl_replica()->current_epoch());
            auto frames = export_engine_backup_frames(*engine, active_partition_id(), ep, now_ms());
            return as_resp ? encode_backup_resp_array(frames) : pack_backup_frames_internal(frames);
        } catch (const std::exception& e) {
            return std::string("-ERR ") + e.what() + "\r\n";
        }
    }
    static bool parse_slot_range_args(const Args& a, uint16_t& slot_lo, uint16_t& slot_hi,
                                      std::optional<uint32_t>& filter_pid) {
        if (a.size() != 3 && a.size() != 4)
            return false;
        auto parse_u32 = [](View s, uint32_t& out) {
            if (s.empty())
                return false;
            uint32_t v = 0;
            auto r = std::from_chars(s.data(), s.data() + s.size(), v);
            if (r.ec != std::errc{} || r.ptr != s.data() + s.size())
                return false;
            out = v;
            return true;
        };
        uint32_t lo = 0, hi = 0;
        if (!parse_u32(a[1], lo) || !parse_u32(a[2], hi))
            return false;
        if (lo > hi || hi >= cluster::redis_cluster_slots)
            return false;
        slot_lo = static_cast<uint16_t>(lo);
        slot_hi = static_cast<uint16_t>(hi);
        filter_pid.reset();
        if (a.size() == 4) {
            uint32_t pid = 0;
            if (!parse_u32(a[3], pid))
                return false;
            filter_pid = pid;
        }
        return true;
    }
    static std::vector<std::string> export_engine_slot_frames(Engine& eng, uint32_t partition_id,
                                                              uint64_t epoch, uint64_t now,
                                                              uint16_t slot_lo, uint16_t slot_hi) {
        while (eng.copying())
            eng.maintain(now, 64);
        eng.commit();

        constexpr size_t kMaxChunkBytes = 48 * 1024;
        constexpr size_t kMaxChunkRecords = 512;
        std::vector<std::string> frames;
        repl::LivePartitionChunk current;
        current.partition_id = partition_id;
        current.epoch = epoch ? epoch : 1;
        current.base_lsn = 0;
        current.chunk_index = 0;
        current.final_chunk = false;
        size_t est_bytes = repl::LivePartitionChunk::min_encoded_bytes;

        eng.visit([&](const Record& r) {
            if (r.deleted || (r.expires && r.expires <= now))
                return;
            const uint16_t slot = cluster::slot_of(r.key, cluster::SlotScheme::crc16_16384);
            if (slot < slot_lo || slot > slot_hi)
                return;
            const size_t rec_bytes = 14 + r.key.size() + r.value.size();
            if (!current.records.empty() &&
                (current.records.size() >= kMaxChunkRecords || est_bytes + rec_bytes > kMaxChunkBytes)) {
                frames.push_back(current.encode());
                current.records.clear();
                ++current.chunk_index;
                est_bytes = repl::LivePartitionChunk::min_encoded_bytes;
            }
            current.records.push_back(r);
            est_bytes += rec_bytes;
        });

        if (!current.records.empty()) {
            current.final_chunk = true;
            frames.push_back(current.encode());
        }
        return frames;
    }
    std::string exec_local_slot_export(uint16_t slot_lo, uint16_t slot_hi,
                                       std::optional<uint32_t> filter_pid, bool as_resp) {
        try {
            if (filter_pid && active_partition_id() != *filter_pid) {
                std::vector<std::string> empty;
                return as_resp ? encode_backup_resp_array(empty) : pack_backup_frames_internal(empty);
            }
            uint64_t ep = 1;
            if (reactor && reactor->repl_enabled() && reactor->repl_replica())
                ep = std::max<uint64_t>(1, reactor->repl_replica()->current_epoch());
            auto frames = export_engine_slot_frames(*engine, active_partition_id(), ep, now_ms(),
                                                    slot_lo, slot_hi);
            return as_resp ? encode_backup_resp_array(frames) : pack_backup_frames_internal(frames);
        } catch (const std::exception& e) {
            return std::string("-ERR ") + e.what() + "\r\n";
        }
    }
    std::string exec_local_slot_prune(uint16_t slot_lo, uint16_t slot_hi,
                                      std::optional<uint32_t> filter_pid) {
        try {
            if (filter_pid && active_partition_id() != *filter_pid)
                return integer(0);
            const uint64_t now = now_ms();
            while (engine->copying())
                engine->maintain(now, 64);
            engine->commit();

            std::vector<Record> tombstones;
            engine->visit([&](const Record& r) {
                if (r.deleted || (r.expires && r.expires <= now))
                    return;
                const uint16_t slot = cluster::slot_of(r.key, cluster::SlotScheme::crc16_16384);
                if (slot >= slot_lo && slot <= slot_hi)
                    tombstones.push_back(Record{r.key, {}, 0, true});
            });

            const int64_t pruned = static_cast<int64_t>(tombstones.size());
            constexpr size_t kApplyChunk = 32;
            size_t pos = 0;
            while (pos < tombstones.size()) {
                if (engine->needs_cleaning()) {
                    engine->checkpoint();
                    while (engine->copying())
                        engine->maintain(now, 64);
                }
                const size_t n = std::min(kApplyChunk, tombstones.size() - pos);
                std::vector<Record> slice;
                slice.reserve(n);
                for (size_t j = 0; j < n; ++j)
                    slice.push_back(std::move(tombstones[pos + j]));
                pos += n;
                engine->batch(std::move(slice));
                engine->commit();
            }
            return integer(pruned);
        } catch (const std::exception& e) {
            return std::string("-ERR ") + e.what() + "\r\n";
        }
    }
    std::string exec_local_backup_import(View raw_frame) {
        try {
            auto chunk = repl::LivePartitionChunk::decode(raw_frame);
            const uint64_t now = now_ms();
            int64_t imported = 0;
            for (auto& rec : chunk.records) {
                if (rec.expires && rec.expires <= now)
                    continue;
                engine->put(std::move(rec));
                ++imported;
            }
            engine->commit();
            return integer(imported);
        } catch (const Full& failure) {
            return failure.limit == Full::Limit::keys
                       ? "-OOM key capacity reached\r\n"
                       : "-OOM storage capacity reached\r\n";
        } catch (const std::exception& e) {
            return std::string("-ERR ") + e.what() + "\r\n";
        }
    }
    bool poll_pending_backups() {
        bool completed_any = false;
        for (auto it = pending_backups.begin(); it != pending_backups.end();) {
            auto& pb = *it;
            if (pb.has_local && pb.local_target.awaiting_reply) {
                ++it;
                continue;
            }
            if (pb.done_set) {
                it = pending_backups.erase(it);
                continue;
            }
            bool all_ready = true;
            for (auto& f : pb.remotes) {
                if (f.wait_for(seconds(0)) != std::future_status::ready) {
                    all_ready = false;
                    break;
                }
            }
            if (!all_ready) {
                ++it;
                continue;
            }
            std::vector<std::string> parts;
            if (pb.has_local)
                parts.push_back(std::move(pb.local_target.output));
            for (auto& f : pb.remotes)
                parts.push_back(f.get());

            std::string error;
            for (const auto& p : parts) {
                if (!p.empty() && p[0] == '-') {
                    error = p;
                    break;
                }
            }
            if (!error.empty()) {
                pb.done.set_value(std::move(error));
            } else if (!pb.is_import) {
                std::vector<std::string> frames;
                bool ok = true;
                for (const auto& p : parts) {
                    if (!unpack_backup_frames_internal(p, frames)) {
                        ok = false;
                        break;
                    }
                }
                pb.done.set_value(ok ? encode_backup_resp_array(frames)
                                     : "-ERR corrupt internal backup shard payload\r\n");
            } else {
                int64_t total = 0;
                bool ok = true;
                for (const auto& p : parts) {
                    if (p.size() < 4 || p.front() != ':') {
                        ok = false;
                        break;
                    }
                    int64_t v = 0;
                    const char* start = p.data() + 1;
                    const char* end = p.data() + p.size();
                    while (end > start && (end[-1] == '\r' || end[-1] == '\n'))
                        --end;
                    auto r = std::from_chars(start, end, v);
                    if (r.ec != std::errc{} || r.ptr != end) {
                        ok = false;
                        break;
                    }
                    total += v;
                }
                pb.done.set_value(ok ? integer(total)
                                     : "-ERR invalid shard import reply\r\n");
            }
            completed_any = true;
            it = pending_backups.erase(it);
        }
        return completed_any;
    }
    static bool is_single_key_acl_op(View op) {
        return op == "GET" || op == "GETMETA" || op == "TTL" || op == "PTTL" || op == "SET" ||
               op == "INCR" || op == "DECR" || op == "INCRBY" || op == "DECRBY" ||
               op == "EXPIRE" || op == "PEXPIRE" || op == "PERSIST" || op == "GETDEL" ||
               op == "INCRLIMIT" || op == "TOUCHTTL" || op == "CAS";
    }
    bool acl_permits(const AclUser& user, View op, const Args& a) const {
        if (auto stride = multi_key_stride(op)) {
            if (a.size() <= 1)
                return cfg.namespaces.allows_command(user, op);
            for (size_t i = 1; i < a.size(); i += stride) {
                if (!cfg.namespaces.allows_command(user, op, a[i]))
                    return false;
            }
            return true;
        }
        if (is_single_key_acl_op(op) && a.size() >= 2)
            return cfg.namespaces.allows_command(user, op, a[1]);
        return cfg.namespaces.allows_command(user, op);
    }
    bool matches_password(View candidate) const {
#ifdef TOWER_SERVER_TLS
        if (tls_context)
            return candidate.size() == password.size() &&
                   CRYPTO_memcmp(candidate.data(), password.data(), password.size()) == 0;
#endif
        return candidate == password;
    }
    void dispatch(int fd, Client& client, Args a) {
        auto op = upper(a[0]);
        auto& out = client.output;
        ++commands;
        if (inbox)
            inbox->commands = commands;
        if (op == "AUTH") {
            if (cfg.namespaces.has_acls()) {
                if (a.size() == 3) {
                    if (const auto* u = cfg.namespaces.authenticate(a[1], a[2])) {
#ifdef TOWER_SERVER_TLS
                        if (client.tls)
                            client.tls->authenticated();
#endif
                        client.auth = true;
                        client_acls[fd] = u;
                        out += "+OK\r\n";
                    } else if (!password.empty() && a[1] == "default" && matches_password(a[2])) {
#ifdef TOWER_SERVER_TLS
                        if (client.tls)
                            client.tls->authenticated();
#endif
                        client.auth = true;
                        client_acls.erase(fd);
                        out += "+OK\r\n";
                    } else {
                        out += "-WRONGPASS invalid username-password pair or user is disabled.\r\n";
                    }
                } else if (a.size() == 2) {
                    if (!password.empty() && matches_password(a[1])) {
#ifdef TOWER_SERVER_TLS
                        if (client.tls)
                            client.tls->authenticated();
#endif
                        client.auth = true;
                        client_acls.erase(fd);
                        out += "+OK\r\n";
                    } else if (const auto* u = cfg.namespaces.authenticate("default", a[1])) {
#ifdef TOWER_SERVER_TLS
                        if (client.tls)
                            client.tls->authenticated();
#endif
                        client.auth = true;
                        client_acls[fd] = u;
                        out += "+OK\r\n";
                    } else {
                        out += "-WRONGPASS invalid credentials\r\n";
                    }
                } else {
                    out += "-ERR wrong number of arguments for 'AUTH'\r\n";
                }
                return;
            }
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
        if (cfg.namespaces.has_acls()) {
            if (!client.auth) {
                if (op != "HELLO" && op != "PING" && op != "QUIT") {
                    out += "-NOAUTH Authentication required.\r\n";
                    return;
                }
            } else if (auto it = client_acls.find(fd); it != client_acls.end() && it->second) {
                if (!acl_permits(*it->second, op, a)) {
                    out += "-NOPERM this user has no permissions to run this command or access this key\r\n";
                    return;
                }
            }
        } else if (!password.empty() && !client.auth) {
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
                     {"tower-config", cfg.config_file},
                     {"tower-namespaces", std::to_string(cfg.namespaces.size())},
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
                   bulk(cfg.cluster_mode ? "cluster" : "standalone");
            return;
        }
        if (op == "CLIENT" && a.size() >= 2) {
            const std::string sub = upper(a[1]);
            if (sub == "SETINFO" || sub == "SETNAME") {
                out += "+OK\r\n";
                return;
            }
            if (sub == "ID") {
                out += integer(fd);
                return;
            }
        }
        if (op == "COMMAND") {
            struct CmdSpec {
                const char* name;
                int64_t arity;
                const char* flag;
                int64_t first_key;
                int64_t last_key;
                int64_t step;
            };
            static constexpr CmdSpec kSpecs[] = {
                {"get", 2, "readonly", 1, 1, 1},
                {"set", -3, "write", 1, 1, 1},
                {"del", -2, "write", 1, -1, 1},
                {"unlink", -2, "write", 1, -1, 1},
                {"exists", -2, "readonly", 1, -1, 1},
                {"mget", -2, "readonly", 1, -1, 1},
                {"mset", -3, "write", 1, -1, 2},
                {"msetnx", -3, "write", 1, -1, 2},
                {"incr", 2, "write", 1, 1, 1},
                {"decr", 2, "write", 1, 1, 1},
                {"incrby", 3, "write", 1, 1, 1},
                {"decrby", 3, "write", 1, 1, 1},
                {"expire", 3, "write", 1, 1, 1},
                {"pexpire", 3, "write", 1, 1, 1},
                {"ttl", 2, "readonly", 1, 1, 1},
                {"pttl", 2, "readonly", 1, 1, 1},
                {"incrlimit", -4, "write", 1, 1, 1},
                {"getmeta", 2, "readonly", 1, 1, 1},
                {"touchttl", 4, "write", 1, 1, 1},
                {"cas", -4, "write", 1, 1, 1},
                {"ping", -1, "fast", 0, 0, 0},
                {"info", -1, "readonly", 0, 0, 0},
                {"cluster", -2, "admin", 0, 0, 0},
                {"readonly", 1, "fast", 0, 0, 0},
                {"readwrite", 1, "fast", 0, 0, 0},
                {"command", -1, "readonly", 0, 0, 0},
            };
            constexpr size_t kCount = sizeof(kSpecs) / sizeof(kSpecs[0]);
            if (a.size() >= 2 && upper(a[1]) == "COUNT") {
                out += integer(static_cast<int64_t>(kCount));
                return;
            }
            if (a.size() >= 2 && upper(a[1]) == "DOCS") {
                out += client.resp3 ? "%0\r\n" : "*0\r\n";
                return;
            }
            out += "*" + std::to_string(kCount) + "\r\n";
            for (const auto& s : kSpecs) {
                out += "*6\r\n";
                out += bulk(s.name);
                out += integer(s.arity);
                out += "*1\r\n+" + std::string(s.flag) + "\r\n";
                out += integer(s.first_key);
                out += integer(s.last_key);
                out += integer(s.step);
            }
            return;
        }
        if (op == "ASKING" && a.size() == 1) {
            if (!cfg.cluster_mode) {
                out += "-ERR This instance has cluster support disabled\r\n";
                return;
            }
            asking_clients.insert(fd);
            out += "+OK\r\n";
            return;
        }
        if (op == "READONLY" && a.size() == 1) {
            readonly_clients.insert(fd);
            out += "+OK\r\n";
            return;
        }
        if (op == "READWRITE" && a.size() == 1) {
            readonly_clients.erase(fd);
            out += "+OK\r\n";
            return;
        }
        if (cfg.cluster_mode && cluster_coord && op == "CLUSTER") {
            if (a.size() < 2) {
                out += "-ERR wrong number of arguments for 'CLUSTER'\r\n";
                return;
            }
            const std::string sub = upper(a[1]);
            auto snap = cluster_coord->snapshot();
            if (sub == "SLOTS") {
                out += snap ? snap->cluster_slots_resp() : "*0\r\n";
                return;
            }
            if (sub == "NODES") {
                out += snap ? snap->cluster_nodes_resp(cfg.repl_node_id) : bulk("");
                return;
            }
            if (sub == "INFO") {
                out += snap ? snap->cluster_info_resp() : bulk("cluster_state:fail\r\n");
                return;
            }
            if (sub == "KEYSLOT") {
                if (a.size() != 3) {
                    out += "-ERR wrong number of arguments for 'CLUSTER KEYSLOT'\r\n";
                    return;
                }
                const auto scheme = snap ? snap->slot_scheme : cfg.slot_scheme;
                out += integer(cluster::slot_of(a[2], scheme));
                return;
            }
            if (sub == "MYID") {
                out += bulk(cluster::Group0State::cluster_node_hex_id(cfg.repl_node_id));
                return;
            }
            out += "-ERR unknown CLUSTER subcommand\r\n";
            return;
        }
        if (cfg.cluster_mode && cluster_coord && op.starts_with("G0.")) {
            auto res = cluster_coord->submit_command(std::move(a), wake_write_fd);
            if (std::holds_alternative<std::string>(res))
                out += std::get<std::string>(res);
            else
                client.pending = std::get<std::future<std::string>>(std::move(res));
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
        if (op == "TOWER.TLS.RELOAD") {
            if (a.size() != 1) {
                out += "-ERR wrong number of arguments for 'TOWER.TLS.RELOAD'\r\n";
                return;
            }
#ifdef TOWER_SERVER_TLS
            if (!tls_context) {
                out += "-ERR tls not enabled\r\n";
                return;
            }
            out += tls_context->reload() ? "+OK\r\n" : "-ERR tls reload failed\r\n";
#else
            out += "-ERR tls not enabled\r\n";
#endif
            return;
        }
        if (op == "TOWER.BACKUP.EXPORT") {
            if (a.size() != 1) {
                out += "-ERR wrong number of arguments for 'TOWER.BACKUP.EXPORT'\r\n";
                return;
            }
            if (!reactor) {
                out += "-ERR TOWER.BACKUP.EXPORT requires --reactor mode\r\n";
                return;
            }
            if (!group) {
                if (!reactor->dispatch(client, a, client.resp3, false,
                                       [this] { return exec_local_backup_export(true); })) {
                    ++rejected;
                    out += "-BUSY shard queue full\r\n";
                }
                return;
            }
            auto& pb = pending_backups.emplace_back();
            pb.is_import = false;
            pb.has_local = true;
            if (!reactor->dispatch(pb.local_target, a, false, false,
                                   [this] { return exec_local_backup_export(false); })) {
                pending_backups.pop_back();
                inbox->rejected = ++rejected;
                out += "-BUSY shard queue full\r\n";
                return;
            }
            for (size_t i = 0; i < cfg.shards; ++i) {
                if (i == owner)
                    continue;
                auto fut = group->inboxes[i].post(owner, {"TOWER.BACKUP.EXPORT_SHARD"}, false, false);
                if (!fut.valid()) {
                    pb.remotes.clear();
                    pb.done.set_value("-BUSY reactor inbox full\r\n");
                    pb.done_set = true;
                    client.pending = pb.done.get_future();
                    return;
                }
                pb.remotes.push_back(std::move(fut));
            }
            client.pending = pb.done.get_future();
            return;
        }
        if (op == "TOWER.SLOT.EXPORT") {
            if (a.size() != 3 && a.size() != 4) {
                out += "-ERR wrong number of arguments for 'TOWER.SLOT.EXPORT'\r\n";
                return;
            }
            uint16_t slot_lo = 0, slot_hi = 0;
            std::optional<uint32_t> filter_pid;
            if (!parse_slot_range_args(a, slot_lo, slot_hi, filter_pid)) {
                out += "-ERR invalid slot range\r\n";
                return;
            }
            if (!reactor) {
                out += "-ERR TOWER.SLOT.EXPORT requires --reactor mode\r\n";
                return;
            }
            if (!group) {
                if (!reactor->dispatch(client, a, client.resp3, false,
                                       [this, slot_lo, slot_hi, filter_pid] {
                                           return exec_local_slot_export(slot_lo, slot_hi, filter_pid, true);
                                       })) {
                    ++rejected;
                    out += "-BUSY shard queue full\r\n";
                }
                return;
            }
            auto& pb = pending_backups.emplace_back();
            pb.is_import = false;
            pb.has_local = true;
            if (!reactor->dispatch(pb.local_target, a, false, false,
                                   [this, slot_lo, slot_hi, filter_pid] {
                                       return exec_local_slot_export(slot_lo, slot_hi, filter_pid, false);
                                   })) {
                pending_backups.pop_back();
                inbox->rejected = ++rejected;
                out += "-BUSY shard queue full\r\n";
                return;
            }
            Args shard_cmd = {"TOWER.SLOT.EXPORT_SHARD", std::to_string(slot_lo),
                              std::to_string(slot_hi)};
            if (filter_pid)
                shard_cmd.push_back(std::to_string(*filter_pid));
            for (size_t i = 0; i < cfg.shards; ++i) {
                if (i == owner)
                    continue;
                auto fut = group->inboxes[i].post(owner, shard_cmd, false, false);
                if (!fut.valid()) {
                    pb.remotes.clear();
                    pb.done.set_value("-BUSY reactor inbox full\r\n");
                    pb.done_set = true;
                    client.pending = pb.done.get_future();
                    return;
                }
                pb.remotes.push_back(std::move(fut));
            }
            client.pending = pb.done.get_future();
            return;
        }
        // Check before routing so no worker, local or forwarded reactor can
        // execute a mutation. New storage commands require explicit review.
        if (cfg.read_only() && op != "GET" && op != "GETMETA" && op != "MGET" && op != mget_pttl &&
            op != "EXISTS" && op != "TTL" && op != "PTTL" && op != "PING" && op != "SELECT" &&
            !(cfg.repl_node_id > 0 && op == "TOWER.REPL.STATS")) {
            ++rejected;
            if (inbox)
                inbox->rejected = rejected;
            out += "-READONLY TowerDB recovery is read-only\r\n";
            return;
        }
        if (op == "TOWER.BACKUP.IMPORT") {
            if (a.size() != 2) {
                out += "-ERR wrong number of arguments for 'TOWER.BACKUP.IMPORT'\r\n";
                return;
            }
            if (!reactor) {
                out += "-ERR TOWER.BACKUP.IMPORT requires --reactor mode\r\n";
                return;
            }
            repl::LivePartitionChunk decoded;
            try {
                decoded = repl::LivePartitionChunk::decode(a[1]);
            } catch (const std::exception& e) {
                out += std::string("-ERR ") + e.what() + "\r\n";
                return;
            }
            if (!group) {
                std::string frame = std::move(a[1]);
                if (!reactor->dispatch(client, a, client.resp3, false,
                                       [this, frame = std::move(frame)] {
                                           return exec_local_backup_import(frame);
                                       })) {
                    ++rejected;
                    out += "-BUSY shard queue full\r\n";
                }
                return;
            }
            std::vector<repl::LivePartitionChunk> per_shard(cfg.shards);
            for (size_t i = 0; i < cfg.shards; ++i) {
                per_shard[i].partition_id = static_cast<uint32_t>(i);
                per_shard[i].epoch = decoded.epoch ? decoded.epoch : 1;
                per_shard[i].base_lsn = decoded.base_lsn;
                per_shard[i].chunk_index = decoded.chunk_index;
                per_shard[i].final_chunk = decoded.final_chunk;
            }
            for (auto& rec : decoded.records) {
                const size_t dst = shard(rec.key);
                per_shard[dst].records.push_back(std::move(rec));
            }
            auto& pb = pending_backups.emplace_back();
            pb.is_import = true;
            if (!per_shard[owner].records.empty()) {
                pb.has_local = true;
                std::string local_frame = per_shard[owner].encode();
                if (!reactor->dispatch(pb.local_target, a, false, false,
                                       [this, frame = std::move(local_frame)] {
                                           return exec_local_backup_import(frame);
                                       })) {
                    pending_backups.pop_back();
                    inbox->rejected = ++rejected;
                    out += "-BUSY shard queue full\r\n";
                    return;
                }
            }
            for (size_t i = 0; i < cfg.shards; ++i) {
                if (i == owner || per_shard[i].records.empty())
                    continue;
                auto fut = group->inboxes[i].post(
                    owner, {"TOWER.BACKUP.IMPORT_SHARD", per_shard[i].encode()}, false, false);
                if (!fut.valid()) {
                    pb.remotes.clear();
                    pb.done.set_value("-BUSY reactor inbox full\r\n");
                    pb.done_set = true;
                    client.pending = pb.done.get_future();
                    return;
                }
                pb.remotes.push_back(std::move(fut));
            }
            if (!pb.has_local && pb.remotes.empty()) {
                pending_backups.pop_back();
                out += integer(0);
                return;
            }
            client.pending = pb.done.get_future();
            return;
        }
        if (op == "TOWER.SLOT.PRUNE") {
            if (a.size() != 3 && a.size() != 4) {
                out += "-ERR wrong number of arguments for 'TOWER.SLOT.PRUNE'\r\n";
                return;
            }
            uint16_t slot_lo = 0, slot_hi = 0;
            std::optional<uint32_t> filter_pid;
            if (!parse_slot_range_args(a, slot_lo, slot_hi, filter_pid)) {
                out += "-ERR invalid slot range\r\n";
                return;
            }
            if (!reactor) {
                out += "-ERR TOWER.SLOT.PRUNE requires --reactor mode\r\n";
                return;
            }
            if (!group) {
                if (!reactor->dispatch(client, a, client.resp3, false,
                                       [this, slot_lo, slot_hi, filter_pid] {
                                           return exec_local_slot_prune(slot_lo, slot_hi, filter_pid);
                                       })) {
                    ++rejected;
                    out += "-BUSY shard queue full\r\n";
                }
                return;
            }
            auto& pb = pending_backups.emplace_back();
            pb.is_import = true;
            pb.has_local = true;
            if (!reactor->dispatch(pb.local_target, a, false, false,
                                   [this, slot_lo, slot_hi, filter_pid] {
                                       return exec_local_slot_prune(slot_lo, slot_hi, filter_pid);
                                   })) {
                pending_backups.pop_back();
                inbox->rejected = ++rejected;
                out += "-BUSY shard queue full\r\n";
                return;
            }
            Args shard_cmd = {"TOWER.SLOT.PRUNE_SHARD", std::to_string(slot_lo),
                              std::to_string(slot_hi)};
            if (filter_pid)
                shard_cmd.push_back(std::to_string(*filter_pid));
            for (size_t i = 0; i < cfg.shards; ++i) {
                if (i == owner)
                    continue;
                auto fut = group->inboxes[i].post(owner, shard_cmd, false, false);
                if (!fut.valid()) {
                    pb.remotes.clear();
                    pb.done.set_value("-BUSY reactor inbox full\r\n");
                    pb.done_set = true;
                    client.pending = pb.done.get_future();
                    return;
                }
                pb.remotes.push_back(std::move(fut));
            }
            client.pending = pb.done.get_future();
            return;
        }
        if (cfg.repl_node_id > 0 && reactor && reactor->repl_enabled() &&
            op.starts_with("TOWER.REPL.")) {
            if (group && (op == "TOWER.REPL.STATS" || op == "TOWER.REPL.CATCHUP") &&
                ((op == "TOWER.REPL.STATS" && a.size() == 2) ||
                 (op == "TOWER.REPL.CATCHUP" && a.size() == 4))) {
                const size_t target_owner = op == "TOWER.REPL.STATS" ? shard(a[1]) : shard(a[3]);
                if (op == "TOWER.REPL.CATCHUP")
                    a.pop_back();
                if (target_owner != owner) {
                    auto& destination = group->inboxes[target_owner];
                    if (cfg.reply_slots) {
                        if (!client.slot) {
                            client.slot = std::make_shared<ReplySlot>(owner);
                            inbox->reply_slots.fetch_add(1, std::memory_order_relaxed);
                        }
                        if (destination.post_slot(client.slot, std::move(a), client.resp3, false))
                            return;
                    } else {
                        client.pending = destination.post(owner, std::move(a), client.resp3, false);
                        if (client.pending.valid())
                            return;
                    }
                    inbox->rejected = ++rejected;
                    out += "-BUSY reactor inbox full\r\n";
                    return;
                }
            }
            Args cmd = a;
            if (!reactor->dispatch(client, a, client.resp3, false,
                                   [this, cmd = std::move(cmd)] {
                                       return exec_repl_cmd(cmd, true);
                                   })) {
                ++rejected;
                if (inbox)
                    inbox->rejected = rejected;
                out += "-BUSY shard queue full\r\n";
            }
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
        bool readonly_replica_read = false;
        if (cfg.cluster_mode && cluster_coord && !maintenance && a.size() > 1 &&
            op != "SELECT" && op != "PING" && op != "TOWER.COMMIT" && op != "TOWER.CHECKPOINT") {
            auto snap = cluster_coord->snapshot();
            if (!snap || snap->partitions.empty()) {
                out += "-TRYAGAIN Partition temporarily unavailable\r\n";
                return;
            }
            const uint16_t slot = cluster::slot_of(a[1], snap->slot_scheme);
            if (auto stride = multi_key_stride(op)) {
                for (size_t i = 1; i < a.size(); i += stride) {
                    if (cluster::slot_of(a[i], snap->slot_scheme) != slot) {
                        out += "-CROSSSLOT Keys in request don't hash to the same slot\r\n";
                        return;
                    }
                }
            }
            const uint32_t pid = snap->partition_of_slot(slot);
            const auto& part = snap->partitions[pid];
            const bool had_asking = asking_clients.erase(fd) > 0;
            if (!had_asking && snap->migrating_slots.contains(slot) &&
                part.primary_node == cfg.repl_node_id) {
                out += snap->ask_reply(slot);
                return;
            }
            if (repl_transport && snap->partitions.size() > cfg.shards) {
                const int32_t own = repl_transport->owner_for_partition(pid);
                id = (own >= 0 && static_cast<size_t>(own) < cfg.shards) ? static_cast<size_t>(own)
                                                                          : cfg.shards;
            } else {
                id = pid % cfg.shards;
            }
            if (part.primary_node != cfg.repl_node_id) {
                const bool is_ro_read = (op == "GET" || op == "MGET" || op == "GETMETA" ||
                                         op == "EXISTS" || op == "TTL" || op == "PTTL");
                const bool is_replica =
                    std::find(part.replicas.begin(), part.replicas.end(), cfg.repl_node_id) !=
                    part.replicas.end();
                if (readonly_clients.contains(fd) && is_ro_read && is_replica) {
                    readonly_replica_read = true;
                } else {
                    auto nit = snap->nodes.find(part.primary_node);
                    if (nit != snap->nodes.end() && nit->second.alive)
                        out += snap->moved_reply(slot);
                    else
                        out += "-TRYAGAIN Partition temporarily unavailable\r\n";
                    return;
                }
            }
            if (id >= cfg.shards) {
                out += "-TRYAGAIN Partition initializing on node\r\n";
                return;
            }
        } else if (auto stride = multi_key_stride(op)) {
            for (size_t i = 1; i < a.size(); i += stride)
                if (shard(a[i]) != id) {
                    out += "-CROSSSLOT keys in different shards\r\n";
                    return;
                }
        }
        // Expand plain 3-arg SET on reactor paths when a namespace default_ttl
        // applies so grouped/probed simple_set fast paths cannot drop the TTL.
        if (cfg.reactor && op == "SET" && a.size() == 3 && a[1].size() <= 256 &&
            !cfg.namespaces.empty()) {
            if (const auto* policy = cfg.namespaces.match(a[1]);
                policy && policy->default_ttl_ms) {
                a.emplace_back("PX");
                a.emplace_back(std::to_string(policy->default_ttl_ms));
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
        if (readonly_replica_read) {
            if (group && id != owner) {
                Args ro_fwd;
                ro_fwd.reserve(a.size() + 1);
                ro_fwd.push_back("TOWER.REPL.RO");
                for (auto& tok : a)
                    ro_fwd.push_back(std::move(tok));
                auto& destination = group->inboxes[id];
                if (cfg.reply_slots) {
                    if (!client.slot) {
                        client.slot = std::make_shared<ReplySlot>(owner);
                        inbox->reply_slots.fetch_add(1, std::memory_order_relaxed);
                    }
                    if (destination.post_slot(client.slot, std::move(ro_fwd), client.resp3, false))
                        return;
                } else {
                    client.pending = destination.post(owner, std::move(ro_fwd), client.resp3, false);
                    if (client.pending.valid())
                        return;
                }
                inbox->rejected = ++rejected;
                out += "-BUSY reactor inbox full\r\n";
                return;
            }
            if (reactor) {
                Args cmd = std::move(a);
                const bool r3 = client.resp3;
                if (!reactor->dispatch(client, cmd, r3, false, [this, cmd, r3] {
                        return execute(*engine, cmd, now_ms(), r3,
                                       cfg.namespaces.empty() ? nullptr : &cfg.namespaces);
                    })) {
                    ++rejected;
                    out += "-BUSY shard queue full\r\n";
                }
                if (inbox) {
                    inbox->rejected = rejected;
                    snapshot();
                }
                return;
            }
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
        readonly_clients.erase(fd);
        client_acls.erase(fd);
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
            // Finish a pending SSL_write retry before appending new replies
            // to c.output via collect_reply() or inline dispatch().
            if (c.tls->retrying_write()) {
                if (!send_reply(fd, c))
                    return false;
                if (c.tls->retrying_write())
                    return true;
            }
        }
#endif
        if (!c.eof && !c.quit && c.input.size() < 262144 && (events & (POLLIN | POLLHUP))) {
            char buffer[65536];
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
                size_t consumed = 0;
                const size_t max_batch =
                    (cfg.cluster_mode && !cfg.trace_requests && !cfg.check_replies()) ? 64 : 1;
                for (size_t step = 0; step < max_batch; ++step) {
                    if (c.quit || c.output.size() >= 262144 || c.remote_pending())
                        break;
                    if (c.awaiting_reply && (!reactor || !reactor->can_pipeline_write(c)))
                        break;
                    a.clear();
#ifdef TOWER_ADMISSION_CLOCK
                    if (timing)
                        c.timing.parse_start = scratch::stamp();
#endif
                    const View remaining(c.input.data() + consumed, c.input.size() - consumed);
                    size_t used = parse(remaining, a);
                    if (!used) {
                        if (remaining.size() >= 65536)
                            throw ProtocolError("frame too large");
                        break;
                    }
#ifdef TOWER_ADMISSION_CLOCK
                    if (timing)
                        c.timing.parsed = scratch::stamp();
#endif
                    consumed += used;
                    dispatch(fd, c, std::move(a));
                }
                if (consumed)
                    c.input.erase(0, consumed);
                c.needs_parse = consumed && !c.input.empty();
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
        struct ScopedNamespaces {
            const NamespaceTable* prev;
            explicit ScopedNamespaces(const NamespaceTable* next) noexcept
                : prev(default_namespaces()) {
                set_default_namespaces(next);
            }
            ~ScopedNamespaces() { set_default_namespaces(prev); }
        };
        ScopedNamespaces ns_guard(cfg.namespaces.empty() ? nullptr : &cfg.namespaces);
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
                                                    recording.samples());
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
        std::string listen_host = !cfg.bind_addr.empty()
            ? cfg.bind_addr
            : (cfg.cluster_mode && !cfg.repl_host.empty() ? cfg.repl_host : std::string("127.0.0.1"));
        if (listen_host == "0.0.0.0") {
            addr.sin_addr.s_addr = htonl(INADDR_ANY);
        } else if (listen_host == "127.0.0.1") {
            addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        } else if (inet_pton(AF_INET, listen_host.c_str(), &addr.sin_addr) != 1) {
            throw std::invalid_argument("invalid IPv4 bind address: " + listen_host);
        }
#ifdef TOWER_SERVER_TLS
        if (!cfg.mtls_bind.empty()) {
            tls_context = NativeTls::configure(
                cfg.mtls_bind, addr.sin_addr, !password.empty() || cfg.namespaces.has_acls());
            admission = std::make_shared<TlsAdmission>(
                cfg.mtls_pending ? cfg.mtls_pending : ReactorGroup::max_clients, cfg.profile_handshakes);
#ifdef __linux__
            if (cfg.handshake_cpu >= 0)
                handshakes = std::make_shared<HandshakeWorker>(cfg.shards, cfg.handshake_cpu);
#endif
        }
#endif
        if (bind(listener, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)))
            throw std::runtime_error(cfg.mtls_bind.empty() ? ("bind " + listen_host + " failed") : "bind mTLS failed");
        if (!cfg.file.empty()) {
            size_t existing = 0;
            for (size_t i = 0; i < cfg.shards; ++i)
                existing += std::filesystem::exists(cfg.file + "." + std::to_string(cfg.shards) +
                                                    "." + std::to_string(i));
            if (existing && existing != cfg.shards)
                throw std::runtime_error("incomplete shard set");
        }
        if (cfg.reactor && cfg.repl_node_id > 0 && !cfg.repl_listen.empty()) {
            auto listen_ep = repl::parse_repl_endpoint(cfg.repl_listen, false);
            const size_t repl_io = cfg.repl_io_threads
                                       ? cfg.repl_io_threads
                                       : (cfg.shards >= 4 ? 2 : 1);
            const bool auto_bind = !(cfg.cluster_mode && cfg.g0_partitions > cfg.shards);
            repl_transport = std::make_shared<repl::ReplTransport>(
                cfg.repl_node_id, cfg.shards, listen_ep, cfg.repl_peers, repl_io, auto_bind);
            if (cfg.cluster_mode) {
                cluster::ClusterCoordConfig cc;
                cc.node_id = cfg.repl_node_id;
                cc.host = cfg.repl_host;
                cc.client_port = static_cast<int>(cfg.port);
                cc.repl_port = listen_ep.port;
                cc.owner_cores = static_cast<uint32_t>(cfg.shards);
                cc.g0_voter_id = cfg.g0_voter_id;
                cc.g0_voters = cfg.g0_voters;
                cc.g0_raft_peers = cfg.g0_raft_peers;
                cc.g0_dir = cfg.g0_dir;
                cc.g0_partitions = static_cast<uint32_t>(cfg.g0_partitions);
                cc.g0_rf = static_cast<uint32_t>(cfg.g0_rf);
                cc.slot_scheme = cfg.slot_scheme;
                cc.auto_failover = cfg.auto_failover;
                cc.heartbeat_ms = cfg.g0_heartbeat_ms;
                cc.timeout_ms = cfg.g0_timeout_ms;
                cc.lease_ms = cfg.g0_lease_ms;
                cluster_coord =
                    std::make_shared<cluster::ClusterCoordinator>(std::move(cc), repl_transport);
            }
        }
        if (cfg.reactor && cfg.shards > 1) {
#ifdef __linux__
            cpu_set_t allowed;
            if (sched_getaffinity(0, sizeof(allowed), &allowed) ||
                (!cfg.cluster_mode && size_t(CPU_COUNT(&allowed)) < cfg.shards))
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
                            shard.repl_transport = repl_transport;
                            shard.cluster_coord = cluster_coord;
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
        ReactorOptions opt;
        opt.mode = cfg.mode;
        opt.flush_ms = cfg.flush_ms;
        opt.depth = cfg.read_depth;
        opt.overlap = cfg.overlap;
        opt.async_writes = cfg.async_writes;
        opt.yield = cfg.yield_reads;
        opt.group = SetGroup{cfg.group_sets, cfg.coalesce_sets, cfg.coalesce_mset};
        opt.budgets = cfg.work_budgets;
        opt.async_checkpoint = cfg.async_checkpoint;
        opt.probes = cfg.async_probes;
        opt.appends = cfg.async_appends;
        opt.async_reclaim = cfg.async_reclaim;
        opt.coalesce = cfg.coalesce_reclaim;
        opt.pace = cfg.pace_groups;
        opt.async_expiry = cfg.async_expiry;
        if (cfg.repl_node_id > 0) {
            repl::ReactorReplConfig rcfg;
            rcfg.enabled = true;
            rcfg.node_id = cfg.repl_node_id;
            rcfg.partition_id = static_cast<uint32_t>(owner);
            rcfg.initial_epoch = cfg.repl_epoch;
            rcfg.lease_ms = cfg.repl_lease_ms;
            rcfg.role = cfg.repl_role;
            rcfg.isr = cfg.repl_isr;
            rcfg.namespaces = cfg.namespaces.empty() ? nullptr : &cfg.namespaces;
            opt.repl = std::move(rcfg);
        }
        reactor = std::make_unique<Reactor>(*device, *engine, profile.get(), opt,
                                            ReactorClock{cfg.trace_reclaim_cpu});
        if (cfg.repl_node_id > 0 && reactor->repl_enabled()) {
            const std::string wm_path = cfg.watermark_path(owner);
            if (!wm_path.empty()) {
                watermark_file.emplace(repl::WatermarkFile::open(wm_path));
                if (!device->created && watermark_file->has_watermark()) {
                    if (auto* rep = reactor->repl_replica()) {
                        const uint64_t restored_ep =
                            std::max(watermark_file->epoch(), rep->current_epoch());
                        const uint64_t restored_lsn = watermark_file->lsn();
                        if (cfg.cluster_mode && cfg.g0_partitions > cfg.shards && repl_transport) {
                            const uint32_t wm_pid = watermark_file->partition_id();
                            if (repl_transport->bind_partition_exact(wm_pid, owner))
                                rep->set_partition_id(wm_pid);
                        }
                        rep->install_imported_state(restored_ep, restored_lsn);
                        persisted_wm_epoch = restored_ep;
                        persisted_wm_lsn = restored_lsn;
                        if (!cfg.cluster_mode && cfg.repl_role == repl::ReplicaRole::primary)
                            reactor->promote_repl_primary(restored_ep, cfg.repl_isr);
                        else
                            repl_catchup_needed = true;
                    }
                }
            }
        }
        if (repl_transport && reactor->repl_enabled()) {
            reactor->enable_turn_durable_batch(true);
            reactor->set_repl_send([this](uint32_t pid, View encoded_frame) {
                if (cluster_coord) {
                    auto snap = cluster_coord->snapshot();
                    if (snap && pid < snap->partitions.size()) {
                        for (int rid : snap->partitions[pid].replicas) {
                            if (rid != cfg.repl_node_id)
                                repl_transport->send_batch_to(rid, encoded_frame);
                        }
                        return;
                    }
                }
                repl_transport->broadcast_batch(encoded_frame);
            });
        }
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
        if (cfg.wide_reclaim)
            reactor->enable_wide_reclaim();
        if (cfg.reclaim_by_page)
            reactor->enable_reclaim_by_page();
        if (cfg.yield_reclaim)
            reactor->enable_yield_reclaim();
        if (cfg.scale_reclaim)
            reactor->enable_scaled_reclaim();
#ifdef TOWER_CLEANER_SLOTS
        if (cfg.cleaner_group)
            reactor->cleaner_slot.enable(cfg.cleaner_group);
#endif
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
            wake_write_fd = inbox->event[1];
            if (repl_transport)
                repl_transport->attach_owner(owner, inbox->event[1]);
#ifdef __linux__
            inbox->cpu = sched_getcpu();
            if (inbox->cpu < 0)
                throw std::runtime_error("get reactor CPU");
#endif
            snapshot();
            group->fence.arrive_and_wait();
        } else if (repl_transport) {
            if (wake[0] < 0) {
                if (pipe(wake))
                    throw std::runtime_error("repl wake pipe");
                nonblocking(wake[0]);
                nonblocking(wake[1]);
            }
            repl_transport->attach_owner(0, wake[1]);
            wake_write_fd = wake[1];
        }
        if (!owner) {
            if (repl_transport)
                repl_transport->start();
            if (listen(listener, 128))
                throw std::runtime_error("listen failed");
            if (cluster_coord)
                cluster_coord->start();
            const std::string ready_host = !cfg.bind_addr.empty()
                ? cfg.bind_addr
                : (cfg.cluster_mode && !cfg.repl_host.empty() ? cfg.repl_host : std::string("127.0.0.1"));
            std::cout << "TowerDB ready "
                      << (cfg.mtls_bind.empty() ? ready_host : "mtls://" + cfg.mtls_bind)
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
#ifdef TOWER_SERVER_TLS
            if (tls_context && !owner &&
                reload_tls_requested.exchange(false, std::memory_order_acq_rel)) {
                if (!tls_context->reload())
                    std::cerr << "TLS certificate reload failed; keeping active credentials" << std::endl;
            }
#endif
            steady_clock::time_point started, before_poll, after_poll;
            if (time_pass)
                started = steady_clock::now();
            if (watch)
                watch->mark('S'); // prior socket service through this turn
            bool live_stream_busy = false;
            if (reactor) {
                if (cluster_coord)
                    reconcile_cluster_state();
                if (repl_transport)
                    drain_repl_inbound();
                live_stream_busy = pump_active_live_streams();
                reactor->advance();
                if (watermark_file)
                    maybe_persist_watermark();
            }
            bool backup_ready = !pending_backups.empty() && poll_pending_backups();
            if (watch)
                watch->mark('A');
            bool cluster_accept = true;
            if (cfg.cluster_mode && cluster_coord && group && cfg.shards > 1) {
                if (auto snap = cluster_coord->snapshot(); snap && !snap->partitions.empty()) {
                    bool any_local_primary = false;
                    bool self_is_primary = false;
                    const int32_t my_pid =
                        repl_transport ? repl_transport->partition_for_owner(owner)
                                       : static_cast<int32_t>(owner);
                    for (size_t i = 0; i < snap->partitions.size(); ++i) {
                        if (snap->partitions[i].primary_node == cfg.repl_node_id) {
                            any_local_primary = true;
                            if (my_pid >= 0 && static_cast<size_t>(my_pid) == i)
                                self_is_primary = true;
                        }
                    }
                    cluster_accept = any_local_primary ? self_is_primary : (owner == 0);
                }
            }
            const bool accepting = cluster_accept &&
                                   (!cfg.rotate_accept ||
                                    group->accept_turn.load(std::memory_order_acquire) == owner);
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
                receive(64);
                if (trace_pass) {
                    auto& turn = measurement.emplace();
                    auto begin = steady_clock::now();
                    if (cfg.check_replies())
                        send_ready_replies<true>(&turn);
                    turn.pass_ns = ReplyTurn::ns(steady_clock::now() - begin);
                } else if (cfg.early_replies)
                    send_ready_replies<false>(nullptr);
            }
            bool buffered = (inbox && inbox->depth) || backup_ready;
            for (auto& [fd, c] : clients) {
                short mask = c.input.size() < 262144 && !c.quit && !c.eof ? POLLIN : 0;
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
                int wait = buffered || live_stream_busy || spin ? 0 : timeout;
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
                if (events || buffered || live_stream_busy || !spin || (reactor && timeout == 0))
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
                if (repl_transport)
                    drain_repl_inbound();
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
            if (!pending_backups.empty())
                poll_pending_backups();
            for (size_t i = first_client; i < fds.size(); ++i) {
                auto fd = fds[i].fd;
                if (!service(fd, clients.at(fd), fds[i].revents))
                    drop_client(fd);
            }
            if (time_pass)
                reactor->timing.active.add((before_poll - started) +
                                           (steady_clock::now() - after_poll));
        }
        if (cfg.cluster_mode && cluster_coord && !owner)
            cluster_coord->drain_primary_roles(800);
        if (group && cluster_coord && !owner)
            cluster_coord->stop();
        if (group && repl_transport && !owner)
            repl_transport->stop();
        if (group) {
            if (repl_transport)
                repl_transport->attach_owner(owner, -1);
            // No producer can enqueue after the fence. Drain all previously
            // accepted requests before the last commit and before pipes close.
            group->fence.arrive_and_wait();
            reactor->shutdown();
            maybe_persist_watermark(true);
            snapshot();
            deliver();
            receive(Inbox::limit);
        }
        if (reactor) {
            reactor->shutdown();
            maybe_persist_watermark(true);
        }
        if (repl_transport && !group)
            repl_transport->attach_owner(0, -1);
        if (cluster_coord && !owner)
            cluster_coord->stop();
        if (repl_transport && !owner)
            repl_transport->stop();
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
        } else if (repl_transport && !group && wake[0] >= 0) {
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
