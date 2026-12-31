// SPDX-License-Identifier: BUSL-1.1
// Embedded Group 0 metadata coordinator and autonomous failover daemon for towerd.
// Runs either multi-voter libraft Group 0 (Linux + TOWER_RAFT + --g0-raft-peers)
// or an embedded single-coordinator Group 0 using the identical Group0State + G0.* RESP protocol.
#pragma once

#include "cluster_topology.hpp"
#include "group0.hpp"
#include "repl_transport.hpp"
#include "resp.hpp"
#ifdef TOWER_RAFT
#include "consensus.h"
#endif
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace tower::cluster {

struct ClusterCoordConfig {
    int node_id = 0;
    std::string host = "127.0.0.1";
    int client_port = 6380;
    int repl_port = 0;
    uint32_t owner_cores = 1;
    int g0_voter_id = 0;
    std::vector<repl::ReplEndpoint> g0_voters;
    std::vector<repl::ReplEndpoint> g0_raft_peers;
    std::string g0_dir;
    uint32_t g0_partitions = 1;
    uint32_t g0_rf = 3;
    SlotScheme slot_scheme = SlotScheme::crc16_16384;
    bool auto_failover = true;
    uint64_t heartbeat_ms = 100;
    uint64_t timeout_ms = 600;
    uint64_t lease_ms = 500;
};

namespace detail {

inline std::string encode_resp_array(const Args& args) {
    std::string out = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& a : args)
        out += bulk(a);
    return out;
}

// Returns byte length of one complete RESP2 value in `buf`, or 0 if incomplete, or npos if malformed.
inline size_t resp_value_len(View buf, int depth = 0) {
    if (depth > 8)
        return View::npos;
    if (buf.empty())
        return 0;
    const char tag = buf[0];
    const size_t crlf = buf.find("\r\n");
    if (crlf == View::npos)
        return 0;
    if (tag == '+' || tag == '-' || tag == ':')
        return crlf + 2;
    if (tag == '$') {
        int64_t len = 0;
        const char* p = buf.data() + 1;
        const char* end = buf.data() + crlf;
        auto r = std::from_chars(p, end, len);
        if (r.ec != std::errc{} || r.ptr != end)
            return View::npos;
        if (len < 0)
            return crlf + 2;
        const size_t total = crlf + 2 + static_cast<size_t>(len) + 2;
        if (buf.size() < total)
            return 0;
        return total;
    }
    if (tag == '*') {
        int64_t count = 0;
        const char* p = buf.data() + 1;
        const char* end = buf.data() + crlf;
        auto r = std::from_chars(p, end, count);
        if (r.ec != std::errc{} || r.ptr != end)
            return View::npos;
        if (count < 0)
            return crlf + 2;
        size_t pos = crlf + 2;
        for (int64_t i = 0; i < count; ++i) {
            const size_t elem = resp_value_len(buf.substr(pos), depth + 1);
            if (elem == 0 || elem == View::npos)
                return elem;
            pos += elem;
        }
        return pos;
    }
    return View::npos;
}

inline std::optional<std::string> extract_resp_bulk(View resp) {
    if (resp.empty() || resp[0] != '$')
        return std::nullopt;
    const size_t crlf = resp.find("\r\n");
    if (crlf == View::npos)
        return std::nullopt;
    int64_t len = 0;
    auto r = std::from_chars(resp.data() + 1, resp.data() + crlf, len);
    if (r.ec != std::errc{} || r.ptr != resp.data() + crlf || len < 0)
        return std::nullopt;
    if (resp.size() < crlf + 2 + static_cast<size_t>(len) + 2)
        return std::nullopt;
    return std::string(resp.data() + crlf + 2, static_cast<size_t>(len));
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

inline std::optional<std::string> send_g0_rpc(const std::string& host, int port, const Args& args,
                                              int timeout_ms = 1200) {
    struct FdGuard {
        int fd = -1;
        ~FdGuard() {
            if (fd >= 0)
                ::close(fd);
        }
    } sock{::socket(AF_INET, SOCK_STREAM, 0)};
    if (sock.fd < 0)
        return std::nullopt;
    if (::fcntl(sock.fd, F_SETFL, O_NONBLOCK) < 0)
        return std::nullopt;
    int one = 1;
    ::setsockopt(sock.fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1)
        return std::nullopt;

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    auto remaining_ms = [&]() -> int {
        auto rem = std::chrono::duration_cast<std::chrono::milliseconds>(
                       deadline - std::chrono::steady_clock::now())
                       .count();
        return rem > 0 ? static_cast<int>(rem) : 0;
    };

    int rc = ::connect(sock.fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    if (rc < 0) {
        if (errno != EINPROGRESS)
            return std::nullopt;
        pollfd pfd{sock.fd, POLLOUT, 0};
        if (::poll(&pfd, 1, remaining_ms()) <= 0)
            return std::nullopt;
        int err = 0;
        socklen_t elen = sizeof(err);
        if (::getsockopt(sock.fd, SOL_SOCKET, SO_ERROR, &err, &elen) != 0 || err != 0)
            return std::nullopt;
    }

    const std::string wire = encode_resp_array(args);
    size_t sent = 0;
    constexpr int send_flags =
#ifdef MSG_NOSIGNAL
        MSG_NOSIGNAL;
#else
        0;
#endif
    while (sent < wire.size()) {
        ssize_t n = ::send(sock.fd, wire.data() + sent, wire.size() - sent, send_flags);
        if (n > 0) {
            sent += static_cast<size_t>(n);
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            int rem = remaining_ms();
            if (rem <= 0)
                return std::nullopt;
            pollfd pfd{sock.fd, POLLOUT, 0};
            if (::poll(&pfd, 1, rem) <= 0)
                return std::nullopt;
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            return std::nullopt;
        }
    }

    std::string in;
    char buf[8192];
    for (;;) {
        const size_t flen = resp_value_len(in);
        if (flen == View::npos)
            return std::nullopt;
        if (flen > 0)
            return in.substr(0, flen);
        int rem = remaining_ms();
        if (rem <= 0)
            return std::nullopt;
        pollfd pfd{sock.fd, POLLIN, 0};
        int pr = ::poll(&pfd, 1, rem);
        if (pr <= 0)
            return std::nullopt;
        ssize_t n = ::recv(sock.fd, buf, sizeof(buf), 0);
        if (n > 0) {
            in.append(buf, static_cast<size_t>(n));
            if (in.size() > (16u << 20))
                return std::nullopt;
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
            continue;
        } else {
            return std::nullopt;
        }
    }
}

inline void wake_fd_signal(int fd) noexcept {
    if (fd < 0)
        return;
    char b = 1;
    while (::write(fd, &b, 1) < 0 && errno == EINTR) {}
}

} // namespace detail

class ClusterCoordinator {
    struct PendingCmd {
        Args args;
        std::promise<std::string> promise;
        int wake_fd = -1;
    };

    ClusterCoordConfig cfg_;
    std::shared_ptr<repl::ReplTransport> transport_;

    mutable std::mutex state_mu_;
    Group0State state_;

    mutable std::mutex snap_mu_;
    std::shared_ptr<const Group0State> snapshot_;

    std::mutex cmd_mu_;
    std::condition_variable cmd_cv_;
    std::deque<PendingCmd> cmd_queue_;

    std::mutex isr_mu_;
    std::set<uint32_t> pending_join_isr_;

    int designated_voter_id_ = 0;
    bool embedded_leader_ = false;
    bool use_raft_ = false;
    bool registered_ = false;
    std::atomic<bool> draining_{false};
    uint64_t last_heartbeat_ms_ = 0;
    uint64_t last_sweep_ms_ = 0;
    std::map<uint32_t, uint64_t> last_lease_renew_ms_;
    std::jthread worker_;

#ifdef TOWER_RAFT
    struct PendingRaftCmd {
        std::string payload;
        std::optional<std::promise<std::string>> promise;
        int wake_fd = -1;
    };

    ConsensusGroup* raft_ = nullptr;
    std::array<std::string, 1024> raft_replies_;
    size_t raft_reply_cursor_ = 0;
    std::atomic<bool> is_raft_leader_{false};
    std::atomic<int> raft_leader_id_{0};
    std::atomic<bool> raft_stop_{false};
    std::mutex raft_mu_;
    std::condition_variable raft_cv_;
    std::deque<PendingRaftCmd> raft_queue_;
    bool raft_closed_ = false;
    std::thread raft_thread_;

    struct RaftClientCtx {
        std::promise<std::string> promise;
        int wake_fd = -1;
    };

    static int raft_apply_cb(void* ctx, const char* data, size_t len, void** result) {
        auto* self = static_cast<ClusterCoordinator*>(ctx);
        if (len < 8)
            return -1;
        View raw(data, len);
        const uint64_t ts = take_u64(raw);
        Args args;
        try {
            const size_t used = parse(raw, args);
            if (!used)
                return -1;
        } catch (...) {
            return -1;
        }
        std::string reply;
        {
            std::lock_guard lock(self->state_mu_);
            reply = self->apply_local_locked(args, ts);
        }
        auto& slot = self->raft_replies_[self->raft_reply_cursor_++ % self->raft_replies_.size()];
        slot = std::move(reply);
        *result = &slot;
        return 0;
    }

    static int raft_save_cb(void* ctx, void** buf, size_t* len) {
        auto* self = static_cast<ClusterCoordinator*>(ctx);
        std::string snap;
        {
            std::lock_guard lock(self->state_mu_);
            snap = self->state_.snapshot();
        }
        void* mem = consensus_alloc(snap.size());
        if (!mem)
            return -1;
        std::memcpy(mem, snap.data(), snap.size());
        *buf = mem;
        *len = snap.size();
        return 0;
    }

    static int raft_load_cb(void* ctx, const char* buf, size_t len) {
        auto* self = static_cast<ClusterCoordinator*>(ctx);
        try {
            std::lock_guard lock(self->state_mu_);
            self->state_.restore(View(buf, len));
            self->publish_snapshot_locked();
            return 0;
        } catch (...) {
            return -1;
        }
    }

    static void on_raft_client_done(void* ctx, int status, const void* result) {
        std::unique_ptr<RaftClientCtx> ptr(static_cast<RaftClientCtx*>(ctx));
        if (status || !result)
            ptr->promise.set_value("-TRYAGAIN Group 0 quorum unavailable\r\n");
        else
            ptr->promise.set_value(*static_cast<const std::string*>(result));
        detail::wake_fd_signal(ptr->wake_fd);
    }

    static void on_raft_internal_done(void* /*ctx*/, int /*status*/, const void* /*result*/) {}

    void enqueue_raft_client(std::string payload, std::promise<std::string> prom, int wake_fd) {
        bool closed = false;
        {
            std::lock_guard lock(raft_mu_);
            if (raft_closed_) {
                closed = true;
            } else {
                raft_queue_.push_back(
                    PendingRaftCmd{std::move(payload), std::move(prom), wake_fd});
            }
        }
        if (closed) {
            prom.set_value("-TRYAGAIN shutting down\r\n");
            detail::wake_fd_signal(wake_fd);
            return;
        }
        raft_cv_.notify_one();
    }

    std::future<std::string> submit_raft_command(const Args& args, uint64_t now_ms, int wake_fd) {
        std::promise<std::string> prom;
        auto fut = prom.get_future();
        const std::string frame = detail::encode_resp_array(args);
        std::string payload = encode_raft_payload(now_ms, frame);
        enqueue_raft_client(std::move(payload), std::move(prom), wake_fd);
        return fut;
    }

    void submit_raft_internal(const Args& args, uint64_t now_ms) {
        if (!is_raft_leader_.load(std::memory_order_acquire))
            return;
        const std::string frame = detail::encode_resp_array(args);
        std::string payload = encode_raft_payload(now_ms, frame);
        {
            std::lock_guard lock(raft_mu_);
            if (raft_closed_)
                return;
            raft_queue_.push_back(PendingRaftCmd{std::move(payload), std::nullopt, -1});
        }
        raft_cv_.notify_one();
    }

    void run_raft(std::string dir, std::array<std::string, 3> addr_strs,
                  std::promise<bool> open_prom) {
        const char* addrs[3] = {addr_strs[0].c_str(), addr_strs[1].c_str(), addr_strs[2].c_str()};
        raft_ = consensus_open(cfg_.g0_voter_id, addrs, nullptr, dir.c_str(), this,
                               raft_apply_cb, raft_save_cb, raft_load_cb);
        if (!raft_) {
            open_prom.set_value(false);
            return;
        }
        is_raft_leader_.store(consensus_is_leader(raft_) != 0, std::memory_order_release);
        raft_leader_id_.store(consensus_leader_id(raft_), std::memory_order_release);
        open_prom.set_value(true);

        while (!raft_stop_.load(std::memory_order_acquire)) {
            consensus_poll();

            const bool leader = consensus_is_leader(raft_) != 0;
            is_raft_leader_.store(leader, std::memory_order_release);
            raft_leader_id_.store(consensus_leader_id(raft_), std::memory_order_release);

            std::deque<PendingRaftCmd> batch;
            {
                std::lock_guard lock(raft_mu_);
                batch.swap(raft_queue_);
            }
            bool submitted = false;
            for (auto& cmd : batch) {
                if (cmd.promise.has_value()) {
                    auto* ctx = new RaftClientCtx{std::move(*cmd.promise), cmd.wake_fd};
                    if (consensus_submit(raft_, cmd.payload.data(), cmd.payload.size(), ctx,
                                         on_raft_client_done) != 0) {
                        ctx->promise.set_value("-TRYAGAIN Group 0 proposal rejected\r\n");
                        detail::wake_fd_signal(ctx->wake_fd);
                        delete ctx;
                    } else {
                        submitted = true;
                    }
                } else if (leader) {
                    if (consensus_submit(raft_, cmd.payload.data(), cmd.payload.size(), nullptr,
                                         on_raft_internal_done) == 0) {
                        submitted = true;
                    }
                }
            }
            if (submitted)
                consensus_poll();

            std::unique_lock lock(raft_mu_);
            raft_cv_.wait_for(lock, std::chrono::milliseconds(1), [&] {
                return raft_stop_.load(std::memory_order_acquire) || !raft_queue_.empty();
            });
        }

        std::deque<PendingRaftCmd> leftover;
        {
            std::lock_guard lock(raft_mu_);
            raft_closed_ = true;
            leftover.swap(raft_queue_);
        }
        for (auto& cmd : leftover) {
            if (cmd.promise.has_value()) {
                cmd.promise->set_value("-TRYAGAIN shutting down\r\n");
                detail::wake_fd_signal(cmd.wake_fd);
            }
        }

        is_raft_leader_.store(false, std::memory_order_release);
        raft_leader_id_.store(0, std::memory_order_release);
        consensus_close(raft_);
        raft_ = nullptr;
    }
#endif

    void publish_snapshot_locked() {
        auto next = std::make_shared<const Group0State>(state_);
        std::lock_guard lock(snap_mu_);
        snapshot_ = std::move(next);
    }

    void publish_snapshot_copy(Group0State&& s) {
        auto next = std::make_shared<const Group0State>(std::move(s));
        std::lock_guard lock(snap_mu_);
        snapshot_ = std::move(next);
    }

    static bool is_g0_readonly_op(View op) {
        return op == "G0.STATE" || op == "G0.TOPOLOGY" || op == "G0.CLUSTER_SLOTS" ||
               op == "G0.CLUSTER_NODES" || op == "G0.CLUSTER_INFO";
    }

    std::string apply_local_locked(const Args& args, uint64_t now_ms) {
        if (args.empty())
            return "-ERR empty group0 command\r\n";
        const std::string op = upper(args[0]);
        if (op == "G0.STATE")
            return bulk(state_.snapshot());
        if (op == "G0.INIT") {
            Args rewritten = args;
            rewritten[0] = "G0.INIT_PARTITIONS";
            std::string rep = state_.apply(rewritten, now_ms);
            if (!rep.empty() && rep[0] != '-')
                publish_snapshot_locked();
            return rep;
        }
        if (op == "G0.LEAVE_ISR") {
            if (args.size() != 3)
                return "-ERR usage: G0.LEAVE_ISR partition_id node_id\r\n";
            uint32_t pid = 0;
            int nid = 0;
            auto r1 = std::from_chars(args[1].data(), args[1].data() + args[1].size(), pid);
            auto r2 = std::from_chars(args[2].data(), args[2].data() + args[2].size(), nid);
            if (r1.ec != std::errc{} || r1.ptr != args[1].data() + args[1].size() ||
                pid >= state_.partitions.size())
                return "-ERR invalid partition_id\r\n";
            if (r2.ec != std::errc{} || r2.ptr != args[2].data() + args[2].size() || nid <= 0)
                return "-ERR invalid node_id\r\n";
            auto& part = state_.partitions[pid];
            if (nid == part.primary_node)
                return "-ERR cannot remove primary from ISR\r\n";
            if (part.isr.size() <= 1 &&
                std::find(part.isr.begin(), part.isr.end(), nid) != part.isr.end())
                return "-ERR cannot leave ISR empty\r\n";
            if (std::erase(part.isr, nid) > 0) {
                ++state_.topology_epoch;
                publish_snapshot_locked();
            }
            return "+OK\r\n";
        }
        if ((op == "G0.FAILOVER" || op == "G0.PROMOTE") && args.size() == 4 &&
            detail::is_all_digits(args[3])) {
            uint64_t override_now = now_ms;
            auto r = std::from_chars(args[3].data(), args[3].data() + args[3].size(), override_now);
            if (r.ec != std::errc{} || r.ptr != args[3].data() + args[3].size())
                return "-ERR invalid now_ms\r\n";
            Args trimmed = {args[0], args[1], args[2]};
            std::string rep = state_.apply(trimmed, override_now);
            if (!rep.empty() && rep[0] != '-')
                publish_snapshot_locked();
            return rep;
        }
        std::string rep = state_.apply(args, now_ms);
        if (!rep.empty() && rep[0] != '-' && !is_g0_readonly_op(op))
            publish_snapshot_locked();
        return rep;
    }

    std::string forward_to_voter(const Args& args) {
        const int pref = leader_id();
        if (use_raft_ && pref <= 0)
            return "-TRYAGAIN Group 0 leader election in progress\r\n";
        std::vector<repl::ReplEndpoint> order;
        order.reserve(cfg_.g0_voters.size());
        for (const auto& ep : cfg_.g0_voters) {
            if (ep.node_id == pref && ep.node_id != cfg_.node_id)
                order.push_back(ep);
        }
        if (!use_raft_) {
            for (const auto& ep : cfg_.g0_voters) {
                if (ep.node_id != pref && ep.node_id != cfg_.node_id)
                    order.push_back(ep);
            }
        }
        for (const auto& ep : order) {
            if (auto rep = detail::send_g0_rpc(ep.host, ep.port, args, 1200))
                return *rep;
        }
        return "-TRYAGAIN Group 0 voter unreachable\r\n";
    }

    std::string execute_internal(const Args& args, uint64_t now_ms) {
        if (is_leader()) {
#ifdef TOWER_RAFT
            if (use_raft_) {
                submit_raft_internal(args, now_ms);
                return "+OK\r\n";
            }
#endif
            std::lock_guard lock(state_mu_);
            return apply_local_locked(args, now_ms);
        }
        return forward_to_voter(args);
    }

    void sync_remote_snapshot() {
        if (is_leader() || use_raft_)
            return;
        auto rep = forward_to_voter({"G0.STATE"});
        auto body = detail::extract_resp_bulk(rep);
        if (!body)
            return;
        try {
            Group0State tmp;
            tmp.restore(*body);
            publish_snapshot_copy(std::move(tmp));
        } catch (...) {
        }
    }

    void sync_transport_peers(const Group0State& snap) {
        if (!transport_)
            return;
        for (const auto& [nid, ninfo] : snap.nodes) {
            if (nid != cfg_.node_id && ninfo.repl_port > 0)
                (void)transport_->add_peer(repl::ReplEndpoint{nid, ninfo.host, ninfo.repl_port});
        }
    }

    void process_queued_commands() {
        std::deque<PendingCmd> batch;
        {
            std::lock_guard lock(cmd_mu_);
            batch.swap(cmd_queue_);
        }
        for (auto& item : batch) {
            const uint64_t now = monotonic_wall_ms();
            if (is_leader()) {
#ifdef TOWER_RAFT
                if (use_raft_) {
                    const std::string op = item.args.empty() ? "" : upper(item.args[0]);
                    if (is_g0_readonly_op(op)) {
                        std::string rep;
                        {
                            std::lock_guard lock(state_mu_);
                            rep = apply_local_locked(item.args, now);
                        }
                        item.promise.set_value(std::move(rep));
                        detail::wake_fd_signal(item.wake_fd);
                    } else {
                        const std::string frame = detail::encode_resp_array(item.args);
                        std::string payload = encode_raft_payload(now, frame);
                        enqueue_raft_client(std::move(payload), std::move(item.promise),
                                            item.wake_fd);
                    }
                    continue;
                }
#endif
                std::string rep;
                {
                    std::lock_guard lock(state_mu_);
                    rep = apply_local_locked(item.args, now);
                }
                item.promise.set_value(std::move(rep));
                detail::wake_fd_signal(item.wake_fd);
            } else {
                std::string rep = forward_to_voter(item.args);
                if (!rep.empty() && rep[0] != '-' && !item.args.empty() &&
                    !is_g0_readonly_op(upper(item.args[0]))) {
                    sync_remote_snapshot();
                }
                item.promise.set_value(std::move(rep));
                detail::wake_fd_signal(item.wake_fd);
            }
        }
    }

    void run(std::stop_token token) {
        auto last_tick = std::chrono::steady_clock::now() - std::chrono::milliseconds(100);
        while (!token.stop_requested()) {
            process_queued_commands();

            const auto steady_now = std::chrono::steady_clock::now();
            if (steady_now - last_tick >= std::chrono::milliseconds(50)) {
                last_tick = steady_now;
                if (use_raft_ && leader_id() <= 0)
                    continue;
                const uint64_t now = monotonic_wall_ms();

                // 1. Register self & send periodic heartbeats.
                auto cur = snapshot();
                if (!registered_ || !cur->nodes.contains(cfg_.node_id)) {
                    Args reg = {"G0.REGISTER",
                                std::to_string(cfg_.node_id),
                                cfg_.host,
                                std::to_string(cfg_.client_port),
                                std::to_string(cfg_.repl_port),
                                std::to_string(cfg_.owner_cores)};
                    std::string rep = execute_internal(reg, now);
                    if (rep == "+OK\r\n") {
                        registered_ = true;
                        last_heartbeat_ms_ = now;
                    }
                } else if (now - last_heartbeat_ms_ >= cfg_.heartbeat_ms) {
                    (void)execute_internal({"G0.HEARTBEAT", std::to_string(cfg_.node_id)}, now);
                    last_heartbeat_ms_ = now;
                }

                // 2. Drain pending G0.JOIN_ISR requests from local reactor owners.
                std::set<uint32_t> joins;
                {
                    std::lock_guard lock(isr_mu_);
                    joins.swap(pending_join_isr_);
                }
                for (uint32_t pid : joins) {
                    (void)execute_internal(
                        {"G0.JOIN_ISR", std::to_string(pid), std::to_string(cfg_.node_id)}, now);
                }

                // 3. Sync remote Group0State snapshot on non-leaders.
                if (!is_leader())
                    sync_remote_snapshot();

                cur = snapshot();

                // 4. Auto-initialize partitions on leader once g0_rf alive nodes have registered.
                if (is_leader() && cur->partitions.empty() && cfg_.g0_partitions > 0 &&
                    cfg_.g0_rf > 0) {
                    size_t alive_cnt = 0;
                    for (const auto& [nid, info] : cur->nodes) {
                        (void)nid;
                        if (info.alive)
                            ++alive_cnt;
                    }
                    if (alive_cnt >= cfg_.g0_rf) {
                        const std::string scheme_arg =
                            cfg_.slot_scheme == SlotScheme::crc16_16384 ? "CRC16_16384"
                                                                        : "HASH65536";
                        (void)execute_internal({"G0.INIT_PARTITIONS",
                                                std::to_string(cfg_.g0_partitions),
                                                std::to_string(cfg_.g0_rf), scheme_arg},
                                               now);
                        cur = snapshot();
                    }
                }

                // 5. Dynamically connect ReplTransport peers for all nodes in Group0State.
                sync_transport_peers(*cur);

                // 6. Renew leases for local primaries (skip while draining leadership).
                if (!draining_.load(std::memory_order_relaxed)) {
                    const uint64_t renew_interval = std::max<uint64_t>(40, cfg_.lease_ms / 3);
                    for (const auto& p : cur->partitions) {
                        if (p.primary_node == cfg_.node_id) {
                            auto& last_r = last_lease_renew_ms_[p.partition_id];
                            if (last_r == 0 || now - last_r >= renew_interval) {
                                (void)execute_internal({"G0.RENEW_LEASE",
                                                        std::to_string(p.partition_id),
                                                        std::to_string(cfg_.node_id),
                                                        std::to_string(p.epoch),
                                                        std::to_string(cfg_.lease_ms)},
                                                       now);
                                last_r = now;
                            }
                        }
                    }
                }

                // 7. Autonomous failover on Group 0 leader.
                if (is_leader() && cfg_.auto_failover && !cur->partitions.empty() &&
                    now - last_sweep_ms_ >= 100) {
                    last_sweep_ms_ = now;
                    (void)execute_internal({"G0.SWEEP_DEAD", std::to_string(now)}, now);
                    cur = snapshot();
                    auto stale = cur->stale_primaries_for_failover(now);
                    for (uint32_t pid : stale) {
                        const int target = cur->pick_failover_target(pid);
                        if (target > 0) {
                            (void)execute_internal({"G0.FAILOVER", std::to_string(pid),
                                                    std::to_string(target), std::to_string(now)},
                                                   now);
                        }
                    }
                }
            }

            std::unique_lock lock(cmd_mu_);
            cmd_cv_.wait_for(lock, std::chrono::milliseconds(20),
                             [&] { return token.stop_requested() || !cmd_queue_.empty(); });
        }

        // Fail any remaining queued commands cleanly on shutdown.
        std::deque<PendingCmd> leftover;
        {
            std::lock_guard lock(cmd_mu_);
            leftover.swap(cmd_queue_);
        }
        for (auto& item : leftover) {
            item.promise.set_value("-TRYAGAIN shutting down\r\n");
            detail::wake_fd_signal(item.wake_fd);
        }
    }

  public:
    ClusterCoordinator(ClusterCoordConfig cfg, std::shared_ptr<repl::ReplTransport> transport)
        : cfg_(std::move(cfg)), transport_(std::move(transport)),
          state_(cfg_.slot_scheme, cfg_.lease_ms, cfg_.timeout_ms) {
        snapshot_ = std::make_shared<const Group0State>(state_);

        if (!cfg_.g0_voters.empty()) {
            designated_voter_id_ = cfg_.g0_voters.front().node_id;
            for (const auto& ep : cfg_.g0_voters)
                designated_voter_id_ = std::min(designated_voter_id_, ep.node_id);
        } else {
            designated_voter_id_ = cfg_.g0_voter_id;
        }

#ifdef TOWER_RAFT
        if (cfg_.g0_raft_peers.size() == 3 && cfg_.g0_voter_id >= 1 && cfg_.g0_voter_id <= 3) {
            use_raft_ = true;
            std::string dir =
                cfg_.g0_dir.empty() ? ("/tmp/towerd-g0-" + std::to_string(cfg_.node_id)) : cfg_.g0_dir;
            std::filesystem::create_directories(dir);
            std::array<std::string, 3> addr_strs;
            for (const auto& ep : cfg_.g0_raft_peers) {
                if (ep.node_id < 1 || ep.node_id > 3)
                    throw std::invalid_argument("--g0-raft-peers IDs must be 1..3");
                addr_strs[static_cast<size_t>(ep.node_id - 1)] =
                    ep.host + ":" + std::to_string(ep.port);
            }
            std::promise<bool> open_prom;
            auto open_fut = open_prom.get_future();
            raft_thread_ = std::thread(
                [this, dir = std::move(dir), addr_strs = std::move(addr_strs),
                 open_prom = std::move(open_prom)]() mutable {
                    run_raft(std::move(dir), std::move(addr_strs), std::move(open_prom));
                });
            if (!open_fut.get()) {
                if (raft_thread_.joinable())
                    raft_thread_.join();
                throw std::runtime_error("failed to open libraft Group 0 consensus");
            }
        }
#endif
        if (!use_raft_) {
            embedded_leader_ = (cfg_.g0_voter_id > 0 && cfg_.g0_voter_id == designated_voter_id_);
        }
    }

    ~ClusterCoordinator() { stop(); }

    void start() {
        if (!worker_.joinable())
            worker_ = std::jthread([this](std::stop_token token) { run(token); });
    }

    void drain_primary_roles(uint64_t timeout_ms = 800) {
        draining_.store(true, std::memory_order_relaxed);
        auto snap = snapshot();
        if (!snap || snap->partitions.empty())
            return;

        std::vector<uint32_t> drained_pids;
        std::vector<std::future<std::string>> futures;
        for (const auto& p : snap->partitions) {
            if (p.primary_node != cfg_.node_id)
                continue;
            const int target = snap->pick_failover_target(p.partition_id);
            if (target <= 0)
                continue;
            uint32_t target_core = 0;
            if (auto nit = snap->nodes.find(target);
                nit != snap->nodes.end() && nit->second.owner_cores > 0) {
                target_core = p.partition_id % nit->second.owner_cores;
            }
            drained_pids.push_back(p.partition_id);
            auto res = submit_command(
                {"G0.REBALANCE", std::to_string(p.partition_id), std::to_string(target),
                 std::to_string(target_core)},
                -1);
            if (auto* fut = std::get_if<std::future<std::string>>(&res))
                futures.push_back(std::move(*fut));
        }

        if (drained_pids.empty())
            return;

        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
        for (;;) {
            auto cur = snapshot();
            bool still_primary = false;
            if (cur) {
                for (uint32_t pid : drained_pids) {
                    if (pid < cur->partitions.size() &&
                        cur->partitions[pid].primary_node == cfg_.node_id) {
                        still_primary = true;
                        break;
                    }
                }
            }
            if (!still_primary)
                break;
            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline)
                break;
            const auto rem =
                std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
            std::this_thread::sleep_for(std::min(std::chrono::milliseconds(20), rem));
        }
    }

    void stop() {
        if (worker_.joinable()) {
            worker_.request_stop();
            cmd_cv_.notify_all();
            worker_.join();
        }
#ifdef TOWER_RAFT
        if (raft_thread_.joinable()) {
            {
                std::lock_guard lock(raft_mu_);
                raft_stop_.store(true, std::memory_order_release);
            }
            raft_cv_.notify_one();
            raft_thread_.join();
        }
#endif
    }

    bool is_leader() const noexcept {
#ifdef TOWER_RAFT
        if (use_raft_)
            return is_raft_leader_.load(std::memory_order_acquire);
#endif
        return embedded_leader_;
    }

    int leader_id() const noexcept {
#ifdef TOWER_RAFT
        if (use_raft_)
            return raft_leader_id_.load(std::memory_order_acquire);
#endif
        return designated_voter_id_;
    }

    bool raft_enabled() const noexcept { return use_raft_; }

    std::shared_ptr<const Group0State> snapshot() const {
        std::lock_guard lock(snap_mu_);
        return snapshot_;
    }

    void request_join_isr(uint32_t partition_id) {
        {
            std::lock_guard lock(isr_mu_);
            pending_join_isr_.insert(partition_id);
        }
        cmd_cv_.notify_one();
    }

    // Submits a G0.* command. On embedded leader returns an immediate reply string;
    // on non-leaders or Raft leaders returns a future and wakes `wake_fd` on completion.
    std::variant<std::string, std::future<std::string>> submit_command(Args args, int wake_fd) {
        if (!use_raft_ && embedded_leader_) {
            std::lock_guard lock(state_mu_);
            return apply_local_locked(args, monotonic_wall_ms());
        }
#ifdef TOWER_RAFT
        if (use_raft_ && is_leader()) {
            const std::string op = args.empty() ? "" : upper(args[0]);
            if (is_g0_readonly_op(op)) {
                std::lock_guard lock(state_mu_);
                return apply_local_locked(args, monotonic_wall_ms());
            }
            return submit_raft_command(args, monotonic_wall_ms(), wake_fd);
        }
#endif
        std::promise<std::string> prom;
        auto fut = prom.get_future();
        {
            std::lock_guard lock(cmd_mu_);
            cmd_queue_.push_back(PendingCmd{std::move(args), std::move(prom), wake_fd});
        }
        cmd_cv_.notify_one();
        return fut;
    }
};

} // namespace tower::cluster
