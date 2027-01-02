// SPDX-License-Identifier: BUSL-1.1
// Non-blocking TCP/TLS-1.3-mTLS peer replication transport bridging BasicReactor's
// zero-hop replication hooks (on_send, apply_repl_batch, on_repl_ack, catchup_repl_tail)
// across nodes and multiple pinned reactor owners (M18).
#pragma once

#include "primary_backup.hpp"
#include "reactor_repl.hpp"
#ifdef TOWER_SERVER_TLS
#include <openssl/err.h>
#include <openssl/ssl.h>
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
#include <chrono>
#include <cstdint>
#include <cstring>
#include <deque>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace tower::repl {

enum class ReplWireType : uint8_t {
    hello = 1,
    batch = 2,
    ack = 3,
    catchup_req = 4,
    live_begin = 5,
    live_chunk = 6,
    live_end = 7,
    live_ack = 8,
};

struct ReplEndpoint {
    int node_id = 0;
    std::string host;
    int port = 0;
};

struct ReplInboundEvent {
    int from_node = 0;
    ReplWireType type = ReplWireType::hello;
    uint32_t partition_id = 0;
    uint64_t epoch = 0;
    uint64_t after_lsn = 0;
    std::string payload; // raw TWRPB01 or TWRACK1 frame bytes
};

inline ReplEndpoint parse_repl_endpoint(View text, bool expect_id) {
    ReplEndpoint ep;
    View addr = text;
    if (expect_id) {
        const size_t eq = text.find('=');
        if (eq == View::npos || eq == 0 || eq + 1 >= text.size())
            throw std::invalid_argument("peer spec must be ID=IP:PORT");
        int nid = 0;
        for (char c : text.substr(0, eq)) {
            if (c < '0' || c > '9')
                throw std::invalid_argument("invalid peer node ID");
            if (nid > 200000000)
                throw std::invalid_argument("peer node ID overflow");
            nid = nid * 10 + (c - '0');
        }
        if (nid <= 0)
            throw std::invalid_argument("peer node ID must be positive");
        ep.node_id = nid;
        addr = text.substr(eq + 1);
    }
    const size_t colon = addr.rfind(':');
    if (colon == View::npos || colon == 0 || colon + 1 >= addr.size())
        throw std::invalid_argument("endpoint must be IP:PORT");
    ep.host = std::string(addr.substr(0, colon));
    in_addr parsed{};
    if (inet_pton(AF_INET, ep.host.c_str(), &parsed) != 1)
        throw std::invalid_argument("endpoint host must be IPv4 address");
    int port = 0;
    for (char c : addr.substr(colon + 1)) {
        if (c < '0' || c > '9')
            throw std::invalid_argument("invalid endpoint port");
        port = port * 10 + (c - '0');
        if (port > 65535)
            throw std::invalid_argument("endpoint port out of range");
    }
    if (port < 1)
        throw std::invalid_argument("endpoint port must be 1..65535");
    ep.port = port;
    return ep;
}

inline std::vector<ReplEndpoint> parse_repl_peers_csv(View csv) {
    if (csv.empty())
        return {};
    std::vector<ReplEndpoint> peers;
    size_t pos = 0;
    while (pos <= csv.size()) {
        const size_t comma = csv.find(',', pos);
        const View tok = comma == View::npos ? csv.substr(pos) : csv.substr(pos, comma - pos);
        if (tok.empty())
            throw std::invalid_argument("empty entry in --repl-peers");
        auto ep = parse_repl_endpoint(tok, true);
        for (const auto& existing : peers) {
            if (existing.node_id == ep.node_id)
                throw std::invalid_argument("duplicate peer node ID in --repl-peers");
        }
        peers.push_back(std::move(ep));
        if (comma == View::npos)
            break;
        pos = comma + 1;
    }
    return peers;
}

inline std::string encode_repl_wire(ReplWireType type, View body) {
    if (body.size() > (64u << 20))
        throw std::length_error("replication wire frame exceeds 64 MiB");
    std::string out;
    out.reserve(5 + body.size());
    detail::append_u8(out, static_cast<uint8_t>(type));
    detail::append_u32(out, static_cast<uint32_t>(body.size()));
    out.append(body.data(), body.size());
    return out;
}

inline std::string encode_repl_hello(int node_id) {
    std::string body;
    detail::append_u32(body, static_cast<uint32_t>(node_id));
    return encode_repl_wire(ReplWireType::hello, body);
}

inline std::string encode_repl_catchup_req(uint32_t partition_id, uint64_t epoch,
                                           uint64_t after_lsn) {
    std::string body;
    detail::append_u32(body, partition_id);
    detail::append_u64(body, epoch);
    detail::append_u64(body, after_lsn);
    return encode_repl_wire(ReplWireType::catchup_req, body);
}

inline std::string encode_repl_live_begin(uint32_t partition_id, uint64_t epoch,
                                          uint64_t base_lsn) {
    std::string body;
    body.reserve(20);
    detail::append_u32(body, partition_id);
    detail::append_u64(body, epoch);
    detail::append_u64(body, base_lsn);
    return encode_repl_wire(ReplWireType::live_begin, body);
}

inline std::string encode_repl_live_chunk(uint32_t partition_id, uint64_t epoch,
                                          uint64_t chunk_seq, View live_frame) {
    std::string body;
    body.reserve(20 + live_frame.size());
    detail::append_u32(body, partition_id);
    detail::append_u64(body, epoch);
    detail::append_u64(body, chunk_seq);
    body.append(live_frame.data(), live_frame.size());
    return encode_repl_wire(ReplWireType::live_chunk, body);
}

inline std::string encode_repl_live_end(uint32_t partition_id, uint64_t epoch,
                                        uint64_t base_lsn) {
    std::string body;
    body.reserve(20);
    detail::append_u32(body, partition_id);
    detail::append_u64(body, epoch);
    detail::append_u64(body, base_lsn);
    return encode_repl_wire(ReplWireType::live_end, body);
}

inline std::string encode_repl_live_ack(uint32_t partition_id, uint64_t epoch,
                                        uint64_t next_chunk_seq) {
    std::string body;
    body.reserve(20);
    detail::append_u32(body, partition_id);
    detail::append_u64(body, epoch);
    detail::append_u64(body, next_chunk_seq);
    return encode_repl_wire(ReplWireType::live_ack, body);
}

// Per-owner lock-free-friendly inbox connecting the ReplTransport I/O thread
// directly to a pinned BasicReactor owner thread (wakes owner via pipe fd).
struct ReplOwnerQueue {
    static constexpr size_t kMaxEvents = 4096;
    static constexpr size_t kMaxBytes = 64ULL << 20; // 64 MiB hard cap per shard queue
    std::mutex mu;
    int wake_fd = -1;
    std::deque<ReplInboundEvent> events;
    size_t queued_bytes = 0;
    std::atomic<bool> has_work{false};
    std::atomic<uint64_t> dropped{0};

    void set_wake_fd(int fd) {
        std::lock_guard lock(mu);
        wake_fd = fd;
    }

    void push(ReplInboundEvent ev) {
        int fd = -1;
        {
            std::lock_guard lock(mu);
            const size_t ev_bytes = ev.payload.size() + sizeof(ReplInboundEvent);
            if (events.size() >= kMaxEvents || queued_bytes + ev_bytes > kMaxBytes) {
                dropped.fetch_add(1, std::memory_order_relaxed);
                return;
            }
            queued_bytes += ev_bytes;
            events.push_back(std::move(ev));
            has_work.store(true, std::memory_order_release);
            fd = wake_fd;
        }
        if (fd >= 0) {
            char b = 1;
            while (write(fd, &b, 1) < 0 && errno == EINTR) {}
        }
    }

    size_t drain(std::vector<ReplInboundEvent>& out, size_t max_items = 64) {
        if (!has_work.load(std::memory_order_acquire))
            return 0;
        std::lock_guard lock(mu);
        size_t n = 0;
        while (!events.empty() && n < max_items) {
            const size_t ev_bytes = events.front().payload.size() + sizeof(ReplInboundEvent);
            queued_bytes = (queued_bytes >= ev_bytes) ? (queued_bytes - ev_bytes) : 0;
            out.push_back(std::move(events.front()));
            events.pop_front();
            ++n;
        }
        has_work.store(!events.empty(), std::memory_order_release);
        return n;
    }
};

// Background non-blocking TCP (or optional TLS 1.3 mTLS) replication transport.
// Keeps the BasicReactor hot path free of socket syscalls/locks: reactors enqueue
// framed bytes into per-worker outboxes and drain their dedicated ReplOwnerQueue on wakeup.
// Supports multiple parallel I/O threads (for parallel TLS 1.3 AES-GCM crypto) and
// decoupled partition_id -> local_owner routing for declustered multi-node topologies.
class ReplTransport {
  public:
    static constexpr size_t kMaxPartitions = 4096;

  private:
    static constexpr size_t kMaxBuf = 16u << 20;
    static constexpr int kSendFlags =
#ifdef MSG_NOSIGNAL
        MSG_NOSIGNAL;
#else
        0;
#endif

    struct OutboundMsg {
        int target_node = 0; // 0 = broadcast to all configured peers
        std::string wire;
    };

    struct Link {
        int fd = -1;
        int peer_id = 0;
        bool outbound = false;
        bool connecting = false;
        bool ready = false;
        std::string in;
        std::string out;
#ifdef TOWER_SERVER_TLS
        bool tls_handshake = false;
        short tls_wait = POLLIN;
        size_t retry_write = 0;
        std::unique_ptr<SSL, decltype(&SSL_free)> ssl{nullptr, SSL_free};
#endif
        ~Link() {
#ifdef TOWER_SERVER_TLS
            ssl.reset();
#endif
            if (fd >= 0)
                close(fd);
        }
    };

    struct IoWorker {
        static constexpr size_t kMaxOutboxMsgs = 4096;
        static constexpr size_t kMaxOutboxBytes = 64ULL << 20; // 64 MiB hard cap per I/O worker
        size_t index = 0;
        int wakeup[2]{-1, -1};
        std::atomic<bool> wake_pending{false};
        std::mutex out_mu;
        std::deque<OutboundMsg> outbox;
        size_t outbox_bytes = 0;
        std::atomic<bool> out_has_work{false};
        std::mutex accept_mu;
        std::deque<int> accepted_fds;
        std::atomic<bool> has_accepted{false};
        std::atomic<bool> peers_dirty{false};
        std::set<int> reconnect_peers;
        std::set<int> removed_peers;
        std::vector<int> connected_peers;
        std::jthread thread;

        void wake() {
            if (wake_pending.exchange(true, std::memory_order_acq_rel))
                return;
            char b = 1;
            while (write(wakeup[1], &b, 1) < 0 && errno == EINTR) {}
        }

        ~IoWorker() {
            if (wakeup[0] >= 0)
                close(wakeup[0]);
            if (wakeup[1] >= 0)
                close(wakeup[1]);
        }
    };

    int self_id_;
    size_t shard_count_;
    size_t io_thread_count_;
    ReplEndpoint listen_ep_;
    mutable std::mutex peers_mu_;
    std::vector<ReplEndpoint> peers_;
    mutable std::mutex conn_mu_;
    std::vector<std::shared_ptr<ReplOwnerQueue>> queues_;
    std::vector<std::unique_ptr<IoWorker>> io_workers_;
    int listen_fd_ = -1;
    std::atomic<size_t> next_accept_worker_{0};

    mutable std::mutex part_map_mu_;
    std::array<std::atomic<int32_t>, kMaxPartitions> part_to_owner_{};
    std::vector<std::atomic<int32_t>> owner_to_part_;

#ifdef TOWER_SERVER_TLS
    std::shared_ptr<SSL_CTX> server_ctx_;
    std::shared_ptr<SSL_CTX> client_ctx_;
    bool use_tls_ = false;
#endif

    size_t worker_for_peer(int node_id) const noexcept {
        return static_cast<size_t>(node_id > 0 ? node_id : 0) % io_workers_.size();
    }

    void enqueue_out(int target_node, std::string wire) {
        const size_t msg_bytes = wire.size() + sizeof(OutboundMsg);
        if (target_node == 0) {
            for (size_t i = 0; i < io_workers_.size(); ++i) {
                auto& w = *io_workers_[i];
                bool pushed = false;
                {
                    std::lock_guard lock(w.out_mu);
                    if (w.outbox.size() < IoWorker::kMaxOutboxMsgs &&
                        w.outbox_bytes + msg_bytes <= IoWorker::kMaxOutboxBytes) {
                        w.outbox_bytes += msg_bytes;
                        w.outbox.push_back(OutboundMsg{
                            0, (i + 1 == io_workers_.size()) ? std::move(wire) : wire});
                        w.out_has_work.store(true, std::memory_order_release);
                        pushed = true;
                    }
                }
                if (pushed)
                    w.wake();
            }
            return;
        }
        auto& w = *io_workers_[worker_for_peer(target_node)];
        bool pushed = false;
        {
            std::lock_guard lock(w.out_mu);
            if (w.outbox.size() < IoWorker::kMaxOutboxMsgs &&
                w.outbox_bytes + msg_bytes <= IoWorker::kMaxOutboxBytes) {
                w.outbox_bytes += msg_bytes;
                w.outbox.push_back(OutboundMsg{target_node, std::move(wire)});
                w.out_has_work.store(true, std::memory_order_release);
                pushed = true;
            }
        }
        if (pushed)
            w.wake();
    }

    static void set_nb_nodelay(int fd) {
        if (fcntl(fd, F_SETFL, O_NONBLOCK) < 0)
            throw std::runtime_error("repl transport nonblocking");
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    }

    static int bind_listener(const ReplEndpoint& ep) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0)
            throw std::runtime_error("repl transport socket");
        set_nb_nodelay(fd);
        int one = 1;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(static_cast<uint16_t>(ep.port));
        if (inet_pton(AF_INET, ep.host.c_str(), &addr.sin_addr) != 1) {
            close(fd);
            throw std::invalid_argument("invalid repl listen IPv4");
        }
        if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) || listen(fd, 64)) {
            int err = errno;
            close(fd);
            throw std::runtime_error("repl transport bind/listen failed: " +
                                     std::string(std::strerror(err)));
        }
        return fd;
    }

    void wake_all_io() {
        for (auto& w : io_workers_)
            w->wake();
    }

#ifdef TOWER_SERVER_TLS
    static std::shared_ptr<SSL_CTX> make_tls_ctx(const SSL_METHOD* method, const char* pem,
                                                 const char* ca) {
        std::shared_ptr<SSL_CTX> ctx(SSL_CTX_new(method), SSL_CTX_free);
        if (!ctx || SSL_CTX_set_min_proto_version(ctx.get(), TLS1_3_VERSION) != 1 ||
            SSL_CTX_set_num_tickets(ctx.get(), 0) != 1)
            throw std::runtime_error("repl mTLS context setup failed");
        SSL_CTX_set_session_cache_mode(ctx.get(), SSL_SESS_CACHE_OFF);
        SSL_CTX_set_mode(ctx.get(), SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
        SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
        SSL_CTX_set_default_passwd_cb(ctx.get(), [](char*, int, int, void*) { return 0; });
        if (SSL_CTX_use_certificate_chain_file(ctx.get(), pem) != 1 ||
            SSL_CTX_use_PrivateKey_file(ctx.get(), pem, SSL_FILETYPE_PEM) != 1 ||
            SSL_CTX_check_private_key(ctx.get()) != 1 ||
            SSL_CTX_load_verify_locations(ctx.get(), ca, nullptr) != 1)
            throw std::runtime_error("invalid repl mTLS credentials");
        return ctx;
    }
#endif

    void route_frame(Link& link, ReplWireType type, View body) {
        switch (type) {
        case ReplWireType::hello: {
            if (body.size() == 4) {
                const uint32_t nid = detail::take_u32(body);
                if (nid > 0 && nid <= static_cast<uint32_t>(std::numeric_limits<int>::max()))
                    link.peer_id = static_cast<int>(nid);
            }
            return;
        }
        case ReplWireType::batch: {
            auto decoded = ReplBatch::try_decode(body);
            if (!decoded)
                return;
            const int32_t owner = owner_for_partition(decoded->partition_id);
            if (owner < 0 || static_cast<size_t>(owner) >= shard_count_)
                return;
            frames_received.fetch_add(1, std::memory_order_relaxed);
            ReplInboundEvent ev;
            ev.from_node = link.peer_id;
            ev.type = ReplWireType::batch;
            ev.partition_id = decoded->partition_id;
            ev.epoch = decoded->epoch;
            ev.after_lsn = decoded->lsn;
            ev.payload.assign(body.data(), body.size());
            queues_[static_cast<size_t>(owner)]->push(std::move(ev));
            return;
        }
        case ReplWireType::ack: {
            auto decoded = Ack::try_decode(body);
            if (!decoded)
                return;
            const int32_t owner = owner_for_partition(decoded->partition_id);
            if (owner < 0 || static_cast<size_t>(owner) >= shard_count_)
                return;
            frames_received.fetch_add(1, std::memory_order_relaxed);
            ReplInboundEvent ev;
            ev.from_node = decoded->node_id;
            ev.type = ReplWireType::ack;
            ev.partition_id = decoded->partition_id;
            ev.epoch = decoded->epoch;
            ev.after_lsn = decoded->lsn;
            ev.payload.assign(body.data(), body.size());
            queues_[static_cast<size_t>(owner)]->push(std::move(ev));
            return;
        }
        case ReplWireType::catchup_req: {
            if (body.size() != 20 || link.peer_id <= 0)
                return;
            const uint32_t pid = detail::take_u32(body);
            const uint64_t ep = detail::take_u64(body);
            const uint64_t after = detail::take_u64(body);
            const int32_t owner = owner_for_partition(pid);
            if (owner < 0 || static_cast<size_t>(owner) >= shard_count_)
                return;
            ReplInboundEvent ev;
            ev.from_node = link.peer_id;
            ev.type = ReplWireType::catchup_req;
            ev.partition_id = pid;
            ev.epoch = ep;
            ev.after_lsn = after;
            queues_[static_cast<size_t>(owner)]->push(std::move(ev));
            return;
        }
        case ReplWireType::live_begin: {
            if (body.size() != 20)
                return;
            const uint32_t pid = detail::take_u32(body);
            const uint64_t ep = detail::take_u64(body);
            const uint64_t base_lsn = detail::take_u64(body);
            const int32_t owner = owner_for_partition(pid);
            if (owner < 0 || static_cast<size_t>(owner) >= shard_count_)
                return;
            frames_received.fetch_add(1, std::memory_order_relaxed);
            ReplInboundEvent ev;
            ev.from_node = link.peer_id;
            ev.type = ReplWireType::live_begin;
            ev.partition_id = pid;
            ev.epoch = ep;
            ev.after_lsn = base_lsn;
            queues_[static_cast<size_t>(owner)]->push(std::move(ev));
            return;
        }
        case ReplWireType::live_chunk: {
            if (body.size() < 20)
                return;
            const uint32_t pid = detail::take_u32(body);
            const uint64_t ep = detail::take_u64(body);
            const uint64_t chunk_seq = detail::take_u64(body);
            const int32_t owner = owner_for_partition(pid);
            if (owner < 0 || static_cast<size_t>(owner) >= shard_count_)
                return;
            frames_received.fetch_add(1, std::memory_order_relaxed);
            ReplInboundEvent ev;
            ev.from_node = link.peer_id;
            ev.type = ReplWireType::live_chunk;
            ev.partition_id = pid;
            ev.epoch = ep;
            ev.after_lsn = chunk_seq;
            ev.payload.assign(body.data(), body.size());
            queues_[static_cast<size_t>(owner)]->push(std::move(ev));
            return;
        }
        case ReplWireType::live_end: {
            if (body.size() != 20)
                return;
            const uint32_t pid = detail::take_u32(body);
            const uint64_t ep = detail::take_u64(body);
            const uint64_t base_lsn = detail::take_u64(body);
            const int32_t owner = owner_for_partition(pid);
            if (owner < 0 || static_cast<size_t>(owner) >= shard_count_)
                return;
            frames_received.fetch_add(1, std::memory_order_relaxed);
            ReplInboundEvent ev;
            ev.from_node = link.peer_id;
            ev.type = ReplWireType::live_end;
            ev.partition_id = pid;
            ev.epoch = ep;
            ev.after_lsn = base_lsn;
            queues_[static_cast<size_t>(owner)]->push(std::move(ev));
            return;
        }
        case ReplWireType::live_ack: {
            if (body.size() != 20 || link.peer_id <= 0)
                return;
            const uint32_t pid = detail::take_u32(body);
            const uint64_t ep = detail::take_u64(body);
            const uint64_t next_seq = detail::take_u64(body);
            const int32_t owner = owner_for_partition(pid);
            if (owner < 0 || static_cast<size_t>(owner) >= shard_count_)
                return;
            frames_received.fetch_add(1, std::memory_order_relaxed);
            ReplInboundEvent ev;
            ev.from_node = link.peer_id;
            ev.type = ReplWireType::live_ack;
            ev.partition_id = pid;
            ev.epoch = ep;
            ev.after_lsn = next_seq;
            queues_[static_cast<size_t>(owner)]->push(std::move(ev));
            return;
        }
        }
    }

    bool parse_link(Link& link) {
        while (link.in.size() >= 5) {
            View hdr(link.in.data(), 5);
            const uint8_t raw_type = detail::take_u8(hdr);
            const uint32_t len = detail::take_u32(hdr);
            if (raw_type < 1 || raw_type > 8 || len > (64u << 20))
                return false;
            if (link.in.size() < 5u + len)
                break;
            View body(link.in.data() + 5, len);
            route_frame(link, static_cast<ReplWireType>(raw_type), body);
            link.in.erase(0, 5u + len);
        }
        return link.in.size() <= kMaxBuf;
    }

    bool pump_link(Link& link, short revents) {
        if (revents & (POLLERR | POLLNVAL))
            return false;
        if (link.connecting) {
            if (!(revents & (POLLOUT | POLLHUP)))
                return true;
            int err = 0;
            socklen_t elen = sizeof(err);
            if (getsockopt(link.fd, SOL_SOCKET, SO_ERROR, &err, &elen) != 0 || err != 0)
                return false;
            link.connecting = false;
#ifdef TOWER_SERVER_TLS
            if (use_tls_) {
                link.ssl.reset(SSL_new(client_ctx_.get()));
                if (!link.ssl || SSL_set_fd(link.ssl.get(), link.fd) != 1)
                    return false;
                SSL_set_connect_state(link.ssl.get());
                link.tls_handshake = true;
                link.tls_wait = POLLOUT;
                return true;
            }
#endif
            link.ready = true;
            link.out += encode_repl_hello(self_id_);
        }
#ifdef TOWER_SERVER_TLS
        if (use_tls_ && link.tls_handshake) {
            ERR_clear_error();
            int rc = link.outbound ? SSL_connect(link.ssl.get()) : SSL_accept(link.ssl.get());
            if (rc == 1) {
                link.tls_handshake = false;
                link.tls_wait = 0;
                link.ready = true;
                link.out += encode_repl_hello(self_id_);
            } else {
                int err = SSL_get_error(link.ssl.get(), rc);
                if (err == SSL_ERROR_WANT_READ) {
                    link.tls_wait = POLLIN;
                    return true;
                }
                if (err == SSL_ERROR_WANT_WRITE) {
                    link.tls_wait = POLLOUT;
                    return true;
                }
                return false;
            }
        }
        if (use_tls_) {
            link.tls_wait = 0;
            if (!link.out.empty()) {
                ERR_clear_error();
                const size_t chunk =
                    link.retry_write ? std::min(link.retry_write, link.out.size()) : link.out.size();
                int rc = SSL_write(link.ssl.get(), link.out.data(), static_cast<int>(chunk));
                if (rc > 0) {
                    link.retry_write = 0;
                    link.out.erase(0, static_cast<size_t>(rc));
                } else {
                    int err = SSL_get_error(link.ssl.get(), rc);
                    if (err == SSL_ERROR_WANT_WRITE || err == SSL_ERROR_WANT_READ) {
                        link.retry_write = chunk;
                        link.tls_wait = (err == SSL_ERROR_WANT_READ) ? POLLIN : POLLOUT;
                    } else {
                        return false;
                    }
                }
            }
            if (!link.retry_write && ((revents & (POLLIN | POLLHUP)) || SSL_pending(link.ssl.get()) > 0)) {
                char buf[16384];
                for (;;) {
                    ERR_clear_error();
                    int rc = SSL_read(link.ssl.get(), buf, sizeof(buf));
                    if (rc > 0) {
                        link.in.append(buf, static_cast<size_t>(rc));
                        if (!parse_link(link))
                            return false;
                        if (SSL_pending(link.ssl.get()) == 0)
                            break;
                    } else {
                        int err = SSL_get_error(link.ssl.get(), rc);
                        if (err == SSL_ERROR_WANT_READ) {
                            link.tls_wait |= POLLIN;
                            break;
                        }
                        if (err == SSL_ERROR_WANT_WRITE) {
                            link.tls_wait |= POLLOUT;
                            break;
                        }
                        return false;
                    }
                }
            }
            return true;
        }
#endif
        if (revents & (POLLIN | POLLHUP)) {
            char buf[16384];
            for (;;) {
                ssize_t n = recv(link.fd, buf, sizeof(buf), 0);
                if (n > 0) {
                    link.in.append(buf, static_cast<size_t>(n));
                    if (!parse_link(link))
                        return false;
                } else if (n == 0) {
                    return false;
                } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    break;
                } else if (errno == EINTR) {
                    continue;
                } else {
                    return false;
                }
            }
        }
        if (!link.out.empty()) {
            while (!link.out.empty()) {
                ssize_t n = send(link.fd, link.out.data(), link.out.size(), kSendFlags);
                if (n > 0) {
                    link.out.erase(0, static_cast<size_t>(n));
                } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                    break;
                } else if (n < 0 && errno == EINTR) {
                    continue;
                } else {
                    return false;
                }
            }
        }
        return true;
    }

    std::unique_ptr<Link> start_connect(const ReplEndpoint& ep) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0)
            return nullptr;
        try {
            set_nb_nodelay(fd);
        } catch (...) {
            close(fd);
            return nullptr;
        }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(static_cast<uint16_t>(ep.port));
        if (inet_pton(AF_INET, ep.host.c_str(), &addr.sin_addr) != 1) {
            close(fd);
            return nullptr;
        }
        auto link = std::make_unique<Link>();
        link->fd = fd;
        link->peer_id = ep.node_id;
        link->outbound = true;
        int rc = connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        if (rc == 0) {
            link->connecting = false;
#ifdef TOWER_SERVER_TLS
            if (use_tls_) {
                link->ssl.reset(SSL_new(client_ctx_.get()));
                if (!link->ssl || SSL_set_fd(link->ssl.get(), fd) != 1)
                    return nullptr;
                SSL_set_connect_state(link->ssl.get());
                link->tls_handshake = true;
                link->tls_wait = POLLOUT;
                return link;
            }
#endif
            link->ready = true;
            link->out += encode_repl_hello(self_id_);
            return link;
        }
        if (errno == EINPROGRESS) {
            link->connecting = true;
            return link;
        }
        return nullptr;
    }

    std::unique_ptr<Link> make_inbound_link(int fd) {
        auto link = std::make_unique<Link>();
        link->fd = fd;
        link->outbound = false;
#ifdef TOWER_SERVER_TLS
        if (use_tls_) {
            link->ssl.reset(SSL_new(server_ctx_.get()));
            if (!link->ssl || SSL_set_fd(link->ssl.get(), fd) != 1)
                return nullptr;
            SSL_set_accept_state(link->ssl.get());
            link->tls_handshake = true;
            link->tls_wait = POLLIN;
        } else
#endif
        {
            link->ready = true;
            link->out += encode_repl_hello(self_id_);
        }
        return link;
    }

    void sync_connected_peers(IoWorker& worker,
                              const std::map<int, std::unique_ptr<Link>>& outbound,
                              std::vector<int>& cached) {
        std::vector<int> cur;
        cur.reserve(outbound.size());
        for (const auto& [pid, link] : outbound) {
            if (link && link->ready)
                cur.push_back(pid);
        }
        if (cur != cached) {
            cached = cur;
            std::lock_guard lock(conn_mu_);
            worker.connected_peers = cur;
        }
    }

    void run_worker(size_t worker_idx, std::stop_token token) {
        auto& worker = *io_workers_[worker_idx];
        const bool owns_listener = (worker_idx == 0);
        std::map<int, std::unique_ptr<Link>> outbound;
        std::vector<std::unique_ptr<Link>> inbound;
        std::vector<ReplEndpoint> local_peers;
        {
            std::lock_guard lock(peers_mu_);
            local_peers = peers_;
        }
        std::vector<int> cached_connected;
        auto last_connect = std::chrono::steady_clock::now() - std::chrono::seconds(1);

        while (!token.stop_requested()) {
            bool force_connect = false;
            if (worker.peers_dirty.load(std::memory_order_acquire)) {
                std::set<int> to_reconnect;
                std::set<int> to_remove;
                {
                    std::lock_guard lock(peers_mu_);
                    local_peers = peers_;
                    to_reconnect.swap(worker.reconnect_peers);
                    to_remove.swap(worker.removed_peers);
                    worker.peers_dirty.store(false, std::memory_order_release);
                }
                for (int pid : to_remove) {
                    outbound.erase(pid);
                    std::erase_if(inbound, [pid](const std::unique_ptr<Link>& l) {
                        return l && l->peer_id == pid;
                    });
                }
                for (int pid : to_reconnect)
                    outbound.erase(pid);
                force_connect = true;
            }

            if (worker.has_accepted.load(std::memory_order_acquire)) {
                std::deque<int> fds;
                {
                    std::lock_guard lock(worker.accept_mu);
                    fds.swap(worker.accepted_fds);
                    worker.has_accepted.store(false, std::memory_order_release);
                }
                for (int fd : fds) {
                    if (auto link = make_inbound_link(fd))
                        inbound.push_back(std::move(link));
                }
            }

            const auto now = std::chrono::steady_clock::now();
            if (force_connect || now - last_connect >= std::chrono::milliseconds(100)) {
                last_connect = now;
                for (const auto& ep : local_peers) {
                    if (ep.node_id == self_id_)
                        continue;
                    if (worker_for_peer(ep.node_id) != worker_idx)
                        continue;
                    if (!outbound.contains(ep.node_id)) {
                        if (auto link = start_connect(ep))
                            outbound.emplace(ep.node_id, std::move(link));
                    }
                }
            }
            sync_connected_peers(worker, outbound, cached_connected);

            if (worker.out_has_work.load(std::memory_order_acquire)) {
                std::deque<OutboundMsg> batch;
                {
                    std::lock_guard lock(worker.out_mu);
                    batch.swap(worker.outbox);
                    worker.outbox_bytes = 0;
                    worker.out_has_work.store(false, std::memory_order_release);
                }
                for (auto& msg : batch) {
                    if (msg.target_node == 0) {
                        for (auto& [pid, link] : outbound) {
                            if (link && link->ready && link->out.size() + msg.wire.size() <= kMaxBuf)
                                link->out += msg.wire;
                        }
                    } else if (auto it = outbound.find(msg.target_node);
                               it != outbound.end() && it->second && it->second->ready &&
                               it->second->out.size() + msg.wire.size() <= kMaxBuf) {
                        it->second->out += msg.wire;
                    }
                }
            }

            std::vector<pollfd> pfds;
            if (owns_listener)
                pfds.push_back({listen_fd_, POLLIN, 0});
            const size_t wake_pfd_idx = pfds.size();
            pfds.push_back({worker.wakeup[0], POLLIN, 0});
            bool any_buffered = false;
            std::vector<int> out_ids;
            out_ids.reserve(outbound.size());
            for (const auto& [pid, link] : outbound) {
                short mask = 0;
                if (link->connecting) {
                    mask = POLLOUT;
#ifdef TOWER_SERVER_TLS
                } else if (use_tls_ && link->tls_handshake) {
                    mask = link->tls_wait ? link->tls_wait : POLLOUT;
                } else if (use_tls_) {
                    if (link->tls_wait)
                        mask |= link->tls_wait;
                    if (!link->retry_write)
                        mask |= POLLIN;
                    if (!link->out.empty())
                        mask |= POLLOUT;
                    if (!link->retry_write && SSL_pending(link->ssl.get()) > 0)
                        any_buffered = true;
#endif
                } else {
                    mask = POLLIN;
                    if (!link->out.empty())
                        mask |= POLLOUT;
                }
                pfds.push_back({link->fd, mask, 0});
                out_ids.push_back(pid);
            }
            const size_t polled_inbound = inbound.size();
            for (const auto& link : inbound) {
                short mask = 0;
#ifdef TOWER_SERVER_TLS
                if (use_tls_ && link->tls_handshake) {
                    mask = link->tls_wait ? link->tls_wait : POLLIN;
                } else if (use_tls_) {
                    if (link->tls_wait)
                        mask |= link->tls_wait;
                    if (!link->retry_write)
                        mask |= POLLIN;
                    if (!link->out.empty())
                        mask |= POLLOUT;
                    if (!link->retry_write && SSL_pending(link->ssl.get()) > 0)
                        any_buffered = true;
                } else
#endif
                {
                    mask = POLLIN;
                    if (!link->out.empty())
                        mask |= POLLOUT;
                }
                pfds.push_back({link->fd, mask, 0});
            }

            poll(pfds.data(), pfds.size(), any_buffered ? 0 : 2);

            if (pfds[wake_pfd_idx].revents & POLLIN) {
                char buf[256];
                while (read(worker.wakeup[0], buf, sizeof(buf)) > 0) {}
                worker.wake_pending.store(false, std::memory_order_release);
            }
            if (owns_listener && (pfds[0].revents & POLLIN)) {
                for (;;) {
                    int fd = accept(listen_fd_, nullptr, nullptr);
                    if (fd < 0)
                        break;
                    try {
                        set_nb_nodelay(fd);
                    } catch (...) {
                        close(fd);
                        continue;
                    }
                    const size_t target_w =
                        next_accept_worker_.fetch_add(1, std::memory_order_relaxed) %
                        io_workers_.size();
                    if (target_w == 0) {
                        if (auto link = make_inbound_link(fd))
                            inbound.push_back(std::move(link));
                    } else {
                        auto& dst = *io_workers_[target_w];
                        {
                            std::lock_guard lock(dst.accept_mu);
                            dst.accepted_fds.push_back(fd);
                            dst.has_accepted.store(true, std::memory_order_release);
                        }
                        dst.wake();
                    }
                }
            }

            size_t idx = wake_pfd_idx + 1;
            for (int pid : out_ids) {
                short rev = pfds[idx++].revents;
                auto it = outbound.find(pid);
                if (it != outbound.end() && !pump_link(*it->second, rev))
                    outbound.erase(it);
            }
            for (size_t pfd_i = 0, in_i = 0; pfd_i < polled_inbound; ++pfd_i) {
                short rev = pfds[idx + pfd_i].revents;
                if (!pump_link(*inbound[in_i], rev))
                    inbound.erase(inbound.begin() + static_cast<ptrdiff_t>(in_i));
                else
                    ++in_i;
            }
            sync_connected_peers(worker, outbound, cached_connected);
        }
        {
            std::lock_guard lock(conn_mu_);
            worker.connected_peers.clear();
        }
    }

  public:
    std::atomic<uint64_t> frames_sent{0};
    std::atomic<uint64_t> frames_received{0};

    ReplTransport(int self_id, size_t shard_count, ReplEndpoint listen_ep,
                  std::vector<ReplEndpoint> peers, size_t io_threads = 1,
                  bool auto_bind_default = true)
        : self_id_(self_id), shard_count_(shard_count),
          io_thread_count_(std::clamp<size_t>(io_threads ? io_threads : 1, 1, 16)),
          listen_ep_(std::move(listen_ep)), peers_(std::move(peers)),
          owner_to_part_(shard_count) {
        if (self_id_ <= 0 || shard_count_ == 0)
            throw std::invalid_argument("invalid ReplTransport config");
        for (size_t p = 0; p < kMaxPartitions; ++p)
            part_to_owner_[p].store(
                (auto_bind_default && p < shard_count_) ? static_cast<int32_t>(p) : -1,
                std::memory_order_relaxed);
        for (size_t o = 0; o < shard_count_; ++o)
            owner_to_part_[o].store(auto_bind_default ? static_cast<int32_t>(o) : -1,
                                    std::memory_order_relaxed);
        io_workers_.reserve(io_thread_count_);
        for (size_t i = 0; i < io_thread_count_; ++i) {
            auto w = std::make_unique<IoWorker>();
            w->index = i;
            if (pipe(w->wakeup))
                throw std::runtime_error("repl transport wakeup pipe");
            if (fcntl(w->wakeup[0], F_SETFL, O_NONBLOCK) ||
                fcntl(w->wakeup[1], F_SETFL, O_NONBLOCK))
                throw std::runtime_error("repl transport wakeup nonblocking");
            io_workers_.push_back(std::move(w));
        }
#ifdef TOWER_SERVER_TLS
        const char* pem = std::getenv("TOWER_PEER_PEM");
        const char* ca = std::getenv("TOWER_PEER_CA");
        if (pem && *pem) {
            if (!ca || !*ca)
                throw std::invalid_argument("TOWER_PEER_PEM requires TOWER_PEER_CA");
            server_ctx_ = make_tls_ctx(TLS_server_method(), pem, ca);
            client_ctx_ = make_tls_ctx(TLS_client_method(), pem, ca);
            use_tls_ = true;
        }
#endif
        queues_.reserve(shard_count_);
        for (size_t i = 0; i < shard_count_; ++i)
            queues_.push_back(std::make_shared<ReplOwnerQueue>());
        listen_fd_ = bind_listener(listen_ep_);
    }

    ~ReplTransport() {
        stop();
        if (listen_fd_ >= 0)
            close(listen_fd_);
    }

    size_t io_threads() const noexcept { return io_thread_count_; }

    int32_t owner_for_partition(uint32_t pid) const noexcept {
        if (pid >= kMaxPartitions)
            return -1;
        return part_to_owner_[pid].load(std::memory_order_acquire);
    }

    int32_t partition_for_owner(size_t owner) const noexcept {
        if (owner >= owner_to_part_.size())
            return -1;
        return owner_to_part_[owner].load(std::memory_order_acquire);
    }

    int32_t ensure_partition_owner(uint32_t pid) {
        if (pid >= kMaxPartitions)
            return -1;
        const int32_t existing = part_to_owner_[pid].load(std::memory_order_acquire);
        if (existing >= 0)
            return existing;
        std::lock_guard lock(part_map_mu_);
        const int32_t again = part_to_owner_[pid].load(std::memory_order_relaxed);
        if (again >= 0)
            return again;
        // Prefer exact 1:1 pid == owner when free.
        if (pid < shard_count_ && owner_to_part_[pid].load(std::memory_order_relaxed) < 0) {
            owner_to_part_[pid].store(static_cast<int32_t>(pid), std::memory_order_release);
            part_to_owner_[pid].store(static_cast<int32_t>(pid), std::memory_order_release);
            return static_cast<int32_t>(pid);
        }
        for (size_t o = 0; o < shard_count_; ++o) {
            if (owner_to_part_[o].load(std::memory_order_relaxed) < 0) {
                owner_to_part_[o].store(static_cast<int32_t>(pid), std::memory_order_release);
                part_to_owner_[pid].store(static_cast<int32_t>(o), std::memory_order_release);
                return static_cast<int32_t>(o);
            }
        }
        return -1;
    }

    void release_partition_owner(uint32_t pid, size_t owner) {
        if (pid >= kMaxPartitions || owner >= shard_count_)
            return;
        std::lock_guard lock(part_map_mu_);
        if (part_to_owner_[pid].load(std::memory_order_relaxed) == static_cast<int32_t>(owner))
            part_to_owner_[pid].store(-1, std::memory_order_release);
        if (owner_to_part_[owner].load(std::memory_order_relaxed) == static_cast<int32_t>(pid))
            owner_to_part_[owner].store(-1, std::memory_order_release);
    }

    bool bind_partition_exact(uint32_t pid, size_t owner) {
        if (pid >= kMaxPartitions || owner >= shard_count_)
            return false;
        std::lock_guard lock(part_map_mu_);
        if (part_to_owner_[pid].load(std::memory_order_relaxed) >= 0 ||
            owner_to_part_[owner].load(std::memory_order_relaxed) >= 0)
            return false;
        part_to_owner_[pid].store(static_cast<int32_t>(owner), std::memory_order_release);
        owner_to_part_[owner].store(static_cast<int32_t>(pid), std::memory_order_release);
        return true;
    }

    void attach_owner(size_t owner, int wake_fd) {
        if (owner >= queues_.size())
            throw std::out_of_range("invalid repl owner index");
        queues_[owner]->set_wake_fd(wake_fd);
    }

    ReplOwnerQueue& queue(size_t owner) { return *queues_.at(owner); }
    bool tls_enabled() const noexcept {
#ifdef TOWER_SERVER_TLS
        return use_tls_;
#else
        return false;
#endif
    }

    void start() {
        for (size_t i = 0; i < io_workers_.size(); ++i) {
            if (!io_workers_[i]->thread.joinable()) {
                io_workers_[i]->thread = std::jthread(
                    [this, i](std::stop_token token) { run_worker(i, token); });
            }
        }
    }

    void stop() {
        for (auto& w : io_workers_) {
            if (w->thread.joinable())
                w->thread.request_stop();
        }
        wake_all_io();
        for (auto& w : io_workers_) {
            if (w->thread.joinable())
                w->thread.join();
        }
    }

    void broadcast_batch(View encoded_batch) {
        enqueue_out(0, encode_repl_wire(ReplWireType::batch, encoded_batch));
        frames_sent.fetch_add(1, std::memory_order_relaxed);
    }

    void send_batch_to(int target_node, View encoded_batch) {
        enqueue_out(target_node, encode_repl_wire(ReplWireType::batch, encoded_batch));
        frames_sent.fetch_add(1, std::memory_order_relaxed);
    }

    void send_ack(int target_node, const Ack& ack) {
        enqueue_out(target_node, encode_repl_wire(ReplWireType::ack, ack.encode()));
        frames_sent.fetch_add(1, std::memory_order_relaxed);
    }

    void send_catchup_req(int target_node, uint32_t partition_id, uint64_t epoch,
                          uint64_t after_lsn) {
        enqueue_out(target_node, encode_repl_catchup_req(partition_id, epoch, after_lsn));
    }

    bool send_live_begin(int target_node, uint32_t partition_id, uint64_t epoch,
                         uint64_t base_lsn) {
        if (target_node <= 0 || target_node == self_id_ || partition_id >= kMaxPartitions)
            return false;
        enqueue_out(target_node, encode_repl_live_begin(partition_id, epoch, base_lsn));
        frames_sent.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    bool send_live_chunk(int target_node, uint32_t partition_id, uint64_t epoch,
                         uint64_t chunk_seq, View live_frame) {
        if (target_node <= 0 || target_node == self_id_ || partition_id >= kMaxPartitions ||
            live_frame.size() > (64u << 20) - 20u)
            return false;
        enqueue_out(target_node,
                    encode_repl_live_chunk(partition_id, epoch, chunk_seq, live_frame));
        frames_sent.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    bool send_live_end(int target_node, uint32_t partition_id, uint64_t epoch,
                       uint64_t base_lsn) {
        if (target_node <= 0 || target_node == self_id_ || partition_id >= kMaxPartitions)
            return false;
        enqueue_out(target_node, encode_repl_live_end(partition_id, epoch, base_lsn));
        frames_sent.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    bool send_live_ack(int target_node, uint32_t partition_id, uint64_t epoch,
                       uint64_t next_chunk_seq) {
        if (target_node <= 0 || target_node == self_id_ || partition_id >= kMaxPartitions)
            return false;
        enqueue_out(target_node, encode_repl_live_ack(partition_id, epoch, next_chunk_seq));
        frames_sent.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    bool add_peer(ReplEndpoint ep) {
        if (ep.node_id <= 0 || ep.node_id == self_id_ || ep.host.empty() || ep.port < 1 ||
            ep.port > 65535)
            return false;
        const size_t widx = worker_for_peer(ep.node_id);
        {
            std::lock_guard lock(peers_mu_);
            bool found = false;
            for (auto& existing : peers_) {
                if (existing.node_id == ep.node_id) {
                    if (existing.host == ep.host && existing.port == ep.port)
                        return false;
                    existing.host = std::move(ep.host);
                    existing.port = ep.port;
                    for (auto& w : io_workers_)
                        w->removed_peers.erase(ep.node_id);
                    io_workers_[widx]->reconnect_peers.insert(ep.node_id);
                    found = true;
                    break;
                }
            }
            if (!found) {
                bool was_removed = false;
                for (auto& w : io_workers_)
                    was_removed |= (w->removed_peers.erase(ep.node_id) > 0);
                if (was_removed)
                    io_workers_[widx]->reconnect_peers.insert(ep.node_id);
                peers_.push_back(std::move(ep));
            }
            for (auto& w : io_workers_)
                w->peers_dirty.store(true, std::memory_order_release);
        }
        wake_all_io();
        return true;
    }

    bool remove_peer(int node_id) {
        if (node_id <= 0 || node_id == self_id_)
            return false;
        {
            std::lock_guard lock(peers_mu_);
            auto it = std::find_if(peers_.begin(), peers_.end(),
                                   [node_id](const ReplEndpoint& ep) { return ep.node_id == node_id; });
            if (it == peers_.end())
                return false;
            peers_.erase(it);
            for (auto& w : io_workers_) {
                w->reconnect_peers.erase(node_id);
                w->removed_peers.insert(node_id);
                w->peers_dirty.store(true, std::memory_order_release);
            }
        }
        wake_all_io();
        return true;
    }

    std::vector<int> connected_peers() const {
        std::vector<int> merged;
        {
            std::lock_guard lock(conn_mu_);
            for (const auto& w : io_workers_)
                merged.insert(merged.end(), w->connected_peers.begin(), w->connected_peers.end());
        }
        std::sort(merged.begin(), merged.end());
        return merged;
    }
};

} // namespace tower::repl
