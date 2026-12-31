// SPDX-License-Identifier: BUSL-1.1
// Group-0 Raft control plane + Unified Circular-Log Primary-Backup replication server (tower_pb).
// Combines a single libraft Group 0 metadata cluster with per-partition 1x-write-amplification
// primary-backup replication over Engine::Format::ring (file or SPDK NVMe), per-namespace
// durability tiers (durable / periodic / async), monotonic leader-lease reads, bounded tail
// delta catchup, snapshot-free live-record partition streaming, and native TLS 1.3 mTLS.
#include "cluster_topology.hpp"
#include "consensus.h"
#include "crc32c.hpp"
#include "group0.hpp"
#include "namespace_config.hpp"
#include "primary_backup.hpp"
#include "resp.hpp"
#ifdef TOWER_SERVER_TLS
#include "native_tls.hpp"
#include "peer_tls.hpp"
#include <openssl/err.h>
#include <openssl/ssl.h>
#endif
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unordered_map>
#include <vector>

using namespace tower;
using namespace tower::cluster;
using namespace tower::repl;

namespace {

#ifdef MSG_NOSIGNAL
constexpr int kSendFlags = MSG_NOSIGNAL;
#else
constexpr int kSendFlags = 0;
#endif

constexpr size_t kMaxPeerFrameBytes = 16ULL << 20;
constexpr size_t kMaxPeerBufferBytes = 32ULL << 20;
constexpr uint64_t kWriteTimeoutMs = 5000;
constexpr uint64_t kRebalTimeoutMs = 10000;
constexpr uint64_t kReconnectIntervalMs = 100;

enum PeerMsgType : uint8_t {
    MSG_HELLO = 1,
    MSG_REPL_BATCH = 2,
    MSG_REPL_ACK = 3,
    MSG_CATCHUP_REQ = 4,
    MSG_LIVE_BEGIN = 5,
    MSG_LIVE_CHUNK = 6,
    MSG_LIVE_END = 7,
    MSG_REBAL_SYNC_REQ = 8,
    MSG_REBAL_SYNC_DONE = 9,
    MSG_LEASE_RENEW_REQ = 10,
    MSG_HEARTBEAT_REQ = 11,
    MSG_SET_ISR_REQ = 12,
};

uint64_t time_ms() {
    return monotonic_wall_ms();
}

int repl_port(int base_port, int node_id) {
    return base_port + 20 + node_id;
}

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

void set_nonblock_nodelay(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
        throw std::system_error(errno, std::generic_category(), "fcntl O_NONBLOCK");
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

bool connect_succeeded(int fd) {
    int err = 0;
    socklen_t len = sizeof(err);
    return getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) == 0 && err == 0;
}

template <class T> bool parse_num(View s, T& value) {
    if (s.empty())
        return false;
    auto end = s.data() + s.size();
    auto r = std::from_chars(s.data(), end, value);
    return r.ec == std::errc{} && r.ptr == end;
}

bool parse_version(View s, uint64_t& value) {
    if (s.empty() || s.front() < '0' || s.front() > '9')
        return false;
    if (s.size() > 1 && s.front() == '0')
        return false;
    return parse_num(s, value);
}

std::optional<uint64_t> parse_expiry(View input, uint64_t now, bool seconds) {
    int64_t value = 0;
    if (!parse_num(input, value) || (input.size() > 1 && input.front() == '0') ||
        input.starts_with("-0"))
        return std::nullopt;
    const int64_t scale = seconds ? 1000 : 1;
    if (value < INT64_MIN / scale)
        return std::nullopt;
    if (value <= 0)
        return 0;
    if (now > static_cast<uint64_t>(INT64_MAX) ||
        static_cast<uint64_t>(value) > (static_cast<uint64_t>(INT64_MAX) - now) /
                                           static_cast<uint64_t>(scale))
        return std::nullopt;
    return now + static_cast<uint64_t>(value) * static_cast<uint64_t>(scale);
}

std::string encode_resp_cmd(const std::vector<std::string>& parts) {
    std::string out = "*" + std::to_string(parts.size()) + "\r\n";
    for (const auto& p : parts)
        out += bulk(p);
    return out;
}

std::string encode_peer_frame(PeerMsgType type, View body) {
    const uint32_t payload_len = static_cast<uint32_t>(1 + body.size());
    std::string out;
    out.reserve(4 + payload_len);
    append_u32(out, payload_len);
    out.push_back(static_cast<char>(type));
    out.append(body.data(), body.size());
    return out;
}

uint8_t take_u8(View& data) {
    if (data.empty())
        throw std::runtime_error("short u8");
    uint8_t v = static_cast<uint8_t>(static_cast<unsigned char>(data[0]));
    data.remove_prefix(1);
    return v;
}

// Persistent per-partition watermark file (<dir>/p<pid>.meta) written strictly AFTER Engine::commit()
// so its (epoch, durable_lsn) can never exceed what is durable on disk.
struct PartitionMetaFile {
    static constexpr std::string_view kMagic = "TWPM0001";
    static constexpr size_t kSize = 28;
    int fd = -1;

    PartitionMetaFile() = default;
    ~PartitionMetaFile() {
        if (fd >= 0)
            close(fd);
    }
    PartitionMetaFile(const PartitionMetaFile&) = delete;
    PartitionMetaFile& operator=(const PartitionMetaFile&) = delete;

    void open_path(const std::string& path) {
        if (fd >= 0)
            close(fd);
        fd = open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600);
        if (fd < 0)
            throw std::system_error(errno, std::generic_category(), "open partition meta " + path);
    }

    std::optional<std::pair<uint64_t, uint64_t>> read_watermark() const {
        if (fd < 0)
            return std::nullopt;
        char buf[kSize];
        ssize_t n = pread(fd, buf, kSize, 0);
        if (n != static_cast<ssize_t>(kSize))
            return std::nullopt;
        View v(buf, kSize);
        if (!v.starts_with(kMagic))
            return std::nullopt;
        View body = v.substr(0, kSize - 4);
        View crc_v = v.substr(kSize - 4, 4);
        uint32_t expected = take_u32(crc_v);
        if (crc32c::compute(body) != expected)
            return std::nullopt;
        body.remove_prefix(kMagic.size());
        uint64_t epoch = take_u64(body);
        uint64_t lsn = take_u64(body);
        if (epoch == 0)
            return std::nullopt;
        return std::pair{epoch, lsn};
    }

    void write_watermark(uint64_t epoch, uint64_t durable_lsn, bool sync_file = false) const {
        if (fd < 0)
            return;
        std::string buf;
        buf.reserve(kSize);
        buf.append(kMagic.data(), kMagic.size());
        append_u64(buf, epoch);
        append_u64(buf, durable_lsn);
        uint32_t crc = crc32c::compute(buf);
        append_u32(buf, crc);
        size_t written = 0;
        while (written < buf.size()) {
            ssize_t n = pwrite(fd, buf.data() + written, buf.size() - written,
                               static_cast<off_t>(written));
            if (n < 0) {
                if (errno == EINTR)
                    continue;
                throw std::system_error(errno, std::generic_category(), "pwrite partition meta");
            }
            if (n == 0)
                throw std::runtime_error("short pwrite partition meta");
            written += static_cast<size_t>(n);
        }
        if (sync_file && fsync(fd) != 0)
            throw std::system_error(errno, std::generic_category(), "fsync partition meta");
    }
};

struct ClientPeer {
    std::string in, out;
    bool pending = false;
    bool auth = false;
    bool alive = true;
#ifdef TOWER_SERVER_TLS
    std::unique_ptr<NativeTls> tls;
#endif
};

#ifdef TOWER_SERVER_TLS
std::shared_ptr<SSL_CTX> make_peer_ssl_ctx(const SSL_METHOD* method, const char* pem,
                                           const char* ca) {
    std::shared_ptr<SSL_CTX> ctx(SSL_CTX_new(method), SSL_CTX_free);
    if (!ctx || SSL_CTX_set_min_proto_version(ctx.get(), TLS1_3_VERSION) != 1 ||
        SSL_CTX_set_num_tickets(ctx.get(), 0) != 1)
        throw std::runtime_error("peer mTLS context setup failed");
    SSL_CTX_set_session_cache_mode(ctx.get(), SSL_SESS_CACHE_OFF);
    SSL_CTX_set_mode(ctx.get(), SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
    SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
    SSL_CTX_set_default_passwd_cb(ctx.get(), [](char*, int, int, void*) { return 0; });
    if (SSL_CTX_use_certificate_chain_file(ctx.get(), pem) != 1 ||
        SSL_CTX_use_PrivateKey_file(ctx.get(), pem, SSL_FILETYPE_PEM) != 1 ||
        SSL_CTX_check_private_key(ctx.get()) != 1 ||
        SSL_CTX_load_verify_locations(ctx.get(), ca, nullptr) != 1)
        throw std::runtime_error("invalid peer mTLS credentials");
    return ctx;
}
#endif

struct PeerLink {
    int fd = -1;
    int remote_id = 0;
    bool inbound = false;
    bool connecting = false;
    bool handshaking = false;
    bool ready = false;
    short tls_wait = 0;
    size_t retry_write = 0;
    std::string in;
    std::string out;
#ifdef TOWER_SERVER_TLS
    std::unique_ptr<SSL, decltype(&SSL_free)> ssl{nullptr, SSL_free};
#endif

    ~PeerLink() { close_link(); }

    void close_link() {
#ifdef TOWER_SERVER_TLS
        ssl.reset();
#endif
        if (fd >= 0) {
            close(fd);
            fd = -1;
        }
        connecting = false;
        handshaking = false;
        ready = false;
        tls_wait = 0;
        retry_write = 0;
        in.clear();
        out.clear();
    }
};

struct PendingWrite {
    std::shared_ptr<ClientPeer> client;
    uint32_t partition_id = 0;
    uint64_t epoch = 0;
    uint64_t lsn = 0;
    ReplTier tier = ReplTier::durable;
    std::string reply;
    uint64_t started_ms = 0;
};

struct PendingRebalance {
    uint64_t request_id = 0;
    std::shared_ptr<ClientPeer> client;
    std::string frame;
    uint32_t partition_id = 0;
    int old_primary = 0;
    int target_node = 0;
    uint64_t started_ms = 0;
};

struct LiveImportBuffer {
    bool active = false;
    uint32_t expected_chunks = 0;
    LivePartitionStream stream;
};

struct PartitionRuntime {
    uint32_t pid = 0;
    std::string path;
    bool external_device = false;
    std::unique_ptr<Device> io;
    std::unique_ptr<Engine> db;
    std::unique_ptr<PartitionReplica> replica;
    std::unique_ptr<QuorumTracker> quorum;
    PartitionMetaFile meta;
    uint64_t last_g0_lease_until = 0;
    uint64_t last_lease_req_ms = 0;
    uint64_t pending_lease_req_ms = 0;
    uint64_t last_flush_ms = 0;
    uint64_t pending_flush_interval_ms = 0;
    uint64_t last_catchup_req_ms = 0;
    std::unordered_map<int, uint64_t> last_live_export_ms;
    bool catchup_needed = false;
    LiveImportBuffer live_in;

    void compact(uint64_t now) {
        if (db && (db->needs_cleaning() || db->copying())) {
            db->checkpoint();
            while (db->copying())
                db->maintain(now, 64);
        }
    }
};

struct PbNode {
    int node_id = 1;
    int base_port = 17000;
    std::string data_dir;
    std::string bind_ip = "127.0.0.1";
    std::array<std::string, voters_per_group> hosts{"127.0.0.1", "127.0.0.1", "127.0.0.1"};

    uint32_t configured_partitions = 6;
    uint32_t owner_cores = 2;
    SlotScheme configured_scheme = SlotScheme::crc16_16384;
    uint64_t lease_ms = 500;
    uint64_t default_flush_ms = 50;
    size_t pages_per_part = 16384;
    size_t max_keys_per_part = 8192;
    size_t cache_mib = 0;
    size_t tail_entries = 1024;
    size_t tail_bytes = 64ULL << 20;
    bool direct = false;
    bool word_index = false;
    bool using_nvme = false;

    NamespaceTable namespaces;
    Group0State g0;
    std::array<std::string, 1024> g0_replies;
    size_t g0_reply_cursor = 0;
    ConsensusGroup* g0_raft = nullptr;
    bool internal_g0_pending = false;
    std::deque<std::vector<std::string>> g0_internal_queue;
    uint64_t last_bootstrap_try_ms = 0;
    uint64_t last_heartbeat_req_ms = 0;

    std::vector<std::unique_ptr<Device>> nvme_slices;
#ifdef TOWER_SPDK
    std::shared_ptr<NvmeAdmin> nvme_admin;
#endif
#ifdef TOWER_SERVER_TLS
    std::unique_ptr<PeerTlsBridge> g0_peer_tls;
    std::shared_ptr<SSL_CTX> repl_server_ctx;
    std::shared_ptr<SSL_CTX> repl_client_ctx;
    bool peer_tls_enabled = false;
#endif

    std::map<uint32_t, std::unique_ptr<PartitionRuntime>> parts;
    std::map<int, std::unique_ptr<PeerLink>> outbound;
    std::vector<std::unique_ptr<PeerLink>> inbound;
    uint64_t last_reconnect_ms = 0;

    std::deque<PendingWrite> pending_writes;
    std::unordered_map<uint64_t, PendingRebalance> pending_rebalances;
    uint64_t next_rebal_req_id = 1;

    // Node-level operational counters for INFO.
    uint64_t repl_batches_sent = 0;
    uint64_t repl_batches_applied = 0;
    uint64_t delta_catchups = 0;
    uint64_t live_exports = 0;
    uint64_t live_imports = 0;

    explicit PbNode(SlotScheme scheme, uint64_t lease_duration_ms)
        : configured_scheme(scheme), lease_ms(lease_duration_ms), g0(scheme, lease_duration_ms, 3000) {}

    bool is_g0_leader() const { return g0_raft && consensus_is_leader(g0_raft); }
    int g0_leader_id() const { return g0_raft ? consensus_leader_id(g0_raft) : 0; }

    ReplTier resolve_tier(View key, uint64_t& flush_interval_out) const {
        flush_interval_out = default_flush_ms;
        const size_t colon = key.find(':');
        if (colon != View::npos && colon > 0) {
            std::string ns_name(key.substr(0, colon));
            if (auto it = g0.namespaces.find(ns_name); it != g0.namespaces.end()) {
                if (it->second.flush_interval_ms > 0)
                    flush_interval_out = it->second.flush_interval_ms;
                switch (it->second.durability) {
                case DurabilityTier::durable:
                    return ReplTier::durable;
                case DurabilityTier::periodic:
                    return ReplTier::periodic;
                case DurabilityTier::async:
                    return ReplTier::async;
                }
            }
        }
        if (const auto* pol = namespaces.match(key)) {
            if (pol->flush_interval_ms > 0)
                flush_interval_out = pol->flush_interval_ms;
            switch (pol->durability) {
            case NamespaceDurability::durable:
                return ReplTier::durable;
            case NamespaceDurability::periodic:
                return ReplTier::periodic;
            case NamespaceDurability::async:
                return ReplTier::async;
            }
        }
        return ReplTier::durable;
    }

    std::optional<uint64_t> resolve_default_deadline(View key, uint64_t now,
                                                     bool& overflowed) const {
        overflowed = false;
        uint64_t ttl_ms = 0;
        const size_t colon = key.find(':');
        if (colon != View::npos && colon > 0) {
            std::string ns_name(key.substr(0, colon));
            if (auto it = g0.namespaces.find(ns_name); it != g0.namespaces.end())
                ttl_ms = it->second.default_ttl_ms;
        }
        if (!ttl_ms) {
            if (const auto* pol = namespaces.match(key))
                ttl_ms = pol->default_ttl_ms;
        }
        if (!ttl_ms)
            return std::nullopt;
        if (now > static_cast<uint64_t>(INT64_MAX) ||
            ttl_ms > static_cast<uint64_t>(INT64_MAX) - now) {
            overflowed = true;
            return std::nullopt;
        }
        return now + ttl_ms;
    }

    PartitionRuntime& ensure_partition(uint32_t pid, uint64_t initial_epoch);
    void reconcile_partitions(uint64_t now);
    bool send_to_peer(int peer_id, PeerMsgType type, View body);
    void broadcast_batch(const PartitionPlacement& pl, View encoded_batch);
    void complete_pending_writes(uint32_t pid);
    void fail_pending_writes_for_partition(uint32_t pid, View err);
    void handle_peer_message(int from_id, PeerMsgType type, View body, uint64_t now);
    void start_live_sync_to(uint32_t pid, int target_node, uint64_t request_id, int notify_node,
                            uint64_t now);
    void on_rebal_sync_done(uint64_t request_id, bool ok);
    void submit_internal_g0(const std::vector<std::string>& cmd);
    void drain_internal_g0();
    void tick(uint64_t now);
};

struct G0ClientSubmitCtx {
    std::shared_ptr<ClientPeer> client;
};

struct G0InternalSubmitCtx {
    PbNode* node = nullptr;
};

void on_g0_client_done(void* ctx, int status, const void* result) {
    std::unique_ptr<G0ClientSubmitCtx> ptr(static_cast<G0ClientSubmitCtx*>(ctx));
    ptr->client->pending = false;
    if (status || !result)
        ptr->client->out = "-TRYAGAIN Group 0 quorum unavailable\r\n";
    else
        ptr->client->out = *static_cast<const std::string*>(result);
}

void on_g0_internal_done(void* ctx, int /*status*/, const void* /*result*/) {
    std::unique_ptr<G0InternalSubmitCtx> ptr(static_cast<G0InternalSubmitCtx*>(ctx));
    ptr->node->internal_g0_pending = false;
    ptr->node->drain_internal_g0();
}

void submit_g0_client(PbNode& node, std::shared_ptr<ClientPeer> client, View resp_frame) {
    auto payload = encode_raft_payload(time_ms(), resp_frame);
    auto* ctx = new G0ClientSubmitCtx{client};
    client->pending = true;
    int rc = consensus_submit(node.g0_raft, payload.data(), payload.size(), ctx, on_g0_client_done);
    if (rc) {
        client->pending = false;
        client->out = "-TRYAGAIN Group 0 proposal rejected\r\n";
        delete ctx;
    }
}

void PbNode::submit_internal_g0(const std::vector<std::string>& cmd) {
    if (!is_g0_leader())
        return;
    if (g0_internal_queue.size() < 64 &&
        std::find(g0_internal_queue.begin(), g0_internal_queue.end(), cmd) ==
            g0_internal_queue.end()) {
        g0_internal_queue.push_back(cmd);
    }
    drain_internal_g0();
}

void PbNode::drain_internal_g0() {
    if (!is_g0_leader() || internal_g0_pending || g0_internal_queue.empty())
        return;
    auto cmd = std::move(g0_internal_queue.front());
    g0_internal_queue.pop_front();
    std::string frame = encode_resp_cmd(cmd);
    auto payload = encode_raft_payload(time_ms(), frame);
    auto* ctx = new G0InternalSubmitCtx{this};
    internal_g0_pending = true;
    int rc = consensus_submit(g0_raft, payload.data(), payload.size(), ctx, on_g0_internal_done);
    if (rc) {
        internal_g0_pending = false;
        delete ctx;
    }
}

bool device_is_blank(Device& dev) {
    auto head = dev.read(0, 2);
    return head.find_first_not_of('\0') == std::string::npos;
}

PartitionRuntime& PbNode::ensure_partition(uint32_t pid, uint64_t initial_epoch) {
    if (auto it = parts.find(pid); it != parts.end())
        return *it->second;

    auto rt = std::make_unique<PartitionRuntime>();
    rt->pid = pid;
    const auto idx_layout = word_index ? Engine::RingIndex::word : Engine::RingIndex::standard;

    bool create_fresh = false;
    if (pid < nvme_slices.size() && nvme_slices[pid]) {
        rt->io = std::move(nvme_slices[pid]);
        rt->external_device = true;
        create_fresh = device_is_blank(*rt->io);
    } else {
        rt->path = data_dir + "/p" + std::to_string(pid) + ".db";
        rt->io = open_file(rt->path, pages_per_part, direct);
        create_fresh = rt->io->created;
    }
    if (cache_mib) {
        const size_t total_pages = cache_mib * (1048576 / page);
        const size_t per_part =
            (total_pages / std::max<uint32_t>(1, configured_partitions)) & ~size_t{7};
        if (per_part >= 8)
            rt->io->configure_cache(per_part);
    }
    rt->db = std::make_unique<Engine>(*rt->io, max_keys_per_part, create_fresh,
                                      Engine::Format::ring, std::nullopt, idx_layout);
    rt->db->enable_expiry_budget(8);
    rt->meta.open_path(data_dir + "/p" + std::to_string(pid) + ".meta");

    const uint64_t start_epoch = std::max<uint64_t>(1, initial_epoch);
    rt->replica = std::make_unique<PartitionReplica>(node_id, pid, *rt->db, ReplicaRole::backup,
                                                     start_epoch, lease_ms, tail_entries,
                                                     tail_bytes);
    if (!create_fresh) {
        if (auto wm = rt->meta.read_watermark()) {
            const uint64_t restored_epoch = std::max(wm->first, start_epoch);
            rt->replica->install_imported_state(restored_epoch, wm->second);
        }
    }
    rt->quorum = std::make_unique<QuorumTracker>(node_id, std::vector<int>{node_id});
    rt->last_flush_ms = time_ms();
    rt->catchup_needed = true;

    auto& ref = *rt;
    parts.emplace(pid, std::move(rt));
    return ref;
}

void start_outbound_connect(PbNode& node, int peer_id);

void PbNode::reconcile_partitions(uint64_t now) {
    for (const auto& p : g0.partitions) {
        auto& rt = ensure_partition(p.partition_id, p.epoch);
        auto& rep = *rt.replica;

        if (p.primary_node == node_id) {
            const bool newly_primary =
                (rep.role() != ReplicaRole::primary) || (rep.current_epoch() < p.epoch);
            if (newly_primary) {
                fail_pending_writes_for_partition(p.partition_id, "-TRYAGAIN epoch changed\r\n");
                rep.promote_primary(p.epoch, now);
                rt.quorum->set_isr(node_id, p.isr);
                rt.last_g0_lease_until = 0;
                rt.last_lease_req_ms = 0;
                rt.pending_lease_req_ms = 0;
                rt.catchup_needed = false;
            } else {
                if (rt.quorum->isr() != p.isr)
                    rt.quorum->set_isr(node_id, p.isr);
                if (p.lease_until_ms > rt.last_g0_lease_until) {
                    rt.last_g0_lease_until = p.lease_until_ms;
                    const uint64_t anchor_ms = rt.pending_lease_req_ms ? rt.pending_lease_req_ms : now;
                    rt.pending_lease_req_ms = 0;
                    rep.renew_lease(anchor_ms);
                }
            }
        } else {
            const bool was_primary = (rep.role() == ReplicaRole::primary);
            if (was_primary || rep.current_epoch() < p.epoch) {
                rep.step_down(p.epoch);
                if (was_primary)
                    fail_pending_writes_for_partition(p.partition_id,
                                                      "-TRYAGAIN stepped down\r\n");
                rt.last_g0_lease_until = 0;
                rt.pending_lease_req_ms = 0;
                rt.catchup_needed = true;
                rt.last_catchup_req_ms = 0;
            }
        }
    }
}

bool PbNode::send_to_peer(int peer_id, PeerMsgType type, View body) {
    if (peer_id == node_id || peer_id < 1 || peer_id > 3)
        return false;
    auto it = outbound.find(peer_id);
    if (it == outbound.end() || !it->second || it->second->fd < 0) {
        start_outbound_connect(*this, peer_id);
        it = outbound.find(peer_id);
        if (it == outbound.end() || !it->second || it->second->fd < 0)
            return false;
    }
    auto& link = *it->second;
    if (link.out.size() + body.size() + 8 > kMaxPeerBufferBytes)
        return false;
    link.out += encode_peer_frame(type, body);
    return true;
}

void PbNode::broadcast_batch(const PartitionPlacement& pl, View encoded_batch) {
    for (int rid : pl.replicas) {
        if (rid == node_id)
            continue;
        send_to_peer(rid, MSG_REPL_BATCH, encoded_batch);
    }
    ++repl_batches_sent;
}

void PbNode::complete_pending_writes(uint32_t pid) {
    auto pit = parts.find(pid);
    if (pit == parts.end())
        return;
    auto& quorum = *pit->second->quorum;
    for (auto it = pending_writes.begin(); it != pending_writes.end();) {
        if (it->partition_id == pid &&
            quorum.is_committed(it->epoch, it->lsn, it->tier)) {
            if (it->client && it->client->alive) {
                it->client->pending = false;
                it->client->out += it->reply;
            }
            it = pending_writes.erase(it);
        } else {
            ++it;
        }
    }
}

void PbNode::fail_pending_writes_for_partition(uint32_t pid, View err) {
    for (auto it = pending_writes.begin(); it != pending_writes.end();) {
        if (it->partition_id == pid) {
            if (it->client && it->client->alive) {
                it->client->pending = false;
                it->client->out.append(err.data(), err.size());
            }
            it = pending_writes.erase(it);
        } else {
            ++it;
        }
    }
}

void PbNode::start_live_sync_to(uint32_t pid, int target_node, uint64_t request_id,
                                int notify_node, uint64_t now) {
    auto pit = parts.find(pid);
    if (pit == parts.end() || target_node == node_id) {
        if (request_id != 0) {
            if (notify_node == node_id) {
                on_rebal_sync_done(request_id, false);
            } else {
                std::string body;
                append_u64(body, request_id);
                body.push_back(0);
                send_to_peer(notify_node, MSG_REBAL_SYNC_DONE, body);
            }
        }
        return;
    }

    auto& rt = *pit->second;
    rt.compact(now);
    auto stream = rt.replica->export_live_partition(now, 1024);
    rt.meta.write_watermark(stream.epoch, stream.base_lsn, false);

    // MSG_LIVE_BEGIN: [4B pid][8B epoch][8B base_lsn][8B total_records][4B chunk_count]
    std::string begin_body;
    append_u32(begin_body, stream.partition_id);
    append_u64(begin_body, stream.epoch);
    append_u64(begin_body, stream.base_lsn);
    append_u64(begin_body, stream.total_records);
    append_u32(begin_body, static_cast<uint32_t>(stream.encoded_chunks.size()));
    bool queued = send_to_peer(target_node, MSG_LIVE_BEGIN, begin_body);

    for (const auto& chunk : stream.encoded_chunks) {
        if (!queued)
            break;
        std::string cbody;
        cbody.reserve(4 + chunk.size());
        append_u32(cbody, stream.partition_id);
        cbody.append(chunk.data(), chunk.size());
        queued = send_to_peer(target_node, MSG_LIVE_CHUNK, cbody);
    }

    // MSG_LIVE_END: [4B pid][8B epoch][8B base_lsn][8B request_id][4B notify_node]
    if (queued) {
        std::string end_body;
        append_u32(end_body, stream.partition_id);
        append_u64(end_body, stream.epoch);
        append_u64(end_body, stream.base_lsn);
        append_u64(end_body, request_id);
        append_u32(end_body, static_cast<uint32_t>(notify_node));
        queued = send_to_peer(target_node, MSG_LIVE_END, end_body);
    }

    if (queued) {
        ++live_exports;
    } else if (request_id != 0) {
        if (notify_node == node_id) {
            on_rebal_sync_done(request_id, false);
        } else {
            std::string body;
            append_u64(body, request_id);
            body.push_back(0);
            (void)send_to_peer(notify_node, MSG_REBAL_SYNC_DONE, body);
        }
    }
}

void PbNode::on_rebal_sync_done(uint64_t request_id, bool ok) {
    auto it = pending_rebalances.find(request_id);
    if (it == pending_rebalances.end())
        return;
    PendingRebalance pr = std::move(it->second);
    pending_rebalances.erase(it);
    if (!pr.client || !pr.client->alive)
        return;
    if (!ok || !is_g0_leader()) {
        pr.client->pending = false;
        pr.client->out = "-TRYAGAIN rebalance live sync failed\r\n";
        return;
    }
    submit_g0_client(*this, pr.client, pr.frame);
}

void PbNode::handle_peer_message(int from_id, PeerMsgType type, View body, uint64_t now) {
    try {
        switch (type) {
        case MSG_HELLO:
            return;

        case MSG_REPL_BATCH: {
            auto decoded = ReplBatch::try_decode(body);
            if (!decoded)
                return;
            if (decoded->partition_id >= g0.partitions.size())
                return;
            auto& rt = ensure_partition(decoded->partition_id, decoded->epoch);
            const uint64_t prev_epoch = rt.replica->current_epoch();
            rt.compact(now);
            auto res = rt.replica->apply_backup(body, now);
            if (res.ok() && res.ack) {
                ++repl_batches_applied;
                if (res.ack->durable)
                    rt.meta.write_watermark(res.ack->epoch, res.ack->lsn, false);
                else
                    rt.pending_flush_interval_ms =
                        rt.pending_flush_interval_ms ? std::min(rt.pending_flush_interval_ms, default_flush_ms)
                                                     : default_flush_ms;
                std::string ack_body;
                append_u32(ack_body, static_cast<uint32_t>(res.ack->node_id));
                append_u32(ack_body, res.ack->partition_id);
                append_u64(ack_body, res.ack->epoch);
                append_u64(ack_body, res.ack->lsn);
                ack_body.push_back(res.ack->durable ? 1 : 0);
                int target = from_id > 0 ? from_id : g0.partitions[decoded->partition_id].primary_node;
                send_to_peer(target, MSG_REPL_ACK, ack_body);
            } else if (res.status == ApplyStatus::out_of_order_lsn) {
                // Ignore already-applied duplicate frames at the same epoch (e.g. concurrent
                // live broadcast overlapping a delta catchup slice).
                if (decoded->epoch == prev_epoch && decoded->lsn <= rt.replica->last_lsn())
                    return;
                // Avoid catchup storms while a live import is already in flight or recently requested.
                if (rt.live_in.active || (rt.last_catchup_req_ms && now < rt.last_catchup_req_ms + 50))
                    return;
                // Request delta catchup (or live stream on post-epoch-advance LSN divergence).
                int target = from_id > 0 ? from_id : g0.partitions[decoded->partition_id].primary_node;
                std::string req;
                append_u32(req, decoded->partition_id);
                append_u64(req, rt.replica->current_epoch());
                append_u64(req, rt.replica->last_lsn());
                const bool diverged =
                    (decoded->epoch > prev_epoch) && (decoded->lsn <= rt.replica->last_lsn());
                req.push_back(diverged ? 1 : 0);
                if (send_to_peer(target, MSG_CATCHUP_REQ, req))
                    rt.last_catchup_req_ms = now;
            }
            return;
        }

        case MSG_REPL_ACK: {
            ReplAck ack;
            ack.node_id = static_cast<int>(take_u32(body));
            ack.partition_id = take_u32(body);
            ack.epoch = take_u64(body);
            ack.lsn = take_u64(body);
            ack.durable = take_u8(body) != 0;
            auto pit = parts.find(ack.partition_id);
            if (pit == parts.end())
                return;
            auto& rt = *pit->second;
            if (rt.replica->role() != ReplicaRole::primary)
                return;
            (void)rt.quorum->record_ack(ack);
            complete_pending_writes(ack.partition_id);

            // If this caught-up replica is not yet in Group 0 ISR, re-admit it!
            if (ack.partition_id < g0.partitions.size() && ack.epoch == rt.replica->current_epoch() &&
                ack.lsn >= rt.replica->last_lsn()) {
                const auto& pl = g0.partitions[ack.partition_id];
                const bool in_replicas =
                    std::find(pl.replicas.begin(), pl.replicas.end(), ack.node_id) != pl.replicas.end();
                const bool in_isr =
                    std::find(pl.isr.begin(), pl.isr.end(), ack.node_id) != pl.isr.end();
                if (in_replicas && !in_isr) {
                    if (is_g0_leader()) {
                        std::vector<std::string> cmd{"G0.SET_ISR", std::to_string(ack.partition_id)};
                        for (int id : pl.isr)
                            cmd.push_back(std::to_string(id));
                        cmd.push_back(std::to_string(ack.node_id));
                        submit_internal_g0(cmd);
                    } else if (int g0_lid = g0_leader_id(); g0_lid >= 1 && g0_lid <= 3) {
                        std::string req;
                        append_u32(req, ack.partition_id);
                        append_u32(req, static_cast<uint32_t>(ack.node_id));
                        send_to_peer(g0_lid, MSG_SET_ISR_REQ, req);
                    }
                }
            }
            return;
        }

        case MSG_CATCHUP_REQ: {
            uint32_t pid = take_u32(body);
            uint64_t backup_epoch = take_u64(body);
            uint64_t after_lsn = take_u64(body);
            bool force_live = take_u8(body) != 0;
            if (from_id <= 0 || pid >= g0.partitions.size())
                return;
            auto pit = parts.find(pid);
            if (pit == parts.end())
                return;
            auto& rt = *pit->second;
            if (rt.replica->role() != ReplicaRole::primary)
                return;

            if (!force_live) {
                if (after_lsn == rt.replica->last_lsn())
                    return;
                auto slice = rt.replica->tail_log().tail_since(rt.replica->current_epoch(), after_lsn);
                bool epoch_ok = (slice.status == TailStatus::ok);
                if (epoch_ok) {
                    for (const auto& frame : slice.frames) {
                        if (frame.size() < 20) {
                            epoch_ok = false;
                            break;
                        }
                        View ev(frame.data() + 12, 8);
                        if (take_u64(ev) < backup_epoch) {
                            epoch_ok = false;
                            break;
                        }
                    }
                }
                if (epoch_ok) {
                    bool all_queued = true;
                    for (const auto& frame : slice.frames) {
                        if (!send_to_peer(from_id, MSG_REPL_BATCH, frame)) {
                            all_queued = false;
                            break;
                        }
                    }
                    if (!slice.frames.empty() && all_queued)
                        ++delta_catchups;
                    return;
                }
            }
            // Fall back to snapshot-free live-record partition streaming (skip empty no-op).
            if (rt.replica->last_lsn() == 0 && after_lsn == 0)
                return;
            // Avoid re-streaming the same (epoch, lsn) repeatedly while backup is applying it.
            if (backup_epoch == rt.replica->current_epoch() && after_lsn > rt.replica->last_lsn())
                return;
            // Suppress redundant non-rebalance live exports triggered by duplicate catchup requests.
            if (auto lit = rt.last_live_export_ms.find(from_id);
                lit != rt.last_live_export_ms.end() && now < lit->second + 250) {
                return;
            }
            rt.last_live_export_ms[from_id] = now;
            start_live_sync_to(pid, from_id, /*request_id=*/0, /*notify_node=*/0, now);
            return;
        }

        case MSG_LIVE_BEGIN: {
            uint32_t pid = take_u32(body);
            uint64_t epoch = take_u64(body);
            uint64_t base_lsn = take_u64(body);
            uint64_t total_records = take_u64(body);
            uint32_t chunk_count = take_u32(body);
            if (pid >= g0.partitions.size())
                return;
            auto& rt = ensure_partition(pid, epoch);
            rt.live_in.active = true;
            rt.live_in.expected_chunks = chunk_count;
            rt.live_in.stream = LivePartitionStream{};
            rt.live_in.stream.partition_id = pid;
            rt.live_in.stream.epoch = epoch;
            rt.live_in.stream.base_lsn = base_lsn;
            rt.live_in.stream.total_records = total_records;
            rt.live_in.stream.encoded_chunks.reserve(std::min<uint32_t>(chunk_count, 4096));
            return;
        }

        case MSG_LIVE_CHUNK: {
            uint32_t pid = take_u32(body);
            auto pit = parts.find(pid);
            if (pit == parts.end() || !pit->second->live_in.active)
                return;
            pit->second->live_in.stream.encoded_chunks.emplace_back(body.data(), body.size());
            return;
        }

        case MSG_LIVE_END: {
            uint32_t pid = take_u32(body);
            uint64_t epoch = take_u64(body);
            uint64_t base_lsn = take_u64(body);
            uint64_t request_id = take_u64(body);
            int notify_node = static_cast<int>(take_u32(body));
            auto pit = parts.find(pid);
            bool ok = false;
            if (pit != parts.end() && pit->second->live_in.active) {
                auto& rt = *pit->second;
                auto stream = std::move(rt.live_in.stream);
                const uint32_t expected = rt.live_in.expected_chunks;
                rt.live_in.active = false;
                if (stream.epoch == epoch && stream.base_lsn == base_lsn &&
                    stream.encoded_chunks.size() == expected) {
                    auto res = import_live_partition(*rt.replica, stream, epoch, now);
                    if (res.ok() && res.ack) {
                        ok = true;
                        ++live_imports;
                        rt.meta.write_watermark(res.ack->epoch, res.ack->lsn, true);
                        std::string ack_body;
                        append_u32(ack_body, static_cast<uint32_t>(res.ack->node_id));
                        append_u32(ack_body, res.ack->partition_id);
                        append_u64(ack_body, res.ack->epoch);
                        append_u64(ack_body, res.ack->lsn);
                        ack_body.push_back(1);
                        int primary = from_id > 0 ? from_id : g0.partitions[pid].primary_node;
                        send_to_peer(primary, MSG_REPL_ACK, ack_body);

                        // Pull any concurrent writes produced while live stream was in flight.
                        std::string creq;
                        append_u32(creq, pid);
                        append_u64(creq, epoch);
                        append_u64(creq, base_lsn);
                        creq.push_back(0);
                        if (send_to_peer(primary, MSG_CATCHUP_REQ, creq))
                            rt.last_catchup_req_ms = now;
                        rt.catchup_needed = false;
                    }
                }
            }
            if (request_id != 0) {
                if (notify_node == node_id) {
                    on_rebal_sync_done(request_id, ok);
                } else if (notify_node >= 1 && notify_node <= 3) {
                    std::string done_body;
                    append_u64(done_body, request_id);
                    done_body.push_back(ok ? 1 : 0);
                    send_to_peer(notify_node, MSG_REBAL_SYNC_DONE, done_body);
                }
            }
            return;
        }

        case MSG_REBAL_SYNC_REQ: {
            uint64_t request_id = take_u64(body);
            uint32_t pid = take_u32(body);
            int target_node = static_cast<int>(take_u32(body));
            int notify_node = static_cast<int>(take_u32(body));
            start_live_sync_to(pid, target_node, request_id, notify_node, now);
            return;
        }

        case MSG_REBAL_SYNC_DONE: {
            uint64_t request_id = take_u64(body);
            bool ok = take_u8(body) != 0;
            on_rebal_sync_done(request_id, ok);
            return;
        }

        case MSG_LEASE_RENEW_REQ: {
            uint32_t pid = take_u32(body);
            int nid = static_cast<int>(take_u32(body));
            uint64_t expected_epoch = take_u64(body);
            if (is_g0_leader() && pid < g0.partitions.size() &&
                g0.partitions[pid].primary_node == nid &&
                g0.partitions[pid].epoch == expected_epoch) {
                submit_internal_g0({"G0.RENEW_LEASE", std::to_string(pid), std::to_string(nid),
                                    std::to_string(expected_epoch), std::to_string(lease_ms)});
            }
            return;
        }

        case MSG_HEARTBEAT_REQ: {
            int nid = static_cast<int>(take_u32(body));
            if (is_g0_leader() && g0.nodes.contains(nid))
                submit_internal_g0({"G0.HEARTBEAT", std::to_string(nid)});
            return;
        }

        case MSG_SET_ISR_REQ: {
            uint32_t pid = take_u32(body);
            int add_nid = static_cast<int>(take_u32(body));
            if (is_g0_leader() && pid < g0.partitions.size()) {
                const auto& pl = g0.partitions[pid];
                if (std::find(pl.replicas.begin(), pl.replicas.end(), add_nid) != pl.replicas.end() &&
                    std::find(pl.isr.begin(), pl.isr.end(), add_nid) == pl.isr.end()) {
                    std::vector<std::string> cmd{"G0.SET_ISR", std::to_string(pid)};
                    for (int id : pl.isr)
                        cmd.push_back(std::to_string(id));
                    cmd.push_back(std::to_string(add_nid));
                    submit_internal_g0(cmd);
                }
            }
            return;
        }
        }
    } catch (const std::exception&) {
        // Ignore malformed peer frames safely.
    }
}

void PbNode::tick(uint64_t now) {
    // 1. Auto-bootstrap Group 0 once a Group 0 leader is elected.
    if (is_g0_leader() && !internal_g0_pending && now >= last_bootstrap_try_ms + 50) {
        last_bootstrap_try_ms = now;
        bool submitted = false;
        for (int nid = 1; nid <= 3; ++nid) {
            if (!g0.nodes.contains(nid)) {
                submit_internal_g0({"G0.REGISTER", std::to_string(nid), hosts[nid - 1],
                                    std::to_string(client_port(base_port, nid)),
                                    std::to_string(repl_port(base_port, nid)),
                                    std::to_string(owner_cores)});
                submitted = true;
                break;
            }
        }
        if (!submitted) {
            for (const auto& [name, pol] : namespaces.entries()) {
                if (!g0.namespaces.contains(name)) {
                    submit_internal_g0({"G0.CONFIGURE_NS", name,
                                        std::string(durability_name(pol.durability)),
                                        std::to_string(pol.flush_interval_ms),
                                        std::to_string(pol.default_ttl_ms)});
                    submitted = true;
                    break;
                }
            }
        }
        if (!submitted && g0.partitions.empty()) {
            submit_internal_g0({"G0.INIT_PARTITIONS", std::to_string(configured_partitions), "3",
                                configured_scheme == SlotScheme::crc16_16384 ? "CRC16_16384"
                                                                             : "HASH65536"});
            submitted = true;
        }
        if (submitted)
            return;
    }

    // 2. Renew primary leases & request catchup for backup partitions & periodic flushes.
    const uint64_t renew_interval = std::max<uint64_t>(50, lease_ms / 3);
    size_t owned_primaries = 0;
    for (const auto& pl : g0.partitions) {
        auto pit = parts.find(pl.partition_id);
        if (pit == parts.end())
            continue;
        auto& rt = *pit->second;
        auto& rep = *rt.replica;

        if (pl.primary_node == node_id && rep.role() == ReplicaRole::primary) {
            ++owned_primaries;
            if (now >= rt.last_lease_req_ms + renew_interval) {
                if (is_g0_leader()) {
                    rt.last_lease_req_ms = now;
                    rt.pending_lease_req_ms = now;
                    submit_internal_g0({"G0.RENEW_LEASE", std::to_string(pl.partition_id),
                                        std::to_string(node_id), std::to_string(pl.epoch),
                                        std::to_string(lease_ms)});
                } else if (int g0_lid = g0_leader_id(); g0_lid >= 1 && g0_lid <= 3) {
                    std::string req;
                    append_u32(req, pl.partition_id);
                    append_u32(req, static_cast<uint32_t>(node_id));
                    append_u64(req, pl.epoch);
                    if (send_to_peer(g0_lid, MSG_LEASE_RENEW_REQ, req)) {
                        rt.last_lease_req_ms = now;
                        rt.pending_lease_req_ms = now;
                    }
                }
            }
        } else if (pl.primary_node != node_id && rt.catchup_needed && !rt.live_in.active &&
                   now >= rt.last_catchup_req_ms + 250) {
            auto oit = outbound.find(pl.primary_node);
            if (oit != outbound.end() && oit->second && oit->second->ready) {
                std::string req;
                append_u32(req, pl.partition_id);
                append_u64(req, rep.current_epoch());
                append_u64(req, rep.last_lsn());
                req.push_back(0);
                if (send_to_peer(pl.primary_node, MSG_CATCHUP_REQ, req)) {
                    rt.last_catchup_req_ms = now;
                    rt.catchup_needed = false;
                }
            }
        }

        // Periodic flush for periodic/async buffered writes.
        if (rep.last_lsn() > rep.durable_lsn()) {
            const uint64_t interval =
                rt.pending_flush_interval_ms ? rt.pending_flush_interval_ms : default_flush_ms;
            if (now >= rt.last_flush_ms + interval) {
                rt.compact(now);
                ReplAck ack = rep.flush_periodic();
                rt.meta.write_watermark(ack.epoch, ack.lsn, false);
                rt.last_flush_ms = now;
                rt.pending_flush_interval_ms = 0;
                if (rep.role() == ReplicaRole::primary) {
                    rt.quorum->record_ack(ack);
                    complete_pending_writes(pl.partition_id);
                } else {
                    std::string ack_body;
                    append_u32(ack_body, static_cast<uint32_t>(ack.node_id));
                    append_u32(ack_body, ack.partition_id);
                    append_u64(ack_body, ack.epoch);
                    append_u64(ack_body, ack.lsn);
                    ack_body.push_back(1);
                    send_to_peer(pl.primary_node, MSG_REPL_ACK, ack_body);
                }
            }
        }
    }

    // Heartbeat for nodes currently holding 0 primaries so Group 0 tracks liveness.
    if (owned_primaries == 0 && g0.nodes.contains(node_id) && now >= last_heartbeat_req_ms + 500) {
        if (is_g0_leader()) {
            if (!internal_g0_pending) {
                last_heartbeat_req_ms = now;
                submit_internal_g0({"G0.HEARTBEAT", std::to_string(node_id)});
            }
        } else if (int g0_lid = g0_leader_id(); g0_lid >= 1 && g0_lid <= 3) {
            last_heartbeat_req_ms = now;
            std::string req;
            append_u32(req, static_cast<uint32_t>(node_id));
            send_to_peer(g0_lid, MSG_HEARTBEAT_REQ, req);
        }
    }

    // 3. Timeout stale pending writes and pending rebalances.
    for (auto it = pending_writes.begin(); it != pending_writes.end();) {
        if (now >= it->started_ms + kWriteTimeoutMs) {
            if (it->client && it->client->alive) {
                it->client->pending = false;
                it->client->out += "-TRYAGAIN quorum timeout\r\n";
            }
            it = pending_writes.erase(it);
        } else {
            ++it;
        }
    }
    for (auto it = pending_rebalances.begin(); it != pending_rebalances.end();) {
        if (now >= it->second.started_ms + kRebalTimeoutMs) {
            if (it->second.client && it->second.client->alive) {
                it->second.client->pending = false;
                it->second.client->out += "-TRYAGAIN rebalance sync timeout\r\n";
            }
            it = pending_rebalances.erase(it);
        } else {
            ++it;
        }
    }
}

// Group 0 Raft FSM callbacks.
int g0_apply_cb(void* ctx, const char* bytes, size_t n, void** result) {
    auto& node = *static_cast<PbNode*>(ctx);
    View data(bytes, n);
    uint64_t now = take_u64(data);
    Args args;
    if (!parse(data, args))
        return 1;
    std::string& slot = node.g0_replies[node.g0_reply_cursor++ % node.g0_replies.size()];
    slot = node.g0.apply(args, now);
    node.reconcile_partitions(time_ms());
    *result = &slot;
    return 0;
}

int g0_snapshot_cb(void* ctx, void** out, size_t* n) {
    auto image = static_cast<PbNode*>(ctx)->g0.snapshot();
    *out = consensus_alloc(image.size());
    if (!*out)
        return 1;
    std::memcpy(*out, image.data(), image.size());
    *n = image.size();
    return 0;
}

int g0_restore_cb(void* ctx, const char* data, size_t n) {
    auto& node = *static_cast<PbNode*>(ctx);
    node.g0.restore({data, n});
    node.reconcile_partitions(time_ms());
    return 0;
}

bool is_pb_read_only(View op) {
    return op == "GET" || op == "MGET" || op == "EXISTS" || op == "TTL" || op == "PTTL" ||
           op == "GETMETA" || op == "TOWER.SLOT" || op == "TOWER.GROUP";
}

bool is_pb_keyed(View op) {
    return is_pb_read_only(op) || op == "SET" || op == "DEL" || op == "UNLINK" || op == "INCR" ||
           op == "DECR" || op == "INCRBY" || op == "DECRBY" || op == "EXPIRE" || op == "PEXPIRE" ||
           op == "PERSIST" || op == "GETDEL" || op == "MSET" || op == "MSETNX" ||
           op == "INCRLIMIT" || op == "TOUCHTTL" || op == "CAS";
}

// Computes exact RESP reply and resulting ReplMutations for a primary write command
// WITHOUT mutating Engine yet, so PartitionReplica::propose_batch performs the single 1x write!
struct PlannedWrite {
    std::string reply;
    std::vector<ReplMutation> mutations;
};

PlannedWrite plan_primary_write(const PbNode& node, Engine& db, const Args& a, uint64_t now) {
    const auto op = upper(a[0]);
    const auto n = a.size();
    const std::string nil = "$-1\r\n";
    const std::string syntax = "-ERR syntax error\r\n";
    const std::string range = "-ERR value is not an integer or out of range\r\n";

    if (n < 2)
        return {syntax, {}};
    const auto& key = a[1];
    if (key.size() > 256)
        return {"-ERR key exceeds 256 bytes\r\n", {}};

    if (op == "SET" && n >= 3) {
        if (a[2].size() > 8192)
            return {"-ERR value exceeds 8192 bytes\r\n", {}};
        bool nx = false, xx = false, keepttl = false;
        uint64_t ttl = 0;
        for (size_t i = 3; i < n; ++i) {
            auto f = upper(a[i]);
            if (f == "NX" && !xx)
                nx = true;
            else if (f == "XX" && !nx)
                xx = true;
            else if (f == "KEEPTTL" && !ttl && !keepttl)
                keepttl = true;
            else if ((f == "EX" || f == "PX") && !ttl && !keepttl && i + 1 < n) {
                auto deadline = parse_expiry(a[++i], now, f == "EX");
                if (!deadline || !*deadline)
                    return {"-ERR invalid expire time in set\r\n", {}};
                ttl = *deadline;
            } else {
                return {syntax, {}};
            }
        }
        std::optional<Record> existing;
        if (nx || xx || keepttl)
            existing = db.get(key, now);
        if ((nx || xx) && bool(existing) == nx)
            return {nil, {}};
        if (keepttl) {
            ttl = existing ? existing->expires : 0;
        } else if (!ttl) {
            bool overflowed = false;
            if (auto def = node.resolve_default_deadline(key, now, overflowed))
                ttl = *def;
            else if (overflowed)
                return {"-ERR invalid expire time in set\r\n", {}};
        }
        return {"+OK\r\n", {ReplMutation::make_set(key, a[2], ttl)}};
    }

    if (op == "DEL" || op == "UNLINK") {
        for (size_t i = 1; i < n; ++i)
            if (a[i].size() > 256)
                return {syntax, {}};
        size_t count = 0;
        std::vector<ReplMutation> muts;
        for (size_t i = 1; i < n; ++i) {
            auto r = db.get(a[i], now);
            if (r && std::find(a.begin() + 1, a.begin() + static_cast<ptrdiff_t>(i), a[i]) ==
                         a.begin() + static_cast<ptrdiff_t>(i)) {
                ++count;
                muts.push_back(ReplMutation::make_del(a[i]));
            }
        }
        return {integer(static_cast<int64_t>(count)), std::move(muts)};
    }

    if (op == "MSET" || op == "MSETNX") {
        if (n < 3 || n % 2 == 0)
            return {syntax, {}};
        for (size_t i = 1; i < n; i += 2) {
            if (a[i].size() > 256)
                return {syntax, {}};
            if (a[i + 1].size() > 8192)
                return {"-ERR value exceeds 8192 bytes\r\n", {}};
        }
        const bool nx = (op == "MSETNX");
        if (nx) {
            for (size_t i = 1; i < n; i += 2)
                if (db.get(a[i], now))
                    return {integer(0), {}};
        }
        std::vector<ReplMutation> muts;
        muts.reserve(n / 2);
        for (size_t i = 1; i < n; i += 2)
            muts.push_back(ReplMutation::make_set(a[i], a[i + 1], 0));
        return {nx ? integer(1) : "+OK\r\n", std::move(muts)};
    }

    if (op == "GETDEL" && n == 2) {
        auto r = db.get(key, now);
        if (!r)
            return {nil, {}};
        return {bulk(r->value), {ReplMutation::make_del(key)}};
    }

    if (op == "PERSIST" && n == 2) {
        auto r = db.get(key, now);
        if (!r || !r->expires)
            return {integer(0), {}};
        return {integer(1), {ReplMutation::make_set(key, r->value, 0)}};
    }

    if ((op == "EXPIRE" || op == "PEXPIRE") && n == 3) {
        auto deadline = parse_expiry(a[2], now, op == "EXPIRE");
        if (!deadline)
            return {range, {}};
        auto r = db.get(key, now);
        if (!r)
            return {integer(0), {}};
        if (!*deadline)
            return {integer(1), {ReplMutation::make_del(key)}};
        return {integer(1), {ReplMutation::make_set(key, r->value, *deadline)}};
    }

    if (((op == "INCR" || op == "DECR") && n == 2) ||
        ((op == "INCRBY" || op == "DECRBY") && n == 3)) {
        int64_t delta = 1, value = 0, result = 0;
        if (n == 3 && !parse_num(a[2], delta))
            return {range, {}};
        auto r = db.get(key, now);
        if (r && (!parse_num(r->value, value) || std::to_string(value) != r->value))
            return {range, {}};
        if (op[0] == 'D' ? __builtin_sub_overflow(value, delta, &result)
                         : __builtin_add_overflow(value, delta, &result))
            return {"-ERR increment or decrement would overflow\r\n", {}};
        return {integer(result),
                {ReplMutation::make_set(key, std::to_string(result), r ? r->expires : 0)}};
    }

    if (op == "INCRLIMIT") {
        if (n != 4 && n != 6)
            return {syntax, {}};
        int64_t delta = 0, limit = 0;
        if (!parse_num(a[2], delta) || !parse_num(a[3], limit))
            return {range, {}};
        if (delta <= 0 || limit <= 0)
            return {"-ERR delta and limit must be positive integers\r\n", {}};
        std::optional<uint64_t> explicit_deadline;
        if (n == 6) {
            auto unit = upper(a[4]);
            if (unit != "EX" && unit != "PX")
                return {syntax, {}};
            auto deadline = parse_expiry(a[5], now, unit == "EX");
            if (!deadline || !*deadline)
                return {"-ERR invalid expire time in incrlimit\r\n", {}};
            explicit_deadline = *deadline;
        }
        auto r = db.get(key, now);
        int64_t cur = 0;
        if (r && (!parse_num(r->value, cur) || std::to_string(cur) != r->value))
            return {range, {}};
        int64_t next = 0;
        if (__builtin_add_overflow(cur, delta, &next))
            return {"-ERR increment or decrement would overflow\r\n", {}};
        if (next <= limit) {
            uint64_t ttl = 0;
            if (explicit_deadline) {
                ttl = *explicit_deadline;
            } else if (r) {
                ttl = r->expires;
            } else {
                bool overflowed = false;
                if (auto def = node.resolve_default_deadline(key, now, overflowed))
                    ttl = *def;
                else if (overflowed)
                    return {"-ERR invalid expire time in incrlimit\r\n", {}};
            }
            int64_t remaining = 0;
            if (__builtin_sub_overflow(limit, next, &remaining))
                return {"-ERR increment or decrement would overflow\r\n", {}};
            return {"*3\r\n" + integer(1) + integer(next) + integer(remaining),
                    {ReplMutation::make_set(key, std::to_string(next), ttl)}};
        }
        int64_t remaining = 0;
        if (cur < limit && __builtin_sub_overflow(limit, cur, &remaining))
            return {"-ERR increment or decrement would overflow\r\n", {}};
        return {"*3\r\n" + integer(0) + integer(cur) + integer(remaining), {}};
    }

    if (op == "TOUCHTTL") {
        if (n != 4)
            return {syntax, {}};
        auto unit = upper(a[2]);
        if (unit != "EX" && unit != "PX")
            return {syntax, {}};
        auto deadline = parse_expiry(a[3], now, unit == "EX");
        if (!deadline || !*deadline)
            return {"-ERR invalid expire time in touchttl\r\n", {}};
        auto r = db.get(key, now);
        if (!r)
            return {integer(0), {}};
        return {integer(1), {ReplMutation::make_set(key, r->value, *deadline)}};
    }

    if (op == "CAS") {
        if (n != 4 && n != 6)
            return {syntax, {}};
        uint64_t expected = 0;
        if (!parse_version(a[2], expected))
            return {range, {}};
        if (a[3].size() > 8192)
            return {"-ERR value exceeds 8192 bytes\r\n", {}};
        std::optional<uint64_t> explicit_deadline;
        if (n == 6) {
            auto unit = upper(a[4]);
            if (unit != "EX" && unit != "PX")
                return {syntax, {}};
            auto deadline = parse_expiry(a[5], now, unit == "EX");
            if (!deadline || !*deadline)
                return {"-ERR invalid expire time in cas\r\n", {}};
            explicit_deadline = *deadline;
        }
        auto r = db.get(key, now);
        const uint64_t cur_ver = r ? record_version(r->value, r->expires) : 0;
        if (cur_ver != expected)
            return {"*2\r\n" + integer(0) + bulk(std::to_string(cur_ver)), {}};
        uint64_t ttl = 0;
        if (explicit_deadline) {
            ttl = *explicit_deadline;
        } else if (r) {
            ttl = r->expires;
        } else {
            bool overflowed = false;
            if (auto def = node.resolve_default_deadline(key, now, overflowed))
                ttl = *def;
            else if (overflowed)
                return {"-ERR invalid expire time in cas\r\n", {}};
        }
        const uint64_t new_ver = record_version(a[3], ttl);
        return {"*2\r\n" + integer(1) + bulk(std::to_string(new_ver)),
                {ReplMutation::make_set(key, a[3], ttl)}};
    }

    return {"-ERR unsupported command or wrong argument count\r\n", {}};
}

std::string format_info(const PbNode& node, bool tls_enabled) {
    std::string body;
    auto field = [&](const std::string& k, auto v) {
        body += k + ":" + std::to_string(v) + "\r\n";
    };

    size_t primary_parts = 0, total_keys = 0;
    uint64_t storage_reads = 0, storage_writes = 0, storage_barriers = 0;
    uint64_t cache_hits = 0, cache_misses = 0;
    uint64_t lease_reads = 0, lease_rejects = 0, stale_rejects = 0, periodic_flushes = 0;
    bool using_nvme = node.using_nvme;

    for (const auto& [pid, rt] : node.parts) {
        if (rt->replica->role() == ReplicaRole::primary)
            ++primary_parts;
        total_keys += rt->db->size();
        using_nvme |= rt->external_device;
        storage_reads += rt->io->reads;
        storage_writes += rt->io->writes;
        storage_barriers += rt->io->barriers;
        cache_hits += rt->io->cache_hits;
        cache_misses += rt->io->cache_misses;
        const auto& st = rt->replica->stats();
        lease_reads += st.lease_reads;
        lease_rejects += st.lease_read_rejections;
        stale_rejects += st.stale_epoch_rejections;
        periodic_flushes += st.periodic_flushes;
    }

    body += "# Cluster\r\n";
    body += "architecture:group0_primary_backup\r\n";
    field("node_id", node.node_id);
    body += std::string("group0_role:") + (node.is_g0_leader() ? "leader" : "follower") + "\r\n";
    field("group0_leader", node.g0_leader_id());
    field("group0_term", consensus_term(node.g0_raft));
    field("group0_last_applied", consensus_last_applied(node.g0_raft));
    field("topology_epoch", node.g0.topology_epoch);
    field("partitions", node.g0.partitions.size());
    field("primary_partitions", primary_parts);
    body += std::string("slot_scheme:") + slot_scheme_name(node.g0.slot_scheme) + "\r\n";
    body += std::string("storage_backend:") + (using_nvme ? "nvme" : "file") + "\r\n";
    field("storage_pages_read", storage_reads);
    field("storage_pages_written", storage_writes);
    field("storage_sync_barriers", storage_barriers);
    field("cache_page_hits", cache_hits);
    field("cache_page_misses", cache_misses);
    field("lease_ms", node.lease_ms);
    field("lease_reads", lease_reads);
    field("lease_read_rejections", lease_rejects);
    field("repl_batches_sent", node.repl_batches_sent);
    field("repl_batches_applied", node.repl_batches_applied);
    field("stale_epoch_rejections", stale_rejects);
    field("delta_catchups", node.delta_catchups);
    field("live_streams", node.live_exports + node.live_imports);
    field("live_exports", node.live_exports);
    field("live_imports", node.live_imports);
    field("periodic_flushes", periodic_flushes);
    field("tls_enabled", tls_enabled ? 1 : 0);
#ifdef TOWER_SERVER_TLS
    field("peer_tls_enabled", node.peer_tls_enabled ? 1 : 0);
#else
    field("peer_tls_enabled", 0);
#endif
    field("storage_direct", node.direct ? 1 : 0);
    field("word_index", node.word_index ? 1 : 0);
    field("cache_mib", node.cache_mib);
    field("keys", total_keys);

    // Report merged namespace policy summary (Group 0 + local TOML config).
    std::map<std::string, NamespacePolicyMeta> merged = node.g0.namespaces;
    for (const auto& [name, pol] : node.namespaces.entries()) {
        if (!merged.contains(name)) {
            DurabilityTier dt = DurabilityTier::durable;
            if (pol.durability == NamespaceDurability::periodic)
                dt = DurabilityTier::periodic;
            else if (pol.durability == NamespaceDurability::async)
                dt = DurabilityTier::async;
            merged.emplace(name, NamespacePolicyMeta{name, dt, pol.flush_interval_ms,
                                                     pol.default_ttl_ms});
        }
    }
    field("namespaces", merged.size());
    for (const auto& [name, ns] : merged) {
        body += "namespace_" + name + ":durability=" + durability_tier_name(ns.durability) +
                ",flush_interval_ms=" + std::to_string(ns.flush_interval_ms) +
                ",default_ttl_ms=" + std::to_string(ns.default_ttl_ms) + "\r\n";
    }
    return bulk(body);
}

void handle_client(std::shared_ptr<ClientPeer> c, PbNode& node, const std::string& password,
                   bool tls_enabled) {
    Args args;
    const size_t n = parse(c->in, args);
    if (!n)
        return;
    std::string frame = c->in.substr(0, n);
    c->in.erase(0, n);
    const std::string op = upper(args[0]);

    if (!password.empty() && !c->auth) {
        if (op == "AUTH" && args.size() == 2 && constant_time_equal(args[1], password)) {
            c->auth = true;
#ifdef TOWER_SERVER_TLS
            if (c->tls)
                c->tls->authenticated();
#endif
            c->out += "+OK\r\n";
        } else {
            c->out += op == "AUTH" ? "-WRONGPASS invalid password\r\n"
                                   : "-NOAUTH Authentication required.\r\n";
        }
        return;
    }
    if (op == "AUTH") {
        c->out += password.empty() ? "-ERR Client sent AUTH, but no password is set\r\n"
                                   : "+OK\r\n";
        return;
    }
    if (op == "PING") {
        c->out += args.size() == 2 ? bulk(args[1]) : "+PONG\r\n";
        return;
    }
    if (op == "SELECT" && args.size() == 2 && args[1] == "0") {
        c->out += "+OK\r\n";
        return;
    }
    if (op == "INFO") {
        c->out += format_info(node, tls_enabled);
        return;
    }
    if (op == "ROLE") {
        c->out += node.is_g0_leader() ? "+leader\r\n" : "+follower\r\n";
        return;
    }
    if (op == "DBSIZE") {
        size_t total = 0;
        for (const auto& [pid, rt] : node.parts)
            if (rt->replica->role() == ReplicaRole::primary)
                total += rt->db->size();
        c->out += integer(static_cast<int64_t>(total));
        return;
    }
    if ((op == "CLUSTER" && args.size() >= 2 && upper(args[1]) == "SLOTS") ||
        op == "G0.CLUSTER_SLOTS") {
        c->out += node.g0.cluster_slots_resp();
        return;
    }
    if (op == "G0.TOPOLOGY" || op == "TOWER.TOPOLOGY") {
        c->out += bulk(node.g0.topology_summary());
        return;
    }

    // Mutating Group 0 control-plane commands.
    if (op.starts_with("G0.")) {
        if (!node.is_g0_leader()) {
            c->out += "-TRYAGAIN contact Group 0 leader\r\n";
            return;
        }
        // Online G0.REBALANCE: stream live partition records from current primary -> target_node
        // before committing the atomic epoch bump in Group 0 (unless FORCE or same-node core move).
        if (op == "G0.REBALANCE" && (args.size() == 4 || args.size() == 5)) {
            uint32_t pid = 0, target_core = 0;
            int target_node = 0;
            const bool forced = (args.size() == 5 && upper(args[4]) == "FORCE");
            if (!forced && parse_num(args[1], pid) && pid < node.g0.partitions.size() &&
                parse_num(args[2], target_node) && parse_num(args[3], target_core)) {
                auto nit = node.g0.nodes.find(target_node);
                const auto& pl = node.g0.partitions[pid];
                if (nit != node.g0.nodes.end() && nit->second.alive &&
                    target_core < nit->second.owner_cores && target_node != pl.primary_node) {
                    const uint64_t req_id = node.next_rebal_req_id++;
                    const uint64_t now = time_ms();
                    c->pending = true;
                    node.pending_rebalances.emplace(
                        req_id, PendingRebalance{req_id, c, std::move(frame), pid,
                                                 pl.primary_node, target_node, now});
                    if (pl.primary_node == node.node_id) {
                        node.start_live_sync_to(pid, target_node, req_id, node.node_id, now);
                    } else {
                        std::string body;
                        append_u64(body, req_id);
                        append_u32(body, pid);
                        append_u32(body, static_cast<uint32_t>(target_node));
                        append_u32(body, static_cast<uint32_t>(node.node_id));
                        node.send_to_peer(pl.primary_node, MSG_REBAL_SYNC_REQ, body);
                    }
                    return;
                }
            }
        }
        submit_g0_client(node, c, frame);
        return;
    }

    if (!is_pb_keyed(op)) {
        c->out += "-ERR unsupported command\r\n";
        return;
    }
    if (args.size() < 2) {
        c->out += "-ERR syntax error\r\n";
        return;
    }

    const uint16_t slot = slot_of(args[1], node.g0.slot_scheme);
    if (op == "TOWER.SLOT") {
        c->out += integer(static_cast<int64_t>(slot));
        return;
    }
    if (node.g0.partitions.empty()) {
        c->out += "-TRYAGAIN partitions not initialized\r\n";
        return;
    }
    const uint32_t pid = node.g0.partition_of_slot(slot);
    if (op == "TOWER.GROUP") {
        c->out += integer(static_cast<int64_t>(pid));
        return;
    }

    if (auto stride = multi_key_stride(op)) {
        for (size_t i = 1; i < args.size(); i += stride) {
            if (node.g0.partition_of_key(args[i]) != pid) {
                c->out += "-CROSSSLOT partition boundary\r\n";
                return;
            }
        }
    }

    const auto& pl = node.g0.partitions[pid];
    if (pl.primary_node != node.node_id) {
        c->out += node.g0.moved_reply(slot);
        return;
    }

    auto pit = node.parts.find(pid);
    if (pit == node.parts.end()) {
        c->out += "-TRYAGAIN partition initializing\r\n";
        return;
    }
    auto& rt = *pit->second;
    auto& rep = *rt.replica;
    const uint64_t now = time_ms();

    // Fast path: 0-hop lease-fenced read directly on primary.
    if (is_pb_read_only(op)) {
        if (op == "GET" && args.size() == 2) {
            auto r = rep.local_get(args[1], now);
            if (!r.ok) {
                c->out += "-TRYAGAIN " + r.error + "\r\n";
                return;
            }
            c->out += r.record ? bulk(r.record->value) : "$-1\r\n";
            return;
        }
        if (op == "GETMETA" && args.size() == 2) {
            auto r = rep.local_get(args[1], now);
            if (!r.ok) {
                c->out += "-TRYAGAIN " + r.error + "\r\n";
                return;
            }
            if (!r.record) {
                c->out += "$-1\r\n";
                return;
            }
            int64_t pttl_ms = -1;
            if (r.record->expires) {
                const uint64_t rem = r.record->expires - now;
                if (rem > static_cast<uint64_t>(INT64_MAX)) {
                    c->out += "-ERR value is not an integer or out of range\r\n";
                    return;
                }
                pttl_ms = static_cast<int64_t>(rem);
            }
            const uint64_t ver = record_version(r.record->value, r.record->expires);
            c->out += "*4\r\n" + bulk(r.record->value) + integer(pttl_ms) +
                      bulk(std::to_string(ver)) +
                      integer(static_cast<int64_t>(r.record->value.size()));
            return;
        }
        if ((op == "TTL" || op == "PTTL") && args.size() == 2) {
            auto r = rep.local_get(args[1], now);
            if (!r.ok) {
                c->out += "-TRYAGAIN " + r.error + "\r\n";
                return;
            }
            c->out += r.record ? lifetime(r.record->expires, now, op == "TTL") : integer(-2);
            return;
        }
        if (!rep.lease_active(now)) {
            c->out += "-TRYAGAIN leader lease expired\r\n";
            return;
        }
        c->out += execute(*rt.db, args, now, false, &node.namespaces);
        return;
    }

    // Mutating write path on primary: verify lease, plan 1x mutations, propose_batch, stream!
    if (rep.role() != ReplicaRole::primary || !rep.lease_active(now)) {
        c->out += "-TRYAGAIN leader lease expired\r\n";
        return;
    }

    rt.compact(now);
    PlannedWrite plan = plan_primary_write(node, *rt.db, args, now);
    if (plan.mutations.empty()) {
        c->out += plan.reply;
        return;
    }

    uint64_t flush_ms = node.default_flush_ms;
    const ReplTier tier = node.resolve_tier(args[1], flush_ms);
    if (tier != ReplTier::durable) {
        rt.pending_flush_interval_ms =
            rt.pending_flush_interval_ms ? std::min(rt.pending_flush_interval_ms, flush_ms) : flush_ms;
    }

    ReplBatch batch;
    try {
        batch = rep.propose_batch(std::move(plan.mutations), tier, now);
    } catch (const Full&) {
        c->out += "-OOM partition full\r\n";
        return;
    } catch (const std::exception& e) {
        c->out += std::string("-TRYAGAIN ") + e.what() + "\r\n";
        return;
    }

    if (tier == ReplTier::durable)
        rt.meta.write_watermark(batch.epoch, batch.lsn, false);

    const std::string encoded = batch.encode();
    const bool committed =
        rt.quorum->record_primary(batch.epoch, batch.lsn, tier, tier == ReplTier::durable);
    node.broadcast_batch(pl, encoded);

    if (committed) {
        c->out += plan.reply;
    } else {
        c->pending = true;
        node.pending_writes.push_back(
            PendingWrite{c, pid, batch.epoch, batch.lsn, tier, std::move(plan.reply), now});
    }
}

void verify_identity(int dir, int id, int base, uint32_t parts, SlotScheme scheme,
                     const char* const hosts[]) {
    std::string expected = "tower-pb-1 " + std::to_string(id) + " " + std::to_string(base) +
                           " p=" + std::to_string(parts) + " s=" + slot_scheme_name(scheme);
    for (int i = 0; i < 3; ++i)
        expected += " " + std::string(hosts[i]);
    expected += "\n";
    int fd = openat(dir, "tower.identity", O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd >= 0) {
        if (write(fd, expected.data(), expected.size()) != static_cast<ssize_t>(expected.size()) ||
            fsync(fd) || fsync(dir))
            throw std::runtime_error("persist node identity");
    } else {
        fd = openat(dir, "tower.identity", O_RDONLY | O_NOFOLLOW);
        if (fd < 0)
            throw std::runtime_error("open node identity");
        char bytes[256];
        auto n = read(fd, bytes, sizeof(bytes));
        if (n < 0 || View(bytes, static_cast<size_t>(n)) != expected)
            throw std::runtime_error("node identity or peer configuration changed");
    }
    close(fd);
}

int bind_tcp_listener(const std::string& ip, int port) {
    in_addr bind_addr{};
    if (inet_pton(AF_INET, ip.c_str(), &bind_addr) != 1)
        throw std::invalid_argument("invalid IPv4 bind address: " + ip);
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        throw std::system_error(errno, std::generic_category(), "create listener socket");
    set_nonblock_nodelay(fd);
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr = bind_addr;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr))) {
        int err = errno;
        close(fd);
        throw std::system_error(err, std::generic_category(),
                                "bind port " + std::to_string(port));
    }
    if (listen(fd, 64)) {
        int err = errno;
        close(fd);
        throw std::system_error(err, std::generic_category(),
                                "listen port " + std::to_string(port));
    }
    return fd;
}

void start_outbound_connect(PbNode& node, int peer_id) {
    auto link = std::make_unique<PeerLink>();
    link->remote_id = peer_id;
    link->inbound = false;

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return;
    try {
        set_nonblock_nodelay(fd);
    } catch (...) {
        close(fd);
        return;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(repl_port(node.base_port, peer_id)));
    if (inet_pton(AF_INET, node.hosts[peer_id - 1].c_str(), &addr.sin_addr) != 1) {
        close(fd);
        return;
    }
    int rc = connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    if (rc == 0) {
        link->connecting = false;
    } else if (errno == EINPROGRESS) {
        link->connecting = true;
    } else {
        close(fd);
        return;
    }
    link->fd = fd;

#ifdef TOWER_SERVER_TLS
    if (node.peer_tls_enabled) {
        link->ssl.reset(SSL_new(node.repl_client_ctx.get()));
        if (!link->ssl || SSL_set_fd(link->ssl.get(), fd) != 1) {
            link->close_link();
            return;
        }
        SSL_set_connect_state(link->ssl.get());
        link->handshaking = true;
        link->tls_wait = POLLOUT;
    } else
#endif
    {
        if (!link->connecting)
            link->ready = true;
    }

    // Queue HELLO immediately; it will flush as soon as the link is ready.
    std::string hello;
    append_u32(hello, static_cast<uint32_t>(node.node_id));
    link->out += encode_peer_frame(MSG_HELLO, hello);

    // If we are a backup for any partitions owned by peer_id, mark them for catchup!
    for (const auto& pl : node.g0.partitions) {
        if (pl.primary_node == peer_id) {
            if (auto pit = node.parts.find(pl.partition_id); pit != node.parts.end()) {
                pit->second->catchup_needed = true;
                pit->second->last_catchup_req_ms = 0;
            }
        }
    }

    node.outbound[peer_id] = std::move(link);
}

bool step_peer_link(PbNode& node, PeerLink& link, short ev, uint64_t now) {
    if (ev & (POLLERR | POLLNVAL))
        return false;

    if (link.connecting) {
        if (!(ev & (POLLOUT | POLLHUP)))
            return true;
        if (!connect_succeeded(link.fd))
            return false;
        link.connecting = false;
        if (!link.handshaking)
            link.ready = true;
    }

#ifdef TOWER_SERVER_TLS
    if (link.ssl && link.handshaking) {
        ERR_clear_error();
        int rc = link.inbound ? SSL_accept(link.ssl.get()) : SSL_connect(link.ssl.get());
        if (rc == 1) {
            link.handshaking = false;
            link.ready = true;
            link.tls_wait = 0;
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
#endif

    if (!link.ready)
        return true;

    // Flush outbound bytes.
    link.tls_wait = 0;
    if (!link.out.empty()) {
#ifdef TOWER_SERVER_TLS
        if (link.ssl) {
            ERR_clear_error();
            size_t chunk =
                link.retry_write ? std::min(link.retry_write, link.out.size()) : link.out.size();
            int rc = SSL_write(link.ssl.get(), link.out.data(), static_cast<int>(chunk));
            if (rc > 0) {
                link.retry_write = 0;
                link.out.erase(0, static_cast<size_t>(rc));
            } else {
                int err = SSL_get_error(link.ssl.get(), rc);
                if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE) {
                    link.retry_write = chunk;
                    link.tls_wait = (err == SSL_ERROR_WANT_READ) ? POLLIN : POLLOUT;
                } else {
                    return false;
                }
            }
        } else
#endif
        {
            ssize_t n = send(link.fd, link.out.data(), link.out.size(), kSendFlags);
            if (n > 0)
                link.out.erase(0, static_cast<size_t>(n));
            else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK)
                return false;
        }
    }

    // Read inbound bytes.
    bool do_read = (ev & (POLLIN | POLLHUP)) != 0;
#ifdef TOWER_SERVER_TLS
    if (link.ssl && !link.retry_write && SSL_pending(link.ssl.get()) > 0)
        do_read = true;
#endif
    if (do_read && !link.retry_write && link.in.size() < kMaxPeerBufferBytes) {
        char buf[32768];
#ifdef TOWER_SERVER_TLS
        if (link.ssl) {
            ERR_clear_error();
            int rc = SSL_read(link.ssl.get(), buf,
                              static_cast<int>(
                                  std::min(sizeof(buf), kMaxPeerBufferBytes - link.in.size())));
            if (rc > 0) {
                link.in.append(buf, static_cast<size_t>(rc));
            } else {
                int err = SSL_get_error(link.ssl.get(), rc);
                if (err == SSL_ERROR_WANT_READ)
                    link.tls_wait |= POLLIN;
                else if (err == SSL_ERROR_WANT_WRITE)
                    link.tls_wait |= POLLOUT;
                else
                    return false;
            }
        } else
#endif
        {
            ssize_t n = recv(link.fd, buf,
                             std::min(sizeof(buf), kMaxPeerBufferBytes - link.in.size()), 0);
            if (n > 0)
                link.in.append(buf, static_cast<size_t>(n));
            else if (n == 0)
                return false;
            else if (errno != EAGAIN && errno != EWOULDBLOCK)
                return false;
        }
    }

    // Parse complete frames.
    while (link.in.size() >= 4) {
        View hdr(link.in.data(), 4);
        uint32_t plen = take_u32(hdr);
        if (plen == 0 || plen > kMaxPeerFrameBytes)
            return false;
        if (link.in.size() < 4 + plen)
            break;
        auto mtype = static_cast<PeerMsgType>(static_cast<uint8_t>(link.in[4]));
        View body(link.in.data() + 5, plen - 1);
        if (mtype == MSG_HELLO && body.size() >= 4) {
            View hv = body;
            int rid = static_cast<int>(take_u32(hv));
            if (rid >= 1 && rid <= 3)
                link.remote_id = rid;
        } else {
            node.handle_peer_message(link.remote_id, mtype, body, now);
        }
        link.in.erase(0, 4 + plen);
    }

    return true;
}

void serve(PbNode& node) {
    const std::string password = []() {
        auto* p = std::getenv("TOWER_PASSWORD");
        return p ? std::string(p) : std::string();
    }();
    in_addr bind_addr{};
    bind_addr.s_addr = htonl(INADDR_LOOPBACK);
    bool tls_enabled = false;
#ifdef TOWER_SERVER_TLS
    NativeTls::Context tls_ctx;
    TlsAdmission admission(64, false);
    if (auto* pem = std::getenv("TOWER_SERVER_PEM"); pem && *pem) {
        tls_ctx = NativeTls::configure(node.bind_ip, bind_addr, !password.empty());
        tls_enabled = true;
    } else
#endif
    {
        if (inet_pton(AF_INET, node.bind_ip.c_str(), &bind_addr) != 1)
            throw std::invalid_argument("invalid --bind IPv4 address");
    }

    const int client_fd = bind_tcp_listener(node.bind_ip, client_port(node.base_port, node.node_id));
    const int peer_fd =
        bind_tcp_listener(node.hosts[node.node_id - 1], repl_port(node.base_port, node.node_id));

    std::map<int, std::shared_ptr<ClientPeer>> clients;

    while (true) {
        consensus_poll();
#ifdef TOWER_SPDK
        if (node.nvme_admin)
            node.nvme_admin->service();
#endif
        const uint64_t now = time_ms();
        node.tick(now);

        // Maintain outbound replication connections to the other 2 peers.
        if (now >= node.last_reconnect_ms + kReconnectIntervalMs) {
            node.last_reconnect_ms = now;
            for (int peer_id = 1; peer_id <= 3; ++peer_id) {
                if (peer_id == node.node_id)
                    continue;
                auto it = node.outbound.find(peer_id);
                if (it == node.outbound.end() || !it->second || it->second->fd < 0)
                    start_outbound_connect(node, peer_id);
            }
        }

        bool buffered = false;
        std::vector<pollfd> pollset;
        pollset.reserve(2 + clients.size() + node.outbound.size() + node.inbound.size());
        pollset.push_back({client_fd, POLLIN, 0});
        pollset.push_back({peer_fd, POLLIN, 0});

        std::vector<int> client_fds;
        client_fds.reserve(clients.size());
        for (auto& [sock, p] : clients) {
            short mask = static_cast<short>(p->pending ? 0 : p->out.empty() ? POLLIN : POLLOUT);
#ifdef TOWER_SERVER_TLS
            if (p->tls)
                mask = p->tls->events(mask, buffered);
#endif
            pollset.push_back({sock, mask, 0});
            client_fds.push_back(sock);
        }

        std::vector<int> out_ids;
        out_ids.reserve(node.outbound.size());
        for (auto& [pid, link] : node.outbound) {
            if (!link || link->fd < 0)
                continue;
            short mask = 0;
            if (link->connecting) {
                mask = POLLOUT;
            } else if (link->handshaking) {
                mask = link->tls_wait ? link->tls_wait : POLLOUT;
            } else {
                mask = POLLIN;
                if (!link->out.empty())
                    mask |= POLLOUT;
                if (link->tls_wait)
                    mask |= link->tls_wait;
#ifdef TOWER_SERVER_TLS
                if (link->ssl && !link->retry_write && SSL_pending(link->ssl.get()) > 0)
                    buffered = true;
#endif
            }
            pollset.push_back({link->fd, mask, 0});
            out_ids.push_back(pid);
        }

        const size_t polled_inbound = node.inbound.size();
        for (auto& link : node.inbound) {
            short mask = 0;
            if (link->handshaking) {
                mask = link->tls_wait ? link->tls_wait : POLLIN;
            } else {
                mask = POLLIN;
                if (!link->out.empty())
                    mask |= POLLOUT;
                if (link->tls_wait)
                    mask |= link->tls_wait;
#ifdef TOWER_SERVER_TLS
                if (link->ssl && !link->retry_write && SSL_pending(link->ssl.get()) > 0)
                    buffered = true;
#endif
            }
            pollset.push_back({link->fd, mask, 0});
        }

        poll(pollset.data(), pollset.size(), buffered ? 0 : 1);
        const uint64_t after_now = time_ms();

        // Accept new client connections.
        if (pollset[0].revents & POLLIN) {
            for (;;) {
                int sock = accept(client_fd, nullptr, nullptr);
                if (sock < 0)
                    break;
                try {
                    set_nonblock_nodelay(sock);
                } catch (...) {
                    close(sock);
                    continue;
                }
                if (clients.size() < 256) {
                    auto p = std::make_shared<ClientPeer>();
#ifdef TOWER_SERVER_TLS
                    if (tls_enabled) {
                        p->tls = NativeTls::open(tls_ctx.get(), sock, admission);
                        if (!p->tls) {
                            close(sock);
                            continue;
                        }
                    }
#endif
                    clients.emplace(sock, std::move(p));
                } else {
                    close(sock);
                }
            }
        }

        // Accept new inbound peer replication connections.
        if (pollset[1].revents & POLLIN) {
            for (;;) {
                int sock = accept(peer_fd, nullptr, nullptr);
                if (sock < 0)
                    break;
                try {
                    set_nonblock_nodelay(sock);
                } catch (...) {
                    close(sock);
                    continue;
                }
                auto link = std::make_unique<PeerLink>();
                link->fd = sock;
                link->inbound = true;
#ifdef TOWER_SERVER_TLS
                if (node.peer_tls_enabled) {
                    link->ssl.reset(SSL_new(node.repl_server_ctx.get()));
                    if (!link->ssl || SSL_set_fd(link->ssl.get(), sock) != 1) {
                        link->close_link();
                        continue;
                    }
                    SSL_set_accept_state(link->ssl.get());
                    link->handshaking = true;
                    link->tls_wait = POLLIN;
                } else
#endif
                {
                    link->ready = true;
                }
                node.inbound.push_back(std::move(link));
            }
        }

        // Pump outbound peer links.
        size_t idx = 2 + client_fds.size();
        for (size_t i = 0; i < out_ids.size(); ++i, ++idx) {
            int pid = out_ids[i];
            auto it = node.outbound.find(pid);
            if (it == node.outbound.end() || !it->second)
                continue;
            if (!step_peer_link(node, *it->second, pollset[idx].revents, after_now))
                node.outbound.erase(it);
        }

        // Pump inbound peer links.
        for (size_t pfd_i = 0, in_i = 0; pfd_i < polled_inbound; ++pfd_i, ++idx) {
            if (!step_peer_link(node, *node.inbound[in_i], pollset[idx].revents, after_now))
                node.inbound.erase(node.inbound.begin() + static_cast<ptrdiff_t>(in_i));
            else
                ++in_i;
        }

        // Pump client connections.
        for (size_t i = 0; i < client_fds.size(); ++i) {
            int sock = client_fds[i];
            short events = pollset[2 + i].revents;
            auto p = clients.at(sock);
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
                    ssize_t n = recv(sock, data, sizeof(data), 0);
                    if (n <= 0)
                        drop = true;
                    else
                        p->in.append(data, static_cast<size_t>(n));
                }
            }
            if (!drop && !p->pending && !p->out.empty()) {
#ifdef TOWER_SERVER_TLS
                if (p->tls) {
                    if (p->tls->can_start_write() && !p->tls->send(p->out))
                        drop = true;
                } else
#endif
                {
                    ssize_t n = send(sock, p->out.data(), p->out.size(), kSendFlags);
                    if (n > 0)
                        p->out.erase(0, static_cast<size_t>(n));
                    else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK)
                        drop = true;
                }
            }
            if (p->in.size() > 262144)
                drop = true;
            if (!drop && !p->pending && p->out.empty() && !p->in.empty()) {
                try {
                    handle_client(p, node, password, tls_enabled);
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
                        ssize_t n = send(sock, p->out.data(), p->out.size(), kSendFlags);
                        if (n > 0)
                            p->out.erase(0, static_cast<size_t>(n));
                        else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK)
                            drop = true;
                    }
                }
            }
            if (drop) {
                p->alive = false;
                close(sock);
                clients.erase(sock);
            }
        }

        // Eagerly flush any newly enqueued outbound peer frames right away.
        for (auto it = node.outbound.begin(); it != node.outbound.end();) {
            auto& link = *it->second;
            if (link.ready && !link.out.empty() && !link.retry_write) {
                if (!step_peer_link(node, link, 0, after_now)) {
                    it = node.outbound.erase(it);
                    continue;
                }
            }
            ++it;
        }
    }
}

} // namespace

int main(int argc, char** argv) try {
    uint32_t partitions = static_cast<uint32_t>(env_size("TOWER_PB_PARTITIONS", 6, 1, 256));
    uint64_t lease_ms = env_size("TOWER_PB_LEASE_MS", 500, 50, 30000);
    size_t cache_mib = env_size("TOWER_PB_CACHE_MIB", 0, 0, 65536);
    bool direct = env_size("TOWER_PB_DIRECT", 0, 0, 1) != 0;
    bool word_index = env_size("TOWER_PB_WORD_INDEX", 0, 0, 1) != 0;
    SlotScheme slot_scheme = SlotScheme::crc16_16384;
    std::string bind_ip = "127.0.0.1";
    std::string config_path, nvme_pcie, nvme_tcp, nvme_set;
    std::vector<const char*> pos;

    for (int i = 1; i < argc; ++i) {
        View arg(argv[i]);
        if (arg == "--partitions" && i + 1 < argc) {
            partitions = static_cast<uint32_t>(std::stoull(argv[++i]));
        } else if (arg == "--slot-scheme" && i + 1 < argc) {
            slot_scheme = parse_slot_scheme(argv[++i]);
        } else if (arg == "--lease-ms" && i + 1 < argc) {
            lease_ms = std::stoull(argv[++i]);
        } else if (arg == "--cache-mib" && i + 1 < argc) {
            cache_mib = std::stoull(argv[++i]);
        } else if (arg == "--direct") {
            direct = true;
        } else if (arg == "--word-index") {
            word_index = true;
        } else if (arg == "--config" && i + 1 < argc) {
            config_path = argv[++i];
        } else if (arg == "--nvme-pcie" && i + 1 < argc) {
            nvme_pcie = argv[++i];
        } else if (arg == "--nvme-tcp" && i + 1 < argc) {
            nvme_tcp = argv[++i];
        } else if (arg == "--nvme-set" && i + 1 < argc) {
            nvme_set = argv[++i];
        } else if (arg == "--bind" && i + 1 < argc) {
            bind_ip = argv[++i];
        } else {
            pos.push_back(argv[i]);
        }
    }

    const int nvme_targets = (!nvme_pcie.empty()) + (!nvme_tcp.empty()) + (!nvme_set.empty());
    if (nvme_targets > 1)
        throw std::invalid_argument("specify at most one of --nvme-pcie, --nvme-tcp, --nvme-set");
    if (partitions == 0 || partitions > 256)
        throw std::invalid_argument("--partitions must be 1..256");
    if (lease_ms < 50 || lease_ms > 30000)
        throw std::invalid_argument("--lease-ms must be 50..30000");
    if (pos.size() != 3 && pos.size() != 6)
        throw std::runtime_error(
            "tower_pb [--partitions N] [--slot-scheme hash65536|crc16] [--lease-ms MS] "
            "[--cache-mib N] [--direct] [--word-index] [--config TOML] "
            "[--nvme-pcie TR | --nvme-tcp TR | --nvme-set MAP] [--bind IP] "
            "ID BASE_PORT DATA_DIR [IP1 IP2 IP3]");

    int id = std::stoi(pos[0]), base = std::stoi(pos[1]);
    const bool want_peer_tls =
        std::getenv("TOWER_PEER_PEM") && *std::getenv("TOWER_PEER_PEM");
    const int max_port = want_peer_tls ? (base + 1024 + 3 * 256) : (base + 24);
    if (id < 1 || id > 3 || base < 1024 || max_port > 65535)
        throw std::runtime_error("invalid node id or port range");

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

    verify_identity(lock, id, base, partitions, slot_scheme, hosts);

    PbNode node(slot_scheme, lease_ms);
    node.node_id = id;
    node.base_port = base;
    node.data_dir = pos[2];
    node.bind_ip = bind_ip;
    node.hosts = {hosts[0], hosts[1], hosts[2]};
    node.configured_partitions = partitions;
    node.owner_cores = static_cast<uint32_t>(env_size("TOWER_PB_CORES", 2, 1, 64));
    node.default_flush_ms = env_size("TOWER_PB_FLUSH_MS", 50, 1, 10000);
    node.pages_per_part = env_size("TOWER_PB_PAGES", 16384, 512, 1ULL << 26);
    node.max_keys_per_part = env_size("TOWER_PB_KEYS", 8192, 64, 1ULL << 24);
    node.tail_entries = env_size("TOWER_PB_TAIL_ENTRIES", 1024, 4, 65536);
    node.tail_bytes = env_size("TOWER_PB_TAIL_BYTES", 64ULL << 20, 4096, 1ULL << 30);
    node.cache_mib = cache_mib;
    node.direct = direct;
    node.word_index = word_index;

    if (!config_path.empty())
        node.namespaces = NamespaceTable::load_file(config_path);

    if (nvme_targets) {
#ifdef TOWER_SPDK
        NvmeSet nvme = !nvme_set.empty()
                           ? open_nvme_layout(nvme_set, partitions)
                           : open_nvme_set(!nvme_tcp.empty() ? nvme_tcp : nvme_pcie, 1,
                                           !nvme_tcp.empty(), partitions);
        node.nvme_admin = nvme.admin;
        node.nvme_slices = std::move(nvme.owners);
        node.using_nvme = true;
#else
        throw std::invalid_argument("NVMe backend requires a TOWER_SPDK build");
#endif
    }

#ifdef TOWER_SERVER_TLS
    if (want_peer_tls) {
        auto* peer_pem = std::getenv("TOWER_PEER_PEM");
        auto* peer_ca = std::getenv("TOWER_PEER_CA");
        if (!peer_ca || !*peer_ca)
            throw std::invalid_argument("peer mTLS requires both TOWER_PEER_PEM and TOWER_PEER_CA");
        node.g0_peer_tls = std::make_unique<PeerTlsBridge>(peer_pem, peer_ca, id, base,
                                                           /*group_count=*/1, node.hosts);
        node.repl_server_ctx = make_peer_ssl_ctx(TLS_server_method(), peer_pem, peer_ca);
        node.repl_client_ctx = make_peer_ssl_ctx(TLS_client_method(), peer_pem, peer_ca);
        node.peer_tls_enabled = true;
    }
#endif

    // Open single libraft Group 0 control plane on ports base + 1..3.
    const std::string g0_dir = node.data_dir + "/g0";
    std::filesystem::create_directories(g0_dir);

    std::array<std::string, 3> pub_strs;
    const char* pub_ptrs[3];
#ifdef TOWER_SERVER_TLS
    std::array<std::string, 3> tls_strs;
    const char* tls_ptrs[3];
#endif
    for (int v = 1; v <= 3; ++v) {
        pub_strs[v - 1] = std::string(hosts[v - 1]) + ":" + std::to_string(raft_port(base, 0, v));
        pub_ptrs[v - 1] = pub_strs[v - 1].c_str();
#ifdef TOWER_SERVER_TLS
        if (node.g0_peer_tls) {
            tls_strs[v - 1] = "127.0.0.1:" +
                              std::to_string(peer_tls_internal_port(base, id, 0, v));
            tls_ptrs[v - 1] = tls_strs[v - 1].c_str();
        }
#endif
    }
    const char* const* override_ptrs = nullptr;
#ifdef TOWER_SERVER_TLS
    if (node.g0_peer_tls)
        override_ptrs = tls_ptrs;
#endif
    node.g0_raft = consensus_open(id, pub_ptrs, override_ptrs, g0_dir.c_str(), &node, g0_apply_cb,
                                  g0_snapshot_cb, g0_restore_cb);

    serve(node);
} catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
}
