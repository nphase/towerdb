// SPDX-License-Identifier: BUSL-1.1
// Online 4-phase cross-group slot rebalance orchestrator for towerctl (plain TCP + TLS 1.3 mTLS).
#pragma once
#include "cluster_topology.hpp"
#include "resp.hpp"
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#ifdef TOWER_CLIENT_TLS
#include <openssl/err.h>
#include <openssl/ssl.h>
#endif
#include <chrono>
#include <cstring>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace tower::rebalance {

struct RespValue {
    enum class Kind { simple, error, integer, bulk, nil, array };
    Kind kind = Kind::nil;
    std::string text;
    int64_t number = 0;
    std::vector<RespValue> items;
};

inline std::string encode_command(const std::vector<std::string>& args) {
    std::string out = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& a : args) {
        out += "$" + std::to_string(a.size()) + "\r\n";
        out.append(a.data(), a.size());
        out += "\r\n";
    }
    return out;
}

struct Endpoint {
    std::string host;
    int port = 0;
};

inline std::optional<Endpoint> parse_moved_redirect(View err_text) {
    // Format: "MOVED <slot> <host>:<port>"
    if (!err_text.starts_with("MOVED "))
        return std::nullopt;
    auto sp1 = err_text.find(' ');
    auto sp2 = err_text.find(' ', sp1 + 1);
    if (sp2 == View::npos)
        return std::nullopt;
    auto hp = err_text.substr(sp2 + 1);
    auto colon = hp.rfind(':');
    if (colon == View::npos || colon == 0 || colon + 1 >= hp.size())
        return std::nullopt;
    return Endpoint{std::string(hp.substr(0, colon)), std::stoi(std::string(hp.substr(colon + 1)))};
}

struct ParsedTopology {
    uint64_t epoch = 0;
    size_t group_count = 0;
    std::vector<uint8_t> slot_group;
    std::vector<Endpoint> group_leaders;
};

inline ParsedTopology parse_topology_summary(View text) {
    ParsedTopology out;
    out.slot_group.assign(cluster::total_slots, 0);
    std::istringstream iss{std::string(text)};
    std::string line;
    bool saw_header = false;
    while (std::getline(iss, line)) {
        if (!line.empty() && line.back() == '\r')
            line.pop_back();
        if (line.empty())
            continue;
        if (line.starts_with("epoch=")) {
            std::istringstream ls(line);
            std::string tok;
            while (ls >> tok) {
                if (tok.starts_with("epoch="))
                    out.epoch = std::stoull(tok.substr(6));
                else if (tok.starts_with("groups="))
                    out.group_count = std::stoull(tok.substr(7));
            }
            saw_header = true;
        } else if (line.starts_with("slot=")) {
            uint16_t start = 0, end = 0;
            size_t group = 0;
            std::istringstream ls(line);
            std::string tok;
            while (ls >> tok) {
                if (tok.starts_with("slot=")) {
                    auto rng = tok.substr(5);
                    auto dash = rng.find('-');
                    start = static_cast<uint16_t>(std::stoul(rng.substr(0, dash)));
                    end = static_cast<uint16_t>(std::stoul(rng.substr(dash + 1)));
                } else if (tok.starts_with("group=")) {
                    group = std::stoull(tok.substr(6));
                }
            }
            for (size_t s = start; s <= end && s < cluster::total_slots; ++s)
                out.slot_group[s] = static_cast<uint8_t>(group);
        }
    }
    if (!saw_header || !out.group_count || out.group_count > cluster::max_groups)
        throw std::runtime_error("invalid TOWER.TOPOLOGY output");
    out.group_leaders.resize(out.group_count);
    return out;
}

inline void populate_leaders_from_cluster_slots(const RespValue& slots_arr, ParsedTopology& topo) {
    if (slots_arr.kind != RespValue::Kind::array)
        throw std::runtime_error("CLUSTER SLOTS did not return an array");
    for (const auto& entry : slots_arr.items) {
        if (entry.kind != RespValue::Kind::array || entry.items.size() < 3)
            continue;
        auto start = static_cast<size_t>(entry.items[0].number);
        if (start >= cluster::total_slots)
            continue;
        const auto& leader_info = entry.items[2];
        if (leader_info.kind != RespValue::Kind::array || leader_info.items.size() < 2)
            continue;
        uint8_t g = topo.slot_group[start];
        if (g < topo.group_leaders.size()) {
            topo.group_leaders[g] = {leader_info.items[0].text,
                                     static_cast<int>(leader_info.items[1].number)};
        }
    }
}

struct ClientTlsOptions {
    std::string ca_file;
    std::string cert_file;
    std::string key_file;
    bool enabled() const { return !ca_file.empty(); }
};

class ClusterConn {
    int fd = -1;
    std::string buf;
#ifdef TOWER_CLIENT_TLS
    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> ctx{nullptr, SSL_CTX_free};
    std::unique_ptr<SSL, decltype(&SSL_free)> ssl{nullptr, SSL_free};
#endif

    void write_all(const char* data, size_t len) {
        while (len) {
            ssize_t n = 0;
#ifdef TOWER_CLIENT_TLS
            if (ssl) {
                n = SSL_write(ssl.get(), data, static_cast<int>(len));
                if (n <= 0)
                    throw std::runtime_error("TLS write failed");
            } else
#endif
            {
                n = ::send(fd, data, len, 0);
                if (n <= 0)
                    throw std::runtime_error("TCP write failed");
            }
            data += n;
            len -= static_cast<size_t>(n);
        }
    }

    void fill() {
        char tmp[16384];
        ssize_t n = 0;
#ifdef TOWER_CLIENT_TLS
        if (ssl) {
            n = SSL_read(ssl.get(), tmp, sizeof(tmp));
            if (n <= 0)
                throw std::runtime_error("TLS read failed");
        } else
#endif
        {
            n = ::recv(fd, tmp, sizeof(tmp), 0);
            if (n <= 0)
                throw std::runtime_error("TCP read failed");
        }
        buf.append(tmp, static_cast<size_t>(n));
    }

    std::string read_line() {
        for (;;) {
            auto pos = buf.find("\r\n");
            if (pos != std::string::npos) {
                std::string line = buf.substr(0, pos);
                buf.erase(0, pos + 2);
                return line;
            }
            fill();
        }
    }

    std::string read_exact(size_t n) {
        while (buf.size() < n)
            fill();
        std::string out = buf.substr(0, n);
        buf.erase(0, n);
        return out;
    }

    RespValue read_value() {
        auto line = read_line();
        if (line.empty())
            throw std::runtime_error("empty RESP reply");
        char tag = line[0];
        std::string body = line.substr(1);
        RespValue v;
        if (tag == '+') {
            v.kind = RespValue::Kind::simple;
            v.text = std::move(body);
            return v;
        }
        if (tag == '-') {
            v.kind = RespValue::Kind::error;
            v.text = std::move(body);
            return v;
        }
        if (tag == ':') {
            v.kind = RespValue::Kind::integer;
            v.number = std::stoll(body);
            return v;
        }
        if (tag == '$') {
            auto len = std::stoll(body);
            if (len < 0) {
                v.kind = RespValue::Kind::nil;
                return v;
            }
            v.kind = RespValue::Kind::bulk;
            v.text = read_exact(static_cast<size_t>(len));
            if (read_exact(2) != "\r\n")
                throw std::runtime_error("bad bulk string terminator");
            return v;
        }
        if (tag == '*') {
            auto count = std::stoll(body);
            if (count < 0) {
                v.kind = RespValue::Kind::nil;
                return v;
            }
            v.kind = RespValue::Kind::array;
            v.items.reserve(static_cast<size_t>(count));
            for (int64_t i = 0; i < count; ++i)
                v.items.push_back(read_value());
            return v;
        }
        throw std::runtime_error("unsupported RESP prefix");
    }

  public:
    ClusterConn(const std::string& host, int port, const ClientTlsOptions& tls,
                const std::string& password) {
        fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0)
            throw std::runtime_error("socket creation failed");
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        timeval tv{10, 0};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        if (inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
            close(fd);
            fd = -1;
            throw std::invalid_argument("invalid IPv4 host: " + host);
        }
        if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr))) {
            close(fd);
            fd = -1;
            throw std::runtime_error("connect failed to " + host + ":" + std::to_string(port));
        }
        if (tls.enabled()) {
#ifdef TOWER_CLIENT_TLS
            ctx.reset(SSL_CTX_new(TLS_client_method()));
            if (!ctx || SSL_CTX_set_min_proto_version(ctx.get(), TLS1_3_VERSION) != 1 ||
                SSL_CTX_load_verify_locations(ctx.get(), tls.ca_file.c_str(), nullptr) != 1 ||
                SSL_CTX_use_certificate_chain_file(ctx.get(), tls.cert_file.c_str()) != 1 ||
                SSL_CTX_use_PrivateKey_file(ctx.get(), tls.key_file.c_str(), SSL_FILETYPE_PEM) != 1)
                throw std::runtime_error("TLS client credentials invalid");
            SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER, nullptr);
            ssl.reset(SSL_new(ctx.get()));
            if (!ssl || SSL_set_fd(ssl.get(), fd) != 1 || SSL_connect(ssl.get()) != 1)
                throw std::runtime_error("TLS 1.3 handshake failed");
#else
            throw std::runtime_error("TLS requires an OpenSSL build");
#endif
        }
        if (!password.empty()) {
            auto r = call({"AUTH", password});
            if (r.kind != RespValue::Kind::simple || r.text != "OK")
                throw std::runtime_error("AUTH failed: " + r.text);
        }
    }

    ~ClusterConn() {
#ifdef TOWER_CLIENT_TLS
        ssl.reset();
        ctx.reset();
#endif
        if (fd >= 0)
            close(fd);
    }

    RespValue call(const std::vector<std::string>& args) {
        auto wire = encode_command(args);
        write_all(wire.data(), wire.size());
        return read_value();
    }
};

struct RebalanceResult {
    bool moved = false;
    uint16_t slot = 0;
    uint8_t src_group = 0;
    uint8_t dst_group = 0;
    uint64_t new_epoch = 0;
    size_t records = 0;
    double elapsed_ms = 0.0;
};

inline RespValue exec_routed(Endpoint ep, const ClientTlsOptions& tls, const std::string& password,
                             const std::vector<std::string>& args) {
    for (int attempt = 0; attempt < 16; ++attempt) {
        ClusterConn conn(ep.host, ep.port, tls, password);
        auto r = conn.call(args);
        if (r.kind == RespValue::Kind::error) {
            if (auto moved = parse_moved_redirect(r.text)) {
                ep = *moved;
                continue;
            }
            if (r.text.starts_with("TRYAGAIN")) {
                std::this_thread::sleep_for(std::chrono::milliseconds(150));
                continue;
            }
        }
        return r;
    }
    throw std::runtime_error("rebalance command exceeded redirect/retry limit");
}

inline RebalanceResult run_rebalance(const Endpoint& seed, uint16_t slot, uint8_t dst_group,
                                     const ClientTlsOptions& tls, const std::string& password) {
    const auto t0 = std::chrono::steady_clock::now();
    ClusterConn conn(seed.host, seed.port, tls, password);
    auto topo_resp = conn.call({"TOWER.TOPOLOGY"});
    if (topo_resp.kind != RespValue::Kind::bulk)
        throw std::runtime_error("TOWER.TOPOLOGY failed: " + topo_resp.text);
    auto topo = parse_topology_summary(topo_resp.text);
    auto slots_resp = conn.call({"CLUSTER", "SLOTS"});
    populate_leaders_from_cluster_slots(slots_resp, topo);

    if (dst_group >= topo.group_count)
        throw std::invalid_argument("destination group out of range");
    uint8_t src_group = topo.slot_group[slot];
    if (src_group == dst_group)
        return {false, slot, src_group, dst_group, topo.epoch, 0, 0.0};

    const uint64_t new_epoch = topo.epoch + 1;
    Endpoint src_ep = topo.group_leaders[src_group].port ? topo.group_leaders[src_group] : seed;
    Endpoint dst_ep = topo.group_leaders[dst_group].port ? topo.group_leaders[dst_group] : seed;

    // Phase 1: Fence & export on source group leader.
    auto fence = exec_routed(
        src_ep, tls, password,
        {"TOWER.FENCE", std::to_string(slot), std::to_string(dst_group), std::to_string(new_epoch)});
    if (fence.kind != RespValue::Kind::bulk)
        throw std::runtime_error("TOWER.FENCE failed: " + fence.text);
    auto transfer = cluster::SlotTransfer::decode(fence.text);
    if (transfer.slot != slot || transfer.src_group != src_group ||
        transfer.dst_group != dst_group || transfer.new_epoch != new_epoch)
        throw std::runtime_error("TOWER.FENCE returned mismatched SlotTransfer metadata");

    // Phase 2: Import checksummed transfer payload on destination group leader.
    auto imp = exec_routed(dst_ep, tls, password, {"TOWER.IMPORT", fence.text});
    if (imp.kind != RespValue::Kind::integer || static_cast<size_t>(imp.number) != transfer.records.size())
        throw std::runtime_error("TOWER.IMPORT failed: " + imp.text);

    // Phase 3: Commit cutover & tombstone source records on source group leader.
    auto cut = exec_routed(src_ep, tls, password,
                           {"TOWER.COMMIT_MOVE", std::to_string(slot), std::to_string(src_group),
                            std::to_string(dst_group), std::to_string(new_epoch)});
    if (cut.kind != RespValue::Kind::integer || cut.number != 1)
        throw std::runtime_error("TOWER.COMMIT_MOVE failed: " + cut.text);

    // Phase 4: Synchronize topology map on remaining groups.
    for (size_t g = 0; g < topo.group_count; ++g) {
        if (g == src_group || g == dst_group)
            continue;
        Endpoint ep = topo.group_leaders[g].port ? topo.group_leaders[g] : seed;
        auto sync = exec_routed(ep, tls, password,
                                {"TOWER.TOPOLOGY_SYNC", std::to_string(slot),
                                 std::to_string(dst_group), std::to_string(new_epoch),
                                 std::to_string(g)});
        if (sync.kind != RespValue::Kind::simple || sync.text != "OK")
            throw std::runtime_error("TOWER.TOPOLOGY_SYNC failed on group " + std::to_string(g) +
                                     ": " + sync.text);
    }

    const double elapsed_ms =
        std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    return {true, slot, src_group, dst_group, new_epoch, transfer.records.size(), elapsed_ms};
}

} // namespace tower::rebalance
