// SPDX-License-Identifier: BUSL-1.1
// Fast multi-threaded, slot-aware pipelined RESP2 Redis Cluster AdTech benchmark.
#include "cluster_topology.hpp"
#ifdef TOWER_CLIENT_TLS
#include <openssl/err.h>
#include <openssl/ssl.h>
#endif
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <map>
#include <mutex>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using namespace std::chrono;

namespace {

int connect_tcp(const std::string& host, int port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        throw std::runtime_error("socket() failed");
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        ::close(fd);
        throw std::runtime_error("bad IPv4: " + host);
    }
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd);
        throw std::runtime_error("connect() failed to " + host + ":" + std::to_string(port));
    }
    return fd;
}

void write_all(int fd, const char* p, size_t n) {
#ifdef MSG_NOSIGNAL
    constexpr int kFlags = MSG_NOSIGNAL;
#else
    constexpr int kFlags = 0;
#endif
    while (n > 0) {
        ssize_t w = ::send(fd, p, n, kFlags);
        if (w <= 0)
            throw std::runtime_error("send() failed");
        p += w;
        n -= static_cast<size_t>(w);
    }
}

struct TlsConfig {
    std::string ca, cert, key;
    bool enabled() const noexcept { return !ca.empty(); }
#ifdef TOWER_CLIENT_TLS
    SSL_CTX* ctx = nullptr;
    void init() {
        if (!enabled())
            return;
        ctx = SSL_CTX_new(TLS_client_method());
        if (!ctx || SSL_CTX_set_min_proto_version(ctx, TLS1_3_VERSION) != 1)
            throw std::runtime_error("TLS_client_method setup failed");
        SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, nullptr);
        if (SSL_CTX_load_verify_locations(ctx, ca.c_str(), nullptr) != 1)
            throw std::runtime_error("failed to load --tls-ca");
        if (!cert.empty() && SSL_CTX_use_certificate_chain_file(ctx, cert.c_str()) != 1)
            throw std::runtime_error("failed to load --tls-cert");
        if (!key.empty() && SSL_CTX_use_PrivateKey_file(ctx, key.c_str(), SSL_FILETYPE_PEM) != 1)
            throw std::runtime_error("failed to load --tls-key");
    }
    ~TlsConfig() {
        if (ctx)
            SSL_CTX_free(ctx);
    }
#endif
};

struct RespReader {
    int fd = -1;
#ifdef TOWER_CLIENT_TLS
    SSL* ssl = nullptr;
#endif
    std::string buf;
    size_t pos = 0;

    void open(const std::string& host, int port, const TlsConfig& tls) {
        fd = connect_tcp(host, port);
#ifdef TOWER_CLIENT_TLS
        if (tls.enabled()) {
            ssl = SSL_new(tls.ctx);
            if (!ssl || SSL_set_fd(ssl, fd) != 1 || SSL_connect(ssl) != 1)
                throw std::runtime_error("TLS 1.3 handshake failed to " + host + ":" +
                                         std::to_string(port));
        }
#else
        if (tls.enabled())
            throw std::runtime_error("cluster_bench built without OpenSSL (TOWER_CLIENT_TLS)");
#endif
    }

    void close_conn() {
#ifdef TOWER_CLIENT_TLS
        if (ssl) {
            SSL_shutdown(ssl);
            SSL_free(ssl);
            ssl = nullptr;
        }
#endif
        if (fd >= 0) {
            ::close(fd);
            fd = -1;
        }
    }

    void write_bytes(const char* p, size_t n) {
#ifdef TOWER_CLIENT_TLS
        if (ssl) {
            while (n > 0) {
                int w = SSL_write(ssl, p, static_cast<int>(n));
                if (w <= 0)
                    throw std::runtime_error("SSL_write() failed");
                p += w;
                n -= static_cast<size_t>(w);
            }
            return;
        }
#endif
        write_all(fd, p, n);
    }

    void fill() {
        if (pos > 0 && pos == buf.size()) {
            buf.clear();
            pos = 0;
        } else if (pos > 65536) {
            buf.erase(0, pos);
            pos = 0;
        }
        char tmp[65536];
        ssize_t r =
#ifdef TOWER_CLIENT_TLS
            ssl ? SSL_read(ssl, tmp, static_cast<int>(sizeof(tmp))) :
#endif
                ::recv(fd, tmp, sizeof(tmp), 0);
        if (r <= 0)
            throw std::runtime_error("recv() EOF/error");
        buf.append(tmp, static_cast<size_t>(r));
    }

    std::string read_line() {
        while (true) {
            size_t crlf = buf.find("\r\n", pos);
            if (crlf != std::string::npos) {
                std::string s = buf.substr(pos, crlf - pos);
                pos = crlf + 2;
                return s;
            }
            fill();
        }
    }

    void skip_bytes(size_t n) {
        while (buf.size() - pos < n)
            fill();
        pos += n;
    }

    // Skips one complete RESP reply, returning true if it was an error (-...).
    bool skip_reply(std::string* err_out = nullptr) {
        std::string line = read_line();
        if (line.empty())
            return true;
        char t = line[0];
        if (t == '+' || t == ':')
            return false;
        if (t == '-') {
            if (err_out)
                *err_out = line;
            return true;
        }
        if (t == '$') {
            int64_t len = std::stoll(line.substr(1));
            if (len >= 0)
                skip_bytes(static_cast<size_t>(len) + 2);
            return false;
        }
        if (t == '*') {
            int64_t cnt = std::stoll(line.substr(1));
            bool had_err = false;
            for (int64_t i = 0; i < cnt; ++i)
                had_err |= skip_reply(err_out);
            return had_err;
        }
        return false;
    }
};

std::string encode_cmd(const std::vector<std::string_view>& args) {
    std::string out = "*" + std::to_string(args.size()) + "\r\n";
    for (auto a : args) {
        out += "$" + std::to_string(a.size()) + "\r\n";
        out.append(a.data(), a.size());
        out += "\r\n";
    }
    return out;
}

struct NodeAddr {
    std::string host;
    int port = 6380;
    bool operator<(const NodeAddr& o) const {
        return host < o.host || (host == o.host && port < o.port);
    }
    bool operator==(const NodeAddr& o) const { return host == o.host && port == o.port; }
};

struct SlotMap {
    std::vector<NodeAddr> nodes;
    std::vector<uint16_t> slot_to_node; // 16384 entries

    static SlotMap fetch(const std::string& seed_host, int seed_port, const TlsConfig& tls) {
        RespReader rd;
        rd.open(seed_host, seed_port, tls);
        auto cmd = encode_cmd({"CLUSTER", "SLOTS"});
        rd.write_bytes(cmd.data(), cmd.size());
        std::string top = rd.read_line();
        if (top.empty() || top[0] != '*') {
            rd.close_conn();
            throw std::runtime_error("unexpected CLUSTER SLOTS reply: " + top);
        }
        int64_t n_ranges = std::stoll(top.substr(1));
        SlotMap sm;
        sm.slot_to_node.assign(16384, 0);
        std::map<NodeAddr, uint16_t> idx_map;
        for (int64_t r = 0; r < n_ranges; ++r) {
            std::string arr = rd.read_line();
            int64_t elems = std::stoll(arr.substr(1));
            std::string s_line = rd.read_line();
            std::string e_line = rd.read_line();
            int start_slot = std::stoi(s_line.substr(1));
            int end_slot = std::stoi(e_line.substr(1));
            // element 2 is primary [ip, port, id]
            std::string p_arr = rd.read_line();
            int64_t p_elems = std::stoll(p_arr.substr(1));
            std::string ip_hdr = rd.read_line();
            size_t ip_len = static_cast<size_t>(std::stoll(ip_hdr.substr(1)));
            while (rd.buf.size() - rd.pos < ip_len + 2)
                rd.fill();
            std::string ip = rd.buf.substr(rd.pos, ip_len);
            rd.pos += ip_len + 2;
            std::string port_line = rd.read_line();
            int port = std::stoi(port_line.substr(1));
            for (int64_t j = 2; j < p_elems; ++j)
                rd.skip_reply();
            // skip replica entries
            for (int64_t e = 3; e < elems; ++e)
                rd.skip_reply();
            NodeAddr na{ip, port};
            auto [it, inserted] = idx_map.emplace(na, static_cast<uint16_t>(sm.nodes.size()));
            if (inserted)
                sm.nodes.push_back(na);
            for (int s = start_slot; s <= end_slot && s < 16384; ++s)
                sm.slot_to_node[static_cast<size_t>(s)] = it->second;
        }
        rd.close_conn();
        return sm;
    }
};

double percentile(std::vector<double>& v, double p) {
    if (v.empty())
        return 0.0;
    std::sort(v.begin(), v.end());
    size_t idx = std::min(v.size() - 1, static_cast<size_t>(v.size() * p / 100.0));
    return v[idx];
}

enum OpKind : uint8_t { OP_GET = 0, OP_GETMETA = 1, OP_SET_PROF = 2, OP_SET_AUD = 3, OP_INCR = 4 };

} // namespace

int main(int argc, char** argv) try {
    std::string seed_host = "127.0.0.1";
    int seed_port = 6380;
    std::string mode = "adtech"; // preload | adtech | get
    int threads = 8;
    int pipeline = 16;
    int n_keys = 20000;
    int start_id = 0;
    int client_id = 1;
    double duration_s = 20.0;
    bool split_conns = false;
    TlsConfig tls;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--seed-host" && i + 1 < argc) seed_host = argv[++i];
        else if (a == "--seed-port" && i + 1 < argc) seed_port = std::stoi(argv[++i]);
        else if (a == "--mode" && i + 1 < argc) mode = argv[++i];
        else if (a == "--threads" && i + 1 < argc) threads = std::stoi(argv[++i]);
        else if (a == "--pipeline" && i + 1 < argc) pipeline = std::stoi(argv[++i]);
        else if (a == "--keys" && i + 1 < argc) n_keys = std::stoi(argv[++i]);
        else if (a == "--start-id" && i + 1 < argc) start_id = std::stoi(argv[++i]);
        else if (a == "--client-id" && i + 1 < argc) client_id = std::stoi(argv[++i]);
        else if (a == "--duration" && i + 1 < argc) duration_s = std::stod(argv[++i]);
        else if (a == "--split-conns") split_conns = true;
        else if (a == "--tls-ca" && i + 1 < argc) tls.ca = argv[++i];
        else if (a == "--tls-cert" && i + 1 < argc) tls.cert = argv[++i];
        else if (a == "--tls-key" && i + 1 < argc) tls.key = argv[++i];
    }
#ifdef TOWER_CLIENT_TLS
    tls.init();
#endif

    auto sm = SlotMap::fetch(seed_host, seed_port, tls);
    const size_t num_nodes = sm.nodes.size();
    const std::string prof_val(512, 'P');
    const std::string aud_val(256, 'A');

    // Precompute key strings, pre-encoded RESP wire frames, and node indices for zero-allocation hot loop.
    std::vector<std::string> prof_keys(static_cast<size_t>(n_keys));
    std::vector<std::string> aud_keys(static_cast<size_t>(n_keys));
    std::vector<std::string> get_prof_wire(static_cast<size_t>(n_keys));
    std::vector<std::string> getmeta_prof_wire(static_cast<size_t>(n_keys));
    std::vector<std::string> set_prof_wire(static_cast<size_t>(n_keys));
    std::vector<std::string> set_aud_wire(static_cast<size_t>(n_keys));
    std::vector<uint16_t> prof_node(static_cast<size_t>(n_keys));
    std::vector<uint16_t> aud_node(static_cast<size_t>(n_keys));
    for (int i = 0; i < n_keys; ++i) {
        prof_keys[i] = "profiles:u" + std::to_string(start_id + i);
        aud_keys[i] = "audiences:u" + std::to_string(start_id + i);
        get_prof_wire[i] = encode_cmd({"GET", prof_keys[i]});
        getmeta_prof_wire[i] = encode_cmd({"GETMETA", prof_keys[i]});
        set_prof_wire[i] = encode_cmd({"SET", prof_keys[i], prof_val});
        set_aud_wire[i] = encode_cmd({"SET", aud_keys[i], aud_val});
        prof_node[i] = sm.slot_to_node[tower::cluster::slot_of(prof_keys[i], tower::cluster::SlotScheme::crc16_16384)];
        aud_node[i] = sm.slot_to_node[tower::cluster::slot_of(aud_keys[i], tower::cluster::SlotScheme::crc16_16384)];
    }

    struct ThreadStats {
        uint64_t counts[5]{};
        uint64_t errors = 0;
        std::vector<double> lats_us[5];
    };
    std::vector<ThreadStats> stats(static_cast<size_t>(threads));
    std::vector<std::thread> workers;

    auto t_start = steady_clock::now();
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&, t]() {
            std::vector<RespReader> conns(num_nodes);
            for (size_t n = 0; n < num_nodes; ++n)
                conns[n].open(sm.nodes[n].host, sm.nodes[n].port, tls);
            auto& st = stats[static_cast<size_t>(t)];
            std::vector<std::string> send_bufs(num_nodes);
            std::vector<std::vector<OpKind>> pending_ops(num_nodes);

            auto flush_node = [&](size_t n) {
                if (pending_ops[n].empty())
                    return;
                auto bt0 = steady_clock::now();
                conns[n].write_bytes(send_bufs[n].data(), send_bufs[n].size());
                for (OpKind op : pending_ops[n]) {
                    std::string err;
                    bool is_err = conns[n].skip_reply(&err);
                    if (is_err) {
                        ++st.errors;
                    } else {
                        ++st.counts[op];
                    }
                }
                double us = duration<double, std::micro>(steady_clock::now() - bt0).count();
                for (OpKind op : pending_ops[n]) {
                    if (st.lats_us[op].size() < 25000)
                        st.lats_us[op].push_back(us);
                }
                send_bufs[n].clear();
                pending_ops[n].clear();
            };

            if (mode == "preload") {
                int per = n_keys / threads;
                int lo = t * per;
                int hi = (t == threads - 1) ? n_keys : lo + per;
                for (int i = lo; i < hi; ++i) {
                    size_t pn = prof_node[i];
                    send_bufs[pn] += set_prof_wire[i];
                    pending_ops[pn].push_back(OP_SET_PROF);
                    if (static_cast<int>(pending_ops[pn].size()) >= pipeline)
                        flush_node(pn);

                    size_t an = aud_node[i];
                    send_bufs[an] += set_aud_wire[i];
                    pending_ops[an].push_back(OP_SET_AUD);
                    if (static_cast<int>(pending_ops[an].size()) >= pipeline)
                        flush_node(an);
                }
                for (size_t n = 0; n < num_nodes; ++n)
                    flush_node(n);
            } else {
                std::mt19937_64 rng(20261231ULL + static_cast<uint64_t>(t) * 997ULL +
                                    static_cast<uint64_t>(client_id) * 100003ULL);
                const int hot_n = std::max(100, n_keys / 5);
                // Precompute 32 frequency cap keys + wire frames per thread
                std::vector<std::string> cap_wire(32);
                std::vector<uint16_t> cap_node(32);
                for (int c = 0; c < 32; ++c) {
                    std::string ck = "frequency_caps:c" + std::to_string(client_id) + "_" +
                                     std::to_string(t) + "_" + std::to_string(c);
                    cap_wire[c] = encode_cmd({"INCRLIMIT", ck, "1", "100000"});
                    cap_node[c] = sm.slot_to_node[tower::cluster::slot_of(ck, tower::cluster::SlotScheme::crc16_16384)];
                }
                const bool is_write_worker = split_conns && (threads >= 4) && (t >= (threads * 3) / 4);
                const bool is_read_worker = split_conns && (threads >= 4) && !is_write_worker;
                auto deadline = steady_clock::now() + duration<double>(duration_s);
                while (steady_clock::now() < deadline) {
                    int kid = (rng() % 100 < 80) ? static_cast<int>(rng() % hot_n)
                                                 : static_cast<int>(rng() % n_keys);
                    uint64_t r = rng() % 100;
                    if (is_write_worker) {
                        if (r < 55) {
                            size_t n = prof_node[kid];
                            send_bufs[n] += set_prof_wire[kid];
                            pending_ops[n].push_back(OP_SET_PROF);
                            if (static_cast<int>(pending_ops[n].size()) >= pipeline)
                                flush_node(n);
                        } else if (r < 75) {
                            size_t n = aud_node[kid];
                            send_bufs[n] += set_aud_wire[kid];
                            pending_ops[n].push_back(OP_SET_AUD);
                            if (static_cast<int>(pending_ops[n].size()) >= pipeline)
                                flush_node(n);
                        } else {
                            int c = kid & 31;
                            size_t n = cap_node[c];
                            send_bufs[n] += cap_wire[c];
                            pending_ops[n].push_back(OP_INCR);
                            if (static_cast<int>(pending_ops[n].size()) >= pipeline)
                                flush_node(n);
                        }
                    } else if (mode == "get" || (is_read_worker && r < 80) || (!is_read_worker && r < 68)) {
                        size_t n = prof_node[kid];
                        send_bufs[n] += get_prof_wire[kid];
                        pending_ops[n].push_back(OP_GET);
                        if (static_cast<int>(pending_ops[n].size()) >= pipeline)
                            flush_node(n);
                    } else if (is_read_worker || r < 85) {
                        size_t n = prof_node[kid];
                        send_bufs[n] += getmeta_prof_wire[kid];
                        pending_ops[n].push_back(OP_GETMETA);
                        if (static_cast<int>(pending_ops[n].size()) >= pipeline)
                            flush_node(n);
                    } else if (r < 92) {
                        size_t n = prof_node[kid];
                        send_bufs[n] += set_prof_wire[kid];
                        pending_ops[n].push_back(OP_SET_PROF);
                        if (static_cast<int>(pending_ops[n].size()) >= pipeline)
                            flush_node(n);
                    } else if (r < 96) {
                        size_t n = aud_node[kid];
                        send_bufs[n] += set_aud_wire[kid];
                        pending_ops[n].push_back(OP_SET_AUD);
                        if (static_cast<int>(pending_ops[n].size()) >= pipeline)
                            flush_node(n);
                    } else {
                        int c = kid & 31;
                        size_t n = cap_node[c];
                        send_bufs[n] += cap_wire[c];
                        pending_ops[n].push_back(OP_INCR);
                        if (static_cast<int>(pending_ops[n].size()) >= pipeline)
                            flush_node(n);
                    }
                }
                for (size_t n = 0; n < num_nodes; ++n)
                    flush_node(n);
            }
            for (size_t n = 0; n < num_nodes; ++n)
                ::close(conns[n].fd);
        });
    }
    for (auto& w : workers)
        w.join();
    double elapsed = duration<double>(steady_clock::now() - t_start).count();

    uint64_t tot_counts[5]{};
    uint64_t tot_errors = 0;
    std::vector<double> all_lats[5];
    for (const auto& st : stats) {
        tot_errors += st.errors;
        for (int k = 0; k < 5; ++k) {
            tot_counts[k] += st.counts[k];
            all_lats[k].insert(all_lats[k].end(), st.lats_us[k].begin(), st.lats_us[k].end());
        }
    }
    uint64_t total_ops = 0;
    for (int k = 0; k < 5; ++k)
        total_ops += tot_counts[k];

    const char* names[5] = {"get", "getmeta", "set_prof", "set_aud", "incrlimit"};
    std::cout << std::fixed << std::setprecision(1);
    std::cout << "{\"mode\":\"" << mode << "\",\"client_id\":" << client_id
              << ",\"threads\":" << threads << ",\"pipeline\":" << pipeline
              << ",\"elapsed_s\":" << std::setprecision(3) << elapsed
              << ",\"total_ops\":" << total_ops
              << ",\"ops_sec\":" << std::setprecision(1) << (total_ops / std::max(elapsed, 1e-6))
              << ",\"errors\":" << tot_errors << ",\"ops\":{";
    for (int k = 0; k < 5; ++k) {
        if (k) std::cout << ",";
        std::cout << "\"" << names[k] << "\":{\"count\":" << tot_counts[k]
                  << ",\"p50_us\":" << std::setprecision(1) << percentile(all_lats[k], 50)
                  << ",\"p95_us\":" << percentile(all_lats[k], 95)
                  << ",\"p99_us\":" << percentile(all_lats[k], 99) << "}";
    }
    std::cout << "}}\n";
    return 0;
} catch (const std::exception& e) {
    std::cerr << "cluster_bench error: " << e.what() << "\n";
    return 1;
}
