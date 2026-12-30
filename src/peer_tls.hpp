// SPDX-License-Identifier: BUSL-1.1
// Non-blocking TLS 1.3 mutual-TLS bridge for inter-voter libraft RPC channels.
#pragma once
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace tower::cluster {

// Deterministic internal loopback ports for libraft when peer mTLS is enabled.
// Each (node_id, group_id, voter_id) gets a unique restart-stable port on 127.0.0.1.
inline int peer_tls_internal_port(int base_port, int my_id, size_t group_id, int voter_id) {
    return base_port + 1024 + (my_id - 1) * 256 + static_cast<int>(group_id) * 4 + voter_id;
}

class PeerTlsBridge {
    static constexpr size_t max_buf = 262144;

    struct Listener {
        int fd = -1;
        bool inbound = false; // true = external TLS -> local libraft; false = local libraft -> remote TLS
        std::string target_host;
        int target_port = 0;
    };

    struct Tunnel {
        int plain_fd = -1;
        int tls_fd = -1;
        bool inbound = false;
        bool tls_connecting = false;
        bool tls_handshake = true;
        bool plain_connecting = false;
        bool plain_eof = false;
        bool tls_eof = false;
        short tls_wait = POLLIN;
        size_t retry_write = 0;
        std::unique_ptr<SSL, decltype(&SSL_free)> ssl{nullptr, SSL_free};
        std::string to_tls;
        std::string to_plain;

        ~Tunnel() {
            ssl.reset();
            if (tls_fd >= 0)
                close(tls_fd);
            if (plain_fd >= 0)
                close(plain_fd);
        }
    };

    std::shared_ptr<SSL_CTX> server_ctx;
    std::shared_ptr<SSL_CTX> client_ctx;
    std::vector<Listener> listeners;
    std::jthread worker;

    static void set_nonblock_nodelay(int fd) {
        if (fcntl(fd, F_SETFL, O_NONBLOCK) < 0)
            throw std::runtime_error("peer tls nonblocking");
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    }

    static int bind_listener(const std::string& ip, int port) {
        int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
        if (fd < 0)
            throw std::runtime_error("peer tls socket");
        int one = 1;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1) {
            close(fd);
            throw std::invalid_argument("peer tls invalid IPv4 address");
        }
        if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) || listen(fd, 64)) {
            int err = errno;
            close(fd);
            throw std::runtime_error("peer tls bind/listen failed on " + ip + ":" +
                                     std::to_string(port) + ": " + std::strerror(err));
        }
        return fd;
    }

    static int start_connect(const std::string& ip, int port, bool& in_progress) {
        int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
        if (fd < 0)
            return -1;
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1) {
            close(fd);
            return -1;
        }
        int rc = connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        if (rc == 0) {
            in_progress = false;
            return fd;
        }
        if (errno == EINPROGRESS) {
            in_progress = true;
            return fd;
        }
        close(fd);
        return -1;
    }

    static bool connect_succeeded(int fd) {
        int err = 0;
        socklen_t len = sizeof(err);
        return getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) == 0 && err == 0;
    }

    static std::shared_ptr<SSL_CTX> make_ctx(const SSL_METHOD* method, const char* pem, const char* ca) {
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

    bool step_tunnel(Tunnel& t, short plain_ev, short tls_ev) {
        if ((plain_ev & (POLLERR | POLLNVAL)) || (tls_ev & (POLLERR | POLLNVAL)))
            return false;

        if (t.plain_connecting && (plain_ev & (POLLOUT | POLLHUP))) {
            if (!connect_succeeded(t.plain_fd))
                return false;
            t.plain_connecting = false;
        }
        if (t.tls_connecting && (tls_ev & (POLLOUT | POLLHUP))) {
            if (!connect_succeeded(t.tls_fd))
                return false;
            t.tls_connecting = false;
        }

        // Complete TLS 1.3 mTLS handshake first.
        if (!t.tls_connecting && t.tls_handshake) {
            ERR_clear_error();
            int rc = t.inbound ? SSL_accept(t.ssl.get()) : SSL_connect(t.ssl.get());
            if (rc == 1) {
                t.tls_handshake = false;
                t.tls_wait = 0;
                if (t.inbound)
                    inbound_ok.fetch_add(1, std::memory_order_relaxed);
                else
                    outbound_ok.fetch_add(1, std::memory_order_relaxed);
            } else {
                int err = SSL_get_error(t.ssl.get(), rc);
                if (err == SSL_ERROR_WANT_READ) {
                    t.tls_wait = POLLIN;
                    return true;
                }
                if (err == SSL_ERROR_WANT_WRITE) {
                    t.tls_wait = POLLOUT;
                    return true;
                }
                rejected.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
        }

        if (t.tls_connecting || t.tls_handshake || t.plain_connecting)
            return true;

        // Read from local plain socket -> to_tls buffer.
        if (!t.plain_eof && t.to_tls.size() < max_buf && (plain_ev & (POLLIN | POLLHUP))) {
            char buf[16384];
            ssize_t n = recv(t.plain_fd, buf, std::min(sizeof(buf), max_buf - t.to_tls.size()), 0);
            if (n > 0)
                t.to_tls.append(buf, static_cast<size_t>(n));
            else if (n == 0)
                t.plain_eof = true;
            else if (errno != EAGAIN && errno != EWOULDBLOCK)
                return false;
        }

        // Flush to_tls -> SSL_write.
        t.tls_wait = 0;
        if (!t.to_tls.empty()) {
            ERR_clear_error();
            size_t chunk = t.retry_write ? std::min(t.retry_write, t.to_tls.size()) : t.to_tls.size();
            int rc = SSL_write(t.ssl.get(), t.to_tls.data(), static_cast<int>(chunk));
            if (rc > 0) {
                t.retry_write = 0;
                t.to_tls.erase(0, static_cast<size_t>(rc));
            } else {
                int err = SSL_get_error(t.ssl.get(), rc);
                if (err == SSL_ERROR_WANT_WRITE || err == SSL_ERROR_WANT_READ) {
                    t.retry_write = chunk;
                    t.tls_wait = err == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT;
                } else {
                    return false;
                }
            }
        }

        // Read from SSL_read -> to_plain buffer (unless SSL_write is retrying).
        if (!t.retry_write && !t.tls_eof && t.to_plain.size() < max_buf &&
            ((tls_ev & (POLLIN | POLLHUP)) || SSL_pending(t.ssl.get()) > 0)) {
            char buf[16384];
            ERR_clear_error();
            int rc = SSL_read(t.ssl.get(), buf, static_cast<int>(std::min(sizeof(buf), max_buf - t.to_plain.size())));
            if (rc > 0) {
                t.to_plain.append(buf, static_cast<size_t>(rc));
            } else {
                int err = SSL_get_error(t.ssl.get(), rc);
                if (err == SSL_ERROR_ZERO_RETURN) {
                    t.tls_eof = true;
                } else if (err == SSL_ERROR_WANT_READ) {
                    t.tls_wait |= POLLIN;
                } else if (err == SSL_ERROR_WANT_WRITE) {
                    t.tls_wait |= POLLOUT;
                } else {
                    return false;
                }
            }
        }

        // Flush to_plain -> local plain socket.
        if (!t.to_plain.empty()) {
            ssize_t n = send(t.plain_fd, t.to_plain.data(), t.to_plain.size(), MSG_NOSIGNAL);
            if (n > 0)
                t.to_plain.erase(0, static_cast<size_t>(n));
            else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK)
                return false;
        }

        if ((t.plain_eof && t.to_tls.empty()) || (t.tls_eof && t.to_plain.empty()))
            return false;
        return true;
    }

    void run(std::stop_token token) {
        std::vector<std::unique_ptr<Tunnel>> tunnels;
        while (!token.stop_requested()) {
            std::vector<pollfd> pfds;
            pfds.reserve(listeners.size() + tunnels.size() * 2);
            for (const auto& l : listeners)
                pfds.push_back({l.fd, POLLIN, 0});
            bool any_buffered = false;
            for (const auto& t : tunnels) {
                short pmask = 0;
                if (t->plain_connecting) {
                    pmask = POLLOUT;
                } else if (!t->tls_connecting && !t->tls_handshake) {
                    if (!t->plain_eof && t->to_tls.size() < max_buf)
                        pmask |= POLLIN;
                    if (!t->to_plain.empty())
                        pmask |= POLLOUT;
                }
                short tmask = 0;
                if (t->tls_connecting) {
                    tmask = POLLOUT;
                } else if (t->tls_handshake) {
                    tmask = t->tls_wait ? t->tls_wait : POLLIN;
                } else {
                    if (t->tls_wait)
                        tmask |= t->tls_wait;
                    if (!t->retry_write && !t->tls_eof && t->to_plain.size() < max_buf)
                        tmask |= POLLIN;
                    if (!t->to_tls.empty())
                        tmask |= POLLOUT;
                    if (!t->retry_write && SSL_pending(t->ssl.get()) > 0)
                        any_buffered = true;
                }
                pfds.push_back({t->plain_fd, pmask, 0});
                pfds.push_back({t->tls_fd, tmask, 0});
            }

            const size_t polled_tunnels = tunnels.size();
            poll(pfds.data(), pfds.size(), any_buffered ? 0 : 2);

            // Accept new connections on listeners.
            for (size_t i = 0; i < listeners.size(); ++i) {
                if (!(pfds[i].revents & POLLIN))
                    continue;
                for (;;) {
                    int accepted = accept(listeners[i].fd, nullptr, nullptr);
                    if (accepted < 0)
                        break;
                    try {
                        set_nonblock_nodelay(accepted);
                    } catch (...) {
                        close(accepted);
                        continue;
                    }
                    auto tun = std::make_unique<Tunnel>();
                    tun->inbound = listeners[i].inbound;
                    if (listeners[i].inbound) {
                        tun->tls_fd = accepted;
                        tun->plain_fd = start_connect(listeners[i].target_host,
                                                      listeners[i].target_port, tun->plain_connecting);
                        if (tun->plain_fd < 0)
                            continue;
                        tun->ssl.reset(SSL_new(server_ctx.get()));
                        if (!tun->ssl || SSL_set_fd(tun->ssl.get(), tun->tls_fd) != 1)
                            continue;
                        SSL_set_accept_state(tun->ssl.get());
                        tun->tls_wait = POLLIN;
                    } else {
                        tun->plain_fd = accepted;
                        tun->tls_fd = start_connect(listeners[i].target_host,
                                                    listeners[i].target_port, tun->tls_connecting);
                        if (tun->tls_fd < 0)
                            continue;
                        tun->ssl.reset(SSL_new(client_ctx.get()));
                        if (!tun->ssl || SSL_set_fd(tun->ssl.get(), tun->tls_fd) != 1)
                            continue;
                        SSL_set_connect_state(tun->ssl.get());
                        tun->tls_wait = POLLOUT;
                    }
                    tunnels.push_back(std::move(tun));
                }
            }

            // Pump only tunnels that were present in pfds (newly accepted ones wait for next poll).
            const size_t base = listeners.size();
            for (size_t pfd_i = 0, tun_i = 0; pfd_i < polled_tunnels; ++pfd_i) {
                short pev = pfds[base + pfd_i * 2].revents;
                short tev = pfds[base + pfd_i * 2 + 1].revents;
                if (!step_tunnel(*tunnels[tun_i], pev, tev)) {
                    tunnels.erase(tunnels.begin() + static_cast<ptrdiff_t>(tun_i));
                } else {
                    ++tun_i;
                }
            }
        }
    }

  public:
    std::atomic<uint64_t> inbound_ok = 0;
    std::atomic<uint64_t> outbound_ok = 0;
    std::atomic<uint64_t> rejected = 0;

    PeerTlsBridge(const char* pem, const char* ca, int my_id, int base_port, size_t group_count,
                  const std::array<std::string, 3>& hosts)
        : server_ctx(make_ctx(TLS_server_method(), pem, ca)),
          client_ctx(make_ctx(TLS_client_method(), pem, ca)) {
        try {
            for (size_t g = 0; g < group_count; ++g) {
                int pub_my = base_port + static_cast<int>(g) * 16 + my_id;
                int int_my = peer_tls_internal_port(base_port, my_id, g, my_id);
                // Public TLS listener -> local libraft loopback port.
                listeners.push_back({bind_listener(hosts[my_id - 1], pub_my), true, "127.0.0.1", int_my});
                // Local forwarder listeners -> remote peer public TLS ports.
                for (int v = 1; v <= 3; ++v) {
                    if (v == my_id)
                        continue;
                    int fwd_local = peer_tls_internal_port(base_port, my_id, g, v);
                    int pub_remote = base_port + static_cast<int>(g) * 16 + v;
                    listeners.push_back(
                        {bind_listener("127.0.0.1", fwd_local), false, hosts[v - 1], pub_remote});
                }
            }
        } catch (...) {
            for (auto& l : listeners)
                if (l.fd >= 0)
                    close(l.fd);
            throw;
        }
        worker = std::jthread([this](std::stop_token token) { run(token); });
    }

    ~PeerTlsBridge() {
        worker.request_stop();
        if (worker.joinable())
            worker.join();
        for (auto& l : listeners)
            if (l.fd >= 0)
                close(l.fd);
    }
};

} // namespace tower::cluster
