// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <algorithm>
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
#include "socket_trace.hpp"
#endif
#include <poll.h>
#include <arpa/inet.h>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <netdb.h>
#ifdef TOWER_SEGMENTS
#include <linux/tcp.h>
#else
#include <netinet/tcp.h>
#endif
#include <sys/socket.h>
#include <unistd.h>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#ifdef TOWER_CLIENT_TLS
#include <fcntl.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#endif

namespace bench {
struct ExchangeTimeout : std::runtime_error {
    using std::runtime_error::runtime_error;
};

struct TlsExchangeFailure : std::runtime_error {
    using std::runtime_error::runtime_error;
};

struct PeerClosed : std::runtime_error {
    using std::runtime_error::runtime_error;
};

// TowerDB sends these replies only when it refuses the operation. A
// complete reply leaves no uncertainty about the attempted SET.
struct LiveRefusal : std::runtime_error {
    unsigned code;
    LiveRefusal(unsigned reason, std::string_view reply)
        : std::runtime_error(std::string(reply.substr(1, reply.size() - 3))), code(reason) {}
};

struct Endpoint {
    sockaddr_in address{};
    std::string auth;
#ifdef TOWER_SEGMENTS
    int segment_size = 0;
#endif
#ifdef TOWER_CLIENT_TLS
    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> context{nullptr, SSL_CTX_free};
    std::string host;
    bool numeric = false;
#endif

    explicit Endpoint(int port) {
        address.sin_family = AF_INET;
        address.sin_port = htons(port);
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    }
    void tls(const char* name, const char* ca, const char* cert, const char* key) {
#ifdef TOWER_CLIENT_TLS
        if (!*name)
            throw std::invalid_argument("missing TLS hostname");
        context.reset(SSL_CTX_new(TLS_client_method()));
        auto ctx = context.get();
        if (!ctx || !SSL_CTX_set_min_proto_version(ctx, TLS1_3_VERSION) ||
            SSL_CTX_load_verify_locations(ctx, ca, nullptr) != 1 ||
            SSL_CTX_use_certificate_chain_file(ctx, cert) != 1 ||
            SSL_CTX_use_PrivateKey_file(ctx, key, SSL_FILETYPE_PEM) != 1 ||
            SSL_CTX_check_private_key(ctx) != 1)
            throw std::runtime_error("invalid TLS client configuration");
        SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, nullptr);
        host = name;
        numeric = inet_pton(AF_INET, name, &address.sin_addr) == 1;
        if (!numeric) {
            addrinfo hints{}, *list = nullptr;
            hints.ai_family = AF_INET;
            hints.ai_socktype = SOCK_STREAM;
            if (getaddrinfo(name, nullptr, &hints, &list))
                throw std::runtime_error("cannot resolve TLS endpoint");
            address.sin_addr = reinterpret_cast<sockaddr_in*>(list->ai_addr)->sin_addr;
            freeaddrinfo(list);
        }
#else
        throw std::runtime_error("TLS requires building latency with OpenSSL");
#endif
    }
};

class Connection {
    struct Socket {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        ~Socket() {
            if (fd >= 0)
                close(fd);
        }
    } sock;
#ifdef TOWER_CLIENT_TLS
    std::unique_ptr<SSL, decltype(&SSL_free)> session{nullptr, SSL_free};
    std::unique_ptr<char[]> tls_reply;
#endif

    ssize_t write_some(std::string_view data) {
#ifdef TOWER_CLIENT_TLS
        if (session)
            return SSL_write(session.get(), data.data(), int(data.size()));
#endif
        return send(sock.fd, data.data(), data.size(), 0);
    }
    ssize_t read_some(char* buf, size_t count) {
#ifdef TOWER_CLIENT_TLS
        if (session)
            return SSL_read(session.get(), buf, int(count));
#endif
        auto n = recv(sock.fd, buf, count, 0);
        // This is a blocking TCP socket with SO_RCVTIMEO. Do not infer
        // SSL_read failure reasons from errno on the TLS path.
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
            throw std::runtime_error("TCP receive timeout");
        return n;
    }

  public:
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;
    explicit Connection(const Endpoint& endpoint) {
        int fd = sock.fd, one = 1;
        timeval limit{5, 0};
#ifdef TOWER_SEGMENTS
        if (endpoint.segment_size && setsockopt(fd, IPPROTO_TCP, TCP_MAXSEG,
              &endpoint.segment_size, sizeof(endpoint.segment_size)))
            throw std::runtime_error("cannot set test TCP_MAXSEG");
#endif
        if (fd < 0 || setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)) ||
            setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit)) ||
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit)) ||
            connect(fd, reinterpret_cast<const sockaddr*>(&endpoint.address), sizeof(endpoint.address)))
            throw std::runtime_error("TCP connection failed");
#ifdef TOWER_CLIENT_TLS
        if (endpoint.context) {
            session.reset(SSL_new(endpoint.context.get()));
            SSL* ssl = session.get();
            if (!ssl || SSL_set_fd(ssl, fd) != 1)
                throw std::runtime_error("TLS setup failed");
            const auto* name = endpoint.host.c_str();
            auto* param = SSL_get0_param(ssl);
            X509_VERIFY_PARAM_set_hostflags(param, X509_CHECK_FLAG_NEVER_CHECK_SUBJECT);
            bool identity = endpoint.numeric
                ? X509_VERIFY_PARAM_set1_ip_asc(param, name) == 1
                : X509_VERIFY_PARAM_set1_host(param, name, 0) == 1 && SSL_set_tlsext_host_name(ssl, name) == 1;
            if (!identity || SSL_connect(ssl) != 1 || SSL_get_verify_result(ssl) != X509_V_OK)
                throw std::runtime_error("TLS handshake or peer verification failed");
        }
#endif
        if (!endpoint.auth.empty())
            request(endpoint.auth, "+OK\r\n");
    }
    // The owner retains both byte strings until the entire reply has been
    // verified. Only the oldest completely written exchange can consume data.
    struct Exchange {
        std::string_view remaining, expected;
        bool count_full, accepted = true;
        std::chrono::steady_clock::time_point progress{};
        bool may_miss = false, missed = false;
        std::chrono::steady_clock::duration largest_poll_gap{};
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
        tower::scratch::ClientSocket* timing = nullptr;
        bool poll_readiness = false;
#endif

        bool live_start = false;
        std::string_view negative{};

        // Decode only known, complete negative replies on live connections.
        // The first byte may arrive on its own, and SET initially reads
        // only five bytes for +OK. Never log arbitrary response bytes.
        void consume_negative(std::string_view part) {
            constexpr std::string_view replies[] = {
                "-BUSY reactor inbox full\r\n", "-BUSY shard queue full\r\n", "-OOM storage capacity reached\r\n"};
            for (unsigned i = 0; i < (count_full ? 3u : 2u); ++i) {
                auto response = replies[i];
                if (!response.starts_with(negative) || !response.substr(negative.size()).starts_with(part))
                    continue;
                negative = response.substr(0, negative.size() + part.size());
                if (negative.size() == response.size())
                    throw LiveRefusal(i+1, response);
                expected = response.substr(negative.size());
                return;
            }
            throw std::runtime_error("unexpected reply bytes");
        }

        // Use the timestamps already taken by the polling worker. A
        // timeout can also mean the client stopped visiting this socket.
        void check_timeout(std::chrono::steady_clock::time_point now,
                           std::chrono::steady_clock::time_point previous) {
            using namespace std::chrono;
            largest_poll_gap = std::max(largest_poll_gap, now - previous);
            if (now - progress < seconds(5))
                return;
            auto ns = [](auto d) { return std::to_string(duration_cast<nanoseconds>(d).count()); };
            std::string reason = remaining.empty() ? "TCP receive timeout" : "TCP send timeout";
            throw ExchangeTimeout(reason + " no_progress_ns=" + ns(now - progress) +
                                     " max_poll_gap_ns=" + ns(largest_poll_gap) +
                                     " unsent_bytes=" + std::to_string(remaining.size()) +
                                     " expected_bytes_left=" + std::to_string(expected.size()));
        }

        void advanced(std::chrono::steady_clock::time_point now) {
            progress = now;
            largest_poll_gap = {};
        }

        // Capacity experiments explicitly allow one complete negative SET
        // reply. Partial and mixed frames still fail byte verification.
        void consume(std::string_view part) {
            if (part.empty())
                throw PeerClosed("connection closed before complete reply");
            if (!negative.empty() || (live_start && part.front() == '-'))
                return consume_negative(part);
            live_start = false;
            // Only a version with a known TTL can return RESP2 null. A
            // fragmented reply may share just the leading '$' with a hit.
            if (may_miss) {
                if (expected.front() == '$') {
                    if (part.front() != '$')
                        throw std::runtime_error("invalid bulk reply");
                    part.remove_prefix(1);
                    expected.remove_prefix(1);
                    if (part.empty())
                        return;
                }
                may_miss = false;
                if (part.front() == '-') {
                    expected = "-1\r\n";
                    missed = true;
                }
            }
            if (count_full && part.front() == '-') {
                expected = "-OOM storage capacity reached\r\n";
                accepted = false;
            }
            count_full = false;
            if (!expected.starts_with(part))
                throw std::runtime_error("unexpected reply bytes");
            expected.remove_prefix(part.size());
        }
    };
    static constexpr size_t max_reply = 8192 + 64;

    bool request(std::string_view data, std::string_view expected, bool count_full = false) {
        char buf[max_reply];
        // The blocking seed check reads up to seven full values, an
        // array header and seven PTTL replies. Timed exchanges stay small.
        if (expected.size() > 7 * max_reply)
            throw std::length_error("reply too large");
        while (!data.empty()) {
            auto n = write_some(data);
            if (n <= 0)
                throw std::runtime_error("send failed");
            data.remove_prefix(n);
        }
        Exchange x{{}, expected, count_full};
        while (!x.expected.empty()) {
            auto n = read_some(buf, std::min(sizeof(buf), x.expected.size()));
            if (n < 0)
                throw std::runtime_error("receive failed");
            // EOF before the final byte is a truncated reply in both drivers.
            x.consume({buf, size_t(n)});
        }
        return x.accepted;
    }

    // Blocking, RESP2 only. No pending or pipelined exchanges during discovery.
    std::string info() {
        request("*1\r\n$4\r\nINFO\r\n", {});
        auto read_exactly = [&](char* out, size_t count) {
            while (count) {
                auto n = read_some(out, count);
                if (n <= 0)
                    throw std::runtime_error("incomplete INFO response");
                count -= n;
                out += n;
            }
        };
        char header[16];
        size_t used = 0;
        do {
            if (used == sizeof(header))
                throw std::runtime_error("bad INFO length");
            read_exactly(header + used, 1);
            ++used;
        } while (header[used-1] != '\n');
        if (used < 4 || header[0] != '$' || header[used-2] != '\r')
            throw std::runtime_error("expected INFO bulk string");
        size_t bytes = 0;
        auto end = header + used - 2;
        auto [p, ec] = std::from_chars(header + 1, end, bytes);
        if (ec != std::errc{} || p != end || bytes > 1024 * 1024)
            throw std::runtime_error("invalid INFO size");
        std::string body(bytes+2, '\0');
        read_exactly(body.data(), body.size());
        if (!body.ends_with("\r\n"))
            throw std::runtime_error("bad INFO terminator");
        body.resize(bytes);
        return body;
    }

    // Connect, validate the peer, authenticate and register any trace before
    // switching the TLS socket to nonblocking I/O on its sole worker.
    void enable_polling() {
#ifdef TOWER_CLIENT_TLS
        if (session) {
            const int flags = fcntl(sock.fd, F_GETFL);
            if (flags < 0 || fcntl(sock.fd, F_SETFL, flags | O_NONBLOCK) < 0)
                throw std::runtime_error("cannot set TLS socket nonblocking");
            tls_reply = std::make_unique<char[]>(max_reply);
        }
#endif
    }

#ifdef TOWER_SCRATCH
    uint32_t retransmissions() const {
        tcp_info info{};
        socklen_t size = sizeof(info);
        if (getsockopt(sock.fd, IPPROTO_TCP, TCP_INFO, &info, &size) ||
            size < offsetof(tcp_info, tcpi_total_retrans) + sizeof(info.tcpi_total_retrans))
            throw std::runtime_error("missing TCP_INFO retransmission counter");
        return info.tcpi_total_retrans;
    }
#endif

#ifdef TOWER_SEGMENTS
    tcp_info segment_info() const {
        tcp_info info{};
        socklen_t size = sizeof(info);
        if (getsockopt(sock.fd, IPPROTO_TCP, TCP_INFO, &info, &size) ||
            size < offsetof(tcp_info, tcpi_data_segs_out) + sizeof(info.tcpi_data_segs_out))
            throw std::runtime_error("missing TCP_INFO segment counters");
        return info;
    }
    void receive_stamps() {
        int one = 1;
        if (setsockopt(sock.fd, SOL_SOCKET, SO_TIMESTAMPNS, &one, sizeof(one)))
            throw std::runtime_error("cannot enable reply timestamps");
    }
    void peek_reply(tower::scratch::ReceiveClock& sample) const { sample.peek(sock.fd); }
    uint64_t encrypted_bytes() const { return BIO_number_read(SSL_get_rbio(session.get())); }
#endif

    // One nonblocking transfer per visit. Never bypass SSL on a TLS socket.
    bool advance(Exchange& x, std::chrono::steady_clock::time_point now,
                 std::chrono::steady_clock::time_point previous, bool* transferred = nullptr,
                 [[maybe_unused]] pollfd* hint = nullptr, bool pipelined = false) {
        if (transferred)
            *transferred = false;
        char plain[max_reply];
        char* buf = plain;
        if (x.expected.empty() || x.expected.size() > max_reply)
            throw std::length_error("invalid reply length");
        const bool writing = !x.remaining.empty();
        // An expired key may return "$-1\r\n" followed by a second
        // reply in the same buffer. Stop at the shortest possible frame
        // until consume() has resolved the optional null prefix.
        size_t wanted = x.expected.size();
        if (pipelined && x.may_miss)
            wanted = std::min<size_t>(wanted, x.expected.front() == '$' ? 5 : 4);
        x.check_timeout(now, previous);
        ssize_t n;
#ifdef TOWER_CLIENT_TLS
        if (session) {
            if (!tls_reply)
                throw std::logic_error("TLS polling was not enabled");
            buf = tls_reply.get();
            // The thread rotates across sessions. Clear its error queue
            // before each call and inspect the result before any other SSL
            // operation. A WANT leaves both buffers and lengths unchanged.
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
            if (x.timing && x.poll_readiness && !writing && !x.timing->read.positive) {
                // Observe, never gate a TLS call on kernel readiness.
                pollfd probe{sock.fd, POLLIN, 0};
                auto start = tower::scratch::stamp();
                int result = poll(&probe, 1, 0);
                if (result < 0 && errno != EINTR)
                    throw std::runtime_error("socket readiness probe");
                auto end = tower::scratch::stamp();
                x.timing->polling += end - start;
                if (result > 0 && (probe.revents & POLLIN) && !x.timing->readable)
                    x.timing->readable = end;
            }
            auto at = x.timing ? tower::scratch::stamp() : 0;
#endif
            ERR_clear_error();
            const int rc = writing ? SSL_write(session.get(), x.remaining.data(), int(x.remaining.size()))
                                   : SSL_read(session.get(), buf, int(wanted));
            if (rc <= 0) {
                const int error = SSL_get_error(session.get(), rc);
                if (error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE) {
                    if (hint)
                        *hint = {SSL_pending(session.get()) ? -1 : sock.fd,
                                 short(error == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT), 0};
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
                    if (x.timing)
                        (writing ? x.timing->write : x.timing->read).record(at, 0);
#endif
                    return false;
                }
                throw TlsExchangeFailure(writing ? "TLS send failed" : "TLS receive failed");
            }
#if defined(TOWER_SCRATCH) || defined(TOWER_ADMISSION_CLOCK)
            if (x.timing)
                (writing ? x.timing->write : x.timing->read).record(at, rc);
#endif
            n = rc;
        } else
#endif
        {
            n = writing ? send(sock.fd, x.remaining.data(), x.remaining.size(), MSG_DONTWAIT)
                        : recv(sock.fd, buf, wanted, MSG_DONTWAIT);
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
                    return false;
                if (errno == EPIPE || errno == ECONNRESET)
                    throw PeerClosed(writing ? "send failed" : "receive failed");
                throw std::runtime_error(writing ? "send failed" : "receive failed");
            }
        }
        if (writing) {
            if (!n)
                throw std::runtime_error("send failed");
            x.remaining.remove_prefix(n);
        } else {
            x.consume({buf, size_t(n)});
        }
        x.advanced(now);
        if (transferred)
            *transferred = true;
        return x.expected.empty();
    }
};
} // namespace bench
