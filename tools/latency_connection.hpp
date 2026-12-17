// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <arpa/inet.h>
#include <cerrno>
#include <netdb.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#ifdef TOWER_CLIENT_TLS
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#endif

namespace bench {
struct Endpoint {
    sockaddr_in address{};
    std::string auth;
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
    // Capacity experiments explicitly allow one complete negative SET reply.
    // Every other response, including partial and mixed frames, is fatal.
    bool request(std::string_view data, std::string_view expected, bool count_full = false) {
        char buf[8192 + 64];
        if (expected.size() > sizeof(buf))
            throw std::length_error("reply too large");
        while (!data.empty()) {
            auto n = write_some(data);
            if (n <= 0)
                throw std::runtime_error("send failed");
            data.remove_prefix(n);
        }
        bool accepted = true;
        while (!expected.empty()) {
            auto n = read_some(buf, expected.size());
            if (n > 0 && count_full && buf[0] == '-') {
                expected = "-OOM storage capacity reached\r\n";
                accepted = false;
            }
            count_full = false;
            if (n < 0)
                throw std::runtime_error("receive failed");
            if (n == 0)
                throw std::runtime_error("connection closed before complete reply");
            if (!expected.starts_with(std::string_view(buf, n)))
                throw std::runtime_error("unexpected reply bytes");
            expected.remove_prefix(n);
        }
        return accepted;
    }
};
} // namespace bench
