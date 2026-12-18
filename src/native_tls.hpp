// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <arpa/inet.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <chrono>
#include <cstdlib>
#include <memory>
#include <stdexcept>
#include <string>

namespace tower {
// Configure once, before binding the one listener or opening any storage.
// Only the accepting owner ever drives a connection's SSL object.
class NativeTls {
    using Clock = std::chrono::steady_clock;
    enum class Op { handshake, ready, read, write, closing };
    std::unique_ptr<SSL, decltype(&SSL_free)> ssl;
    Op op = Op::handshake;
    short wait = POLLIN;
    Clock::time_point deadline = Clock::now() + std::chrono::seconds(5);
    Clock::time_point auth_deadline = deadline;
    bool pending = false;

    bool retry(Op action, int error) {
        if (error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE)
            return false;
        if (op == Op::ready)
            deadline = Clock::now() + std::chrono::seconds(5);
        op = action;
        wait = error == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT;
        return true;
    }

  public:
    using Context = std::shared_ptr<SSL_CTX>;
    static Context configure(const std::string& ip, in_addr& address, bool password) {
        if (inet_pton(AF_INET, ip.c_str(), &address) != 1)
            throw std::invalid_argument("--mtls-bind expects an IPv4 address");
        // Allow only 127/8, 10/8, 172.16/12 and 192.168/16.
        uint32_t host = ntohl(address.s_addr);
        if (host >> 24 != 127 && host >> 24 != 10 && host >> 20 != 0xac1 && host >> 16 != 0xc0a8)
            throw std::invalid_argument("--mtls-bind requires loopback or a private IPv4 address");
        auto pem = std::getenv("TOWER_SERVER_PEM");
        auto ca = std::getenv("TOWER_CLIENT_CA");
        if (!password || !pem || !*pem || !ca || !*ca)
            throw std::invalid_argument("mTLS requires TOWER_PASSWORD, TOWER_SERVER_PEM and TOWER_CLIENT_CA");
        Context ctx(SSL_CTX_new(TLS_server_method()), SSL_CTX_free);
        if (!ctx || SSL_CTX_set_min_proto_version(ctx.get(), TLS1_3_VERSION) != 1 ||
            SSL_CTX_set_num_tickets(ctx.get(), 0) != 1)
            throw std::runtime_error("mTLS context setup failed");
        SSL_CTX_set_session_cache_mode(ctx.get(), SSL_SESS_CACHE_OFF);
        SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
        SSL_CTX_set_default_passwd_cb(ctx.get(), [](char*, int, int, void*) { return 0; });
        if (SSL_CTX_use_certificate_chain_file(ctx.get(), pem) != 1 ||
            SSL_CTX_use_PrivateKey_file(ctx.get(), pem, SSL_FILETYPE_PEM) != 1 ||
            SSL_CTX_check_private_key(ctx.get()) != 1 ||
            SSL_CTX_load_verify_locations(ctx.get(), ca, nullptr) != 1)
            throw std::runtime_error("invalid mTLS credentials");
        return ctx;
    }

    NativeTls(SSL_CTX* ctx, int fd) : ssl(SSL_new(ctx), SSL_free) {
        if (!ssl || SSL_set_fd(ssl.get(), fd) != 1)
            throw std::runtime_error("mTLS socket setup failed");
        SSL_set_accept_state(ssl.get());
    }

    short events(short mask, bool& buffered) const {
        if (op != Op::ready)
            return wait;
        if (pending && (mask & POLLIN))
            buffered = true;
        return mask;
    }

    enum class Step { proceed, yield, close };

    // A blocked write must be retried with the identical buffer before any
    // further I/O. A retry never extends the original authentication deadline.
    Step advance(short& events, bool authenticated) {
        if ((!authenticated && Clock::now() >= auth_deadline) ||
            (op != Op::ready && Clock::now() >= deadline))
            return Step::close;
        if (op == Op::ready) {
            if (pending)
                events |= POLLIN;
            return Step::proceed;
        }
        if (!(events & wait))
            return events & POLLHUP ? Step::close : Step::yield;
        if (op == Op::write) {
            events = 0;
            return Step::proceed;
        }
        if (op == Op::read) {
            events = POLLIN;
            return Step::proceed;
        }
        if (op == Op::closing)
            return close_notify() ? Step::yield : Step::close;
        ERR_clear_error();
        int rc = SSL_accept(ssl.get());
        if (rc != 1)
            return retry(Op::handshake, SSL_get_error(ssl.get(), rc)) ? Step::yield : Step::close;
        op = Op::ready;
        auth_deadline = Clock::now() + std::chrono::seconds(5);
        // AUTH may have arrived together with the final handshake record.
        events |= POLLIN;
        return Step::proceed;
    }

    Step receive(char* data, int length, ssize_t& received) {
        ERR_clear_error();
        int n = SSL_read(ssl.get(), data, length);
        int error = n > 0 ? SSL_ERROR_NONE : SSL_get_error(ssl.get(), n);
        pending = n > 0 && SSL_pending(ssl.get()) > 0;
        // A protocol write during a read must finish before sending replies.
        if (error == SSL_ERROR_WANT_WRITE)
            return retry(Op::read, error) ? Step::yield : Step::close;
        op = Op::ready;
        if (n <= 0 && error != SSL_ERROR_WANT_READ && error != SSL_ERROR_ZERO_RETURN)
            return Step::close;
        received = error == SSL_ERROR_WANT_READ ? -1 : n;
        return Step::proceed;
    }

    bool send(std::string& output) {
        ERR_clear_error();
        int rc = SSL_write(ssl.get(), output.data(), static_cast<int>(output.size()));
        if (rc <= 0)
            return retry(Op::write, SSL_get_error(ssl.get(), rc));
        op = Op::ready;
        output.erase(0, rc);
        return true;
    }

    // Send our close_notify after the last reply. We do not wait for the
    // peer's alert on a server-initiated QUIT.
    bool close_notify() {
        ERR_clear_error();
        int rc = SSL_shutdown(ssl.get());
        return rc < 0 && retry(Op::closing, SSL_get_error(ssl.get(), rc));
    }
};
} // namespace tower
