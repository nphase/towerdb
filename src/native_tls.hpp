// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <arpa/inet.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>

namespace tower {

// Reloadable TLS 1.3 mTLS server context. Existing SSL* connections hold their
// own OpenSSL refcount on the previous SSL_CTX*, so reload() swaps the active
// context atomically for new handshakes without dropping live connections.
class TlsContext {
    mutable std::mutex mu_;
    std::shared_ptr<SSL_CTX> ctx_;
    std::string pem_path_;
    std::string ca_path_;

    static std::shared_ptr<SSL_CTX> build_ssl_ctx(const std::string& pem, const std::string& ca) {
        std::shared_ptr<SSL_CTX> ctx(SSL_CTX_new(TLS_server_method()), SSL_CTX_free);
        if (!ctx || SSL_CTX_set_min_proto_version(ctx.get(), TLS1_3_VERSION) != 1 ||
            SSL_CTX_set_num_tickets(ctx.get(), 0) != 1)
            return nullptr;
        SSL_CTX_set_session_cache_mode(ctx.get(), SSL_SESS_CACHE_OFF);
        SSL_CTX_set_mode(ctx.get(), SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
        SSL_CTX_set_verify(ctx.get(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
        SSL_CTX_set_default_passwd_cb(ctx.get(), [](char*, int, int, void*) { return 0; });
        if (SSL_CTX_use_certificate_chain_file(ctx.get(), pem.c_str()) != 1 ||
            SSL_CTX_use_PrivateKey_file(ctx.get(), pem.c_str(), SSL_FILETYPE_PEM) != 1 ||
            SSL_CTX_check_private_key(ctx.get()) != 1 ||
            SSL_CTX_load_verify_locations(ctx.get(), ca.c_str(), nullptr) != 1)
            return nullptr;
        return ctx;
    }

  public:
    TlsContext(std::shared_ptr<SSL_CTX> ctx, std::string pem, std::string ca)
        : ctx_(std::move(ctx)), pem_path_(std::move(pem)), ca_path_(std::move(ca)) {}

    static std::shared_ptr<TlsContext> create(const std::string& pem, const std::string& ca) {
        ERR_clear_error();
        auto ctx = build_ssl_ctx(pem, ca);
        if (!ctx)
            throw std::runtime_error("invalid mTLS credentials");
        return std::make_shared<TlsContext>(std::move(ctx), pem, ca);
    }

    std::shared_ptr<SSL_CTX> current() const {
        std::lock_guard lock(mu_);
        return ctx_;
    }

    bool reload() {
        ERR_clear_error();
        auto fresh = build_ssl_ctx(pem_path_, ca_path_);
        if (!fresh) {
            ERR_clear_error();
            return false;
        }
        std::lock_guard lock(mu_);
        ctx_ = std::move(fresh);
        return true;
    }
};
// Shared by all socket owners. Only a new connection and its first
// successful AUTH (or disconnect) contend for a pending slot.
struct TlsAdmission {
    const size_t limit;
    const bool profile;
    std::atomic<size_t> pending = 0;
    std::atomic<uint64_t> refused = 0, abandoned = 0, completed = 0, authenticated = 0;
    std::atomic<uint64_t> calls = 0, cpu_ns = 0, auth_ns = 0;

    TlsAdmission(size_t cap, bool timing) : limit(cap), profile(timing) {}
    bool acquire() {
        auto n = pending.load(std::memory_order_relaxed);
        while (n < limit) {
            if (pending.compare_exchange_weak(n, n + 1, std::memory_order_relaxed))
                return true;
        }
        refused.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    template <class Field> void report(Field field) const {
        field("mtls_pending_limit", limit);
        field("mtls_pending", pending.load());
        field("mtls_limit_refused", refused.load());
        field("mtls_abandoned", abandoned.load());
        field("mtls_handshakes", completed.load());
        field("mtls_authenticated", authenticated.load());
        if (profile) {
            field("mtls_handshake_calls", calls.load());
            field("mtls_handshake_cpu_ns", cpu_ns.load());
            field("mtls_auth_ns", auth_ns.load());
        }
    }
};

// Configure once, before binding the one listener or opening any storage.
// One thread at a time drives an SSL object. With a handshake worker, it
// returns to the accepting owner before any application reads or writes.
class NativeTls {
    using Clock = std::chrono::steady_clock;
    enum class Op { handshake, ready, read, write, closing };
    TlsAdmission& admission;
    bool awaiting_auth = true;
    Clock::time_point accepted = Clock::now();
    std::unique_ptr<SSL, decltype(&SSL_free)> ssl;
    Op op = Op::handshake;
    short wait = POLLIN;
    Clock::time_point deadline = accepted + std::chrono::seconds(5);
    Clock::time_point auth_deadline = deadline;
    size_t retry_write = 0;
    bool pending = false;

    static uint64_t thread_time() {
        timespec t{};
        if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t))
            throw std::runtime_error("mTLS thread clock failed");
        return uint64_t(t.tv_sec) * 1'000'000'000 + t.tv_nsec;
    }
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
    using Context = std::shared_ptr<TlsContext>;
    static Context configure(const std::string& ip, in_addr& address, bool password) {
        if (inet_pton(AF_INET, ip.c_str(), &address) != 1)
            throw std::invalid_argument("--mtls-bind expects an IPv4 address");
        // Allow only 127/8, 10/8, 172.16/12 and 192.168/16.
        uint32_t host = ntohl(address.s_addr);
        if (host >> 24 != 127 && host >> 24 != 10 && host >> 20 != 0xac1 && host >> 16 != 0xc0a8)
            throw std::invalid_argument("--mtls-bind requires loopback or a private IPv4 address");
        auto pem = std::getenv("TOWER_SERVER_PEM");
        if (!pem || !*pem)
            pem = std::getenv("TOWER_TLS_PEM");
        auto ca = std::getenv("TOWER_CLIENT_CA");
        if (!ca || !*ca)
            ca = std::getenv("TOWER_TLS_CA");
        if (!password || !pem || !*pem || !ca || !*ca)
            throw std::invalid_argument("mTLS requires TOWER_PASSWORD, TOWER_SERVER_PEM and TOWER_CLIENT_CA");
        return TlsContext::create(pem, ca);
    }

  private:
    NativeTls(SSL_CTX* ctx, int fd, TlsAdmission& stats)
        : admission(stats), ssl(SSL_new(ctx), SSL_free) {
        if (!ssl || SSL_set_fd(ssl.get(), fd) != 1)
            throw std::runtime_error("mTLS socket setup failed");
        SSL_set_accept_state(ssl.get());
    }

  public:
    static std::unique_ptr<NativeTls> open(SSL_CTX* ctx, int fd, TlsAdmission& stats) {
        if (!stats.acquire())
            return nullptr;
        try {
            return std::unique_ptr<NativeTls>(new NativeTls(ctx, fd, stats));
        } catch (...) {
            stats.pending.fetch_sub(1, std::memory_order_relaxed);
            throw;
        }
    }
    static std::unique_ptr<NativeTls> open(TlsContext* ctx, int fd, TlsAdmission& stats) {
        if (!ctx)
            return nullptr;
        auto ssl_ctx = ctx->current();
        return open(ssl_ctx.get(), fd, stats);
    }
    ~NativeTls() {
        if (awaiting_auth) {
            admission.abandoned.fetch_add(1, std::memory_order_relaxed);
            admission.pending.fetch_sub(1, std::memory_order_relaxed);
        }
    }
    void authenticated() {
        if (!awaiting_auth)
            return;
        awaiting_auth = false;
        if (admission.profile) {
            auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - accepted);
            admission.auth_ns.fetch_add(elapsed.count(), std::memory_order_relaxed);
        }
        admission.authenticated.fetch_add(1, std::memory_order_relaxed);
        admission.pending.fetch_sub(1, std::memory_order_relaxed);
    }
    // A pre-poll send must never take the place of an SSL retry.
    bool can_start_write() const { return op == Op::ready; }
    bool retrying_write() const { return op == Op::write; }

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
        auto start = admission.profile ? thread_time() : 0;
        ERR_clear_error();
        int rc = SSL_accept(ssl.get());
        // Obtain the error before any other call can alter errno.
        int error = rc == 1 ? SSL_ERROR_NONE : SSL_get_error(ssl.get(), rc);
        if (admission.profile) {
            auto elapsed = thread_time() - start;
            admission.cpu_ns.fetch_add(elapsed, std::memory_order_relaxed);
            admission.calls.fetch_add(1, std::memory_order_relaxed);
        }
        if (rc != 1)
            return retry(Op::handshake, error) ? Step::yield : Step::close;
        admission.completed.fetch_add(1, std::memory_order_relaxed);
        op = Op::ready;
        auth_deadline = Clock::now() + std::chrono::seconds(5);
        // AUTH may have arrived together with the final handshake record.
        // Force one read even if a different thread resumes this connection
        // and the kernel no longer reports any bytes on the socket.
        pending = true;
        events |= POLLIN;
        return Step::proceed;
    }

#ifdef TOWER_RX_CLOCK
    uint64_t wire_read() const { return BIO_number_read(SSL_get_rbio(ssl.get())); }
#endif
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
        const size_t n = retry_write ? std::min(retry_write, output.size()) : output.size();
        int rc = SSL_write(ssl.get(), output.data(), static_cast<int>(n));
        if (rc <= 0) {
            if (!retry(Op::write, SSL_get_error(ssl.get(), rc)))
                return false;
            retry_write = n;
            return true;
        }
        op = Op::ready;
        retry_write = 0;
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
