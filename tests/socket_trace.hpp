// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "scratch.hpp"
#include <charconv>
#include <chrono>
#include <fcntl.h>
#include <new>
#include <span>
#include <sys/mman.h>
#include <sys/stat.h>
#if defined(TOWER_RX_CLOCK) || defined(TOWER_SEGMENTS)
#include <sys/socket.h>
#include <cstring>
#endif

namespace tower::scratch {
inline uint64_t stamp(std::chrono::steady_clock::time_point t = std::chrono::steady_clock::now()) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
}

// Positive byte counts are plaintext sizes, never keys or values. One
// socket owner updates a transfer. Failed exchanges invalidate the run.
struct Transfer {
    uint64_t first = 0, last = 0, work = 0, calls = 0, retries = 0, bytes = 0, positive = 0;

    void record(uint64_t at, size_t count) {
        auto done = stamp();
        if (!calls++)
            first = at;
        last = done;
        work += done - at;
        if (!count)
            ++retries;
        else if (!positive)
            positive = done;
        bytes += count;
    }
};
#if defined(TOWER_RX_CLOCK) || defined(TOWER_SEGMENTS)
// Linux diagnostic builds only, one request in flight per TLS socket.
// Retain no contents. A missing stamp or partial record is not a zero delay.
struct ReceiveClock {
    uint64_t begin = 0, before = 0, realtime = 0, after = 0;
    uint64_t kernel = 0, queued = 0, consumed = 0;

    static uint64_t ns(const timespec& t) {
        return uint64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
    }

    void peek(int fd) {
        begin = stamp();
        // Linux TCP MSG_TRUNC reports the length without copying data.
        // MSG_PEEK leaves the entire stream for OpenSSL.
        char ignored[16384];
        iovec iov{ignored, sizeof(ignored)};
        alignas(cmsghdr) char control[CMSG_SPACE(sizeof(timespec))]{};
        msghdr msg{};
        msg.msg_iov = &iov;
        msg.msg_iovlen = 1;
        msg.msg_control = control;
        msg.msg_controllen = sizeof(control);
        auto n = recvmsg(fd, &msg, MSG_DONTWAIT | MSG_PEEK | MSG_TRUNC);
        timespec t{};
        before = stamp();
        if (clock_gettime(CLOCK_REALTIME, &t))
            throw std::runtime_error("cannot sample receive clock");
        after = stamp();
        realtime = ns(t);
        if (n <= 0 || (msg.msg_flags & MSG_CTRUNC))
            return;
        queued = n;
        for (auto h = CMSG_FIRSTHDR(&msg); h; h = CMSG_NXTHDR(&msg, h)) {
            if (h->cmsg_level == SOL_SOCKET && h->cmsg_type == SCM_TIMESTAMPNS &&
                h->cmsg_len == CMSG_LEN(sizeof(t))) {
                std::memcpy(&t, CMSG_DATA(h), sizeof(t));
                kernel = ns(t);
            }
        }
    }
};
#endif
struct ServerSocket {
    uint64_t slot = 0, poll_start = 0, poll_end = 0, readable = 0;
    Transfer read, write;
#ifdef TOWER_ADMISSION_CLOCK
    // First read attempt, then the parse that actually admitted the frame.
    uint64_t previous_start = 0, previous_end = 0, wait_ms = 0, parse_start = 0, parsed = 0;
#ifdef TOWER_RX_CLOCK
    ReceiveClock rx;
#endif
#endif
};
// One row per completed response. A separate descriptor preserves the
// existing socket trace layout when TCP_INFO is disabled.
struct ReplyTcp {
    uint64_t slot = 0;
    uint64_t read_start = 0, read_end = 0, send_start = 0, send_end = 0;
    uint32_t at_read = 0, at_send = 0;
};
static_assert(sizeof(ReplyTcp) == 48);

struct ClientSocket {
    uint64_t slot = 0, dispatch = 0, readable = 0, polling = 0, gap = 0;
    Transfer write, read;
};
#ifdef TOWER_ADMISSION_CLOCK
#ifdef TOWER_RX_CLOCK
static_assert(sizeof(ServerSocket) == 30 * sizeof(uint64_t));
#else
static_assert(sizeof(ServerSocket) == 23 * sizeof(uint64_t));
#endif
constexpr size_t arrival_limit = 12 * 16000;
#else
static_assert(sizeof(ServerSocket) == 18 * sizeof(uint64_t));
#endif
static_assert(sizeof(ClientSocket) == 19 * sizeof(uint64_t));

// Diagnostic binaries only. Separate fixed-size anonymous files for the two
// processes. The launcher reads the server file only after process loss.
template<class Row, size_t count = trace_limit>
class SocketTrace {
    std::span<Row> rows;

  public:
    explicit SocketTrace(const char* setting_name = "TOWER_SCRATCH_SOCKET_FD") {
        auto value = std::getenv(setting_name);
        if (!value)
            return;
        auto end = value + std::string_view(value).size();
        int fd = -1;
        auto parsed = std::from_chars(value, end, fd);
        struct stat st{};
        constexpr int seals = F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL;
        constexpr size_t bytes = count * sizeof(Row);
        if (parsed.ec != std::errc{} || parsed.ptr != end || fd < 3 ||
            fcntl(fd, F_GET_SEALS) != seals || fstat(fd, &st) || !S_ISREG(st.st_mode) ||
            st.st_nlink || st.st_size != off_t(bytes))
            throw std::invalid_argument("invalid scratch recording descriptor or size");
        auto data = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (data == MAP_FAILED)
            throw std::runtime_error("cannot map scratch recording");
        rows = {new (data) Row[count]{}, count};
    }
    SocketTrace(const SocketTrace&) = delete;
    SocketTrace& operator=(const SocketTrace&) = delete;
    ~SocketTrace() {
        if (!rows.empty())
            munmap(rows.data(), rows.size_bytes());
    }
    std::span<Row> samples() const { return rows; }
};
} // namespace tower::scratch
