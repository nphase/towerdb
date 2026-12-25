// SPDX-License-Identifier: BUSL-1.1
// Linked only into the private Linux NVMe/TCP measurement binaries.
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "packed_stream.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>

static struct wire_lane *lanes;
static struct wire_stream streams[4096];

static inline uint64_t wire_now(void);
#ifdef TOWER_PDU_RECEIVE
#include "packed_epoll.h"
#include <libaio.h>
#endif

static void *
wire_map(const char *arg, size_t bytes)
{
    char *last;
    long fd = strtol(arg, &last, 10);
    struct stat st;
    if (*last || fd < 3 || fd > INT_MAX ||
        fcntl(fd, F_GET_SEALS) != (F_SEAL_GROW|F_SEAL_SHRINK|F_SEAL_SEAL) ||
        fstat(fd, &st) || !S_ISREG(st.st_mode) || st.st_nlink || st.st_size != (off_t)bytes) {
        abort();
    }
    void *mapping = mmap(NULL, bytes, PROT_READ|PROT_WRITE, MAP_SHARED, fd, 0);
    if (mapping == MAP_FAILED) {
        abort();
    }
    return mapping;
}

static void __attribute__((constructor))
wire_setup(void)
{
    const char *arg = getenv("TOWER_PDU_FD");
    if (!arg) {
        return;
    }
    lanes = wire_map(arg, sizeof(*lanes)*wire_controllers);
#ifdef TOWER_PDU_RECEIVE
    const char *polls = getenv("TOWER_POLL_GROUP_FD");
    if (polls) {
        progress = wire_map(polls, sizeof(*progress));
        if (progress->first || progress->count) {
            abort();
        }
    }
    const char *details = getenv("TOWER_WORK_FD");
    if (details) {
        work = wire_map(details, sizeof(*work));
        if (!progress || work->version || work->count) {
            abort();
        }
        work->version = getenv("TOWER_WORK_AIO") ? 2 : 1;
    }
#endif
    for (unsigned i = 0; i < wire_controllers; ++i) {
        if (lanes[i].count) {
            abort();
        }
    }
}

static inline uint64_t
wire_now(void)
{
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts)) {
        abort();
    }
    return (uint64_t)ts.tv_sec*1000000000 + ts.tv_nsec;
}

static void
wire_observe(int fd, const struct iovec *iov, size_t count, size_t done,
             uint64_t begin, uint64_t end)
{
    int saved = errno;
    if (fd < 0 || fd >= (int)(sizeof(streams)/sizeof(streams[0]))) {
        abort();
    }
    struct wire_stream *s = &streams[fd];
    if (!s->offset) {
        struct sockaddr_in addr;
        socklen_t len = sizeof(addr);
#ifdef TOWER_PDU_RECEIVE
        int rc = getsockname(fd, (struct sockaddr *)&addr, &len);
#else
        int rc = getpeername(fd, (struct sockaddr *)&addr, &len);
#endif
        if (rc || len != sizeof(addr) || addr.sin_family != AF_INET ||
            addr.sin_addr.s_addr != htonl(INADDR_LOOPBACK) || addr.sin_port != htons(4420)) {
            errno = saved;
            return;
        }
    }
    wire_iov(s, lanes, iov, count, done, begin, end);
#ifdef TOWER_PDU_RECEIVE
    if (progress && s->queue) {
        if (!watched[fd]) {
            abort();
        }
        progress->owners |= 1u << (s->queue/16);
    }
#endif
    errno = saved;
}

#ifdef TOWER_PDU_RECEIVE
unsigned
packed_enter(unsigned kind)
{
    if (!work || !progress->last) {
        return work_kinds;
    }
    unsigned prior = work_change(kind, wire_now());
    ++work->calls[kind];
    return prior;
}

void
packed_leave(unsigned prior)
{
    if (prior != work_kinds) {
        work_change(prior, wire_now());
    }
}

static inline unsigned
work_socket(int fd, unsigned kind)
{
    return work && fd >= 0 && fd < 4096 && watched[fd] ? packed_enter(kind) : work_kinds;
}

// The fixture's file bdev submits one vector per read or write. Only
// account for calls made inside a timed NVMe request on the target.
int __real_io_submit(io_context_t ctx, long nr, struct iocb *ios[]);
int __wrap_io_submit(io_context_t ctx, long nr, struct iocb *ios[]);
int __real_fsync(int fd);
int __wrap_fsync(int fd);

int
__wrap_io_submit(io_context_t ctx, long nr, struct iocb *ios[])
{
    if (!work || work->version != 2 || current_work != submission) {
        return __real_io_submit(ctx, nr, ios);
    }
    if (nr != 1 || (ios[0]->aio_lio_opcode != IO_CMD_PREADV &&
                    ios[0]->aio_lio_opcode != IO_CMD_PWRITEV)) {
        abort();
    }
    unsigned prior = packed_enter(ios[0]->aio_lio_opcode == IO_CMD_PREADV ?
                                  aio_read_call : aio_write_call);
    int rc = __real_io_submit(ctx, nr, ios);
    packed_leave(prior);
    return rc;
}

int
__wrap_fsync(int fd)
{
    if (!work || work->version != 2 || current_work != submission) {
        return __real_fsync(fd);
    }
    unsigned prior = packed_enter(sync_call);
    int rc = __real_fsync(fd);
    packed_leave(prior);
    return rc;
}

ssize_t __real_sendmsg(int fd, const struct msghdr *msg, int flags);
ssize_t __wrap_sendmsg(int fd, const struct msghdr *msg, int flags);
ssize_t __real_writev(int fd, const struct iovec *iov, int count);
ssize_t __wrap_writev(int fd, const struct iovec *iov, int count);

ssize_t
__wrap_sendmsg(int fd, const struct msghdr *msg, int flags)
{
    unsigned prior = work_socket(fd, sending);
    ssize_t n = __real_sendmsg(fd, msg, flags);
    packed_leave(prior);
    return n;
}

ssize_t
__wrap_writev(int fd, const struct iovec *iov, int count)
{
    unsigned prior = work_socket(fd, sending);
    ssize_t n = __real_writev(fd, iov, count);
    packed_leave(prior);
    return n;
}

ssize_t __real_readv(int fd, const struct iovec *iov, int count);
ssize_t __wrap_readv(int fd, const struct iovec *iov, int count);

ssize_t
__wrap_readv(int fd, const struct iovec *iov, int count)
{
    unsigned prior = work_socket(fd, receiving);
    uint64_t before = lanes ? wire_now() : 0;
    ssize_t n = __real_readv(fd, iov, count);
    uint64_t end = n > 0 && lanes ? wire_now() : 0;
    packed_leave(prior);
    if (n > 0 && lanes) {
        wire_observe(fd, iov, count, n, before, end);
    }
    return n;
}
#else
ssize_t __real_sendmsg(int fd, const struct msghdr *msg, int flags);
ssize_t __wrap_sendmsg(int fd, const struct msghdr *msg, int flags);
ssize_t __real_writev(int fd, const struct iovec *iov, int count);
ssize_t __wrap_writev(int fd, const struct iovec *iov, int count);

ssize_t
__wrap_sendmsg(int fd, const struct msghdr *msg, int flags)
{
    uint64_t before = lanes ? wire_now() : 0;
    ssize_t n = __real_sendmsg(fd, msg, flags);
    if (n > 0 && lanes) {
        wire_observe(fd, msg->msg_iov, msg->msg_iovlen, n, before, wire_now());
    }
    return n;
}

ssize_t
__wrap_writev(int fd, const struct iovec *iov, int count)
{
    uint64_t before = lanes ? wire_now() : 0;
    ssize_t n = __real_writev(fd, iov, count);
    if (n > 0 && lanes) {
        wire_observe(fd, iov, count, n, before, wire_now());
    }
    return n;
}
#endif
