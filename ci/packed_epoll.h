// SPDX-License-Identifier: BUSL-1.1
// One CPU, one I/O epoll group. Report only long intervals, including
// time outside the kernel between consecutive nonblocking polls.
#include <sys/epoll.h>
#include "packed_work.h"

enum { poll_limit = 524288, poll_threshold = 250000 };
struct poll_span {
    uint64_t begin, end, cpu, inside;
};
struct poll_log {
    uint64_t first, last, calls, events, count, registrations, owners, threshold;
    struct poll_span spans[poll_limit];
};
static struct poll_log *progress;
static int group_fd = -1;
static int watched[4096];
static uint64_t cpu_base, refreshed;

static uint64_t
poll_cpu(void)
{
    struct timespec t;
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t)) {
        abort();
    }
    return (uint64_t)t.tv_sec*1000000000 + t.tv_nsec;
}

static void
poll_mark(uint64_t at, unsigned inside)
{
    uint64_t before = progress->last;
    uint64_t floor = cpu_base;
    if (!before || at-refreshed >= poll_threshold) {
        cpu_base = poll_cpu();
        at = refreshed = wire_now();
    }
    if (!before) {
        progress->first = at;
        progress->threshold = poll_threshold;
    }
    int keep = before && at-before >= poll_threshold;
    if (work) {
        work_finish(keep, inside);
    }
    if (keep) {
        if (progress->count >= poll_limit) {
            abort();
        }
        struct poll_span span = {before, at, poll_cpu()-floor, inside};
        progress->spans[progress->count++] = span;
    }
    progress->last = at;
}

int __real_epoll_ctl(int group, int op, int fd, struct epoll_event *event);
int __wrap_epoll_ctl(int group, int op, int fd, struct epoll_event *event);
int __real_epoll_wait(int group, struct epoll_event *events, int n, int timeout);
int __wrap_epoll_wait(int group, struct epoll_event *events, int n, int timeout);

int
__wrap_epoll_ctl(int group, int op, int fd, struct epoll_event *event)
{
    int rc = __real_epoll_ctl(group, op, fd, event);
    if (!progress || rc) {
        return rc;
    }
    int saved = errno;
    if (op == EPOLL_CTL_ADD) {
        struct sockaddr_in a, b;
        socklen_t len = sizeof(a);
        if (!getsockname(fd, (struct sockaddr *)&a, &len) && len == sizeof(a) &&
            a.sin_family == AF_INET && a.sin_addr.s_addr == htonl(INADDR_LOOPBACK) &&
            a.sin_port == htons(4420) && !getpeername(fd, (struct sockaddr *)&b, &len)) {
            if (fd >= 4096 || !(event->events & EPOLLIN) ||
                (group_fd != -1 && group_fd != group)) {
                abort();
            }
            group_fd = group;
            watched[fd] = 1;
            ++progress->registrations;
        }
    } else if (op == EPOLL_CTL_DEL && group == group_fd && fd < 4096) {
        watched[fd] = 0;
    }
    errno = saved;
    return rc;
}

int
__wrap_epoll_wait(int group, struct epoll_event *events, int n, int timeout)
{
    if (!progress || group != group_fd) {
        return __real_epoll_wait(group, events, n, timeout);
    }
    if (timeout != 0) {
        abort();
    }
    poll_mark(wire_now(), 0);
    int rc = __real_epoll_wait(group, events, n, timeout);
    int saved = errno;
    poll_mark(wire_now(), 1);
    progress->calls++;
    if (rc > 0) {
        progress->events += rc;
    }
    errno = saved;
    return rc;
}
