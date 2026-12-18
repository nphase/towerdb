// SPDX-License-Identifier: BUSL-1.1
// Test-only, single-core SPDK target. No PCI access. All device creation
// stays in the isolated RAM fixture in stall.sh.
#include "spdk/event.h"
#include "spdk/env.h"

#define THRESHOLD_NS 250000
#define MAX_EVENTS 262144

struct interval {
    uint64_t start, finish, cpu;
};
static struct interval gaps[MAX_EVENTS];
static uint64_t first, previous, visits, count, lost, floor_cpu, sampled;
static struct spdk_poller *poller;

static uint64_t
read_ns(clockid_t clock)
{
    struct timespec t;
    if (clock_gettime(clock, &t)) {
        perror("clock_gettime");
        abort();
    }
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

static int
sample(void *ctx)
{
    uint64_t now = read_ns(CLOCK_MONOTONIC);
    uint64_t floor = floor_cpu;

    // Bound the CPU interval from outside, even if a clock read stalls.
    if (now - sampled >= 50000) {
        floor_cpu = read_ns(CLOCK_THREAD_CPUTIME_ID);
        sampled = now = read_ns(CLOCK_MONOTONIC);
    }
    if (now - previous >= THRESHOLD_NS) {
        if (count < MAX_EVENTS) {
            gaps[count++] = (struct interval){
                previous, now, read_ns(CLOCK_THREAD_CPUTIME_ID) - floor
            };
        } else {
            ++lost;
        }
    }
    previous = now;
    ++visits;
    return SPDK_POLLER_IDLE;
}

static void
start(void *ctx)
{
    if (spdk_env_get_current_core() != 1 || spdk_env_get_core_count() != 1) {
        spdk_app_stop(1);
        return;
    }
    floor_cpu = read_ns(CLOCK_THREAD_CPUTIME_ID);
    first = previous = sampled = read_ns(CLOCK_MONOTONIC);
    poller = SPDK_POLLER_REGISTER(sample, NULL, 0);
    if (!poller) {
        spdk_app_stop(1);
    }
}

static void
stop(void)
{
    spdk_poller_unregister(&poller);
    spdk_app_stop(0);
}

int
main(int argc, char **argv)
{
    struct spdk_app_opts opts;
    int rc;
    uint64_t header[8];
    FILE *out;

    if (argc != 2 || (strcmp(argv[1], "1024") && strcmp(argv[1], "5120"))) {
        return 2;
    }
    spdk_app_opts_init(&opts, sizeof(opts));
    opts.name = "nvmf";
    opts.no_huge = true;
    opts.no_pci = true;
    opts.reactor_mask = "0x2";
    opts.mem_size = atoi(argv[1]);
    opts.shutdown_cb = stop;
    rc = spdk_app_start(&opts, start, NULL);
    spdk_app_fini();
    if (rc || !visits || lost) {
        return 1;
    }
    // A partial capture, failed shutdown or reused fixture cannot qualify.
    out = fopen("/dev/shm/tower-target", "wbx");
    if (out == NULL) {
        return 1;
    }
    header[0] = 1;
    header[1] = THRESHOLD_NS;
    header[2] = first;
    header[3] = previous;
    header[4] = visits;
    header[5] = count;
    header[6] = lost;
    header[7] = 1;
    if (fwrite(header, sizeof(header), 1, out) != 1 ||
        fwrite(gaps, sizeof(*gaps), count, out) != count || fclose(out)) {
        return 1;
    }
    return 0;
}
