// SPDX-License-Identifier: BUSL-1.1
// Test-only, single-core SPDK target. No PCI access. All device creation
// stays inside an isolated container. The optional shared recording survives SIGKILL.
#include "spdk/event.h"
#include "spdk/env.h"
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>

#define THRESHOLD_NS 250000
#define MAX_EVENTS 262144

struct interval {
    uint64_t start, finish, cpu;
};
static struct interval local[MAX_EVENTS];
static struct interval *gaps = local;
static uint64_t *shared;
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
    if (shared) {
        shared[3] = now;
        shared[4] = visits;
        shared[6] = lost;
        // The parent reads only after waitpid. Never publish a partial gap.
        __atomic_store_n(&shared[5], count, __ATOMIC_RELEASE);
    }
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
    if (shared) {
        shared[0] = 1;
        shared[1] = THRESHOLD_NS;
        shared[2] = first;
        shared[7] = 1;
    }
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

    if ((argc != 2 && argc != 4) || (strcmp(argv[1], "1024") && strcmp(argv[1], "5120"))) {
        return 2;
    }
    spdk_app_opts_init(&opts, sizeof(opts));
    if (argc == 4) {
        struct stat st;
        char *end;
        long fd = strtol(argv[3], &end, 10);
        int seals = F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL;
        if (*end || fd < 3 || fd > INT_MAX || fcntl(fd, F_GET_SEALS) != seals ||
            fstat(fd, &st) || !S_ISREG(st.st_mode) || st.st_nlink ||
            st.st_size != sizeof(header) + sizeof(local)) {
            return 2;
        }
        shared = mmap(NULL, st.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (shared == MAP_FAILED) {
            return 1;
        }
        gaps = (struct interval *)(shared + 8);
        opts.rpc_addr = argv[2];
    }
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
    if (shared) {
        return 0;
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
