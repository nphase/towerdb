// SPDX-License-Identifier: BUSL-1.1
// Standalone CPU 1, isolated NVMe/TCP fixtures. Wrap the transport's call
// to the SPDK target and the bdev's completion back to that transport.
#include "spdk/event.h"
#include "spdk/env.h"
#include "spdk/nvmf_transport.h"
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#ifdef TOWER_PDU_RECEIVE
#include "packed_work.h"
#endif

#ifdef TOWER_PACKED_CLOCK
enum { limit = 1 << 22 };
#else
enum { limit = 1 << 21 };
#endif
enum { controllers = 4, max_queues = 16, depth = 4096 };

struct sample {
    uint64_t queue, cid, sector, blocks, begin, end;
};
struct log_data {
    uint64_t version, count, complete, every;
    struct sample records[limit];
};
static struct log_data *log_data;
static struct sample *active[controllers * max_queues][depth];

static uint64_t
now_ns(void)
{
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t)) {
        abort();
    }
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

void __real_spdk_nvmf_request_exec(struct spdk_nvmf_request *);
int __real_spdk_nvmf_request_complete(struct spdk_nvmf_request *);
void __wrap_spdk_nvmf_request_exec(struct spdk_nvmf_request *);
int __wrap_spdk_nvmf_request_complete(struct spdk_nvmf_request *);

static unsigned
slot(struct spdk_nvmf_request *req, uint8_t opcode)
{
    const struct spdk_nvme_cmd *cmd = &req->cmd->nvme_cmd;
    unsigned q = req->qpair->qid;
    if (!q || cmd->opc != opcode) {
        return 0;
    }
    if (q >= max_queues || cmd->cid >= depth || cmd->nsid != 1 ||
        spdk_env_get_current_core() != 1) {
        abort();
    }
    if (log_data->version == 1) {
        return q;
    }
    // Every controller can reuse the same QID and CID concurrently.
    // Only the four private subsystem names in spdk_group are valid.
#define STALL "nqn.2025-01.io.towerdb:stall"
    static const char *const names[] = {STALL, STALL ".2", STALL ".3", STALL ".4"};
#undef STALL
    const char *nqn = spdk_nvmf_subsystem_get_nqn(spdk_nvmf_ctrlr_get_subsystem(req->qpair->ctrlr));
    for (unsigned i = 0; i < controllers; ++i) {
        if (!strcmp(names[i], nqn)) {
            return i * max_queues + q;
        }
    }
    abort();
}

#ifdef TOWER_FSYNC_TRACE
// The single target reactor enters the AIO bdev synchronously. Attribute
// fsync only on this same thread, inside a particular FLUSH command.
struct barrier {
    uint64_t queue, cid, entry, begin, end, leave;
};
struct barriers {
    uint64_t version, count;
    struct barrier records[1 << 18];
};
static struct barriers *flushes;
static _Thread_local struct barrier *current;
int __real_fsync(int);
int __wrap_fsync(int);

int
__wrap_fsync(int fd)
{
    if (!current) {
        return __real_fsync(fd);
    }
    if (current->begin) {
        abort();
    }
    current->begin = now_ns();
    int rc = __real_fsync(fd);
    int saved = errno;
    current->end = now_ns();
    if (rc) {
        abort();
    }
    errno = saved;
    return rc;
}
#endif

static unsigned
record_queue(struct spdk_nvmf_request *req)
{
#ifdef TOWER_PACKED_CLOCK
    uint8_t op = req->cmd->nvme_cmd.opc;
    if (op == SPDK_NVME_OPC_WRITE || op == SPDK_NVME_OPC_FLUSH) {
        return slot(req, op);
    }
#endif
    return slot(req, SPDK_NVME_OPC_READ);
}

void
__wrap_spdk_nvmf_request_exec(struct spdk_nvmf_request *req)
{
    unsigned q = record_queue(req);
    if (q) {
        const struct spdk_nvme_cmd *cmd = &req->cmd->nvme_cmd;
        struct sample **entry = &active[q][cmd->cid];
        if (*entry || log_data->count >= limit) {
            abort();
        }
        *entry = &log_data->records[log_data->count++];
        **entry = (struct sample){q, cmd->cid,
            cmd->cdw10 | ((uint64_t)cmd->cdw11 << 32), (cmd->cdw12 & 65535) + 1, now_ns(), 0};
#ifdef TOWER_PACKED_CLOCK
        // Preserve the underlying queue and command IDs across opcodes.
        if (cmd->opc == SPDK_NVME_OPC_WRITE) {
            (*entry)->queue += controllers * max_queues;
        } else if (cmd->opc == SPDK_NVME_OPC_FLUSH) {
            (*entry)->queue += 2 * controllers * max_queues;
            (*entry)->sector = (*entry)->blocks = 0;
        }
#endif
        // Positive control only. Keep the queue and read unmodified.
        if (log_data->every && !(log_data->count % log_data->every)) {
            while (now_ns() - (*entry)->begin < 350000) {}
        }
    }
#ifdef TOWER_FSYNC_TRACE
    unsigned flush = slot(req, SPDK_NVME_OPC_FLUSH);
    if (flush) {
        if (current || flushes->count >= (1 << 18)) {
            abort();
        }
        current = &flushes->records[flushes->count];
        *current = (struct barrier){flush, req->cmd->nvme_cmd.cid, now_ns(), 0, 0, 0};
    }
#endif
#ifdef TOWER_PDU_RECEIVE
    unsigned prior = q ? packed_enter(submission) : work_kinds;
#endif
    __real_spdk_nvmf_request_exec(req);
#ifdef TOWER_PDU_RECEIVE
    packed_leave(prior);
#endif
#ifdef TOWER_FSYNC_TRACE
    if (flush) {
        current->leave = now_ns();
        if (!current->end) {
            abort();
        }
        current = NULL;
        ++flushes->count;
    }
#endif
}

int
__wrap_spdk_nvmf_request_complete(struct spdk_nvmf_request *req)
{
    unsigned q = record_queue(req);
    if (q) {
        struct sample **entry = &active[q][req->cmd->nvme_cmd.cid];
        if (!*entry || spdk_nvme_cpl_is_error(&req->rsp->nvme_cpl)) {
            abort();
        }
        (*entry)->end = now_ns();
        *entry = NULL;
        ++log_data->complete;
    }
#ifdef TOWER_PDU_RECEIVE
    unsigned prior = q ? packed_enter(completion) : work_kinds;
    int rc = __real_spdk_nvmf_request_complete(req);
    packed_leave(prior);
    return rc;
#else
    return __real_spdk_nvmf_request_complete(req);
#endif
}

static void
start(void *ctx)
{
    if (spdk_env_get_current_core() != 1 || spdk_env_get_core_count() != 1) {
        spdk_app_stop(1);
    }
}

int
main(int argc, char **argv)
{
    struct spdk_app_opts opts;
    struct stat st;
    char *end;
#ifdef TOWER_FSYNC_TRACE
    if (argc != 5 || (strcmp(argv[3], "set") && strcmp(argv[3], "set-delay"))) {
        return 2;
    }
#else
    if (argc != 4 || (strcmp(argv[3], "plain") && strcmp(argv[3], "delay") &&
                      strcmp(argv[3], "set") && strcmp(argv[3], "set-delay"))) {
        return 2;
    }
#endif
    long fd = strtol(argv[2], &end, 10);
    int seals = F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL;
    if (*end || fd < 3 || fd > INT_MAX || fcntl(fd, F_GET_SEALS) != seals ||
        fstat(fd, &st) || !S_ISREG(st.st_mode) || st.st_nlink || st.st_size != sizeof(*log_data)) {
        return 2;
    }
    log_data = mmap(NULL, st.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (log_data == MAP_FAILED || log_data->version) {
        return 1;
    }
    log_data->version = !strncmp(argv[3], "set", 3) ? 2 : 1;
    log_data->every = strstr(argv[3], "delay") ? 256 : 0;
#ifdef TOWER_PACKED_CLOCK
    if (strcmp(argv[3], "set")) {
        return 2;
    }
    log_data->version = 3;
#endif
#ifdef TOWER_FSYNC_TRACE
    long log_fd = strtol(argv[4], &end, 10);
    if (*end || log_fd < 3 || log_fd > INT_MAX || fcntl(log_fd, F_GET_SEALS) != seals ||
        fstat(log_fd, &st) || !S_ISREG(st.st_mode) || st.st_nlink || st.st_size != sizeof(*flushes)) {
        return 2;
    }
    flushes = mmap(NULL, st.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, log_fd, 0);
    if (flushes == MAP_FAILED || flushes->version) {
        return 1;
    }
    flushes->version = 1;
#endif
    spdk_app_opts_init(&opts, sizeof(opts));
    opts.name = "nvmf";
    opts.no_huge = true;
    opts.no_pci = true;
    opts.reactor_mask = "0x2";
    opts.mem_size = 1024;
    opts.rpc_addr = argv[1];
    int rc = spdk_app_start(&opts, start, NULL);
    spdk_app_fini();
    return rc;
}
