// SPDX-License-Identifier: BUSL-1.1
// Standalone CPU 1, RAM-only NVMe/TCP fixture. Wrap the transport's call
// to the SPDK target and the bdev's completion back to that transport.
#include "spdk/event.h"
#include "spdk/env.h"
#include "spdk/nvmf_transport.h"
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>

enum { max_queues = 16, depth = 4096, limit = 1 << 21 };

struct sample {
    uint64_t queue, cid, sector, blocks, begin, end;
};
struct log_data {
    uint64_t version, count, complete, every;
    struct sample records[limit];
};
static struct log_data *log_data;
static struct sample *active[max_queues][depth];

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

static struct sample **
slot(struct spdk_nvmf_request *req)
{
    const struct spdk_nvme_cmd *cmd = &req->cmd->nvme_cmd;
    unsigned q = req->qpair->qid;
    if (!q || cmd->opc != SPDK_NVME_OPC_READ) {
        return NULL;
    }
    if (q >= max_queues || cmd->cid >= depth || cmd->nsid != 1 ||
        spdk_env_get_current_core() != 1) {
        abort();
    }
    return &active[q][cmd->cid];
}

void
__wrap_spdk_nvmf_request_exec(struct spdk_nvmf_request *req)
{
    struct sample **entry = slot(req);
    if (entry) {
        const struct spdk_nvme_cmd *cmd = &req->cmd->nvme_cmd;
        if (*entry || log_data->count >= limit) {
            abort();
        }
        *entry = &log_data->records[log_data->count++];
        **entry = (struct sample){req->qpair->qid, cmd->cid,
            cmd->cdw10 | ((uint64_t)cmd->cdw11 << 32), (cmd->cdw12 & 65535) + 1, now_ns(), 0};
        // Positive control only. Keep the queue and read unmodified.
        if (log_data->every && !(log_data->count % log_data->every)) {
            while (now_ns() - (*entry)->begin < 350000) {}
        }
    }
    __real_spdk_nvmf_request_exec(req);
}

int
__wrap_spdk_nvmf_request_complete(struct spdk_nvmf_request *req)
{
    struct sample **entry = slot(req);
    if (entry) {
        if (!*entry || spdk_nvme_cpl_is_error(&req->rsp->nvme_cpl)) {
            abort();
        }
        (*entry)->end = now_ns();
        *entry = NULL;
        ++log_data->complete;
    }
    return __real_spdk_nvmf_request_complete(req);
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
    if (argc != 4 || (strcmp(argv[3], "plain") && strcmp(argv[3], "delay"))) {
        return 2;
    }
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
    log_data->version = 1;
    log_data->every = !strcmp(argv[3], "delay") ? 256 : 0;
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
