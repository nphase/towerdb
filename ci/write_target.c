// SPDX-License-Identifier: BUSL-1.1
// Test-only NVMe/TCP timing on the four temporary Linux AIO namespaces.
#include "spdk/event.h"
#include "spdk/env.h"
#include "spdk/nvmf_transport.h"
#include "write_shared.h"

static struct write_map *recording;
static bool calibrate;
static uint32_t inline_limit;
static struct spdk_nvmf_request *active[write_owners];

static uint64_t
now_ns(void)
{
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t)) {
        abort();
    }
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

static unsigned
owner(struct spdk_nvmf_request *req)
{
    const struct spdk_nvme_cmd *cmd = &req->cmd->nvme_cmd;
    if (!req->qpair->qid || (cmd->opc != SPDK_NVME_OPC_WRITE && cmd->opc != SPDK_NVME_OPC_FLUSH)) {
        return write_owners;
    }
    if (cmd->nsid != 1 || spdk_env_get_current_core() != 1) {
        abort();
    }
#define NQN "nqn.2025-01.io.towerdb:stall"
    static const char *const names[] = {NQN, NQN ".2", NQN ".3", NQN ".4"};
#undef NQN
    const char *name = spdk_nvmf_subsystem_get_nqn(spdk_nvmf_ctrlr_get_subsystem(req->qpair->ctrlr));
    for (unsigned i = 0; i < write_owners; ++i) {
        if (!strcmp(name, names[i])) {
            return i;
        }
    }
    abort();
}

void __real_spdk_nvmf_request_exec(struct spdk_nvmf_request *);
int __real_spdk_nvmf_request_complete(struct spdk_nvmf_request *);
void __wrap_spdk_nvmf_request_exec(struct spdk_nvmf_request *);
int __wrap_spdk_nvmf_request_complete(struct spdk_nvmf_request *);

void
__wrap_spdk_nvmf_request_exec(struct spdk_nvmf_request *req)
{
    unsigned i = owner(req);
    if (i != write_owners) {
        struct write_lane *lane = &recording->lanes[i];
        uint64_t state = __atomic_load_n(&lane->state, __ATOMIC_ACQUIRE);
        // Synchronous initialization precedes the asynchronous writer.
        if (state) {
            const struct spdk_nvme_cmd *cmd = &req->cmd->nvme_cmd;
            bool flush = cmd->opc == SPDK_NVME_OPC_FLUSH;
            uint64_t sector = cmd->cdw10 | ((uint64_t)cmd->cdw11 << 32);
            if (state != 1 || lane->count >= write_limit || active[i] || lane->qid != req->qpair->qid ||
                (!flush && (lane->sector != sector || lane->blocks != (cmd->cdw12 & 65535) + 1u))) {
                abort();
            }
            struct write_record *r = &lane->records[lane->count];
            if ((r->op == 'F') != flush || (!flush && ((r->op == 'D') != (sector < 2)))) {
                abort();
            }
            active[i] = req;
            lane->cid = cmd->cid;
            r->begin = now_ns();
            if (inline_limit && !flush) {
                const struct spdk_nvme_sgl_descriptor *sgl = &cmd->dptr.sgl1;
                bool in_cmd = sgl->generic.type == SPDK_NVME_SGL_TYPE_DATA_BLOCK &&
                              sgl->unkeyed.subtype == SPDK_NVME_SGL_SUBTYPE_OFFSET;
                bool separate = sgl->generic.type == SPDK_NVME_SGL_TYPE_TRANSPORT_DATA_BLOCK &&
                                sgl->unkeyed.subtype == SPDK_NVME_SGL_SUBTYPE_TRANSPORT;
                if ((!in_cmd && !separate) || sgl->unkeyed.length != lane->blocks * 4096 ||
                    in_cmd != (sgl->unkeyed.length <= inline_limit)) {
                    abort();
                }
                // Each lane holds at most 2^21 commands. Count inline
                // data commands and three-page data commands separately.
                if (r->op == 'B') {
                    lane->reserved += (uint64_t)in_cmd + ((uint64_t)(lane->blocks == 3) << 32);
                }
            }
            __atomic_store_n(&lane->state, 2, __ATOMIC_RELEASE);
            if (calibrate && !((lane->count + 1) % 1024)) {
                while (now_ns() - r->begin < 500000) {}
                ++lane->delayed;
            }
        }
    }
    __real_spdk_nvmf_request_exec(req);
}

int
__wrap_spdk_nvmf_request_complete(struct spdk_nvmf_request *req)
{
    unsigned i = owner(req);
    if (i != write_owners && active[i]) {
        struct write_lane *lane = &recording->lanes[i];
        if (req != active[i] || __atomic_load_n(&lane->state, __ATOMIC_ACQUIRE) != 2 ||
            spdk_nvme_cpl_is_error(&req->rsp->nvme_cpl)) {
            abort();
        }
        lane->records[lane->count].complete = now_ns();
        active[i] = NULL;
        __atomic_store_n(&lane->state, 3, __ATOMIC_RELEASE);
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
    char *end;
    if (argc != 4) {
        return 2;
    }
    if (!strcmp(argv[3], "inline4")) {
        inline_limit = 4096;
    } else if (!strcmp(argv[3], "inline16")) {
        inline_limit = 16384;
    } else if (strcmp(argv[3], "measure") && strcmp(argv[3], "control")) {
        return 2;
    }
    long fd = strtol(argv[2], &end, 10);
    if (*end || fd < 3 || fd > INT_MAX || !(recording = map_writes((int)fd))) {
        return 2;
    }
    calibrate = !strcmp(argv[3], "control");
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
