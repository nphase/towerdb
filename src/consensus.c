// SPDX-License-Identifier: BUSL-1.1
// libraft 0.22's ABI assertions use C-only anonymous structs in sizeof.
#include "consensus.h"
#include <uv.h>
#include <raft.h>
#include <raft/uv.h>
#include <stdlib.h>
#include <string.h>

static struct raft node;
static struct raft_uv_transport transport;
static struct raft_io io;
static struct raft_fsm machine;
static apply_fn apply_state;
static save_fn save_state;
static load_fn load_state;

void* consensus_alloc(size_t len) {
    return raft_malloc(len);
}
static int apply(struct raft_fsm* f, const struct raft_buffer* b, void** result) {
    return apply_state(f->data, b->base, b->len, result) ? RAFT_MALFORMED : 0;
}
static int snapshot(struct raft_fsm* f, struct raft_buffer** out, unsigned* n) {
    *out = raft_malloc(sizeof(struct raft_buffer));
    if (!*out)
        return RAFT_NOMEM;
    if (save_state(f->data, &(*out)->base, &(*out)->len)) {
        raft_free(*out);
        return RAFT_NOMEM;
    }
    *n = 1;
    return 0;
}
static int restore(struct raft_fsm* f, struct raft_buffer* b) {
    if (load_state(f->data, b->base, b->len))
        return RAFT_MALFORMED;
    raft_free(b->base);
    return 0;
}
#define check(op) checked((op), #op)
static void checked(int rc, const char* operation) {
    if (rc) {
        fprintf(stderr, "Raft %s: %s (%s)\n", operation, raft_strerror(rc), io.errmsg);
        exit(2);
    }
}
void consensus_init(int id, int base, const char* const hosts[], const char* dir, void* context,
                    apply_fn apply_cb, save_fn save, load_fn load) {
    apply_state = apply_cb;
    save_state = save;
    load_state = load;
    transport.version = 1;
    io.version = 1;
    machine.version = 1;
    machine.data = context;
    machine.apply = apply;
    machine.snapshot = snapshot;
    machine.restore = restore;
    uv_loop_t* loop = uv_default_loop();
    check(raft_uv_tcp_init(&transport, loop));
    check(raft_uv_init(&io, loop, dir, &transport));
    char address[64];
    snprintf(address, sizeof address, "%s:%d", hosts[id - 1], base + id);
    check(raft_init(&node, &io, &machine, id, address));
    struct raft_configuration conf;
    raft_configuration_init(&conf);
    for (int i = 1; i <= 3; ++i) {
        snprintf(address, sizeof address, "%s:%d", hosts[i - 1], base + i);
        check(raft_configuration_add(&conf, i, address, RAFT_VOTER));
    }
    int rc = raft_bootstrap(&node, &conf);
    if (rc != RAFT_CANTBOOTSTRAP)
        check(rc);
    raft_configuration_close(&conf);
    raft_set_pre_vote(&node, true);
    raft_set_snapshot_threshold(&node, 64);
    raft_set_snapshot_trailing(&node, 16);
    check(raft_start(&node));
}
int consensus_leader(void) {
    return raft_state(&node) == RAFT_LEADER;
}
void consensus_poll(void) {
    uv_run(uv_default_loop(), UV_RUN_NOWAIT);
}
struct proposal {
    struct raft_apply request;
    void* client;
    done_fn done;
};
static void applied(struct raft_apply* req, int status, void* result) {
    struct proposal* p = req->data;
    p->done(p->client, status, result);
    free(p);
}
int consensus_submit(const char* data, size_t n, void* client, done_fn done) {
    struct proposal* p = calloc(1, sizeof *p);
    if (!p)
        return RAFT_NOMEM;
    struct raft_buffer buf = {raft_malloc(n), n};
    if (!buf.base) {
        free(p);
        return RAFT_NOMEM;
    }
    memcpy(buf.base, data, n);
    p->request.data = p;
    p->client = client;
    p->done = done;
    int rc = raft_apply(&node, &p->request, &buf, 1, applied);
    if (rc) {
        raft_free(buf.base);
        free(p);
    }
    return rc;
}
