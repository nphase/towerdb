// SPDX-License-Identifier: BUSL-1.1
// libraft 0.22's ABI assertions use C-only anonymous structs in sizeof.
#include "consensus.h"
#include <uv.h>
#include <raft.h>
#include <raft/uv.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

// Bounded timing defaults for resilient Group 0 operation under blackholed peers.
#define CONSENSUS_CONNECT_RETRY_MS 250u
#define CONSENSUS_ELECTION_TIMEOUT_MS 1000u
#define CONSENSUS_HEARTBEAT_TIMEOUT_MS 100u
#define CONSENSUS_INSTALL_SNAPSHOT_TIMEOUT_MS 5000u
#define CONSENSUS_MAX_CATCH_UP_ROUNDS 10u
#define CONSENSUS_MAX_CATCH_UP_ROUND_MS 5000u
#define CONSENSUS_CLOSE_DRAIN_TICKS 64

struct ConsensusGroup {
    struct raft node;
    struct raft_uv_transport transport;
    struct raft_io io;
    struct raft_fsm machine;
    uv_loop_t* loop;
    int (*orig_init)(struct raft_uv_transport*, raft_id, const char*);
    int (*orig_connect)(struct raft_uv_transport*, struct raft_uv_connect*, raft_id, const char*,
                        raft_uv_connect_cb);
    char transport_addrs[3][64];
    int use_transport_override;
    void* context;
    apply_fn apply_cb;
    save_fn save_cb;
    load_fn load_cb;
    int closing;
    int closed;
};

static struct ConsensusGroup* group_from_transport(struct raft_uv_transport* t) {
    return (struct ConsensusGroup*)((char*)t - offsetof(struct ConsensusGroup, transport));
}

static int tls_wrap_init(struct raft_uv_transport* t, raft_id id, const char* address) {
    if (!t)
        return RAFT_INVALID;
    struct ConsensusGroup* g = group_from_transport(t);
    if (!g->orig_init)
        return RAFT_INVALID;
    if (g->use_transport_override && id >= 1 && id <= 3)
        address = g->transport_addrs[id - 1];
    return g->orig_init(t, id, address);
}

static int tls_wrap_connect(struct raft_uv_transport* t, struct raft_uv_connect* req,
                            raft_id id, const char* address, raft_uv_connect_cb cb) {
    if (!t || !req || !cb)
        return RAFT_INVALID;
    struct ConsensusGroup* g = group_from_transport(t);
    if (g->closing || g->closed)
        return RAFT_CANCELED;
    if (!g->orig_connect)
        return RAFT_INVALID;
    if (g->use_transport_override && id >= 1 && id <= 3)
        address = g->transport_addrs[id - 1];
    return g->orig_connect(t, req, id, address, cb);
}

void* consensus_alloc(size_t len) {
    return raft_malloc(len);
}

static int fsm_apply(struct raft_fsm* f, const struct raft_buffer* b, void** result) {
    if (!f || !f->data || !b)
        return RAFT_MALFORMED;
    struct ConsensusGroup* g = f->data;
    if (!g->apply_cb)
        return RAFT_MALFORMED;
    return g->apply_cb(g->context, b->base, b->len, result) ? RAFT_MALFORMED : 0;
}

static int fsm_snapshot(struct raft_fsm* f, struct raft_buffer** out, unsigned* n) {
    if (!f || !f->data || !out || !n)
        return RAFT_INVALID;
    struct ConsensusGroup* g = f->data;
    if (!g->save_cb)
        return RAFT_INVALID;
    *out = raft_malloc(sizeof(struct raft_buffer));
    if (!*out)
        return RAFT_NOMEM;
    (*out)->base = NULL;
    (*out)->len = 0;
    if (g->save_cb(g->context, &(*out)->base, &(*out)->len)) {
        raft_free(*out);
        *out = NULL;
        return RAFT_NOMEM;
    }
    *n = 1;
    return 0;
}

static int fsm_restore(struct raft_fsm* f, struct raft_buffer* b) {
    if (!f || !f->data || !b)
        return RAFT_MALFORMED;
    struct ConsensusGroup* g = f->data;
    if (!g->load_cb)
        return RAFT_MALFORMED;
    if (g->load_cb(g->context, b->base, b->len))
        return RAFT_MALFORMED;
    raft_free(b->base);
    b->base = NULL;
    b->len = 0;
    return 0;
}

#define check_group(g, op) checked_group((g), (op), #op)
static void checked_group(struct ConsensusGroup* g, int rc, const char* operation) {
    if (rc) {
        fprintf(stderr, "Raft %s: %s (%s)\n", operation, raft_strerror(rc), g->io.errmsg);
        exit(2);
    }
}

ConsensusGroup* consensus_open(int id, const char* const addrs[3],
                               const char* const transport_addrs[3],
                               const char* dir, void* context,
                               apply_fn apply_cb, save_fn save_cb, load_fn load_cb) {
    if (id < 1 || id > 3 || !addrs || !dir || !apply_cb || !save_cb || !load_cb)
        return NULL;
    for (int i = 0; i < 3; ++i) {
        if (!addrs[i])
            return NULL;
        if (transport_addrs && !transport_addrs[i])
            return NULL;
    }

    struct ConsensusGroup* g = calloc(1, sizeof *g);
    if (!g) {
        fprintf(stderr, "Raft alloc failed\n");
        exit(2);
    }
    g->context = context;
    g->apply_cb = apply_cb;
    g->save_cb = save_cb;
    g->load_cb = load_cb;
    g->transport.version = 1;
    g->io.version = 1;
    g->machine.version = 1;
    g->machine.data = g;
    g->machine.apply = fsm_apply;
    g->machine.snapshot = fsm_snapshot;
    g->machine.restore = fsm_restore;

    uv_loop_t* loop = uv_default_loop();
    if (!loop) {
        free(g);
        return NULL;
    }
    g->loop = loop;

    check_group(g, raft_uv_tcp_init(&g->transport, loop));
    if (transport_addrs) {
        g->use_transport_override = 1;
        for (int i = 0; i < 3; ++i)
            snprintf(g->transport_addrs[i], sizeof g->transport_addrs[i], "%s", transport_addrs[i]);
        g->orig_init = g->transport.init;
        g->orig_connect = g->transport.connect;
        g->transport.init = tls_wrap_init;
        g->transport.connect = tls_wrap_connect;
    }
    check_group(g, raft_uv_init(&g->io, loop, dir, &g->transport));
    raft_uv_set_connect_retry_delay(&g->io, CONSENSUS_CONNECT_RETRY_MS);
    raft_uv_set_auto_recovery(&g->io, true);

    check_group(g, raft_init(&g->node, &g->io, &g->machine, id, addrs[id - 1]));

    struct raft_configuration conf;
    raft_configuration_init(&conf);
    for (int i = 1; i <= 3; ++i) {
        check_group(g, raft_configuration_add(&conf, i, addrs[i - 1], RAFT_VOTER));
    }
    int rc = raft_bootstrap(&g->node, &conf);
    if (rc != RAFT_CANTBOOTSTRAP)
        check_group(g, rc);
    raft_configuration_close(&conf);

    raft_set_election_timeout(&g->node, CONSENSUS_ELECTION_TIMEOUT_MS);
    raft_set_heartbeat_timeout(&g->node, CONSENSUS_HEARTBEAT_TIMEOUT_MS);
    raft_set_install_snapshot_timeout(&g->node, CONSENSUS_INSTALL_SNAPSHOT_TIMEOUT_MS);
    raft_set_max_catch_up_rounds(&g->node, CONSENSUS_MAX_CATCH_UP_ROUNDS);
    raft_set_max_catch_up_round_duration(&g->node, CONSENSUS_MAX_CATCH_UP_ROUND_MS);
    raft_set_pre_vote(&g->node, true);
    raft_set_snapshot_threshold(&g->node, 64);
    raft_set_snapshot_trailing(&g->node, 16);
    check_group(g, raft_start(&g->node));
    return g;
}

static void on_raft_closed(struct raft* r) {
    if (!r)
        return;
    struct ConsensusGroup* g =
        (struct ConsensusGroup*)((char*)r - offsetof(struct ConsensusGroup, node));
    g->closed = 1;
}

void consensus_close(ConsensusGroup* g) {
    if (!g || g->closing)
        return;
    g->closing = 1;

    uv_loop_t* loop = g->loop ? g->loop : uv_default_loop();
    g->closed = 0;
    raft_close(&g->node, on_raft_closed);
    if (loop) {
        while (!g->closed) {
            if (uv_run(loop, UV_RUN_ONCE) == 0 && !g->closed)
                break;
        }
        // Drain any remaining asynchronous uv_close callbacks before releasing I/O handles.
        for (int i = 0; i < CONSENSUS_CLOSE_DRAIN_TICKS; ++i) {
            if (uv_run(loop, UV_RUN_NOWAIT) == 0)
                break;
        }
    }

    // Safe cowsql/raft teardown order: raft_close -> raft_uv_close -> raft_uv_tcp_close.
    raft_uv_close(&g->io);
    raft_uv_tcp_close(&g->transport);
    if (loop)
        uv_run(loop, UV_RUN_NOWAIT);
    g->closed = 1;
    free(g);
}

int consensus_is_leader(const ConsensusGroup* g) {
    if (!g || g->closing || g->closed)
        return 0;
    return raft_state((struct raft*)&g->node) == RAFT_LEADER;
}

int consensus_leader_id(const ConsensusGroup* g) {
    if (!g || g->closing || g->closed)
        return 0;
    raft_id id = 0;
    const char* addr = NULL;
    raft_leader((struct raft*)&g->node, &id, &addr);
    return (int)id;
}

uint64_t consensus_term(const ConsensusGroup* g) {
    if (!g || g->closing || g->closed)
        return 0;
    return (uint64_t)g->node.current_term;
}

uint64_t consensus_last_applied(const ConsensusGroup* g) {
    if (!g || g->closing || g->closed)
        return 0;
    return (uint64_t)g->node.last_applied;
}

void consensus_poll(void) {
    uv_loop_t* loop = uv_default_loop();
    if (loop)
        uv_run(loop, UV_RUN_NOWAIT);
}

struct proposal {
    struct raft_apply request;
    void* client;
    done_fn done;
};

static void on_applied(struct raft_apply* req, int status, void* result) {
    if (!req || !req->data)
        return;
    struct proposal* p = req->data;
    if (p->done)
        p->done(p->client, status, result);
    free(p);
}

int consensus_submit(ConsensusGroup* g, const char* data, size_t n, void* client, done_fn done) {
    if (!g || g->closing || g->closed || (!data && n > 0))
        return RAFT_INVALID;
    struct proposal* p = calloc(1, sizeof *p);
    if (!p)
        return RAFT_NOMEM;
    struct raft_buffer buf = {raft_malloc(n), n};
    if (!buf.base && n > 0) {
        free(p);
        return RAFT_NOMEM;
    }
    if (n > 0)
        memcpy(buf.base, data, n);
    p->request.data = p;
    p->client = client;
    p->done = done;
    int rc = raft_apply(&g->node, &p->request, &buf, 1, on_applied);
    if (rc) {
        raft_free(buf.base);
        free(p);
    }
    return rc;
}

struct barrier_req {
    struct raft_barrier request;
    void* client;
    barrier_fn done;
};

static void on_barrier(struct raft_barrier* req, int status) {
    if (!req || !req->data)
        return;
    struct barrier_req* b = req->data;
    if (b->done)
        b->done(b->client, status);
    free(b);
}

int consensus_barrier(ConsensusGroup* g, void* client, barrier_fn done) {
    if (!g || g->closing || g->closed)
        return RAFT_INVALID;
    struct barrier_req* b = calloc(1, sizeof *b);
    if (!b)
        return RAFT_NOMEM;
    b->request.data = b;
    b->client = client;
    b->done = done;
    int rc = raft_barrier(&g->node, &b->request, on_barrier);
    if (rc)
        free(b);
    return rc;
}

struct change_req {
    struct raft_change request;
    ConsensusGroup* group;
    int voter_id;
    int promote;
    void* client;
    barrier_fn done;
};

static void on_change_done(struct raft_change* req, int status) {
    if (!req || !req->data)
        return;
    struct change_req* c = req->data;
    if (!status && c->promote && c->group && !c->group->closing && !c->group->closed) {
        c->promote = 0;
        int rc = raft_assign(&c->group->node, &c->request, (raft_id)c->voter_id,
                             RAFT_VOTER, on_change_done);
        if (!rc)
            return;
        status = rc;
    }
    if (c->done)
        c->done(c->client, status);
    free(c);
}

int consensus_add_voter(ConsensusGroup* g, int id, const char* addr, void* client, barrier_fn done) {
    if (!g || g->closing || g->closed || !addr)
        return RAFT_INVALID;
    struct change_req* c = calloc(1, sizeof *c);
    if (!c)
        return RAFT_NOMEM;
    c->request.data = c;
    c->group = g;
    c->voter_id = id;
    c->promote = 1;
    c->client = client;
    c->done = done;
    int rc = raft_add(&g->node, &c->request, (raft_id)id, addr, on_change_done);
    if (rc)
        free(c);
    return rc;
}

int consensus_remove_voter(ConsensusGroup* g, int id, void* client, barrier_fn done) {
    if (!g || g->closing || g->closed)
        return RAFT_INVALID;
    struct change_req* c = calloc(1, sizeof *c);
    if (!c)
        return RAFT_NOMEM;
    c->request.data = c;
    c->group = g;
    c->voter_id = id;
    c->promote = 0;
    c->client = client;
    c->done = done;
    int rc = raft_remove(&g->node, &c->request, (raft_id)id, on_change_done);
    if (rc)
        free(c);
    return rc;
}

size_t consensus_voters(const ConsensusGroup* g, char* out, size_t cap) {
    if (!g || g->closing || g->closed || (!out && cap > 0)) {
        if (out && cap)
            out[0] = '\0';
        return 0;
    }
    size_t pos = 0;
    const struct raft_configuration* conf = &g->node.configuration;
    for (unsigned i = 0; i < conf->n; ++i) {
        const struct raft_server* s = &conf->servers[i];
        const char* role = s->role == RAFT_VOTER ? "voter"
                         : s->role == RAFT_STANDBY ? "standby" : "spare";
        int wrote = snprintf(out + pos, pos < cap ? cap - pos : 0,
                             "%s%llu:%s:%s", i ? "," : "",
                             (unsigned long long)s->id,
                             s->address ? s->address : "", role);
        if (wrote < 0)
            break;
        pos += (size_t)wrote;
        if (pos >= cap) {
            pos = cap ? cap - 1 : 0;
            break;
        }
    }
    if (cap)
        out[pos] = '\0';
    return pos;
}
