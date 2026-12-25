// SPDX-License-Identifier: BUSL-1.1
// A single SPDK polling thread writes this log. Record transitions
// provisionally and retain them only when the surrounding step is long.
#pragma once
#include <stdint.h>
#include <stdlib.h>

enum work_kind { outside, submission, completion, sending, receiving,
                 aio_read_call, aio_write_call, sync_call, work_kinds };
enum { change_limit = 1 << 20 };

struct work_change {
    uint64_t step, at, kind;
};
struct work_log {
    uint64_t version, steps, count, calls[work_kinds];
    struct work_change changes[change_limit];
};

static struct work_log *work;
static uint64_t next_change;
static unsigned current_work;

static inline unsigned
work_change(unsigned kind, uint64_t at)
{
    if (next_change == change_limit || kind >= work_kinds) {
        abort();
    }
    unsigned prior = current_work;
    struct work_change row = {work->steps, at, kind};
    work->changes[next_change++] = row;
    current_work = kind;
    return prior;
}

static inline void
work_finish(int keep, int inside)
{
    if (current_work || (inside && next_change != work->count)) {
        abort();
    }
    if (keep) {
        work->count = next_change;
        ++work->steps;
    } else {
        next_change = work->count;
    }
}

unsigned packed_enter(unsigned kind);
void packed_leave(unsigned prior);
