// SPDX-License-Identifier: BUSL-1.1
// Included only in a disposable Linux SPDK AIO target with one poller.
// A successful IOCB_CMD_FSYNC returns zero. SPDK compares this to task->len
// in its normal completion path before completing the NVMe command.
#include <sys/mman.h>
#include <sys/stat.h>
#include <signal.h>

struct tower_sample {
    uint64_t owner, kind, start, returned, done;
};
struct tower_log {
    uint64_t version, async, count, errors;
    struct tower_sample samples[1u << 21];
};

static struct tower_log *tower_log;
static bool tower_async, tower_enabled;
static int tower_fail, tower_point;
static uint64_t tower_flushes;

static uint64_t
tower_time(void)
{
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t)) {
        abort();
    }
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

static void
tower_init(void)
{
    const char *mode = getenv("TOWER_FLUSH_MODE");
    const char *path = getenv("TOWER_FLUSH_FD");
    const char *fault = getenv("TOWER_FLUSH_FAULT");

    if (!mode || (strcmp(mode, "inline") && strcmp(mode, "aio")) ||
        spdk_env_get_core_count() != 1 || spdk_env_get_current_core() != 1) {
        abort();
    }
    tower_async = !strcmp(mode, "aio");
    if (fault) {
        if (!tower_async || !path || (strcmp(fault, "submit1") && strcmp(fault, "complete1") &&
                                     strcmp(fault, "submit2") && strcmp(fault, "complete2") &&
                                     strcmp(fault, "pause2"))) {
            abort();
        }
        tower_fail = *fault == 's' ? 1 : *fault == 'p' ? 3 : 2;
        tower_point = fault[strlen(fault) - 1] - '0';
    }
    if (path) {
        char *end;
        long fd = strtol(path, &end, 10);
        struct stat st;
        if (*end || fd < 3 || fd > INT_MAX || fstat(fd, &st) ||
            st.st_size != sizeof(*tower_log) ||
            fcntl(fd, F_GET_SEALS) != (F_SEAL_SEAL | F_SEAL_GROW | F_SEAL_SHRINK)) {
            abort();
        }
        tower_log = mmap(NULL, sizeof(*tower_log), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (tower_log == MAP_FAILED || tower_log->version || tower_log->count) {
            abort();
        }
        tower_log->async = tower_async;
        tower_log->version = 1;
    }
    tower_enabled = true;
}

static struct tower_sample *
tower_begin(struct bdev_aio_task *task, char op)
{
    if (!tower_enabled) {
        tower_init();
    }
    if (!tower_log) {
        return NULL;
    }
    const char *name = spdk_bdev_get_name(spdk_bdev_io_from_ctx(task)->bdev);
    if (spdk_env_get_current_core() != 1 || tower_log->count >= (1u << 21) ||
        strncmp(name, "disk", 4) || name[4] < '1' || name[4] > '4' || name[5]) {
        abort();
    }
    struct tower_sample *s = &tower_log->samples[tower_log->count++];
    *s = (struct tower_sample){name[4] - '1', op, tower_time(), 0, 0};
    return s;
}

static int
tower_issue(struct bdev_aio_task *task, io_context_t ctx, struct iocb *cb, char op)
{
    // SPDK 25.05 forwards the wire CDW12 to bdev. For this private target
    // request data-integrity completion of exactly the flagged file range.
    // The ordinary data writes and the earlier file sync are unchanged.
    struct spdk_bdev_io *io = spdk_bdev_io_from_ctx(task);
    if (op == 'W' && (io->u.bdev.nvme_cdw12.raw & (1u << 30))) {
        if (cb->aio_lio_opcode != IO_CMD_PWRITEV || task->len != 4096 ||
            cb->u.c.offset < 0 || cb->u.c.offset >= 8192) {
            abort();
        }
        op = 'P';
        cb->aio_rw_flags |= RWF_DSYNC;
        ++tower_flushes;
        if (tower_fail == 1 && tower_flushes == (uint64_t)tower_point) {
            cb->aio_fildes = -1;
        }
    }
    struct tower_sample *s = tower_begin(task, op);
    task->tower = s;
    int rc = io_submit(ctx, 1, &cb);
    if (s) {
        s->returned = tower_time();
        if (rc != 1) {
            ++tower_log->errors;
        }
    }
    return rc == 0 ? -EIO : rc;
}

static void
tower_complete(struct bdev_aio_task *task, struct io_event *event)
{
    struct tower_sample *s = task->tower;
    if (!s) {
        return;
    }
    if ((s->kind == 'F' || s->kind == 'P') && tower_flushes == (uint64_t)tower_point) {
        if (tower_fail == 2) {
            event->res = -EIO;
        } else if (tower_fail == 3 && raise(SIGSTOP)) {
            abort();
        }
    }
    if (event->res != task->len) {
        ++tower_log->errors;
    }
    s->done = tower_time();
}

static void
tower_barrier(struct spdk_io_channel *ch, struct file_disk *disk, struct bdev_aio_task *task)
{
    if (!tower_enabled) {
        tower_init();
    }
    ++tower_flushes;
    if (!tower_async) {
        struct tower_sample *s = tower_begin(task, 'F');
        int rc = fsync(disk->fd);
        int saved = errno;
        if (s) {
            s->done = s->returned = tower_time();
            if (rc) {
                ++tower_log->errors;
            }
        }
        if (rc == 0) {
            spdk_bdev_io_complete(spdk_bdev_io_from_ctx(task), SPDK_BDEV_IO_STATUS_SUCCESS);
        } else {
            spdk_bdev_io_complete_aio_status(spdk_bdev_io_from_ctx(task), -saved);
        }
        return;
    }
    struct bdev_aio_io_channel *channel = spdk_io_channel_get_ctx(ch);
    struct iocb *cb = &task->iocb;
    io_prep_fsync(cb, tower_fail == 1 && tower_flushes == (uint64_t)tower_point ? -1 : disk->fd);
    if (channel->group_ch->efd >= 0) {
        io_set_eventfd(cb, channel->group_ch->efd);
    }
    cb->data = task;
    task->ch = channel;
    task->len = 0;
    int rc = tower_issue(task, channel->io_ctx, cb, 'F');
    if (rc == 1) {
        ++channel->io_inflight;
    } else if (rc == -EAGAIN) {
        spdk_bdev_io_complete(spdk_bdev_io_from_ctx(task), SPDK_BDEV_IO_STATUS_NOMEM);
    } else {
        spdk_bdev_io_complete_aio_status(spdk_bdev_io_from_ctx(task), rc < 0 ? rc : -EIO);
    }
}
