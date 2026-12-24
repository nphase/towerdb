// SPDX-License-Identifier: BUSL-1.1
#pragma once
// Shared only by the Linux loopback test target and its four initiators.
// One asynchronous write/flush at a time per controller, in both directions.
#include <stdint.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>

enum { write_owners = 4, write_limit = 1 << 21 };
struct write_record {
    uint64_t op, issue, begin, complete, poll, callback, consume, checks;
};
struct write_lane {
    // Idle, posted by initiator, accepted by target, completed by target.
    uint64_t state, count, qid, cid, sector, blocks, delayed, reserved;
    struct write_record records[write_limit];
};
struct write_map {
    struct write_lane lanes[write_owners];
};

static inline struct write_map *map_writes(int fd)
{
    struct stat st;
    if (fd < 3 || fcntl(fd, F_GET_SEALS) != (F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL) ||
        fstat(fd, &st) || !S_ISREG(st.st_mode) || st.st_nlink || st.st_size != sizeof(struct write_map))
        return NULL;
    void *p = mmap(NULL, st.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    return p == MAP_FAILED ? NULL : (struct write_map *)p;
}
