// SPDX-License-Identifier: BUSL-1.1
// A single HAProxy worker on the disposable benchmark host. The Lua
// filter passes direction and byte counts only. There is one outstanding
// request per lane. Never record the preload, AUTH or TOWER.TRACE.
#define _POSIX_C_SOURCE 200809L
#include <fcntl.h>
#include <lua5.4/lauxlib.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>

enum { lanes = 20, rows = 4800 };
struct visit {
    uint64_t request, response, sent, received;
};
struct stream {
    unsigned exchanges;
    int response;
};

static struct stream streams[lanes];
static struct visit *log_rows;

static int sample(lua_State *lua) {
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now))
        return luaL_error(lua, "no monotonic clock");
    const lua_Integer lane = luaL_checkinteger(lua, 1);
    const int response = lua_toboolean(lua, 2);
    const lua_Integer bytes = luaL_checkinteger(lua, 3);
    if (lane < 1 || lane > lanes || bytes <= 0 || bytes > 65536)
        return luaL_error(lua, "unexpected stream");
    struct stream *s = &streams[lane - 1];
    if (!response && s->response)
        ++s->exchanges;
    s->response = response;
    if (s->exchanges < 2)
        return 0;
    const unsigned seq = s->exchanges - 2;
    if (seq >= rows)
        return luaL_error(lua, "unexpected request");
    struct visit *v = &log_rows[seq * lanes + lane - 1];
    const uint64_t ns = (uint64_t)now.tv_sec * 1000000000 + now.tv_nsec;
    if (response) {
        v->response = ns;
        v->received += bytes;
    } else {
        v->request = ns;
        v->sent += bytes;
    }
    return 0;
}

int luaopen_proxy_clock(lua_State *lua) {
    const char *path = getenv("TOWER_PROXY_TRACE");
    if (!path || log_rows)
        return luaL_error(lua, "expected a fresh trace");
    int fd = open(path, O_CREAT | O_EXCL | O_RDWR, 0600);
    if (fd < 0)
        return luaL_error(lua, "cannot create trace");
    const size_t size = sizeof(*log_rows) * rows * lanes;
    if (ftruncate(fd, size)) {
        close(fd);
        return luaL_error(lua, "cannot size trace");
    }
    void *p = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (p == MAP_FAILED)
        return luaL_error(lua, "cannot map trace");
    log_rows = p;
    // Touch the pages before the first timed operation.
    for (size_t i = 0; i < size; i += 4096)
        ((volatile char *)p)[i] = 0;
    lua_pushcfunction(lua, sample);
    return 1;
}
