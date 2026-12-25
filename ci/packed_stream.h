// SPDX-License-Identifier: BUSL-1.1
// Framing for the private four-controller NVMe/TCP fixture only.
// Consume exactly the accepted byte prefix of each syscall. Keep no payloads.
#pragma once
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/uio.h>

enum { wire_capacity = 655360, wire_header = 72, wire_controllers = 4 };
struct wire_read {
    uint64_t tag, offset, first, begin, end;
};
struct wire_lane {
    uint64_t count;
    struct wire_read reads[wire_capacity];
};
struct wire_stream {
    uint64_t offset, first;
    uint32_t used, length;
    uint8_t header[wire_header], name[32];
    unsigned queue, connected;
};

static inline uint32_t
wire_le(const uint8_t *p)
{
    return p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24;
}

static inline void
wire_complete(struct wire_stream *s, struct wire_lane *out, uint64_t begin, uint64_t end)
{
    const uint8_t *h = s->header;
    if (h[0] != 4) { // not a CapsuleCmd
        return;
    }
    if (h[2] != wire_header) {
        abort();
    }
    if (!s->connected) {
        // Fabrics CONNECT, QID in bytes 42..43 of the command.
        if (h[8] != 0x7f || h[12] != 1) {
            abort();
        }
        s->connected = 1;
        unsigned qid = h[50] | h[51] << 8;
        if (qid == 0) {
            return; // admin queue
        }
        static const char *const names[] = {
            "nqn.2025-01.io.towerdb:stall", "nqn.2025-01.io.towerdb:stall.2",
            "nqn.2025-01.io.towerdb:stall.3", "nqn.2025-01.io.towerdb:stall.4"
        };
        if (qid >= 16 || h[3] < wire_header || s->used < h[3] + 256 + sizeof(s->name)) {
            abort();
        }
        for (unsigned i = 0; i < wire_controllers; ++i) {
            if (memcmp(s->name, names[i], strlen(names[i])+1) == 0) {
                s->queue = i * 16 + qid;
                return;
            }
        }
        abort();
    }
    if (!s->queue || h[8] != 2) {
        return;
    }
    unsigned cid = h[10] | h[11] << 8;
    uint32_t block = wire_le(h+48);
    unsigned count = 1 + (h[56] | h[57] << 8);
    struct wire_lane *lane = &out[s->queue/16];
    if (cid >= 4096 || wire_le(h+12) != 1 || wire_le(h+52) || block >= (1u << 20) ||
        count > 32 || lane->count >= wire_capacity || h[3] ||
        (s->length != wire_header && s->length != wire_header + 4)) {
        abort();
    }
    // One queue and one writer per owner. No credential, key or value enters the log.
    uint64_t tag = s->queue | (uint64_t)cid << 6 | (uint64_t)block << 18 | (uint64_t)count << 38;
    struct wire_read read = {tag, s->offset, s->first, begin, end};
    lane->reads[lane->count++] = read;
}

static inline void
wire_bytes(struct wire_stream *s, struct wire_lane *out, const uint8_t *p, size_t n,
           uint64_t begin, uint64_t end)
{
    while (n) {
        if (!s->used) {
            s->first = begin;
        }
        size_t take = s->length ? s->length - s->used : 8 - s->used;
        if (take > n) {
            take = n;
        }
        if (s->used < 8 || (s->header[0] == 4 && s->used < wire_header)) {
            size_t left = wire_header - s->used;
            memcpy(s->header+s->used, p, take < left ? take : left);
        }
        if (!s->connected && s->length && s->header[0] == 4) {
            // The fixture uses an inline Connect and a fixed set of subsystem names.
            size_t start = s->header[3]+256;
            size_t a = s->used > start ? s->used : start;
            size_t b = s->used+take;
            if (b > start+sizeof(s->name)) {
                b = start+sizeof(s->name);
            }
            if (a < b) {
                memcpy(s->name+(a-start), p+(a-s->used), b-a);
            }
        }
        n -= take;
        p += take;
        s->offset += take;
        s->used += take;
        if (s->used == 8) {
            s->length = wire_le(s->header+4);
            if (s->header[2] < 8 || s->length < s->header[2] || s->length > (1u<<20) ||
                (s->offset == 8 && (s->header[0] || s->length != 128))) {
                abort();
            }
        }
        if (s->used == s->length) {
            wire_complete(s, out, begin, end);
            s->used = s->length = 0;
        }
    }
}

static inline void
wire_iov(struct wire_stream *s, struct wire_lane *out, const struct iovec *iov,
         size_t count, size_t accepted, uint64_t begin, uint64_t end)
{
    for (size_t i = 0; i < count && accepted; ++i) {
        size_t n = iov[i].iov_len < accepted ? iov[i].iov_len : accepted;
        wire_bytes(s, out, (const uint8_t *)iov[i].iov_base, n, begin, end);
        accepted -= n;
    }
    if (accepted) {
        abort();
    }
}
