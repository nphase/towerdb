// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <stddef.h>
#ifdef __cplusplus
extern "C" {
#endif
typedef void (*done_fn)(void*, int, const void*);
typedef int (*apply_fn)(void*, const char*, size_t, void**);
typedef int (*save_fn)(void*, void**, size_t*);
typedef int (*load_fn)(void*, const char*, size_t);
void* consensus_alloc(size_t len);
void consensus_init(int id, int base, const char* const hosts[], const char* dir, void* context,
                    apply_fn apply, save_fn save, load_fn load);
int consensus_leader(void);
void consensus_poll(void);
int consensus_submit(const char* data, size_t n, void* client, done_fn done);
#ifdef __cplusplus
}
#endif
