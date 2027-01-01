// SPDX-License-Identifier: BUSL-1.1
// Hardened C wrapper around cowsql/raft (v0.22.1+) and its libuv transport.
#pragma once
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
typedef struct ConsensusGroup ConsensusGroup;
typedef void (*done_fn)(void*, int, const void*);
typedef void (*barrier_fn)(void*, int);
typedef int (*apply_fn)(void*, const char*, size_t, void**);
typedef int (*save_fn)(void*, void**, size_t*);
typedef int (*load_fn)(void*, const char*, size_t);

void* consensus_alloc(size_t len);
ConsensusGroup* consensus_open(int id, const char* const addrs[3],
                               const char* const transport_addrs[3],
                               const char* dir, void* context,
                               apply_fn apply, save_fn save, load_fn load);
void consensus_close(ConsensusGroup* g);
int consensus_is_leader(const ConsensusGroup* g);
int consensus_leader_id(const ConsensusGroup* g);
uint64_t consensus_term(const ConsensusGroup* g);
uint64_t consensus_last_applied(const ConsensusGroup* g);
void consensus_poll(void);
int consensus_submit(ConsensusGroup* g, const char* data, size_t n, void* client, done_fn done);
int consensus_barrier(ConsensusGroup* g, void* client, barrier_fn done);
int consensus_add_voter(ConsensusGroup* g, int id, const char* addr, void* client, barrier_fn done);
int consensus_remove_voter(ConsensusGroup* g, int id, void* client, barrier_fn done);
size_t consensus_voters(const ConsensusGroup* g, char* out, size_t cap);
#ifdef __cplusplus
}
#endif
