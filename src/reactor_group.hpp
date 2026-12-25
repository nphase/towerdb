// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "reply_target.hpp"
#include "nvme_stats.hpp"
#include "replay_queue.hpp"
#include "reply_pass.hpp"
#include "request_trace.hpp"
#include "resp.hpp"
#include <atomic>
#include <barrier>
#include <cerrno>
#include <chrono>
#include <deque>
#include <fcntl.h>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <unistd.h>
#include <variant>
#include <vector>

namespace tower {
// One outstanding command per connection. The origin retains the slot
// between transfers. An admitted job holds its own reference through
// publication, even after disconnect and reuse of the descriptor.
class ReplySlot {
    enum class State { idle, pending, ready };
    std::atomic<State> state = State::idle;

  public:
    const size_t origin;
    ReplyTarget target;
    explicit ReplySlot(size_t owner) : origin(owner) {}

    // Origin only. Posting transfers exclusive access to target under
    // the destination's inbox lock, including a change of destination.
    bool busy() const { return state.load(std::memory_order_relaxed) != State::idle; }
    bool ready() const { return state.load(std::memory_order_acquire) == State::ready; }
    void begin() {
        if (busy())
            throw std::logic_error("overlapping forwarded requests");
        state.store(State::pending, std::memory_order_relaxed);
    }
    // Destination only. No access to target after the release, even if
    // this owner still holds a reference when the next command is posted.
    void publish() {
        if (state.load(std::memory_order_relaxed) != State::pending || target.awaiting_reply)
            throw std::logic_error("invalid forwarded completion");
        state.store(State::ready, std::memory_order_release);
    }
    bool collect(ReplyTarget& client) {
        if (!ready())
            return false;
        if (client.request)
            client.request->received = std::chrono::steady_clock::now();
        client.append(std::move(target.output));
        target.output.clear();
        target.request = nullptr;
        state.store(State::idle, std::memory_order_relaxed);
        return true;
    }
};

// Socket and parser stay with the origin. The normal return channel is
// a promise. Selecting a slot never constructs a promise's shared state.
using ReplyPromise = std::promise<std::string>;
using SharedReplySlot = std::shared_ptr<ReplySlot>;
using ReturnPath = std::variant<ReplyPromise, SharedReplySlot>;
struct Forwarded {
    size_t origin;
    Args args;
    bool resp3, get;
    ReturnPath reply;
    RequestTrace* request;
    std::string spare;
};

struct Inbox {
    static constexpr size_t limit = 256;
    std::shared_ptr<NvmeStats> nvme_stats;
    ReplayStats replay_stats; // immutable after the startup barrier
    int event[2]{-1, -1};
    std::mutex mutex;
    std::deque<Forwarded> jobs;
    std::atomic<size_t> depth = 0, forwarded = 0, accepted = 0;
    std::atomic<size_t> loans = 0, reply_slots = 0;
    std::atomic<size_t> early_local = 0, early_forwarded = 0, early_partial = 0, early_failed = 0;
    std::atomic<size_t> keys = 0, reads = 0, writes = 0, epoch = 0, cleaned = 0;
    std::atomic<size_t> logical = 0, hits = 0, misses = 0, commands = 0, rejected = 0;
    std::atomic<size_t> get_sector_bytes = 0, trimmed_gets = 0, get_bytes_saved = 0;
    std::atomic<uint64_t> mget_read_bytes = 0, mget_trimmed_reads = 0, mget_bytes_saved = 0;
    std::atomic<size_t> shared_gets = 0, shared_get_pages = 0;
    std::atomic<size_t> extra_get_polls = 0, useful_get_polls = 0, extra_get_completions = 0;
    std::atomic<size_t> cached_gets = 0, unplanned_gets = 0, cached_expiry_sources = 0;
    std::atomic<size_t> inflight = 0, submitted = 0, commits = 0, publishing = 0;
    std::atomic<size_t> storage_refusals = 0, key_limit_refusals = 0;
    std::atomic<size_t> expiry_interleaves = 0, expiry_reads = 0, expiry_commits = 0;
    std::atomic<size_t> gets_during_expiry_reads = 0, gets_during_expiry_commit = 0;
    std::atomic<size_t> append_extents = 0, gets_during_append = 0;
    std::atomic<size_t> packed_pages_saved = 0;
    std::atomic<size_t> repack_splits = 0, repack_shrunk_pages = 0;
    std::atomic<uint64_t> repacked_windows = 0, window_pages_saved = 0;
    std::atomic<size_t> packed_sets = 0;
    std::atomic<size_t> reclaim_reads = 0, reclaim_reads_saved = 0;
    std::atomic<uint64_t> reclaim_read_pages = 0, reclaim_reused_pages = 0;
    std::atomic<size_t> ring_cleanup_pending = 1, ring_data_pages = 0, ring_wraps = 0;
    std::atomic<size_t> ring_indexed_pages = 0, ring_trigger_pages = 0;
    std::atomic<size_t> trim_pages = 0, trim_extents = 0, trim_commits = 0;
    std::atomic<size_t> retired_pages = 0, relocated_pages = 0, min_free_pages = 0;
    std::atomic<size_t> reclaim_growth = 0, reclaim_timer = 0, reclaim_pressure = 0;
#ifdef TOWER_CLEANER_SLOTS
    std::atomic<size_t> cleaner_deferred = 0, cleaner_elapsed = 0, cleaner_urgent = 0;
#endif
    std::atomic<size_t> reclaim_extended = 0, reclaim_shortened = 0;
    std::atomic<size_t> reclaim_read_pauses = 0;
    std::atomic<uint64_t> reclaim_read_pause_ns = 0;
    std::atomic<size_t> reclaim_writes = 0, reclaim_extents = 0, paced_groups = 0;
    std::atomic<size_t> wide_commits = 0, reclaim_yields = 0;
    std::atomic<size_t> page_extended_commits = 0, page_extra_extents = 0;
    std::atomic<size_t> extra_slices = 0, early_slices = 0, scaled_slices = 0, limit_hits = 0;
    std::atomic<uint64_t> extra_runs = 0, extra_ns = 0, extra_max_ns = 0, extra_ge_250us = 0;
    std::atomic<size_t> reclaim_commits = 0, completed_during_reclaim = 0, inline_gets = 0;
    std::atomic<size_t> independent_gets = 0, independent_checks = 0;
    std::atomic<size_t> maintenance_gets = 0, maintenance_checks = 0;
    std::atomic<size_t> resumed_gets = 0, before_clean_gets = 0, queued_commit_gets = 0;
    std::atomic<size_t> mgets = 0, mget_paired = 0, mget_reads = 0, mget_shared = 0,
                        mget_collisions = 0, mget_gets = 0;
    std::atomic<size_t> group_probe_reads = 0, group_probe_cached = 0, group_probe_joins = 0;
    std::atomic<size_t> deferred_follower_probes = 0;
    std::atomic<size_t> overwrite_hits = 0;
    std::atomic<size_t> queued_probe_gets = 0, queued_probe_reads = 0;
    std::atomic<size_t> probe_scan_gets = 0, probe_scan_checks = 0;
    std::atomic<size_t> overlap_publications = 0, overlap_readers = 0;
    std::atomic<size_t> overlap_unchecked = 0, overlap_checked_prefix = 0, overlap_conflicts = 0;
    std::atomic<size_t> reclaim_probe_reads = 0, reclaim_probe_ready = 0;
    std::atomic<size_t> reclaim_sets = 0, reclaim_set_probes = 0;
    std::atomic<size_t> early_probe_reads = 0, early_probe_cached = 0;
    std::atomic<size_t> probes = 0, ttl_probes = 0, concurrent_gets = 0, joined_sets = 0;
    std::atomic<size_t> group_extents = 0, group_commands = 0;
    std::atomic<size_t> mset_commits = 0, mset_extents = 0, mset_commands = 0, mset_pages = 0;
    int cpu = -1; // Set before the startup barrier and constant thereafter.

    Inbox() {
        if (pipe(event))
            throw std::runtime_error("reactor wakeup pipe");
        if (fcntl(event[0], F_SETFL, O_NONBLOCK) || fcntl(event[1], F_SETFL, O_NONBLOCK)) {
            close(event[0]);
            close(event[1]);
            throw std::runtime_error("nonblocking reactor pipe");
        }
    }
    ~Inbox() {
        close(event[0]);
        close(event[1]);
    }
    // Only the owner arms a blocking poll. A producer either prevents that
    // transition or sees the armed state and signals the pipe. Multiple posts,
    // reply completions and listener transfers can share one notification.
    enum class State { active, armed, pending };
    bool adaptive = false; // Immutable after the group starts.
    std::atomic<State> state = State::active;
    std::atomic<size_t> pipe_signals = 0;
    ReplyPassLog reply_log;

    bool arm() {
        auto expected = State::active;
        return state.compare_exchange_strong(expected, State::armed);
    }
    bool notified() const {
        return state.load(std::memory_order_acquire) == State::pending;
    }
    bool finish_poll() {
        // After a successful poll, check every reply this pass and the inbox
        // and listener before the next poll. Later notifications stay pending.
        return state.exchange(State::active, std::memory_order_acq_rel) == State::pending;
    }
    void wake() {
        if (adaptive) {
            if (state.exchange(State::pending, std::memory_order_acq_rel) != State::armed)
                return;
            pipe_signals.fetch_add(1, std::memory_order_relaxed);
        }
        char c = 0;
        // EAGAIN means the inbox is already readable.
        while (write(event[1], &c, 1) < 0 && errno == EINTR) {}
    }
    std::future<std::string> post(size_t origin, Args args, bool resp3, bool get,
                                  RequestTrace* request = nullptr, std::string* output = nullptr) {
        std::future<std::string> result;
        enqueue(origin, std::move(args), resp3, get, request, output, {}, &result);
        return result;
    }
    bool post_slot(const SharedReplySlot& slot, Args args, bool resp3, bool get,
                   RequestTrace* request = nullptr, std::string* output = nullptr) {
        return enqueue(slot->origin, std::move(args), resp3, get, request, output, slot, nullptr);
    }

  private:
    bool enqueue(size_t origin, Args args, bool resp3, bool get, RequestTrace* request,
                 std::string* output, const SharedReplySlot& slot, std::future<std::string>* future) {
        {
            std::lock_guard lock(mutex);
            if (jobs.size() + inflight >= limit)
                return false;
            if (slot)
                slot->begin();
            jobs.push_back({origin, std::move(args), resp3, get, slot ? ReturnPath(slot) : ReturnPath{}, request, {}});
            // Transfer exclusive ownership only after admission. The socket
            // may still have unsent pipeline output. Never borrow those bytes
            // or retain a large MGET allocation for single-key replies.
            if (get && output && output->empty() && output->capacity() >= 64 &&
                output->capacity() <= 16384) {
                jobs.back().spare.swap(*output);
                loans.fetch_add(1, std::memory_order_relaxed);
            }
            if (future)
                *future = std::get<ReplyPromise>(jobs.back().reply).get_future();
            if (request)
                request->posted = std::chrono::steady_clock::now();
            depth = jobs.size();
            ++forwarded;
        }
        wake();
        return true;
    }

  public:
    std::optional<Forwarded> pop() {
        if (!depth)
            return {};
        std::lock_guard lock(mutex);
        auto job = std::move(jobs.front());
        if (job.request)
            job.request->dequeued = std::chrono::steady_clock::now();
        jobs.pop_front();
        ++inflight;
        depth = jobs.size();
        return job;
    }
};

struct ReactorGroup {
    static constexpr size_t max_clients = 512;
    explicit ReactorGroup(size_t owners, bool adaptive = false) : inboxes(owners), fence(owners) {
        for (auto& inbox : inboxes)
            inbox.adaptive = adaptive;
    }
    std::vector<Inbox> inboxes;
    std::barrier<> fence;
    std::atomic<size_t> connected = 0, accept_turn = 0;

    // Only the owner currently polling the listener may pass it on.
    // Wake the next owner even when it has no clients and is sleeping.
    void rotate(size_t owner) {
        size_t next = (owner + 1) % inboxes.size();
        accept_turn.store(next, std::memory_order_release);
        inboxes[next].wake();
    }

    bool admit() {
        if (connected.fetch_add(1) < max_clients)
            return true;
        --connected;
        return false;
    }
};
} // namespace tower
