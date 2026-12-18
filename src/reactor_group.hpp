// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "resp.hpp"
#include "request_trace.hpp"
#include <atomic>
#include <barrier>
#include <cerrno>
#include <deque>
#include <optional>
#include <vector>
#include <fcntl.h>
#include <future>
#include <mutex>
#include <unistd.h>

namespace tower {
// Forward owned arguments, a promise and an optional stable trace row.
// Socket and parser stay with the origin. A remote GET can take
// ownership of empty string storage until its reply is delivered.
struct Forwarded {
    size_t origin;
    Args args;
    bool resp3, get;
    std::promise<std::string> reply;
    RequestTrace* request;
    std::string spare;
};

// The owner publishes related counters together. INFO must use the same
// sample for both its totals and its per-owner detail. Readers never
// wait for a paused publisher to finish filling the inactive slot.
class OwnerPublication {
    template<class T> struct Counts {
        T keys{}, logical{}, epoch{}, cleaned{}, commits{}, joined_sets{}, expiry_commits{},
            reclaim_commits{}, storage_refusals{}, key_limit_refusals{};
        bool operator==(const Counts&) const = default;
    };

  public:
    using Sample = Counts<size_t>;

  private:
    Sample last{}; // single writer only
    std::atomic<size_t> version{0};
    Counts<std::atomic<size_t>> slots[2];

  public:
    void publish(const Sample& s) {
        if (s == last)
            return;
        last = s;
        const size_t next = version.load(std::memory_order_relaxed) + 1;
        auto& dst = slots[next % 2];
        dst.keys = s.keys;
        dst.logical = s.logical;
        dst.epoch = s.epoch;
        dst.cleaned = s.cleaned;
        dst.commits = s.commits;
        dst.joined_sets = s.joined_sets;
        dst.expiry_commits = s.expiry_commits;
        dst.reclaim_commits = s.reclaim_commits;
        dst.storage_refusals = s.storage_refusals;
        dst.key_limit_refusals = s.key_limit_refusals;
        version = next;
    }

    Sample read() const {
        for (;;) {
            auto start = version.load();
            const auto& src = slots[start % 2];
            Sample s{src.keys, src.logical, src.epoch, src.cleaned, src.commits, src.joined_sets,
                     src.expiry_commits, src.reclaim_commits, src.storage_refusals,
                     src.key_limit_refusals};
            // Each slot field is atomic because a delayed reader may
            // overlap reuse. Compare the full sequence, not just parity.
            if (version.load() == start)
                return s;
        }
    }
};

struct Inbox {
    static constexpr size_t limit = 256;
    int event[2]{-1, -1};
    std::mutex mutex;
    std::deque<Forwarded> jobs;
    std::atomic<size_t> depth = 0, forwarded = 0, accepted = 0;
    std::atomic<size_t> loans = 0;
    OwnerPublication publication;
    std::atomic<size_t> reads = 0, writes = 0;
    std::atomic<size_t> hits = 0, misses = 0, commands = 0, rejected = 0;
    std::atomic<size_t> inflight = 0, submitted = 0, publishing = 0;
    std::atomic<size_t> expiry_interleaves = 0, expiry_reads = 0;
    std::atomic<size_t> gets_during_expiry_reads = 0, gets_during_expiry_commit = 0;
    std::atomic<size_t> append_extents = 0, gets_during_append = 0;
    std::atomic<size_t> packed_pages_saved = 0;
    std::atomic<size_t> reclaim_writes = 0, reclaim_extents = 0, paced_groups = 0;
    std::atomic<size_t> extra_slices = 0, early_slices = 0, scaled_slices = 0, limit_hits = 0;
    std::atomic<uint64_t> extra_runs = 0, extra_ns = 0, extra_max_ns = 0, extra_ge_250us = 0;
    std::atomic<size_t> completed_during_reclaim = 0, inline_gets = 0;
    std::atomic<size_t> resumed_gets = 0, before_clean_gets = 0, queued_commit_gets = 0;
    std::atomic<size_t> probes = 0, ttl_probes = 0, concurrent_gets = 0;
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
        {
            std::lock_guard lock(mutex);
            if (jobs.size() + inflight >= limit)
                return {};
            jobs.push_back({origin, std::move(args), resp3, get, {}, request, {}});
            // Transfer exclusive ownership only after admission. The socket
            // may still have unsent pipeline output. Never borrow those bytes
            // or retain a large MGET allocation for single-key replies.
            if (get && output && output->empty() && output->capacity() >= 64 &&
                output->capacity() <= 16384) {
                jobs.back().spare.swap(*output);
                loans.fetch_add(1, std::memory_order_relaxed);
            }
            result = jobs.back().reply.get_future();
            if (request)
                request->posted = std::chrono::steady_clock::now();
            depth = jobs.size();
            ++forwarded;
        }
        wake();
        return result;
    }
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
