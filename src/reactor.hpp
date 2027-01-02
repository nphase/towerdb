// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "async_mget.hpp"
#ifdef TOWER_CLEANER_SLOTS
#include "cleaner_slots.hpp"
#endif
#ifdef TOWER_DESCRIPTOR_PULSE
#include "descriptor_pulse.hpp"
#endif
#include "progress_trace.hpp"
#include "reactor_repl.hpp"
#include "read_profile.hpp"
#include "reclaim_feedback.hpp"
#include "record_location.hpp"
#include "request_trace.hpp"
#include "reply_target.hpp"
#ifdef TOWER_PUBLICATION_CUT
#include "publication_cut.hpp"
#endif
#include <array>
#include <algorithm>
#include <bit>
#include <chrono>
#include <deque>
#include <ctime>
#include <functional>
#include <utility>

namespace tower {
struct ReactorClock {
    static uint64_t thread_cpu_ns() {
        timespec stamp{};
        if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &stamp))
            throw std::runtime_error("cannot read thread CPU time");
        return uint64_t(stamp.tv_sec) * 1000000000 + stamp.tv_nsec;
    }
    auto now() const { return std::chrono::steady_clock::now(); }
    bool trace_reclaim_cpu = false;
    ReclaimTrace::Point point() const { return {now(), trace_reclaim_cpu ? thread_cpu_ns() : 0}; }
    uint64_t wall_ms() const { return monotonic_wall_ms(); }
};

// Both probe modes extend queued. Independent and maintenance instead
// look past the head during publication, never during SET verification.
enum class ResumeGets { off, clean, commit, queued, probes, probe_scan, independent, maintenance };
constexpr bool resume_during_probe(ResumeGets policy) {
    return policy == ResumeGets::probes || policy == ResumeGets::probe_scan;
}

struct SetGroup {
    size_t limit;
    bool coalesce, coalesce_mset;
    constexpr SetGroup(size_t n = 1, bool combine = false, bool multi = false)
        : limit(n), coalesce(combine), coalesce_mset(multi) {}
};

// Named configuration bundle for BasicReactor to replace the 19-argument
// positional constructor at new call sites.
struct ReactorOptions {
    View mode = "durable";
    size_t flush_ms = 10;
    size_t depth = 1;
    bool overlap = false;
    bool async_writes = false;
    bool yield = false;
    SetGroup group{};
    bool budgets = false;
    bool async_checkpoint = false;
    bool probes = false;
    bool appends = false;
    bool async_reclaim = false;
    bool coalesce = false;
    bool pace = false;
    bool async_expiry = false;
    std::optional<repl::ReactorReplConfig> repl = std::nullopt;
};

// Test clocks can advance maintenance deadlines independently of absolute
// key expiry. Production clocks need no runtime indirection.
template <class Clock> class BasicReactor {
    [[no_unique_address]] Clock clock;
    using Time = ReadTrace::Clock::time_point;
    using Ms = std::chrono::milliseconds;
    struct Slot {
        bool active = false;
        ReplyTarget* target = nullptr;
        bool resp3 = false;
        // A shared read still consumes one logical slot per request.
        // Only the source owns a DMA buffer. Followers link by slot,
        // never by socket, so either endpoint can disconnect.
        bool borrowed = false;
        uint8_t next = AsyncReader::limit;
        Engine::ReadPlan plan{};
        std::string key;
        uint64_t now = 0;
        std::optional<ReadTrace> trace;
        Time issued;
    };
    Device& device;
    Engine& db;
    ReadProfile* profile;
    AsyncReader* reader = nullptr;
    struct Search {
        // A blocked head cannot move while this probe or publication holds the writer.
        // Erasing a safe GET puts the next candidate at the same offset.
        uint8_t cursor = 1, inspected = 0;
    };
    Search background_search;
    size_t background_reads = 0;
    struct Write {
        ReplyTarget* target;
        std::string reply;
        bool blocked = false, traced = false, multi_set = false;
        size_t extents = 0, mset_pages = 0;
        size_t extra_reads = 0;
        Search search{};
        bool repl_tracked = false;
        uint64_t repl_epoch = 0, repl_lsn = 0;
        repl::ReplTier repl_tier = repl::ReplTier::durable;
        size_t repl_members = 0;
    };
    using Query = std::function<std::string()>;
    struct Waiting {
        ReplyTarget* target;
        Args args;
        bool resp3, get;
        std::optional<ReadTrace> trace;
        Query query;
        bool tried_probe = false;
    };
    std::deque<Waiting> queue;
    // Count possible keys of earlier commands, including multi-key writes.
    // RESP admits at most 127 arguments after the verb. Even if all hash to
    // one bucket, the 512-command queue fits in a 16-bit count.
    static constexpr size_t limit = 512;
    static_assert(limit * (max_arguments - 1) <= UINT16_MAX);
    std::array<uint16_t, 4096> queued_keys{};
    void track(const Waiting& w, int delta) {
        if (w.get || w.query)
            return;
        for (size_t i = 1; i < w.args.size(); ++i)
            if (w.args[i].size() <= 256)
                queued_keys[hash_key(w.args[i]) % queued_keys.size()] += delta;
    }
    AsyncCommit* writer = nullptr;
    std::optional<Write> writing;
    // A simple SET can borrow the last foreground slot while its old record
    // is checked. Only may_publish() can let a verified ring overwrite
    // stage a change before all independent GETs have completed.
    struct Overwrite {
        ReplyTarget* target;
        Args args;
        Engine::ReadPlan plan;
        size_t reads = 0;
        bool ready = false;
        std::optional<uint64_t> verified{};
        size_t checks = 0;
        bool leader_ready = false, closed = false, drain_reads = false;
        size_t resumed_inline = 0;
        Search search{};
    };
    std::optional<Overwrite> probing;
    // The target may be detached while the owner still owes DMA completions.
    bool async_mget = false, share_gets = false;
    size_t sector_size = page;
    ReadRange get_range(const Engine::ReadPlan& plan) const {
        return sector_size == page ? ReadRange{0, plan.pages * page}
                                   : read_range(plan.address, sector_size);
    }
    std::optional<AsyncMget> mget;
    ReplyTarget* mget_target = nullptr;
    void step_mget() {
        if (mget->reading())
            return;
        if (mget_target) {
            if (!mget->step(db, device, *reader, multi))
                return;
            mget_target->append(mget->take());
            mget_target->awaiting_reply = false;
            mget_target = nullptr;
        }
        mget.reset();
    }
    bool durable, async_data, yield_reads, work_budgets, async_probes, async_appends;
    bool appending = false;
    enum class Phase { off, idle, reading, publishing };
    Phase reclamation = Phase::off, expiry = Phase::off;
    bool foreground_due = false, coalesce_reclaim = false, pace_groups = false;
    bool scale_reclaim = false, ttl_probes = false, ttl_reclaim = false;
    bool coalesce_reclaim_reads = false, wide_reclaim = false, reclaim_by_page = false;
    size_t pending_extra_extents = 0;
    bool yield_reclaim = false, reclaim_owed = false;
    ResumeGets resume_gets = ResumeGets::off;
    static constexpr unsigned max_extra_slices = 16;
    unsigned extra_slices = 0;
    Time extra_begin{};
    std::chrono::microseconds reclaim_pause{};
    size_t reclaim_duty = 0, reclaim_read_duty = 0;
    size_t reclaim_gets_before = 0;
    Time reclaim_begin{}, reclaim_after{};
    // Include source I/O, reader drain, relocation and both flushes. A
    // slow completion buys at most one tick. Even at 99%, a second of
    // measured time saturates that bound, so clamp before multiplying.
    void pace_by_time(Time done, size_t pct) {
        using Duration = Time::duration;
        auto elapsed = std::min(done - reclaim_begin, Duration(Ms(1000)));
        auto delay = elapsed * (100 - int(pct)) / int(pct);
        reclaim_after = done + std::min(delay, Duration(Ms(10)));
    }
    // In a fresh automatic pass, retire roughly start pages for every
    // (data_limit - start) new pages. Account only after the final flush.
    // Time and pressure can pay off a shortfall. Never accumulate a burst
    // larger than one window of ordinary growth credit, even following
    // a large MSETNX. Feedback may halve the weight of a retirement.
    struct PagePace {
        size_t baseline = 0, next = 0;
        int64_t debt = 0;
        void charge(size_t used, size_t retired, size_t written, int64_t start, int64_t room,
                    size_t weight) {
            // Exclude relocation and wrap padding. Between cleaner slices
            // only foreground appends and expiry can add data pages.
            const auto prior = used + retired - written;
            const auto added = baseline && prior > baseline ? prior - baseline : 0;
            constexpr int64_t window = AsyncCommit::max_reclaim_pages;
            // Weights are in half pages. The ordinary weight of 2 * retired
            // preserves both rounding and the one-window burst limit.
            const int64_t earned = int64_t(std::min<size_t>(added, 2 * window)) * (2 * start);
            debt = std::clamp(debt - earned, -2 * window * room, int64_t(0)) + int64_t(weight) * room;
            baseline = used;
            next = used + (debt > 0 ? (debt + 2 * start - 1) / (2 * start) : 0);
        }
    };
    std::optional<PagePace> page_pace;
    // Optional page pacing until foreground writes and expiry tombstones
    // stop. Relocation does not change logical_bytes, so after the quiet
    // deadline the next bounded slices can drain without repeated waits.
    Ms reclaim_idle{};
    uint64_t paced_logical = 0;
    ReclaimTrace* reclaim_trace = nullptr;
    // A pass covers both resuming queued commands and fresh socket dispatch.
    // Charge hits and misses alike, even when no DMA slot is needed.
    struct Pass {
        unsigned reads = 4;
        unsigned groups = 1;
    } left;
    bool exhausted(bool read) const {
        return work_budgets && (read ? left.reads : left.groups) == 0;
    }
    void charge(bool read) {
        if (work_budgets)
            --(read ? left.reads : left.groups);
    }
    size_t read_batch = 0;
    static constexpr size_t max_sets = AsyncCommit::set_extents;
    bool coalesce_sets, coalesce_mset;
    size_t group_limit, members = 0;
    std::array<ReplyTarget*, max_sets - 1> followers{};

    // Queue positions are stable while probing. Keep no borrowed bytes or
    // target pointers here. A disconnect can detach any queued reply.
    struct GroupProbe {
        Engine::ReadPlan plan{};
        std::optional<uint64_t> address;
        bool done = false;
        Time started{}, finished{};
    };
    bool group_probes = false, early_probes = false, reclaim_probes = false;
    bool defer_follower_probes = false;
    bool publish_during_gets = false, batch_published = false;
    std::array<GroupProbe, max_sets - 1> checks{};

    // Only successful, unconditional SETs can share this reply and publication.
    static bool simple_set(const Args& a) {
        return a.size() == 3 && a[0].size() == 3 && a[1].size() <= 256 && a[2].size() <= 8192 &&
               upper(a[0]) == "SET";
    }
    // Expiring SETs can wait for space and verify an overwrite. Keep them
    // out of plain SET groups, which stage followers without a deadline.
    bool can_overwrite(const Args& a, bool timed) const {
        return simple_set(a) ||
               (timed && a.size() == 5 && timed_set_deadline(a, clock.wall_ms()));
    }
    bool batch_pressure(const Args& a) const {
        // MSET is one atomic command. Match Engine::batch's conservative
        // page charge before execution, without probing keys or staging a
        // partial batch. Never speculate for a batch that still fits.
        if (!pace_groups || a.size() < 3 || a.size() % 2 == 0 ||
            (a[0].size() != 4 && a[0].size() != 6))
            return false;
        const size_t used = db.log.occupied - db.log.gap;
        size_t needed = db.put_reserve();
        if (used + needed + 3 * (a.size() / 2) <= db.data_limit())
            return false;
        const auto op = upper(a[0]);
        if (op != "MSET" && op != "MSETNX")
            return false;
        for (size_t i = 1; i < a.size(); i += 2) {
            if (a[i].size() > 256 || a[i + 1].size() > 8192)
                return false;
            needed += Engine::record_pages(a[i].size(), a[i + 1].size());
        }
        return needed <= db.data_limit() && used + needed > db.data_limit();
    }
    bool space_pressure(const Args& a, bool early = false) const {
        constexpr auto coverage = Engine::slice_extents * (1 + early_limit);
        if (reclamation != Phase::idle)
            return false;
        if (!early && batch_pressure(a))
            return db.copying() || db.needs_cleaning();
        return (a.size() == 3 || (ttl_reclaim && a.size() == 5)) &&
               db.needs_set_space(a[1].size(), a[2].size(), early, scale_reclaim ? coverage : 0) &&
               can_overwrite(a, ttl_reclaim) &&
               (db.copying() || db.needs_cleaning());
    }
#ifdef TOWER_TURN_CLOCK
    using Turns = testing::TurnClock;
    Turns turns;
    Turns::State waiting_on(Turns::State fallback) const {
        if (writing)
            return members ? Turns::group : Turns::single;
        if (probing)
            return Turns::probe;
        if (reclaiming())
            return reclamation == Phase::publishing ? Turns::retire : Turns::relocate;
        if (expiring())
            return expiry == Phase::publishing ? Turns::ttl_write : Turns::ttl_read;
        if (pending)
            return Turns::readers;
        if (maintenance_due)
            return Turns::maintenance;
        return fallback;
    }
#endif
    void join_waiting_sets(size_t checked,
                           std::vector<repl::ReplMutation>* joined_mutations = nullptr) {
        while (members + 1 < group_limit && !queue.empty()) {
            auto& w = queue.front();
            if (w.query || w.get || !simple_set(w.args))
                break;
            if (joined_mutations && repl_state_ &&
                repl::has_default_ttl(w.args[1], repl_state_->namespaces))
                break;
            // The ring cleaner can retire at most four extents per slice.
            // Inside its early work window give it a turn before the next
            // queued SET can consume the remaining foreground headroom.
            if (pace_groups && space_pressure(w.args, true)) {
                ++paced_groups;
                break;
            }
            auto issued = clock.now();
            // The leader or another follower may have changed the first
            // candidate. Recheck its locator before reusing verified bytes.
            GroupProbe* match = nullptr;
            if (members < checked && checks[members].address) {
                auto plan = db.plan_get(w.args[1]);
                if (plan && plan->address == *checks[members].address)
                    match = &checks[members];
            }
            // Never fall back to a synchronous follower lookup while
            // publishing alongside GETs. Leave it at the head instead.
            if (pending && !match)
                break;
            // A cold follower can otherwise block the entire owner in
            // put_checked(). Keep it first in line for its own probe.
            // The gate above still applies to inserts with readers active.
            if (defer_follower_probes && !match && db.needs_key_check(w.args[1])) {
                ++deferred_follower_probes;
                break;
            }
            try {
                db.put_checked({w.args[1], w.args[2]}, match ? match->address : std::nullopt);
            } catch (const Full&) {
                // Leave the failed command at the head for normal handling.
                break;
            }
            group_probe_joins += match != nullptr;
            if (w.target && w.target->request) {
                auto& trace = *w.target->request;
                trace.issued = match ? match->started : issued;
#ifdef TOWER_TURN_CLOCK
                turns.leave(trace.wait, trace.issued);
#endif
                if (match) {
                    trace.probe_start = match->started;
                    trace.probe_done = match->finished;
                }
            }
            followers[members++] = w.target;
            if (joined_mutations)
                joined_mutations->push_back(repl::ReplMutation::make_set(w.args[1], w.args[2], 0));
            track(w, -1);
            queue.pop_front();
        }
    }
    template <class F> void each_writer(F fn) {
        if (writing->target)
            fn(*writing->target);
        for (size_t i = 0; i < members; ++i)
            if (followers[i])
                fn(*followers[i]);
    }
    // Quiesce reads before mutations and maintenance. Only a verified
    // ring overwrite can opt into the narrower gate in may_publish().
    // Once a waiter is present no new GET can refill the slots
    // ahead of it. During publication the original dependency filter holds.
    bool wait_for_copy(bool get) const {
        return get && (copy_pending || appending || reclaiming() || expiring()) && reads_since_copy >= slots.size();
    }
    bool wait_for_reads(bool get, bool query) const {
        // Even a device that completes newest-first must see the oldest
        // read drain. Limit admissions since the last empty read set.
        if (wait_for_copy(get))
            return true;
        return yield_reads && pending && !query && (!get || read_batch >= slots.size());
    }
    bool maintenance_due = false, cleaner_turn = false;
    Ms interval;
    Time tick = clock.now() + Ms(10), flush;
    // Only defer the next *automatic* relocation after the previous
    // slice's final barrier. Do not retain DMA slots or a writer while
    // waiting. Deadlines, explicit checkpoints and space pressure win.
    bool pacing() const { return page_pace || reclaim_pause.count() || reclaim_duty; }
    bool wait_for_growth(Time now) const {
        if (now >= reclaim_after || !db.log.automatic || (!reclaim_duty && !db.log.remaining))
            return false;
        // Never consult staged index or ring state to plan foreground
        // space. advance() rechecks after publication, before resuming.
        if (publishing())
            return true;
        if (page_pace && db.pages() - db.log.gap >= page_pace->next)
            return false;
        constexpr auto coverage = Engine::slice_extents * (1 + early_limit);
        return !db.needs_set_space(256, 8192, true, coverage);
    }
    bool defer_reclaim(Time now) const {
        return now < tick && wait_for_growth(now) &&
               (publishing() || !db.expiry_pending(clock.wall_ms()));
    }
    // Called after the shared writer and every GET have drained. A
    // foreground group may take one automatic cleaner turn. The next
    // grant must wait for actual retirement, even if a timer intervenes.
    bool prefer_queued_set(Time now) const {
        if (reclaim_owed || queue.empty() || now >= tick || reclamation != Phase::idle ||
            (!db.needs_cleaning() && !(db.log.automatic && db.log.remaining)))
            return false;
        const auto& head = queue.front();
        if (head.get || head.query || !simple_set(head.args))
            return false;
        // Test a maximum-size SET, including room to clean a prefix of
        // small records. Followers still obey the ordinary pacing gate.
        constexpr auto coverage = Engine::slice_extents * (1 + early_limit);
        return !db.needs_set_space(256, 8192, true, coverage) &&
               !(db.expiry_budget && db.expiry_pending(clock.wall_ms()));
    }
    std::vector<Slot> slots;
    size_t pending = 0;
    std::unique_ptr<Engine::CopyBatch> copy;
    size_t copy_pending = 0, reads_since_copy = 0;

    // These DMA slots are separate from the GET pool. Only the owner moves
    // the cursor, after every slot is released and no command is publishing.
    OwnerWatch::Slice maintenance_slice;
    // One automatic four-extent slice may carry the queue's first SET.
    // Leave it in place, including its dependency counters, until ACK.
    // Disconnect clears only the reply pointer. No borrowed views survive
    // a poll and no extra foreground read slot is consumed.
    struct CleanupSet {
        std::optional<Engine::ReadPlan> reading;
        std::optional<uint64_t> verified;
        bool ready = false;
    };
    bool join_reclaim_set = false;
    CleanupSet cleanup_set;
    size_t cleanup_probe_slot() const { return slots.size() + AsyncReader::copy_slots - 1; }
    void offer_cleanup_set() {
        if (!join_reclaim_set || queue.empty() || !db.log.automatic || exhausted(false) ||
            copy->reclaim_limit != Engine::slice_extents || copy->count >= AsyncReader::copy_slots)
            return;
        if (repl_state_ && (repl_state_->replica.role() != repl::ReplicaRole::primary ||
                            !repl_state_->replica.lease_active(clock.wall_ms())))
            return;
        auto& w = queue.front();
        const auto& a = w.args;
        constexpr auto coverage = Engine::slice_extents * (1 + early_limit);
        if (w.get || w.query || !simple_set(a) ||
            (repl_state_ && repl::has_default_ttl(a[1], repl_state_->namespaces)) ||
            db.needs_set_space(a[1].size(), a[2].size(), true, scale_reclaim ? coverage : 0))
            return;
        if (cleanup_set.ready || cleanup_set.reading)
            throw std::logic_error("multiple SETs in one cleanup");
        // The sealed index cannot move until all reads, including these
        // source reads, have drained. Never wait on a synchronous probe.
        if (auto plan = db.plan_overwrite(a[1])) {
            if (auto hit = device.cached_pages(plan->block, plan->pages)) {
                cleanup_set.verified = verify_key(*plan, a[1], *hit);
                if (!cleanup_set.verified)
                    return;
            } else {
                if (!copy_pending)
                    return;
                reader->submit(cleanup_probe_slot(), plan->block, plan->pages);
                cleanup_set.reading = plan;
                ++copy_pending;
                ++reclaim_set_probes;
                charge(false);
                return;
            }
        } else {
            // A negative read can stop at a zero crossing, but insertion
            // may walk farther to find space. Reject a later tag alias
            // rather than unexpectedly fetching its record synchronously.
            auto p = db.active.index.find(hash_key(a[1]), [](uint64_t) { return true; });
            if (p.found ? !db.known_key(p, a[1]) : db.size() == db.capacity)
                return;
        }
        charge(false);
        cleanup_set.ready = true;
    }
    void finish_cleanup_set() {
        if (!cleanup_set.ready)
            return;
        auto& w = queue.front();
        if (repl_state_) {
            const uint64_t wall = clock.wall_ms();
            if (repl_state_->replica.role() != repl::ReplicaRole::primary ||
                !repl_state_->replica.lease_active(wall)) {
                if (auto* target = w.target) {
                    target->awaiting_reply = false;
                    target->append("-TRYAGAIN leader lease expired\r\n");
                }
            } else {
                const auto fallback = durable ? repl::ReplTier::durable : repl::ReplTier::periodic;
                const auto tier = repl::resolve_repl_tier(w.args[1], repl_state_->namespaces, fallback);
                std::vector<repl::ReplMutation> muts;
                muts.push_back(repl::ReplMutation::make_set(w.args[1], w.args[2], 0));
                auto [batch, encoded] =
                    repl_state_->replica.record_staged_batch(std::move(muts), tier, wall, true);
                repl_state_->quorum.record_primary(batch.epoch, batch.lsn, batch.tier, true);
                if (batch.tier == repl::ReplTier::async ||
                    repl_state_->quorum.is_committed(batch.epoch, batch.lsn, batch.tier)) {
                    if (auto* target = w.target) {
                        target->awaiting_reply = false;
                        target->append("+OK\r\n");
                    }
                    send_repl_frame(batch.partition_id, encoded);
                } else {
                    if (auto* target = w.target)
                        target->awaiting_reply = true;
                    std::vector<std::string> mut_keys{w.args[1]};
                    repl_state_->track_pending_keys(mut_keys);
                    repl_state_->pending_replies.push_back(
                        {w.target, batch.epoch, batch.lsn, batch.tier, "+OK\r\n",
                         std::move(mut_keys)});
                    send_repl_frame(batch.partition_id, encoded);
                    flush_repl_replies();
                }
            }
            track(w, -1);
            queue.pop_front();
            cleanup_set = {};
            ++reclaim_sets;
            return;
        }
        if (auto* target = w.target) {
            target->awaiting_reply = false;
            target->append("+OK\r\n");
        }
        track(w, -1);
        queue.pop_front();
        cleanup_set = {};
        ++reclaim_sets;
    }
    void start_reclaim() {
#ifdef TOWER_CLEANER_SLOTS
        if (cleaner_slot.enabled()) {
            // Decide before reserving DMA or staging any mutations. Never
            // defer a pressure continuation or an explicit checkpoint.
            constexpr auto coverage = Engine::slice_extents * (1 + early_limit);
            bool urgent = extra_slices || (db.copying() && !db.log.automatic) ||
                          db.needs_set_space(256, 8192, true, coverage) ||
                          db.expiry_pending(clock.wall_ms());
            auto at = clock.now();
            auto elapsed = cleaner_slot.elapsed, bypass = cleaner_slot.urgent;
            bool started = cleaner_slot.start(at, urgent);
            if (slice_watch)
                reservation.attempt(*slice_watch, std::chrono::duration_cast<std::chrono::nanoseconds>(
                                        at.time_since_epoch()).count(), started,
                                    elapsed != cleaner_slot.elapsed, bypass != cleaner_slot.urgent);
            if (!started)
                return;
        }
#endif
        if (reclaim_duty || reclaim_read_duty)
            reclaim_begin = clock.now();
        if (reclaim_read_duty)
            reclaim_gets_before = gets_during_reclaim;
        if (db.log.automatic && (reclaim_duty || (page_pace && db.log.remaining))) {
            if (page_pace && db.pages() - db.log.gap >= page_pace->next)
                ++reclaim_growth_slices;
            else if ((reclaim_duty ? reclaim_begin : clock.now()) >= reclaim_after)
                ++reclaim_timer_slices;
            else
                ++reclaim_pressure_slices;
        }
        background_reads = 0;
        background_search = {};
        reclamation = Phase::reading;
        if (slice_watch)
            maintenance_slice.begin(*slice_watch, 'C');
        if (requests)
            reclaim_trace = requests->reclaim(trace_owner, db.epoch() + 1, extra_slices);
        if (reclaim_trace)
            reclaim_trace->begin = clock.point();
        db.plan_reclaim(*copy, wide_reclaim);
        if (copy->ahead)
            reclaim_reused_pages += copy->ahead->bytes.size() / page;
        submit_copy();
        offer_cleanup_set();
        if (slice_watch && !copy_pending)
            maintenance_slice.loaded();
        if (reclaim_trace) {
            reclaim_trace->submitted = clock.point();
            if (!copy_pending)
                reclaim_trace->loaded = reclaim_trace->submitted;
        }
    }
    void start_expiry(uint64_t wall) {
        db.plan_expiry(wall, *copy);
        if (!copy->count) {
            if (db.expiry_pending(wall))
                tick = clock.now();
            return;
        }
        background_reads = 0;
        background_search = {};
        expiry = Phase::reading;
        if (slice_watch)
            maintenance_slice.begin(*slice_watch, 'E');
        submit_copy();
        if (slice_watch && !copy_pending)
            maintenance_slice.loaded();
        expiry_reads += copy_pending;
    }
    void finish_expiry() {
        if (slice_watch)
            maintenance_slice.finish(expiry == Phase::publishing);
        expiry = Phase::idle;
        foreground_due = !queue.empty();
        if (db.expiry_pending(clock.wall_ms()))
            tick = clock.now();
    }
    bool expiry_blocks(View key) const {
        return expiry == Phase::publishing && !db.unchanged(key);
    }
    void submit_copy() {
        // An extra reclamation slice can inherit foreground reads from
        // the previous flush. Include them in the admission bound.
        reads_since_copy = reclamation == Phase::reading ? pending : 0;
        const bool combine = coalesce_reclaim_reads && reclamation == Phase::reading;
        if (combine) {
            // plan_reclaim cleared all sources. Check the original three-page
            // units first. A cache hit or physical wrap ends a run of misses.
            for (size_t j = 0; j < copy->count; ++j) {
                auto& s = copy->sources[j];
                if (auto hit = device.cached_read(s.block, s.pages, true))
                    s.bytes = std::move(*hit);
            }
        }
        for (size_t j = 0; j < copy->count; ++j) {
            auto& s = copy->sources[j];
            if (reclamation == Phase::off && s.address < 2)
                continue;
            size_t run = 1, pages = s.pages;
            if (combine) {
                if (!s.bytes.empty())
                    continue;
                while (j + run < copy->count) {
                    const auto& next = copy->sources[j + run];
                    if (!next.bytes.empty() || next.block != s.block + pages ||
                        pages != run * 3 || next.pages > AsyncCommit::max_reclaim_pages - pages)
                        break;
                    pages += next.pages;
                    ++run;
                }
            } else if (auto hit = device.cached_read(s.block, s.pages, true)) {
                if (expiring())
                    ++cached_expiry_sources;
                s.bytes = std::move(*hit);
                continue;
            }
            if (run == 1)
                reader->submit(slots.size() + j, s.block, pages);
            else {
                reader->submit_reclaim(slots.size() + j, s.block, pages);
                reclaim_reads_saved += run - 1;
            }
            if (reclamation == Phase::reading)
                reclaim_read_pages += pages;
            s.reading = run;
            j += run - 1;
            ++copy_pending;
            if (!expiring())
                ++copy_reads;
        }
        if (!expiring())
            copy_peak = std::max(copy_peak, copy_pending);
    }
    void poll_copy() {
        if (cleanup_set.reading &&
            consume_probe(cleanup_probe_slot(), *cleanup_set.reading, queue.front().args[1],
                          cleanup_set.verified, nullptr)) {
            cleanup_set.reading.reset();
            cleanup_set.ready = cleanup_set.verified.has_value();
            --copy_pending;
        }
        for (size_t j = 0; j < copy->count; ++j) {
            auto& s = copy->sources[j];
            if (!s.reading)
                continue;
            if (reader->consume(slots.size() + j, [&](View data) {
                    const auto end = j + s.reading;
                    const auto pages = (s.reading - 1) * 3 + copy->sources[end - 1].pages;
                    if (data.size() != pages * page)
                        throw std::runtime_error("invalid checkpoint DMA size");
                    // Restore planned source order before decoding, even if a
                    // wrapped low-address run completed before the high run.
                    for (size_t k = j; k < end; ++k) {
                        auto& part = copy->sources[k];
                        auto bytes = data.substr(0, part.pages * page);
                        part.bytes.assign(bytes);
                        device.cache_fill(part.block, bytes);
                        data.remove_prefix(bytes.size());
                    }
                })) {
                s.reading = 0;
                --copy_pending;
            }
        }
    }
    void service_copy(uint64_t now, size_t steps, bool allow_append) {
        if (!copy->count) {
            if (db.needs_cleaning())
                db.checkpoint();
            if (!db.copying() || db.resetting()) {
                // A reset step may make the destination ready. Return before
                // the normal maintenance loop starts a synchronous copy.
                db.maintain(now, db.resetting() ? 1 : steps);
                return;
            }
            db.plan_copy(*copy, steps);
            submit_copy();
            if (copy_pending)
                return;
        }
        if (db.apply_copy(now, *copy, allow_append && async_appends ? writer : nullptr)) {
            appending = true;
            reads_since_copy = 0;
            ++append_batches;
            append_extents += db.staged.size();
            append_peak = std::max(append_peak, db.staged.size());
        }
        copy_changed += copy->changed;
        copy->count = 0;
    }

    void reply_ready(std::optional<ReadTrace>& trace) {
        if (trace) {
            trace->published = trace->executed = clock.now();
            profile->record(*trace, trace->published);
        }
        // The only replies allowed during publication are independent GETs.
        if (expiry == Phase::reading)
            ++gets_during_expiry_reads;
        if (expiry == Phase::publishing)
            ++gets_during_expiry_commit;
        if (reclaiming())
            ++completed_during_reclaim;
        if (writing) {
            ++completed_during_commit;
            if (writer->writing_data())
                ++completed_during_data;
        }
    }
    std::optional<Engine::ReadPlan> complete(
        const Engine::ReadPlan& plan, View key, uint64_t now, const PageViews& pages,
        ReplyTarget* target, bool resp3, std::optional<ReadTrace>& trace, View dma = {}, View record = {}) {
        auto before = db.read_ns();
        auto candidate = record.empty() ? db.inspect_get(plan, key, now, pages)
                                        : db.inspect_record(plan, key, now, record);
#ifdef TOWER_EXPIRY_WATCH
        if (target && target->request && candidate.state != Engine::Candidate::collision)
            target->request->expiry.planned(record.empty() ? pages[0].substr(position(plan.address) % page)
                                                            : record,
                                             candidate.state == Engine::Candidate::expired);
#endif
        if (!dma.empty())
            device.cache_fill(plan.block, dma);
        if (!target)
            return {};
        // A probe can evict the cache pages. Only a collision (no borrowed
        // value) needs a probe, and its owned result lives through encoding.
        std::optional<Record> fallback;
        if (candidate.state == Engine::Candidate::collision) {
            // The first candidate can be replaced while the publication
            // overlap option is active. Only continue on a stable index.
            // A matching but unsealed extent still needs the owner's
            // ordinary lookup, which also sees staged bytes.
            if (!publish_during_gets) {
                auto previous = plan.address;
                while (candidate.state == Engine::Candidate::collision) {
                    const auto next = db.candidate_after(key, previous);
                    if (!next.found)
                        break;
                    auto retry = db.plan_candidate(next);
                    if (!retry) {
                        fallback = db.get(key, now);
                        break;
                    }
                    auto hit = device.cached_pages(retry->block, retry->pages);
                    if (!hit)
                        return retry;
                    candidate = db.inspect_get(*retry, key, now, *hit);
                    previous = retry->address;
                }
            } else {
                fallback = db.get(key, now);
            }
#ifdef TOWER_EXPIRY_WATCH
            if (target->request)
                target->request->expiry.kind = fallback || candidate.state == Engine::Candidate::hit
                    ? testing::ExpiryDecision::collision_hit : testing::ExpiryDecision::collision_miss;
#endif
            if (fallback) {
                candidate.state = Engine::Candidate::hit;
                candidate.value[0] = fallback->value;
            }
        }
        if (trace)
            trace->storage_ns += db.read_ns() - before;
        target->awaiting_reply = false;
        if (candidate.state == Engine::Candidate::hit)
            append_bulk(target->output, candidate.value);
        else
            target->output += resp3 ? "_\r\n" : "$-1\r\n";
        if (target->request)
            target->request->ready = clock.now();
        reply_ready(trace);
        return {};
    }
    bool poll_write() {
        if (!writing->traced)
            return db.poll_publication(*writer);
        auto before = writer->current_stage();
        auto done = db.poll_publication(*writer);
        // An extent may be followed by another extent. Charge them all to
        // the data interval. Each boundary includes submission of the next step.
        if (before != writer->current_stage()) {
            auto now = clock.now();
            using Stage = AsyncCommit::Stage;
            each_writer([&](ReplyTarget& target) {
                auto* request = target.request;
                if (!request)
                    return;
                switch (before) {
                case Stage::data: request->data_done = now; break;
                case Stage::data_flush: request->flush_done = now; break;
                case Stage::descriptor:
                    request->descriptor_done = now;
                    if (done)
                        request->ready = now; // FUA completion includes the final barrier.
                    break;
                case Stage::final_flush: request->ready = now; break;
                case Stage::shadow:
                case Stage::idle: break;
                }
#ifdef TOWER_PUBLICATION_CUT
                testing::publication_cut.check(*request);
#endif
            });
        }
        return done;
    }
    std::optional<uint64_t> verify_key(const Engine::ReadPlan& plan, View key,
                                       const PageViews& pages) {
        WorkProfile::Scope timing(db.work, WorkProfile::source_probe);
        // Unconditional SET replaces an expired value too. A fingerprint
        // collision must take the ordinary full-key lookup on the owner.
        if (db.inspect_get(plan, key, 0, pages).state == Engine::Candidate::collision)
            return {};
        return plan.address;
    }
    void start_probe(ReplyTarget* target, Args& args, Engine::ReadPlan plan, size_t prior_reads) {
        if (target && target->request)
            target->request->probe_start = clock.now();
        reader->submit(slots.size() - 1, plan.block, plan.pages);
        ttl_probe_reads += args.size() == 5;
        probing.emplace(target, std::move(args), plan, prior_reads);
        if (group_probes)
            offer_group_probes();
        if (target)
            target->awaiting_reply = true;
        ++probe_reads;
    }
    // Only the queue head may borrow the last slot. GETs reserve from
    // zero up. read_batch bounds even a sparse set of occupied slots,
    // including the ones released out of order since the last drain.
    void try_early_probe(bool during_reclaim = false) {
        if (maintenance_due || exhausted(false) || read_batch >= slots.size())
            return;
        if (during_reclaim) {
            if (reclamation != Phase::publishing || probing || cleanup_set.ready)
                return;
        } else if (!pending || publishing())
            return;
        auto& w = queue.front();
        if (w.tried_probe || w.get || w.query)
            return;
        w.tried_probe = true;
        if (!can_overwrite(w.args, ttl_probes) || space_pressure(w.args))
            return;
        // Relocation has staged its final head, occupancy and extents.
        // Leave the SET queued if the cleaner could need another slice
        // for it. No writer may change this projection before the barrier.
        constexpr auto coverage = Engine::slice_extents * (1 + early_limit);
        if (during_reclaim && db.needs_set_space(w.args[1].size(), w.args[2].size(), true,
                                                 scale_reclaim ? coverage : 0))
            return;
        auto plan = db.plan_overwrite(w.args[1]);
        if (!plan)
            return;
        // plan_overwrite excludes staged and unsealed candidates. A cache
        // hit has no device wait to hide behind the cleaner's flush.
        auto hit = device.cached_pages(plan->block, plan->pages);
        if (during_reclaim && hit)
            return;
        WorkProfile::Scope issuing(db.work, WorkProfile::command);
        charge(false);
        foreground_due = false;
        if (w.target && w.target->request)
            w.target->request->issued = clock.now();
#ifdef TOWER_TURN_CLOCK
        if (w.target && w.target->request)
            turns.leave(w.target->request->wait, w.target->request->issued);
#endif
        auto command = std::move(w);
        queue.pop_front();
        track(command, -1);
        // Keep only the address. may_publish() checks any remaining
        // readers again before staging the verified overwrite.
        if (hit) {
            auto checked = verify_key(*plan, command.args[1], *hit);
            auto& p = probing.emplace(command.target, std::move(command.args), *plan, read_batch);
            p.verified = checked;
            p.leader_ready = p.ready = true;
            ++early_probe_cached;
        } else {
            start_probe(command.target, command.args, *plan, read_batch);
            if (during_reclaim)
                ++reclaim_probe_reads;
            else
                ++early_probe_reads;
        }
#ifdef TOWER_TURN_CLOCK
        if (!queue.empty())
            turns.mark(clock.now(), Turns::probe);
#endif
    }
    void offer_group_probes() {
        auto& p = *probing;
        if (p.closed || p.leader_ready || !simple_set(p.args))
            return;
        // The leader uses the last slot. Reserve downwards, leaving at
        // least one GET slot. GETs start at zero and p.reads counts even
        // already completed submissions, so the two ranges cannot overlap.
        while (p.checks < queue.size() && p.checks + 1 < group_limit &&
               p.checks + 1 + std::max<size_t>(1, p.reads) < slots.size()) {
            auto& w = queue[p.checks];
            p.closed = true;
            if (w.get || w.query || !simple_set(w.args) || w.args[1] == p.args[1])
                return;
            for (size_t j = 0; j < p.checks; ++j)
                if (w.args[1] == queue[j].args[1])
                    return;
            auto plan = db.plan_overwrite(w.args[1]);
            if (!plan)
                return;
            auto& check = checks[p.checks];
            check = {};
            check.plan = *plan;
            if (w.target && w.target->request)
                check.started = clock.now();
            if (auto hit = device.cached_pages(plan->block, plan->pages)) {
                check.address = verify_key(*plan, w.args[1], *hit);
                check.done = true;
                if (w.target && w.target->request)
                    check.finished = clock.now();
                ++group_probe_cached;
            } else {
                reader->submit(slots.size() - 2 - p.checks, plan->block, plan->pages);
                ++group_probe_reads;
            }
            ++p.checks;
            p.closed = false;
        }
    }
    bool consume_probe(size_t slot, const Engine::ReadPlan& plan, View key,
                       std::optional<uint64_t>& address, Time* finished) {
        return reader->consume(slot, [&](View data) {
            if (finished)
                *finished = clock.now();
            if (data.size() != plan.pages * page)
                throw std::runtime_error("invalid overwrite DMA size");
            PageViews pages{};
            for (size_t i = 0; i < plan.pages; ++i)
                pages[i] = data.substr(i * page, page);
            address = verify_key(plan, key, pages);
            device.cache_fill(plan.block, data);
        });
    }
    void poll_probe() {
        auto& p = *probing;
        if (!p.leader_ready)
            p.leader_ready = consume_probe(slots.size() - 1, p.plan, p.args[1], p.verified,
                p.target && p.target->request ? &p.target->request->probe_done : nullptr);
        p.ready = p.leader_ready;
        for (size_t i = 0; i < p.checks; ++i) {
            auto& check = checks[i];
            if (!check.done) {
                auto& w = queue[i];
                check.done = consume_probe(slots.size() - 2 - i, check.plan, w.args[1],
                    check.address, w.target && w.target->request ? &check.finished : nullptr);
            }
            p.ready &= check.done;
        }
    }
    bool may_publish() {
        if (!pending)
            return true;
        auto& p = *probing;
        if (!publish_during_gets || batch_published || p.drain_reads || !p.verified)
            return false;
        // A ring append cannot reuse a live extent. No cleaner or expiry
        // slice may retire it until all read slots drain. On a fingerprint
        // collision complete() repeats the lookup, so protect the entire
        // requested key even if it is different from the first candidate.
        // Check the whole potential group once, including detached readers.
        p.drain_reads = true;
        auto reading = [&](View key) {
            return std::any_of(slots.begin(), slots.end(), [&](const Slot& s) {
                return s.active && s.key == key;
            });
        };
        if (reading(p.args[1])) {
            ++overlap_conflicts;
            return false;
        }
        if (simple_set(p.args)) {
            for (size_t i = 0; i + 1 < group_limit && i < queue.size(); ++i) {
                const auto& w = queue[i];
                if (w.query || w.get || !simple_set(w.args))
                    break;
                if (i >= p.checks || !checks[i].address) {
                    ++overlap_unchecked;
                    overlap_checked_prefix += i != 0;
                    return false;
                }
                if (reading(w.args[1])) {
                    ++overlap_conflicts;
                    return false;
                }
            }
        }
        return true;
    }
    void finish_probe() {
        WorkProfile::Scope issuing(db.work, WorkProfile::command);
#ifdef TOWER_TURN_CLOCK
        if (!queue.empty())
            turns.mark(clock.now(), Turns::stage);
#endif
        auto p = std::move(*probing);
        probing.reset();
        ReplyTarget discarded;
        auto& target = p.target ? *p.target : discarded;
        target.awaiting_reply = false;
        db.begin_command(true);
        // Unconditional SET has the same reply under RESP2 and RESP3.
        // Detach disconnected writers after staging.
        execute_ready(target, p.args, false, false, {}, p.verified, p.checks);
        if (pending && writing) {
            batch_published = true;
            ++overlap_publications;
            overlap_readers += pending;
        }
        if (!p.target)
            disconnect(discarded);
    }
#ifdef TOWER_PUBLICATION_CUT
    testing::RelocationCut relocation_cut;
#endif
    bool poll_reclaim() {
#ifdef TOWER_PUBLICATION_CUT
        if (relocation_cut.dest) {
            const auto done = db.poll_publication(*writer);
            relocation_cut.check(*writer);
            return done;
        }
#endif
        if (!reclaim_trace)
            return db.poll_publication(*writer);
        using Stage = AsyncCommit::Stage;
        const auto stage = writer->current_stage();
        const auto left = writer->unissued_extents();
        const bool done = db.poll_publication(*writer);
        // Consecutive data completions can have the same Stage.
        if (stage != writer->current_stage() || left != writer->unissued_extents()) {
            auto& r = *reclaim_trace;
            switch (stage) {
            case Stage::data: r.data.at(r.commands++) = clock.point(); break;
            case Stage::data_flush: r.flushed = clock.point(); break;
            case Stage::descriptor: r.descriptor = clock.point(); break;
            case Stage::final_flush: break; // Include retirement in the final interval.
            default: throw std::logic_error("unexpected reclamation stage");
            }
        }
        return done;
    }
    void progress() {
#ifdef TOWER_DESCRIPTOR_PULSE
        if (writer && writer->current_stage() == AsyncCommit::Stage::descriptor) {
            using Pulse = scratch::DescriptorPulse;
            if (reclamation == Phase::publishing)
                Pulse::current = {Pulse::cleanup, db.retirement.retired, queue.size()};
            else if (expiry == Phase::publishing)
                Pulse::current = {Pulse::expiry, 0, queue.size()};
            else if (writing)
                Pulse::current = {Pulse::foreground, members + 1, queue.size()};
            else
                throw std::logic_error("descriptor outside publication");
        }
#endif
        if (expiry == Phase::publishing && db.poll_publication(*writer)) {
            ++expiry_commits;
            finish_expiry();
        }
        if (reclamation == Phase::publishing && poll_reclaim()) {
            // Releasing wrap padding does not free any data allowance.
            const auto retired = db.retirement.retired, written = db.retirement.written;
            const bool freed = retired > written;
            // A slice can cross the trigger before a full MSET fits.
            // Preserve this pass only while the next bounded slice can
            // help that same queued command. Never start a new lap here.
            db.finish_reclaim(extra_slices < max_extra_slices && !probing &&
                              !queue.empty() && batch_pressure(queue.front().args));
            finish_cleanup_set();
            if (page_pace) {
                if (db.log.automatic && db.log.remaining) {
                    if (!reclaim_idle.count())
                        reclaim_after = clock.now() + Ms(10);
                    else if (reclaim_read_duty && reclaim_begin >= reclaim_after &&
                             gets_during_reclaim != reclaim_gets_before) {
                        // Only the idle drain yields to overlapping GETs. Growth,
                        // pressure and expiry still use the usual eligibility test.
                        const auto done = clock.now();
                        pace_by_time(done, reclaim_read_duty);
                        if (reclaim_after > done) {
                            ++reclaim_read_pauses;
                            reclaim_read_pause_ns += std::chrono::duration_cast<std::chrono::nanoseconds>(
                                reclaim_after - done).count();
                        }
                    }
                    const auto used = db.pages() - db.log.gap;
                    const auto start = db.cleaning_trigger();
                    const auto room = db.data_limit() - start;
                    const auto weight = feedback ? feedback->weight(retired, written, db.log.remaining,
                                                                    db.data_limit() - used, room)
                                                 : 2 * retired;
                    page_pace->charge(used, retired, written, start, room, weight);
                } else {
                    *page_pace = {};
                    if (feedback)
                        feedback->outstanding = 0;
                }
            } else if (reclaim_duty && db.log.automatic)
                pace_by_time(clock.now(), reclaim_duty);
            else if (reclaim_pause.count() && db.log.automatic && db.log.remaining)
                reclaim_after = clock.now() + reclaim_pause;
            if (reclaim_trace) {
                reclaim_trace->done = clock.point();
                reclaim_trace = nullptr;
            }
            if (slice_watch)
                maintenance_slice.finish();
#ifdef TOWER_CLEANER_SLOTS
            cleaner_slot.finish();
#endif
            reclamation = Phase::idle;
            ++reclaim_commits;
            reclaim_owed = false;
            wide_commits += copy->reclaim_limit > Engine::slice_extents;
            if (pending_extra_extents) {
                ++page_extended_commits;
                page_extra_extents += pending_extra_extents;
                pending_extra_extents = 0;
            }
            reclaim_writes += writer->data_commands();
            // A queued write can reach the reserve while the cleaner is
            // relocating a run of live records. Try bounded extra slices
            // before executing it once. Never retry a mutation.
            // An overlapping probe already owns the next mutation. The
            // queue now starts *after* that SET. Never run another slice
            // under its verified locator or give its successor priority.
            const bool queued_head = !probing && !queue.empty();
            reclaim_probe_ready += probing && probing->leader_ready;
            const bool blocked = queued_head && space_pressure(queue.front().args);
            // Runs of live records consume publications without freeing
            // data pages. Stop the early work as soon as one slice helps.
            const bool early = !blocked && !freed && extra_slices < early_limit &&
                               queued_head && space_pressure(queue.front().args, true);
            if ((blocked || early) && extra_slices < max_extra_slices) {
                if (early && scale_reclaim) {
                    const auto& a = queue.front().args;
                    if (!db.needs_set_space(a[1].size(), a[2].size(), true))
                        ++reclaim_scaled_slices;
                }
                reclaim_early_slices += early;
                if (!extra_slices)
                    extra_begin = clock.now();
                ++extra_slices;
                ++reclaim_extra_slices;
                start_reclaim();
            } else {
                reclaim_limit_hits += blocked;
                if (extra_slices) {
                    // One interval per consecutive run, independent of how
                    // many clients wait. Exclude the initial cleaner turn.
                    const uint64_t ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                        clock.now() - extra_begin).count();
                    ++extra_runs;
                    extra_ns += ns;
                    extra_max_ns = std::max(extra_max_ns, ns);
                    extra_ge_250us += ns >= 250000;
                }
                // A pending GET can defer resume() past this pass.
                foreground_due = queued_head;
            }
        }
        if (appending && writer->poll_shadow()) {
            db.finish_extents();
            appending = false;
        }
        if (writing && poll_write()) {
            const bool repl_owned = writing->repl_tracked;
            const uint64_t done_epoch = writing->repl_epoch;
            const uint64_t done_lsn = writing->repl_lsn;
            const size_t done_members = repl_owned ? writing->repl_members : members;
            if (!repl_owned) {
                if (auto* target = writing->target) {
                    target->awaiting_reply = false;
                    target->append(std::move(writing->reply));
                }
                for (size_t i = 0; i < members; ++i) {
                    if (auto* follower = followers[i]) {
                        follower->awaiting_reply = false;
                        follower->append("+OK\r\n");
                    }
                    followers[i] = nullptr;
                }
            }
            if (writing->multi_set) {
                ++mset_commits;
                mset_extents += writing->extents;
                mset_pages += writing->mset_pages;
                mset_commands += writer->data_commands();
            }
            if (done_members) {
                ++shared_commits;
                joined_sets += done_members;
                group_extents += writing->extents;
                group_commands += writer->data_commands();
                largest_group = std::max(largest_group, done_members + 1);
            }
            members = 0;
            writing.reset();
            ++commits;
            if (repl_owned && repl_state_) {
                repl_state_->replica.note_local_durable(done_epoch, done_lsn);
                repl_state_->quorum.record_ack(
                    repl::Ack{repl_state_->replica.node_id(), done_epoch, done_lsn, true,
                              repl_state_->replica.partition_id()});
                flush_repl_replies();
            }
        }
        if (pending || copy_pending || (probing && !probing->ready) || (mget && mget->reading()))
            poll_reads();
        // The probe can finish first. Keep the verified address only,
        // return DMA immediately and wait for the cleaner's final flush.
        if (probing && probing->ready && !reclaiming() && may_publish())
            finish_probe();
        if (mget)
            step_mget();
        // Drain plans on old locators before moving any index entry. This
        // also runs when the entire source window was in cache.
        if (expiry == Phase::reading && !copy_pending && !pending) {
            if (slice_watch)
                maintenance_slice.drained();
            if (db.stage_expiry(clock.wall_ms(), *copy, *writer)) {
                if (slice_watch)
                    maintenance_slice.staged();
                expiry = Phase::publishing;
                reads_since_copy = 0;
            } else
                finish_expiry();
        }
        if (reclamation == Phase::reading && !copy_pending && !pending) {
            if (reclaim_trace)
                reclaim_trace->drained = clock.point();
            if (slice_watch)
                maintenance_slice.drained();
            std::optional<Engine::ReclaimSet> joined;
            if (cleanup_set.ready) {
                const auto& a = queue.front().args;
                joined.emplace(Record{a[1], a[2]}, cleanup_set.verified);
            }
            // Explicit checkpoints retain their normal work bound. A
            // joined SET has its own page charge outside the read window.
            const bool by_page = reclaim_by_page && db.log.automatic && !joined;
            const auto before = db.ring_stats.scanned;
            db.stage_reclaim(clock.wall_ms(), *copy, *writer, coalesce_reclaim,
                             joined ? &*joined : nullptr, by_page);
            const auto scanned = db.ring_stats.scanned - before;
            if (by_page && scanned > Engine::slice_extents)
                pending_extra_extents = scanned - Engine::slice_extents;
#ifdef TOWER_PUBLICATION_CUT
            relocation_cut.start(trace_owner, db.epoch(), db.log.head, db.retirement.retired,
                                 db.retirement.released, db.retirement.written, db.staged, *writer);
#endif
            if (slice_watch)
                maintenance_slice.staged();
            if (reclaim_trace) {
                static_assert(Engine::slice_extents == std::tuple_size_v<decltype(ReclaimTrace::data)>);
                reclaim_trace->staged = clock.point();
                reclaim_trace->retired = db.retirement.retired;
                reclaim_trace->written = db.retirement.written;
            }
            reclaim_extents += db.staged.size();
            reads_since_copy = 0;
            reclamation = Phase::publishing;
        }
    }
    bool join_get(size_t slot) {
        auto& next = slots[slot];
        for (size_t i = 0; i < slots.size(); ++i) {
            auto& source = slots[i];
            if (i == slot || !source.active || source.borrowed ||
                source.plan.block != next.plan.block || source.plan.pages != next.plan.pages ||
                (sector_size != page && get_range(source.plan) != get_range(next.plan)))
                continue;
            // Match the exact sealed range, never a hash or a borrowed
            // value. Each request still verifies its own key and TTL.
            next.borrowed = true;
            next.next = source.next;
            source.next = uint8_t(slot);
            ++shared_gets;
            shared_get_pages += next.plan.pages;
            return true;
        }
        return false;
    }
    void submit_get(size_t i) {
#ifdef TOWER_QPAIR_CLOCK
        auto* target = slots[i].target;
        testing::AttachPoll attach(target && target->request ? &target->request->polls : nullptr);
#endif
        const auto& plan = slots[i].plan;
        const auto range = get_range(plan);
        if (range.bytes == plan.pages * page) {
            reader->submit(i, plan.block, plan.pages);
        } else {
            reader->submit_range(i, plan.block, plan.pages, range.skip, range.bytes);
            ++trimmed_gets;
            get_bytes_saved += plan.pages * page - range.bytes;
        }
        ++submitted;
    }
    bool finish_get(Slot& s, const PageViews& pages, View data, size_t skip) {
        if (s.target && s.target->request)
            s.target->request->data_done = clock.now();
        if (s.trace)
            s.trace->storage_ns =
                std::chrono::duration_cast<std::chrono::nanoseconds>(clock.now() - s.issued).count();
        // Partial transfers never become cache pages. Each matching
        // reader may refer to a different record within the same sectors.
        std::optional<Engine::ReadPlan> retry;
        if (pages[0].empty()) {
            auto record = data.substr(position(s.plan.address) % page - skip);
            retry = complete(s.plan, s.key, s.now, pages, s.target, s.resp3, s.trace, {}, record);
        } else {
            retry = complete(s.plan, s.key, s.now, pages, s.target, s.resp3, s.trace,
                             s.borrowed ? View{} : data);
        }
        if (retry)
            s.plan = *retry;
        return !retry;
    }
    void poll_reads() {
        reader->poll_reads();
        if (mget && mget->reading())
            mget->poll(db, device, *reader, multi);
        if (probing && !probing->ready)
            poll_probe();
        if (copy_pending) {
            poll_copy();
            if (!copy_pending && slice_watch)
                maintenance_slice.loaded();
            if (!copy_pending && reclaim_trace)
                reclaim_trace->loaded = clock.point();
        }
        consume_gets();
    }
    void consume_gets() {
        static_assert(AsyncReader::limit <= 64);
        uint64_t retry = 0;
        for (size_t i = 0; i < slots.size(); ++i) {
            auto& s = slots[i];
            if (!s.active || s.borrowed)
                continue;
            bool done = reader->consume(i, [&](View data) {
                const auto range = get_range(s.plan);
                if (data.size() != range.bytes)
                    throw std::runtime_error("invalid DMA read size");
                PageViews pages{};
                if (data.size() == s.plan.pages * page)
                    for (size_t n = 0; n < s.plan.pages; ++n)
                        pages[n] = data.substr(n * page, page);
                if (!finish_get(s, pages, data, range.skip))
                    retry |= uint64_t{1} << i;
                // All views still belong to this consume() call. Cache
                // installation is per transfer, reply encoding per GET.
                for (auto next = s.next; next != AsyncReader::limit;) {
                    const auto id = next;
                    auto& follower = slots[id];
                    next = follower.next;
                    if (finish_get(follower, pages, data, range.skip)) {
                        follower = {};
                        --pending;
                    } else {
                        retry |= uint64_t{1} << id;
                    }
                }
            });
            if (!done || (retry & (uint64_t{1} << i)))
                continue;
            s = {};
            if (!--pending) {
                read_batch = 0;
                batch_published = false;
            }
        }
        // consume() has released every DMA view. A follower retains its
        // own logical slot. Give each retry one submission per poll and
        // preserve the original TTL decision time and queue accounting.
        while (retry) {
            const auto i = std::countr_zero(retry);
            retry &= retry - 1;
            auto& s = slots[i];
            s.borrowed = false;
            s.next = AsyncReader::limit;
            submit_get(i);
        }
    }
    void drain() {
        WorkProfile::Scope draining((pending || publishing()) ? db.work : nullptr, WorkProfile::drain);
        while (pending || publishing())
            progress();
    }

    void maintain(Time now, bool allow_append = false) {
        Time start;
        if (profile)
            start = clock.now();
        drain();
        WorkProfile::Scope slice(db.work, WorkProfile::maintenance);
        maintenance_due = false;
        if (device.read_only()) {
            // Service the controller and expire entries only in memory.
            // Never start an asynchronous tombstone or cleaner publication.
            const auto wall = clock.wall_ms();
            db.maintain(wall, db.expiry_budget ? Engine::Bank::region : 32);
            tick = clock.now() + Ms(db.expiry_pending(wall) ? 0 : 10);
            return;
        }
        // Inline work in issue() must leave the writer for its caller. The
        // next socket pass owns the deadline and starts the async window.
        if (!allow_append && expiry != Phase::off) {
            tick = clock.now();
            return;
        }
        if (now >= tick)
            tick = clock.now() + Ms(10);
        size_t steps = db.copying() ? 8 : 32;
        if (db.expiry_budget && !db.copying() && !db.needs_cleaning())
            steps = Engine::Bank::region;
        if (work_budgets && (db.copying() || db.needs_cleaning()))
            steps = 4;
        // Measure the maintenance slice separately from any preceding drain.
        Time begin;
        bool copying = false;
        size_t cleaned = 0;
        if (requests) {
            copying = db.copying() || db.needs_cleaning();
            cleaned = db.cleaned;
            begin = clock.now();
        }
        // Yield at most one slice between cleaner publications. Never
        // change the index with a source window or publication in flight.
        // An expiry continuation can move tick forward to now. Service
        // due TTL work without spending a cleaner turn on that alone.
        // Once the cleaner is eligible, the ordinary alternation resumes.
        const bool paced = allow_append && (page_pace || reclaim_duty) && wait_for_growth(now);
        if (allow_append && (!cleaner_turn || paced) && db.can_sweep_during_reclaim() &&
            db.expiry_pending(clock.wall_ms())) {
            auto wall = clock.wall_ms();
            ++expiry_interleaves;
            cleaner_turn = true;
            if (expiry != Phase::off)
                start_expiry(wall);
            else {
                db.maintenance(wall, Engine::Bank::region, nullptr, nullptr);
                if (db.expiry_pending(wall))
                    tick = clock.now();
            }
        } else if (reclamation != Phase::off && (db.copying() || db.needs_cleaning())) {
            // Inline maintenance in issue() must leave the writer available.
            if (allow_append && (!paced || db.expiry_pending(clock.wall_ms()))) {
                cleaner_turn = false;
                extra_slices = 0;
                start_reclaim();
            }
        } else if (expiry != Phase::off) {
            cleaner_turn = false;
            start_expiry(clock.wall_ms());
        } else if (reclamation == Phase::off && copy) {
            service_copy(clock.wall_ms(), steps, allow_append);
        } else {
            cleaner_turn = false;
            const auto wall = clock.wall_ms();
            db.maintain(wall, steps);
            // The first pass is timer driven. Continue due work on later
            // socket passes, keeping the usual publication and read gates.
            if (db.expiry_pending(wall))
                tick = clock.now();
        }
        if (durable && !reclaiming() && !expiring())
            db.commit();
        if (requests)
            requests->maintenance(begin, clock.now(), copying, db.cleaned != cleaned, trace_owner);
        if (profile)
            timing.maintenance.add(clock.now() - start);
    }

  public:
    ReactorTiming timing;
    RequestLog* requests = nullptr;
    OwnerWatch* slice_watch = nullptr;
    size_t trace_owner = 0;
    size_t cached_gets = 0, unplanned_gets = 0, cached_expiry_sources = 0;
    size_t trimmed_gets = 0, get_bytes_saved = 0;
    void enable_sector_gets() {
        if (!reader || !reader->sector_bytes() || page % reader->sector_bytes())
            throw std::invalid_argument("sector GETs require asynchronous sector reads");
        sector_size = reader->sector_bytes();
    }
    size_t get_sector_bytes() const { return sector_size; }
    size_t shared_gets = 0, shared_get_pages = 0;
    size_t extra_get_polls = 0, useful_get_polls = 0, extra_get_completions = 0;
    // One optional check before servicing sockets or waking Seastar waiters.
    // Poll the shared queue pair, but leave the writer, probes, maintenance
    // and MGET on the ordinary turn. Never refill a budget or resume a queue
    // here. Count logical GETs, including detached and shared readers.
    bool poll_gets_before_service() {
        if (!pending)
            return false;
        WorkProfile::Scope poll(db.work, WorkProfile::progress);
        ++extra_get_polls;
        const auto before = pending;
        reader->poll_reads();
        consume_gets();
        if (before == pending)
            return false;
        ++useful_get_polls;
        extra_get_completions += before - pending;
        return true;
    }
    void enable_shared_gets() {
        if (!reader)
            throw std::invalid_argument("shared GETs require asynchronous reads");
        share_gets = true;
    }
    size_t submitted = 0, peak = 0, full = 0, storage_refusals = 0, key_limit_refusals = 0;
    size_t probe_reads = 0, ttl_probe_reads = 0, gets_during_probe = 0;
    size_t early_probe_reads = 0, early_probe_cached = 0;
    size_t reclaim_probe_reads = 0, reclaim_probe_ready = 0;
    size_t reclaim_sets = 0, reclaim_set_probes = 0;
    void enable_join_reclaim_set() {
        if (!coalesce_reclaim || !work_budgets || !async_probes)
            throw std::invalid_argument("joining SETs requires combined cleanup, probes and work budgets");
        join_reclaim_set = true;
    }
    size_t overlap_publications = 0, overlap_readers = 0;
    // One reason per rejected scan. A prefix includes at least one
    // verified follower before the first unchecked follower.
    size_t overlap_unchecked = 0, overlap_checked_prefix = 0, overlap_conflicts = 0;
    size_t copy_reads = 0, copy_peak = 0, copy_changed = 0, copy_yields = 0;
    size_t append_batches = 0, append_extents = 0, append_peak = 0, gets_during_append = 0;
    size_t expiry_interleaves = 0, expiry_reads = 0, expiry_commits = 0;
    size_t gets_during_expiry_reads = 0, gets_during_expiry_commit = 0;
    bool expiring() const { return expiry == Phase::reading || expiry == Phase::publishing; }
    size_t reclaim_commits = 0, reclaim_extents = 0, reclaim_extra_slices = 0;
    uint64_t extra_runs = 0, extra_ns = 0, extra_max_ns = 0, extra_ge_250us = 0;
    size_t reclaim_writes = 0, paced_groups = 0, resumed_gets = 0;
    size_t reclaim_reads_saved = 0, wide_commits = 0;
    size_t page_extended_commits = 0, page_extra_extents = 0;
    uint64_t reclaim_read_pages = 0, reclaim_reused_pages = 0;
    void enable_reclaim_reuse() {
        if (reclamation != Phase::idle || copy->ahead)
            throw std::invalid_argument("reusing source pages requires idle async reclamation");
        copy->ahead.emplace(AsyncCommit::wide_extents * Engine::relocation_reserve * page);
    }
    size_t reclaim_yields = 0;
    void enable_yield_reclaim() {
        if (reclamation == Phase::off || !work_budgets || (group_limit > 1 && !pace_groups))
            throw std::invalid_argument("yielding reclamation requires budgeted cleanup and paced groups");
        yield_reclaim = true;
    }
    void enable_wide_reclaim() {
        if (reclaim_by_page || !coalesce_reclaim)
            throw std::invalid_argument("wide reclamation requires combined relocation writes");
        wide_reclaim = true;
    }
    void enable_reclaim_by_page() {
        if (wide_reclaim || !coalesce_reclaim)
            throw std::invalid_argument("page-limited reclamation requires combined writes and a normal read window");
        reclaim_by_page = true;
    }
    size_t reclaim_growth_slices = 0, reclaim_timer_slices = 0, reclaim_pressure_slices = 0;
#ifdef TOWER_CLEANER_SLOTS
    testing::CleanerSlot cleaner_slot;
    OwnerWatch::Reservation reservation;
#endif
    std::optional<ReclaimFeedback> feedback;
    size_t reclaim_read_pauses = 0;
    uint64_t reclaim_read_pause_ns = 0;
    void enable_coalesced_reclaim_reads() {
        if (reclamation == Phase::off)
            throw std::invalid_argument("combined source reads require async reclamation");
        coalesce_reclaim_reads = true;
    }
    size_t before_clean_gets = 0, queued_commit_gets = 0;
    size_t queued_probe_gets = 0, queued_probe_reads = 0;
    size_t probe_scan_gets = 0, probe_scan_checks = 0;
    size_t independent_gets = 0, independent_checks = 0;
    size_t maintenance_gets = 0, maintenance_checks = 0;
    size_t group_probe_reads = 0, group_probe_cached = 0, group_probe_joins = 0;
    size_t deferred_follower_probes = 0;
    AsyncMget::Stats multi;
    void enable_async_mget() {
        if (!yield_reads || !reader || !writer || slots.size() < 2)
            throw std::invalid_argument("async MGET requires yielding reads and durable overlap");
        async_mget = true;
    }
    void enable_publish_during_gets() {
        if (!db.ring || !async_probes || !work_budgets)
            throw std::invalid_argument("overlapping publication requires ring, async probes and work budgets");
        publish_during_gets = true;
    }
    void enable_reclaim_probes() {
        if (reclamation == Phase::off || !async_probes || !work_budgets)
            throw std::invalid_argument("reclaim probes require async reclamation, probes and work budgets");
        reclaim_probes = true;
    }
    void enable_early_probes() {
        if (!async_probes || !work_budgets)
            throw std::invalid_argument("early probes require asynchronous probes and work budgets");
        early_probes = true;
    }
    void enable_group_probes(bool defer_unchecked = false) {
#ifdef TOWER_TURN_CLOCK
        // Followers in this mode can be issued before their join decision.
        throw std::invalid_argument("queue clock requires serial follower probes");
#endif
        if (!async_probes || group_limit < 2 || slots.size() < 3)
            throw std::invalid_argument("group probes require asynchronous probes, SET groups and depth >= 3");
        if (defer_unchecked && !db.ring)
            throw std::invalid_argument("deferred follower probes require a ring");
        group_probes = true;
        defer_follower_probes = defer_unchecked;
    }
    void enable_async_ttl_sets(bool probes, bool reclaim) {
        if ((probes && !async_probes) || (reclaim && reclamation == Phase::off))
            throw std::invalid_argument("TTL SET requested an inactive async path");
        ttl_probes = probes;
        ttl_reclaim = reclaim;
    }
    void enable_scaled_reclaim() {
        if (reclamation == Phase::off || (group_limit > 1 && !pace_groups))
            throw std::invalid_argument("scaled reclamation requires async reclamation and paced groups");
        scale_reclaim = true;
    }
    void set_reclaim_duty(size_t pct) {
        if (reclamation != Phase::idle || page_pace || reclaim_pause.count() || !pct || pct > 99)
            throw std::invalid_argument("cleaner duty requires idle async reclamation and 1 to 99 percent");
        reclaim_duty = pct;
    }
    void enable_page_pacing(size_t idle_ms = 0, size_t read_duty = 0, bool use_feedback = false) {
        if (reclamation != Phase::idle || page_pace || reclaim_pause.count() || reclaim_duty ||
            idle_ms > 1000 || read_duty > 99 || (read_duty && !idle_ms))
            throw std::invalid_argument("invalid async reclamation page pacing");
        page_pace.emplace();
        if (use_feedback)
            feedback.emplace();
        reclaim_idle = Ms(idle_ms);
        reclaim_read_duty = read_duty;
        if (idle_ms) {
            paced_logical = db.logical_bytes;
            reclaim_after = clock.now() + reclaim_idle;
        }
    }
    void set_reclaim_pause(size_t us) {
        if (reclamation == Phase::off || page_pace || reclaim_duty || !us || us > 10000)
            throw std::invalid_argument("reclamation pause requires async reclamation and 1 to 10000 us");
        reclaim_pause = std::chrono::microseconds(us);
    }
    void enable_resume_gets(ResumeGets policy) {
        if (reclamation == Phase::off || !work_budgets)
            throw std::invalid_argument("resuming queued GETs requires async reclamation and budgets");
        if (resume_during_probe(policy) && !async_probes)
            throw std::invalid_argument("resuming during verification requires asynchronous probes");
        resume_gets = policy;
    }
    static constexpr unsigned early_limit = 4;
    size_t reclaim_early_slices = 0, reclaim_limit_hits = 0, reclaim_scaled_slices = 0;
    size_t gets_during_reclaim = 0, completed_during_reclaim = 0, reclaim_inline_gets = 0;
    bool reclaiming() const {
        return reclamation == Phase::reading || reclamation == Phase::publishing;
    }
    bool shadow_pending() const { return appending; }
    size_t copy_inflight() const { return copy_pending; }
    size_t commits = 0, overlapped = 0, completed_during_commit = 0, deferred = 0;
    size_t queued = 0, queue_peak = 0;
    size_t data_writes = 0, data_pages = 0, completed_during_data = 0;
    size_t read_yields = 0, maintenance_yields = 0;
    size_t read_budget_stops = 0, group_budget_stops = 0;
    size_t shared_commits = 0, joined_sets = 0, largest_group = 0;
    size_t group_extents = 0, group_commands = 0;
    size_t mset_commits = 0, mset_extents = 0, mset_commands = 0, mset_pages = 0;
    size_t waiting() const { return queue.size(); }
    bool publishing() const { return writing || probing || mget || appending || reclaiming() || expiring(); }
    // A SET's final flush can immediately start cleaner reads. Another
    // publication may even stage changes before the server samples us.
    // Hide only the unfinished group's effects, never an earlier ACK.
    std::pair<size_t, uint64_t> visible_counts() const {
        if (writing || reclamation == Phase::publishing || expiry == Phase::publishing)
            return {db.prior_keys, db.prior_logical};
        return {db.size(), db.logical_bytes};
    }
    std::unique_ptr<repl::ReactorReplState> repl_state_;
    bool batch_turn_durable_ = false;

    bool repl_fence_ok(uint64_t wall_ms, bool is_read) {
        if (repl_state_->replica.role() == repl::ReplicaRole::primary &&
            repl_state_->replica.lease_active(wall_ms)) {
            if (is_read)
                repl_state_->replica.note_lease_read();
            return true;
        }
        if (is_read) {
            ++repl_state_->lease_read_rejects;
            repl_state_->replica.note_lease_read_rejection();
        }
        return false;
    }

    void send_repl_frame(uint32_t partition_id, View encoded) {
        if (repl_state_ && repl_state_->on_send) {
            repl_state_->on_send(partition_id, encoded);
            ++repl_state_->batches_sent;
        }
    }

    bool target_has_pending_repl(const ReplyTarget* target) const noexcept {
        if (!repl_state_ || !target)
            return false;
        for (const auto& p : repl_state_->pending_replies)
            if (p.target == target)
                return true;
        for (const auto& w : repl_state_->turn_durable_waiters)
            if (w.target == target)
                return true;
        for (const auto& w : repl_state_->turn_periodic_waiters)
            if (w.target == target)
                return true;
        return false;
    }

    void flush_repl_replies() {
        if (!repl_state_ || repl_state_->pending_replies.empty())
            return;
        auto& q = repl_state_->pending_replies;
        for (auto it = q.begin(); it != q.end();) {
            if (repl_state_->quorum.is_committed(it->epoch, it->lsn, it->tier)) {
                repl_state_->untrack_pending_keys(it->keys);
                auto* t = it->target;
                std::string rep = std::move(it->reply);
                it = q.erase(it);
                if (t) {
                    t->append(std::move(rep));
                    if (!target_has_pending_repl(t))
                        t->awaiting_reply = false;
                    if (t->request)
                        t->request->ready = clock.now();
                }
            } else {
                ++it;
            }
        }
    }

    void fail_repl_replies(View err) {
        if (!repl_state_)
            return;
        repl_state_->inflight_key_refs.clear();
        repl_state_->turn_durable_mutations.clear();
        for (auto& w : repl_state_->turn_durable_waiters) {
            if (w.target) {
                w.target->awaiting_reply = false;
                w.target->append(std::string(err));
            }
        }
        repl_state_->turn_durable_waiters.clear();
        repl_state_->turn_periodic_mutations.clear();
        for (auto& w : repl_state_->turn_periodic_waiters) {
            if (w.target) {
                w.target->awaiting_reply = false;
                w.target->append(std::string(err));
            }
        }
        repl_state_->turn_periodic_waiters.clear();
        repl_state_->turn_async_mutations.clear();
        while (!repl_state_->pending_replies.empty()) {
            auto p = std::move(repl_state_->pending_replies.front());
            repl_state_->pending_replies.pop_front();
            if (p.target) {
                p.target->awaiting_reply = false;
                p.target->append(std::string(err));
            }
        }
    }

  public:
    void enable_replication(const repl::ReactorReplConfig& cfg, repl::ReplSendFn send = {}) {
        if (!cfg.enabled) {
            fail_repl_replies("-TRYAGAIN replication disabled\r\n");
            repl_state_.reset();
            return;
        }
        if (!db.ring)
            throw std::invalid_argument("reactor replication requires ring layout");
        if (publishing() || pending || !queue.empty())
            throw std::logic_error("cannot enable replication while reactor is busy");
        repl_state_ =
            std::make_unique<repl::ReactorReplState>(db, cfg, clock.wall_ms(), std::move(send));
    }
    void set_repl_send(repl::ReplSendFn send) {
        if (!repl_state_)
            throw std::logic_error("replication is not enabled");
        repl_state_->on_send = std::move(send);
    }
    bool repl_enabled() const noexcept { return repl_state_ != nullptr; }
    repl::PartitionReplica* repl_replica() noexcept {
        return repl_state_ ? &repl_state_->replica : nullptr;
    }
    const repl::PartitionReplica* repl_replica() const noexcept {
        return repl_state_ ? &repl_state_->replica : nullptr;
    }
    repl::ReactorReplStats repl_stats() const noexcept {
        return repl_state_ ? repl_state_->stats() : repl::ReactorReplStats{};
    }
    void enable_turn_durable_batch(bool on) noexcept { batch_turn_durable_ = on; }

    bool can_pipeline_write(const ReplyTarget& target) const noexcept {
        if (!batch_turn_durable_ || !repl_state_ || (db.pending_keys && !writer) || writing)
            return false;
        // Allow pipelining additional commands on the same connection only while
        // its earlier replies are still accumulating in the current turn batch
        // (capped at 64 so a single connection cannot starve others).
        if (repl_state_->turn_durable_waiters.size() + repl_state_->turn_periodic_waiters.size() >=
            64)
            return false;
        for (const auto& p : repl_state_->pending_replies)
            if (p.target == &target)
                return false;
        return true;
    }

    bool append_fifo_if_waiting(ReplyTarget& target, std::string& reply) {
        if (!target.awaiting_reply || !repl_state_)
            return false;
        for (auto it = repl_state_->turn_durable_waiters.rbegin();
             it != repl_state_->turn_durable_waiters.rend(); ++it) {
            if (it->target == &target) {
                repl_state_->turn_durable_waiters.push_back({&target, std::move(reply), {}});
                return true;
            }
        }
        for (auto it = repl_state_->turn_periodic_waiters.rbegin();
             it != repl_state_->turn_periodic_waiters.rend(); ++it) {
            if (it->target == &target) {
                repl_state_->turn_periodic_waiters.push_back({&target, std::move(reply), {}});
                return true;
            }
        }
        for (auto it = repl_state_->pending_replies.rbegin();
             it != repl_state_->pending_replies.rend(); ++it) {
            if (it->target == &target) {
                repl_state_->pending_replies.push_back(
                    {&target, it->epoch, it->lsn, it->tier, std::move(reply), {}});
                return true;
            }
        }
        return false;
    }

    void flush_turn_durable() {
        if (!repl_state_)
            return;
        if (!repl_state_->turn_async_mutations.empty()) {
            auto muts = std::move(repl_state_->turn_async_mutations);
            repl_state_->turn_async_mutations.clear();
            const uint64_t wall = repl_state_->turn_async_wall_ms
                                      ? repl_state_->turn_async_wall_ms
                                      : clock.wall_ms();
            auto [batch, encoded] = repl_state_->replica.record_staged_batch(
                std::move(muts), repl::ReplTier::async, wall, false);
            repl_state_->quorum.record_primary(batch.epoch, batch.lsn, batch.tier, false);
            send_repl_frame(batch.partition_id, encoded);
        }
        if (!repl_state_->turn_periodic_mutations.empty()) {
            auto muts = std::move(repl_state_->turn_periodic_mutations);
            repl_state_->turn_periodic_mutations.clear();
            auto waiters = std::move(repl_state_->turn_periodic_waiters);
            repl_state_->turn_periodic_waiters.clear();
            const uint64_t wall = repl_state_->turn_periodic_wall_ms
                                      ? repl_state_->turn_periodic_wall_ms
                                      : clock.wall_ms();
            auto [batch, encoded] = repl_state_->replica.record_staged_batch(
                std::move(muts), repl::ReplTier::periodic, wall, false);
            repl_state_->quorum.record_primary(batch.epoch, batch.lsn, batch.tier, false);
            if (repl_state_->quorum.is_committed(batch.epoch, batch.lsn, batch.tier)) {
                for (auto& w : waiters) {
                    repl_state_->untrack_pending_keys(w.keys);
                    if (w.target) {
                        w.target->append(std::move(w.reply));
                        if (!target_has_pending_repl(w.target))
                            w.target->awaiting_reply = false;
                        if (w.target->request)
                            w.target->request->ready = clock.now();
                    }
                }
                send_repl_frame(batch.partition_id, encoded);
            } else {
                for (auto& w : waiters) {
                    repl_state_->pending_replies.push_back(
                        {w.target, batch.epoch, batch.lsn, batch.tier, std::move(w.reply),
                         std::move(w.keys)});
                }
                send_repl_frame(batch.partition_id, encoded);
                flush_repl_replies();
            }
        }
        if (repl_state_->turn_durable_mutations.empty())
            return;
        if (writing)
            return;
        const bool async_pub =
            writer && db.begin_publication(*writer, AsyncCommit::Packing::separate, !pending);
        if (!async_pub)
            db.commit();
        const bool local_durable = !async_pub;
        auto muts = std::move(repl_state_->turn_durable_mutations);
        repl_state_->turn_durable_mutations.clear();
        auto waiters = std::move(repl_state_->turn_durable_waiters);
        repl_state_->turn_durable_waiters.clear();
        const uint64_t wall = repl_state_->turn_durable_wall_ms
                                  ? repl_state_->turn_durable_wall_ms
                                  : clock.wall_ms();
        auto [batch, encoded] = repl_state_->replica.record_staged_batch(
            std::move(muts), repl::ReplTier::durable, wall, local_durable);
        repl_state_->quorum.record_primary(batch.epoch, batch.lsn, batch.tier, local_durable);
        if (async_pub) {
            writing.emplace(nullptr, std::string{});
            writing->extents = db.staged.size();
            writing->repl_tracked = true;
            writing->repl_epoch = batch.epoch;
            writing->repl_lsn = batch.lsn;
            writing->repl_tier = batch.tier;
            writing->repl_members = 0;
            data_writes += db.staged.size();
            for (const auto& extent : db.staged)
                data_pages += extent.data.size() / page;
        }
        if (!async_pub && repl_state_->quorum.is_committed(batch.epoch, batch.lsn, batch.tier)) {
            for (auto& w : waiters) {
                repl_state_->untrack_pending_keys(w.keys);
                if (w.target) {
                    w.target->append(std::move(w.reply));
                    if (!target_has_pending_repl(w.target))
                        w.target->awaiting_reply = false;
                    if (w.target->request)
                        w.target->request->ready = clock.now();
                }
            }
            send_repl_frame(batch.partition_id, encoded);
        } else {
            for (auto& w : waiters) {
                repl_state_->pending_replies.push_back(
                    {w.target, batch.epoch, batch.lsn, batch.tier, std::move(w.reply),
                     std::move(w.keys)});
            }
            send_repl_frame(batch.partition_id, encoded);
            flush_repl_replies();
        }
    }

    // Drain in-flight turn writes, async commits, and cleaner copies before direct Engine import.
    void drain_for_live_import() {
        flush_turn_durable();
        drain();
        while (copy_pending)
            progress();
    }

    // Zero-hop backup apply on the owning reactor thread.
    repl::ApplyResult apply_repl_batch(View encoded_frame, bool defer_commit = false) {
        if (!repl_state_)
            return {repl::ApplyStatus::role_violation, std::nullopt, "replication not enabled"};
        flush_turn_durable();
        drain();
        while (copy_pending)
            progress();
        const auto prev_role = repl_state_->replica.role();
        const auto prev_epoch = repl_state_->replica.current_epoch();
        auto res = repl_state_->replica.apply_batch(encoded_frame, clock.wall_ms(), defer_commit);
        if (res.ok())
            ++repl_state_->batches_applied;
        else if (res.status == repl::ApplyStatus::stale_epoch)
            ++repl_state_->stale_epoch_rejects;
        if (repl_state_->replica.current_epoch() != prev_epoch ||
            (prev_role == repl::ReplicaRole::primary &&
             repl_state_->replica.role() == repl::ReplicaRole::backup)) {
            fail_repl_replies("-TRYAGAIN epoch changed\r\n");
        }
        if (repl_state_ && res.status == repl::ApplyStatus::ok &&
            res.ack && !res.ack->durable && !defer_commit && flush == Time::max()) {
            flush = clock.now() + interval;
        }
        return res;
    }
    repl::Ack flush_deferred_repl_backup() {
        return repl_state_->replica.flush_deferred_durable();
    }
    // Zero-hop ack ingestion on the owning reactor thread.
    bool on_repl_ack(const repl::Ack& ack) {
        if (!repl_state_ || ack.partition_id != repl_state_->replica.partition_id())
            return false;
        const uint64_t cur_epoch = repl_state_->replica.current_epoch();
        if (ack.epoch == 0 || ack.epoch != cur_epoch) {
            if (ack.epoch != 0 && ack.epoch < cur_epoch)
                ++repl_state_->stale_epoch_rejects;
            return false;
        }
        const bool accepted = repl_state_->quorum.record_ack(ack);
        if (accepted) {
            ++repl_state_->acks_received;
            flush_repl_replies();
        }
        return accepted;
    }
    void promote_repl_primary(uint64_t new_epoch, const std::vector<int>& isr) {
        if (!repl_state_)
            throw std::logic_error("replication is not enabled");
        const uint64_t prev_epoch = repl_state_->replica.current_epoch();
        repl_state_->replica.promote_primary(new_epoch, clock.wall_ms());
        repl_state_->quorum.set_isr(repl_state_->replica.node_id(), isr);
        if (new_epoch > prev_epoch)
            fail_repl_replies("-TRYAGAIN epoch changed\r\n");
        else
            flush_repl_replies();
    }
    void step_down_repl(uint64_t new_epoch) {
        if (!repl_state_)
            throw std::logic_error("replication is not enabled");
        repl_state_->replica.step_down(new_epoch);
        fail_repl_replies("-TRYAGAIN stepped down\r\n");
    }
    void renew_repl_lease(uint64_t anchor_ms) {
        if (!repl_state_)
            throw std::logic_error("replication is not enabled");
        repl_state_->replica.renew_lease(anchor_ms);
    }
    repl::ReplTailLog::Slice catchup_repl_tail(uint64_t after_lsn) {
        if (!repl_state_)
            return {repl::TailStatus::epoch_mismatch, 0, 0, {}};
        auto slice = repl_state_->replica.tail_log().tail_since(
            repl_state_->replica.current_epoch(), after_lsn);
        if (slice.status == repl::TailStatus::ok)
            ++repl_state_->delta_catchups;
        return slice;
    }

    BasicReactor(Device& io, Engine& engine, ReadProfile* timing, const ReactorOptions& opt,
                 Clock source = {})
        : BasicReactor(io, engine, timing, opt.mode, opt.flush_ms, opt.depth, opt.overlap,
                       opt.async_writes, source, opt.yield, opt.group, opt.budgets,
                       opt.async_checkpoint, opt.probes, opt.appends, opt.async_reclaim,
                       opt.coalesce, opt.pace, opt.async_expiry) {
        if (opt.repl && opt.repl->enabled)
            enable_replication(*opt.repl);
    }

    BasicReactor(Device& io, Engine& engine, ReadProfile* timing, View mode, size_t flush_ms,
                 size_t depth, bool overlap = false, bool async_writes = false, Clock source = {},
                 bool yield = false, SetGroup group = {}, bool budgets = false,
                 bool async_checkpoint = false, bool probes = false, bool appends = false,
                 bool async_reclaim = false, bool coalesce = false, bool pace = false,
                 bool async_expiry = false)
        : clock(source), device(io), db(engine), profile(timing), durable(mode == "durable"),
          async_data(async_writes), yield_reads(yield || budgets), work_budgets(budgets),
          async_probes(probes), async_appends(appends), coalesce_sets(group.coalesce),
          coalesce_mset(group.coalesce_mset),
          group_limit(group.limit), interval(flush_ms),
          flush(mode == "periodic" ? clock.now() + interval : Time::max()) {
        if (coalesce_mset && (!db.ring || !async_data))
            throw std::invalid_argument("MSET coalescing requires asynchronous ring writes");
        if (coalesce_sets && group_limit < 2)
            throw std::invalid_argument("coalescing requires SET groups");
        if (!group_limit || group_limit > max_sets || (group_limit > 1 && !async_data))
            throw std::invalid_argument("SET grouping requires async writes and a bound of 1 to 8");
        if (yield_reads && !overlap)
            throw std::invalid_argument("yielding reads requires read overlap");
        if (async_probes && !async_data)
            throw std::invalid_argument("asynchronous probes require asynchronous writes");
        if (async_data && !overlap)
            throw std::invalid_argument("async data requires read overlap");
        if (!depth || depth > AsyncReader::limit)
            throw std::invalid_argument("invalid read depth");
        if (async_appends && !async_checkpoint)
            throw std::invalid_argument("shadow writes require asynchronous checkpoint reads");
        if (db.ring && (async_checkpoint || !durable))
            throw std::invalid_argument("ring layout requires durable foreground publication");
        if (coalesce && !async_reclaim)
            throw std::invalid_argument("coalescing requires async reclamation");
        if (pace && (!async_reclaim || group_limit < 2))
            throw std::invalid_argument("group pacing requires async reclamation and SET groups");
        pace_groups = pace;
        coalesce_reclaim = coalesce;
        if (async_expiry) {
            if (!async_reclaim || !db.expiry_budget || db.expiry_budget > AsyncReader::copy_slots)
                throw std::invalid_argument("async expiry requires async reclamation and budget 1 to 8");
            expiry = Phase::idle;
        }
        if (async_reclaim) {
            if (!db.ring || !async_data)
                throw std::invalid_argument("async reclamation requires ring and async writes");
            reclamation = Phase::idle;
        }
        if (async_checkpoint || async_reclaim) {
            if (!async_data)
                throw std::invalid_argument("checkpoint reads require asynchronous writes");
            copy = std::make_unique<Engine::CopyBatch>();
        }
        if (depth > 1) {
            reader = io.async_reader(depth + (copy ? AsyncReader::copy_slots : 0));
            if (!reader)
                throw std::invalid_argument("async reads unavailable");
            slots.resize(depth);
        }
        if (overlap) {
            if (!durable || !reader || !(writer = io.async_commit(coalesce || coalesce_sets || coalesce_mset)))
                throw std::invalid_argument("async publication unavailable");
            db.track_mutations();
        }
    }
    void disconnect(ReplyTarget& target) {
        if (repl_state_) {
            for (auto& p : repl_state_->pending_replies)
                if (p.target == &target)
                    p.target = nullptr;
            for (auto& w : repl_state_->turn_durable_waiters)
                if (w.target == &target)
                    w.target = nullptr;
            for (auto& w : repl_state_->turn_periodic_waiters)
                if (w.target == &target)
                    w.target = nullptr;
        }
        if (mget_target == &target)
            mget_target = nullptr;
        if (probing && probing->target == &target)
            probing->target = nullptr;
        if (writing && writing->target == &target)
            writing->target = nullptr;
        for (size_t i = 0; i < members; ++i)
            if (followers[i] == &target)
                followers[i] = nullptr;
        for (auto& command : queue)
            if (command.target == &target)
                command.target = nullptr;
        for (auto& s : slots)
            if (s.target == &target)
                s.target = nullptr;
        target.awaiting_reply = false;
    }
    // A false return leaves the command unaccepted. The server sends BUSY.
    bool dispatch(ReplyTarget& target, Args& args, bool resp3, bool get, Query query = {}) {
        if (repl_state_ && !query) {
            if (get) {
                if (!repl_fence_ok(clock.wall_ms(), true)) {
                    target.append("-TRYAGAIN leader lease expired\r\n");
                    return true;
                }
            } else if (!args.empty()) {
                const std::string op = upper(args[0]);
                if (!repl::is_repl_bypass_command(op)) {
                    const bool is_read = repl::is_repl_read_command(op);
                    if (!repl_fence_ok(clock.wall_ms(), is_read)) {
                        target.append("-TRYAGAIN leader lease expired\r\n");
                        return true;
                    }
                }
            }
        }
        std::optional<ReadTrace> trace;
        if (profile && get)
            trace.emplace(ReadTrace{clock.now()});
        // The cleaner cannot start until this publication finishes. Permit
        // one read depth of independent arrivals during that wait, including
        // cache hits. Completion closes this window even if the budget remains.
        const bool before_clean = resume_gets >= ResumeGets::commit && maintenance_due && get &&
                                  writing && writing->extra_reads < slots.size();
        // The current array holds the maintenance gate anyway. Permit a
        // bounded set of unrelated reads even if its I/O crosses a tick.
        const bool during_mget = get && mget && mget->independent;
        bool pause = wait_for_reads(get, bool(query)) ||
                     (yield_reads && ((maintenance_due && !before_clean && !during_mget) ||
                                      (!publishing() && !queue.empty())));
        bool read = get || bool(query);
        bool spent = exhausted(read);
        if (pause || spent || publishing() || !queue.empty() || space_pressure(args)) {
            // Neither the current commit nor an earlier queued command may
            // change this key. Check before any cache or index access.
            if (!pause && !spent && get && (!mget || during_mget) && !expiry_blocks(args[1]) &&
                (!writing || db.unchanged(args[1])) &&
                (!probing || ((!probing->ready || reclaiming()) &&
                              probing->reads + probing->checks < slots.size() - 1 &&
                              args[1] != probing->args[1])) &&
                (queue.empty() || !queued_keys[hash_key(args[1]) % queued_keys.size()])) {
                if (mget)
                    ++multi.gets;
                if (writing)
                    ++overlapped;
                if (before_clean) {
                    ++writing->extra_reads;
                    ++before_clean_gets;
                }
            } else {
                if (queue.size() == limit)
                    return false;
                if (wait_for_copy(get))
                    ++copy_yields;
                if (pause && yield_reads)
                    ++read_yields;
                if (spent)
                    ++(read ? read_budget_stops : group_budget_stops);
                queue.push_back({&target, std::move(args), resp3, get, trace, std::move(query)});
                track(queue.back(), 1);
#ifdef TOWER_TURN_CLOCK
                if (!read && target.request) {
                    auto fallback = queue.size() > 1 ? turns.current :
                                    spent ? Turns::budget : Turns::other;
                    turns.enter(target.request->wait, clock.now(), queue.size(), waiting_on(fallback));
                }
#endif
                if (group_probes && probing)
                    offer_group_probes();
                target.awaiting_reply = true;
                ++queued;
                queue_peak = std::max(queue_peak, queue.size());
                if (writing && !writing->blocked) {
                    writing->blocked = true;
                    ++deferred;
                }
                if (queue.size() == 1 && !read) {
                    if (join_reclaim_set && reclamation == Phase::reading)
                        offer_cleanup_set();
                    else if (reclaim_probes && reclamation == Phase::publishing)
                        try_early_probe(true);
                    else if (early_probes)
                        try_early_probe();
                }
                return true;
            }
        }
        charge(read);
        if (query)
            target.append(query());
        else
            issue(target, args, resp3, get, trace);
        return true;
    }

  private:
    // While one probe, publication or maintenance slice owns the writer, never
    // move a mutation, cross a query or pass a complex command. The
    // pending group includes detached writers. The queue filter covers
    // even later mutations, so collisions can only postpone a read.
    size_t independent_offset(Search& w, size_t& inspected) {
        constexpr size_t window = 16;
        if (w.inspected == window - 1 || w.cursor >= queue.size())
            return 0;
        if (queue.front().query || (!queue.front().get && !simple_set(queue.front().args))) {
            w.inspected = window - 1;
            return 0;
        }
        while (w.inspected < window - 1 && w.cursor < queue.size()) {
            auto& candidate = queue[w.cursor];
            ++w.inspected;
            ++inspected;
            if (candidate.query || (!candidate.get && !simple_set(candidate.args))) {
                w.inspected = window - 1;
                return 0;
            }
            if (candidate.get && candidate.target) {
                const auto& key = candidate.args[1];
                // The leader has left the queue but is not yet in the
                // mutation filter. Checked followers remain in queued_keys.
                if ((!probing || key != probing->args[1]) &&
                    !queued_keys[hash_key(key) % queued_keys.size()] && db.unchanged(key))
                    return w.cursor;
            }
            ++w.cursor;
        }
        return 0;
    }
    bool resume_probe() const {
        return resume_during_probe(resume_gets) && probing && !maintenance_due &&
               !probing->leader_ready &&
               probing->reads + probing->checks + probing->resumed_inline < slots.size() - 1;
    }
    void resume() {
        // Bound each pass even when many cheap commands become eligible.
        for (size_t n = 0; n < 16 && !queue.empty(); ++n) {
            size_t offset = 0;
            if (publishing()) {
                if (probing) {
                    if (!resume_probe())
                        break;
                    if (!queue.front().get || queue.front().args[1] == probing->args[1]) {
                        if (resume_gets != ResumeGets::probe_scan || exhausted(true) ||
                            wait_for_reads(true, false))
                            break;
                        // The checked prefix contains only SETs. Removing a
                        // later GET preserves every follower's slot index.
                        offset = independent_offset(probing->search, probe_scan_checks);
                        if (!offset)
                            break;
                    }
                } else if (writing && resume_gets >= ResumeGets::queued) {
                    if (writing->extra_reads >= slots.size())
                        break;
                    if (!queue.front().get || !db.unchanged(queue.front().args[1])) {
                        if (resume_gets < ResumeGets::independent || exhausted(true) ||
                            wait_for_reads(true, false))
                            break;
                        offset = independent_offset(writing->search, independent_checks);
                        if (!offset)
                            break;
                    }
                } else {
                    if (resume_gets == ResumeGets::off || !(reclaiming() || expiring()))
                        break;
                    if (!queue.front().get || expiry_blocks(queue.front().args[1])) {
                        // Keep one scan and one depth of bypass credits across
                        // both source reads and publication, including misses.
                        if (resume_gets != ResumeGets::maintenance || background_reads >= slots.size() ||
                            exhausted(true) || wait_for_reads(true, false))
                            break;
                        offset = independent_offset(background_search, maintenance_checks);
                        if (!offset)
                            break;
                    }
                }
            }
            // Give the socket loop a turn before another engine command.
            auto& next = queue[offset];
            if (n && !next.get && !next.query)
                break;
            bool read = next.get || bool(next.query);
            if (wait_for_reads(next.get, bool(next.query))) {
                if (early_probes && !read)
                    try_early_probe();
                break;
            }
            if (exhausted(read)) {
                ++(read ? read_budget_stops : group_budget_stops);
                break;
            }
            charge(read);
            foreground_due = false;
            auto command = std::move(next);
            if (offset) {
                queue.erase(queue.begin() + offset);
                if (probing)
                    ++probe_scan_gets;
                else if (writing)
                    ++independent_gets;
                else {
                    ++background_reads;
                    ++maintenance_gets;
                }
            } else
                queue.pop_front();
            track(command, -1);
            if (command.target) {
                if (reclaiming())
                    ++resumed_gets;
                if (writing) {
                    // Share the depth allowance with independent arrivals.
                    ++writing->extra_reads;
                    ++overlapped;
                    ++queued_commit_gets;
                }
                command.target->awaiting_reply = false;
                if (command.query)
                    command.target->append(command.query());
                else if (probing) {
                    // No slot drain is possible here. issue() charges device
                    // reads to probing->reads. Bound inline replies as well.
                    issue(*command.target, command.args, command.resp3, true, command.trace);
                    ++queued_probe_gets;
                    if (command.target->awaiting_reply)
                        ++queued_probe_reads;
                    else
                        ++probing->resumed_inline;
                } else
                    issue(*command.target, command.args, command.resp3, command.get, command.trace);
            } else if (!command.get && !command.query) {
                // Accepted mutations survive a disconnect. Detach the reply
                // before the temporary target goes out of scope.
                ReplyTarget discarded;
                issue(discarded, command.args, command.resp3, false, {});
                disconnect(discarded);
            }
        }
    }
    uint64_t decision_time([[maybe_unused]] ReplyTarget& target) {
#ifdef TOWER_EXPIRY_WATCH
        if (target.request)
            return target.request->expiry.sample(clock);
#endif
        return clock.wall_ms();
    }
    void issue(ReplyTarget& target, Args& args, bool resp3, bool get,
               std::optional<ReadTrace> trace) {
        WorkProfile::Scope issuing(db.work, WorkProfile::command);
        if (target.request)
            target.request->issued = clock.now();
#ifdef TOWER_TURN_CLOCK
        if (!get && target.request)
            turns.leave(target.request->wait, target.request->issued);
#endif
        if (reader && get && !(repl_state_ && repl_state_->has_inflight_key(args[1]))) {
            if (repl_state_ && (repl_state_->replica.role() != repl::ReplicaRole::primary ||
                                !repl_state_->replica.lease_active(clock.wall_ms()))) {
                ++repl_state_->lease_read_rejects;
                repl_state_->replica.note_lease_read_rejection();
                target.append("-TRYAGAIN leader lease expired\r\n");
                return;
            }
            if (reclaiming())
                ++gets_during_reclaim;
            if (trace)
                trace->started = clock.now();
            auto now = decision_time(target);
            if (auto plan = db.plan_get(args[1])) {
                if (auto hit = device.cached_pages(plan->block, plan->pages)) {
                    ++cached_gets;
#ifdef TOWER_SCRATCH
                    if (target.request)
                        target.request->cached = true;
#endif
                    if (reclaiming())
                        ++reclaim_inline_gets;
                    plan = complete(*plan, args[1], now, *hit, &target, resp3, trace);
                    if (!plan)
                        return;
                }
                if (pending == slots.size()) {
                    WorkProfile::Scope waiting_slot(db.work, WorkProfile::drain);
                    ++full;
                    Time waiting;
                    if (trace)
                        waiting = clock.now();
                    do {
                        progress();
                    } while (pending == slots.size());
                    // Attribute only slot wait to queue time, keeping the
                    // preceding lookup in the execution interval.
                    if (trace) {
                        auto duration = clock.now() - waiting;
                        trace->started += duration;
                        timing.slot.add(duration);
                    }
                }
                auto i =
                    std::find_if(slots.begin(), slots.end(), [](auto& s) { return !s.active; }) -
                    slots.begin();
                auto& s = slots[i];
                s = {true, &target, resp3, false, AsyncReader::limit, *plan, std::move(args[1]), now, trace, {}};
                if (trace)
                    s.issued = clock.now();
                if (!share_gets || !pending || !join_get(i)) {
#ifdef TOWER_READ_CLOCK
                    testing::AttachRead arm(target.request ? &target.request->read : nullptr,
                                            target.request ? target.request->owner : 0);
#endif
                    submit_get(i);
                }
                if (target.request)
                    target.request->submitted = clock.now();
                target.awaiting_reply = true;
                if (mget)
                    --mget->independent;
                if (probing) {
                    ++probing->reads;
                    ++gets_during_probe;
                }
                if (copy_pending || appending || reclaiming() || expiring())
                    ++reads_since_copy;
                if (appending)
                    ++gets_during_append;
                if (yield_reads)
                    ++read_batch;
                peak = std::max(peak, ++pending);
                return;
            }
            ++unplanned_gets;
            if (reclaiming())
                ++reclaim_inline_gets;
        }
        // Never allow writes, explicit commits, MGET or maintenance to
        // invalidate a planned read. Index misses and unsealed reads are safe.
        if (!get) {
            if (profile && pending) {
                auto start = clock.now();
                drain();
                timing.drain.add(clock.now() - start);
            } else
                drain();
            // Consecutive writers in one socket pass cannot starve expiry
            // or cleaning when an earlier publication crossed a deadline.
            if (maintenance_due)
                maintain(clock.now());
            // While the array owns this gate, every candidate remains
            // sealed. Index misses cannot hide unpublished in-memory bytes.
            if (repl_state_ && !args.empty()) {
                const std::string op = upper(args[0]);
                if (!repl::is_repl_bypass_command(op)) {
                    const bool is_read = repl::is_repl_read_command(op);
                    if (repl_state_->replica.role() != repl::ReplicaRole::primary ||
                        !repl_state_->replica.lease_active(clock.wall_ms())) {
                        if (is_read) {
                            ++repl_state_->lease_read_rejects;
                            repl_state_->replica.note_lease_read_rejection();
                        }
                        target.append("-TRYAGAIN leader lease expired\r\n");
                        return;
                    }
                }
            }
            if (async_mget && AsyncMget::valid(args) && !db.dirty && db.active.pending.empty() &&
                db.staged.empty()) {
                mget.emplace(std::move(args), clock.wall_ms(), resp3, slots.size(), sector_size);
                mget_target = &target;
                target.awaiting_reply = true;
                ++multi.commands;
                multi.paired += mget->with_ttl();
                step_mget();
                return;
            }
            if (async_probes && can_overwrite(args, ttl_probes)) {
                if (auto plan = db.plan_overwrite(args[1])) {
                    if (auto hit = device.cached_pages(plan->block, plan->pages)) {
                        auto checked = verify_key(*plan, args[1], *hit);
                        db.begin_command(true);
                        execute_ready(target, args, resp3, false, {}, checked);
                        return;
                    }
                    // drain() released all foreground slots. Reserve the last
                    // one and admit at most depth - 1 independent DMA reads.
                    start_probe(&target, args, *plan, 0);
                    return;
                }
            }
            if (writer && !db.collecting && !db.dirty)
                db.begin_command(async_data);
        }
        execute_ready(target, args, resp3, get, trace, {});
    }
    void execute_ready(ReplyTarget& target, Args& args, bool resp3, bool get,
                       std::optional<ReadTrace> trace, std::optional<uint64_t> verified,
                       size_t checked = 0) {
        uint64_t repl_wall = 0;
        bool repl_command_active = false;
        if (repl_state_) {
            repl_wall = clock.wall_ms();
            if (get) {
                if (repl_state_->replica.role() != repl::ReplicaRole::primary ||
                    !repl_state_->replica.lease_active(repl_wall)) {
                    ++repl_state_->lease_read_rejects;
                    repl_state_->replica.note_lease_read_rejection();
                    target.append("-TRYAGAIN leader lease expired\r\n");
                    if (target.request)
                        target.request->ready = clock.now();
                    reply_ready(trace);
                    return;
                }
            } else if (!args.empty()) {
                const std::string op_check = upper(args[0]);
                if (!repl::is_repl_bypass_command(op_check)) {
                    repl_command_active = !repl::is_repl_read_command(op_check);
                    if (repl_state_->replica.role() != repl::ReplicaRole::primary ||
                        !repl_state_->replica.lease_active(repl_wall)) {
                        if (!repl_command_active) {
                            ++repl_state_->lease_read_rejects;
                            repl_state_->replica.note_lease_read_rejection();
                        }
                        target.append("-TRYAGAIN leader lease expired\r\n");
                        if (target.request)
                            target.request->ready = clock.now();
                        reply_ready(trace);
                        return;
                    }
                }
            }
        }
        if (trace && !reader)
            trace->started = clock.now();
        Time started;
        if (profile && !get)
            started = clock.now();
        // A checkpoint can interleave writes to the other bank and even
        // abort mid-group. Check before staging the first record.
        const bool combine = coalesce_sets && !db.shadow;
        auto before = db.read_ns();
        std::string reply;
        try {
            if (verified && args.size() == 3 &&
                !(repl_state_ && repl::has_default_ttl(args[1], repl_state_->namespaces))) {
                db.put_checked({args[1], args[2]}, verified);
                reply = "+OK\r\n";
            } else {
                // Start the TTL when staging the SET, after any probe wait.
                // A deadline that now overflows follows the normal error path.
                const auto now = decision_time(target);
                if (auto deadline = verified ? timed_set_deadline(args, now) : std::nullopt) {
                    db.put_checked({args[1], args[2], *deadline}, verified);
                    reply = "+OK\r\n";
                } else
                    reply = execute(db, args, now, resp3,
                                    repl_state_ ? repl_state_->namespaces : nullptr);
#ifdef TOWER_EXPIRY_WATCH
                if (target.request) {
                    auto& d = target.request->expiry;
                    if (get)
                        d.kind = reply == (resp3 ? "_\r\n" : "$-1\r\n")
                                     ? testing::ExpiryDecision::inline_miss : testing::ExpiryDecision::inline_hit;
                    else if (reply == "+OK\r\n") {
                        if (auto deadline = timed_set_deadline(args, now)) {
                            d.deadline = *deadline;
                            d.kind = testing::ExpiryDecision::timed_set;
                        }
                    }
                }
#endif
            }
        } catch (const Full& failure) {
            ++storage_refusals;
            if (failure.limit == Full::Limit::keys)
                ++key_limit_refusals;
            if (target.request) {
                target.request->refused = true;
                target.request->free_pages = db.bank_pages() - db.pages();
                target.request->copying = db.copying();
            }
            reply = "-OOM storage capacity reached\r\n";
        }
        if (trace)
            trace->storage_ns = db.read_ns() - before;
        if (durable && !get) {
            std::vector<repl::ReplMutation> repl_mutations;
            if (repl_command_active)
                repl_mutations = repl::mutations_from_command(args, reply, repl_wall, db,
                                                              repl_state_->namespaces);
            if (group_limit > 1 && !queue.empty() && reply == "+OK\r\n" && simple_set(args))
                join_waiting_sets(checked, repl_command_active ? &repl_mutations : nullptr);
            // Each MSET is already a single atomic command. Preserve
            // that boundary even if another writer is waiting behind it.
            static_assert((max_arguments - 1) / 2 == AsyncCommit::multi_extents);
            const bool multi = async_data && args.size() >= 3 &&
                               (args[0].size() == 4 || args[0].size() == 6) &&
                               multi_key_stride(upper(args[0])) == 2;
            auto packing = AsyncCommit::Packing::separate;
            if (multi && coalesce_mset)
                packing = AsyncCommit::Packing::multi_set;
            else if (combine && members)
                packing = AsyncCommit::Packing::sets;
            if (repl_command_active && !repl_mutations.empty()) {
                const auto fallback = durable ? repl::ReplTier::durable : repl::ReplTier::periodic;
                const auto tier =
                    repl::strongest_repl_tier(repl_mutations, repl_state_->namespaces, fallback);
                const size_t group_members = members;
                std::array<ReplyTarget*, max_sets - 1> group_followers{};
                for (size_t i = 0; i < group_members; ++i) {
                    group_followers[i] = followers[i];
                    followers[i] = nullptr;
                }
                members = 0;
                const bool need_sync_commit = (tier == repl::ReplTier::durable) || db.pending_keys;
                if (batch_turn_durable_ && (!db.pending_keys || writer) && !writing) {
                    if (tier == repl::ReplTier::durable || (writer && db.pending_keys)) {
                        std::vector<std::string> mut_keys;
                        mut_keys.reserve(repl_mutations.size());
                        for (const auto& m : repl_mutations) {
                            mut_keys.push_back(m.key);
                            repl_state_->turn_durable_mutations.push_back(m);
                        }
                        repl_state_->track_pending_keys(mut_keys);
                        repl_state_->turn_durable_wall_ms = repl_wall;
                        target.awaiting_reply = true;
                        repl_state_->turn_durable_waiters.push_back(
                            {&target, std::move(reply), std::move(mut_keys)});
                        for (size_t i = 0; i < group_members; ++i) {
                            if (auto* f = group_followers[i]) {
                                f->awaiting_reply = true;
                                repl_state_->turn_durable_waiters.push_back({f, "+OK\r\n", {}});
                            }
                        }
                        if (profile)
                            timing.command.add(clock.now() - started);
                        if (repl_state_->turn_durable_waiters.size() >= 64)
                            flush_turn_durable();
                        return;
                    }
                    if (flush == Time::max())
                        flush = clock.now() + interval;
                    if (tier == repl::ReplTier::periodic) {
                        // Preserve strict per-connection FIFO if this connection already has
                        // an earlier durable write in turn_durable_waiters.
                        bool has_prior_durable = false;
                        if (target.awaiting_reply) {
                            for (const auto& w : repl_state_->turn_durable_waiters) {
                                if (w.target == &target) {
                                    has_prior_durable = true;
                                    break;
                                }
                            }
                        }
                        if (has_prior_durable) {
                            std::vector<std::string> mut_keys;
                            mut_keys.reserve(repl_mutations.size());
                            for (const auto& m : repl_mutations) {
                                mut_keys.push_back(m.key);
                                repl_state_->turn_durable_mutations.push_back(m);
                            }
                            repl_state_->track_pending_keys(mut_keys);
                            repl_state_->turn_durable_wall_ms = repl_wall;
                            repl_state_->turn_durable_waiters.push_back(
                                {&target, std::move(reply), std::move(mut_keys)});
                            if (profile)
                                timing.command.add(clock.now() - started);
                            if (repl_state_->turn_durable_waiters.size() >= 64)
                                flush_turn_durable();
                            return;
                        }
                        std::vector<std::string> mut_keys;
                        mut_keys.reserve(repl_mutations.size());
                        for (const auto& m : repl_mutations) {
                            mut_keys.push_back(m.key);
                            repl_state_->turn_periodic_mutations.push_back(m);
                        }
                        repl_state_->track_pending_keys(mut_keys);
                        repl_state_->turn_periodic_wall_ms = repl_wall;
                        target.awaiting_reply = true;
                        repl_state_->turn_periodic_waiters.push_back(
                            {&target, std::move(reply), std::move(mut_keys)});
                        for (size_t i = 0; i < group_members; ++i) {
                            if (auto* f = group_followers[i]) {
                                f->awaiting_reply = true;
                                repl_state_->turn_periodic_waiters.push_back({f, "+OK\r\n", {}});
                            }
                        }
                        if (profile)
                            timing.command.add(clock.now() - started);
                        if (repl_state_->turn_periodic_waiters.size() >= 64)
                            flush_turn_durable();
                        return;
                    }
                    // ReplTier::async: reply immediately (preserving FIFO if waiting), coalesce outbound TWRPB01 frame per turn.
                    for (const auto& m : repl_mutations)
                        repl_state_->turn_async_mutations.push_back(m);
                    repl_state_->turn_async_wall_ms = repl_wall;
                    if (!append_fifo_if_waiting(target, reply)) {
                        target.awaiting_reply = false;
                        target.append(std::move(reply));
                        if (target.request)
                            target.request->ready = clock.now();
                    }
                    for (size_t i = 0; i < group_members; ++i) {
                        if (auto* f = group_followers[i]) {
                            f->awaiting_reply = false;
                            f->append("+OK\r\n");
                            if (f->request)
                                f->request->ready = clock.now();
                        }
                    }
                    if (profile)
                        timing.command.add(clock.now() - started);
                    if (repl_state_->turn_async_mutations.size() >= 64)
                        flush_turn_durable();
                    return;
                }
                if (!repl_state_->turn_durable_mutations.empty() ||
                    !repl_state_->turn_periodic_mutations.empty() ||
                    !repl_state_->turn_async_mutations.empty())
                    flush_turn_durable();
                const bool async_pub =
                    need_sync_commit && writer && db.begin_publication(*writer, packing, !pending);
                if (need_sync_commit && !async_pub)
                    db.commit();
                if (!need_sync_commit && flush == Time::max())
                    flush = clock.now() + interval;
                const bool local_durable = need_sync_commit && !async_pub;
                auto [batch, encoded] = repl_state_->replica.record_staged_batch(
                    std::move(repl_mutations), tier, repl_wall, local_durable);
                repl_state_->quorum.record_primary(batch.epoch, batch.lsn, batch.tier, local_durable);
                if (async_pub) {
                    writing.emplace(nullptr, std::string{});
                    writing->multi_set = multi;
                    writing->extents = db.staged.size();
                    writing->repl_tracked = true;
                    writing->repl_epoch = batch.epoch;
                    writing->repl_lsn = batch.lsn;
                    writing->repl_tier = batch.tier;
                    writing->repl_members = group_members;
                    if (multi)
                        for (const auto& extent : db.staged)
                            writing->mset_pages += extent.data.size() / page;
                    if (target.request) {
                        target.request->submitted = clock.now();
                        if (!writer->writing_data())
                            target.request->data_done = target.request->submitted;
                    }
                    for (size_t i = 0; i < group_members; ++i) {
                        if (auto* f = group_followers[i]; f && f->request) {
                            f->request->submitted = clock.now();
                            if (!writer->writing_data())
                                f->request->data_done = f->request->submitted;
                        }
                    }
                    data_writes += db.staged.size();
                    for (const auto& extent : db.staged)
                        data_pages += extent.data.size() / page;
                }
                if (profile)
                    timing.command.add(clock.now() - started);
                if (batch.tier == repl::ReplTier::async ||
                    (!async_pub &&
                     repl_state_->quorum.is_committed(batch.epoch, batch.lsn, batch.tier))) {
                    target.awaiting_reply = false;
                    target.append(std::move(reply));
                    if (target.request)
                        target.request->ready = clock.now();
                    for (size_t i = 0; i < group_members; ++i) {
                        if (auto* f = group_followers[i]) {
                            f->awaiting_reply = false;
                            f->append("+OK\r\n");
                            if (f->request)
                                f->request->ready = clock.now();
                        }
                    }
                    send_repl_frame(batch.partition_id, encoded);
                } else {
                    target.awaiting_reply = true;
                    std::vector<std::string> mut_keys;
                    mut_keys.reserve(batch.mutations.size());
                    for (const auto& m : batch.mutations)
                        mut_keys.push_back(m.key);
                    repl_state_->track_pending_keys(mut_keys);
                    repl_state_->pending_replies.push_back(
                        {&target, batch.epoch, batch.lsn, batch.tier, std::move(reply),
                         std::move(mut_keys)});
                    for (size_t i = 0; i < group_members; ++i) {
                        if (auto* f = group_followers[i]) {
                            f->awaiting_reply = true;
                            repl_state_->pending_replies.push_back(
                                {f, batch.epoch, batch.lsn, batch.tier, "+OK\r\n", {}});
                        }
                    }
                    send_repl_frame(batch.partition_id, encoded);
                    flush_repl_replies();
                }
                return;
            }
            if (writer && db.begin_publication(*writer, packing, !pending)) {
                target.awaiting_reply = true;
                writing.emplace(&target, std::move(reply));
                writing->multi_set = multi;
                writing->extents = db.staged.size();
                if (multi)
                    for (const auto& extent : db.staged)
                        writing->mset_pages += extent.data.size() / page;
                each_writer([&](ReplyTarget& w) {
                    if (w.request) {
                        writing->traced = true;
                        w.request->submitted = clock.now();
                        if (!writer->writing_data())
                            w.request->data_done = w.request->submitted;
#ifdef TOWER_PUBLICATION_CUT
                        testing::publication_cut.check(*w.request);
#endif
                    }
                });
                if (profile)
                    timing.command.add(clock.now() - started);
                data_writes += db.staged.size();
                for (const auto& extent : db.staged)
                    data_pages += extent.data.size() / page;
                return;
            }
            db.commit();
        }
        if (profile && !get)
            timing.command.add(clock.now() - started);
        // Key-scoped read fencing: only fence reads and no-op writes (e.g. GET,
        // GETMETA, CAS :0, INCRLIMIT :0) when one of their referenced keys has an
        // in-flight uncommitted replicated write, so unrelated reads execute at
        // full speed without stalling behind concurrent writes.
        if (repl_state_ && !repl_state_->inflight_key_refs.empty() && !args.empty()) {
            const std::string op = upper(args[0]);
            if (get || !repl::is_repl_bypass_command(op)) {
                bool key_conflict = false;
                if (args.size() >= 2) {
                    const size_t stride = multi_key_stride(op);
                    if (stride > 0) {
                        for (size_t i = 1; i < args.size(); i += stride) {
                            if (repl_state_->has_inflight_key(args[i])) {
                                key_conflict = true;
                                break;
                            }
                        }
                    } else {
                        key_conflict = repl_state_->has_inflight_key(args[1]);
                    }
                }
                if (key_conflict) {
                    if (!repl_state_->turn_durable_mutations.empty() ||
                        !repl_state_->turn_periodic_mutations.empty())
                        flush_turn_durable();
                    if (const auto* barrier = repl_state_->find_key_barrier(args, op)) {
                        target.awaiting_reply = true;
                        repl_state_->pending_replies.push_back(
                            {&target, barrier->epoch, barrier->lsn, barrier->tier, std::move(reply),
                             {}});
                        flush_repl_replies();
                        return;
                    }
                }
            }
        }
        if (append_fifo_if_waiting(target, reply))
            return;
        target.append(std::move(reply));
        if (target.request)
            target.request->ready = clock.now();
        reply_ready(trace);
    }

  public:
    // Called even when sockets stay busy. Timers never depend on an idle poll.
    void advance() {
        flush_turn_durable();
#ifdef TOWER_TURN_CLOCK
        ++turns.turns;
#endif
        if (auto* trace = device.progress_trace.get(); trace && !trace->stats)
            trace->turn(ProgressTrace::now(), queue.size(), commits, reclaim_commits);
        if (work_budgets)
            left = {};
        bool was_appending = appending;
        bool was_background = reclaiming() || expiring();
        bool was_publishing = publishing() && !appending && !was_background;
        bool had_reads = pending != 0;
        {
            WorkProfile::Scope poll(db.work, WorkProfile::progress);
            progress();
        }
        auto now = clock.now();
        // Re-arm only after publication. A SET may have spent longer
        // than the quiet interval in the shared writer. Check again before
        // starting any automatic slice, including after an idle drain.
        if (reclaim_idle.count() && paced_logical != db.logical_bytes && !publishing()) {
            paced_logical = db.logical_bytes;
            reclaim_after = now + reclaim_idle;
        }
#ifdef TOWER_TURN_CLOCK
        if (!queue.empty())
            turns.mark(now, waiting_on(Turns::other));
#endif
        if (now >= flush) {
            drain();
            if (durable)
                db.commit();
            else
                db.periodic();
            if (repl_state_) {
                const uint64_t lsn = repl_state_->replica.last_lsn();
                const uint64_t epoch = repl_state_->replica.current_epoch();
                if (lsn > repl_state_->replica.durable_lsn()) {
                    repl_state_->replica.note_local_durable(epoch, lsn);
                    if (repl_state_->replica.role() == repl::ReplicaRole::primary)
                        repl_state_->quorum.record_primary(epoch, lsn, repl::ReplTier::periodic,
                                                           true);
                    flush_repl_replies();
                }
            }
            flush = clock.now() + interval;
        }
        // The shared writer gates mutation, publication and maintenance.
        // On shadow completion give queued work a turn before the next
        // window. An inline maintenance call from issue() stays synchronous.
        if (!was_background && !foreground_due && !copy_pending && !appending &&
            (!was_appending || queue.empty()) &&
            (maintenance_due || now >= tick || (copy && copy->count) ||
             db.copying() || db.needs_cleaning())) {
            // Draining a slow commit here would strand ready read replies
            // in their output buffers until the final flush.
            if (pacing() && defer_reclaim(now)) {
                maintenance_due = false;
            } else if (publishing() || (yield_reads && had_reads)) {
                if (yield_reads && had_reads && !maintenance_due)
                    ++maintenance_yields;
                maintenance_due = true;
            } else if (yield_reclaim && prefer_queued_set(now)) {
                // Preserve the ACK handoff pass. Recheck deadlines,
                // the queue head and headroom on the next poll before
                // spending the turn. Otherwise resume() runs below.
                maintenance_due = was_publishing;
                if (!was_publishing) {
                    reclaim_owed = true;
                    ++reclaim_yields;
                }
            } else {
#ifdef TOWER_TURN_CLOCK
                if (!queue.empty())
                    turns.mark(clock.now(), Turns::maintenance);
#endif
                maintain(now, true);
            }
        }
        if (reclaim_probes && reclamation == Phase::publishing && !queue.empty())
            try_early_probe(true);
        // Send the previous ACK before starting another queued mutation.
        // Yield one pass after draining the last read so a completed
        // reply can be sent before starting the next queued write.
        const bool normal_turn = !was_publishing &&
                                 !(yield_reads && (maintenance_due || (had_reads && !pending)));
        if (!queue.empty() &&
            (normal_turn || (resume_gets >= ResumeGets::queued && writing) || resume_probe()))
            resume();
#ifdef TOWER_TURN_CLOCK
        if (!queue.empty()) {
            auto fallback = was_publishing ? Turns::ack :
                            had_reads && !pending ? Turns::drained :
                            exhausted(queue.front().get || bool(queue.front().query)) ? Turns::budget :
                            Turns::next;
            turns.mark(clock.now(), waiting_on(fallback));
        }
#endif
    }
    int timeout_ms() const {
#ifdef TOWER_CLEANER_SLOTS
        if (cleaner_slot.waiting() && (db.copying() || db.needs_cleaning()))
            return 0;
#endif
        if (pending || publishing() || !queue.empty() || maintenance_due || (copy && copy->count))
            return 0;
        auto deadline = std::min(tick, flush);
        // A slice can end a lap just below the trigger. Include a new
        // automatic pass woken by the next append in the same time budget.
        if (db.copying() || (reclaim_duty && db.needs_cleaning())) {
            if (!pacing() || !defer_reclaim(clock.now()))
                return 0;
            deadline = std::min(deadline, reclaim_after);
        }
        return std::max<int>(0, std::chrono::ceil<Ms>(deadline - clock.now()).count());
    }
    void shutdown() {
        while (!queue.empty()) {
            left = {};
            drain();
            while (copy_pending)
                progress();
            resume();
        }
        drain();
        // Return DMA even if shutdown leaves an unpublished shadow bank.
        while (copy_pending)
            progress();
        db.commit();
        fail_repl_replies("-TRYAGAIN shutting down\r\n");
    }
};
using Reactor = BasicReactor<ReactorClock>;
} // namespace tower
