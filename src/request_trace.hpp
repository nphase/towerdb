// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "work_profile.hpp"
#ifdef TOWER_QPAIR_CLOCK
#include "qpair_clock.hpp"
#endif
#ifdef TOWER_TURN_CLOCK
#include "turn_clock.hpp"
#endif
#ifdef TOWER_READ_CLOCK
#include "read_clock.hpp"
#endif
#ifdef TOWER_EXPIRY_WATCH
#include "expiry_watch.hpp"
#endif
#ifdef TOWER_SCRATCH
#include "scratch.hpp"
#endif
#include <array>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <ostream>
#include <optional>
#include <span>
#include <stdexcept>
#include <vector>

namespace tower {
// Tracing is for isolated experiments. The two endpoints join on connection
// and sequence, never a key, payload, network address or synchronized clock.
struct RequestTrace {
    using Time = std::chrono::steady_clock::time_point;
    static constexpr size_t limit = 65536, group_limit = 262144;
    size_t lane, sequence;
    bool get;
    Time admitted{}, issued{}, submitted{}, data_done{}, flush_done{}, descriptor_done{};
    Time ready{}, sent{}, probe_start{}, probe_done{};
    size_t origin = 0, owner = 0;
    Time posted{}, dequeued{}, released{}, received{};
    size_t free_pages = 0;
    bool refused = false, copying = false;
#ifdef TOWER_QPAIR_CLOCK
    testing::ReadPoll polls{};
#endif
#ifdef TOWER_READ_CLOCK
    testing::ReadClock read{};
#endif
#ifdef TOWER_TURN_CLOCK
    testing::TurnClock::Sample wait{};
#endif
#ifdef TOWER_EXPIRY_WATCH
    testing::ExpiryDecision expiry{};
#endif
#ifdef TOWER_SCRATCH
    bool cached = false;
#endif
};

// One owner writes a complete row. Points are stamped only at transitions,
// never for an unsuccessful poll. Observed I/O intervals include other work
// on the same thread while the device request was outstanding.
struct ReclaimTrace {
    struct Point {
        RequestTrace::Time wall{};
        uint64_t cpu = 0;
    };
    size_t owner = 0, extra = 0, retired = 0, written = 0;
    uint64_t generation = 0;
    Point begin, submitted, loaded, drained, staged;
    std::array<Point, 4> data;
    size_t commands = 0;
    Point flushed, descriptor, done;
};

// One fixed-width row per completed traced request, readable after
// waitpid even when a benchmark terminates the server with SIGKILL.
struct RequestSample {
    uint64_t lane, sequence, op, origin, owner;
    uint64_t admitted, issued, submitted, data_done, flush_done, descriptor_done;
    uint64_t ready, sent, probe_start, probe_done, posted, dequeued, released, received;
#ifdef TOWER_QPAIR_CLOCK
    testing::ReadPoll polls{};
#endif
#ifdef TOWER_EXPIRY_WATCH
    testing::ExpiryDecision expiry{};
    uint64_t complete = 0;
#ifdef TOWER_TURN_CLOCK
    testing::TurnClock::Sample wait{};
#endif
#ifdef TOWER_READ_CLOCK
    testing::ReadClock read{};
#endif
#endif
};
#ifdef TOWER_QPAIR_CLOCK
static_assert(sizeof(RequestSample) == 27 * sizeof(uint64_t));
#elif defined(TOWER_READ_CLOCK)
static_assert(sizeof(RequestSample) == 33 * sizeof(uint64_t));
#elif defined(TOWER_TURN_CLOCK)
static_assert(sizeof(RequestSample) == 43 * sizeof(uint64_t));
#elif defined(TOWER_EXPIRY_WATCH)
static_assert(sizeof(RequestSample) == 25 * sizeof(uint64_t));
#else
static_assert(sizeof(RequestSample) == 19 * sizeof(uint64_t));
#endif

class RequestLog {
    using Time = RequestTrace::Time;
    const size_t owners;
    const bool cpu;
    std::span<RequestSample> recording;
    // The bounded live client has 20 ordered lanes. Select by each
    // connection's sequence, never by cross-owner admission order.
    static constexpr size_t live_lanes = 20;
    const std::optional<size_t> first_round;
    std::vector<RequestTrace> requests;
    struct Gap {
        Time start, end;
        size_t owner;
        uint64_t cpu_ns;
    };
    std::vector<Gap> gaps{RequestTrace::limit};
    std::vector<WorkProfile> profiles;
    std::vector<WorkProfile::Counters> details;
    struct Maintenance {
        Time start, end;
        bool copying, switched;
        size_t owner;
    };
    std::vector<Maintenance> slices;
    std::vector<ReclaimTrace> reclaims;
    std::atomic<size_t> reclaimed = 0;
    std::atomic<size_t> count = 0, slow = 0, serviced = 0;
    // Only the bounded binary recorder supports the split live client.
    static constexpr size_t split_lanes = 500;
    std::array<std::atomic<bool>, split_lanes + 1> assigned{};

  public:
    explicit RequestLog(size_t shards = 1, bool measure_cpu = false, bool work = false,
                        bool capacity = false, bool trace_reclaim = false,
                        std::span<RequestSample> samples = {}, std::optional<size_t> begin = {})
        : owners(shards), cpu(measure_cpu), recording(samples), first_round(begin),
          requests(!samples.empty() ? samples.size() :
                   shards > 1 || capacity ? RequestTrace::group_limit : RequestTrace::limit),
          profiles(work ? shards : 0), details(work ? RequestTrace::limit : 0),
          slices(capacity ? 2 * RequestTrace::group_limit : RequestTrace::limit),
          reclaims(trace_reclaim ? (capacity ? RequestTrace::group_limit : RequestTrace::limit) : 0) {
        if (first_round && (recording.empty() || recording.size() % live_lanes))
            throw std::invalid_argument("request window requires complete 20-lane rounds");
    }
    ReclaimTrace* reclaim(size_t owner, uint64_t generation, size_t extra) {
        if (reclaims.empty() || !count.load(std::memory_order_relaxed))
            return nullptr;
        auto slot = reclaimed.fetch_add(1, std::memory_order_relaxed);
        if (slot >= reclaims.size())
            return nullptr;
        auto& r = reclaims[slot];
        r.owner = owner;
        r.generation = generation;
        r.extra = extra;
        return &r;
    }
    WorkProfile* profile(size_t owner) {
        return profiles.empty() ? nullptr : &profiles.at(owner);
    }
    bool claim(size_t lane) {
        const size_t maximum = first_round ? live_lanes : recording.empty() ? 64 : split_lanes;
        return lane && lane <= maximum && !assigned[lane].exchange(true);
    }
    // Reserve disjoint rows without reallocating. Inbox and promise handoffs
    // order writes within one row. Dump only after every producer has joined.
    RequestTrace* start(size_t lane, size_t sequence, bool get, Time now,
                        size_t origin = 0, size_t owner = 0) {
        if (first_round && (sequence < *first_round || sequence - *first_round >= recording.size() / live_lanes))
            return nullptr;
        auto slot = count.fetch_add(1, std::memory_order_relaxed);
        if (slot >= requests.size())
            return nullptr;
        auto& row = requests[slot];
        row = {lane, sequence, get, now};
        row.origin = origin;
        row.owner = owner;
        return &row;
    }
    void sent(RequestTrace& r, Time now) {
        r.sent = now;
        if (recording.empty())
            return;
        // The socket has received the owning shard's result, and is the
        // final writer. Publication slot belongs to this request alone.
        auto ns = [](Time t) -> uint64_t {
            return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
        };
        auto op = r.get ? 1u : r.refused ? 3u : 2u;
#ifdef TOWER_SCRATCH
        // Only partial-cache trials need a tag to distinguish an extent
        // hit from an index miss or an unsealed read without a submission.
        if (r.get && r.cached && scratch::region.slot >= 70 && scratch::region.slot <= 73)
            op = 4;
#endif
        auto& sample = recording[&r - requests.data()];
        sample = {
            r.lane, r.sequence, op, r.origin, r.owner,
            ns(r.admitted), ns(r.issued), ns(r.submitted), ns(r.data_done), ns(r.flush_done),
            ns(r.descriptor_done), ns(r.ready), ns(r.sent), ns(r.probe_start), ns(r.probe_done),
            ns(r.posted), ns(r.dequeued), ns(r.released), ns(r.received)};
#ifdef TOWER_QPAIR_CLOCK
        sample.polls = r.polls;
#endif
#ifdef TOWER_EXPIRY_WATCH
        sample.expiry = r.expiry;
#ifdef TOWER_TURN_CLOCK
        sample.wait = r.wait;
#endif
#ifdef TOWER_READ_CLOCK
        sample.read = r.read;
#endif
        // A killed server can leave an incomplete row. The harness must
        // discard it even if some of the request timestamps are nonzero.
        std::atomic_ref<uint64_t>(sample.complete).store(1, std::memory_order_release);
#endif
    }
    // A socket poll may legitimately sleep for milliseconds when idle.
    // Count only time after returning and before entering the next poll.
    void gap(Time start, Time end, size_t owner = 0, uint64_t cpu_ns = 0) {
        if (!profiles.empty()) {
            if (!count.load(std::memory_order_relaxed)) {
                profiles[owner].running = false;
                return;
            }
            profiles[owner].end(start, end);
        }
        if (end - start < std::chrono::microseconds(250) || !count.load(std::memory_order_relaxed))
            return;
        auto i = slow.fetch_add(1, std::memory_order_relaxed);
        if (i < gaps.size()) {
            gaps[i] = {start, end, owner, cpu_ns};
            if (!profiles.empty())
                details[i] = profiles[owner].sample.ns;
        }
    }
    void maintenance(Time start, Time end, bool copying, bool switched, size_t owner = 0) {
        if (!count.load(std::memory_order_relaxed))
            return;
        auto i = serviced.fetch_add(1, std::memory_order_relaxed);
        if (i < slices.size())
            slices[i] = {start, end, copying, switched, owner};
    }
    void dump(std::ostream& out) const {
        auto ns = [](Time t) {
            return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
        };
        size_t used = std::min(requests.size(), count.load());
        size_t stalls = std::min(gaps.size(), slow.load());
        size_t work = std::min(slices.size(), serviced.load());
        size_t collected = std::min(reclaims.size(), reclaimed.load());
        bool overflow = used != count || stalls != slow || work != serviced || collected != reclaimed;
        if (owners > 1)
            out << "OWNERS " << owners << '\n';
        for (size_t i = 0; i < used; ++i) {
            auto& r = requests[i];
            out << "SERVER " << r.lane << ' ' << r.sequence
                << (r.get ? " GET" : r.refused ? " REFUSED" : " SET")
                << ' ' << ns(r.admitted) << ' ' << ns(r.issued) << ' ' << ns(r.submitted)
                << ' ' << ns(r.data_done) << ' ' << ns(r.flush_done) << ' ' << ns(r.descriptor_done)
                << ' ' << ns(r.ready) << ' ' << ns(r.sent) << '\n';
            if (r.probe_start != Time{})
                out << "OVERWRITE " << r.lane << ' ' << r.sequence << ' ' << ns(r.probe_start)
                    << ' ' << ns(r.probe_done) << '\n';
            if (r.refused)
                out << "FULL " << r.lane << ' ' << r.sequence << ' ' << r.free_pages << ' '
                    << r.copying << '\n';
            if (owners > 1)
                out << "ROUTE " << r.lane << ' ' << r.sequence << ' ' << r.origin << ' '
                    << r.owner << ' ' << ns(r.posted) << ' ' << ns(r.dequeued) << ' '
                    << ns(r.released) << ' ' << ns(r.received) << '\n';
        }
        for (size_t i = 0; i < stalls; ++i) {
            if (owners > 1)
                out << "OWNER_" << gaps[i].owner << ' ';
            out << "GAP " << ns(gaps[i].start) << ' ' << ns(gaps[i].end);
            if (cpu)
                out << ' ' << gaps[i].cpu_ns;
            out << '\n';
        }
        if (!profiles.empty()) {
            out << "WORK_FIELDS other sockets inbox progress command drain maintenance "
                   "source_probe shadow_probe shadow_append shadow_publish\n";
            for (size_t i = 0; i < stalls; ++i) {
                out << "WORK " << gaps[i].owner << ' ' << ns(gaps[i].start);
                for (auto v : details[i])
                    out << ' ' << v;
                out << '\n';
            }
            for (size_t i = 0; i < profiles.size(); ++i) {
                auto& t = profiles[i].total;
                out << "WORK_TOTAL " << i << ' ' << t.passes << ' ' << t.active_ns;
                for (auto v : t.ns)
                    out << ' ' << v;
                for (auto v : t.calls)
                    out << ' ' << v;
                out << '\n';
            }
            out << "WORK_END " << stalls << '\n';
        }
        if (cpu)
            out << "CPU_END " << stalls << '\n';
        for (size_t i = 0; i < work; ++i) {
            auto& m = slices[i];
            if (owners > 1)
                out << "OWNER_" << m.owner << ' ';
            out << "MAINT " << ns(m.start) << ' ' << ns(m.end) << ' ' << m.copying << ' '
                << m.switched << '\n';
        }
        out << "MAINT_END " << work << '\n';
        if (!reclaims.empty()) {
            auto point = [&](const ReclaimTrace::Point& p) {
                out << ' ' << ns(p.wall) << ' ' << p.cpu;
            };
            for (size_t i = 0; i < collected; ++i) {
                const auto& r = reclaims[i];
                out << "RECLAIM " << r.owner << ' ' << r.generation << ' ' << r.extra
                    << ' ' << r.retired << ' ' << r.written << ' ' << r.commands;
                point(r.begin);
                point(r.submitted);
                point(r.loaded);
                point(r.drained);
                point(r.staged);
                for (size_t j = 0; j < r.commands; ++j)
                    point(r.data[j]);
                point(r.flushed);
                point(r.descriptor);
                point(r.done);
                out << '\n';
            }
            out << "RECLAIM_END " << collected << '\n';
        }
        out << "TRACE_END " << used << ' ' << stalls << ' ' << overflow << std::endl;
    }
};
} // namespace tower
