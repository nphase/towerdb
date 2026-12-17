// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "work_profile.hpp"
#include <array>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <ostream>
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
    Time ready{}, sent{};
    size_t origin = 0, owner = 0;
    Time posted{}, dequeued{}, released{}, received{};
    size_t free_pages = 0;
    bool refused = false, copying = false;
};

class RequestLog {
    using Time = RequestTrace::Time;
    const size_t owners;
    const bool cpu;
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
    std::atomic<size_t> count = 0, slow = 0, serviced = 0;
    std::array<std::atomic<bool>, 65> assigned{};

  public:
    explicit RequestLog(size_t shards = 1, bool measure_cpu = false, bool work = false,
                        bool capacity = false)
        : owners(shards), cpu(measure_cpu),
          requests(shards > 1 || capacity ? RequestTrace::group_limit : RequestTrace::limit),
          profiles(work ? shards : 0), details(work ? RequestTrace::limit : 0),
          slices(capacity ? 2 * RequestTrace::group_limit : RequestTrace::limit) {}
    WorkProfile* profile(size_t owner) {
        return profiles.empty() ? nullptr : &profiles.at(owner);
    }
    bool claim(size_t lane) {
        return lane && lane < assigned.size() && !assigned[lane].exchange(true);
    }
    // Reserve disjoint rows without reallocating. Inbox and promise handoffs
    // order writes within one row. Dump only after every producer has joined.
    RequestTrace* start(size_t lane, size_t sequence, bool get, Time now,
                        size_t origin = 0, size_t owner = 0) {
        auto slot = count.fetch_add(1, std::memory_order_relaxed);
        if (slot >= requests.size())
            return nullptr;
        auto& row = requests[slot];
        row = {lane, sequence, get, now};
        row.origin = origin;
        row.owner = owner;
        return &row;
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
        bool overflow = used != count || stalls != slow || work != serviced;
        if (owners > 1)
            out << "OWNERS " << owners << '\n';
        for (size_t i = 0; i < used; ++i) {
            auto& r = requests[i];
            out << "SERVER " << r.lane << ' ' << r.sequence
                << (r.get ? " GET" : r.refused ? " REFUSED" : " SET")
                << ' ' << ns(r.admitted) << ' ' << ns(r.issued) << ' ' << ns(r.submitted)
                << ' ' << ns(r.data_done) << ' ' << ns(r.flush_done) << ' ' << ns(r.descriptor_done)
                << ' ' << ns(r.ready) << ' ' << ns(r.sent) << '\n';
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
        out << "TRACE_END " << used << ' ' << stalls << ' ' << overflow << std::endl;
    }
};
} // namespace tower
