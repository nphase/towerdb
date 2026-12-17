// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <array>
#include <chrono>
#include <cstdint>
#include <ostream>
#include <vector>

namespace tower {
// Tracing is for isolated experiments. The two endpoints join on connection
// and sequence, never a key, payload, network address or synchronized clock.
struct RequestTrace {
    using Time = std::chrono::steady_clock::time_point;
    static constexpr size_t limit = 65536;
    size_t lane, sequence;
    bool get;
    Time admitted{}, issued{}, submitted{}, data_done{}, flush_done{}, descriptor_done{};
    Time ready{}, sent{};
};

class RequestLog {
    using Time = RequestTrace::Time;
    std::vector<RequestTrace> requests{RequestTrace::limit};
    struct Gap {
        Time start, end;
    };
    std::vector<Gap> gaps{RequestTrace::limit};
    struct Maintenance {
        Time start, end;
        bool copying, switched;
    };
    std::vector<Maintenance> slices{RequestTrace::limit};
    size_t serviced = 0;
    size_t count = 0, slow = 0;
    bool overflow = false;
    std::array<bool, 65> assigned{};

  public:
    bool claim(size_t lane) {
        if (!lane || lane >= assigned.size() || assigned[lane])
            return false;
        assigned[lane] = true;
        return true;
    }
    RequestTrace* start(size_t lane, size_t sequence, bool get, Time now) {
        if (count == requests.size()) {
            overflow = true;
            return nullptr;
        }
        auto& row = requests[count++];
        row = {lane, sequence, get, now};
        return &row;
    }
    // A socket poll may legitimately sleep for milliseconds when idle.
    // Count only time after returning and before entering the next poll.
    void gap(Time start, Time end) {
        if (!count || end - start < std::chrono::microseconds(250))
            return;
        if (slow == gaps.size())
            overflow = true;
        else
            gaps[slow++] = {start, end};
    }
    void maintenance(Time start, Time end, bool copying, bool switched) {
        if (!count)
            return;
        if (serviced == slices.size())
            overflow = true;
        else
            slices[serviced++] = {start, end, copying, switched};
    }
    void dump(std::ostream& out) const {
        auto ns = [](Time t) {
            return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
        };
        for (size_t i = 0; i < count; ++i) {
            auto& r = requests[i];
            out << "SERVER " << r.lane << ' ' << r.sequence << (r.get ? " GET" : " SET")
                << ' ' << ns(r.admitted) << ' ' << ns(r.issued) << ' ' << ns(r.submitted)
                << ' ' << ns(r.data_done) << ' ' << ns(r.flush_done) << ' ' << ns(r.descriptor_done)
                << ' ' << ns(r.ready) << ' ' << ns(r.sent) << '\n';
        }
        for (size_t i = 0; i < slow; ++i)
            out << "GAP " << ns(gaps[i].start) << ' ' << ns(gaps[i].end) << '\n';
        for (size_t i = 0; i < serviced; ++i) {
            auto& m = slices[i];
            out << "MAINT " << ns(m.start) << ' ' << ns(m.end) << ' ' << m.copying << ' '
                << m.switched << '\n';
        }
        out << "MAINT_END " << serviced << '\n';
        out << "TRACE_END " << count << ' ' << slow << ' ' << overflow << std::endl;
    }
};
} // namespace tower
