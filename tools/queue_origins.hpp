// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "histogram.hpp"
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <ostream>
#include <sstream>
#include <stdexcept>
#include <vector>

namespace bench {

// The reporter visits completed requests in scheduled order. Keep the
// unbroken queue across windows, including periods with no GETs.
class QueueOrigins {
    static constexpr int64_t budget = 250000;
    struct Event {
        int64_t slot, due, ready, sent, finish;
        char op;
        int64_t service() const { return finish - ready; }
        friend std::ostream& operator<<(std::ostream& out, Event e) {
            return out << '[' << e.slot << ",\"" << e.op << "\"," << e.due << ',' << e.ready
                       << ',' << e.sent << ',' << e.finish << ']';
        }
    };
    struct Window {
        int64_t gets{}, sets{}, refused{}, blocked{}, late{}, replay_late{}, solo_late{};
        uint64_t wait{}, replay_wait{}, set_wait{};
        int64_t length{}, remaining{};
        Event first{}, largest{}, peak{};
        static void add_time(uint64_t& total, int64_t n) {
            if (n < 0 || UINT64_MAX - total < uint64_t(n))
                throw std::overflow_error("queue origin time overflow");
            total += n;
        }
    };
    struct Lane {
        Event first{}, largest{};
        int64_t finish{}, replay{}, length{};
        Window w{};
    };
    struct Summary {
        tower::Histogram actual, replay, solo;
    };
    std::unique_ptr<Summary> summary = std::make_unique<Summary>();
    int reported = 0;
    std::vector<Lane> lanes;
    struct FileCloser {
        void operator()(std::FILE* file) const { std::fclose(file); }
    };
    std::unique_ptr<std::FILE, FileCloser> output;

  public:
    QueueOrigins(const char* path, int clients)
        : lanes(clients), output(std::fopen(path, "wx")) {
        if (!output)
            throw std::runtime_error("cannot create queue origin file");
    }
    void add(int lane, int64_t slot, bool get, bool accepted, int64_t due, int64_t sent, int64_t finish) {
        auto& q = lanes.at(lane);
        auto& w = q.w;
        auto ready = std::max(q.finish, due);
        if (sent < ready || finish < sent || (get && !accepted))
            throw std::logic_error("unordered queue origin event");
        Event e{slot, due, ready, sent, finish, get ? 'G' : accepted ? 'S' : 'R'};
        const auto wait = ready - due;
        const auto remaining = std::max(due, q.replay) - due;
        if (get) {
            ++w.gets;
            summary->actual.add(finish - due);
            summary->replay.add(remaining + e.service());
            summary->solo.add(e.service());
            w.blocked += wait > 0;
            w.late += finish - due >= budget;
            w.replay_late += remaining + e.service() >= budget;
            w.solo_late += e.service() >= budget;
            Window::add_time(w.wait, wait);
            Window::add_time(w.replay_wait, remaining);
            if (q.first.op == 'S')
                Window::add_time(w.set_wait, wait);
            if (wait > w.peak.ready - w.peak.due) {
                w.peak = e;
                w.first = q.first;
                w.largest = q.largest;
                w.length = q.length;
                w.remaining = remaining;
            }
        } else {
            ++(accepted ? w.sets : w.refused);
        }
        // Change only the first exchange in each *observed* busy period.
        // Count its own GET at measured latency. For followers, preserve
        // all later service times, even if the replay empties sooner.
        if (!wait) {
            q.first = q.largest = e;
            q.length = 1;
            q.replay = due;
        } else {
            if (e.service() > q.largest.service())
                q.largest = e;
            ++q.length;
            q.replay = due + remaining + e.service();
        }
        q.finish = finish;
    }
    void report(int second) {
        if (second != ++reported)
            throw std::logic_error("out of order queue origin window");
        std::ostringstream out;
        for (size_t i = 0; i < lanes.size(); ++i) {
            auto& w = lanes[i].w;
            out << "{\"second\":" << second << ",\"lane\":" << i << ",\"gets\":" << w.gets
                << ",\"sets\":" << w.sets << ",\"refused\":" << w.refused
                << ",\"blocked\":" << w.blocked << ",\"wait\":" << w.wait
                << ",\"set_wait\":" << w.set_wait << ",\"replay_wait\":" << w.replay_wait
                << ",\"late\":" << w.late << ",\"replay_late\":" << w.replay_late
                << ",\"solo_late\":" << w.solo_late << ",\"peak\":[";
            if (w.length)
                out << w.length << ',' << w.remaining << ',' << w.first << ',' << w.largest
                    << ',' << w.peak;
            out << "]}\n";
            w = {};
        }
        write(out.str());
    }
    void close() {
        std::ostringstream out;
        out << "{\"seconds\":" << reported << ",\"lanes\":" << lanes.size()
            << ",\"gets\":" << summary->actual.count
            << ",\"p99_ns\":" << summary->actual.percentile(9900)
            << ",\"replay_p99_ns\":" << summary->replay.percentile(9900)
            << ",\"solo_p99_ns\":" << summary->solo.percentile(9900) << "}\n";
        write(out.str());
        if (std::fclose(output.release()))
            throw std::runtime_error("failed to close queue origin file");
    }

  private:
    void write(const std::string& rows) {
        if (std::fwrite(rows.data(), 1, rows.size(), output.get()) != rows.size() ||
            std::fflush(output.get()))
            throw std::runtime_error("incomplete queue origin window");
    }
};
} // namespace bench
