// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "owner_watch.hpp"
#include "nvme_stats.hpp"
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <ostream>
#include <stdexcept>
#include <vector>

namespace tower {
// Optional, single-writer diagnostics. All timestamps use steady_clock on
// the same host as the local arrival recorder. No I/O during measurement.
class ProgressTrace {
  public:
    OwnerWatch* owner_watch = nullptr;
    std::shared_ptr<NvmeStats> stats;
    static constexpr uint64_t quantum = 10'000'000; // 10 ms
    static constexpr size_t capacity = 16384;
    static constexpr size_t tickets = NvmeStats::tickets;
    static uint64_t now() {
        using namespace std::chrono;
        return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
    }
    struct Interval {
        uint64_t end = 0, ns = 0;
        bool note(uint64_t at, uint64_t elapsed) {
            if (end && elapsed <= ns)
                return false;
            end = at;
            ns = elapsed;
            return true;
        }
    };
    struct Writes {
        uint64_t count = 0, late = 0, frequent = 0, excess = 0;
        Interval first;
        uint64_t checks = 0, gap = 0;
        bool note(uint64_t at, uint64_t elapsed, uint64_t polls, uint64_t longest_gap) {
            ++count;
            if (elapsed < OwnerWatch::budget)
                return false;
            // Keep the earliest submission among late writes completing
            // in this bucket, even if callbacks returned out of order.
            const bool earliest = !late || at - elapsed < first.end - first.ns;
            if (earliest) {
                first = {at, elapsed};
                checks = polls;
                gap = longest_gap;
            }
            ++late;
            frequent += longest_gap < 50'000;
            excess += elapsed - OwnerWatch::budget;
            return earliest;
        }
    };
    struct DescriptorReads {
        uint64_t with_reads = 0, completions = 0, dense = 0;
        uint64_t first_count = 0, first_silence = 0;
        void note(uint64_t elapsed, uint64_t count, uint64_t silence, bool earliest) {
            with_reads += count != 0;
            completions += count;
            dense += silence < elapsed - silence;
            if (earliest) {
                first_count = count;
                first_silence = silence;
            }
        }
    };
    struct Window {
        uint64_t tick = 0, turns = 0, polls = 0, queued = 0, inflight = 0;
        uint64_t reads = 0, writes = 0, flushes = 0, groups = 0, cleanings = 0;
        Interval loop, io, poll;
        Writes data_writes, descriptors;
        DescriptorReads descriptor_reads;
        uint64_t checks = 0, gap = 0;
        char op = '-';
    };
    struct Watch {
        ProgressTrace* log = nullptr;
        uint64_t start = 0, last = 0, gap = 0, checks = 0;
        char op = '-';
        size_t index = 0;
        uint64_t gap_end = 0;
        bool descriptor = false;
        uint64_t reads = 0, last_read = 0, silence = 0;
        NvmeStats::Polls polls{};
        void read_done(uint64_t at) {
            silence = std::max(silence, at - (reads ? last_read : start));
            last_read = at;
            ++reads;
        }
        void sample(uint64_t at) {
            if (at - last > gap) {
                gap = at - last;
                gap_end = at;
            }
            last = at;
        }
        NvmeStats::Handoff finish(uint64_t at, bool success = true) {
            const auto last_poll = last;
            sample(at);
            if (log->stats) {
                NvmeStats::Handoff handoff;
                if (success) {
                    log->stats->record(op, descriptor, at - start, gap);
                    if (log->stats->phases)
                        handoff = log->stats->split(op, descriptor, start, polls, last_poll, at, checks);
                }
                release();
                return handoff;
            }
            // This owner alone handles the qpair. Only count successful
            // reads issued after the descriptor, including across buckets.
            // Failed submissions never enter finish().
            if (op == 'R' && success && !log->owner_watch && log->outstanding > 1) {
                for (size_t i = 0; i < log->outstanding; ++i) {
                    auto* write = log->active[i];
                    if (write->op == 'W' && write->descriptor && start > write->start)
                        write->read_done(at);
                }
            }
            if (log->owner_watch)
                log->owner_watch->io(op, start, at, checks, gap_end, gap, descriptor);
            auto& w = log->window(at);
            ++(op == 'R' ? w.reads : op == 'W' ? w.writes : w.flushes);
            if (op == 'W' && !log->owner_watch) {
                auto& writes = descriptor ? w.descriptors : w.data_writes;
                const auto earliest = writes.note(at, at - start, checks, gap);
                if (descriptor && at - start >= OwnerWatch::budget) {
                    const auto longest = std::max(silence, at - (reads ? last_read : start));
                    w.descriptor_reads.note(at - start, reads, longest, earliest);
                }
            }
            if (w.io.note(at, at - start)) {
                w.checks = checks;
                w.gap = gap;
                w.op = op;
            }
            release();
            return {};
        }
        // Submission failures return their slot without a completion.
        void release() {
            if (log->stats)
                log->stats->mark(op, descriptor, this - log->pool.data(), 0);
            // Return this slot even if completions arrive in reverse order.
            auto& active = log->active;
            auto last_index = --log->outstanding;
            active[index] = active[last_index];
            active[index]->index = index;
            active[last_index] = this;
        }
    };

  private:
    // Cover a full concurrent reader, publication and synchronous gather.
    std::array<Watch, tickets> pool{};
    std::array<Watch*, tickets> active{};
    size_t outstanding = 0;
    uint64_t previous_return = 0;
    uint64_t last_turn = 0, last_groups = 0, last_cleanings = 0;
    std::vector<Window> data;
    uint64_t first_tick = 0, last_tick = 0;
    bool started = false;
    Window& window(uint64_t at) {
        auto tick = at / quantum;
        if (!started) {
            started = true;
            first_tick = tick;
        }
        last_tick = tick;
        if (tick - first_tick >= data.size())
            first_tick = tick - data.size() + 1;
        auto& w = data[tick % data.size()];
        if (w.tick != tick) {
            w = {};
            w.tick = tick;
        }
        return w;
    }

  public:
    explicit ProgressTrace(size_t limit = capacity) {
        if (!limit || limit > capacity)
            throw std::invalid_argument("invalid progress trace size");
        data.resize(limit);
        for (size_t i = 0; i < pool.size(); ++i)
            active[i] = &pool[i];
    }
    ProgressTrace(const ProgressTrace&) = delete;
    ProgressTrace& operator=(const ProgressTrace&) = delete;
    Watch* issue(char op, uint64_t at, bool descriptor = false) {
        if (outstanding == active.size())
            throw std::logic_error("too many traced commands");
        auto* ticket = active[outstanding];
        *ticket = {this, at, at, 0, 0, op, outstanding};
        ticket->descriptor = descriptor;
        ++outstanding;
        if (stats) {
            stats->mark(op, descriptor, ticket - pool.data(), at);
            return ticket;
        }
        auto& w = window(at);
        w.inflight = std::max<uint64_t>(w.inflight, outstanding);
        return ticket;
    }
    // When the queue drains, release() leaves the last completed ticket
    // at index zero. A synchronous probe can sample it until the next issue.
    const Watch& drained_ticket() const {
        if (outstanding || !active[0]->checks)
            throw std::logic_error("no drained command");
        return *active[0];
    }
    void poll_begin(uint64_t at) {
        if (!stats) {
            auto& w = window(at);
            ++w.polls;
            w.inflight = std::max<uint64_t>(w.inflight, outstanding);
        }
        for (size_t i = 0; i < outstanding; ++i) {
            if (stats && stats->phases)
                active[i]->polls.enter(at, previous_return, active[i]->last, active[i]->checks != 0);
            active[i]->sample(at);
            ++active[i]->checks;
        }
    }
    void poll_end(uint64_t begin, uint64_t at) {
        if (stats) {
            previous_return = at;
            return;
        }
        window(at).poll.note(at, at - begin);
    }
    void turn(uint64_t at, size_t queued, size_t groups, size_t cleanings) {
        auto& w = window(at);
        ++w.turns;
        w.queued = std::max<uint64_t>(w.queued, queued);
        if (last_turn)
            w.loop.note(at, at - last_turn);
        last_turn = at;
        w.groups += groups - last_groups;
        w.cleanings += cleanings - last_cleanings;
        last_groups = groups;
        last_cleanings = cleanings;
    }
    template <class Visitor> void visit(Visitor fn) const {
        if (!started)
            return;
        for (auto tick = first_tick; tick <= last_tick; ++tick) {
            const auto& w = data[tick % data.size()];
            if (w.tick == tick)
                fn(w);
        }
    }
    void dump(std::ostream& out, size_t owner) const {
        static std::mutex mutex;
        std::lock_guard lock(mutex);
        visit([&](const Window& w) {
            out << "PROGRESS " << owner << ' ' << w.tick << ' ' << w.turns << ' ' << w.polls
                << ' ' << w.queued << ' ' << w.inflight << ' ' << w.reads << ' ' << w.writes
                << ' ' << w.flushes << ' ' << w.groups << ' ' << w.cleanings << ' ' << w.loop.end
                << ' ' << w.loop.ns << ' ' << w.io.end << ' ' << w.io.ns << ' ' << w.op
                << ' ' << w.checks << ' ' << w.gap << ' ' << w.poll.end << ' ' << w.poll.ns << '\n';
            // Preserve the original PROGRESS row for existing readers.
            auto writes = [&](char kind, const Writes& d) {
                if (d.count)
                    out << "WRITE_PROGRESS " << owner << ' ' << w.tick << ' ' << kind
                        << ' ' << d.count << ' ' << d.late << ' ' << d.frequent << ' ' << d.excess
                        << ' ' << d.first.end << ' ' << d.first.ns << ' ' << d.checks << ' ' << d.gap << '\n';
            };
            writes('B', w.data_writes);
            writes('D', w.descriptors);
            if (w.descriptors.late) {
                const auto& d = w.descriptor_reads;
                out << "DESCRIPTOR_READS " << owner << ' ' << w.tick << ' ' << d.with_reads
                    << ' ' << d.completions << ' ' << d.dense << ' ' << d.first_count
                    << ' ' << d.first_silence << '\n';
            }
        });
    }
};
} // namespace tower
