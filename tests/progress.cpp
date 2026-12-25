// SPDX-License-Identifier: BUSL-1.1
#include "progress_trace.hpp"
#include "request_watch.hpp"
#ifdef __linux__
#include <unistd.h>
#endif
#include <memory>
#include <map>
#include <sstream>
#include <thread>

using tower::ProgressTrace;

void require(bool ok) {
    if (!ok)
        throw std::runtime_error("progress trace mismatch");
}

void write_delays() {
    constexpr uint64_t tick = ProgressTrace::quantum;
    ProgressTrace trace(2);
    // Failed submissions and flushes never count as writes. The first
    // descriptor crosses a bucket and finishes after a later submission.
    trace.issue('W', tick - 300'000)->release();
    auto* a = trace.issue('W', tick - 100'000);
    a->descriptor = true;
    auto* b = trace.issue('W', tick);
    b->descriptor = true;
    for (uint64_t t = 0; t < 250'000; t += 25'000)
        trace.poll_begin(tick + t);
    b->finish(tick + 250'000);
    a->finish(tick + 300'000);
    auto* data = trace.issue('W', tick + 400'000);
    data->finish(tick + 649'999);
    data = trace.issue('W', tick + 700'000);
    for (uint64_t t = 0; t < 250'000; t += 50'000)
        trace.poll_begin(tick + 700'000 + t);
    data->finish(tick + 950'000);
    trace.issue('F', tick + 960'000)->finish(tick + 1'600'000);
    std::ostringstream out;
    trace.dump(out, 3);
    require(out.str().find("WRITE_PROGRESS 3 1 D 2 2 1 150000 10300000 400000 10 100000\n")
            != std::string::npos);
    require(out.str().find("WRITE_PROGRESS 3 1 B 2 1 0 0 10950000 250000 5 50000\n")
            != std::string::npos);
    trace.issue('W', 3*tick)->finish(3*tick + 1);
    std::ostringstream after;
    trace.dump(after, 3);
    require(after.str().find("WRITE_PROGRESS 3 1") == std::string::npos);
    require(after.str().find("WRITE_PROGRESS 3 3 B 1 0 0 0 0 0 0 0\n") != std::string::npos);
    require(after.str().find("WRITE_PROGRESS 3 3 D") == std::string::npos);
}

void nested_reads() {
    constexpr uint64_t t = ProgressTrace::quantum;
    ProgressTrace trace(2);
    auto* before = trace.issue('R', t - 150'001);
    auto* descriptor = trace.issue('W', t - 150'000);
    descriptor->descriptor = true;
    auto* tied = trace.issue('R', t - 150'000);
    auto* early = trace.issue('R', t - 125'000);
    auto* failed = trace.issue('R', t - 122'000);
    auto* newer = trace.issue('R', t - 120'000);
    // Failed submissions and callbacks, pre-existing reads and equal
    // starts cannot count. Completions can be out of order across ticks.
    trace.issue('R', t - 100'000)->release();
    failed->finish(t - 90'000, false);
    newer->finish(t - 50'000);
    before->finish(t - 30'000);
    tied->finish(t);
    early->finish(t + 100'000);
    auto* pending = trace.issue('R', t + 125'000);
    descriptor->finish(t + 200'000);
    pending->finish(t + 210'000);
    auto* second = trace.issue('W', t + 220'000);
    second->descriptor = true;
    second->finish(t + 470'000);
    auto* fast = trace.issue('W', t + 480'000);
    fast->descriptor = true;
    trace.issue('R', t + 500'000)->finish(t + 550'000);
    fast->finish(t + 600'000);
    std::ostringstream out;
    trace.dump(out, 0);
    require(out.str().find("DESCRIPTOR_READS 0 1 1 2 1 2 150000\n") != std::string::npos);
    trace.issue('W', 3*t)->finish(3*t + 1);
    std::ostringstream wrapped;
    trace.dump(wrapped, 0);
    require(wrapped.str().find("DESCRIPTOR_READS") == std::string::npos);
}

void request_recording() {
    using namespace tower;
    RequestWatch disabled(0);
    require(disabled.samples().empty());
#ifdef __linux__
    auto recording = [](off_t bytes, bool seal) {
        int fd = memfd_create("trace", MFD_ALLOW_SEALING | MFD_CLOEXEC);
        require(fd >= 3 && !ftruncate(fd, bytes));
        if (seal)
            require(!fcntl(fd, F_ADD_SEALS, F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL));
        return fd;
    };
    for (auto fd : {recording(0, true), recording(sizeof(RequestSample), false),
                    recording(sizeof(RequestSample)-1, true),
                    recording((RequestTrace::group_limit+1)*sizeof(RequestSample), true)}) {
        try {
            RequestWatch invalid(fd);
            require(false);
        } catch (const std::invalid_argument&) {}
        require(!close(fd));
    }
    constexpr size_t normal = OwnerWatch::stride + sizeof(OwnerWatch::Timeline);
    constexpr size_t extended = normal + sizeof(OwnerWatch::PublicationLog);
    // A large recorder must never silently reinterpret a standard recording,
    // or vice versa, even if both include the same timeline.
    constexpr size_t alternate = ((OwnerWatch::stride == (4 << 20) ? 64 : 4) << 20)
                                 + sizeof(OwnerWatch::Timeline);
    int mismatch = recording(alternate, true);
    try {
        WatchMapping invalid(mismatch, 1, true);
        require(false);
    } catch (const std::invalid_argument&) {}
    require(!close(mismatch));
    for (auto bytes : {2*normal, 2*extended}) {
        int fd = recording(bytes, true);
        {
            WatchMapping mapping(fd, 2, true);
            require(mapping.timeline(0) && bool(mapping.publications(0)) == (bytes == 2*extended));
            if (mapping.publications(0)) {
                OwnerWatch owner(mapping.slice(1), mapping.timeline(1));
                owner.record_publications(*mapping.publications(1));
                owner.io('W', 1, 21, 2, 20, 10, true);
                require(!mapping.publications(0)->count && mapping.publications(1)->count == 1);
                OwnerWatch::Event event{};
                require(pread(fd, &event, sizeof(event), 2*normal+sizeof(OwnerWatch::PublicationLog)+16)
                        == sizeof(event) && event.kind == 'D');
            }
        }
        if (bytes == 2*extended) {
            try {
                WatchMapping invalid(fd, 2);
                require(false);
            } catch (const std::invalid_argument&) {}
        }
        require(!close(fd));
    }
    for (auto fd : {recording(extended-1, true), recording(extended, false)}) {
        try {
            WatchMapping invalid(fd, 1, true);
            require(false);
        } catch (const std::invalid_argument&) {}
        require(!close(fd));
    }
    int fd = recording(2*sizeof(RequestSample), true);
    {
        RequestWatch watch(fd);
        RequestLog log(2, false, false, false, false, watch.samples());
        auto stamp = RequestTrace::Time{} + std::chrono::milliseconds(1);
        auto* read = log.start(1, 0, true, stamp, 0, 1);
        auto* write = log.start(2, 0, false, stamp, 1, 0);
        // Hitting the recording limit must not interrupt a server operation.
        require(read && write && !log.start(3, 0, true, stamp));
        log.sent(*write, stamp + std::chrono::milliseconds(2));
        require(watch.samples()[0].lane == 0 && watch.samples()[1].lane == 2);
        log.sent(*read, stamp + std::chrono::milliseconds(3));
    }
    RequestSample saved[2];
    require(pread(fd, saved, sizeof(saved), 0) == sizeof(saved) && !close(fd));
    require(saved[0].lane == 1 && saved[0].op == 1 && saved[0].owner == 1 &&
            saved[0].admitted == 1000000 && saved[0].sent == 4000000);
    require(saved[1].lane == 2 && saved[1].op == 2 && saved[1].origin == 1 &&
            saved[1].sent == 3000000);
#endif
}

void selected_rounds() {
    using namespace tower;
    std::array<RequestSample, 40> samples{};
    {
        RequestLog split(4, false, false, false, false, samples);
        require(!split.claim(0) && !split.claim(501) && !split.claim(size_t(-1)));
        for (size_t i = 1; i <= 500; ++i)
            require(split.claim(i) && !split.claim(i));
    }
    constexpr size_t first = 65 * 16000 / 20;
    RequestLog log(4, false, false, false, false, samples, first);
    require(!log.claim(0) && !log.claim(21));
    // Let each lane get ahead of the others, even past the recording.
    // Admission order must not move either boundary.
    auto stamp = RequestTrace::Time{} + std::chrono::seconds(1);
    for (size_t i = 20; i; --i) {
        require(log.claim(i) && !log.claim(i));
        require(!log.start(i, first - 1, true, stamp));
        for (auto j : {first, first + 1}) {
            auto* row = log.start(i, j, true, stamp);
            require(row && row->lane == i && row->sequence == j);
            log.sent(*row, stamp + std::chrono::microseconds(10));
        }
        require(!log.start(i, first + 2, true, stamp));
    }
    require(samples.front().sequence == first && samples.back().sequence == first + 1);
    for (auto n : {0, 19, 21}) {
        try {
            RequestLog invalid(4, false, false, false, false, std::span(samples).first(n), 0);
            require(false);
        } catch (const std::invalid_argument&) {}
    }
}

void command_stats() {
    ProgressTrace t(1);
    auto metrics = std::make_shared<tower::NvmeStats>();
    t.stats = metrics;
    auto* data = t.issue('W', 100);
    t.issue('R', 110)->release();
    t.issue('F', 120)->finish(150, false);
    auto* read = t.issue('R', 200);
    t.poll_begin(250'000);
    read->finish(250'199);
    data->finish(250'200); // 250,100 ns, two gaps below the threshold
    auto* descriptor = t.issue('W', 300'000, true);
    descriptor->finish(550'000); // inclusive at the threshold
    auto* flush = t.issue('F', 600'000);
    for (uint64_t i = 1; i <= 24; ++i)
        t.poll_begin(600'000 + 200'000 * i);
    flush->finish(5'600'000);
    t.issue('F', 6'000'000)->finish(53'000'000);
    std::map<std::string, uint64_t> values;
    auto sample = [&] {
        metrics->report("reactor_2_", 60'000'000, [&](const std::string& key, uint64_t n) {
            values[key] = n;
        });
    };
    sample();
    auto get = [&](const std::string& name) { return values.at("reactor_2_nvme_" + name); };
    require(values.size() == 36 && get("read_commands") == 1 && get("read_late") == 0);
    require(!get("descriptor_pending") && !get("data_pending") && !get("flush_pending"));
    auto* a = t.issue('R', 54'000'000);
    auto* b = t.issue('R', 55'000'000);
    auto* c = t.issue('W', 56'000'000, true);
    a->release();
    sample();
    require(get("read_pending") == 1 && get("read_oldest_ns") == 5'000'000);
    require(get("descriptor_pending") == 1 && get("descriptor_oldest_ns") == 4'000'000);
    c->finish(57'000'000, false);
    b->release();
    sample();
    require(!get("read_pending") && !get("read_oldest_ns") && !get("descriptor_pending"));
    require(get("data_commands") == 1 && get("data_late") == 1 && get("data_late_gap") == 0);
    require(get("descriptor_commands") == 1 && get("descriptor_late_gap") == 1);
    require(get("flush_commands") == 2 && get("flush_slow") == 2 && get("flush_late") == 2);
    require(get("flush_slow_gap") == 1 && get("flush_late_gap") == 1 &&
            get("flush_max_ns") == 47'000'000 && get("flush_total_ns") == 52'000'000);
    // Polling and INFO can run on different threads. All 80 tickets
    // must still be reusable after completion and submission errors.
    std::thread writer([&] {
        for (size_t i = 0; i < 500; ++i) {
            std::array<ProgressTrace::Watch*, ProgressTrace::tickets> pending;
            uint64_t now = 60'000'000 + i * 6'000'000;
            for (auto& watch : pending)
                watch = t.issue('R', now);
            for (auto* watch : pending)
                watch->finish(now + 5'000'000);
        }
    });
    for (size_t i = 0; i < 500; ++i) {
        sample();
        require(get("read_slow_gap") == get("read_late_gap") && get("read_late") == get("read_slow")
                && get("read_commands") == get("read_late") + 1);
    }
    writer.join();
    sample();
    require(get("read_commands") == 1 + 500 * ProgressTrace::tickets);
}

void poll_phases() {
    ProgressTrace t(1);
    auto metrics = std::make_shared<tower::NvmeStats>(true);
    t.stats = metrics;
    auto* a = t.issue('R', 100);
    a->polls.submitted = 120;
    t.poll_begin(150);
    t.poll_end(150, 240);
    auto* b = t.issue('W', 300, true);
    b->polls.submitted = 400;
    t.poll_begin(450);
    auto meta = b->finish(460);
    t.poll_end(450, 480);
    // b's ticket is reused before the descriptor is consumed.
    auto* c = t.issue('F', 510);
    require(c == b);
    c->polls.submitted = 540;
    meta.consume(550);
    meta.consume(999); // observing the same completion twice
    t.poll_begin(5'000'550);
    auto flush = c->finish(5'000'560);
    auto read = a->finish(5'000'580);
    t.poll_end(5'000'550, 5'000'600);
    read.consume(5'250'580);
    flush.consume(10'000'560);
    auto* d = t.issue('W', 11'000'000);
    d->polls.submitted = 16'000'000;
    t.poll_begin(16'000'000);
    d->finish(16'000'000).consume(16'000'000);
    t.poll_end(16'000'000, 16'000'010);
    auto* e = t.issue('W', 16'000'020);
    e->polls.submitted = 16'000'020;
    t.poll_begin(16'000'020);
    e->finish(21'000'020).consume(21'000'025);
    t.poll_end(16'000'020, 21'000'040);
    t.issue('R', 22'000'000)->release();
    require(!t.issue('R', 23'000'000)->finish(24'000'000, false).counts);
    std::map<std::string, uint64_t> values;
    auto sample = [&] {
        metrics->report("", 30'000'000, [&](const std::string& key, uint64_t n) { values[key] = n; });
    };
    sample();
    auto get = [&](const std::string& name) { return values.at("nvme_" + name); };
    require(get("descriptor_submit_ns") == 100 && get("descriptor_outside_ns") == 50 &&
            !get("descriptor_prior_polls_ns") && get("descriptor_final_poll_ns") == 10 &&
            get("descriptor_consumed") == 1 && get("descriptor_handoff_ns") == 90);
    require(get("read_submit_ns") == 20 && get("read_outside_ns") == 30 + 210 + 5'000'070 &&
            get("read_prior_polls_ns") == 120 && get("read_final_poll_ns") == 30 &&
            get("read_checks") == 3 && get("read_slow_checks") == 3 && get("read_commands") == 1);
    require(get("read_handoff_late") == 1 && !get("read_handoff_slow") &&
            get("flush_handoff_slow") == 1 && get("flush_handoff_max_ns") == 5'000'000);
    require(get("read_slow_outside_half") == 1 && get("flush_slow_outside_half") == 1 &&
            get("data_slow_submit_half") == 1 && get("data_slow_final_half") == 1);
    for (std::string k : {"read_", "data_", "descriptor_", "flush_"}) {
        require(!get(k + "pending") && !get(k + "untimed") && get(k + "consumed") == get(k + "commands"));
        for (std::string part : {"submit_ns", "outside_ns", "prior_polls_ns", "final_poll_ns"})
            require(get(k + "slow_" + part) == (k == "descriptor_" ? 0 : get(k + part)));
        require(get(k + "submit_ns") + get(k + "outside_ns") + get(k + "prior_polls_ns") +
                get(k + "final_poll_ns") == get(k + "total_ns"));
    }
    t.issue('R', 25'000'000)->finish(25'000'010).consume(25'000'030);
    sample();
    require(get("read_untimed") == 1 && get("read_consumed") == 2);
    // One non-completing poll dominates the first request. The second
    // has an exact half in each of two polls, so neither dominates.
    uint64_t start = 30'000'000;
    for (uint64_t duration : {4'000'000, 2'500'000}) {
        auto* w = t.issue('F', start);
        w->polls.submitted = start;
        t.poll_begin(start);
        t.poll_end(start, start + duration);
        t.poll_begin(start + duration);
        w->finish(start + 5'000'000).consume(start + 5'000'001);
        t.poll_end(start + duration, start + 5'000'001);
        sample();
        require(get("flush_slow_prior_half") == 1 && !get("flush_slow_final_half"));
        start += 6'000'000;
    }
}

int main() {
    poll_phases();
    command_stats();
    selected_rounds();
    write_delays();
    nested_reads();
    request_recording();
    constexpr auto tick = ProgressTrace::quantum;
    for (size_t size : {size_t(0), size_t(-1)}) {
        try {
            ProgressTrace invalid(size);
            require(false);
        } catch (const std::invalid_argument&) {}
    }
    ProgressTrace trace(3);
    auto buffer = std::make_unique<tower::OwnerWatch::Buffer>();
    using tower::OwnerWatch;
    auto timeline = std::make_unique<OwnerWatch::Timeline>();
    {
        auto short_buffer = std::make_unique<OwnerWatch::Buffer>();
        OwnerWatch probe(short_buffer.get(), nullptr, 250'000);
        probe.io('R', 1, 250'000, 1, 250'000, 249'999);
        probe.io('F', 1, 250'001, 1, 250'001, 250'000);
        require(short_buffer->count == 1 && short_buffer->entries[0].kind == 'F');
    }
    OwnerWatch watch(buffer.get(), timeline.get());
    require(buffer->threshold_ns == 5'000'000);
    trace.owner_watch = &watch;
    auto undrained = [&] {
        try {
            trace.drained_ticket();
            require(false);
        } catch (const std::logic_error&) {}
    };
    undrained();
    auto* a = trace.issue('R', tick + 10);
    auto* b = trace.issue('F', tick + 20);
    trace.turn(tick + 30, 2, 0, 0);
    trace.poll_begin(tick + 40);
    b->finish(tick + 50);
    undrained();
    trace.poll_end(tick + 40, tick + 60);
    auto* c = trace.issue('W', tick + 70);
    trace.poll_begin(tick + 80);
    a->finish(tick + 90);
    trace.poll_end(tick + 80, tick + 100);
    // The W spans a complete empty window. Finishing the first active
    // request must preserve the moved ticket's poll count and start time.
    trace.poll_begin(3 * tick + 110);
    c->finish(3 * tick + 120);
    const auto& drained = trace.drained_ticket();
    require(&drained == c && drained.start == tick + 70 && drained.last == 3 * tick + 120 &&
            drained.checks == 2 && drained.gap == 2 * tick + 30);
    trace.poll_end(3 * tick + 110, 3 * tick + 130);
    trace.turn(3 * tick + 140, 1, 1, 3);
    require(buffer->count == 1 && !buffer->lost);
    auto& event = buffer->entries[0];
    require(event.kind == 'W' && event.start == tick + 70 && event.end == 3*tick + 120);
    require(event.cpu_or_checks == 2 && event.gap_end == 3*tick + 110 && event.gap == 2*tick + 30);
    auto& initial = timeline->seconds[0];
    require(initial.io[0].total == 1 && initial.io[2].total == 1 && !initial.io[0].late);
    require(initial.io[1].total == 1 && initial.io[1].late == 1 && initial.io[1].slow == 1 &&
            initial.io[1].wide_gap == 1);
    constexpr uint64_t sec = 1'000'000'000, budget = OwnerWatch::budget;
    watch.io('R', sec - budget, sec - 1, 0, sec - 1, budget - 1);
    watch.io('R', sec - budget, sec, 1, sec, budget / 2);
    watch.io('R', sec, sec + budget, 0, sec + budget, budget);
    auto& next = timeline->seconds[1];
    require(initial.io[0].total == 2 && !initial.io[0].late && next.tick == 1);
    require(next.io[0].total == 2 && next.io[0].late == 2 && next.io[0].wide_gap == 1 &&
            !next.io[0].slow && buffer->count == 1);
    for (char phase : {'A', 'I', 'P', 'S'}) {
        timeline->phase(phase, sec, budget - 1);
        timeline->phase(phase, sec, budget);
    }
    timeline->phase('S', sec, OwnerWatch::threshold);
    require(next.phases[0] == 1 && next.phases[1] == 1 && next.phases[2] == 1 &&
            next.phases[3] == 2 && next.slow_phases == 1);
    // Expired bins must never donate their counts to a later second.
    timeline->command('F', 513*sec, 1, 1);
    require(next.tick == 513 && !next.io[0].total && !next.phases[3] && !next.slow_phases &&
            next.io[2].total == 1 && initial.io[0].total == 2);
    watch.enable_slices();
    OwnerWatch::Slice slice;
    slice.begin(watch, 'C');
    auto& clean = buffer->entries[1];
    require(buffer->version == 3 && buffer->count == 2 && clean.kind == 'C' && !clean.end);
    slice.loaded();
    watch.io('R', 0, tick, 1, tick, tick); // Another event while the slice is open.
    slice.drained();
    slice.staged();
    slice.finish();
    require(clean.start <= clean.cpu_or_checks && clean.cpu_or_checks <= clean.gap_end &&
            clean.gap_end <= clean.gap && clean.gap <= clean.end && buffer->entries[2].kind == 'R');
    slice.begin(watch, 'E');
    slice.loaded();
    slice.drained();
    slice.finish(false);
    auto& skipped = buffer->entries[3];
    require(skipped.kind == 'X' && skipped.gap == skipped.end && skipped.end >= skipped.gap_end);
    auto log = std::make_unique<OwnerWatch::PublicationLog>();
    watch.record_publications(*log);
    watch.enable_slices(true);
    require(buffer->version == 4);
    watch.io('W', 1, budget, 0, budget, budget-1, true);
    ProgressTrace classified(2);
    classified.owner_watch = &watch;
    auto* metadata = classified.issue('W', 1);
    metadata->descriptor = true;
    metadata->finish(budget+1);
    auto* payload = classified.issue('W', 2);
    require(!payload->descriptor);
    payload->finish(2+OwnerWatch::threshold);
    require(buffer->count == 7 && buffer->entries[4].kind == 'D' &&
            buffer->entries[5].kind == 'B' && buffer->entries[6].kind == 'W');
    watch.io('F', 10, 30, 2, 20, 10);
    watch.io('R', 10, 30, 2, 20, 10);
    require(log->count == 4 && !log->lost && log->entries[0].kind == 'D' &&
            log->entries[1].kind == 'D' && log->entries[2].kind == 'B' &&
            log->entries[3].kind == 'F' && log->entries[3].gap == 10);
    log->count = std::size(log->entries);
    watch.io('F', 10, 30, 2, 20, 10);
    require(log->count == std::size(log->entries) && log->lost == 1);
    buffer->count = std::size(buffer->entries);
    watch.io('R', 0, tick, 1, tick, tick);
    require(buffer->count == std::size(buffer->entries) && buffer->lost == 1);
    slice.begin(watch, 'C');
    slice.loaded();
    slice.drained();
    slice.staged();
    slice.finish();
    require(buffer->lost == 2);
    trace.owner_watch = nullptr;
    size_t visited = 0;
    trace.visit([&](auto& w) {
        if (visited++ == 0) {
            require(w.tick == 1 && w.turns == 1 && w.queued == 2 && w.inflight == 2);
            require(w.reads == 1 && w.flushes == 1 && !w.writes && w.polls == 2);
            require(w.io.ns == 80 && w.op == 'R' && w.checks == 2 && w.gap == 40);
        } else {
            require(w.tick == 3 && w.turns == 1 && w.poll.ns == 20 && w.writes == 1);
            require(w.io.ns == 2*tick + 50 && w.checks == 2 && w.gap == 2*tick + 30);
            require(w.loop.ns == 2*tick + 110 && w.groups == 1 && w.cleanings == 3);
        }
    });
    require(visited == 2);
    // Reuse every slot, then jump far enough to evict the entire history.
    for (uint64_t t = 4; t < 11; ++t) {
        std::array<ProgressTrace::Watch*, ProgressTrace::tickets> pending{};
        for (size_t j = 0; j < pending.size(); ++j)
            trace.issue('W', t*tick)->release();
        for (auto& ticket : pending)
            ticket = trace.issue('R', t*tick);
        try {
            trace.issue('W', t*tick);
            require(false);
        } catch (const std::logic_error&) {}
        trace.poll_begin(t*tick + 1);
        for (auto* ticket : pending)
            ticket->finish(t*tick + 2);
        trace.poll_end(t*tick + 1, t*tick + 3);
    }
    visited = 0;
    trace.visit([&](auto& w) {
        require(w.tick == 8 + visited++ && w.reads == 80 && !w.writes && w.inflight == 80 && w.polls == 1);
    });
    require(visited == 3);
    trace.turn(20*tick, 7, 5, 6);
    std::ostringstream out;
    trace.dump(out, 2);
    require(out.str() == "PROGRESS 2 20 1 0 7 0 0 0 0 4 3 200000000 169999860 0 0 - 0 0 0 0\n");
}
