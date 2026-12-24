// SPDX-License-Identifier: BUSL-1.1
#include "../tools/latency_connection.hpp"
#include "../tools/mixed_records.hpp"
#include "../tools/live_schedule.hpp"
#include "../tools/live_payloads.hpp"
#include "../tools/live_capture.hpp"
#include "../tools/due_sends.hpp"
#include "../tools/reply_poll.hpp"
#include "../tools/owner_window.hpp"
#include <thread>
#include <vector>
#include "../tools/poll_gaps.hpp"
#include "../tools/sample_queue.hpp"

using namespace std::chrono_literals;
using bench::mixed::State;

void require(bool ok) {
    if (!ok)
        throw std::runtime_error("invalid churn measurement");
}

template<class Error = std::runtime_error>
void reject(auto fn) {
    try {
        fn();
    } catch (const Error&) {
        return;
    }
    require(false);
}

void owner_window() {
    using bench::live::OwnerWindow;
    OwnerWindow a, b;
    OwnerWindow::Ticket first, second, third, fourth, fifth;
    require(a.admit(first, 2, 0) && a.admit(second, 2, 1));
    require(!a.admit(third, 2, 2) && !a.admit(fourth, 2, 3));
    require(b.admit(fifth, 1, 4));
    reject<std::logic_error>([&] { a.summary(); });
    reject<std::logic_error>([&] { a.admit(first, 2, 5); });
    reject<std::logic_error>([&] { a.complete(fourth, true); });
    a.complete(second, true);
    require(!a.admit(fourth, 2, 6) && a.admit(third, 2, 7));
    a.complete(third, false);
    require(a.admit(fourth, 2, 8));
    a.complete(fourth, true);
    a.complete(first, false);
    reject<std::logic_error>([&] { a.complete(first, false); });
    b.complete(fifth, false);
    auto s = a.summary();
    require(s.commands == 4 && s.peak == 2 && s.sets == 2 && s.deferred == 2 && s.wait_ns == 10);
    require(b.summary().commands == 1 && !b.summary().deferred);

    OwnerWindow shared;
    std::vector<std::jthread> threads;
    for (int i = 0; i < 6; ++i)
        threads.emplace_back([&] {
            OwnerWindow::Ticket t;
            uint64_t now = 0;
            for (int j = 0; j < 4000; ++j) {
                while (!shared.admit(t, 3, now++))
                    std::this_thread::yield();
                shared.complete(t, j % 2);
            }
        });
    threads.clear();
    auto r = shared.summary();
    require(r.commands == 24000 && r.sets == 12000 && r.peak >= 1 && r.peak <= 3);
}

void reply_poll() {
    using P = bench::live::ReplyPoll;
    P p;
    const P::Time t{};
    p.sweep();
    p.arrival(t + 1ms);
    require(p.budget(P::spin, t) == 0ns && p.budget(P::replies, t) == 0ns);
    require(p.budget(P::idle, t) == 250us && p.budget(P::both, t) == 250us);
    p.arrival(t + 100us);
    p.arrival(t + 500us);
    require(p.budget(P::both, t) == 25us && p.budget(P::idle, t + 25us) == 0ns);
    p.visit({3, POLLIN, 0});
    p.visit({4, POLLOUT, 0});
    require(p.budget(P::idle, t) == 0ns && p.budget(P::replies, t) == 25us);
    require(p.budget(P::both, t) == 25us && p.budget(P::both, t + 101us) == 0ns);
    require(p.used == 2 && p.fds[0].events == POLLIN && p.fds[1].events == POLLOUT);
    p.visit({});
    require(p.budget(P::both, t) == 0ns);
    p.sweep();
    p.visit({-1, POLLIN, 0});
    require(!p.used && p.budget(P::both, t) == 0ns);
    require(p.attempts == 4 && p.want_read == 2 && p.want_write == 1);
#ifdef __linux__
    int pair[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
    p.sweep();
    p.visit({pair[0], POLLIN, 0});
    require(p.budget(P::replies, t) == 250us);
    require(write(pair[1], "a", 1) == 1);
    p.wait(P::replies);
    require(p.ready == 1 && p.reply_waits == 1);
    p.sweep();
    p.wait(P::idle);
    require(p.idle_waits == 1 && p.timeouts + p.interrupts == 1);
    close(pair[0]);
    close(pair[1]);
#endif
}

void due_sends() {
    using bench::live::DueSends;
    struct Lane {
        int slot;
        bool pending, waiting_value, read;
        int target;
    };
    std::array<Lane, 20> lanes{};
    for (int worker : {0, 1}) {
        DueSends plan;
        uint64_t turns = 0, doubles = 0, gets = 0, sets = 0;
        // Every arrangement of pending I/O, due sends and ineligible
        // sockets. Rotate the reason for ineligibility and the opcode.
        for (int code = 0; code < 59049; ++code) {
            std::vector<int> prefix, early, rest;
            int digits = code;
            bool retry = false;
            for (int i = worker; i < 20; i += 2, digits /= 3) {
                const int kind = digits % 3, skip = (code / 7 + i) % 3;
                const bool read = (code + i / 2) % 2;
                lanes[i] = {kind == 2 && skip == 0 ? 20 : i,
                            kind == 0 || (kind == 2 && skip == 0),
                            kind == 2 && skip == 1, read,
                            kind == 2 && skip == 2 ? 11 : 10};
                retry |= kind == 0;
                if (!retry)
                    prefix.push_back(i);
                else if (kind == 1 && early.size() < 2) {
                    early.push_back(i);
                    ++(read ? gets : sets);
                } else
                    rest.push_back(i);
            }
            turns += !early.empty();
            doubles += early.size() == 2;
            prefix.insert(prefix.end(), early.begin(), early.end());
            prefix.insert(prefix.end(), rest.begin(), rest.end());
            plan.plan(worker, lanes, 20, 10);
            require(std::equal(prefix.begin(), prefix.end(), plan.order.begin(), plan.order.end()));
            require(plan.gets == gets && plan.sets == sets &&
                    plan.turns == turns && plan.doubles == doubles);
        }
    }
}

void calibrate_attempts() {
#if defined(__linux__) && defined(CLOCK_THREAD_CPUTIME_ID)
    using namespace bench::live;
    auto wall = [] {
        using namespace std::chrono;
        return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
    };
    auto measure = [&](bool sleep) {
        AttemptCPU sample;
        const auto outer = wall();
        const auto before = WorkerVisits::thread_ns();
        const auto begin = wall();
        if (sleep)
            std::this_thread::sleep_for(25ms);
        else {
            const auto stop = WorkerVisits::thread_ns()+5'000'000;
            while (WorkerVisits::thread_ns() < stop) {}
        }
        const auto end = wall();
        const auto after = WorkerVisits::thread_ns();
        sample.observe(false, false, outer, begin, end, wall(), before, after);
        return sleep ? sample.off : sample.active;
    };
    // Leave room for preemption during the clock reads themselves.
    for (int i = 0; i < 3; ++i)
        if (measure(true) >= 10'000'000 && measure(false) >= 2'000'000)
            return;
    require(false);
#endif
}

void capture_window() {
    using namespace bench::live;
    CaptureRow a, b;
    AttemptCPU sample;
    sample.observe(true, true, 0, 10, 110, 120, 100, 190);
    require(sample.buckets[0].wall == 100 && sample.active == 70 && sample.off == 10);
    sample.observe(false, false, 150, 170, 270, 280, 191, 194);
    require(sample.kind == 0 && sample.buckets[3].off == 97 && !sample.buckets[3].active);
    sample.observe(true, false, 300, 330, 530, 540, 194, 435);
    require(sample.uncertain == 1 && !sample.active && !sample.off && sample.kind == 2);
    sample.observe(false, true, 600, 610, 1000, 1010, 440, 460);
    require(sample.start == 610 && sample.stop == 1000 && !sample.active && sample.off == 370);
    reject([&] { sample.observe(false, true, 2, 3, 1, 4, 0, 1); });
    reject([&] { sample.observe(false, true, 1, 2, 3, 4, 10, 9); });
    WorkerVisits worker;
    worker.mark(-20);
    worker.mark(10);
    a.visit(10, 30, false);
    worker.mark(60);
    b.visit(60, 70, true);
    worker.mark(72);
    a.visit(72, 77, true);
    worker.mark(80);
    b.visit(80, 90, true);
    worker.complete(b);
    worker.mark(100);
    a.visit(100, 112, true);
    worker.complete(a);
    require(a.calls == 3 && a.sent == 10 && a.written == 77 && a.finish == 112);
    require(a.away.begin == 30 && a.away.end == 72 && a.inside.begin == 10 && a.inside.end == 30);
    require(b.worker.begin == 10 && b.worker.end == 60);
    require(a.worker.begin == 100 && a.worker.end == 112);
    require(b.written == 70 && b.away.begin == 70 && b.away.end == 80 && b.calls == 2);

    // The reading taken after mark 60,000 cannot be the lower bound
    // for the gap beginning at that mark. Use the earlier 10,000.
    static int64_t ticks;
    WorkerVisits measured([] { return ticks; });
    int64_t bound = -2;
    ticks = 10'000;
    measured.mark(1);
    ticks = 22'000;
    measured.mark(60'000);
    ticks = 28'000;
    measured.mark(310'000);
    ticks = 30'000;
    a.finish = 330'000;
    measured.complete(a, &bound);
    require(bound == 18'000 && a.worker.begin == 60'000 && a.worker.end == 310'000);
    ticks = 32'000;
    b.finish = 579'999;
    measured.complete(b, &bound);
    require(bound == -1);
    ticks = 41'000;
    measured.mark(850'000);
    ticks = 45'000;
    a.finish = 1'250'000;
    measured.complete(a, &bound);
    require(bound == 13'000 && a.worker.begin == 850'000 && a.worker.end == a.finish);
    ticks = 44'000;
    reject([&] { measured.mark(1'550'000); });
}

void live_schedule() {
    using namespace bench;
    for (uint64_t count : {20, 40, 260, 500, 520, 7820}) {
        live::Schedule plan(live::limit - count, count);
        std::vector<uint64_t> seen(count);
        std::vector<uint64_t> visits(count), within(count), previous(count), prefix(500);
        for (size_t i = 0; i < prefix.size(); ++i)
            prefix[i] = live::Schedule::prior(i % 20, (i * 31) % (count * 30 / 20));
        std::vector<uint64_t> socket(count, 60), wide(count, 500);
        uint64_t writes[20]{};
        for (uint64_t slot = 0; slot < count * 30; ++slot) {
            auto lane = slot % 20;
            require(live::Schedule::prior(lane, slot / 20) == writes[lane]);
            auto [id, version] = plan.target(slot);
            require(id < count && id % 20 == lane && seen[id] == version);
            auto client = plan.socket(slot, 3);
            require(client < 60 && client % 20 == lane);
            require(socket[id] == 60 || socket[id] == client);
            socket[id] = client;
            auto peer = plan.socket(slot, 25);
            require(peer < 500 && peer % 20 == lane);
            require(wide[id] == 500 || wide[id] == peer);
            wide[id] = peer;
            if (mixed::churn_write(slot)) {
                require(client == lane + 20 * (writes[lane] % (count / 20) % 3));
                require(peer == lane + 20 * (writes[lane] % (count / 20) % 25));
                if (writes[lane] < count / 20)
                    require(!version);
                if (writes[lane] < prefix[peer]) {
                    ++within[id];
                    previous[id] = slot + 1;
                }
                ++visits[id];
                ++writes[lane];
                seen[id] = slot + 1;
            }
        }
        std::vector<bool> scanned(count);
        for (uint64_t n = 0; n < count; ++n) {
            auto r = plan.recovered(n, count * 30, prefix, false);
            auto id = r.offset;
            require(id < count && !scanned[id] && seen[id] && r.version == seen[id]);
            scanned[id] = true;
            require(r.visits == visits[id] && r.within == within[id]);
            auto cut = plan.recovered(n, count * 30, prefix, true);
            require(cut.offset == id && cut.version == previous[id] && cut.visits == within[id]);
        }
    }
    for (uint64_t size : {480, 500, 4000}) {
        live::Schedule partition(live::limit - size, size, 4);
        reject<std::invalid_argument>([&] { partition.socket(0, 25); });
        std::vector<uint64_t> clients(size, 480), prefix(480), latest(size), confirmed(size);
        uint64_t writes[20]{};
        for (size_t i = 0; i < prefix.size(); ++i)
            prefix[i] = live::Schedule::prior(i % 20, (i * 31) % (size * 30 / 20));
        for (uint64_t slot = 0; slot < size * 30; ++slot) {
            const auto [key, version] = partition.target(slot);
            const auto sock = partition.socket(slot, 24);
            require(sock < 480 && sock % 20 == slot % 20 && version == latest[key]);
            require(sock / 20 % 4 == tower::owner_for(live::little(partition.first + key), 4));
            require(clients[key] == 480 || clients[key] == sock);
            clients[key] = sock;
            if (mixed::churn_write(slot)) {
                if (writes[slot % 20]++ < prefix[sock])
                    confirmed[key] = slot + 1;
                latest[key] = slot + 1;
            }
        }
        for (uint64_t n = 0; n < size; ++n) {
            auto r = partition.recovered(n, size * 30, prefix, false);
            auto cut = partition.recovered(n, size * 30, prefix, true);
            require(latest[r.offset] == r.version && confirmed[r.offset] == cut.version);
            require(cut.offset == r.offset && cut.visits == r.within);
        }
    }
    for (uint64_t size : {20, 140, 16000}) {
        live::Schedule plan(live::limit - size, size);
        live::ReadInterval interval{1580, 2540};
        std::vector<uint64_t> actual(size);
        for (uint64_t j = 0; j < 4120; ++j) {
            const auto [id, version] = interval.target(plan, j);
            require(id < size && id % 20 == j % 20 && actual[id] == version);
            if (1580 <= j && j < 2540) {
                require(interval.contains(j));
                continue;
            }
            const auto logical = j < 1580 ? j : j - 960;
            require(!interval.contains(j) && logical == interval.mixed_slot(j));
            require(id == plan.target(logical).offset);
            if (mixed::churn_write(logical))
                actual[id] = logical + 1;
        }
    }
    live::Schedule full(0, live::limit);
    live::Schedule partitioned(0, live::limit, 4);
    constexpr uint64_t commands = 604800ULL * 10000000;
    for (uint64_t n : {0ULL, 4294967296ULL, 99999999999ULL}) {
        const auto r = full.recovered(n, commands, {}, false);
        require(r.offset < live::limit && r.version > (1ULL << 32) && r.version <= commands);
        require(full.target(r.version - 1).offset == r.offset && mixed::churn_write(r.version - 1));
        const auto last = live::Schedule::prior(n % 20, (r.version - 1) / 20);
        require(last == n / 20 + (r.visits - 1) * full.width);
        require(last + full.width >= live::Schedule::prior(n % 20, commands / 20));
    }
    for (uint64_t slot : {4294967296ULL, 6912000000ULL, 6047999999999ULL}) {
        auto [id, version] = full.target(slot);
        require(partitioned.socket(slot, 24) / 20 % 4 == tower::owner_for(live::little(id), 4));
        if (version)
            require(partitioned.socket(version - 1, 24) == partitioned.socket(slot, 24));
        require(id < live::limit && id % 20 == slot % 20);
        if (version)
            require(version <= slot && mixed::churn_write(version - 1) &&
                    full.target(version - 1).offset == id &&
                    full.socket(version - 1, 2) == full.socket(slot, 2) &&
                    full.socket(version - 1, 3) == full.socket(slot, 3) &&
                    full.socket(version - 1, 25) == full.socket(slot, 25));
    }
    live::Schedule factor(0, 1000003 * 20);
    require(factor.target(0).offset != factor.target(140).offset);
    live::History history;
    State::Time t{};
    history.acknowledge(1, 100, t, t, 0);
    require(history.before(1, 100).check(true, t + 100ms, t + 100ms));
    reject([&] { history.before(1, 100).check(false, t + 100ms, t + 100ms); });
    constexpr uint64_t next = 1 + 20 * 16 * 4096 * 5;
    reject([&] { history.before(next, 100); });
    reject([&] { history.acknowledge(next, 100, t + 90ms, t + 91ms, 0); });
    history.acknowledge(next, 100, t + 110ms, t + 111ms, 0);
    require(!history.before(1, 100).check(true, t + 200ms, t + 200ms));
    reject([&] { history.before(1, 100).check(false, t + 200ms, t + 200ms); });
    require(!history.before(next, 100).check(false, t + 200ms, t + 200ms));
    require(!history.before(1, 0).expiring && !history.before(0, 100).expiring);
}

void prepared_values() {
    bench::live::PayloadQueue q;
    std::string data;
    require(!q.take(0, data));
    auto make = [](int64_t i) { return std::to_string(i) + std::string(8192, char(i % 256)); };
    constexpr int64_t depth = bench::live::PayloadQueue::depth;
    for (int64_t i = 0; i < depth; ++i)
        require(q.offer(i, [&] { return make(i); }));
    require(!q.offer(depth, []() -> std::string { throw std::runtime_error("full"); }));
    reject([&] { q.take(1, data); });
    reject([&] { q.completed(); });
    require(q.take(0, data) && data == make(0));
    require(q.offer(depth, [&] { return make(depth); }));
    require(data == make(0)); // reusing the cell cannot change an outstanding reply
    for (int64_t i = 1; i <= depth; ++i)
        require(q.take(i, data) && data == make(i));
    reject([&] { q.offer(42, []() -> std::string { throw std::runtime_error("generator"); }); });
    require(!q.take(42, data));
    constexpr int64_t base = 100000000000LL;
    std::jthread producer([&](std::stop_token stop) {
        for (int64_t i = base; i < base+2048 && !stop.stop_requested();)
            if (q.offer(i, [&] { return make(i); }))
                ++i;
    });
    for (int64_t i = base; i < base+2048;) {
        if (q.take(i, data))
            require(data == make(i++));
    }
    producer.join();
    require(q.completed() == depth+1+2048);
}

int main() {
    prepared_values();
    owner_window();
    reply_poll();
    due_sends();
    calibrate_attempts();
    capture_window();
    live_schedule();
    // Overflow must preserve the unread entries. Exercise repeated reuse.
    bench::SampleQueue<int, 3> queue;
    int sample = -1;
    require(!queue.pop(sample));
    for (int i = 0; i < 100; ++i) {
        queue.push(i);
        queue.push(i + 1);
        queue.push(i + 2);
        reject([&] { queue.push(-1); });
        for (int j = 0; j < 3; ++j)
            require(queue.pop(sample) && sample == i + j);
        require(!queue.pop(sample) && queue.high_water() == 3);
    }
    require(bench::mixed::churn_key(4147200000ULL, 7820) % 20 == 0);
    require(bench::mixed::churn_key(9676800001ULL, 7820) % 20 == 1);

    // Carry a blocked SET into the next second and count both late
    // followers against the first GET. A tie frees this lane on time.
    bench::PollHead head;
    bench::PollWindow a, b;
    a.add(head, true, 0, 1000, 251000, 49999);
    a.add(head, false, 200000, 251000, 500000, 70000);
    b.add(head, true, 400000, 500000, 750000, 250000);
    b.add(head, true, 600000, 750000, 1000000, 50000);
    require(a.slow == 1 && a.slow_tight == 1 && a.slow_gap == 0);
    require(b.slow == 2 && b.slow_tight == 0 && b.slow_gap == 1);
    require(b.head_get == 2 && b.head_set == 0 && b.head_tight == 2 && b.head_gap == 0);
    b.add(head, false, 1000000, 1250000, 1600000, 250000);
    b.add(head, true, 1200000, 1600000, 1601000, 1000);
    require(b.head_set == 1 && b.head_gap == 1 && b.head_dispatch == 1 && b.slow == 2);
    require(b.max_rtt == 250000 && b.max_rtt_gap == 250000);

    // The failed capacity trial was reported as lane 8, sequence 7960.
    auto target = bench::live::Schedule(99999800000ULL, 200000).target(7960 * 20 + 7);
    require(target.offset == 58827 && !target.version);
    // Compare intermittent checks with a five-second pause using an
    // injected clock. A partial reply starts a new progress interval.
    {
        bench::Connection::Exchange e{"request", "+OK\r\n", false};
        auto start = e.progress;
        e.check_timeout(start + 4s, start);
        reject([&] { e.check_timeout(start + 5s, start + 4s); });
        require(e.largest_poll_gap == 4s);
        e.remaining = {};
        e.advanced(start + 5s);
        e.consume("+");
        e.advanced(start + 6s);
        require(e.largest_poll_gap == 0ns);
        e.check_timeout(start + 8s, start + 6s);
        e.check_timeout(start + 10s, start + 8s);
        reject([&] { e.check_timeout(start + 11s, start + 10s); });
        require(e.largest_poll_gap == 2s && e.expected.size() == 4);
        e.advanced(start + 11s);
        reject([&] { e.check_timeout(start + 16s, start + 11s); });
        require(e.largest_poll_gap == 5s);
    }

    // Live rejections can stop the test with a verified prefix only
    // when the complete response matches, including the final CRLF.
    for (const auto& [code, wire] : std::vector<std::pair<unsigned, std::string_view>>{
             {1, "-BUSY reactor inbox full\r\n"}, {2, "-BUSY shard queue full\r\n"},
             {3, "-OOM storage capacity reached\r\n"}}) {
        for (bool set : {false, true}) {
            for (size_t at = 1; at <= wire.size(); ++at) {
                bench::Connection::Exchange e{{}, set ? "+OK\r\n" : "$1\r\nx\r\n", set};
                e.live_start = true;
                size_t pos = 0;
                try {
                    while (pos < wire.size()) {
                        auto part = wire.substr(pos, std::min(at, e.expected.size()));
                        require(!part.empty());
                        pos += part.size();
                        e.consume(part);
                    }
                    require(false);
                } catch (const bench::LiveRefusal& error) {
                    require(pos == wire.size() && (set || code != 3) && error.code == code);
                } catch (const std::runtime_error&) {
                    require(!set && code == 3);
                }
            }
        }
    }
    for (auto bad : {"-BUSY truncated\r\n", "-BUSY reactor inbox full\n", "-BUSY shard queue full\r\nx"}) {
        bench::Connection::Exchange e{{}, "$1\r\nx\r\n", false};
        e.live_start = true;
        bool invalid = false;
        try {
            e.consume(bad);
        } catch (const bench::LiveRefusal&) {
            require(false);
        } catch (const std::runtime_error&) {
            invalid = true;
        }
        require(invalid);
    }

    // All byte boundaries, including after the common '$' prefix.
    constexpr std::string_view hit = "$3\r\nnew\r\n", nil = "$-1\r\n";
    for (auto frame : {hit, nil}) {
        for (size_t i = 1; i < frame.size(); ++i) {
            bench::Connection::Exchange e{{}, hit, false};
            e.may_miss = true;
            e.consume(frame.substr(0, i));
            require(!e.expected.empty());
            e.consume(frame.substr(i));
            require(e.expected.empty() && e.missed == (frame == nil));
        }
    }
    for (auto bad : {"$-2\r\n", "$-1\r\nx", "$3\r\nold\r\n", "-ERR\r\n", ""}) {
        bench::Connection::Exchange e{{}, hit, false};
        e.may_miss = true;
        reject([&] { e.consume(bad); });
    }
    reject([&] { bench::Connection::Exchange{{}, hit, false}.consume(nil); });

    State s;
    State::Time t{};
    reject([&] { s.check(true, t, t); });
    s.acknowledge(1, 100, t, t + 5ms, UINT32_MAX - 50);
    require(s.context(100, t + 90ms, t + 98ms, 51) ==
            " version=1 ttl_ms=100 prior_miss=0 set_to_reply_ns=98000000 ack_to_get_ns=85000000 client_wall_ms=102");
    require(s.context(100, t + 90ms, t + 98ms, UINT32_MAX - 51).ends_with("client_wall_ms=-1"));
    reject([&] { s.check(true, t + 90ms, t + 98ms); });
    require(!s.check(false, t + 90ms, t + 98ms));
    require(s.check(false, t + 98ms, t + 99ms));
    reject([&] { s.check(false, t + 106ms, t + 107ms); });
    require(s.check(true, t + 101ms, t + 102ms));
    reject([&] { s.check(false, t + 103ms, t + 104ms); });
    require(!s.check(true, t + 104ms, t + 105ms));
    s.acknowledge(6, 0, t + 110ms, t + 111ms);
    require(s.version == 6 && !s.check(false, t + 1s, t + 2s));
    reject([&] { s.check(true, t + 2s, t + 3s); });
}
