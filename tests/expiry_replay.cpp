// SPDX-License-Identifier: BUSL-1.1
// Deterministic owner-local replay through the first failed GET. Preserve
// the workload, with a controlled interleaving and two independent clocks.
#include "reactor_media.hpp"
#include "../tools/mixed_records.hpp"
#include <iostream>

using namespace tower;
using namespace tower::testing;
namespace mix = bench::mixed;

namespace {
constexpr size_t population = 7820, watched = 3351, owner = 3;
constexpr size_t set_slot = 43296 * 20 + 11, get_slot = 43373 * 20 + 11;
constexpr size_t per_ms = 16;
struct State {
    std::string key;
    uint64_t version = 0, expires = 0;
    bool local = false;
};
std::string value(uint64_t id, uint64_t version) {
    std::string v(mix::value_sizes[mix::width(id)], 'x');
    for (size_t j = 0; j < 8; ++j) {
        v[j] = char(id >> (j * 8));
        v[8 + j] = char(version >> (j * 8));
    }
    return v;
}

void replay(bool parallel, unsigned jump, bool oldest_first) {
    Media io;
    io.oldest_first = oldest_first;
    io.blocks = 4096;
    io.bytes.resize(io.blocks * page);
    Engine db(io, 2048, true, Engine::Format::ring);
    db.enable_expiry_budget(8);
    db.enable_reclaim_packing();
    db.ring_start(93);
    VirtualClock::State time;
    const auto origin = time.wall;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 8, true, true, {time},
                                 true, 8, true, false, true, false, true, true, true, true);
    r.enable_scaled_reclaim();
    r.enable_resume_gets(ResumeGets::queued);
    if (parallel)
        r.enable_group_probes();

    std::vector<State> model(population);
    size_t initial = 0, reads = 0, writes = 0, timed = 0, misses = 0;
    bool saw_request = false;
    auto finish = [&](ReplyTarget& target) {
        for (size_t i = 0; i < 4096 && target.awaiting_reply; ++i)
            r.advance();
        require(!target.awaiting_reply);
    };
    for (uint64_t id = 0; id < population; ++id) {
        auto& m = model[id];
        m.key.resize(mix::key_sizes[mix::width(id)]);
        for (size_t i = 0; i < m.key.size(); ++i)
            m.key[i] = i < 8 ? char(id >> (8 * i)) : char(i - 8);
        m.local = owner_for(m.key, 4) == owner;
        if (!m.local)
            continue;
        ReplyTarget t;
        send(r, t, {"SET", m.key, value(id, 0)});
        finish(t);
        require(t.output == "+OK\r\n");
        ++initial;
    }
    require(initial == 1938 && model[watched].local);

    // Every key belongs to one of 20 lanes. The 16 commands per clock
    // tick have distinct lanes. Issue in slot order and hold both clocks
    // fixed until all the owner's replies from this tick have arrived.
    std::array<ReplyTarget, per_ms> replies;
    std::array<std::string, per_ms> expected;
    for (size_t base = 0; base <= get_slot; base += per_ms) {
        time.steady = base / per_ms;
        time.wall = origin + time.steady + (time.steady == get_slot / per_ms ? jump : 0);
        r.advance();
        for (size_t i = 0; i < per_ms && base + i <= get_slot; ++i) {
            const auto slot = base + i;
            auto id = mix::churn_key(slot, population);
            auto& m = model[id];
            if (!m.local)
                continue;
            auto& target = replies[i];
            if (mix::churn_write(slot)) {
                Args cmd{"SET", m.key, value(id, slot + 1)};
                m.version = slot + 1;
                m.expires = 0;
                if (mix::timed(slot)) {
                    cmd.insert(cmd.end(), {"PX", "100"});
                    m.expires = time.wall + 100;
                    ++timed;
                }
                send(r, target, std::move(cmd));
                expected[i] = "+OK\r\n";
                ++writes;
            } else {
                const bool expired = m.expires && time.wall >= m.expires;
                send(r, target, {"GET", m.key});
                expected[i] = expired ? "$-1\r\n" : bulk(value(id, m.version));
                ++reads;
                misses += expired;
                if (slot == get_slot) {
                    saw_request = true;
                    require(id == watched && m.version == set_slot + 1);
                    require(m.expires == origin + set_slot / per_ms + 100);
                    require(time.steady - set_slot / per_ms == 96 && expired == (jump >= 4));
                }
            }
        }
        for (size_t i = 0; i < per_ms; ++i) {
            if (expected[i].empty())
                continue;
            finish(replies[i]);
            if (replies[i].output != expected[i])
                throw std::runtime_error("reply mismatch at slot " + std::to_string(base + i));
            replies[i].output.clear();
            expected[i].clear();
        }
    }
    r.shutdown();
    require(saw_request && reads == 183354 && writes == 32268 && timed == 2014);
    require(db.cleaned && db.expired && r.expiry_commits && r.reclaim_commits && r.joined_sets);
    require(bool(r.group_probe_joins) == parallel);
    require(!r.storage_refusals && io.order.empty());
    Engine reopened(io, 2048, false, Engine::Format::ring);
    // Examine the recovered payload without applying the current time. Even
    // when the final GET returned nil, this schedule has not swept it yet.
    const auto& last = model[watched];
    auto raw = reopened.get(last.key, 0);
    require(raw && raw->expires == last.expires && raw->value == value(watched, last.version));
    size_t verified = 0;
    for (size_t id = 0; id < population; ++id) {
        const auto& m = model[id];
        if (!m.local)
            continue;
        auto got = reopened.get(m.key, time.wall);
        require(bool(got) == (!m.expires || m.expires > time.wall));
        if (got)
            require(got->expires == m.expires && got->value == value(id, m.version));
        ++verified;
    }
    require(verified == initial);
    std::cout << "oldest_first=" << oldest_first << " parallel=" << parallel << " jump_ms=" << jump
              << " gets=" << reads << " writes=" << writes << " timed=" << timed << " misses=" << misses
              << " joins=" << r.joined_sets << " reused=" << r.group_probe_joins
              << " expiry_commits=" << r.expiry_commits << " clean_commits=" << r.reclaim_commits
              << " verified=" << verified << " wall_ms=" << time.wall << " expires_ms=" << raw->expires
              << " watched_get=" << (time.wall >= raw->expires ? "nil" : "value") << '\n';
}
// Apply an observed pair to the actual TTL codec and latency checker.
// Use the widest monotonic interval consistent with the two samples.
// No host timestamps or relation to a specific original request is assumed.
void sample(uint64_t phase_ns, uint64_t span_ns, uint64_t wall_ns) {
    constexpr uint64_t ms = 1000000;
    require(phase_ns < ms && span_ns < 99*ms && wall_ns < 1000*ms);
    const auto id = mix::churn_key(set_slot, population);
    require(id == watched && mix::churn_key(get_slot, population) == id);
    std::string key(mix::key_sizes[mix::width(id)], '\0');
    for (size_t i = 0; i < key.size(); ++i)
        key[i] = i < 8 ? char(id >> (8*i)) : char(i-8);
    const auto bytes = value(id, set_slot+1);
    require(key.size() == 256 && bytes.size() == 8192);
    for (bool adjusted : {false, true}) {
        Media io;
        Engine db(io, 32, true, Engine::Format::ring);
        VirtualClock::State time;
        BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 8, true, true, {time},
                                    true, 8, true, false, true, false, true, true);
        ReplyTarget set, get;
        send(r, set, {"SET", key, bytes, "PX", "100"});
        for (size_t step = 0; step < 4096 && set.awaiting_reply; ++step)
            r.advance();
        require(set.output == "+OK\r\n");
        mix::State client;
        auto at = mix::State::Time{};
        client.acknowledge(set_slot+1, 100, at, at, time.wall);
        time.steady = span_ns/ms;
        time.wall += (phase_ns + (adjusted ? wall_ns : span_ns))/ms;
        send(r, get, {"GET", key});
        r.shutdown();
        bool nil = get.output == "$-1\r\n";
        require(nil == adjusted && (nil || get.output == bulk(bytes)));
        bool flagged = false;
        auto end = at + std::chrono::nanoseconds(span_ns);
        try {
            client.check(nil, end, end);
        } catch (const std::runtime_error& e) {
            require(View(e.what()) == "premature expiry");
            flagged = true;
        }
        require(flagged == adjusted);
        Engine reopened(io, 32, false, Engine::Format::ring);
        auto raw = reopened.get(key, 0);
        require(raw && raw->expires == 1100 && raw->value == bytes);
        require(bool(reopened.get(key, time.wall)) == !adjusted);
        std::cout << "adjusted=" << adjusted << " key=" << watched << " version=" << set_slot+1
                  << " steady_ns=" << span_ns << " elapsed_ms=" << time.wall-1000
                  << " nil=" << nil << " flagged=" << flagged << " recovered_bytes="
                  << raw->value.size() << '\n';
    }
}

// Read the exported files after an interrupted test without expiring
// anything on reopen. Validate all bytes before emitting a version.
void inventory(const std::string& path) {
    std::array<bool, population> seen{};
    auto little = [](View s) {
        uint64_t n = 0;
        for (size_t j = 0; j < 8; ++j)
            n |= uint64_t(uint8_t(s.at(j))) << (8*j);
        return n;
    };
    for (size_t i = 0; i < 4; ++i) {
        auto file = open_file(path + "/stopped.4." + std::to_string(i), 4096, false, OpenMode::existing);
        Engine db(*file, 2048, false, Engine::Format::ring);
        size_t count = 0;
        db.visit([&](const Record& r) {
            auto id = little(r.key);
            require(id < population && !seen[id] && !r.deleted && owner_for(r.key, 4) == i);
            seen[id] = true;
            require(r.key.size() == mix::key_sizes[mix::width(id)]);
            for (size_t j = 8; j < r.key.size(); ++j)
                require(r.key[j] == char(j-8));
            auto version = little(View(r.value).substr(8));
            require(r.value == value(id, version));
            std::cout << id << ' ' << version << ' ' << r.expires << '\n';
            ++count;
        });
        require(count == db.size());
    }
}

// Check which of several wall samples the engine actually uses. A SET
// waits to stage, then a GET issued while live completes after expiry.
void decisions() {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    db.put({"key", "prior"});
    db.commit();
    VirtualClock::State time{3, 1000};
    VirtualClock clock{time};
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 8, true, true, clock,
                                 true, 1, true, false, true, false, true);
    r.enable_async_ttl_sets(true, false);
    std::array<RequestSample, 5> rows{};
    RequestLog log(1, false, false, false, false, rows);
    ReplyTarget set, before, after, absent, detached;
    set.request = log.start(1, 0, false, clock.now());
    send(r, set, {"SET", "key", "new", "PX", "100"});
    require(set.awaiting_reply && r.ttl_probe_reads == 1 && !rows[0].complete);
    time.steady += 4;
    time.wall += 4;
    for (size_t i = 0; i < 32 && set.awaiting_reply; ++i)
        r.advance();
    require(set.output == "+OK\r\n" && !rows[0].complete);
    log.sent(*set.request, clock.now());
    const auto& d = rows[0].expiry;
    require(rows[0].complete && d.kind == ExpiryDecision::timed_set && d.wall == 1004 &&
            d.deadline == 1104 && d.before == 7000000 && d.after == d.before &&
            rows[0].probe_start == 3000000 && rows[0].probe_done <= d.before);
    time.wall = 1103;
    before.request = log.start(2, 0, true, clock.now());
    send(r, before, {"GET", "key"});
    require(before.awaiting_reply);
    time.wall = 1104;
    time.steady += 1;
    after.request = log.start(3, 0, true, clock.now());
    send(r, after, {"GET", "key"}, true);
    absent.request = log.start(4, 0, true, clock.now());
    send(r, absent, {"GET", "missing"}, true);
    detached.request = log.start(5, 0, true, clock.now());
    send(r, detached, {"GET", "key"});
    r.disconnect(detached);
    time.wall = 1105;
    r.shutdown();
    require(before.output == bulk("new") && after.output == "_\r\n" && absent.output == "_\r\n");
    for (auto* t : {&before, &after, &absent})
        log.sent(*t->request, clock.now());
    require(rows[1].expiry.wall == 1103 && rows[1].expiry.deadline == 1104 &&
            rows[1].expiry.kind == ExpiryDecision::planned_hit);
    require(rows[2].expiry.wall == 1104 && rows[2].expiry.deadline == 1104 &&
            rows[2].expiry.kind == ExpiryDecision::planned_expired);
    require(rows[3].expiry.wall == 1104 && !rows[3].expiry.deadline &&
            rows[3].expiry.kind == ExpiryDecision::inline_miss);
    require(!rows[4].complete && !log.start(6, 0, true, clock.now()));
    Engine reopened(io, 32, false, Engine::Format::ring);
    require(reopened.get("key", 1103)->expires == 1104 && !reopened.get("key", 1104));
}

// Preserve both measured client intervals. The internal times of the
// server's wall-clock samples were not recorded. Try two feasible splits.
void interrupted(uint64_t phase, uint64_t span, uint64_t inner, uint64_t jump) {
    constexpr uint64_t ms = 1000000, put = 280324, get = 14094*20+4, id = 1504;
    require(phase < ms && span < 99*ms && inner < span && jump < 10*ms);
    require(mix::timed(put) && mix::churn_key(put, population) == id &&
            mix::churn_key(get, population) == id && mix::churn_write(put) && !mix::churn_write(get));
    std::string key(8, '\0');
    for (size_t j = 0; j < key.size(); ++j)
        key[j] = char(id >> (j*8));
    auto bytes = value(id, put+1);
    require(bytes.size() == 1024);
    for (bool later : {false, true}) {
        const auto ack_ns = later ? (span-inner)*3/4 : (span-inner)/2;
        const auto stage_ns = later ? 500000 : ack_ns/2;
        const auto sent_ns = ack_ns+inner;
        const auto issue_ns = later ? sent_ns : sent_ns+(span-sent_ns)/2;
        require(stage_ns < ack_ns && ack_ns < sent_ns && sent_ns <= issue_ns && issue_ns < span);
        for (bool adjusted : {false, true}) {
            Media io;
            Engine db(io, 32, true, Engine::Format::ring);
            db.put({key, value(id, 0)});
            db.commit();
            VirtualClock::State time;
            const auto start = time.wall;
            const auto delta = adjusted ? jump : 0;
            BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 8, true, true, {time},
                                       true, 8, true, false, true, false, true, true, true);
            r.enable_resume_gets(ResumeGets::queued);
            ReplyTarget set, read;
            RequestTrace set_trace{}, read_trace{};
            set.request = &set_trace;
            read.request = &read_trace;
            time.wall = start+(phase+stage_ns)/ms;
            const auto deadline = time.wall+100;
            send(r, set, {"SET", key, bytes, "PX", "100"});
            for (size_t i = 0; i < 32 && set.awaiting_reply; ++i)
                r.advance();
            require(set.output == "+OK\r\n" && !r.probe_reads);
            time.steady = issue_ns/ms;
            time.wall = start+(phase+issue_ns+delta)/ms;
            send(r, read, {"GET", key});
            r.shutdown();
            bool nil = read.output == "$-1\r\n";
            require(nil == (time.wall >= deadline) && (nil || read.output == bulk(bytes)));

            require(set_trace.expiry.kind == ExpiryDecision::timed_set &&
                    set_trace.expiry.wall+100 == deadline && set_trace.expiry.deadline == deadline);
            require(read_trace.expiry.wall == time.wall && read_trace.expiry.deadline == deadline &&
                    read_trace.expiry.kind == (nil ? ExpiryDecision::planned_expired : ExpiryDecision::planned_hit));
            mix::State client;
            const auto at = mix::State::Time{};
            using std::chrono::nanoseconds;
            client.acknowledge(put+1, 100, at, at+nanoseconds(ack_ns), start);
            bool flagged = false;
            try {
                client.check(nil, at+nanoseconds(sent_ns), at+nanoseconds(span));
            } catch (const std::runtime_error& failure) {
                require(View(failure.what()) == "premature expiry");
                flagged = true;
            }
            require(flagged == nil && nil == (adjusted && !later));
            Engine reopened(io, 32, false, Engine::Format::ring);
            auto raw = reopened.get(key, 0);
            require(raw && raw->expires == deadline && raw->value == bytes);
            require(bool(reopened.get(key, time.wall)) == !nil);
            std::cout << "later=" << later << " adjusted=" << adjusted << " key=" << id
                      << " version=" << put+1 << " stage_ns=" << stage_ns << " issue_ns=" << issue_ns
                      << " server_ms=" << time.wall+100-deadline
                      << " client_ms=" << (phase+span+delta)/ms
                      << " nil=" << nil << " flagged=" << flagged
                      << " recovered_bytes=" << raw->value.size() << '\n';
        }
    }
}
// Replay both interrupted cleanup comparisons. The original server wall
// samples are unknown. Vary them across the deadline during relocation,
// then check the client's verdict and the value on reopen.
void cleanup_expiry(bool reuse, uint64_t wall_ms, bool late = false) {
    const uint64_t put = late ? 84814 : 176642, get = late ? 4436*20+14 : 8907*20+2;
    const uint64_t id = late ? 7494 : 642;
    require(mix::churn_key(put, population) == id && mix::churn_key(get, population) == id &&
            mix::timed(put) && mix::churn_write(put) && !mix::churn_write(get));
    std::string key(mix::key_sizes[mix::width(id)], '\0');
    for (size_t j = 0; j < key.size(); ++j)
        key[j] = j < 8 ? char(id >> (j*8)) : char(j-8);
    auto bytes = value(id, put+1);
    require(key.size() == 256 && bytes.size() == 8192);
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    for (int i = 0; i < 4; ++i) {
        db.put({std::to_string(i), "v"});
        db.commit();
    }
    VirtualClock::State time;
    const auto start = time.wall;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 8, true, true, {time},
                                 true, 8, true, false, true, false, true, true, true);
    if (reuse)
        r.enable_reclaim_reuse();
    ReplyTarget set, read;
    send(r, set, {"SET", key, bytes, "PX", "100"});
    r.shutdown();
    require(set.output == "+OK\r\n" && db.get(key, 0)->expires == start+100);
    db.checkpoint();
    for (int i = 0; i < 64 && !r.reclaim_commits; ++i)
        r.advance();
    require(r.reclaim_commits == 1 && db.copying() && r.reclaim_read_pages == 7);
    time.steady = late ? 101 : 93;
    time.wall = start+wall_ms;
    for (int i = 0; i < 64 && r.reclaim_commits < 2; ++i)
        r.advance();
    require(r.reclaim_commits == 2 && !db.copying() && r.reclaim_reused_pages == (reuse ? 3u : 0u));
    send(r, read, {"GET", key});
    r.shutdown();
    const bool nil = wall_ms >= 100;
    require(read.output == (nil ? "$-1\r\n" : bulk(bytes)));
    using namespace std::chrono;
    mix::State client;
    const auto at = mix::State::Time{};
    // Only the sum of the SET and GET round trips was recorded. Split
    // the remainder evenly, keeping both observed spans exact.
    const auto outer = nanoseconds(late ? 102058666 : 93773541);
    const auto inner = nanoseconds(late ? 101238207 : 93691333);
    const auto ack = at+(outer-inner)/2;
    client.acknowledge(put+1, 100, at, ack, start);
    bool flagged = false;
    try {
        client.check(nil, ack+inner, at+outer);
    } catch (const std::runtime_error& failure) {
        require(View(failure.what()) == (late ? "expired version returned" : "premature expiry"));
        flagged = true;
    }
    require(flagged == (late ? !nil : nil));
    Engine reopened(io, 32, false, Engine::Format::ring);
    auto raw = reopened.get(key, 0);
    require(nil ? !raw : raw && raw->expires == start+100 && raw->value == bytes);
}
} // namespace

int main(int argc, char** argv) {
    if (argc == 3 && View(argv[1]) == "inventory") {
        inventory(argv[2]);
        return 0;
    }
    if (argc == 2 && View(argv[1]) == "decisions") {
        decisions();
        for (bool reuse : {false, true}) {
            for (auto elapsed : {93, 99, 100, 106})
                cleanup_expiry(reuse, elapsed);
            for (auto elapsed : {99, 100, 103})
                cleanup_expiry(reuse, elapsed, true);
        }
        return 0;
    }
    if (argc == 6 && View(argv[1]) == "interrupted") {
        interrupted(std::stoull(argv[2]), std::stoull(argv[3]), std::stoull(argv[4]), std::stoull(argv[5]));
        return 0;
    }
    if (argc == 5 && View(argv[1]) == "sample") {
        sample(std::stoull(argv[2]), std::stoull(argv[3]), std::stoull(argv[4]));
        return 0;
    }
    if ((argc != 3 && argc != 4) || (argc == 4 && View(argv[3]) != "oldest") ||
        (View(argv[1]) != "parallel" && View(argv[1]) != "serial") ||
        (View(argv[2]) != "0" && View(argv[2]) != "3" && View(argv[2]) != "4")) {
        std::cerr << "usage: expiry_replay {serial|parallel} {0|3|4} [oldest]\n"
                  << "       expiry_replay inventory DIRECTORY\n"
                  << "       expiry_replay decisions\n"
                  << "       expiry_replay interrupted PHASE_NS OUTER_NS INNER_NS JUMP_NS\n"
                  << "       expiry_replay sample PHASE_NS STEADY_NS WALL_NS\n";
        return 2;
    }
    replay(View(argv[1]) == "parallel", unsigned(argv[2][0] - '0'), argc == 4);
}
