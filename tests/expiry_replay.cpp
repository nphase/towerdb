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
} // namespace

int main(int argc, char** argv) {
    if ((argc != 3 && argc != 4) || (argc == 4 && View(argv[3]) != "oldest") ||
        (View(argv[1]) != "parallel" && View(argv[1]) != "serial") ||
        (View(argv[2]) != "0" && View(argv[2]) != "3" && View(argv[2]) != "4")) {
        std::cerr << "usage: expiry_replay {serial|parallel} {0|3|4} [oldest]\n";
        return 2;
    }
    replay(View(argv[1]) == "parallel", unsigned(argv[2][0] - '0'), argc == 4);
}
