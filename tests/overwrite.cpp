// SPDX-License-Identifier: BUSL-1.1
#include "reactor_media.hpp"
#include <iostream>
#include <random>

using namespace tower;
using namespace tower::testing;
namespace {
constexpr auto ring = Engine::Format::ring;
const std::string binary(256, '\0'), prior(8192, 'a'), next_value(8192, 'b');

void reject(auto call) {
    try {
        call();
    } catch (const std::invalid_argument&) {
        return;
    }
    require(false);
}

void boundaries() {
    Media io;
    Engine bank(io, 4, true);
    reject([&] { bank.configure_overwrite_cache(4096); });
    Media ring_io;
    Engine db(ring_io, 4, true, ring);
    reject([&] { db.configure_overwrite_cache(1); });
    require(!db.overwrite_cache_bytes());
    db.configure_overwrite_cache(300); // Room for exactly one full binary key.
    require(db.overwrite_cache_bytes() >= 256 && db.overwrite_cache_bytes() <= 300);
    reject([&] { db.configure_overwrite_cache(4096); });
    db.put({binary, prior});
    db.put({"", "empty"});
    db.commit();
    db.put({"", "again"});
    db.commit();
    require(db.overwrite_hits == 1);
    db.put({binary, next_value});
    db.commit();
    require(db.overwrite_hits == 1);
    db.put({binary, "", 0, true});
    db.put({binary, "new"});
    db.commit();
    require(db.overwrite_hits == 1 && db.size() == 2);
    Engine opened(ring_io, 4, false, ring);
    require(!opened.overwrite_cache_bytes() && opened.get(binary, 0)->value == "new");
    require(opened.get("", 0)->value == "again");
}

void durable(int failure, bool timed) {
    Media io;
    Engine db(io, 4, true, ring);
    db.configure_overwrite_cache(4096);
    db.put({binary, prior, 2000});
    db.commit();
    const auto epoch = db.epoch();
    VirtualClock::State t;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 4, true, true, {t},
                                 true, 4, true, false, true);
    r.enable_async_ttl_sets(true, false);
    ReplyTarget set, get;
    io.forbid_sync = true;
    io.observe = &set;
    io.fault = failure;
    try {
        send(r, set, timed ? Args{"SET", binary, next_value, "PX", "9"}
                           : Args{"SET", binary, next_value});
        require(io.sequence == "D" && set.awaiting_reply && !r.probe_reads && !r.ttl_probe_reads);
        send(r, get, {"GET", binary});
        require(r.waiting() == 1 && get.output.empty());
        r.shutdown();
        require(failure == -1);
    } catch (const Fault&) {
        require(failure >= 0);
    }
    require(db.overwrite_hits == 1 && !r.probe_reads);
    io.forbid_sync = false;
    io.observe = nullptr;
    if (failure >= 0) {
        require(set.output.empty() && get.output.empty() && db.epoch() == epoch);
        require(io.sequence == View("DFWF").substr(0, (failure + 1) / 2));
        return;
    }
    require(io.sequence == "DFWF" && set.output == "+OK\r\n" && get.output == bulk(next_value));
    require(r.submitted == 1 && !r.cached_gets);
    Engine opened(io, 4, false, ring);
    require(opened.get(binary, 1008)->value == next_value && !opened.overwrite_hits);
    require(bool(opened.get(binary, 1009)) != timed);
    // Cold first overwrite must still verify the key from media.
    opened.configure_overwrite_cache(4096);
    Reactor cold(io, opened, nullptr, "durable", 10, 2, true, true, {}, true, 1, true, false, true);
    ReplyTarget a;
    send(cold, a, {"SET", binary, prior});
    require(cold.probe_reads == 1 && !opened.overwrite_hits);
    cold.shutdown();
    require(a.output == "+OK\r\n");
}

void collisions(bool erase) {
    Media io;
    Engine db(io, 4, true, ring);
    db.configure_overwrite_cache(4096);
    // Same home and 32-bit tag. A cached match for the first key must
    // never authorize a write to the second, even after its slot changes.
    db.put({"88274", "first", erase ? 0u : 7u});
    db.put({"45500", "second"});
    db.commit();
    require(db.plan_get("45500")->address == db.plan_get("88274")->address);
    db.put({"45500", "second-2"});
    db.commit();
    require(!db.overwrite_hits && db.get("88274", 0)->value == "first");
    if (erase) {
        db.put({"88274", "", 0, true});
        db.commit();
    } else {
        db.checkpoint();
        while (db.copying())
            db.maintain(10, 4);
        require(db.expired == 1);
    }
    require(!db.get("88274", 0) && db.size() == 1);
    db.put({"88274", "reinserted"});
    db.commit();
    require(!db.overwrite_hits && db.size() == 2);
    db.put({"88274", "last"});
    db.commit();
    require(db.overwrite_hits == 1);
    Engine opened(io, 4, false, ring);
    require(opened.get("45500", 0)->value == "second-2" && opened.get("88274", 0)->value == "last");
}

void grouping() {
    Media io;
    Engine db(io, 16, true, ring);
    // Only the follower starts warm. Repeated SETs to it share a group.
    db.put({"cold", prior});
    db.commit();
    db.configure_overwrite_cache(8192);
    db.put({binary, prior});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 5, true, true, {}, true, 4, true, false, true);
    r.enable_early_probes();
    r.enable_group_probes();
    ReplyTarget before, leader, a, b, after, guard;
    io.forbid_sync = true;
    send(r, before, {"GET", binary});
    send(r, leader, {"SET", "cold", "leader"});
    send(r, a, {"SET", binary, "follower"});
    send(r, b, {"SET", binary, "final"});
    r.disconnect(a);
    send(r, after, {"GET", binary});
    require(r.early_probe_reads == 1 && !r.group_probe_reads && !db.overwrite_hits);
    r.shutdown();
    require(a.output.empty() && before.output == bulk(prior) && after.output == bulk("final"));
    require(leader.output == "+OK\r\n" && b.output == "+OK\r\n");
    require(r.commits == 1 && r.joined_sets == 2 && db.overwrite_hits == 2);
    io.forbid_sync = false;
    send(r, guard, {"SET", binary, "bad", "NX"});
    r.shutdown();
    require(guard.output == "$-1\r\n" && db.overwrite_hits == 2);
    Engine reopened(io, 16, false, ring);
    require(reopened.get(binary, 0)->value == "final" && reopened.get("cold", 0)->value == "leader");
}

// A small cache experiences frequent evictions. Both engines must still
// produce identical replies and every byte of the same circular image.
void differential() {
    Media first, second;
    Engine control(first, 32, true, ring), cached(second, 32, true, ring);
    cached.configure_overwrite_cache(1500);
    for (auto* engine : {&control, &cached}) {
        engine->enable_expiry_budget(8);
        engine->enable_reclaim_packing();
    }
    std::mt19937 rng(597);
    for (size_t step = 1; step <= 2048; ++step) {
        auto key = std::string(255, '\0') + char(rng() % 28);
        auto value = std::string(step % 5 == 0 ? 8192 : 65, char(step));
        Args args;
        switch (rng() % 9) {
        case 0: args = {"SET", key, value, "NX"}; break;
        case 1: args = {"SET", key, value, "XX", "PX", "17"}; break;
        case 2: args = {"DEL", key}; break;
        case 3: args = {"GET", key}; break;
        case 4: args = {"SET", key, value, "PX", "3"}; break;
        case 5: args = {"MSET", key, value, "", key, key, "last"}; break;
        default: args = {"SET", key, value};
        }
        auto apply = [&](Engine& engine) {
            auto result = execute(engine, args, step, false);
            engine.commit();
            engine.maintain(step, 4);
            engine.commit();
            return result;
        };
        require(apply(control) == apply(cached));
        require(first.bytes == second.bytes && control.size() == cached.size());
    }
    require(cached.overwrite_hits > 0 && !control.overwrite_hits && cached.ring_stats.wraps > 3);
    Engine opened(second, 32, false, ring);
    require(opened.size() == control.size());
}

void wrap(size_t bytes) {
    Media io;
    Engine db(io, 16, true, ring);
    db.configure_overwrite_cache(bytes);
    db.enable_reclaim_packing();
    db.enable_expiry_budget(8);
    std::array<std::string, 12> keys;
    for (size_t j = 0; j < keys.size(); ++j)
        keys[j] = std::string(255, '\0') + char(j);
    // Packed, wrapped tail positions and index slots are reused many times.
    for (unsigned round = 1; round <= 120; ++round) {
        for (size_t i = 0; i < keys.size(); ++i) {
            db.put({keys[i], std::string(i % 3 == 0 ? 8192 : 128, char(round)), i == 5 ? 2u : 0u});
            if (i % 3 == 2)
                db.commit();
        }
        db.put({keys[3], "", 0, true});
        db.commit();
        db.checkpoint();
        while (db.copying())
            db.maintain(3, 4);
        db.maintain(3, 32);
        db.commit();
        Engine reopened(io, 16, false, ring);
        for (size_t i = 0; i < keys.size(); ++i) {
            auto record = reopened.get(keys[i], 3);
            require(bool(record) == (i != 3 && i != 5));
            if (record)
                require(record->value == std::string(i % 3 == 0 ? 8192 : 128, char(round)));
        }
    }
    require(db.ring_stats.wraps > 5 && db.cleaned > 100);
    if (bytes >= 8192)
        require(db.overwrite_hits == 119 * 10);
}
} // namespace

int main() {
    boundaries();
    for (bool flag : {false, true}) {
        for (int fault = -1; fault < 8; ++fault)
            durable(fault, flag);
        collisions(flag);
    }
    grouping();
    differential();
    wrap(300);
    wrap(8192);
    std::cout << "Checked exact overwrite keys, slot reuse, publication failures and cold replay\n";
}
