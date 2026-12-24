// SPDX-License-Identifier: BUSL-1.1
#include "reactor_media.hpp"
#include <iostream>

using namespace tower;
using namespace tower::testing;
namespace {
constexpr auto ring = Engine::Format::ring;
using Owner = BasicReactor<VirtualClock>;
const std::string key(256, '\0'), old(8192, 'a'), fresh(8192, 'b');

void ordered(bool enabled, bool probe_first, bool detach, int fault = -1) {
    Media io;
    Engine db(io, 16, true, ring);
    db.batch({{key, old}, {"other", fresh}});
    db.commit();
    auto epoch = db.epoch();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 4, true, true, {t}, true, 1, true,
            false, true, false, true);
    r.enable_resume_gets(enabled ? ResumeGets::probes : ResumeGets::queued);
    r.enable_async_ttl_sets(true, false);
    ReplyTarget prior, writer, safe, dependent;
    io.forbid_sync = true;
    send(r, prior, {"GET", key});
    send(r, writer, {"SET", key, fresh, "PX", "17"});
    send(r, safe, {"GET", "other"});
    send(r, dependent, {"GET", key});
    require(r.waiting() == 3 && !r.probe_reads);
    r.advance();
    require(prior.output == bulk(old) && writer.output.empty() && io.order.empty());
    r.advance();
    require(r.probe_reads == 1 && r.ttl_probe_reads == 1 && r.waiting() == (enabled ? 1 : 2));
    require(r.queued_probe_gets == enabled && r.queued_probe_reads == enabled);
    if (enabled)
        require(io.order == std::vector<size_t>({3, 0}));
    else
        require(io.order == std::vector<size_t>({3}));
    if (detach) {
        r.disconnect(safe);
        r.disconnect(writer);
    }
    io.oldest_first = probe_first;
    io.fault = fault;
    t.wall += 19;
    try {
        if (enabled) {
            r.advance();
            require(io.order.size() == 1 && io.sequence.empty() && dependent.output.empty());
            require(safe.output == (!probe_first && !detach ? bulk(fresh) : ""));
        }
        t.wall += 20;
        r.shutdown();
        require(fault < 0);
    } catch (const Fault&) {
        require(fault >= 0);
    }
    require(io.order.empty() && r.gets_during_probe == enabled);
    if (fault >= 0) {
        require(db.epoch() == epoch && writer.output.empty() && dependent.output.empty());
        return;
    }
    require(io.sequence == "DFWF" && dependent.output == bulk(fresh));
    require(safe.output == (detach ? "" : bulk(fresh)) && writer.output == (detach ? "" : "+OK\r\n"));
    io.forbid_sync = false;
    Engine reopened(io, 16, false, ring);
    require(reopened.get(key, t.wall+16)->value == fresh && !reopened.get(key, t.wall+17));
    require(reopened.get("other", t.wall+17)->value == fresh);
}

void depth_and_pass(bool timer) {
    Media io;
    Engine db(io, 16, true, ring);
    db.put({key, old});
    db.commit();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 8, true, true, {t}, true, 1, true,
            false, true, false, true);
    r.enable_resume_gets(ResumeGets::probes);
    ReplyTarget prior, writer, misses[10];
    send(r, prior, {"GET", key});
    send(r, writer, {"SET", key, fresh});
    for (auto& miss : misses)
        send(r, miss, {"GET", "absent"}, true);
    r.advance();
    r.advance();
    require(io.order == std::vector<size_t>({7}) && r.queued_probe_gets == 4 && r.waiting() == 6);
    io.hold_copy = true; // Keep slot 7 busy across multiple owner turns.
    if (timer)
        t.steady = 11;
    r.advance();
    r.advance();
    require(r.queued_probe_gets == (timer ? 4 : 7) && !r.queued_probe_reads);
    require(r.waiting() == (timer ? 6 : 3) && writer.output.empty());
    io.hold_copy = false;
    r.shutdown();
    require(writer.output == "+OK\r\n");
    for (auto& miss : misses)
        require(miss.output == "_\r\n");
}

void barriers(int kind) {
    Media io;
    Engine db(io, 16, true, ring);
    db.batch({{key, old}, {"other", fresh}});
    db.commit();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 4, true, true, {t}, true, 4, true,
            false, true, false, true);
    r.enable_resume_gets(ResumeGets::probes);
    r.enable_group_probes();
    ReplyTarget prior, writer, fence, safe;
    send(r, prior, {"GET", key});
    send(r, writer, {"SET", key, fresh});
    if (kind == 0) {
        send(r, fence, {"GET", key});
    } else if (kind == 1) {
        Args query;
        require(r.dispatch(fence, query, false, false, [] { return "+OK\r\n"; }));
    } else {
        send(r, fence, {"SET", "other", old});
    }
    send(r, safe, {"GET", "other"});
    r.advance();
    r.advance();
    require(r.waiting() == 2 && !r.queued_probe_gets && r.group_probe_reads == (kind == 2));
    require(io.order.size() == (kind == 2 ? 2 : 1));
    r.shutdown();
    require(!r.queued_probe_gets && writer.output == "+OK\r\n");
    require(fence.output == (kind == 0 ? bulk(fresh) : "+OK\r\n"));
    require(safe.output == bulk(kind == 2 ? old : fresh));
    require(r.group_probe_joins == (kind == 2));
}

void earlier_read_slots(bool publish = false, bool detach = false) {
    Media io;
    Engine db(io, 16, true, ring);
    db.put({key, old});
    db.commit();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 4, true, true, {t}, true, 1, true,
            false, true, false, true);
    r.enable_resume_gets(ResumeGets::probes);
    r.enable_early_probes();
    if (publish)
        r.enable_publish_during_gets();
    ReplyTarget gate, before[2], writer, after[2];
    send(r, gate, {"SET", "gate", "ok"});
    for (auto& target : before)
        send(r, target, {"GET", "gate"});
    send(r, writer, {"SET", key, fresh});
    send(r, after[0], {"GET", "gate"});
    send(r, after[1], {"GET", publish ? key : "gate"});
    for (int i = 0; i < 12 && io.order.empty(); ++i)
        r.advance();
    require(io.order == std::vector<size_t>({0, 1}));
    io.oldest_first = true;
    r.advance();
    require(r.early_probe_reads == 1 && io.order == std::vector<size_t>({1, 3}));
    r.advance();
    // Two earlier reads used the low slots in this batch. Even after
    // both complete only one additional queued read may start.
    require(io.order == std::vector<size_t>({3, 0}) && r.waiting() == 1);
    require(r.queued_probe_gets == 1 && r.queued_probe_reads == 1);
    if (publish) {
        // Keep the unrelated transfer in flight while the overwrite
        // crosses both flushes. Its slot stays live even on disconnect.
        if (detach) {
            r.disconnect(after[0]);
            r.disconnect(writer);
        }
        io.hold_slot = 0;
        auto generation = db.epoch();
        r.advance();
        require(r.overlap_publications == 1 && r.overlap_readers == 1);
        require(io.sequence == "DFWFD" && io.order == std::vector<size_t>({0}));
        for (int i = 0; i < 7; ++i) {
            r.advance();
            require(db.epoch() == generation && after[1].output.empty() && writer.output.empty());
        }
        r.advance();
        require(db.epoch() == generation + 1 && io.sequence == "DFWFDFWF");
        require(after[0].output.empty() && writer.output == (detach ? "" : "+OK\r\n"));
        io.hold_slot = SIZE_MAX;
    }
    r.shutdown();
    require(writer.output == (detach ? "" : "+OK\r\n") && r.queued_probe_gets == 1);
    for (auto& target : before)
        require(target.output == bulk("ok"));
    require(after[0].output == (detach ? "" : bulk("ok")));
    require(after[1].output == (publish ? bulk(fresh) : bulk("ok")));
    Engine cold(io, 16, false, ring);
    require(cold.get(key, 0)->value == fresh && cold.get("gate", 0)->value == "ok");
}

void safe_read_failure(bool short_read) {
    Media io;
    Engine db(io, 16, true, ring);
    db.put({key, old});
    db.commit();
    db.put({"other", fresh});
    db.commit();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 2, true, true, {t}, true, 1, true,
            false, true, false, true);
    r.enable_resume_gets(ResumeGets::probes);
    ReplyTarget prior, writer, read, later;
    send(r, prior, {"GET", key});
    send(r, writer, {"SET", key, fresh});
    send(r, read, {"GET", "other"});
    send(r, later, {"GET", "other"});
    r.advance();
    r.advance();
    require(io.order == std::vector<size_t>({1, 0}) && r.waiting() == 1);
    if (short_read)
        io.truncate_slot = 0;
    else
        io.data[0].at(128) ^= 1;
    try {
        r.advance();
        require(false);
    } catch (const std::runtime_error& x) {
        require(View(x.what()) == (short_read ? "invalid DMA read size" : "record CRC32C"));
    }
    require(writer.output.empty() && read.output.empty() && later.output.empty());
    require(io.sequence.empty() && io.released == 2);
}
// Hold an unrelated read across all four publication stages. The
// asynchronous test device rejects any write over outstanding read pages.
void publish(bool enabled, bool detach, int fault = -1) {
    Media io;
    Engine db(io, 16, true, ring);
    db.batch({{key, old}, {"other", fresh}});
    db.commit();
    auto generation = db.epoch(), logical = db.logical_bytes;
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 4, true, true, {t}, true, 4, true,
            false, true, false, true);
    if (enabled)
        r.enable_publish_during_gets();
    r.enable_async_ttl_sets(true, false);
    ReplyTarget writer, safe, dependent;
    io.forbid_sync = true;
    send(r, writer, {"SET", key, fresh, "PX", "17"});
    send(r, safe, {"GET", "other"});
    send(r, dependent, {"GET", key});
    require(io.order == std::vector<size_t>({3, 0}));
    if (detach) {
        r.disconnect(writer);
        r.disconnect(safe);
    } else
        io.observe = &writer;
    io.hold_slot = 0;
    io.oldest_first = true;
    io.fault = fault;
    t.wall += 5;
    try {
        r.advance();
        require(io.order == std::vector<size_t>({0}) && io.sequence == (enabled ? "D" : ""));
        require(r.visible_counts().second == logical && writer.output.empty());
        for (int i = 0; i < 7; ++i) {
            r.advance();
            require(writer.output.empty() && dependent.output.empty() && safe.output.empty());
            require(r.visible_counts().second == logical && db.epoch() == generation);
        }
        t.wall += 2;
        r.advance();
        require(fault < 0 && db.epoch() == generation + enabled);
        require(writer.output == (enabled && !detach ? "+OK\r\n" : ""));
        require(io.order == std::vector<size_t>({0}) && safe.output.empty());
        require(r.overlap_publications == enabled && r.overlap_readers == enabled);
        io.hold_slot = SIZE_MAX;
        r.shutdown();
    } catch (const Fault&) {
        require(fault >= 0 && db.epoch() == generation && writer.output.empty());
        require(dependent.output.empty() && io.order == std::vector<size_t>({0}));
        Media image;
        image.bytes = io.bytes;
        Engine cold(image, 16, false, ring);
        require(cold.get("other", 0)->value == fresh);
        // Faults 6 and 7 leave the completed descriptor on this medium.
        require(cold.get(key, 0)->value == (fault < 6 ? old : fresh));
        return;
    }
    require(writer.output == (detach ? "" : "+OK\r\n") && dependent.output == bulk(fresh));
    require(safe.output == (detach ? "" : bulk(fresh)));
    require(io.sequence == "DFWF" && io.order.empty());
    io.forbid_sync = false;
    Engine cold(io, 16, false, ring);
    const auto deadline = enabled ? 1022 : 1024;
    require(cold.get(key, deadline-1)->value == fresh && !cold.get(key, deadline));
    require(cold.get("other", deadline)->value == fresh);
}

// Depth three permits one checked follower. A second one must keep
// its queue position and lead the next group without a blocking read.
void deferred_followers(bool detach, bool oldest, int fault = -1, int held = 0) {
    Media io;
    Engine db(io, 16, true, ring);
    const std::array<std::string, 4> keys{"one", "two", key, "four"};
    for (auto& k : keys)
        db.put({k, old});
    if (held)
        db.put({"other", old});
    db.commit();
    auto epoch = db.epoch();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 3, true, true, {t}, true, 4, true,
            false, true, false, true);
    r.enable_group_probes(true);
    io.oldest_first = oldest;
    io.forbid_sync = true;
    io.fault = fault;
    ReplyTarget writers[4], dependent, prior;
    if (held) {
        r.enable_early_probes();
        r.enable_publish_during_gets();
        io.hold_slot = 0;
        send(r, prior, {"GET", held == 1 ? "other" : held == 2 ? "two" : key});
    }
    for (size_t i = 0; i < keys.size(); ++i)
        send(r, writers[i], {"SET", keys[i], fresh});
    send(r, dependent, {"GET", key});
    if (detach)
        r.disconnect(writers[2]);
    if (held) {
        if (detach)
            r.disconnect(prior);
        // Finish both probes and revisit the gate repeatedly. Count only
        // the first blocker. A conflict on an unchecked key is unknown.
        for (int i = 0; i < 12; ++i)
            r.advance();
        require(r.probe_reads == 1 && r.group_probe_reads == 1 && io.order == std::vector<size_t>({0}));
        require(io.sequence.empty() && !r.overlap_publications && !r.deferred_follower_probes);
        require(r.overlap_conflicts == (held == 2) && r.overlap_unchecked == (held != 2));
        require(r.overlap_checked_prefix == r.overlap_unchecked && prior.output.empty());
        io.hold_slot = SIZE_MAX;
    }
    try {
        while (writers[0].awaiting_reply)
            r.advance();
        require(writers[0].output == "+OK\r\n" && writers[1].output == writers[0].output);
        require(r.commits == 1 && r.deferred_follower_probes == 1 && r.joined_sets == 1);
        require(dependent.output.empty() && writers[2].output.empty() && writers[3].output.empty());
        r.shutdown();
        require(fault < 0 && io.sequence == "DDFWFDDFWF");
        require(r.probe_reads == 2 && r.group_probe_reads == 2 && r.group_probe_joins == 2);
        require(r.deferred_follower_probes == 1 && r.joined_sets == 2 && r.commits == 2);
        require(dependent.output == bulk(fresh));
    } catch (const Fault&) {
        require(fault >= 0 && dependent.output.empty());
    }
    if (held)
        require(prior.output == (detach ? "" : bulk(old)));
    io.forbid_sync = false;
    Engine cold(io, 16, false, ring);
    for (size_t i = 0; i < keys.size(); ++i) {
        const int offset = 10 * int(i/2);
        // The simulated descriptor becomes visible at completion even
        // when the following flush fails. Never credit that as an ACK.
        const bool acknowledged = fault < 0 || fault >= offset+10;
        const bool applied = fault < 0 || fault >= offset+8;
        require(writers[i].output == (acknowledged && !(detach && i == 2) ? "+OK\r\n" : ""));
        require(cold.get(keys[i], 1)->value == (applied ? fresh : old));
    }
    require(cold.epoch() == epoch + (fault < 0 ? 2 : (fault >= 8) + (fault >= 18)));
}

// A new key and an exact key-cache hit can still join. Repeated
// fingerprints, including real collisions, must never be trusted.
void follower_lookup(int mode) {
    Media io;
    Engine db(io, 4, true, ring);
    db.put({"leader", old});
    db.put({"88274", "other"});
    db.put({"45500", "initial"});
    db.commit();
    if (mode == 1) {
        db.configure_overwrite_cache(4096);
        db.put({"88274", "warm"});
        db.commit();
    }
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 3, true, true, {t}, true, 4, true,
            false, true, false, true);
    r.enable_group_probes(true);
    ReplyTarget leader, follower, read;
    const std::string name = mode == 0 ? "new" : mode == 1 ? "88274" : mode == 2 ? "leader" : "45500";
    io.forbid_sync = true;
    send(r, leader, {"SET", "leader", fresh});
    send(r, follower, {"SET", name, "after"});
    send(r, read, {"GET", name});
    while (leader.awaiting_reply)
        r.advance();
    require(leader.output == "+OK\r\n" && r.joined_sets == size_t(mode < 2) &&
            r.deferred_follower_probes == size_t(mode >= 2));
    require(follower.awaiting_reply == (mode >= 2));
    // A true collision takes the normal full-key lookup as the next
    // leader. It must not block the first writer's acknowledgment.
    io.forbid_sync = mode != 3;
    r.shutdown();
    require(follower.output == "+OK\r\n" && read.output == bulk("after"));
    require(r.commits == 1 + size_t(mode >= 2));
    io.forbid_sync = false;
    Engine cold(io, 4, false, ring);
    require(cold.get(name, 0)->value == "after" && cold.get("leader", 0)->value == (mode == 2 ? "after" : fresh));
    if (mode == 3)
        require(cold.get("88274", 0)->value == "other");
}

void grouped_publish(int conflict, bool check, bool detach) {
    Media io;
    Engine db(io, 16, true, ring);
    db.batch({{"a", "old"}, {"b", "old"}, {"c", "old"}});
    db.commit();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 4, true, true, {t}, true, 4, true,
            false, true, false, true);
    r.enable_publish_during_gets();
    r.enable_early_probes();
    if (check)
        r.enable_group_probes();
    ReplyTarget read, leader, follower, later;
    send(r, read, {"GET", conflict == 1 ? "a" : conflict == 2 ? "b" : "c"});
    send(r, leader, {"SET", "a", "first"});
    send(r, follower, {"SET", "b", "second"});
    send(r, later, {"GET", "b"});
    if (detach) {
        r.disconnect(read);
        r.disconnect(follower);
    }
    io.hold_slot = 0;
    io.forbid_sync = true;
    for (int i = 0; i < 3; ++i)
        r.advance();
    bool can = !conflict && check;
    require(r.overlap_publications == can && r.overlap_readers == can);
    require(r.overlap_conflicts == (conflict == 1 || (conflict == 2 && check)));
    require(r.overlap_unchecked == (!check && conflict != 1) && !r.overlap_checked_prefix);
    require(io.sequence == (can ? "D" : "") && io.order == std::vector<size_t>({0}));
    require(leader.output.empty() && follower.output.empty() && later.output.empty());
    io.hold_slot = SIZE_MAX;
    io.forbid_sync = false;
    r.shutdown();
    require(leader.output == "+OK\r\n" && follower.output == (detach ? "" : leader.output));
    require(later.output == bulk("second") && read.output == (detach ? "" : bulk("old")));
    require(io.sequence == "DFWF" && r.shared_commits == 1 && r.group_probe_joins == check);
    Engine cold(io, 16, false, ring);
    require(cold.get("a", 0)->value == "first" && cold.get("b", 0)->value == "second");
}

// Even if both GETs use one page, changing only a follower's key
// must wait for the transfer. Disconnection does not change the gate.
void shared_conflict(bool detach) {
    Media io;
    Engine db(io, 16, true, ring);
    db.batch({{"a", "first"}, {"b", "second"}});
    db.commit();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 4, true, true, {t}, true, 1, true,
            false, true, false, true);
    r.enable_shared_gets();
    r.enable_publish_during_gets();
    r.enable_early_probes();
    ReplyTarget first, second, writer;
    io.hold_slot = 0;
    send(r, first, {"GET", "a"});
    send(r, second, {"GET", "b"});
    require(r.shared_gets == 1 && io.order.size() == 1);
    if (detach)
        r.disconnect(second);
    send(r, writer, {"SET", "b", "new"});
    for (int i = 0; i < 10; ++i)
        r.advance();
    require(r.early_probe_reads == 1 && io.sequence.empty() && !r.overlap_publications);
    io.hold_slot = SIZE_MAX;
    r.shutdown();
    require(first.output == bulk("first") && second.output == (detach ? "" : bulk("second")));
    require(writer.output == "+OK\r\n" && !r.overlap_publications);
    Engine cold(io, 16, false, ring);
    require(cold.get("a", 0)->value == "first" && cold.get("b", 0)->value == "new");
}

// Same home and fingerprint. An old GET for the second candidate may
// need the full index again after the first candidate has changed.
void collision_publish(bool mismatch) {
    Media io;
    Engine db(io, 4, true, ring);
    db.batch({{"88274", "first"}, {"45500", "second"}});
    db.commit();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 4, true, true, {t}, true, 1, true,
            false, true, false, true);
    r.enable_publish_during_gets();
    r.enable_early_probes();
    ReplyTarget reader, writer;
    send(r, reader, {"GET", mismatch ? "88274" : "45500"});
    send(r, writer, {"SET", mismatch ? "45500" : "88274", "new"});
    r.advance();
    require(r.overlap_publications == !mismatch && io.sequence == (mismatch ? "" : "D"));
    r.shutdown();
    require(reader.output == bulk(mismatch ? "first" : "second") && writer.output == "+OK\r\n");
    Engine cold(io, 4, false, ring);
    require(cold.get("45500", 0)->value == (mismatch ? "new" : "second"));
    require(cold.get("88274", 0)->value == (mismatch ? "first" : "new"));
}

// Expiry becomes due between verification and the commit. The original
// GET still observes the value at admission. Its extent must stay live.
void expiry_after_publish() {
    Media io;
    Engine db(io, 16, true, ring);
    db.enable_expiry_budget(2);
    db.put({"short", old, 1001});
    db.put({"keep", "old"});
    db.commit();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 4, true, true, {t}, true, 1, true,
            false, true, false, true, false, false, true);
    r.enable_publish_during_gets();
    ReplyTarget read, write;
    io.forbid_sync = io.oldest_first = true;
    io.hold_slot = 0;
    send(r, write, {"SET", "keep", fresh});
    send(r, read, {"GET", "short"});
    r.advance();
    require(io.sequence == "D" && r.overlap_publications == 1);
    t.steady = 10;
    t.wall += 10;
    for (int i = 0; i < 16; ++i)
        r.advance();
    require(write.output == "+OK\r\n" && read.output.empty() && io.sequence == "DFWF");
    require(!r.expiring() && !r.expiry_reads && db.size() == 2 && !db.expired);
    io.hold_slot = SIZE_MAX;
    for (int i = 0; i < 24; ++i)
        r.advance();
    require(read.output == bulk(old) && r.expiry_commits == 1 && db.expired == 1);
    require(io.sequence == "DFWFDFWF" && db.size() == 1);
    io.forbid_sync = false;
    r.shutdown();
    Engine cold(io, 16, false, ring);
    require(!cold.get("short", 0) && cold.get("keep", 0)->value == fresh);
}

void one_publish_per_batch() {
    Media io;
    Engine db(io, 16, true, ring);
    db.batch({{"a", "old"}, {"b", "old"}, {"c", "old"}});
    db.commit();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 4, true, true, {t}, true, 1, true,
            false, true, false, true);
    r.enable_early_probes();
    r.enable_publish_during_gets();
    for (int j = 0; j < 2; ++j) {
        ReplyTarget read, one, two;
        io.hold_slot = 0;
        send(r, read, {"GET", "a"});
        send(r, one, {"SET", "b", "updated"});
        for (int i = 0; i < 12; ++i)
            r.advance();
        require(read.output.empty() && one.output == "+OK\r\n");
        send(r, two, {"SET", "c", "updated"});
        for (int i = 0; i < 12; ++i)
            r.advance();
        require(two.output.empty() && r.overlap_publications == size_t(j+1));
        io.hold_slot = SIZE_MAX;
        for (int i = 0; i < 12; ++i)
            r.advance();
        require(read.output == bulk("old") && two.output == one.output);
    }
    r.shutdown();
    require(r.commits == 4 && r.overlap_readers == 2);
}

// A checked follower stays at queue[0]. Neither its detached mutation
// nor the leader (already removed from the queue) may be crossed by a
// GET of the same key. A later read of a third key has its own DMA slot.
void scan_group(bool enabled, bool detach, bool oldest, int fault = -1) {
    Media io;
    Engine db(io, 32, true, ring);
    db.batch({{key, old}, {"follower", "prior"}, {"other", fresh}});
    db.commit();
    auto epoch = db.epoch();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 4, true, true, {t}, true, 4, true,
            false, true, false, true);
    r.enable_resume_gets(enabled ? ResumeGets::probe_scan : ResumeGets::probes);
    r.enable_group_probes();
    ReplyTarget gate, leader, follower, same, also, read;
    send(r, gate, {"GET", key});
    send(r, leader, {"SET", key, "new"});
    send(r, follower, {"SET", "follower", "next"});
    send(r, same, {"GET", key});
    send(r, also, {"GET", "follower"});
    send(r, read, {"GET", "other"});
    if (detach) {
        r.disconnect(follower);
        r.disconnect(leader);
    }
    r.advance();
    r.advance();
    require(gate.output == bulk(old) && r.group_probe_reads == 1);
    require(io.order == (enabled ? std::vector<size_t>{3, 2, 0} : std::vector<size_t>{3, 2}));
    require(r.probe_scan_checks == (enabled ? 3 : 0) && r.probe_scan_gets == enabled);
    require(r.queued_probe_reads == enabled && r.queued_probe_gets == enabled);
    if (detach)
        r.disconnect(read);
    io.fault = fault;
    io.oldest_first = oldest;
    try {
        r.advance();
        require(read.output == (enabled && !detach && !oldest ? bulk(fresh) : ""));
        require(same.output.empty() && also.output.empty());
        r.shutdown();
        require(fault < 0);
    } catch (const Fault&) {
        require(fault >= 0 && db.epoch() == epoch && same.output.empty() && also.output.empty());
        require(leader.output.empty() && follower.output.empty());
        Media disk;
        disk.bytes = io.bytes;
        Engine cold(disk, 32, false, ring);
        require(cold.get(key, 0)->value == (fault < 6 ? old : "new"));
        require(cold.get("follower", 0)->value == (fault < 6 ? "prior" : "next"));
        return;
    }
    require(read.output == (detach ? "" : bulk(fresh)));
    require(same.output == bulk("new") && also.output == bulk("next"));
    require(leader.output == (detach ? "" : "+OK\r\n") && follower.output == leader.output);
    require(r.group_probe_joins == 1 && io.sequence == "DFWF" && io.order.empty());
    Engine cold(io, 32, false, ring);
    require(cold.get(key, 0)->value == "new" && cold.get("follower", 0)->value == "next");
}

void scan_barriers(bool query) {
    Media io;
    Engine db(io, 32, true, ring);
    std::string alias;
    for (int i = 0; i < 200000; ++i) {
        alias = std::to_string(i);
        if (hash_key(alias) % 4096 == hash_key("b") % 4096)
            break;
    }
    require(hash_key(alias) % 4096 == hash_key("b") % 4096);
    db.batch({{key, old}, {"b", "old"}, {alias, "different"}, {"ttl", fresh, 1005}});
    db.commit();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 8, true, true, {t}, true, 1, true,
            false, true, false, true);
    r.enable_resume_gets(ResumeGets::probe_scan);
    ReplyTarget gate, leader, queued, collision, stale, expired, fence, later;
    send(r, gate, {"GET", key});
    send(r, leader, {"SET", key, "new"});
    send(r, queued, {"SET", "b", "next"});
    send(r, collision, {"GET", alias});
    send(r, stale, {"GET", "missing"});
    send(r, expired, {"GET", "ttl"}, true);
    if (query) {
        Args command{"INFO"};
        require(r.dispatch(fence, command, false, false, [] { return "+info\r\n"; }));
    } else
        send(r, fence, {"SET", "b", "ignored", "NX"});
    send(r, later, {"GET", "later"});
    r.disconnect(stale);
    r.disconnect(queued);
    t.wall = 1005;
    r.advance();
    r.advance();
    r.advance();
    require(expired.output == "_\r\n" && stale.output.empty() && collision.output.empty());
    require(r.probe_scan_checks == 4 && r.probe_scan_gets == 1 && later.output.empty());
    r.shutdown();
    require(later.output == "$-1\r\n" && collision.output == bulk("different"));
    require(fence.output == (query ? "+info\r\n" : "$-1\r\n"));
    require(db.get("b", t.wall)->value == "next");
}

void scan_limit(bool depth, bool timer) {
    Media io;
    Engine db(io, 16, true, ring);
    db.put({key, old});
    db.commit();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 8, true, true, {t}, true, 1, true,
            false, true, false, true);
    r.enable_resume_gets(ResumeGets::probe_scan);
    ReplyTarget gate, leader, blocked, group[18];
    send(r, gate, {"GET", key});
    send(r, leader, {"SET", key, "new"});
    send(r, blocked, {"GET", key});
    for (size_t i = 0; i < 18; ++i)
        send(r, group[i], {"GET", depth || i >= 14 ? "miss" : key});
    r.advance();
    r.advance();
    require(r.probe_scan_gets == (depth ? 4 : 1));
    io.hold_slot = 7;
    if (timer)
        t.steady = 11;
    for (int i = 0; i < 20; ++i)
        r.advance();
    auto expected = size_t(depth ? (timer ? 4 : 7) : 1);
    require(r.probe_scan_gets == expected && r.probe_scan_checks == (depth ? expected : 15));
    require(r.queued_probe_gets == expected && !r.queued_probe_reads);
    require(leader.output.empty() && blocked.output.empty() && group[15].output.empty());
    io.hold_slot = SIZE_MAX;
    r.shutdown();
    require(blocked.output == bulk("new") && leader.output == "+OK\r\n");
    for (size_t i = 0; i < 18; ++i)
        require(group[i].output == (depth || i >= 14 ? "$-1\r\n" : bulk("new")));
}
} // namespace

int main() {
    for (int mode = 0; mode < 4; ++mode)
        follower_lookup(mode);
    for (bool detach : {false, true})
        for (bool oldest : {false, true})
            for (int fault = -1; fault < 20; ++fault)
                deferred_followers(detach, oldest, fault);
    for (bool detach : {false, true})
        for (int held = 1; held <= 3; ++held)
            for (int fault = -1; fault < 20; ++fault)
                deferred_followers(detach, false, fault, held);
    for (bool flag : {false, true}) {
        scan_barriers(flag);
        for (bool other : {false, true}) {
            scan_limit(flag, other);
            scan_group(false, flag, other);
            scan_group(true, flag, other);
        }
        for (int fault = 0; fault < 8; ++fault)
            scan_group(true, false, flag, fault);
    }
    shared_conflict(false);
    shared_conflict(true);
    for (int fault = 0; fault < 8; ++fault)
        publish(true, false, fault);
    expiry_after_publish();
    one_publish_per_batch();
    for (bool detach : {false, true}) {
        collision_publish(detach);
        for (bool option : {false, true}) {
            publish(option, detach);
            for (int conflict = 0; conflict < 3; ++conflict)
                grouped_publish(conflict, option, detach);
        }
    }
    for (bool flag : {false, true}) {
        for (bool detach : {false, true}) {
            ordered(false, flag, detach);
            ordered(true, flag, detach);
        }
        for (int fault = 0; fault < 8; ++fault)
            ordered(true, flag, false, fault);
        depth_and_pass(flag);
        safe_read_failure(flag);
    }
    earlier_read_slots();
    earlier_read_slots(true);
    earlier_read_slots(true, true);
    for (int kind = 0; kind < 3; ++kind)
        barriers(kind);
    std::cout << "Queued reads during SET verification passed\n";
}
