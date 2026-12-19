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

void earlier_read_slots() {
    Media io;
    Engine db(io, 16, true, ring);
    db.put({key, old});
    db.commit();
    VirtualClock::State t;
    Owner r(io, db, nullptr, "durable", 10, 4, true, true, {t}, true, 1, true,
            false, true, false, true);
    r.enable_resume_gets(ResumeGets::probes);
    r.enable_early_probes();
    ReplyTarget gate, before[2], writer, after[2];
    send(r, gate, {"SET", "gate", "ok"});
    for (auto& target : before)
        send(r, target, {"GET", "gate"});
    send(r, writer, {"SET", key, fresh});
    for (auto& target : after)
        send(r, target, {"GET", "gate"});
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
    r.shutdown();
    require(writer.output == "+OK\r\n" && r.queued_probe_gets == 1);
    for (auto& target : before)
        require(target.output == bulk("ok"));
    for (auto& target : after)
        require(target.output == bulk("ok"));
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
} // namespace

int main() {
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
    for (int kind = 0; kind < 3; ++kind)
        barriers(kind);
    std::cout << "Queued reads during SET verification passed\n";
}
