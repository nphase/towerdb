// SPDX-License-Identifier: BUSL-1.1
#include "reactor_media.hpp"
#include <random>

using namespace tower;
using namespace tower::testing;
namespace {
const std::string wide(8192, 'v');
const std::string binary(256, '\0');

void snapshot(bool oldest, bool resp3, bool ring, bool paired) {
    Media io;
    io.oldest_first = oldest;
    auto format = ring ? Engine::Format::ring : Engine::Format::banks;
    Engine db(io, 32, true, format);
    for (auto k : {binary, std::string("b"), std::string("timed"), std::string("side")}) {
        db.put({k, k == binary ? wide : k, k == "timed" ? 1001u : 0u});
        db.commit();
    }
    if (ring)
        db.enable_expiry_budget(8);
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 3, true, true, {time},
                                 true, 1, true, false, true, false, ring, false, false, ring);
    r.enable_async_mget();
    ReplyTarget batch, writer, follow, other, absent;
    batch.output = "+PONG\r\n";
    io.forbid_sync = true;
    send(r, batch, {paired ? "tower.mGetPTTL" : "mGet", binary, "b", "timed", "never", "b", binary}, resp3);
    require(batch.awaiting_reply && io.order == std::vector<size_t>({2, 1}));
    time.wall += 20;
    // Cross the sweep deadline on the asynchronous ring path. The bank
    // path has synchronous expiry, so keep its maintenance tick separate.
    time.steady += ring ? 20 : 9;
    r.advance();
    require(batch.output == "+PONG\r\n" && r.timeout_ms() == 0);
    send(r, writer, {"SET", "b", "after"});
    send(r, follow, {"GET", "b"});
    send(r, absent, {"GET", "absent"});
    require(!absent.awaiting_reply && absent.output == "$-1\r\n");
    send(r, other, {"GET", "side"});
    require(io.order.back() == 0 && other.awaiting_reply && r.waiting() == 2);
    require(r.multi.gets == 2 && !r.commits);
    for (size_t i = 0; batch.awaiting_reply && i < 30; ++i) {
        require(batch.output == "+PONG\r\n" && writer.output.empty() && follow.output.empty());
        r.advance();
    }
    require(!batch.awaiting_reply);
    const auto nil = resp3 ? "_\r\n" : "$-1\r\n";
    if (paired) {
        auto pair = bulk(wide) + integer(-1);
        auto b = bulk("b") + integer(-1);
        require(batch.output == "+PONG\r\n*12\r\n" + pair + b + bulk("timed") + integer(1) +
                                    nil + integer(-2) + b + pair);
    } else
        require(batch.output == "+PONG\r\n*6\r\n" + bulk(wide) + bulk("b") + bulk("timed") + nil +
                                    bulk("b") + bulk(wide));
    require(r.multi.paired == paired);
    io.forbid_sync = false;
    r.shutdown();
    require(other.output == bulk("side") && writer.output == "+OK\r\n" && follow.output == bulk("after"));
    require(r.multi.commands == 1 && r.multi.reads == 3 && r.multi.shared == 2);
    require(!r.multi.collisions && r.commits == 1 && io.order.empty());
    Engine after(io, 32, false, format);
    require(after.get("b", time.wall)->value == "after" && !after.get("timed", time.wall));
}

void collisions(bool cache, bool both, bool paired) {
    Media io;
    Engine db(io, 4, true);
    if (cache)
        io.configure_cache(32);
    db.put({"88274", "first"});
    db.commit();
    if (both) {
        db.put({"45500", wide});
        db.commit();
    }
    Reactor r(io, db, nullptr, "durable", 10, 5, true, true, {}, true);
    r.enable_async_mget();
    ReplyTarget t;
    io.forbid_sync = true;
    send(r, t, {paired ? "TOWER.MGETPTTL" : "MGET", "88274", "45500", "45500", "88274"});
    require(t.awaiting_reply && t.output.empty());
    r.shutdown();
    std::string second = both ? bulk(wide) : "$-1\r\n";
    auto first = bulk("first");
    if (paired) {
        first += integer(-1);
        second += integer(both ? -1 : -2);
    }
    require(t.output == (paired ? "*8\r\n" : "*4\r\n") + first + second + second + first);
    require(r.multi.collisions == 2 && io.order.empty());
    require(r.multi.reads == (cache ? 0u : 1u + both));
    require(r.multi.shared == (cache ? 0u : 3u + both));
}

void packed(bool cache) {
    Media io;
    Engine db(io, 10, true);
    if (cache)
        io.configure_cache(32);
    db.put({"a", ""});
    db.put({"b", "beta"});
    db.put({"", "empty key"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 4, true, true, {}, true);
    r.enable_async_mget();
    io.forbid_sync = true;
    ReplyTarget batch, next;
    send(r, batch, {"MGET", "a", "", "b", "b", "missing", "", "a"});
    require(batch.awaiting_reply && batch.output.empty() && r.timeout_ms() == 0);
    send(r, next, {"MGET", "missing"}, true);
    require(next.awaiting_reply);
    r.shutdown();
    require(batch.output == "*7\r\n" + bulk("") + bulk("empty key") + bulk("beta") +
                                bulk("beta") + "$-1\r\n" + bulk("empty key") + bulk(""));
    require(next.output == "*1\r\n_\r\n" && r.multi.commands == 2);
    require(r.multi.shared == (cache ? 1 : 5) && r.multi.reads == !cache);
}

void wide_reply(bool disconnect, bool cached) {
    Media io;
    Engine db(io, 8, true);
    if (cached)
        io.configure_cache(8);
    db.put({binary, wide});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true);
    r.enable_async_mget();
    ReplyTarget t;
    t.output = "+PONG\r\n";
    Args args(max_arguments, binary);
    args.front() = "MGET";
    send(r, t, std::move(args));
    require(t.awaiting_reply && t.output == "+PONG\r\n");
    if (disconnect) {
        r.disconnect(t);
        require(!t.awaiting_reply);
        send(r, t, {"GET", "new client"});
    } else {
        for (size_t i = 0; i < 12; ++i) {
            r.advance();
            require(t.awaiting_reply && t.output == "+PONG\r\n");
        }
    }
    r.shutdown();
    require(!t.awaiting_reply && io.order.empty() && io.released == !cached);
    if (disconnect) {
        require(t.output == "+PONG\r\n$-1\r\n");
    } else {
        std::string expected = "+PONG\r\n*127\r\n";
        for (size_t i = 1; i < max_arguments; ++i)
            expected += bulk(wide);
        require(t.output == expected && r.multi.shared == (cached ? 125u : 126u));
    }
}

void fault(int kind, bool paired) {
    Media io;
    Engine db(io, 8, true);
    db.put({"a", "safe"});
    db.commit();
    db.put({"b", wide});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true);
    r.enable_async_mget();
    ReplyTarget t, write;
    send(r, t, {paired ? "TOWER.MGETPTTL" : "MGET", "a", "b"});
    send(r, write, {"SET", "a", "unexpected"});
    for (size_t i = 0; i < 3 && r.multi.reads < 2; ++i)
        r.advance();
    require(io.released == 1 && io.order == std::vector<size_t>{1});
    if (kind == 0)
        io.truncate_slot = 1;
    else if (kind == 1)
        io.data[1][page + 17] ^= 1;
    else
        io.fail_read = true;
    bool caught = false;
    try {
        r.advance();
    } catch (const std::runtime_error& e) {
        require(View(e.what()) == (kind ? "record CRC32C" : "invalid MGET DMA size"));
        caught = true;
    } catch (Fault&) {
        require(kind == 2);
        caught = true;
    }
    require(caught && t.output.empty() && write.output.empty() && !r.commits);
    require(io.released == (kind == 2 ? 1 : 2));
    Engine after(io, 8);
    require(after.get("a", 0)->value == "safe" && after.get("b", 0)->value == wide);
}

// Compare the wire result with the existing synchronous path across
// different slot limits, packed records, evictions and DMA schedules.
void differential(size_t depth) {
    std::mt19937 prng(41461 + depth);
    Media io;
    Engine db(io, 32, true);
    std::vector<std::string> keys;
    for (size_t j = 0; j < 32; ++j) {
        keys.emplace_back(1 + (j * 73) % 256, char(j));
        if (j < 25)
            db.put({keys.back(), std::string((j * 1637) % 8193, char(255 - j)),
                    j % 3 == 0 ? 1000u : (j % 3 == 1 ? 1001u : 0u)});
    }
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, depth, true, true, {time}, true);
    r.enable_async_mget();
    for (size_t trial = 0; trial < 64; ++trial) {
        bool paired = trial >= 32;
        Args args{paired ? "TOWER.MGETPTTL" : "MGET"};
        auto n = paired ? 1 + trial % 7 : (trial ? 1 + prng() % 127 : 127);
        for (size_t i = 0; i < n; ++i)
            args.push_back(keys[prng() % keys.size()]);
        io.configure_cache(0);
        const bool resp3 = trial % 2;
        auto expected = execute(db, args, time.wall, resp3);
        io.configure_cache(trial % 3 == 0 ? 0 : trial % 3 == 1 ? 8 : 32);
        ReplyTarget t;
        io.forbid_sync = true;
        send(r, t, std::move(args), resp3);
        for (size_t turns = 0; turns < 512 && t.awaiting_reply; ++turns) {
            require(t.output.empty() && io.order.size() <= std::min<size_t>(8, depth - 1));
            io.oldest_first = prng() % 2;
            r.advance();
        }
        require(!t.awaiting_reply && io.order.empty() && t.output == expected);
        io.forbid_sync = false;
    }
    require(r.multi.commands == 64 && r.multi.paired == 32 && !r.commits);
    r.shutdown();
}

void expiry_limits() {
    Media io;
    Engine db(io, 8, true);
    db.put({"limit", "", uint64_t(INT64_MAX) + 1000});
    db.put({"overflow", "yes", UINT64_MAX});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> clocked(io, db, nullptr, "durable", 10, 2, true, true, {time}, true);
    clocked.enable_async_mget();
    Args limits{"TOWER.MGETPTTL", "limit", "overflow", "missing", "overflow"};
    auto expected = "*8\r\n" + bulk("") + integer(INT64_MAX);
    auto large = bulk("yes") + "-ERR value is not an integer or out of range\r\n";
    expected += large + "$-1\r\n:-2\r\n" + large;
    require(execute(db, limits, time.wall, false) == expected);
    ReplyTarget result;
    io.forbid_sync = true;
    send(clocked, result, std::move(limits));
    clocked.shutdown();
    require(result.output == expected && clocked.multi.paired == 1);
}

void validation() {
    Media io;
    Engine db(io, 8, true);
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true);
    r.enable_async_mget();
    for (auto a : {Args{"MGET"}, Args{"MGET", std::string(257, 'x')},
                   Args{"MGET", "a", std::string(257, 'x')}, Args{"TOWER.MGETPTTL"},
                   Args{"TOWER.MGETPTTL", "a", std::string(257, 'x')},
                   Args{"TOWER.MGETPTTL", "a", "a", "a", "a", "a", "a", "a", "a"}}) {
        auto expected = execute(db, a, 0, false);
        ReplyTarget t;
        send(r, t, a);
        require(!t.awaiting_reply && t.output == expected);
    }
    require(!r.multi.commands && !r.commits);
    bool rejected = false;
    Media plain;
    Engine other(plain, 8, true);
    Reactor inline_reads(plain, other, nullptr, "durable", 10, 2, true);
    try {
        inline_reads.enable_async_mget();
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    require(rejected);
}
} // namespace

int main() {
    validation();
    expiry_limits();
    for (size_t depth : {2, 3, 4, 5, 8, 16})
        differential(depth);
    for (bool a : {false, true}) {
        packed(a);
        for (bool b : {false, true}) {
            wide_reply(a, b);
            for (bool paired : {false, true}) {
                collisions(a, b, paired);
                for (bool c : {false, true})
                    snapshot(a, b, c, paired);
            }
        }
    }
    for (int kind = 0; kind < 3; ++kind)
        for (bool paired : {false, true})
            fault(kind, paired);
}
