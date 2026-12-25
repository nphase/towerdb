// SPDX-License-Identifier: BUSL-1.1
#include "reactor_media.hpp"
#include "nvme_reads.hpp"
#include "reactor_group.hpp"
#include "crc32c.hpp"
#include "record_location.hpp"
#include <sstream>
#include <random>
using namespace tower;
using namespace tower::testing;

namespace {
void read_only_recovery() {
    Media io;
    {
        Engine seed(io, 128, true, Engine::Format::ring);
        seed.ring_start(95);
        for (int i = 0; i < 67; ++i) {
            seed.put({std::to_string(i), std::string(8192, 'v')});
            seed.commit();
        }
        seed.put({"expires", "prior"});
        seed.commit();
        seed.put({"expires", "last", 1010});
        seed.commit();
    }
    const auto bytes = io.bytes;
    const auto writes = io.writes, barriers = io.barriers;
    io.prohibit_writes();
    Engine db(io, 128, false, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);
    db.enable_expiry_budget(1);
    require(db.size() == 68 && db.pages() > db.cleaning_trigger() && !db.needs_cleaning());
    const auto epoch = db.epoch();
    VirtualClock::State clock;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 4, true, true, {clock},
                                 true, 1, true, false, false, false, true, true, false, true);
    ReplyTarget earlier;
    send(r, earlier, {"GET", "expires"});
    clock.wall = 1010;
    const auto services = io.services;
    for (int j = 1; j <= 40; ++j) {
        clock.steady = 10 * j;
        r.advance();
    }
    require(earlier.output == bulk("last") && db.size() == 67 && db.expired == 1);
    require(!db.get("expires", clock.wall) && io.services > services && !db.copying());
    r.shutdown();
    require(db.epoch() == epoch && io.writes == writes && io.barriers == barriers &&
            io.bytes == bytes && io.sequence.empty() && !io.submitted);
    // Both direct writes and descriptor publication must fail before I/O.
    for (bool publish : {false, true}) {
        bool blocked = false;
        try {
            if (publish)
                io.publish(0, std::string(page, 'x'));
            else
                io.write(2, std::string(page, 'x'));
        } catch (const std::logic_error&) {
            blocked = true;
        }
        require(blocked && io.bytes == bytes && io.barriers == barriers);
    }
    Engine again(io, 128, false, Engine::Format::ring);
    require(again.size() == 68 && again.get("expires", 1000)->value == "last");
}

void read_slots() {
    NvmeReadSlots slots;
    slots.initialize(10);
    auto reject = [](auto action) {
        try {
            action();
        } catch (const std::logic_error&) {
            return;
        }
        require(false);
    };
    slots.reserve(0, 3);
    slots.reserve(1, 2);
    reject([&] { slots.reserve_reclaim(1, 6); });
    reject([&] { slots.reserve_reclaim(2, 13); });
    reject([&] { slots.reserve_reclaim(7, 12); });
    reject([&] { slots.reserve_reclaim(2, 3); });
    reject([&] { slots.reserve(2, 4); });
    for (size_t pages = 4; pages <= 12; ++pages) {
        slots.reserve(3, 1);
        reject([&] { slots.reserve_reclaim(2, pages); });
        require(slots.release(3) == 1);
        slots.reserve_reclaim(2, pages);
        slots.reserve_reclaim(6, 12);
        require(slots.length(2) == pages && slots.length(6) == 12);
        reject([&] { slots.reserve_reclaim(3, 5); });
        reject([&] { slots.length(3); });
        reject([&] { slots.reserve(9, 1); });
        require(slots.release(6) == 12 && slots.release(2) == pages);
        for (size_t i = 2; i < 10; ++i) {
            slots.reserve(i, 3);
            require(slots.release(i) == 3);
        }
    }
    require(slots.release(0) == 3 && slots.release(1) == 2);
}

void adaptive_notifications() {
    ReactorGroup peers(2, true);
    auto& owner = peers.inboxes[1];
    char bytes[16];
    auto signals = [&] { return read(owner.event[0], bytes, sizeof(bytes)); };
    // Already active, then an attempted sleep with a queued job.
    auto reply = owner.post(0, {"GET", "remote"}, false, true);
    require(owner.notified() && !owner.arm() && signals() < 0 && errno == EAGAIN);
    require(owner.finish_poll() && !owner.notified());
    auto job = owner.pop();
    require(job.has_value() && job->args[1] == "remote");
    // A reply arrives between arming and entering the kernel. A second
    // notification before poll returns must share the same byte.
    auto& origin = peers.inboxes[0];
    require(origin.arm());
    std::get<ReplyPromise>(job->reply).set_value("value");
    origin.wake();
    origin.wake();
    require(read(origin.event[0], bytes, sizeof(bytes)) == 1 && origin.pipe_signals == 1);
    require(origin.finish_poll() && reply.get() == "value");
    // Interrupted poll. A retry cannot sleep until we check the clients.
    require(owner.arm() && !owner.arm() && !owner.finish_poll());
    require(owner.arm());
    peers.rotate(0);
    require(peers.accept_turn == 1 && owner.notified() && !owner.arm());
    require(owner.finish_poll());
    // Simulate another post arriving before draining the previous byte.
    owner.wake();
    require(signals() == 1 && owner.pipe_signals == 1);
    require(!owner.arm() && owner.finish_poll());
    require(owner.arm() && !owner.finish_poll());
    require(signals() < 0 && errno == EAGAIN);
}

void admission_limits() {
    ReactorGroup peers(2);
    auto& owner = peers.inboxes[1];
    for (size_t i = 0; i < 512; ++i)
        require(peers.admit());
    require(!peers.admit() && peers.connected == 512);
    --peers.connected;
    require(peers.admit());
    std::vector<std::future<std::string>> replies;
    for (size_t i = 0; i < Inbox::limit; ++i)
        replies.push_back(owner.post(0, {"GET", std::to_string(i)}, true, true));
    require(!owner.post(0, {"SET", "blocked", "write"}, false, false).valid());
    std::string ready;
    ready.reserve(8201);
    auto* buffer = ready.data();
    require(!owner.post(0, {"GET", "blocked"}, false, true, nullptr, &ready).valid());
    require(!owner.loans && ready.data() == buffer);
    require(owner.depth == Inbox::limit && owner.forwarded == Inbox::limit);
    for (size_t i = 0; i < replies.size(); ++i) {
        auto job = owner.pop();
        require(job && job->get && job->resp3 && job->origin == 0);
        // Popping a message does not release admission until the reply
        // is ready, even if the originating client has disconnected.
        if (!i)
            require(!owner.post(0, {"SET", "blocked", "write"}, false, false).valid());
        --owner.inflight;
        std::get<ReplyPromise>(job->reply).set_value(std::move(job->args[1]));
        require(replies[i].get() == std::to_string(i));
    }
    require(!owner.pop() && !owner.depth && !owner.inflight);
    require(owner.post(0, {"GET", "new"}, false, true).valid());
}

void reply_loans() {
    ReactorGroup peers(2);
    auto& owner = peers.inboxes[1];
    std::string out;
    auto skipped = [&](bool get) {
        auto* data = out.data();
        auto bytes = out;
        auto future = owner.post(0, get ? Args{"GET", "k"} : Args{"SET", "k", "v"},
                                 false, get, nullptr, &out);
        auto job = owner.pop();
        require(future.valid() && job && !owner.loans && job->spare.empty());
        require(out == bytes && out.data() == data);
        std::get<ReplyPromise>(job->reply).set_value("ok");
        --owner.inflight;
        require(future.get() == "ok");
    };
    skipped(true); // small string
    out.reserve(20000);
    skipped(true); // previous MGET
    std::string{}.swap(out);
    out.reserve(8201);
    skipped(false);
    out += "+PONG\r\n";
    skipped(true); // unsent pipeline prefix
    out.clear();
    auto* buffer = out.data();
    auto future = owner.post(0, {"GET", "k"}, false, true, nullptr, &out);
    auto job = owner.pop();
    require(job && job->spare.data() == buffer && out.empty() && owner.loans == 1);
    ReplyTarget target;
    target.output.swap(job->spare);
    std::string value(8192, 'x');
    std::array<View, 1> pieces{value};
    append_bulk(target.output, pieces);
    require(target.output.data() == buffer);
    std::get<ReplyPromise>(job->reply).set_value(std::move(target.output));
    --owner.inflight;
    out = future.get();
    require(out.data() == buffer && out == bulk(value));

    // The origin can abandon its future and reuse the socket slot. The
    // pending job still has exclusive access to the original allocation.
    out.clear();
    require(owner.post(0, {"GET", "k"}, true, true, nullptr, &out).valid());
    out = "+OK\r\n";
    auto dropped = owner.pop();
    require(dropped && dropped->spare.data() == buffer && owner.loans == 2);
    append_bulk(dropped->spare, pieces);
    std::get<ReplyPromise>(dropped->reply).set_value(std::move(dropped->spare));
    --owner.inflight;
    require(out == "+OK\r\n" && !owner.depth && !owner.inflight);
}

void exercise() {
    Media io;
    Engine db(io, 64, true);
    std::string key(256, '\0'), value(8192, 'v');
    db.put({"packed", "hello"});
    db.put({key, value});
    db.put({"expired", "gone", 1});
    db.put({"next", "here"});
    db.commit();
    auto profile = std::make_unique<ReadProfile>();
    Reactor r(io, db, profile.get(), "durable", 10, 2);
    ReplyTarget a, b, writer;
    send(r, a, {"get", key});
    send(r, b, {"GET", "packed"});
    require(a.awaiting_reply && b.awaiting_reply && r.timeout_ms() == 0);
    // Saturation completes the second read before the first and reuses only
    // that slot. Expiry is evaluated at admission and observes RESP3.
    ReplyTarget third;
    send(r, third, {"GET", "expired"}, true);
    require(!b.awaiting_reply && b.output == bulk("hello") && a.awaiting_reply &&
            third.awaiting_reply);
    require(r.full == 1 && r.peak == 2 && r.submitted == 3);
    auto before = io.barriers;
    send(r, writer, {"SET", key, "new"});
    require(!a.awaiting_reply && a.output == bulk(value) && third.output == "_\r\n");
    require(writer.output == "+OK\r\n" && io.barriers == before + 2 && io.order.empty());
    require(profile->total.samples.count == 3);
    // Detach and reuse the exact same target address before the first DMA completes.
    a.output.clear();
    send(r, a, {"GET", key});
    r.disconnect(a);
    send(r, a, {"GET", "next"});
    send(r, writer, {"TOWER.CHECKPOINT"});
    require(!a.awaiting_reply && a.output == bulk("here") && profile->total.samples.count == 4);
    send(r, a, {"GET", key});
    for (int i = 0; i < 100 && db.copying(); ++i)
        r.advance();
    require(db.cleaned == 1 && io.order.empty() && a.output == bulk("here") + bulk("new"));
    // A mismatched candidate must fall back to probing the full key.
    auto plan = db.plan_get(key).value();
    auto data = io.read(plan.block, plan.pages);
    PageViews pages{};
    for (size_t i = 0; i < plan.pages; ++i)
        pages[i] = View(data).substr(i * page, page);
    require(db.inspect_get(plan, "next", 0, pages).state == Engine::Candidate::collision);
    bool failed = false;
    try {
        pages[0].remove_suffix(1);
        db.inspect_get(plan, key, 0, pages);
    } catch (const std::runtime_error&) {
        failed = true;
    }
    require(failed);
    send(r, b, {"GET", key});
    r.shutdown();
    require(!b.awaiting_reply && io.order.empty() && b.output == bulk("hello") + bulk("new"));
    Engine recovered(io, 64);
    require(recovered.get(key, 0)->value == "new");
}

void page_boundaries() {
    struct Case {
        size_t offset, key, value;
    };
    for (auto [off, k, v] : {Case{4080, 256, 4096}, Case{3977, 256, 4096},
                             Case{4000, 256, 0}, Case{0, 256, 8192}, Case{0, 1, 4076},
                             Case{0, 1, 4077}, Case{0, 1, 4078}, Case{0, 1, 4079}}) {
        Media io;
        Engine db(io, 64, true);
        std::string key(k, '\0'), value(v, '\0');
        key.back() = char(0xff);
        for (size_t i = 0; i < v; ++i)
            value[i] = char(i % 251);
        if (off)
            db.put({"p", std::string(off - 21, 'p')});
        db.put({key, value});
        db.commit();
        io.configure_cache(16);
        Reactor r(io, db, nullptr, "durable", 10, 2);
        ReplyTarget t;
        t.output = "prior\r\n";
        std::string expected = "$" + std::to_string(v) + "\r\n" + value + "\r\n";
        send(r, t, {"GET", key});
        require(t.awaiting_reply);
        r.advance();
        require(!t.awaiting_reply && io.released == 1 && t.output == "prior\r\n" + expected);
        send(r, t, {"GET", key}, true);
        require(!t.awaiting_reply && r.submitted == 1 && t.output == "prior\r\n" + expected + expected);
        io.configure_cache(0);
        require(t.output == "prior\r\n" + expected + expected);
    }
    // A bad payload or either half of a split CRC must release the DMA
    // slot without publishing any bytes to the socket or the page cache.
    for (size_t byte : {32ul, page - 1, page}) {
        Media io;
        Engine db(io, 64, true);
        db.put({"k", std::string(4077, 'x')});
        db.commit();
        io.configure_cache(16);
        Reactor r(io, db, nullptr, "durable", 10, 2);
        ReplyTarget t;
        send(r, t, {"GET", "k"});
        io.data[0].at(byte) ^= 1;
        bool failed = false;
        try {
            r.advance();
        } catch (const std::runtime_error& e) {
            failed = View(e.what()) == "record CRC32C";
        }
        require(failed && io.released == 1 && t.output.empty() && !io.cached_pages(2, 1));
    }
}

void shared_gets(bool enabled, bool sectors = false, bool extra = false) {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    std::string key(256, '\0'), prior(8192, 'x');
    db.put({key, prior, 1001});
    db.commit();
    VirtualClock::State clock;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 4, true, true, {clock},
                                 true, 1, true, false, true);
    if (enabled)
        r.enable_shared_gets();
    if (sectors) {
        io.sector = 512;
        r.enable_sector_gets();
    }
    ReplyTarget before, also, expired, resp3, writer, after;
    send(r, before, {"GET", key});
    send(r, also, {"GET", key});
    ++clock.wall;
    send(r, expired, {"GET", key});
    send(r, resp3, {"GET", key}, true);
    send(r, writer, {"SET", key, "new"});
    send(r, after, {"GET", key});
    require(r.peak == 4 && r.waiting() == 2 && io.order.size() == (enabled ? 1u : 4u));
    require(r.submitted == io.order.size() && r.shared_gets == (enabled ? 3u : 0u));
    require(r.shared_get_pages == 3 * r.shared_gets);
    require(r.trimmed_gets == (sectors ? r.submitted : 0));
    require(r.get_bytes_saved == 3584 * r.trimmed_gets);
    if (extra) {
        io.hold_slot = io.order.back();
        require(!r.poll_gets_before_service() && r.extra_get_polls == 1 && !r.useful_get_polls);
        io.hold_slot = SIZE_MAX;
        for (int i = 0; i < 4 && !io.order.empty(); ++i)
            require(r.poll_gets_before_service());
        require(!r.poll_gets_before_service() && r.useful_get_polls == (enabled ? 1u : 4u) &&
                r.extra_get_polls == 1 + r.useful_get_polls && r.extra_get_completions == 4);
        require(r.waiting() == 2 && io.sequence.empty());
    } else {
        for (int i = 0; i < 4 && !io.order.empty(); ++i)
            r.advance();
    }
    require(io.released == (enabled ? 1u : 4u) && before.output == bulk(prior) &&
            also.output == bulk(prior) && expired.output == "$-1\r\n" && resp3.output == "_\r\n");
    require(writer.output.empty() && after.output.empty());
    r.shutdown();
    require(writer.output == "+OK\r\n" && after.output == bulk("new"));
    Engine cold(io, 32, false, Engine::Format::ring);
    require(cold.get(key, clock.wall)->value == "new");
}

void shared_packed(bool collision, bool sectors = false) {
    Media io;
    Engine db(io, 4, true);
    // These keys have the same home slot and tag at this capacity.
    // In one case the correct second record lives outside the DMA.
    db.put({"88274", "first"});
    if (collision)
        db.commit();
    db.put({"45500", "second"});
    db.put({"other", "third"});
    db.commit();
    if (!sectors)
        io.configure_cache(16);
    Reactor r(io, db, nullptr, "durable", 10, 4);
    r.enable_shared_gets();
    if (sectors) {
        io.sector = 512;
        r.enable_sector_gets();
    }
    ReplyTarget a, b, c;
    send(r, a, {"GET", "88274"});
    send(r, b, {"GET", "45500"});
    send(r, c, {"GET", "other"});
    require(r.submitted == (collision ? 2u : 1u) && r.shared_gets + r.submitted == 3);
    r.shutdown();
    require(a.output == bulk("first") && b.output == bulk("second") && c.output == bulk("third"));
    require(io.released == r.submitted && io.order.empty());
    if (sectors) {
        require(r.trimmed_gets == r.submitted && r.get_bytes_saved == r.submitted * (page-512));
        return;
    }
    // Each cache hit has its own reply even after DMA was poisoned.
    a.output.clear();
    send(r, a, {"GET", "88274"});
    require(!a.awaiting_reply && a.output == bulk("first") && r.cached_gets == 1);
}

void compact_chain(bool oldest, bool sectors, bool detach, bool dense, bool extra = false) {
    Media io;
    io.oldest_first = oldest;
    Engine db(io, dense ? 34 : 32, true, Engine::Format::ring, {},
              dense ? Engine::RingIndex::dense : Engine::RingIndex::compact);
    // Same home (39 of 40) and compact tag, all four full hashes distinct.
    std::string keys[4];
    size_t n = 0;
    for (uint64_t id : {98378, 183250, 216948, 248846}) {
        auto& key = keys[n++];
        key.resize(256);
        for (int j = 0; j < 8; ++j)
            key[248 + j] = char(id >> (8 * j));
        if (n < 4) {
            db.put({key, std::string(8192, char(n)), n == 2 ? 1001u : 0u});
            db.commit();
        }
    }
    VirtualClock::State clock;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 4, false, false, {clock});
    r.enable_shared_gets();
    if (sectors) {
        io.sector = 512;
        r.enable_sector_gets();
    }
    io.forbid_sync = true;
    ReplyTarget a, b, c, d;
    send(r, a, {"GET", keys[0]});
    send(r, b, {"GET", keys[1]});
    send(r, c, {"GET", keys[2]});
    send(r, d, {"GET", keys[3]}, true);
    require(r.submitted == 1 && r.shared_gets == 3);
    if (detach)
        r.disconnect(c);
    clock.wall = 1002; // TTL decisions must survive follow-up reads.
    if (extra) {
        for (int i = 0; i < 8 && !io.order.empty(); ++i)
            r.poll_gets_before_service();
        require(io.order.empty() && r.extra_get_completions == 4 && r.extra_get_polls == io.released);
    }
    r.shutdown();
    io.forbid_sync = false;
    require(a.output == bulk(std::string(8192, 1)) && b.output == bulk(std::string(8192, 2)));
    require(c.output == (detach ? "" : bulk(std::string(8192, 3))) && d.output == "_\r\n");
    require(r.submitted == (detach ? 4u : 6u) && io.released == r.submitted && io.order.empty());
    // The same DMA slot now changes from the alias to the requested key.
    // A short second transfer must fail without a partial reply or a miss.
    if (!detach) {
        ReplyTarget retry;
        io.forbid_sync = true;
        send(r, retry, {"GET", keys[2]});
        if (extra)
            require(!r.poll_gets_before_service()); // alias, no completed GET
        else
            r.advance();
        require(r.submitted == 8 && io.released == 7 && io.order.size() == 1);
        io.truncate_slot = io.order.front();
        try {
            if (extra)
                r.poll_gets_before_service();
            else
                r.advance();
            require(false);
        } catch (const std::runtime_error& e) {
            require(View(e.what()) == "invalid DMA read size");
        }
        require(retry.output.empty() && io.released == 8 && io.order.empty());
        io.forbid_sync = false;
    }
}

void sector_slices(Engine::Format format) {
    Media io;
    io.sector = 512;
    Engine db(io, 32, true, format);
    const std::string x(555, 'x'), y(150, 'y'), z(160, 'z'), wide(8192, 'b');
    db.put({"x", x});
    db.put({"y", y});
    db.put({"z", z});
    db.commit();
    db.put({"a", std::string(3800, 'a')});
    db.put({"b", wide});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 8);
    r.enable_sector_gets();
    r.enable_shared_gets();
    ReplyTarget first, detached, last, large;
    send(r, first, {"GET", "x"});
    send(r, detached, {"GET", "y"});
    send(r, last, {"GET", "z"});
    // x covers [0,1536), y and z cover [512,1536) on the same page.
    require(io.data[0].size() == 1536 && io.data[1].size() == 1024 &&
            io.blocks_read[0] == io.blocks_read[1] && r.shared_gets == 1);
    r.disconnect(detached);
    send(r, large, {"GET", "b"});
    require(io.data[3].size() == 8704 && r.submitted == 3 && r.trimmed_gets == 3);
    require(r.get_bytes_saved == 5 * page - 1536 - 1024 - 8704);
    r.shutdown();
    require(first.output == bulk(x) && last.output == bulk(z) && detached.output.empty() &&
            large.output == bulk(wide) && io.released == 3);
    io.sector = page;
    Reactor full(io, db, nullptr, "durable", 10, 8);
    full.enable_sector_gets();
    ReplyTarget untrimmed;
    send(full, untrimmed, {"GET", "b"});
    require(io.data[0].size() == 3 * page && !full.trimmed_gets && !full.get_bytes_saved);
    full.shutdown();
    require(untrimmed.output == bulk(wide));
}

void shared_sparse() {
    Media io;
    Engine db(io, 32, true);
    db.put({"a", std::string(8192, 'a')});
    db.commit();
    db.put({"b", "second"});
    db.commit();
    io.oldest_first = true;
    Reactor r(io, db, nullptr, "durable", 10, 4);
    r.enable_shared_gets();
    ReplyTarget first, source, detached, live, reused;
    send(r, first, {"GET", "a"});
    send(r, source, {"GET", "b"});
    send(r, detached, {"GET", "b"});
    r.advance();
    require(io.released == 1 && source.awaiting_reply && detached.awaiting_reply);
    // A follower now sits below the source slot. Reuse two targets
    // before the transfer completes, including the source's target.
    send(r, live, {"GET", "b"});
    r.disconnect(source);
    r.disconnect(detached);
    send(r, source, {"GET", "missing"}, true);
    send(r, detached, {"GET", "a"});
    require(r.shared_gets == 2 && r.submitted == 3 && io.order.size() == 2);
    r.advance();
    require(live.output == bulk("second") && source.output == "_\r\n" && detached.awaiting_reply);
    send(r, reused, {"GET", "a"});
    r.shutdown();
    require(r.shared_gets == 3 && r.shared_get_pages == 5 && io.released == 3 &&
            detached.output == first.output && reused.output == bulk(std::string(8192, 'a')));
}

void shared_bad_read(bool short_read, bool sectors = false) {
    Media io;
    Engine db(io, 16, true);
    db.put({"item", std::string(8192, 'x')});
    db.commit();
    if (!sectors)
        io.configure_cache(16);
    Reactor r(io, db, nullptr, "durable", 10, 8);
    r.enable_shared_gets();
    if (sectors) {
        io.sector = 512;
        r.enable_sector_gets();
    }
    ReplyTarget readers[8];
    for (auto& t : readers)
        send(r, t, {"GET", "item"});
    if (short_read)
        io.truncate_slot = 0;
    else
        io.data[0].at(page) ^= 1;
    try {
        r.advance();
        require(false);
    } catch (const std::runtime_error& e) {
        require(View(e.what()) == (short_read ? "invalid DMA read size" : "record CRC32C"));
    }
    require(r.submitted == 1 && r.shared_gets == 7 && io.released == 1 && !io.cached_pages(2, 1));
    for (auto& t : readers)
        require(t.output.empty());
}

void cached() {
    Media io;
    Engine db(io, 64, true);
    std::string key(256, '\0'), value(8192, 'v');
    db.put({key, value});
    db.put({"packed", "hello"});
    db.put({"expired", "gone", 1});
    db.put({"cold", std::string(8192, 'x')});
    db.commit();
    io.configure_cache(16);
    auto profile = std::make_unique<ReadProfile>();
    Reactor r(io, db, profile.get(), "durable", 10, 2);
    ReplyTarget a, b, hot, writer;
    auto plan = db.plan_get(key).value();
    require(plan.pages == 3);
    io.read(plan.block); // Only the first page is resident.
    send(r, a, {"GET", key});
    require(a.awaiting_reply && io.data[0].size() == 3 * page && io.cache_misses == 4);
    r.advance();
    require(a.output == bulk(value) && io.cache_hits == 0);
    auto storage = profile->storage.samples.sum;
    send(r, a, {"GET", "packed"});
    send(r, b, {"GET", "cold"});
    send(r, hot, {"GET", key});
    send(r, hot, {"GET", "missing"}, true);
    require(hot.output == bulk(value) + "_\r\n" && !hot.awaiting_reply && a.awaiting_reply &&
            b.awaiting_reply);
    require(io.cache_hits == 3 && io.cache_misses == 8 && io.order.size() == 2);
    require(r.cached_gets == 1 && r.unplanned_gets == 1);
    require(r.full == 0 && r.submitted == 3 && profile->storage.samples.sum == storage);
    r.disconnect(b);
    send(r, writer, {"SET", key, "new"});
    require(a.output == bulk(value) + bulk("hello") && b.output.empty());
    send(r, b, {"GET", "cold"});
    send(r, b, {"GET", "expired"});
    send(r, b, {"GET", key});
    require(b.output == bulk(std::string(8192, 'x')) + "$-1\r\n" + bulk("new"));
    require(r.submitted == 3 && profile->total.samples.count == 7);
    // Rotate through both banks and reuse the original block addresses.
    for (int pass = 0; pass < 2; ++pass) {
        value[0] = char(pass);
        send(r, writer, {"SET", key, value});
        send(r, writer, {"TOWER.CHECKPOINT"});
        while (db.copying())
            r.advance();
        ReplyTarget fresh;
        send(r, fresh, {"GET", key});
        r.shutdown();
        require(fresh.output == bulk(value));
    }
    require(db.cleaned == 2);
}

// A cache smaller than the live set forces eviction during overwrites and
// bank reuse. Check replies against an independent per-key version history.
void churn(View mode, bool overlap = false, bool async_writes = false, bool yield = false,
           bool budgets = false, bool checkpoint = false, bool defer = false, bool probes = false,
           bool appends = false, bool reclaim = false, bool coalesce = false,
           ResumeGets resume = ResumeGets::off, bool combine_reads = false) {
    Media io;
    // With only 16 keys the larger fixture hardly ever moves live records.
    if (coalesce)
        io.blocks = 72;
    auto format = reclaim ? Engine::Format::ring : Engine::Format::banks;
    Engine db(io, 32, true, format);
    io.configure_cache(8);
    if (defer)
        db.defer_mirrors();
    Reactor r(io, db, nullptr, mode, 10, 2, overlap, async_writes, {}, yield, 1, budgets,
              checkpoint, probes, appends, reclaim, coalesce);
    if (resume != ResumeGets::off)
        r.enable_resume_gets(resume);
    if (combine_reads)
        r.enable_coalesced_reclaim_reads();
    std::mt19937 rng(704);
    std::array<std::optional<std::string>, 16> values;
    std::array<ReplyTarget, 8> clients;
    std::array<std::string, 8> expected;
    constexpr size_t sizes[] = {0, 64, 4096, 8192};
    for (size_t op = 0; op < 10000; ++op) {
        size_t id = rng() % values.size(), index = op % clients.size();
        auto& client = clients[index];
        while (client.awaiting_reply)
            r.advance();
        require(client.output == expected[index]);
        client.output.clear();
        auto& value = values[id];
        std::string key(256, char(id));
        auto choice = rng() % 100;
        if (choice < 85) {
            send(r, client, {"GET", key});
            expected[index] = value ? bulk(*value) : "$-1\r\n";
        } else if (choice < 98) {
            value.emplace(sizes[rng() % 4], char(id));
            if (!value->empty())
                std::memcpy(value->data(), &op, sizeof(op));
            send(r, client, {"SET", key, *value});
            expected[index] = "+OK\r\n";
        } else {
            send(r, client, {"DEL", key});
            expected[index] = value ? ":1\r\n" : ":0\r\n";
            value.reset();
        }
        if (op % 4 == 3)
            r.advance();
    }
    r.shutdown();
    for (size_t i = 0; i < clients.size(); ++i)
        require(!clients[i].awaiting_reply && clients[i].output == expected[i]);
    require(db.cleaned > 2 && r.peak == 2 && io.cache_hits && io.cache_misses);
    require((yield || budgets) ? (!r.full && r.read_yields) : (r.full && !r.read_yields));
    require(bool(r.read_budget_stops + r.group_budget_stops) == budgets);
    require(!r.copy_inflight() && io.order.empty() && bool(r.copy_reads) == (checkpoint || reclaim));
    if (reclaim) {
        require(r.reclaim_commits == db.cleaned && r.reclaim_extents && r.copy_peak <= 5);
        require(db.ring_stats.wraps && db.ring_stats.skipped_pages);
        require(r.reclaim_writes && (coalesce ? r.reclaim_writes < r.reclaim_extents
                                              : r.reclaim_writes == r.reclaim_extents));
    }
    require(bool(r.reclaim_reads_saved) == combine_reads);
    require(bool(db.checkpoints.deferred) == defer);
    require(bool(r.probe_reads) == probes);
    require(!r.shadow_pending() && bool(r.append_batches) == appends);
    require(std::erase(io.sequence, 'S') == r.append_extents);
    if (overlap) {
        require(r.commits && r.overlapped && r.completed_during_commit && r.deferred);
        require(io.sequence.size() == r.data_writes + r.reclaim_writes +
                                      3 * (r.commits + r.reclaim_commits));
        for (size_t i = 0; i < io.sequence.size();) {
            if (!reclaim)
                require((io.sequence[i] == 'D') == async_writes);
            while (i < io.sequence.size() && io.sequence[i] == 'D')
                ++i;
            require(io.sequence.substr(i, 3) == "FWF");
            i += 3;
        }
    }
    io.configure_cache(0);
    Engine recovered(io, 32, false, format);
    for (size_t i = 0; i < values.size(); ++i) {
        auto record = recovered.get(std::string(256, char(i)), 0);
        require(record.has_value() == values[i].has_value());
        if (record)
            require(record->value == *values[i]);
    }
}

// Exercise full-width block arithmetic through the real descriptor, replay,
// GET and cleaner paths. Only five live records are materialized per case.
void high_ring_addresses(bool combine_reads = false) {
    constexpr auto ring = Engine::Format::ring;
    constexpr uint64_t spans[] = {300'000'000'000, 400'000'000'000, max_bank_bytes / page};
    for (auto span : spans) {
        for (size_t gap = 0; gap <= 2; ++gap) {
            Media io;
            io.blocks = span + 2;
            io.slice = NamespaceSlice{64 * io.blocks + 63, 64, 63};
            Engine::preflight_slice(io, true, ring);
            { Engine seed(io, 16, true, ring); }
            // An empty retained interval can start anywhere. Position it
            // just before the wrap without writing hundreds of billions of pages.
            auto desc = io.read(1);
            auto put = [&](size_t at, uint64_t value, size_t bytes) {
                for (size_t i = 0; i < bytes; ++i)
                    desc[at + i] = char(value >> (i * 8));
            };
            put(16, span - 4 - gap, 8);
            put(page - 4, crc32c::compute(View(desc).substr(0, page - 4)), 4);
            io.write(1, desc);
            const std::string key(256, '\xff'), value(8192, 'v');
            {
                Engine seed(io, 16, false, ring);
                seed.put({"first", "one page"});
                seed.commit();
                seed.put({key, value, UINT64_MAX});
                for (auto k : {"c", "d", "e"})
                    seed.put({k, value});
                seed.commit();
                require(seed.gap_pages() == gap && seed.pages() == 13 + gap);
            }
            Engine::preflight_slice(io, false, ring);
            auto f = Engine::file_image(io);
            require(f.first == io.blocks - 4 - gap && f.pages == 4 &&
                    f.low_pages == 9 && f.format == ring);
            Media flat;
            flat.blocks = io.blocks;
            for (size_t i = 0; i < f.pages; ++i)
                flat.write(f.first + i, io.read(f.first + i));
            for (size_t i = 0; i < f.low_pages; ++i)
                flat.write(2 + i, io.read(2 + i));
            flat.write(f.slot, f.descriptor);
            Engine restored(flat, 16, false, ring);
            require(restored.get(key, 0)->value == value && restored.get("e", 0)->value == value);
            Engine db(io, 16, false, ring);
            auto plan = db.plan_get(key);
            require(plan && plan->block == io.blocks - gap - 3 && plan->pages == 3);
            require(position(plan->address) == (span - gap - 3) * page && (plan->address & has_ttl));
            db.checkpoint();
            Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
                      1, false, false, false, false, true);
            io.forbid_sync = true;
            if (combine_reads)
                r.enable_coalesced_reclaim_reads();
            r.advance();
            const auto transfers = combine_reads ? 2 : 5;
            require(r.copy_inflight() == transfers && r.copy_peak == transfers);
            if (combine_reads) {
                require(io.order == std::vector<size_t>{2, 4} && r.reclaim_reads_saved == 3);
                require(io.data[2].size() == 4 * page && io.data[4].size() == 8 * page);
                r.advance(); // Low run first, no retirement or publication yet.
                require(r.copy_inflight() == 1 && io.sequence.empty() && io.order.back() == 2);
            }
            ReplyTarget high, low;
            send(r, high, {"GET", key});
            send(r, low, {"GET", "c"});
            r.shutdown();
            require(high.output == bulk(value) && low.output == bulk(value));
            require(db.ring_stats.released_padding == gap && !db.gap_pages() &&
                    r.reclaim_commits == 1 && db.checkpoints.retired_pages == 10);
            io.forbid_sync = false;
            Engine reopened(io, 16, false, ring);
            auto moved = reopened.get(key, 0);
            require(moved && moved->expires == UINT64_MAX && moved->value == value);
            require(reopened.plan_get(key)->block == 12 && reopened.size() == 5);
            require(reopened.get("first", 0)->value == "one page");
            for (auto k : {"c", "d", "e"})
                require(reopened.get(k, 0)->value == value);
        }
    }
    Media too_large;
    too_large.blocks = max_bank_bytes / page + 3;
    bool refused = false;
    try {
        Engine invalid(too_large, 16, true, ring);
    } catch (const std::invalid_argument&) {
        refused = true;
    }
    require(refused && !too_large.writes);
}

void wrap_relocation() {
    constexpr auto ring = Engine::Format::ring;
    for (size_t gap = 0; gap <= 2; ++gap) {
        Media io;
        io.blocks = max_bank_bytes / page + 2;
        { Engine seed(io, 16, true, ring); }
        // Five three-page records leave room for two full relocations at
        // the high end. The other two must start after the descriptors.
        auto desc = io.read(1);
        auto put = [&](size_t at, uint64_t value, size_t bytes) {
            for (size_t i = 0; i < bytes; ++i)
                desc[at + i] = char(value >> (i * 8));
        };
        put(16, io.blocks - 2 - 15 - 6 - gap, 8);
        put(page - 4, crc32c::compute(View(desc).substr(0, page - 4)), 4);
        io.write(1, desc);
        Engine db(io, 16, false, ring);
        for (auto k : {"a", "b", "c", "d", "e"})
            db.put({k, std::string(8192, k[0])});
        db.commit();
        Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
                  1, false, false, false, false, true, true);
        db.checkpoint();
        io.forbid_sync = true;
        while (io.sequence.empty())
            r.advance();
        require(io.slot == io.blocks - gap - 6 && io.submitted_bytes.size() == 6 * page);
        while (io.sequence == "D")
            r.advance();
        require(io.slot == 2 && io.submitted_bytes.size() == 6 * page);
        r.shutdown();
        require(io.sequence == "DDFWF" && db.gap_pages() == gap);
        require(r.reclaim_commits == 1 && r.reclaim_extents == 4 && r.reclaim_writes == 2);
        io.forbid_sync = false;
        Engine reopened(io, 16, false, ring);
        for (auto k : {"a", "b", "c", "d", "e"})
            require(reopened.get(k, 0)->value == std::string(8192, k[0]));
    }
}

void async_reclamation(bool coalesce = false, bool combine_reads = false) {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    const std::string value(8192, 'v');
    for (auto k : {"a", "b", "c", "d", "e"})
        db.put({k, value});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true, 1, false,
              false, false, false, true, coalesce);
    if (combine_reads)
        r.enable_coalesced_reclaim_reads();
    auto epoch = db.epoch();
    db.checkpoint();
    io.hold_copy = io.forbid_sync = true;
    r.advance();
    const size_t reads = combine_reads ? 1 : 4;
    require(r.copy_inflight() == reads && r.reclaiming() && !io.submitted);
    require(r.reclaim_reads_saved == 4 - reads);
    if (combine_reads)
        require(io.data[2].size() == 12 * page);
    ReplyTarget set, after, before, independent, relocated, unrelated, queued;
    send(r, before, {"GET", "a"});
    send(r, set, {"SET", "a", "new"});
    send(r, after, {"GET", "a"});
    send(r, independent, {"GET", "e"});
    r.advance();
    r.advance();
    require(before.output == bulk(value) && independent.output == bulk(value));
    require(r.waiting() == 2 && r.copy_inflight() == reads && !io.submitted);
    send(r, queued, {"GET", "e"});
    require(r.copy_yields == 1 && r.waiting() == 3);
    io.hold_copy = false;
    while (r.copy_inflight())
        r.advance();
    require(io.sequence == "D" && db.cleaned == 0);
    send(r, relocated, {"GET", "b"});
    send(r, unrelated, {"GET", "e"});
    require(relocated.output == bulk(value) && unrelated.awaiting_reply);
    r.advance();
    require(unrelated.output == bulk(value) && r.completed_during_reclaim == 4);
    while (io.current_stage() != AsyncCommit::Stage::final_flush)
        r.advance();
    require(io.sequence == (coalesce ? "DFWF" : "DDDDFWF") && db.epoch() == epoch && db.cleaned == 0);
    require(r.gets_during_reclaim == 4 && r.reclaim_inline_gets == 1);
    require(set.awaiting_reply && after.awaiting_reply && queued.awaiting_reply);
    io.forbid_sync = false;
    while (!r.reclaim_commits)
        r.advance();
    require(db.cleaned == 1 && db.epoch() == epoch + 1 && r.reclaim_extents == 4);
    require(r.reclaim_writes == (coalesce ? 1 : 4));
    r.disconnect(set);
    r.shutdown();
    require(set.output.empty() && after.output == bulk("new") && queued.output == bulk(value));
    require(!r.reclaiming() && io.order.empty());
    Engine recovered(io, 32, false, Engine::Format::ring);
    require(recovered.get("a", 0)->value == "new" && recovered.get("e", 0)->value == value);
}

// Validate both completion orders, including a check submitted by a new
// arrival after the cleaner is already writing. A dependent GET must never
// see the value between the two publications.
void reclaim_probe(bool slow, bool detached, bool late, bool timed) {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    const std::string key(256, '\0'), old(8192, 'o'), next(8192, 'n');
    for (auto k : {"a", "b", "c", "d", "other"})
        db.put({k, old});
    db.put({key, old});
    db.commit();
    const auto epoch = db.epoch();
    VirtualClock::State time{1, 1000};
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, true, false, true, true);
    r.enable_reclaim_probes();
    r.enable_early_probes();
    r.enable_async_ttl_sets(timed, timed);
    db.checkpoint();
    io.forbid_sync = true;
    r.advance();
    require(r.copy_inflight() && !io.submitted);
    ReplyTarget writer, after, independent;
    RequestTrace trace{1, 0, false};
    if (!detached)
        writer.request = &trace;
    auto enqueue = [&] {
        send(r, writer, timed ? Args{"SET", key, next, "PX", "5"} : Args{"SET", key, next});
        if (detached)
            r.disconnect(writer);
        send(r, after, {"GET", key});
    };
    if (!late)
        enqueue();
    while (r.copy_inflight())
        r.advance();
    if (late)
        enqueue();
    require(io.sequence == "D" && io.order == std::vector<size_t>{1});
    require(r.reclaim_probe_reads == 1 && r.probe_reads == 1 && !r.early_probe_reads);
    require(r.waiting() == 1 && db.unchanged(key) && r.ttl_probe_reads == timed);
    if (slow)
        io.hold_slot = 1;
    ++time.steady;
    r.advance();
    require(io.order.empty() != slow && db.unchanged(key));
    send(r, independent, {"GET", "other"});
    require(io.order.back() == 0);
    r.advance();
    require(independent.output == bulk(old) && r.gets_during_probe == 1);
    time.wall += 20;
    while (!r.reclaim_commits) {
        require(db.unchanged(key) && db.epoch() == epoch && writer.output.empty() && after.output.empty());
        ++time.steady;
        r.advance();
    }
    require(r.reclaim_probe_ready == !slow && db.epoch() == epoch + 1);
    if (slow) {
        require(db.unchanged(key) && io.sequence == "DFWF");
        io.hold_slot = SIZE_MAX;
        ++time.steady;
        r.advance();
    }
    require(!db.unchanged(key) && io.sequence == "DFWFD" && after.output.empty());
    if (!detached) {
        require(trace.issued == trace.probe_start && trace.probe_start < trace.probe_done);
        require(trace.probe_done <= trace.submitted && trace.submitted == VirtualClock{time}.now());
        io.observe = &writer;
    }
    r.shutdown();
    io.forbid_sync = false;
    require(writer.output == (detached ? "" : "+OK\r\n") && after.output == bulk(next));
    require(io.sequence == "DFWFDFWF" && io.order.empty() && r.commits == 1);
    Engine opened(io, 32, false, Engine::Format::ring);
    require(opened.epoch() == epoch + 2 && opened.get(key, 1024)->value == next);
    require(bool(opened.get(key, 1025)) != timed);
    require(opened.get("a", 0)->value == old && opened.get("other", 0)->value == old);
}

// A queued SET can share a descriptor with relocation. Test a key
// inside and outside the prefix, an absent key and a detached writer.
void joined_cleanup(bool inside, bool insert, bool detach, bool oldest, bool cached, bool pack = false) {
    Media io;
    Engine db(io, 65, true, Engine::Format::ring, {}, Engine::RingIndex::dense);
    const std::string key = insert ? std::string(256, '\0') : inside ? "0" : "61";
    const std::string old(8192, 'x'), next(insert ? 37 : pack ? 512 : 8192, 'y');
    if (pack)
        db.enable_reclaim_packing(true, true);
    if (cached)
        db.configure_overwrite_cache(1 << 20);
    for (int i = 0; i < 64; ++i)
        db.put({std::to_string(i), old});
    db.commit();
    require(db.needs_cleaning());
    VirtualClock::State time{1, 1000};
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, true, false, true, true);
    r.enable_join_reclaim_set();
    r.enable_reclaim_probes();
    if (pack)
        r.enable_reclaim_by_page(); // Joined SETs still own a separate page allowance.
    r.enable_resume_gets(ResumeGets::maintenance);
    const auto epoch = db.epoch(), bytes = db.logical_bytes;
    io.forbid_sync = true;
    io.oldest_first = oldest;
    r.advance();
    require(r.copy_inflight() == 4);
    ReplyTarget writer, dependent, unrelated, late;
    send(r, writer, {"SET", key, next});
    require(r.reclaim_set_probes == (!insert && !cached));
    if (detach)
        r.disconnect(writer);
    else
        io.observe = &writer;
    send(r, dependent, {"GET", key});
    send(r, unrelated, {"GET", "60"});
    for (int i = 0; i < 24 && !io.submitted; ++i)
        r.advance();
    require(io.submitted && writer.output.empty() && !db.unchanged(key));
    require(unrelated.output == bulk(old) && dependent.output.empty());
    send(r, late, {"GET", key});
    for (int i = 0; i < 32 && !r.reclaim_commits; ++i) {
        require(writer.output.empty() && dependent.output.empty() && late.output.empty());
        require(r.visible_counts() == std::pair<size_t, uint64_t>{64, bytes});
        require(db.epoch() == epoch && !r.reclaim_sets && !db.ring_stats.packed_sets);
        r.advance();
    }
    io.observe = nullptr;
    require(r.reclaim_sets == 1 && r.reclaim_commits == 1 && !r.commits && db.epoch() == epoch + 1);
    require(writer.output == (detach ? "" : "+OK\r\n"));
    require(io.sequence == (pack || (inside && !insert) ? "DFWF" : "DDFWF"));
    require(db.ring_stats.relocated == (inside && !insert ? 9u : 12u)-pack);
    require(db.ring_stats.packed_sets == pack && db.ring_stats.packed_pages_saved == pack);
    require(r.visible_counts().first == 64u + insert);
    r.shutdown();
    require(dependent.output == bulk(next) && late.output == bulk(next));
    io.forbid_sync = false;
    Engine recovered(io, 65, false, Engine::Format::ring);
    require(recovered.get(key, 0)->value == next && recovered.size() == 64u + insert);
    for (int i = 0; i < 64; ++i)
        if (std::to_string(i) != key)
            require(recovered.get(std::to_string(i), 0)->value == old);
}

// A short SET may start an extent even if no survivors follow it.
// Check a split between two packed sources and the exact header limit.
void packed_cleanup_layouts() {
    enum Layout { stale, split, last_header, beyond_header };
    for (auto layout : {stale, split, last_header, beyond_header}) {
        Media io;
        io.blocks = 64;
        Engine db(io, 64, true, Engine::Format::ring, {}, Engine::RingIndex::word,
                  false, layout != stale);
        db.enable_reclaim_packing(true, true);
        auto key = [](int id) { return std::string(256, char(id)); };
        const bool boundary = layout == last_header || layout == beyond_header;
        const std::string old(boundary ? 3821 : 128, 'o');
        const std::string next(boundary ? 3804 + (layout == beyond_header) : 128, 'n');
        int id = boundary ? 1 : 0;
        for (int group = 0; group < 4; ++group) {
            // A 404-byte SET and 19 surviving records fill two pages.
            // The second group supplies four records to the first page.
            int count = layout == split ? (group == 3 ? 2 : 6) : 1;
            for (int i = 0; i < count; ++i)
                db.put({key(layout == stale ? 0 : id++), old});
            db.commit();
        }
        const std::string large(8192, 'x');
        const int fillers = boundary ? 12 : 14;
        for (int i = 0; i < fillers; ++i)
            db.put({std::to_string(i), large});
        db.commit();
        const auto before = db.pages();
        require(before == (boundary ? 44u : 46u) && db.needs_cleaning());
        VirtualClock::State time{1, 1000};
        BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                     true, 1, true, false, true, false, true, true);
        r.enable_join_reclaim_set();
        r.enable_reclaim_probes();
        io.forbid_sync = true;
        r.advance();
        ReplyTarget writer;
        send(r, writer, {"SET", key(0), next});
        for (int i = 0; i < 32 && !r.reclaim_commits; ++i)
            r.advance();
        require(writer.output == "+OK\r\n" && r.reclaim_sets == 1 && !r.commits);
        const bool shared = layout == split || layout == last_header;
        require(db.ring_stats.scanned == 4 && db.ring_stats.packed_sets == shared);
        require(db.ring_stats.repack_splits == (layout == split));
        require(db.ring_stats.packed_pages_saved == (layout == split ? 3u : shared));
        require(db.ring_stats.relocated == (boundary ? 8u - shared : size_t(shared)));
        require(position(db.plan_get(key(0))->address) == before * page);
        if (shared)
            require(position(db.plan_get(key(1))->address) == before * page + 276 + next.size());
        r.shutdown();
        io.forbid_sync = false;
        Engine cold(io, 64, false, Engine::Format::ring);
        require(cold.size() == size_t(fillers + std::max(1, id)) && cold.get(key(0), 0)->value == next);
        for (int i = 1; i < id; ++i)
            require(cold.get(key(i), 0)->value == old);
        for (int i = 0; i < fillers; ++i)
            require(cold.get(std::to_string(i), 0)->value == large);
    }
}

void cleanup_set_limits() {
    enum Case { collision, timed, manual, wide, tight, full, bad_read, later_alias };
    auto aliased = [](uint64_t id) {
        std::string key(256, 0);
        for (int i = 0; i < 8; ++i)
            key[248+i] = char(id >> (8*i));
        return key;
    };
    const std::string old(8192, 'o'), next(8192, 'n');
    for (auto test : {collision, timed, manual, wide, tight, full, bad_read, later_alias}) {
        Media io;
        io.blocks = test == wide ? 100 : 64;
        Engine db(io, test == full ? 15 : 34, true, Engine::Format::ring, {},
                  Engine::RingIndex::dense);
        auto key = test == full ? std::string("absent") : aliased(183250);
        if (test == later_alias) {
            // Two independent homes on either side of index wrap. A read
            // stops at 39. Insertion encounters the same tag at slot zero.
            auto tag = [](uint64_t h) { return uint16_t((h >> 32) ^ (h >> 56)); };
            require(hash_key("7") % 40 == 39 && tag(hash_key("7")) != tag(hash_key(key)));
            require(hash_key("10010208") % 40 == 0 && tag(hash_key("10010208")) == tag(hash_key(key)));
            db.put({"7", old});
            db.put({"10010208", old});
        } else {
            db.put({test == collision ? aliased(98378) : "other", old});
            db.put({test == full ? "old" : key, old});
        }
        for (int i = 2; i < (test == tight ? 18 : test == wide ? 24 : 15); ++i) {
            auto filler = std::to_string(i)+"z";
            if (test == later_alias) {
                for (int n = 0; hash_key(filler) % 40 != size_t(i); ++n)
                    filler = std::to_string(n)+"z";
            }
            db.put({filler, old});
        }
        db.commit();
        if (test == manual)
            db.checkpoint();
        VirtualClock::State time{1, 1000};
        BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                     true, 1, true, false, true, false, true, true);
        r.enable_join_reclaim_set();
        if (test == wide)
            r.enable_wide_reclaim();
        r.advance();
        ReplyTarget writer;
        send(r, writer, test == timed ? Args{"SET", key, next, "PX", "500"} : Args{"SET", key, next});
        require(r.reclaim_set_probes == (test == collision || test == bad_read));
        io.forbid_sync = true;
        if (test == bad_read) {
            io.truncate_slot = 2 + AsyncReader::copy_slots - 1;
            bool failed = false;
            try {
                r.advance();
            } catch (const std::runtime_error& e) {
                failed = View(e.what()) == "invalid overwrite DMA size";
            }
            require(failed && writer.output.empty() && !r.reclaim_commits && !io.submitted);
            continue;
        }
        for (int j = 0; j < 24 && !io.submitted; ++j)
            r.advance();
        require(io.submitted && db.unchanged(key) && writer.output.empty());
        io.forbid_sync = false;
        r.shutdown();
        require(r.reclaim_sets == 0 && !writer.output.empty());
        Engine cold(io, 34, false, Engine::Format::ring);
        const bool accepted = writer.output == "+OK\r\n";
        require(accepted == (test != full && test != tight));
        if (accepted)
            require(cold.get(key, 1000)->value == next && bool(cold.get(key, 1500)) != (test == timed));
        if (test == collision)
            require(cold.get(aliased(98378), 0)->value == old);
    }
}

void reclaim_probe_limits() {
    for (auto mode : {"disabled", "relocated", "conditional", "missing", "warm", "pressure",
                      "truncated", "failed", "barrier", "group"}) {
        const View kind(mode);
        Media io;
        Engine db(io, 96, true, Engine::Format::ring);
        const std::string old(8192, 'o');
        const int count = kind == "pressure" ? 80 : 6;
        for (int i = 0; i < count; ++i)
            db.put({std::to_string(i), old});
        db.commit();
        if (kind == "warm") {
            io.configure_cache(16);
            require(db.get("4", 0)->value == old);
        }
        VirtualClock::State time{1, 1000};
        BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 4, true, true, {time},
                                     true, 2, true, false, true, false, true, true, true);
        if (kind != "disabled")
            r.enable_reclaim_probes();
        if (kind == "group")
            r.enable_group_probes();
        db.checkpoint();
        r.advance();
        ReplyTarget writer, follower;
        std::string key = kind == "relocated" ? "0" : kind == "missing" ? "new" : "4";
        send(r, writer, kind == "conditional" ? Args{"SET", key, "new", "XX"} :
                                               Args{"SET", key, "new"});
        if (kind == "group")
            send(r, follower, {"SET", "5", "other"});
        while (r.copy_inflight())
            r.advance();
        if (kind == "truncated" || kind == "failed" || kind == "barrier") {
            require(r.reclaim_probe_reads == 1);
            if (kind == "truncated")
                io.truncate_slot = 3;
            if (kind == "failed")
                io.fail_read = true;
            if (kind == "barrier")
                io.fault = 7; // Failure completing the cleaner's final flush.
            bool failed = false;
            try {
                r.shutdown();
            } catch (const Fault&) {
                failed = kind != "truncated";
            } catch (const std::runtime_error& e) {
                failed = kind == "truncated" && View(e.what()) == "invalid overwrite DMA size";
            }
            require(failed && writer.output.empty() && !r.commits && db.unchanged(key));
            continue;
        }
        require(r.reclaim_probe_reads == (kind == "group"));
        r.shutdown();
        require(writer.output == "+OK\r\n" && db.get(key, 0)->value == "new");
        if (kind == "group")
            require(r.group_probe_reads == 1 && r.group_probe_joins == 1 && r.commits == 1 &&
                    follower.output == "+OK\r\n" && db.get("5", 0)->value == "other");
    }
}

enum class YieldCase { off, simple, group, disconnected, manual, pressure, tick, expiry, timed, conditional, read };

void yield_reclamation(YieldCase mode) {
    Media io;
    Engine db(io, 96, true, Engine::Format::ring);
    const bool expiry = mode == YieldCase::expiry, grouped = mode == YieldCase::group;
    const bool grant = grouped || mode == YieldCase::simple || mode == YieldCase::disconnected;
    const size_t count = mode == YieldCase::pressure ? 78 : 62;
    if (expiry)
        db.enable_expiry_budget(8);
    const std::string value(8192, 'v'), next(8192, 'n');
    for (size_t i = 0; i < count; ++i)
        db.put({std::to_string(i), value, (expiry && i == 15) ? 1001u : 0u});
    db.commit();
    if (mode == YieldCase::manual)
        db.checkpoint();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time}, true,
                                 grouped ? 2 : 1, true, false, false, false, true, true, grouped, expiry);
    if (mode != YieldCase::off)
        r.enable_yield_reclaim();
    io.hold_copy = true;
    ReplyTarget first, second, third, fourth, fifth;
    send(r, first, {"SET", "61", next});
    if (mode == YieldCase::timed)
        send(r, second, {"SET", "60", next, "PX", "500"});
    else if (mode == YieldCase::conditional)
        send(r, second, {"SET", "60", next, "XX"});
    else if (mode == YieldCase::read)
        send(r, second, {"GET", "61"});
    else
        send(r, second, {"SET", "60", next});
    if (mode == YieldCase::disconnected)
        r.disconnect(second);
    send(r, third, {"SET", "59", next});
    send(r, fourth, {"SET", "58", next});
    send(r, fifth, {"SET", "57", next});
    for (int i = 0; i < 32 && !r.commits; ++i)
        r.advance();
    require(first.output == "+OK\r\n" && r.commits == 1 && !r.reclaim_yields);
    require(second.output.empty() && r.waiting() == 4);
    // Expiration and timers can become due on the ACK handoff pass.
    if (mode == YieldCase::tick)
        time.steady = 10;
    if (expiry)
        ++time.wall;
    if (grant || expiry || mode == YieldCase::tick)
        require(!r.reclaiming() && !r.publishing());
    r.advance();
    if (grant) {
        require(r.publishing() && !r.reclaiming() && r.reclaim_yields == 1);
        for (int i = 0; i < 32 && r.commits < 2; ++i)
            r.advance();
        require(r.commits == 2 && r.reclaiming() && r.joined_sets == grouped);
        require(second.output == (mode == YieldCase::disconnected ? "" : "+OK\r\n"));
        require(third.output == (grouped ? "+OK\r\n" : ""));
        require(fourth.output.empty() && fifth.output.empty());
    } else {
        require(!r.reclaim_yields && r.commits == 1);
        require(r.reclaiming() || (expiry && r.expiring()));
    }
    require(!r.reclaim_commits && r.reclaim_yields == grant);
    io.hold_copy = false;
    if (grant) {
        for (int i = 0; i < 64 && r.commits < 3; ++i)
            r.advance();
        // One normal foreground turn follows successful reclamation.
        // Another grant is possible only after that reclamation.
        require(r.commits == 3 && r.reclaim_commits == 1 && r.reclaim_yields == 1);
        r.advance();
        require(r.reclaim_yields == (grouped ? 1u : 2u));
    }
    r.shutdown();
    require(third.output == "+OK\r\n" && fourth.output == "+OK\r\n");
    // All leading extents are live. Under pressure the fifth overwrite
    // would consume the reserve. It must leave the old value intact.
    const bool refused = mode == YieldCase::pressure;
    require(r.storage_refusals == refused);
    require(fifth.output == (refused ? "-OOM storage capacity reached\r\n" : "+OK\r\n"));
    if (mode == YieldCase::read)
        require(second.output == bulk(next));
    else
        require(second.output == (mode == YieldCase::disconnected ? "" : "+OK\r\n"));
    Engine reopened(io, 96, false, Engine::Format::ring);
    for (size_t i = 0; i < count; ++i) {
        auto record = reopened.get(std::to_string(i), time.wall);
        if (expiry && i == 15)
            require(!record);
        else {
            const bool changed = i >= (refused ? 58u : 57u) && i <= 61 && !(mode == YieldCase::read && i == 60);
            require(record && record->value == (changed ? next : value));
        }
    }
}

void wide_bounds() {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    Reactor normal(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
                   1, true, false, false, false, true, false);
    try {
        normal.enable_wide_reclaim();
        require(false);
    } catch (const std::invalid_argument&) {}
    try {
        normal.enable_reclaim_by_page();
        require(false);
    } catch (const std::invalid_argument&) {}
    // SET groups allow one more extent than a wide relocation. Reject
    // overflow and a second discontinuity before submitting any data.
    using Packing = AsyncCommit::Packing;
    for (auto [size, packing] : {std::pair{7, Packing::reclaim}, {8, Packing::reclaim},
                                 {8, Packing::sets}, {9, Packing::sets},
                                 {63, Packing::multi_set}, {64, Packing::multi_set}}) {
        const bool fragmented = size == (packing == Packing::sets ? 8 :
                                          packing == Packing::multi_set ? 63 : 7);
        std::vector<DataWrite> parts;
        for (int i = 0; i < size; ++i)
            parts.push_back({2 + size_t(i) * (fragmented ? 2 : 1), std::string(page, 'v')});
        try {
            io.start(0, std::string(page, 0), parts, packing);
            require(false);
        } catch (const std::logic_error&) {}
        require(io.sequence.empty() && io.current_stage() == AsyncCommit::Stage::idle);
    }
}

void page_bounds() {
    // Check page totals even for a short vector, and reject fragmentation
    // before issuing any part of the publication.
    Media io;
    using Packing = AsyncCommit::Packing;
    for (auto count : {5u, 12u, 13u}) {
        std::vector<DataWrite> parts;
        size_t block = 2;
        for (size_t i = 0; i < count; ++i) {
            auto pages = count == 5 ? 3 : 1;
            parts.push_back({block, std::string(pages * page, 'v')});
            block += pages + (count == 12);
        }
        try {
            io.start(0, std::string(page, 0), parts, Packing::reclaim_pages);
            require(false);
        } catch (const std::logic_error&) {}
        require(io.sequence.empty() && io.current_stage() == AsyncCommit::Stage::idle);
    }
}

void page_reclamation(size_t prefix, bool merge, bool manual, bool pressure, bool reuse = true) {
    // A two-record extent follows the one-page records. Its first key
    // expires before cleanup. Even that key must be left alone when only
    // one or two pages of the extent fit in the first read window.
    Media io;
    constexpr auto ring = Engine::Format::ring;
    Engine db(io, 256, true, ring, {}, Engine::RingIndex::word, false, true);
    const size_t count = pressure ? 243 : 189;
    const std::string big(8192, 'B');
    for (size_t i = 0; i < count; ++i) {
        if (i == prefix) {
            db.put({"expires", "earlier", 999});
            db.put({"spill", big});
            db.commit();
        }
        db.put({std::to_string(i), "keep"});
        db.commit();
    }
    require(db.needs_cleaning() && db.pages() == count + 3);
    if (manual)
        db.checkpoint();
    VirtualClock::State clock{1, 1000};
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {clock},
                                  true, 1, true, false, false, false, true, true);
    r.enable_reclaim_by_page();
    if (reuse)
        r.enable_reclaim_reuse();
    try {
        r.enable_wide_reclaim();
        require(false);
    } catch (const std::invalid_argument&) {}
    if (merge)
        r.enable_coalesced_reclaim_reads();
    io.forbid_sync = true;
    r.advance();
    const size_t first = manual || pressure ? 4 : prefix;
    require(r.copy_inflight() == (merge ? 1u : 4u));
    for (int i = 0; i < 64 && io.current_stage() != AsyncCommit::Stage::final_flush; ++i)
        r.advance();
    require(io.sequence == "DFWF" && !r.page_extra_extents && !r.page_extended_commits);
    require(!r.reclaim_commits && r.reclaim_extents == first && db.size() == count + 2);
    r.shutdown();
    require(r.reclaim_commits == 1 && db.checkpoints.retired_pages == first && r.reclaim_writes == 1);
    require(r.page_extra_extents == first - 4 && r.page_extended_commits == (first > 4));
    if (!manual && !pressure) {
        r.advance();
        r.shutdown();
        require(db.checkpoints.retired_pages == first + 12 && db.size() == count + 1);
        require(r.page_extended_commits == 2 && r.page_extra_extents == first - 4 + 6);
        const auto carried = reuse ? 12 - first : 0;
        require(r.reclaim_read_pages == 24 - carried && r.reclaim_reused_pages == carried);
    }
    io.forbid_sync = false;
    Engine reopened(io, 256, false, ring);
    require(reopened.get("spill", 1000)->value == big);
    require(bool(reopened.get("expires", 998)) == (manual || pressure));
    for (size_t i = 0; i < count; ++i)
        require(reopened.get(std::to_string(i), 1000)->value == "keep");
}

void page_corruption(bool merge, bool padding, bool window = false) {
    Media io;
    constexpr auto ring = Engine::Format::ring;
    Engine db(io, 256, true, ring);
    if (window)
        db.enable_reclaim_packing(true, false, true);
    for (size_t i = 0; i < 190; ++i) {
        db.put({std::to_string(i), "keep"});
        db.commit();
    }
    const auto before = io.bytes;
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              1, true, false, false, false, true, true);
    r.enable_reclaim_by_page();
    if (merge)
        r.enable_coalesced_reclaim_reads();
    io.forbid_sync = true;
    r.advance();
    // Damage the DMA copy of the twelfth extent. Even if the length
    // preflight succeeds, none of the preceding eleven can be published.
    auto& data = io.data[merge ? 2 : 5];
    require(data.size() == (merge ? 12 : 3) * page);
    data[data.size() - (padding ? 1 : page - 18)] ^= 1;
    try {
        r.shutdown();
        require(false);
    } catch (const std::runtime_error& error) {
        require(View(error.what()) == (padding ? "invalid page padding" : "record CRC32C"));
    }
    require(!r.reclaim_commits && !r.page_extended_commits && !r.page_extra_extents);
    require(io.sequence.empty() && io.bytes == before);
    io.forbid_sync = false;
    Engine reopened(io, 256, false, ring);
    for (size_t i = 0; i < 190; ++i)
        require(reopened.get(std::to_string(i), 0)->value == "keep");
}

std::string page_record_budget(bool pack = false, bool window = false) {
    Media io;
    Engine db(io, 1200, true, Engine::Format::ring);
    if (pack)
        db.enable_reclaim_packing(true, false, window);
    for (unsigned i = 0; i < 900; ++i) {
        db.put({std::string{char(i), char(i >> 8)}, ""});
        if (i % 180 == 179)
            db.commit();
    }
    for (unsigned i = 0; i < 185; ++i) {
        db.put({"long" + std::to_string(i), "v"});
        db.commit();
    }
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              1, true, false, false, false, true, true);
    r.enable_reclaim_by_page();
    r.advance();
    r.shutdown();
    require(db.checkpoints.retired_pages == 4 && db.checkpoints.copied == 720 && !r.page_extended_commits);
    require(!db.ring_stats.repacked_windows && !db.ring_stats.window_pages_saved);
    Engine reopened(io, 1200, false, Engine::Format::ring);
    for (unsigned i = 0; i < 900; ++i)
        require(reopened.get(std::string{char(i), char(i >> 8)}, 0)->value.empty());
    return io.bytes;
}

void reuse_reclamation(bool merge, bool intervene) {
    constexpr auto ring = Engine::Format::ring;
    Media io;
    Engine db(io, 32, true, ring);
    for (size_t i = 0; i < 16; ++i) {
        db.put({std::to_string(i), "old"});
        db.commit();
    }
    db.checkpoint();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              1, false, false, false, false, true, true);
    r.enable_reclaim_reuse();
    if (merge)
        r.enable_coalesced_reclaim_reads();
    io.forbid_sync = true;
    for (int i = 0; i < 64 && !r.reclaim_commits; ++i)
        r.advance();
    require(r.reclaim_commits == 1 && !r.reclaiming() && r.reclaim_read_pages == 12);
    // The old record is in the saved suffix. A newer locator wins. An
    // intervening synchronous retirement invalidates the entire suffix.
    io.forbid_sync = false;
    db.put({"9", "new"});
    db.commit();
    if (intervene)
        db.maintain(0, 4);
    io.forbid_sync = true;
    for (int i = 0; i < 128 && (db.copying() || r.reclaiming()); ++i)
        r.advance();
    require(!db.copying() && !r.reclaiming() && !r.copy_inflight());
    require(r.reclaim_commits == (intervene ? 3u : 4u));
    // With no intervening retirement the last two slices need no DMA.
    require(r.reclaim_read_pages == (intervene ? 20u : 16u));
    require(r.reclaim_reused_pages == (intervene ? 4u : 20u));
    require(r.copy_reads == (merge ? 2u : intervene ? 7u : 6u));
    r.shutdown();
    io.forbid_sync = false;
    Engine reopened(io, 32, false, ring);
    require(reopened.size() == 16);
    for (size_t i = 0; i < 16; ++i)
        require(reopened.get(std::to_string(i), 0)->value == (i == 9 ? "new" : "old"));
}

void batch_pressure(bool pace, bool nx, bool obsolete) {
    Media io;
    Engine db(io, 96, true, Engine::Format::ring);
    const int keys = obsolete ? 75 : 81;
    for (int i = 0; i < 81; ++i) {
        db.put({std::to_string(i % keys), std::string(8192, char(i))});
        db.commit();
    }
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              SetGroup{8, false, true}, true, false, false, false, true, true, pace);
    // Only three more pages can be consumed. Freeing four old extents
    // still leaves the six-pair command short by one three-page extent.
    r.advance();
    require(r.reclaiming());
    Args a{nx ? "mSeTnX" : "mSeT"};
    const int first = nx ? keys : 12;
    for (int i = 0; i < 6; ++i) {
        a.push_back(std::to_string(first+i));
        a.push_back(std::string(8192, char(100+i)));
    }
    ReplyTarget write, read;
    send(r, write, std::move(a));
    send(r, read, {"GET", std::to_string(first)});
    for (int i = 0; i < 2048 && (write.awaiting_reply || read.awaiting_reply); ++i)
        r.advance();
    require(!write.awaiting_reply && !read.awaiting_reply);
    r.shutdown();
    const bool ok = pace && obsolete;
    require(r.storage_refusals == !ok && r.mset_commits == ok);
    require(r.reclaim_extra_slices == (pace ? (obsolete ? 1u : 16u) : 0u));
    require(r.reclaim_limit_hits == (pace && !obsolete));
    require(write.output == (ok ? (nx ? ":1\r\n" : "+OK\r\n") : "-OOM storage capacity reached\r\n"));
    require(read.output == (!ok && nx ? "$-1\r\n" : bulk(std::string(8192, char(ok ? 100 : first)))));
    Engine reopened(io, 96, false, Engine::Format::ring);
    for (int i = 0; i < keys + (nx ? 6 : 0); ++i) {
        auto record = reopened.get(std::to_string(i), 0);
        if (ok && i >= first && i < first+6)
            require(record && record->value == std::string(8192, char(100+i-first)));
        else if (i >= keys)
            require(!record);
        else
            require(record && record->value == std::string(8192, char(i+keys < 81 ? i+keys : i)));
    }
}

void reuse_under_pressure(bool merge) {
    Media io;
    Engine db(io, 96, true, Engine::Format::ring);
    auto value = [](size_t i) { return std::string(i < 21 ? 3000 : 8192, char(i)); };
    for (size_t i = 0; i < 77; ++i) {
        db.put({std::to_string(i), value(i)});
        db.commit();
    }
    // A cached unit spans the records needed after the first slice.
    io.configure_cache(32);
    for (size_t i = 9; i < 12; ++i)
        require(db.get(std::to_string(i), 0)->value == value(i));
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              1, true, false, false, false, true, true);
    r.enable_wide_reclaim();
    r.enable_reclaim_reuse();
    if (merge)
        r.enable_coalesced_reclaim_reads();
    io.forbid_sync = true;
    r.advance();
    r.shutdown();
    require(r.wide_commits == 1 && db.checkpoints.retired_pages == 7 && r.reclaim_read_pages == 18);
    // Appends force the next slice to narrow to four. Of the 14 saved
    // pages it can use only 12. None depend on the old cache or DMA.
    io.forbid_sync = false;
    io.configure_cache(0);
    for (size_t i = 77; i < 93; ++i)
        db.put({std::to_string(i), value(i)});
    db.commit();
    io.forbid_sync = true;
    r.advance();
    r.shutdown();
    require(r.reclaim_commits == 2 && r.wide_commits == 1 && db.checkpoints.retired_pages == 11);
    require(r.reclaim_read_pages == 18 && r.reclaim_reused_pages == 12);
    r.advance();
    r.shutdown();
    require(r.reclaim_commits == 3 && db.checkpoints.retired_pages == 15);
    require(r.reclaim_read_pages == 22 && r.reclaim_reused_pages == 20);
    io.forbid_sync = false;
    Engine reopened(io, 96, false, Engine::Format::ring);
    for (size_t i = 0; i < 93; ++i)
        require(reopened.get(std::to_string(i), 0)->value == value(i));
}

void reuse_across_gap(bool merge, bool corrupt) {
    constexpr auto ring = Engine::Format::ring;
    Media io;
    { Engine seed(io, 32, true, ring); }
    auto desc = io.read(1);
    auto put = [&](size_t at, uint64_t value, size_t bytes) {
        for (size_t i = 0; i < bytes; ++i)
            desc[at+i] = char(value >> (i*8));
    };
    put(16, io.blocks - 2 - 7, 8);
    put(page - 4, crc32c::compute(View(desc).substr(0, page - 4)), 4);
    io.write(1, desc);
    Engine db(io, 32, false, ring);
    auto value = [](size_t i) { return std::string(i < 5 ? 13 : 8192, char(i)); };
    for (size_t i = 0; i < 8; ++i) {
        db.put({std::to_string(i), value(i)});
        db.commit();
    }
    require(db.gap_pages() == 2);
    db.checkpoint();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              1, false, false, false, false, true, true);
    r.enable_reclaim_reuse();
    if (merge)
        r.enable_coalesced_reclaim_reads();
    io.forbid_sync = true;
    r.advance();
    // Five high pages and seven low pages. Damage only the DMA copy
    // of the fifth, still unread extent. The first slice may publish.
    require(r.reclaim_read_pages == 12 && io.order.size() == (merge ? 2u : 5u));
    if (corrupt)
        io.data[merge ? 2 : 3][(merge ? 4 : 1)*page + 17] ^= 1;
    for (int i = 0; i < 64 && !r.reclaim_commits; ++i)
        r.advance();
    require(r.reclaim_commits == 1 && db.gap_pages() == 2);
    r.advance();
    // Complete the partially carried final record after the gap.
    require(r.reclaim_reused_pages == 8 && r.reclaim_read_pages == 14);
    require(io.order.size() == 1 && io.blocks_read[2] == 9 && io.pages_read[2] == 2);
    bool failed = false;
    try {
        r.shutdown();
    } catch (const std::runtime_error& error) {
        require(View(error.what()) == "record CRC32C");
        failed = true;
    }
    require(failed == corrupt && r.reclaim_commits == (corrupt ? 1u : 2u));
    require(db.ring_stats.released_padding == (corrupt ? 0u : 2u));
    io.forbid_sync = false;
    Engine reopened(io, 32, false, ring);
    for (size_t i = 0; i < 8; ++i)
        require(reopened.get(std::to_string(i), 0)->value == value(i));
}

void wide_source_wrap(bool merge) {
    constexpr auto ring = Engine::Format::ring;
    Media io;
    { Engine seed(io, 96, true, ring); }
    // Move the empty head six pages from the end. One short record and
    // one full record leave two pages of padding. A 21-page prefix then
    // needs 3+1 pages at the high end and 3+3+3+3+3+2 at the low end.
    auto desc = io.read(1);
    auto put = [&](size_t at, uint64_t value, size_t bytes) {
        for (size_t i = 0; i < bytes; ++i)
            desc[at+i] = char(value >> (i*8));
    };
    put(16, io.blocks - 2 - 6, 8);
    put(page - 4, crc32c::compute(View(desc).substr(0, page - 4)), 4);
    io.write(1, desc);
    Engine db(io, 96, false, ring);
    db.put({"0", "small"});
    db.commit();
    for (size_t i = 1; i < 63; ++i)
        db.put({std::to_string(i), std::string(8192, char(i))});
    db.commit();
    require(db.needs_cleaning() && db.gap_pages() == 2);
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              1, true, false, false, false, true, true);
    r.enable_wide_reclaim();
    if (merge)
        r.enable_coalesced_reclaim_reads();
    io.hold_copy = io.forbid_sync = true;
    r.advance();
    require(r.copy_inflight() == (merge ? 3u : 8u));
    require(r.copy_reads + r.reclaim_reads_saved == 8);
    if (merge)
        require(io.data[2].size() == 4*page && io.data[4].size() == 12*page && io.data[8].size() == 5*page);
    else
        require(io.data[9].size() == 2*page);
    io.hold_copy = false;
    r.shutdown();
    require(io.sequence == "DDFWF" && db.checkpoints.retired_pages == 19 && r.wide_commits == 1);
    require(!db.gap_pages() && db.ring_stats.released_padding == 2);
    io.forbid_sync = false;
    Engine reopened(io, 96, false, ring);
    require(reopened.get("0", 0)->value == "small");
    for (size_t i = 1; i < 63; ++i)
        require(reopened.get(std::to_string(i), 0)->value == std::string(8192, char(i)));
}

void wide_reclamation(bool merge, bool pressure, bool manual) {
    // At 63 live records the automatic pass can relocate seven. With 80,
    // a seven-extent batch would spend space reserved for foreground work.
    Media io;
    Engine db(io, 96, true, Engine::Format::ring);
    const size_t count = pressure ? 80 : 63;
    const bool wide = !pressure && !manual;
    auto value = [](size_t i) { return std::string(8192, char(i)); };
    for (size_t i = 0; i < count; ++i)
        db.put({std::to_string(i), value(i)});
    db.commit();
    if (manual)
        db.checkpoint();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              1, true, false, false, false, true, true);
    r.enable_wide_reclaim();
    if (merge)
        r.enable_coalesced_reclaim_reads();
    io.hold_copy = io.forbid_sync = true;
    r.advance();
    const auto sources = wide ? 7u : 4u;
    const auto reads = merge ? (wide ? 2u : 1u) : sources;
    require(r.copy_inflight() == reads && r.reclaim_reads_saved == sources - reads);
    require(!r.wide_commits && !r.reclaim_commits && r.reclaiming());
    ReplyTarget before, set, after;
    send(r, before, {"GET", "6"});
    send(r, set, {"SET", "6", "updated"});
    send(r, after, {"GET", "6"});
    r.advance();
    require(before.output == bulk(value(6)) && r.waiting() == 2);
    io.hold_copy = false;
    for (int i = 0; i < 64 && io.current_stage() != AsyncCommit::Stage::final_flush; ++i)
        r.advance();
    require(io.sequence == (wide ? "DDFWF" : "DFWF"));
    require(r.reclaim_extents == sources);
    require(!r.wide_commits && !r.reclaim_commits && set.output.empty() && after.output.empty());
    io.forbid_sync = false;
    for (int i = 0; i < 4 && !r.reclaim_commits; ++i)
        r.advance();
    require(r.wide_commits == wide && r.reclaim_commits == 1);
    // Under pressure the next four-extent slice can already be staged
    // if a single combined read completed on this same reactor pass.
    require(r.reclaim_extents == sources + (pressure && merge ? 4 : 0));
    require(r.reclaim_writes == (wide ? 2u : 1u));
    r.shutdown();
    require(set.output == "+OK\r\n" && after.output == bulk("updated"));
    Engine reopened(io, 96, false, Engine::Format::ring);
    for (size_t i = 0; i < count; ++i)
        require(reopened.get(std::to_string(i), 0)->value == (i == 6 ? "updated" : value(i)));
}

void reclaim_read_cache() {
    // The second three-page source is cached. Join only the final two and
    // verify the earlier miss still owns its buffer while they complete.
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    for (auto k : {"a", "b", "c", "d"})
        db.put({k, std::string(8192, k[0])});
    db.commit();
    io.configure_cache(32);
    require(db.get("b", 0)->value == std::string(8192, 'b'));
    const auto misses = io.cache_misses, hits = io.cache_hits;
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              1, false, false, false, false, true, true);
    r.enable_coalesced_reclaim_reads();
    io.forbid_sync = true;
    db.checkpoint();
    r.advance();
    require(io.cache_hits - hits == 3 && io.cache_misses - misses == 9);
    require(io.order == std::vector<size_t>{2, 4} && r.copy_inflight() == 2);
    require(io.data[2].size() == 3 * page && io.data[4].size() == 6 * page);
    require(io.blocks_read[2] == 2 && io.blocks_read[4] == 8);
    r.advance();
    require(io.order == std::vector<size_t>{2} && io.sequence.empty());
    require(io.cached_read(8, 3) && io.cached_read(11, 3));
    r.shutdown();
    require(io.sequence == "DFWF" && r.copy_reads == 2 && r.reclaim_reads_saved == 1);
    io.forbid_sync = false;
    io.configure_cache(0);
    Engine recovered(io, 32, false, Engine::Format::ring);
    for (auto k : {"a", "b", "c", "d"})
        require(recovered.get(k, 0)->value == std::string(8192, k[0]));
}

void reclaim_resume(bool enable, bool extra = false) {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    const std::string value(8192, 'v');
    for (auto k : {"a", "b", "c", "d", "e"})
        db.put({k, value});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              8, true, false, true, false, true, true);
    if (enable)
        r.enable_resume_gets(ResumeGets::clean);
    db.checkpoint();
    io.hold_copy = io.forbid_sync = true;
    r.advance();
    ReplyTarget one, two, gone, staged, disk, set, dependent;
    send(r, one, {"GET", "a"});
    send(r, two, {"GET", "b"});
    send(r, gone, {"GET", "e"});
    send(r, staged, {"GET", "c"});
    send(r, disk, {"GET", "e"});
    send(r, set, {"SET", "c", "new"});
    send(r, dependent, {"GET", "c"});
    r.disconnect(gone);
    if (extra) {
        auto copy = r.copy_inflight();
        require(r.poll_gets_before_service() && r.poll_gets_before_service() &&
                !r.poll_gets_before_service());
        require(r.extra_get_polls == 2 && r.extra_get_completions == 2 && copy == r.copy_inflight());
        require(r.reclaiming() && io.sequence.empty());
    } else {
        r.advance();
        r.advance();
    }
    require(one.output == bulk(value) && two.output == bulk(value));
    require(r.waiting() == 5 && !r.resumed_gets && r.copy_inflight());
    // The source window has exhausted its GET allowance. Reclaim must
    // drain the old plans and stage the moved record before resuming.
    io.hold_copy = false;
    while (r.copy_inflight())
        r.advance();
    require(io.sequence == "D" && r.reclaiming());
    r.advance();
    require(r.resumed_gets == (enable ? 2 : 0));
    require(r.waiting() == (enable ? 2 : 5) && gone.output.empty());
    require(staged.output == (enable ? bulk(value) : "") && disk.output == staged.output);
    require(set.awaiting_reply && dependent.awaiting_reply && dependent.output.empty());
    io.forbid_sync = false;
    while (dependent.awaiting_reply)
        r.advance();
    r.shutdown();
    require(staged.output == bulk(value) && disk.output == staged.output);
    require(set.output == "+OK\r\n" && dependent.output == bulk("new"));
    // The fifth extent needs a second slice. Only after the SET is
    // published can the dependent read resume during that next slice.
    require(r.resumed_gets == (enable ? 3 : 0));
    Engine recovered(io, 32, false, Engine::Format::ring);
    require(recovered.get("c", 0)->value == "new");
}

// Fill the source-window credits, then leave a disconnected mutation
// ahead of dependent and independent reads while the cleaner publishes.
void maintenance_order(bool enable, bool barrier) {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    const std::string value(8192, 'v');
    for (auto k : {"a", "b", "c", "d", "e"})
        db.put({k, value});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              8, true, false, true, false, true, true);
    r.enable_resume_gets(enable ? ResumeGets::maintenance : ResumeGets::independent);
    db.checkpoint();
    io.hold_copy = io.forbid_sync = true;
    r.advance();
    ReplyTarget one, two, set, same, miss, query, disk, extra;
    send(r, one, {"GET", "a"});
    send(r, two, {"GET", "b"});
    send(r, set, {"SET", "c", "new"});
    send(r, same, {"GET", "c"});
    send(r, miss, {"GET", "absent"}, true);
    if (barrier) {
        Args args{"INFO"};
        require(r.dispatch(query, args, false, false, [] { return "+info\r\n"; }));
    }
    send(r, disk, {"GET", "e"});
    send(r, extra, {"GET", "another"});
    r.disconnect(set);
    r.advance();
    r.advance();
    require(one.output == bulk(value) && two.output == bulk(value));
    require(!r.maintenance_checks && r.copy_inflight());
    io.hold_copy = false;
    while (r.copy_inflight())
        r.advance();
    r.advance();
    require(r.reclaiming() && same.awaiting_reply && query.output.empty());
    require(r.maintenance_gets == (enable ? (barrier ? 1 : 2) : 0));
    require(r.maintenance_checks == (enable ? 3 : 0));
    require(miss.output == (enable ? "_\r\n" : "") && extra.awaiting_reply);
    require(disk.output == (enable && !barrier ? bulk(value) : ""));
    io.forbid_sync = false;
    r.shutdown();
    require(set.output.empty() && same.output == bulk("new") && disk.output == bulk(value));
    require(extra.output == "$-1\r\n" && miss.output == "_\r\n");
    require(query.output == (barrier ? "+info\r\n" : ""));
    Engine recovered(io, 32, false, Engine::Format::ring);
    require(recovered.get("c", 0)->value == "new");
}

void read_before_clean(bool enable) {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    const std::string old(8192, 'x');
    for (size_t i = 0; i < 64; ++i)
        db.put({std::to_string(i), old});
    db.commit();
    require(db.needs_cleaning());
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              8, true, false, false, false, true, true);
    r.enable_resume_gets(enable ? ResumeGets::commit : ResumeGets::clean);
    ReplyTarget set, same, next, queued, first, second, third;
    send(r, set, {"SET", "0", "new"});
    r.advance(); // Maintenance is now due but the writer still owns the device.
    require(r.publishing() && !r.reclaiming());
    send(r, same, {"GET", "0"});
    send(r, next, {"SET", "3", "next"});
    send(r, queued, {"GET", "3"});
    send(r, first, {"GET", "9"});
    send(r, second, {"GET", "10"});
    r.advance();
    r.advance();
    require(first.output == (enable ? bulk(old) : "") && second.output == first.output);
    require(same.output.empty() && queued.output.empty() && set.output.empty());
    // The limit spans passes, including after both DMA slots are free.
    send(r, third, {"GET", "11"});
    require(third.awaiting_reply && !r.copy_inflight());
    require(r.before_clean_gets == (enable ? 2 : 0));
    while (set.awaiting_reply)
        r.advance();
    require(r.reclaiming() && !r.reclaim_commits && same.output.empty());
    r.shutdown();
    require(first.output == bulk(old) && second.output == first.output && third.output == first.output);
    require(same.output == bulk("new") && queued.output == bulk("next"));
    require(set.output == "+OK\r\n" && next.output == set.output && r.reclaim_commits);
    Engine recovered(io, 100, false, Engine::Format::ring);
    require(recovered.get("0", 0)->value == "new" && recovered.get("3", 0)->value == "next");
}

// The old read makes two SETs queue together. Independent GETs behind
// them may run during publication, but a group follower is still a writer
// even after its client disconnects. Check both the depth and dependency stops.
void queued_publication(ResumeGets policy, bool limit) {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    for (auto k : {"a", "b", "c", "d", "e"})
        db.put({k, "old"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              8, true, false, true, false, true, true);
    r.enable_resume_gets(policy);
    ReplyTarget block, leader, follower, gone, first, miss, third, same, after;
    send(r, block, {"GET", "c"});
    send(r, leader, {"SET", "a", "left"});
    send(r, follower, {"SET", "b", "right"});
    send(r, gone, {"GET", "e"});
    send(r, first, {"GET", "d"});
    if (limit) {
        send(r, miss, {"GET", "absent"});
        send(r, third, {"GET", "c"});
    }
    send(r, same, {"GET", "b"});
    send(r, after, {"GET", "e"});
    r.disconnect(gone);
    r.disconnect(follower);
    require(r.waiting() == (limit ? 8 : 6));
    while (io.sequence.empty())
        r.advance();
    require(block.output == bulk("old") && !db.unchanged("a") && !db.unchanged("b"));
    const bool enabled = policy >= ResumeGets::queued;
    const bool passed = policy >= ResumeGets::independent && !limit;
    io.observe = &leader;
    for (int step = 0; step < 4; ++step) {
        r.advance();
        require(same.output.empty() && third.output.empty());
        if (!passed)
            require(after.output.empty());
        require(leader.awaiting_reply && follower.output.empty() && gone.output.empty());
    }
    require(first.output == (enabled ? bulk("old") : ""));
    require(miss.output == (enabled && limit ? "$-1\r\n" : ""));
    require(after.output == (passed ? bulk("old") : ""));
    require(r.independent_gets == size_t(passed));
    require(r.queued_commit_gets == (enabled ? 1 + size_t(limit || passed) : 0));
    io.observe = nullptr;
    r.shutdown();
    require(leader.output == "+OK\r\n" && r.joined_sets == 1 && r.commits == 1);
    require(first.output == bulk("old") && same.output == bulk("right") && after.output == bulk("old"));
    require(!limit || (miss.output == "$-1\r\n" && third.output == bulk("old")));
    require(!r.full && gone.output.empty() && follower.output.empty());
    Engine recovered(io, 32, false, Engine::Format::ring);
    require(recovered.get("a", 0)->value == "left" && recovered.get("b", 0)->value == "right");
}

// Fail either submission or completion at every stage of a two-SET group.
// An independent GET may finish, but no dependent reply or ACK may escape.
void queued_failure(int fault, bool blocked) {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    for (auto k : {"a", "b", "c", "d"})
        db.put({k, "old"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              8, true, false, true, false, true, true);
    r.enable_resume_gets(blocked ? ResumeGets::independent : ResumeGets::queued);
    ReplyTarget block, leader, follower, safe, same;
    const std::string left(8192, 'x'), right(8192, 'y');
    send(r, block, {"GET", "c"});
    send(r, leader, {"SET", "a", left});
    send(r, follower, {"SET", "b", right});
    if (blocked)
        send(r, same, {"GET", "b"});
    send(r, safe, {"GET", "d"});
    if (!blocked)
        send(r, same, {"GET", "b"});
    io.fault = fault;
    bool failed = false;
    try {
        while (leader.awaiting_reply)
            r.advance();
    } catch (const Fault&) {
        failed = true;
    }
    require(failed && leader.output.empty() && follower.output.empty() && same.output.empty());
    require(!r.commits && io.sequence == View("DDFWF").substr(0, (fault + 1) / 2));
    require(safe.output.empty() || safe.output == bulk("old"));
    if (fault >= 4) {
        require(safe.output == bulk("old") && r.queued_commit_gets == 1);
        require(r.independent_gets == size_t(blocked));
    }

    // Media applies bytes on completion, so the new descriptor survives
    // faults in the last flush only. Recover from the bytes, without caches.
    Media restarted;
    restarted.bytes = io.bytes;
    Engine recovered(restarted, 32, false, Engine::Format::ring);
    require(recovered.get("a", 0)->value == (fault >= 8 ? left : "old"));
    require(recovered.get("b", 0)->value == (fault >= 8 ? right : "old"));
}

// Queued SETs still own their keys after disconnect. A false positive
// in the queue filter postpones the read, and a query stops the search.
void independent_order() {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    std::string alias;
    for (int i = 0; i < 200000; ++i) {
        alias = std::to_string(i);
        if (hash_key(alias) % 4096 == hash_key("b") % 4096)
            break;
    }
    require(hash_key(alias) % 4096 == hash_key("b") % 4096);
    db.put({"a", "old"});
    db.put({"b", "old"});
    db.put({alias, "different"});
    db.put({"live", "expires", 1005});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 8, true, true, {time},
                                true, 1, true, false, false, false, true, true);
    r.enable_resume_gets(ResumeGets::independent);
    ReplyTarget block, leader, gone, dependent, collision, expired, dropped, query, after, fresh;
    send(r, block, {"GET", "a"});
    send(r, leader, {"SET", "a", "new"});
    send(r, gone, {"SET", "b", "next"});
    send(r, dependent, {"GET", "b"});
    send(r, collision, {"GET", alias});
    send(r, dropped, {"GET", "absent"});
    send(r, expired, {"GET", "live"}, true);
    Args args{"INFO"};
    require(r.dispatch(query, args, false, false, [] { return "+info\r\n"; }));
    send(r, after, {"GET", "other"});
    r.disconnect(dropped);
    r.disconnect(gone);
    time.wall = 1005;
    while (io.sequence.empty())
        r.advance();
    for (int i = 0; i < 4; ++i)
        r.advance();
    require(leader.awaiting_reply && dependent.awaiting_reply && collision.awaiting_reply);
    require(dropped.output.empty() && expired.output == "_\r\n" && query.output.empty());
    require(after.awaiting_reply && r.independent_gets == 1 && r.independent_checks == 5);
    // A fresh hit on the same queued key still cannot pass the moved prefix.
    send(r, fresh, {"GET", "b"});
    require(fresh.awaiting_reply);
    r.shutdown();
    require(leader.output == "+OK\r\n" && gone.output.empty());
    require(dependent.output == bulk("next") && fresh.output == dependent.output);
    require(collision.output == bulk("different") && query.output == "+info\r\n");
    require(after.output == "$-1\r\n" && io.order.empty());
    Engine reopened(io, 32, false, Engine::Format::ring);
    require(reopened.get("a", time.wall)->value == "new");
    require(reopened.get("b", time.wall)->value == "next");
}

// Exercise the 16-entry window, its per-publication lifetime and the
// per-pass work budget. Cheap negative replies still consume a credit.
void independent_bounds(bool budget) {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    db.put({"a", "old"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 8, true, true, {}, true,
              1, true, false, false, false, true, true);
    r.enable_resume_gets(ResumeGets::independent);
    ReplyTarget block, leader;
    std::array<ReplyTarget, 24> wait;
    send(r, block, {"GET", "a"});
    send(r, leader, {"SET", "a", "new"});
    size_t blocked = budget ? 1 : 15;
    for (size_t j = 0; j < wait.size(); ++j)
        send(r, wait[j], {"GET", j < blocked ? "a" : "absent"});
    size_t previous = 0;
    do {
        r.advance();
        require(r.independent_gets-previous <= 4);
        previous = r.independent_gets;
    } while (io.sequence.empty());
    for (int i = 0; i < 4; ++i) {
        r.advance();
        require(r.independent_gets-previous <= 4);
        previous = r.independent_gets;
    }
    require(leader.awaiting_reply && r.independent_gets == (budget ? 8 : 1));
    require(r.independent_checks == (budget ? 8 : 15));
    for (size_t j = 0; j < wait.size(); ++j)
        require(wait[j].awaiting_reply == (j < blocked || j >= blocked + r.independent_gets));
    r.shutdown();
    for (size_t j = 0; j < wait.size(); ++j)
        require(wait[j].output == (j < blocked ? bulk("new") : "$-1\r\n"));
}

// Crossing the cleaning trigger on a foreground commit must expose the
// acknowledged count even though the reactor never appears idle. An expiry
// staged by the next slice must stay hidden until its own publication.
void publication_counts() {
    Media io;
    Engine db(io, 128, true, Engine::Format::ring);
    const std::string value(8192, 'v');
    for (int i = 0; i < 62; ++i) {
        db.put({std::to_string(i), value, i ? 0ULL : 1ULL});
        db.commit();
    }
    require(db.pages() == 186 && !db.needs_cleaning());
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              8, true, false, true, false, true, true);
    auto before = r.visible_counts();
    ReplyTarget added;
    send(r, added, {"SET", "new", value});
    require(db.size() == 63 && r.visible_counts() == before && before.first == 62);
    while (added.awaiting_reply) {
        require(r.visible_counts() == before);
        r.advance();
    }
    require(added.output == "+OK\r\n" && r.reclaiming() && r.copy_inflight());
    const auto acknowledged = r.visible_counts();
    require(acknowledged.first == 63 && acknowledged.second == db.logical_bytes &&
            acknowledged.second > before.second);
    while (!db.expired)
        r.advance();
    require(db.size() == 62 && r.visible_counts() == acknowledged);
    while (!r.reclaim_commits) {
        require(r.visible_counts() == acknowledged);
        r.advance();
    }
    require(r.visible_counts().first == 62 && r.visible_counts().second == acknowledged.second);
    r.shutdown();
}

void reclaim_expiry(bool ordered = false, bool fail = false) {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    if (ordered)
        db.configure_ring_cache(128);
    else
        io.configure_cache(128);
    db.batch({{"gone", "past", 1}, {"old", "stale"}});
    db.commit();
    db.put({"old", "", 0, true});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, false, 1, false,
              false, false, false, true);
    db.checkpoint();
    io.forbid_sync = true;
    r.advance();
    require(r.reclaiming() && !r.copy_inflight());
    // The superseded data and tombstone are both pinned through
    // submission of the final flush, even when there is no relocation.
    for (int i = 0; i < 10 && io.sequence != "FWF"; ++i)
        r.advance();
    require(io.sequence == "FWF" && !db.cleaned && io.cached_pages(2, 2));
    if (fail)
        io.fault = 5; // final flush completion
    try {
        r.shutdown();
        require(!fail);
    } catch (const Fault&) {
        require(fail && !db.cleaned && io.cached_pages(2, 2));
        return;
    }
    for (auto block : {2, 3})
        require(io.cached_pages(block, 1).has_value() == !ordered);
    require(io.sequence == "FWF" && !r.copy_reads && db.expired == 1 && db.pages() == 0);
    io.forbid_sync = false;
    io.configure_cache(0);
    Engine recovered(io, 32, false, Engine::Format::ring);
    require(!recovered.get("gone", 0) && !recovered.get("old", 0));
}

// A shared fingerprint can direct a GET to a different staged record.
// Decode and compare the full binary key before using the borrowed bytes.
void reclaim_collision() {
    Media io;
    Engine db(io, 4, true, Engine::Format::ring);
    db.batch({{"88274", "first"}, {"45500", "second"}});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, false, 1, false,
              false, false, false, true);
    db.checkpoint();
    r.advance();
    r.advance();
    require(io.sequence == "D" && r.reclaiming() && !db.plan_get("45500"));
    ReplyTarget one, two;
    send(r, two, {"GET", "45500"});
    send(r, one, {"GET", "88274"});
    require(two.output == bulk("second") && one.output == bulk("first"));
    r.shutdown();
    require(r.reclaim_inline_gets == 2 && r.reclaim_extents == 1 && db.cleaned == 1);
    require(r.cached_gets == 0 && r.unplanned_gets == 2);
}

void reclaim_pause(bool explicit_pass, bool expiry, bool paced = false, bool feedback = false) {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    db.enable_expiry_budget(8);
    const std::string value(8192, 'v');
    for (size_t i = 0; i < 68; ++i)
        db.put({std::to_string(i), value, (expiry && i == 60) ? 1001u : 0u});
    db.commit();
    require(db.needs_cleaning());
    if (explicit_pass)
        db.checkpoint();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true, false, false, true);
    for (auto us : {0, 10001}) {
        bool rejected = false;
        try {
            r.set_reclaim_pause(us);
        } catch (const std::invalid_argument&) {
            rejected = true;
        }
        require(rejected);
    }
    if (paced) {
        r.enable_page_pacing(0, 0, feedback);
        try {
            r.set_reclaim_pause(4000);
            require(false);
        } catch (const std::invalid_argument&) {
        }
    } else {
        r.set_reclaim_pause(4000);
    }
    const int delay = paced ? 10 : 4;
    for (int i = 0; !r.reclaim_commits && i < 64; ++i)
        r.advance();
    require(r.reclaim_commits == 1 && db.copying() && !r.publishing() && io.order.empty());
    if (feedback)
        require(r.feedback->extended == size_t(!explicit_pass));
    require(r.timeout_ms() == (explicit_pass ? 0 : delay));
    if (explicit_pass) {
        r.advance();
        require(r.reclaiming());
    } else if (expiry) {
        // The expiry clock is independent of the monotonic cleaner timer.
        ++time.wall;
        require(r.timeout_ms() == 0);
        for (int i = 0; !r.expiry_commits && i < 64; ++i)
            r.advance();
        require(r.expiry_commits == 1 && r.reclaim_commits == 1);
        if (paced) {
            for (int i = 0; i < 64; ++i)
                r.advance();
            require(r.reclaim_commits == 1 && r.timeout_ms() == delay);
        }
    } else {
        ReplyTarget set, read;
        send(r, set, {"SET", "48", "new"});
        send(r, read, {"GET", "48"});
        require(!r.timeout_ms());
        for (int i = 0; i < 64; ++i)
            r.advance();
        require(set.output == "+OK\r\n" && read.output == bulk("new"));
        time.steady = delay - 1;
        r.advance();
        require(!r.publishing() && r.reclaim_commits == 1 && r.timeout_ms() == 1);
        time.steady = delay;
        require(!r.timeout_ms());
        r.advance();
        require(r.reclaiming());
        require(r.reclaim_timer_slices == paced);
    }
    r.shutdown();
    require(!r.reclaim_pressure_slices && !r.reclaim_growth_slices);
    Engine reopened(io, 100, false, Engine::Format::ring);
    require(reopened.get("48", 0)->value == (expiry || explicit_pass ? value : "new"));
    require(bool(reopened.get("60", 0)) == !expiry);
}

void reclaim_duty(size_t pct, int cost, int delay, bool expiry = false, bool explicit_pass = false) {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    db.enable_expiry_budget(8);
    const std::string value(8192, 'v');
    for (size_t i = 0; i < 68; ++i)
        db.put({std::to_string(i), value, expiry && i == 60 ? 1001u : 0u});
    db.commit();
    if (explicit_pass)
        db.checkpoint();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true, false, false, true);
    auto rejects = [](auto fn) {
        try {
            fn();
            require(false);
        } catch (const std::invalid_argument&) {
        }
    };
    rejects([&] { r.set_reclaim_duty(0); });
    rejects([&] { r.set_reclaim_duty(100); });
    r.set_reclaim_duty(pct);
    rejects([&] { r.set_reclaim_pause(10); });
    rejects([&] { r.enable_page_pacing(); });
    r.advance();
    require(r.copy_inflight());
    time.steady = cost / 2;
    while (io.current_stage() != AsyncCommit::Stage::final_flush)
        r.advance();
    time.steady = cost;
    for (int i = 0; !r.reclaim_commits && i < 16; ++i)
        r.advance();
    require(r.reclaim_commits == 1 && db.copying() && !r.publishing() && io.order.empty());
    if (expiry) {
        ++time.wall;
        require(!r.timeout_ms());
        for (int i = 0; i < 64; ++i)
            r.advance();
        require(r.expiry_commits == 1 && r.reclaim_commits == 1 && !r.publishing());
    }
    if (delay) {
        ReplyTarget set, get;
        send(r, set, {"SET", "48", "new"});
        send(r, get, {"GET", "48"});
        for (int i = 0; i < 64; ++i)
            r.advance();
        require(set.output == "+OK\r\n" && get.output == bulk("new"));
        // A maintenance tick or foreground flush can wake the owner
        // earlier. Neither should erase the cleaner's existing deadline.
        time.steady = cost + delay - 1;
        r.advance();
        require(r.reclaim_commits == 1 && !r.publishing() && r.timeout_ms() == 1);
    }
    time.steady = cost + delay;
    require(!r.timeout_ms());
    r.advance();
    require(r.reclaiming() && r.reclaim_timer_slices == !explicit_pass && !r.reclaim_pressure_slices);
    r.shutdown();
    Engine reopened(io, 100, false, Engine::Format::ring);
    require(reopened.get("48", 0)->value == (delay ? "new" : value));
    require(bool(reopened.get("60", 0)) == !expiry);
}

void reclaim_duty_restart(bool manual) {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    const std::string value(8192, 'v');
    // Extent zero is obsolete. Retiring it takes occupancy from 189 to
    // 186 pages, below the automatic trigger. One more SET crosses it.
    for (int i = 0; i < 63; ++i)
        db.put({std::to_string(i == 62 ? 0 : i), value});
    db.commit();
    require(db.needs_cleaning());
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true);
    r.set_reclaim_duty(25);
    r.advance();
    time.steady = 2;
    for (int i = 0; i < 64; ++i)
        r.advance();
    require(!db.copying() && !db.needs_cleaning() && r.reclaim_commits == 1);
    ReplyTarget set;
    send(r, set, {"SET", "2", value});
    for (int i = 0; i < 64; ++i)
        r.advance();
    require(set.output == "+OK\r\n" && db.needs_cleaning() && r.timeout_ms() == 6);
    if (manual)
        db.checkpoint();
    else
        time.steady = 8;
    require(!r.timeout_ms());
    r.advance();
    require(r.reclaiming() && r.reclaim_timer_slices == !manual);
    r.shutdown();
}

void reclaim_read_duty(bool miss, bool append, bool expiry) {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    db.enable_expiry_budget(8);
    const std::string value(8192, 'v');
    for (size_t i = 0; i < 68; ++i)
        db.put({std::to_string(i), value, expiry && i == 60 ? 1001u : 0u});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true, false, false, true);
    for (auto [idle, duty] : {std::pair{0, 50}, std::pair{25, 100}}) {
        try {
            r.enable_page_pacing(idle, duty);
            require(false);
        } catch (const std::invalid_argument&) {
        }
    }
    r.enable_page_pacing(25, 25);
    auto advance = [&] {
        for (int i = 0; i < 64; ++i)
            r.advance();
    };
    // Before the write-idle interval even a contended first slice
    // must leave the original page pacing deadline intact.
    r.advance();
    ReplyTarget early;
    send(r, early, {"GET", "58"});
    time.steady = 2;
    advance();
    require(early.output == bulk(value) && !r.reclaim_read_pauses && r.reclaim_commits == 1);
    time.steady = 24;
    advance();
    require(r.reclaim_commits == 1 && r.timeout_ms() == 1);
    time.steady = 25;
    r.advance();
    require(r.copy_inflight());
    ReplyTarget read;
    send(r, read, {"GET", miss ? "absent" : "59"});
    time.steady = 26;
    for (int i = 0; i < 64 && io.current_stage() != AsyncCommit::Stage::final_flush; ++i)
        r.advance();
    require(io.current_stage() == AsyncCommit::Stage::final_flush && !r.reclaim_read_pauses);
    time.steady = 27;
    advance();
    require(read.output == (miss ? "$-1\r\n" : bulk(value)));
    require(r.reclaim_commits == 2 && r.reclaim_read_pauses == 1 && r.reclaim_read_pause_ns == 6000000);
    require(!r.publishing() && io.order.empty() && r.timeout_ms() == 6);
    ReplyTarget set;
    if (append)
        send(r, set, {"SET", "48", "new"});
    if (expiry)
        ++time.wall;
    ReplyTarget gap;
    send(r, gap, {"GET", "48"});
    advance();
    require(gap.output == bulk(append ? "new" : value) && (!append || set.output == "+OK\r\n"));
    require(r.expiry_commits == expiry && r.reclaim_read_pauses == 1);
    // GETs in the gap cannot extend it. A foreground SET or expiry
    // publication re-arms write inactivity instead.
    auto due = (append || expiry) ? 52u : 33u;
    time.steady = due - 1;
    advance();
    require(r.reclaim_commits == 2 && r.timeout_ms() == 1);
    ++time.steady;
    r.advance();
    require(r.reclaiming());
    time.steady += 2;
    advance();
    require(r.reclaim_commits > 3 && r.reclaim_read_pauses == 1);
    r.shutdown();
    Engine reopened(io, 100, false, Engine::Format::ring);
    require(reopened.get("48", 0)->value == (append ? "new" : value));
    require(bool(reopened.get("60", 0)) == !expiry);
}

void reclaim_after_idle() {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    db.enable_expiry_budget(8);
    const std::string value(8192, 'v');
    for (size_t i = 0; i < 68; ++i)
        db.put({std::to_string(i), value, i == 60 ? 1001u : 0u});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true, false, false, true);
    try {
        r.enable_page_pacing(1001);
        require(false);
    } catch (const std::invalid_argument&) {
    }
    r.enable_page_pacing(25);
    auto advance = [&](size_t n = 64) {
        for (size_t i = 0; i < n; ++i)
            r.advance();
    };
    advance();
    require(r.reclaim_commits == 1 && db.copying());
    time.steady = 22;
    advance();
    require(r.reclaim_commits == 1 && !r.publishing());
    ReplyTarget first;
    send(r, first, {"SET", "48", "new"});
    require(r.publishing());
    // A slow final barrier must not count as quiet time.
    time.steady = 50;
    advance();
    require(first.output == "+OK\r\n" && r.reclaim_commits == 1);
    time.steady = 70;
    ++time.wall;
    advance();
    require(r.expiry_commits == 1 && r.reclaim_commits == 1);
    // Expiry appended a tombstone. GETs leave the new deadline alone.
    time.steady = 94;
    ReplyTarget read;
    send(r, read, {"GET", "48"});
    advance();
    require(read.output == bulk("new") && r.reclaim_commits == 1 && r.timeout_ms() == 1);
    ++time.steady;
    for (int i = 0; i < 100 && r.reclaim_commits < 3; ++i)
        r.advance();
    require(r.reclaim_commits == 3 && r.reclaim_timer_slices == 2 && !r.timeout_ms());
    // A new append interrupts the full-speed drain.
    ReplyTarget again;
    send(r, again, {"SET", "49", "again"});
    advance();
    require(again.output == "+OK\r\n" && !r.publishing() && r.reclaim_commits == 3);
    time.steady += 24;
    advance();
    require(r.reclaim_commits == 3 && r.timeout_ms() == 1);
    ++time.steady;
    advance(2000);
    require(!r.publishing() && !db.copying() && !db.needs_cleaning());
    // Changes in the first pass require one more lap. Neither first
    // slice is paced, and the second lap inherits the quiet deadline.
    require(r.reclaim_timer_slices + 2 == r.reclaim_commits && !r.reclaim_pressure_slices);
    r.shutdown();
    Engine reopened(io, 100, false, Engine::Format::ring);
    require(reopened.size() == 67 && !reopened.get("60", 0));
    require(reopened.get("48", 0)->value == "new" && reopened.get("49", 0)->value == "again");
}

void reclaim_growth(size_t idle_ms = 0) {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    const std::string value(8192, 'v');
    for (size_t i = 0; i < 68; ++i)
        db.put({std::to_string(i), value});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true);
    r.enable_page_pacing(idle_ms);
    auto settle = [&](size_t expected) {
        for (int i = 0; i < 64; ++i)
            r.advance();
        require(!r.publishing() && db.copying() && r.timeout_ms() == 10);
        require(r.reclaim_commits == expected && r.reclaim_growth_slices == expected - 1);
        require(!r.reclaim_pressure_slices && !r.reclaim_timer_slices);
    };
    settle(1);
    // Retiring 12 pages earns a wait for four new pages at 75% fill.
    // Two three-page appends overshoot. Keep the two pages of credit
    // for the next window, ignoring the cleaner's own writes.
    const std::string next(8192, 'n');
    for (int n = 0; n < 3; ++n) {
        ReplyTarget set;
        send(r, set, {"SET", std::to_string(48 + n), next});
        settle(1 + n);
        require(set.output == "+OK\r\n");
    }
    // A seven-key batch adds 21 pages at once. Allow one extra
    // window of credit, then defer again even with no clock progress.
    ReplyTarget batch;
    send(r, batch, {"MSETNX", "68", next, "69", next, "70", next, "71", next,
                    "72", next, "73", next, "74", next});
    settle(5);
    require(batch.output == ":1\r\n");
    r.shutdown();
    Engine reopened(io, 100, false, Engine::Format::ring);
    for (int n = 0; n < 75; ++n) {
        const auto record = reopened.get(std::to_string(n), 0);
        require(record && record->value == ((n >= 48 && n < 51) || n >= 68 ? next : value));
    }
}

void feedback_limits() {
    // One-page tails, large room values, packing, and arbitrary mixtures
    // of useful and zero-yield slices. No pass can promise more repayment
    // than its remaining source pages can provide.
    std::mt19937 random(7);
    for (size_t n = 1; n <= 2048; ++n) {
        ReclaimFeedback f;
        size_t total = 0;
        for (auto left = n; left;) {
            const auto k = std::min<size_t>(left, 1 + random() % 21);
            left -= k;
            const size_t room = (1ULL << 37) + n;
            auto amount = f.weight(k, random() % 3 ? k : k - 1, left, random() % 2 ? room : room/2, room);
            require(amount >= k && amount <= 4*k);
            total += amount;
            require(f.outstanding <= left && total == 2*(n-left) + f.outstanding);
        }
        require(!f.outstanding && total == 2*n);
    }
    ReclaimFeedback f;
    require(f.weight(12, 12, 100, 30, 61) == 24); // less than half the initial space
    require(f.weight(12, 12, 100, 31, 61) == 48);
    require(f.weight(12, 9, 88, 34, 61) == 12); // recovered three pages
    require(f.weight(12, 12, 76, 30, 61) == 12);
    require(f.extended == 1 && f.shortened == 2 && f.outstanding == 0);
}

void feedback_growth() {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    const std::string value(8192, 'v'), next(8192, 'n');
    for (size_t i = 0; i < 68; ++i)
        db.put({std::to_string(i), value});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true);
    r.enable_page_pacing(100, 0, true);
    for (int i = 0; i < 64; ++i)
        r.advance();
    require(r.reclaim_commits == 1 && r.feedback->extended == 1 && r.feedback->outstanding == 24);
    for (int n = 1; n <= 6; ++n) {
        ReplyTarget set;
        send(r, set, {"SET", std::to_string(47 + n), next});
        for (int i = 0; i < 64; ++i)
            r.advance();
        require(set.output == "+OK\r\n");
        // 18 appended pages at the 187/62 ratio pay for 54 weighted
        // pages. Two extended slices cost 24 each. The third costs 6
        // below half room, so the fourth can start on carried credit.
        require(r.reclaim_commits == size_t(1 + n / 3 + (n == 6)));
    }
    require(r.feedback->extended == 2 && r.feedback->shortened == 2 && r.feedback->outstanding == 24);
    require(r.reclaim_growth_slices == 3 && !r.reclaim_pressure_slices && !r.reclaim_timer_slices);
    time.steady = 100;
    for (int i = 0; i < 2048; ++i)
        r.advance();
    require(!r.publishing() && !db.copying() && !db.needs_cleaning() && !r.feedback->outstanding);
    r.shutdown();
    Engine reopened(io, 100, false, Engine::Format::ring);
    for (int i = 0; i < 68; ++i)
        require(reopened.get(std::to_string(i), 0)->value == (48 <= i && i <= 53 ? next : value));
}

void reclaim_pressure(bool space, bool scale = false, bool timed = false, bool pause = false,
                      bool paced = false, bool duty = false, size_t idle_ms = 0, bool feedback = false) {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    const std::string old(8192, 'o'), next(8192, 'n');
    // 82 extents consume all but the eight reserved pages. The fifth
    // extent is either obsolete or the entire log is still live.
    for (size_t i = 0; i < 82; ++i)
        db.put({std::to_string(i == 81 && space ? 4 : i), old});
    db.commit();
    require(db.bank_pages() - db.pages() == 8);
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true);
    if (scale)
        r.enable_scaled_reclaim();
    if (paced)
        r.enable_page_pacing(idle_ms, 0, feedback);
    if (pause)
        r.set_reclaim_pause(10000); // Frozen clock. Pressure must override the timer.
    if (duty)
        r.set_reclaim_duty(25);
    if (timed)
        r.enable_async_ttl_sets(false, true);
    ReplyTarget set, after, unrelated;
    send(r, set, timed ? Args{"SET", "0", next, "EX", "600"} : Args{"SET", "0", next});
    require(set.awaiting_reply && !r.storage_refusals);
    send(r, after, {"GET", "0"});
    r.advance();
    while (io.current_stage() != AsyncCommit::Stage::final_flush)
        r.advance();
    if (duty)
        time.steady = 1;
    // Carry a read into the next window and complete it after the new
    // sources. A read of the queued key still cannot pass the SET.
    r.advance();
    send(r, unrelated, {"GET", "7"});
    r.advance();
    require(r.copy_inflight() && unrelated.awaiting_reply && after.awaiting_reply);
    require(!r.extra_runs && !r.extra_ns);
    while (set.awaiting_reply && !r.storage_refusals) {
        if (r.reclaim_extra_slices && timed)
            time.steady = 1;
        r.advance();
    }
    require(r.extra_runs == 1 && r.extra_ge_250us == timed);
    require(r.extra_ns == (timed ? 1000000 : 0) && r.extra_max_ns == r.extra_ns);
    require(r.reclaim_extra_slices == (space ? 2 : 16));
    if (paced) {
        // With only eight free pages the first windows must retire
        // fewer than 12 pages. A successful three-page SET can then
        // trigger another window in the pass that publishes its reply.
        require(r.reclaim_pressure_slices >= r.reclaim_extra_slices && !r.reclaim_timer_slices);
        require(r.reclaim_growth_slices == size_t(space));
    }
    if (duty)
        require(r.reclaim_pressure_slices >= 1 && !r.reclaim_growth_slices);
    require(!r.reclaim_early_slices && r.reclaim_limit_hits == !space);
    r.shutdown();
    require(unrelated.output == bulk(old) && after.output == bulk(space ? next : old));
    require(set.output == (space ? "+OK\r\n" : "-OOM storage capacity reached\r\n"));
    require(r.storage_refusals == !space && !r.key_limit_refusals && r.commits == space);
    Engine recovered(io, 100, false, Engine::Format::ring);
    require(recovered.get("0", 0)->value == (space ? next : old));
    require(bool(recovered.get("0", 0)->expires) == (timed && space));
    require(recovered.get("4", 0)->value == old);
}

void reclaim_early(bool stale) {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    const std::string value(8192, 'v');
    for (size_t i = 0; i < 81; ++i)
        db.put({std::to_string(stale && i == 80 ? 4 : i), value});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              1, true, false, false, false, true);
    // One three-page append still fits. Stop early when the fifth
    // record is stale or yield at the bound when all records are live.
    r.advance();
    ReplyTarget set;
    send(r, set, {"SET", "0", std::string(8192, 'z')});
    r.shutdown();
    const size_t extra = stale ? 1 : 4;
    require(set.output == "+OK\r\n" && r.reclaim_commits == extra + 1);
    require(r.reclaim_early_slices == extra && r.reclaim_extra_slices == extra);
    require(!r.reclaim_limit_hits && !r.storage_refusals && r.commits == 1);
    Engine recovered(io, 100, false, Engine::Format::ring);
    require(recovered.get("0", 0)->value == std::string(8192, 'z'));
}

void reclaim_group(bool tight, bool pace) {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    const std::string old(8192, 'o'), next(8192, 'n');
    // Both logs are cleaning and have room for two more records. Only
    // the denser one enters the early cleaning window after the leader.
    for (size_t i = 0; i < (tight ? 78u : 68u); ++i)
        db.put({std::to_string(i), old});
    db.commit();
    require(db.needs_cleaning() && db.bank_pages() - db.pages() == (tight ? 20u : 50u));
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              8, true, false, false, false, true, true, pace);
    const bool split = tight && pace;
    r.advance();
    require(r.reclaiming());
    ReplyTarget first, follower, read;
    send(r, first, {"SET", "0", next});
    send(r, follower, {"SET", "1", next});
    send(r, read, {"GET", "1"});
    while (first.awaiting_reply)
        r.advance();
    const auto slices = r.reclaim_commits;
    require(first.output == "+OK\r\n" && follower.awaiting_reply == split);
    require(!split || read.output.empty());
    while (follower.awaiting_reply)
        r.advance();
    require((r.reclaim_commits > slices) == split);
    r.shutdown();
    require(!r.storage_refusals && follower.output == "+OK\r\n" && read.output == bulk(next));
    require(r.commits == (split ? 2 : 1) && r.joined_sets == !split && r.paced_groups == split);
    Engine recovered(io, 100, false, Engine::Format::ring);
    for (auto k : {"0", "1"})
        require(recovered.get(k, 0)->value == next);
}

void reclaim_failure(int fault, bool coalesce = false, bool combine_reads = false) {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    for (auto k : {"a", "b", "c", "d"})
        db.put({k, std::string(8192, 'v')});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, false, 1, false,
              false, false, false, true, coalesce);
    if (combine_reads)
        r.enable_coalesced_reclaim_reads();
    io.corrupt = fault == -1;
    io.fail_read = fault == -2;
    if (fault == -3)
        io.truncate_slot = 2;
    io.fault = fault;
    db.checkpoint();
    r.advance();
    ReplyTarget set;
    send(r, set, {"SET", "a", "unpublished"});
    bool failed = false;
    try {
        r.shutdown();
    } catch (const Fault&) {
        require(fault == -2 || fault >= 0);
        failed = true;
    } catch (const std::runtime_error&) {
        require(fault == -1 || fault == -3);
        failed = true;
    }
    require(failed && set.output.empty() && !r.reclaim_commits && !db.cleaned);
    if (fault < 0)
        require(io.sequence.empty());
}

void publication(int fault, bool nx, bool extra = false) {
    Media io;
    Engine db(io, 64, true);
    db.put({"other", "safe"});
    db.put({"cold", std::string(8192, 'x')});
    db.commit();
    io.configure_cache(16);
    require(db.get("other", 0)->value == "safe");
    auto epoch = db.epoch(), barriers = io.barriers;
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true);
    ReplyTarget writer, hot, cold, dependent;
    io.observe = &writer;
    io.fault = fault;
    bool failed = false;
    try {
        send(r, writer, {nx ? "MSETNX" : "MSET", "changed", std::string(8192, 'n'), "pair", "second"});
        require(io.sequence == "D" && db.epoch() == epoch && r.timeout_ms() == 0);
        require(!db.unchanged("changed") && !db.unchanged("pair"));
        send(r, hot, {"GET", "other"});
        send(r, cold, {"GET", "cold"});
        require(hot.output == bulk("safe") && cold.awaiting_reply && writer.output.empty());
        send(r, dependent, {"GET", "pair"});
        require(dependent.awaiting_reply && dependent.output.empty() && r.waiting() == 1);
        require(writer.awaiting_reply && io.sequence == "D");
        if (extra) {
            require(r.poll_gets_before_service() && !r.poll_gets_before_service());
            require(!cold.awaiting_reply && r.extra_get_polls == 1 && r.extra_get_completions == 1);
            require(writer.awaiting_reply && writer.output.empty() && dependent.awaiting_reply &&
                    dependent.output.empty() && r.waiting() == 1 && io.sequence == "D" &&
                    !io.polled && db.epoch() == epoch && io.barriers == barriers);
        }
        while (dependent.awaiting_reply)
            r.advance();
    } catch (const Fault&) {
        failed = true;
    }
    require(failed == (fault >= 0));
    if (failed) {
        require(writer.output.empty() && dependent.output.empty());
        require(!r.commits && db.epoch() == epoch && !db.unchanged("pair"));
        return;
    }
    require(io.sequence == "DDFWF" && io.slot == (epoch + 1) % 2);
    require(db.epoch() == epoch + 1 && io.barriers == barriers + 2 && db.unchanged("pair"));
    require(writer.output == (nx ? ":1\r\n" : "+OK\r\n") && dependent.output == bulk("second"));
    require(cold.output == bulk(std::string(8192, 'x')));
    require(r.data_writes == 2 && r.data_pages == 4 && r.completed_during_data == 2);
    require(r.commits == 1 && r.overlapped == 2 && r.completed_during_commit == 2 &&
            r.deferred == 1);
    io.observe = nullptr;
    // Remove the writer, reuse its memory and verify deletion is fenced
    // even though the affected key has already disappeared from the index.
    writer.output.clear();
    send(r, writer, {"DEL", "pair"});
    r.disconnect(writer);
    send(r, writer, {"GET", "pair"}, true);
    require(writer.output.empty() && writer.awaiting_reply);
    while (writer.awaiting_reply)
        r.advance();
    require(writer.output == "_\r\n" && r.commits == 2 && r.deferred == 2);
    ReplyTarget final;
    send(r, final, {"SET", "last", "value"});
    r.shutdown();
    require(final.output == "+OK\r\n" && r.commits == 3);
    io.configure_cache(0);
    Engine recovered(io, 64);
    require(!recovered.get("pair", 0) && recovered.get("last", 0)->value == "value");
}

void staged_collision(bool cache) {
    // These keys have the same home slot in a five-slot index and the
    // same high 32 bits. Their low 12 bits select different mutation bits.
    std::string first = "88274", other = "45500";
    auto a = hash_key(first), b = hash_key(other);
    require(a % 5 == b % 5 && a >> 32 == b >> 32 && a % 4096 != b % 4096);
    Media io;
    Engine db(io, 4, true);
    io.configure_cache(cache ? 16 : 0);
    db.batch({{first, "old"}, {other, "safe"}});
    db.commit();
    auto writes = io.writes;
    auto pages = db.pages();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true);
    ReplyTarget writer, reader, dependent;
    std::string v(8192, 'v');
    send(r, writer, {"MSET", first, std::string(8192, 'x'), first, v});
    require(db.size() == 2 && db.pages() == pages + 6 && io.writes == writes);
    require(io.sequence == "D" && db.unchanged(other) && !db.unchanged(first));
    require(!db.plan_get(other) && !io.cached_read(2 + pages, 3));
    send(r, dependent, {"GET", first});
    send(r, reader, {"GET", other});
    require(reader.output == bulk("safe") && !r.submitted && r.completed_during_data == 1);
    // Data completion alone must not publish the cache entry or either reply.
    for (int i = 0; i < 10 && io.sequence != "DDF"; ++i)
        r.advance();
    require(io.sequence == "DDF");
    require(!io.cached_read(2 + pages + 3, 3) && dependent.output.empty() && writer.output.empty());
    r.shutdown();
    require(io.sequence == "DDFWF" && io.writes == writes + 7);
    require(writer.output == "+OK\r\n" && dependent.output == bulk(v));
    require(r.data_writes == 2 && r.data_pages == 6);
    // The first fingerprint now names a published three-page record.
    // Probe past it on both a cache hit and an async completion.
    require(db.plan_get(other)->pages == 3);
    ReplyTarget probe;
    auto issued = r.submitted;
    send(r, probe, {"GET", other});
    r.shutdown();
    // The next cold candidate uses a second asynchronous submission.
    // A warm chain must complete without issuing either command.
    require(probe.output == bulk("safe") && r.submitted == issued + (cache ? 0 : 2));
    io.configure_cache(0);
    Engine recovered(io, 4);
    require(recovered.size() == 2 && recovered.get(first, 0)->value == v);
    require(recovered.get(other, 0)->value == "safe");
}

// Match the heavily overwritten owner of a 64 MiB four-owner log. Its
// first record goes stale immediately. The cold prefix stays live.
// Mixed widths increase source extent count at identical live pages.
void hot_prefix(bool oldest, bool scale, bool mixed = false) {
    Media io;
    io.blocks = 4096;
    io.bytes.resize(io.blocks * page);
    io.oldest_first = oldest;
    Engine db(io, 2048, true, Engine::Format::ring);
    db.ring_start(mixed ? 90 : 94);
    db.enable_expiry_budget(8);
    const size_t count = mixed ? 1716 : 1149;
    auto width = [mixed](size_t id) { return !mixed || id < 16 ? 2 : (id - 16) % 3; };
    auto key = [width](size_t id) {
        auto k = std::to_string(id);
        k.resize(std::array{8, 64, 256}[width(id)], '\0');
        return k;
    };
    auto value = [width](size_t version, size_t id = 0) {
        auto v = std::to_string(version);
        v.resize(std::array{1024, 4096, 8192}[width(id)], 'v');
        return v;
    };
    for (size_t id = 0; id < count; ++id) {
        db.put({key(id), value(0, id)});
        db.commit();
    }
    require(db.ring_extents() == count);
    require(db.pages() == 3447 && !db.needs_cleaning());
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 8, true, false, true, false, true, true, true, true);
    r.enable_resume_gets(ResumeGets::queued);
    if (scale)
        r.enable_scaled_reclaim();
    size_t latest = 0;
    for (size_t round = 0; round < 20; ++round) {
        std::array<ReplyTarget, 16> writes;
        for (size_t i = 0; i < writes.size(); ++i)
            send(r, writes[i], {"SET", key(0), value(round * 16 + i + 1)});
        ReplyTarget dependent;
        send(r, dependent, {"GET", key(0)});
        for (unsigned i = 0; dependent.awaiting_reply && i < 50000; ++i)
            r.advance();
        require(!dependent.awaiting_reply);
        for (size_t i = 0; i < writes.size(); ++i) {
            require(!writes[i].awaiting_reply);
            if (writes[i].output == "+OK\r\n")
                latest = round * 16 + i + 1;
            else
                require(writes[i].output == "-OOM storage capacity reached\r\n");
        }
        require(dependent.output == bulk(value(latest)));
    }
    r.shutdown();
    require(r.reclaim_limit_hits == r.storage_refusals);
    require(scale ? !r.storage_refusals : (mixed ? r.storage_refusals > 4 : r.storage_refusals == 4));
    require(!r.key_limit_refusals && latest == 320 && r.paced_groups && r.joined_sets);
    require((r.reclaim_scaled_slices > 0) == scale);
    if (scale)
        require(r.reclaim_extra_slices == r.reclaim_early_slices);
    require(r.commits + r.joined_sets + r.storage_refusals == 320);
    Engine recovered(io, 2048, false, Engine::Format::ring);
    require(recovered.ring_extents() == db.ring_extents());
    require(recovered.size() == count && recovered.get(key(0), 0)->value == value(latest));
    for (size_t id = 1; id < count; ++id)
        require(recovered.get(key(id), 0)->value == value(0, id));
}

// Each of the four publication operations completes on its second poll.
// Cross each poll with both read completion orders and a writer disconnect.
void schedule(unsigned step, unsigned elapsed, bool oldest, bool detach) {
    Media io;
    io.oldest_first = oldest;
    Engine db(io, 16, true);
    db.put({"short", "live", 1001});
    db.put({"other", "safe"});
    db.commit();
    auto profile = std::make_unique<ReadProfile>();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, profile.get(), "durable", 10, 2, true, true, {time});
    ReplyTarget writer, dependent, short_lived, other;
    require(r.timeout_ms() == 10);
    send(r, writer, {"SET", "key", "committed"});
    send(r, dependent, {"GET", "key"});
    require(r.waiting() == 1);
    for (unsigned poll = 0; poll < 8; ++poll) {
        if (poll == step) {
            send(r, short_lived, {"GET", "short"});
            send(r, other, {"GET", "other"});
            require(short_lived.awaiting_reply && other.awaiting_reply);
            if (detach)
                r.disconnect(writer);
            time.steady = elapsed;
            time.wall = 1001; // Both reads were admitted before expiry.
        }
        r.advance();
        require(dependent.output.empty() && dependent.awaiting_reply);
        if (poll == step && poll < 7)
            require(short_lived.awaiting_reply != oldest && other.awaiting_reply == oldest);
        if (poll < 7)
            require(writer.output.empty() && io.services == 0 && r.timeout_ms() == 0);
    }
    require(writer.output == (detach ? "" : "+OK\r\n") && io.sequence == "DFWF");
    require(io.services == (elapsed >= 10 ? 1u : 0u));
    for (int i = 0; i < 4 && dependent.awaiting_reply; ++i)
        r.advance();
    require(short_lived.output == bulk("live") && other.output == bulk("safe"));
    require(dependent.output == bulk("committed") && !r.waiting());
    require(profile->storage.samples.sum == 2ULL * elapsed * 1000000);
    require(profile->queue.samples.sum == 1ULL * elapsed * 1000000);
    require(r.timeout_ms() == (elapsed < 10 ? 10 - int(elapsed) : 10));
    ReplyTarget expired;
    send(r, expired, {"GET", "short"});
    r.shutdown();
    require(expired.output == "$-1\r\n");
    Engine recovered(io, 16);
    require(recovered.get("key", time.wall)->value == "committed");
    require(!recovered.get("short", time.wall));
}

// A complete trace retains the two durability barriers even if polling
// sees no completion on the first attempt at each stage.
void trace_publication() {
    Media io;
    Engine db(io, 16, true);
    VirtualClock::State time{1, 1000};
    VirtualClock clock{time};
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, clock);
    RequestLog log;
    require(log.claim(1) && !log.claim(1) && !log.claim(65) && !log.claim(0));
    ReplyTarget writer, reader;
    auto* w = writer.request = log.start(1, 0, false, clock.now());
    auto* g = reader.request = log.start(2, 0, true, clock.now());
    send(r, writer, {"SET", "key", "committed"});
    send(r, reader, {"GET", "key"});
    for (int i = 0; i < 10; ++i) {
        ++time.steady;
        r.advance();
    }
    auto ms = [](auto point) {
        return std::chrono::duration_cast<std::chrono::milliseconds>(point.time_since_epoch()).count();
    };
    require(ms(w->issued) == 1 && ms(w->submitted) == 1 && ms(w->data_done) == 3);
    require(ms(w->flush_done) == 5 && ms(w->descriptor_done) == 7 && ms(w->ready) == 9);
    require(ms(g->admitted) == 1 && ms(g->issued) == 10 && ms(g->submitted) == 10);
    require(ms(g->data_done) == 11 && ms(g->ready) == 11 && !reader.awaiting_reply);
    require(reader.output == bulk("committed") && writer.output == "+OK\r\n");
    r.shutdown();
}

void trace_reclaim(bool expired, bool coalesce = false) {
    Media io;
    Engine db(io, 16, true, Engine::Format::ring);
    const std::string value(8192, 'v');
    for (auto k : {"a", "b", "c", "d"})
        db.put({k, value, expired ? 1ULL : 0ULL});
    db.commit();
    db.checkpoint();
    VirtualClock::State time{1, 1000};
    VirtualClock clock{time};
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, clock,
                                 false, 1, false, false, false, false, true, coalesce);
    RequestLog log(1, false, false, false, true);
    r.requests = &log;
    require(!log.reclaim(0, 1, 0)); // No trace requested before the first marked command.
    ReplyTarget get;
    get.request = log.start(1, 0, true, clock.now());
    for (int i = 0; i < 4; ++i) {
        r.advance();
        ++time.steady;
    }
    require(r.copy_inflight() == 1);
    // Finish the final source at t=5 but drain a foreground read at t=6.
    io.oldest_first = true;
    send(r, get, {"GET", "a"});
    while (r.reclaiming()) {
        r.advance();
        ++time.steady;
    }
    require(get.output == (expired ? "$-1\r\n" : bulk(value)));
    require(r.reclaim_commits == 1 && db.epoch() == 3);
    std::ostringstream result, expected;
    log.dump(result);
    expected << "RECLAIM 0 3 0 12 " << (expired ? "0 0" : coalesce ? "12 1" : "12 4");
    auto stamp = [&](int t) { expected << ' ' << t*1000000 << ' ' << t*10000; };
    for (int t : {1, 1, 5, 6, 6})
        stamp(t);
    for (int t = 8; t <= (expired ? 12 : coalesce ? 14 : 20); t += 2)
        stamp(t);
    expected << "\nRECLAIM_END 1\nTRACE_END 1 0 0\n";
    require(result.str().ends_with(expected.str()));
}

void checkpoint_reads(bool reserved, bool oldest, bool abort) {
    Media io;
    Engine db(io, 6, true); // Eight index positions fit in one copy window.
    if (reserved)
        db.reserve_checkpoint();
    const std::string blob(8192, 'v');
    db.batch({{"keep", blob}, {"update", "v1"}, {"gone", "delete"}, {"ttl", "soon", 1001}});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 false, 1, false, true);
    db.checkpoint();
    r.advance();
    require(db.copying() && !db.cleaned && r.copy_inflight() == 4 && r.copy_reads == 4);
    io.hold_copy = true;
    ReplyTarget reader, writer;
    send(r, reader, {"GET", "keep"});
    r.advance();
    require(reader.output == bulk(blob) && r.copy_inflight() == 4);
    auto mutation = [&](Args args, View reply) {
        writer.output.clear();
        send(r, writer, std::move(args));
        for (size_t i = 0; writer.awaiting_reply && i < 32; ++i)
            r.advance();
        require(!writer.awaiting_reply && writer.output == reply && r.copy_inflight() == 4);
    };
    mutation({"SET", "update", blob}, "+OK\r\n");
    if (abort) {
        // Abandon the current shadow and immediately request the same bank
        // again. The old completion must not advance the replacement cursor.
        io.fail_shadow = true;
        mutation({"SET", "update", "v3"}, "+OK\r\n");
        io.fail_shadow = false;
        require(!db.copying());
        mutation({"TOWER.CHECKPOINT"}, "+QUEUED\r\n");
    }
    mutation({"DEL", "gone"}, ":1\r\n");
    mutation({"SET", "new", "added"}, "+OK\r\n");
    mutation({"TOWER.CHECKPOINT"}, "+QUEUED\r\n");
    time.wall = 1001;
    io.hold_copy = false;
    io.oldest_first = oldest;
    for (size_t i = 0; i < 64 && db.copying(); ++i)
        r.advance();
    require(!r.copy_inflight() && db.cleaned == 1 && db.expired == 1);
    require(abort ? (r.copy_reads > 4 && !r.copy_changed) : r.copy_changed >= 2);
    auto& cost = db.checkpoints;
    require(cost.aborted == abort && cost.published_pages == db.pages() &&
            cost.retired_pages + cost.min_free_pages == db.bank_pages());
    if (!abort)
        require(cost.copied == 1 && cost.mirrored == 3 && cost.shadow_pages == db.pages());
    else
        require(cost.shadow_pages > db.pages());
    r.shutdown();
    Engine reopened(io, 6);
    require(reopened.size() == 3 && !reopened.get("gone", 0) && !reopened.get("ttl", 0));
    require(reopened.get("update", 0)->value == (abort ? "v3" : blob));
    require(reopened.get("keep", 0)->value == blob && reopened.get("new", 0)->value == "added");
}

// Two keys share a home position. After both are deleted the later
// key reuses the first tombstone and crosses the pending window in either
// direction. The third key occupies a position empty at submission.
void mirror_reinsert(bool wrap, bool reserved) {
    Media io;
    Engine db(io, 16, true);
    if (reserved)
        db.reserve_checkpoint();
    db.defer_mirrors();
    auto at = [](std::string prefix, size_t slot) {
        while (hash_key(prefix) % 20 != slot)
            prefix += "x";
        return prefix;
    };
    auto a = at("a", wrap ? 19 : 7), b = at("b", wrap ? 19 : 7), c = at("c", 5);
    db.batch({{a, "v1"}, {b, "v2"}});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, false, 1, false, true);
    db.checkpoint();
    io.hold_copy = true;
    r.advance();
    require(r.copy_inflight() == 1);
    auto run = [&](Args cmd, View response) {
        ReplyTarget client;
        send(r, client, std::move(cmd));
        for (int i = 0; i < 16 && client.awaiting_reply; ++i)
            r.advance();
        require(client.output == response && !client.awaiting_reply && r.copy_inflight() == 1);
    };
    run({"DEL", a}, ":1\r\n");
    run({"DEL", b}, ":1\r\n");
    run({"SET", b, "v3"}, "+OK\r\n");
    run({"SET", c, "inserted"}, "+OK\r\n");
    require(db.checkpoints.deferred == (wrap ? 2 : 1));
    require(db.checkpoints.mirrored == (wrap ? 2 : 3));
    io.hold_copy = false;
    for (int cycle = 1; cycle <= 2; ++cycle) {
        db.checkpoint();
        for (int i = 0; i < 64 && db.copying(); ++i)
            r.advance();
        require(db.cleaned == size_t(cycle) && !r.copy_inflight());
    }
    r.shutdown();
    Engine reopened(io, 16);
    require(reopened.size() == 2 && !reopened.get(a, 0));
    require(reopened.get(b, 0)->value == "v3" && reopened.get(c, 0)->value == "inserted");
}

void work_clock() {
    using namespace std::chrono;
    WorkProfile p;
    auto start = WorkProfile::Time{} + seconds(1);
    p.begin(start);
    p.change(WorkProfile::inbox, start + microseconds(1));
    p.change(WorkProfile::command, start + microseconds(10));
    p.change(WorkProfile::source_probe, start + microseconds(13));
    p.change(WorkProfile::command, start + microseconds(313));
    p.change(WorkProfile::inbox, start + microseconds(315));
    p.change(WorkProfile::other, start + microseconds(320));
    p.end(start, start + microseconds(325));
    auto& t = p.total;
    require(t.passes == 1 && t.active_ns == 325000);
    require(t.ns[WorkProfile::source_probe] == 300000 && t.ns[WorkProfile::command] == 5000);
    require(t.ns[WorkProfile::inbox] == 14000 && t.ns[WorkProfile::other] == 6000);
    p.begin(start + seconds(1));
    p.end(start + seconds(1), start + seconds(1) + microseconds(3));
    require(t.passes == 2 && t.active_ns == 328000 && t.ns[WorkProfile::other] == 9000);
    // Disabled intervals and stack unwinding must not leak a scope into the next poll.
    {
        WorkProfile::Scope off(&p, WorkProfile::maintenance);
        require(!p.running && !t.calls[WorkProfile::maintenance]);
    }
    start = WorkProfile::Clock::now();
    p.begin(start);
    try {
        WorkProfile::Scope scope(&p, WorkProfile::maintenance);
        WorkProfile::Scope inner(&p, WorkProfile::shadow_append);
        throw Fault{};
    } catch (const Fault&) {
        require(p.part == WorkProfile::other);
    }
    p.end(start, WorkProfile::Clock::now());
    require(t.calls[WorkProfile::maintenance] == 1 && t.calls[WorkProfile::shadow_append] == 1);
}

void sparse_copy(bool reserved, bool defer) {
    Media io;
    Engine db(io, 256, true); // 320 index positions.
    if (reserved)
        db.reserve_checkpoint();
    if (defer)
        db.defer_mirrors();
    db.skip_empty_slots();
    auto at = [](size_t slot) {
        for (size_t j = 0;; ++j) {
            auto k = std::to_string(j);
            if (hash_key(k) % 320 == slot)
                return k;
        }
    };
    auto tomb = at(12), behind = at(42), live = at(80), ahead = at(201);
    db.batch({{tomb, "deleted"}, {live, "keep"}});
    db.commit();
    db.put({tomb, "", 0, true});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, false, 1, false, true);
    db.checkpoint();
    io.hold_copy = true;
    r.advance();
    require(db.checkpoints.skipped == 64 && !r.copy_inflight());
    r.advance();
    require(db.checkpoints.skipped == 72 && r.copy_inflight() == 1);
    auto run = [&](Args cmd, View reply) {
        ReplyTarget client;
        send(r, client, std::move(cmd));
        for (int i = 0; i < 16 && client.awaiting_reply; ++i)
            r.advance();
        require(!client.awaiting_reply && client.output == reply && r.copy_inflight() == 1);
    };
    run({"SET", tomb, "reused"}, "+OK\r\n");
    run({"SET", behind, "v1"}, "+OK\r\n");
    run({"DEL", behind}, ":1\r\n");
    run({"SET", behind, "v2"}, "+OK\r\n");
    run({"SET", ahead, "future"}, "+OK\r\n");
    require(db.checkpoints.deferred == size_t(defer));
    require(db.checkpoints.mirrored == (defer ? 4 : 5));
    auto verify = [&] {
        Engine recovered(io, 256);
        require(recovered.size() == 4 && recovered.get(live, 0)->value == "keep");
        require(recovered.get(tomb, 0)->value == "reused" && recovered.get(behind, 0)->value == "v2");
        require(recovered.get(ahead, 0)->value == "future");
    };
    verify();
    io.hold_copy = false;
    for (size_t n = 0; n < 32 && db.copying(); ++n)
        r.advance();
    require(db.cleaned == 1 && db.checkpoints.skipped > 200 && !r.copy_inflight());
    verify();
    for (auto& key : {tomb, behind, live, ahead})
        db.put({key, "", 0, true});
    db.commit();
    db.checkpoint();
    auto prior = db.checkpoints.skipped;
    for (size_t n = 0; n < 32 && db.copying(); ++n)
        r.advance();
    require(db.cleaned == 2 && db.checkpoints.skipped - prior == 287);
    r.shutdown();
    require(Engine(io, 256).size() == 0);
}

void writer_exclusion() {
    Media io;
    using Stage = AsyncCommit::Stage;
    auto rejected = [](auto call) {
        try {
            call();
        } catch (const std::logic_error&) {
            return;
        }
        throw std::runtime_error("writer admitted incompatible work");
    };
    const std::string bytes(page, 'v');
    std::vector<DataWrite> data(AsyncReader::copy_slots + 2, {2, bytes});
    rejected([&] { io.start_shadow({}); });
    rejected([&] { io.start_shadow(data); });
    data.resize(2);
    data[1].block = 1;
    rejected([&] { io.start_shadow(data); });
    require(io.sequence.empty() && io.current_stage() == Stage::idle);
    data[1].block = 3;
    io.start_shadow(data);
    rejected([&] { io.start_shadow(data); });
    rejected([&] { io.start(0, bytes, {}); });
    rejected([&] { io.poll_commit(); });
    require(io.current_stage() == Stage::shadow && io.sequence == "S");
    for (int i = 0; i < 4; ++i)
        require(io.poll_shadow() == (i == 3));
    rejected([&] { io.poll_shadow(); });
    require(io.current_stage() == Stage::idle && io.sequence == "SS");
    io.start(1, bytes, data);
    while (io.current_stage() != Stage::idle) {
        rejected([&] { io.start_shadow(data); });
        rejected([&] { io.poll_shadow(); });
        io.poll_commit();
    }
    require(io.sequence == "SSDDFWF");
}

std::string shadow_key(size_t pos) {
    auto key = std::to_string(pos);
    while (hash_key(key) % 20 != pos)
        key += 'x';
    return key;
}

// Pack a small record before each large record in the active bank (12
// pages). Copying the large records first needs 16 pages in a 15-page
// bank. A two-page append is already staged when the second pair fails.
void retired_shadow(bool reserved) {
    Media io;
    io.blocks = 32;
    Engine db(io, 16, true);
    if (reserved)
        db.reserve_checkpoint();
    const std::string small(3800, 's'), large(8192, 'l');
    for (size_t i = 0; i < 4; ++i) {
        db.put({shadow_key(i + 4), small});
        db.put({shadow_key(i), large});
    }
    db.commit();
    require(db.pages() == 12);
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              1, true, true, false, true);
    for (int i = 0; i < 64 && !db.checkpoints.aborted; ++i)
        r.advance();
    require(db.checkpoints.aborted == 1 && !db.copying() && r.shadow_pending());
    require(io.sequence == "SSSSS" && io.slot == 29 && io.submitted_bytes.size() == 2 * page);
    io.hold_shadow = true;
    ReplyTarget drop, retry;
    send(r, drop, {"DEL", shadow_key(3)});
    send(r, retry, {"TOWER.CHECKPOINT"});
    for (int i = 0; i < 16; ++i)
        r.advance();
    require(!db.copying() && !db.cleaned && r.waiting() == 2);
    require(drop.output.empty() && retry.output.empty() && io.sequence == "SSSSS");
    io.hold_shadow = false;
    for (int i = 0; i < 128 && !db.cleaned; ++i)
        r.advance();
    r.shutdown();
    require(db.cleaned == 1 && db.checkpoints.aborted == 1 && !io.submitted);
    require(drop.output == ":1\r\n" && retry.output == "+QUEUED\r\n");
    Engine recovered(io, 16);
    require(recovered.size() == 7 && !recovered.get(shadow_key(3), 0));
    for (size_t i = 0; i < 8; ++i)
        if (i != 3)
            require(recovered.get(shadow_key(i), 0)->value == (i < 4 ? large : small));
}

// Hold a destination write while serving unrelated reads. Publication
// and bank reuse must wait for every extent, including during shutdown.
void pending_shadow(int fault, bool stop) {
    Media io;
    Engine db(io, 16, true);
    auto at = shadow_key;
    const std::string blob(8192, 'v');
    for (size_t i : {0, 1, 2, 3, 12})
        db.put({at(i), blob});
    db.commit();
    auto epoch = db.epoch(), barriers = io.barriers;
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true,
              1, true, true, true, true);
    io.hold_shadow = true;
    io.fault = fault;
    ReplyTarget writer, first, second, third, dependent;
    bool failed = false;
    try {
        db.checkpoint();
        for (int i = 0; i < 10 && !r.shadow_pending(); ++i)
            r.advance();
        require(r.shadow_pending() && r.append_peak == 4 && r.append_extents == 4);
        require(io.sequence == "S" && io.current_stage() == AsyncCommit::Stage::shadow);
        send(r, writer, {"SET", at(0), "next"});
        send(r, dependent, {"GET", at(0)});
        send(r, first, {"GET", at(12)});
        send(r, second, {"GET", at(1)});
        send(r, third, {"GET", at(2)});
        for (int i = 0; i < 10; ++i)
            r.advance();
        require(first.output == bulk(blob) && second.output == bulk(blob));
        require(r.gets_during_append == 2 && r.waiting() == 3 && third.output.empty());
        require(writer.output.empty() && dependent.output.empty() && db.epoch() == epoch);
        require(db.cleaned == 0 && io.barriers == barriers && io.sequence == "S");
        if (stop)
            r.disconnect(writer);
        io.hold_shadow = false;
        if (!stop)
            for (int i = 0; i < 100 && (db.copying() || dependent.awaiting_reply); ++i)
                r.advance();
        r.shutdown();
    } catch (const Fault&) {
        failed = true;
    }
    require(failed == (fault >= 0));
    if (failed) {
        require(writer.output.empty() && dependent.output.empty() && io.barriers == barriers);
        require(!db.cleaned && db.epoch() == epoch);
    } else {
        require(!io.submitted && !r.shadow_pending() && !r.waiting());
        require(io.sequence.starts_with("SSSS") && io.sequence.find("FWF") != std::string::npos);
        require(writer.output == (stop ? "" : "+OK\r\n") && dependent.output == bulk("next"));
        require(third.output == bulk(blob) && db.cleaned == size_t(!stop));
        require(db.epoch() == epoch + 1 + db.cleaned);
        require(io.barriers == barriers + 2 * (1 + db.cleaned));
    }
    Engine recovered(io, 16);
    require(recovered.get(at(0), 0)->value == (failed ? blob : "next"));
    for (size_t i : {1, 2, 3, 12})
        require(recovered.get(at(i), 0)->value == blob);
}

void copy_pressure() {
    Media io;
    Engine db(io, 6, true);
    for (int i = 0; i < 6; ++i)
        db.put({std::to_string(i), "value"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, false, 1, false, true);
    db.checkpoint();
    r.advance();
    require(r.copy_peak == 6);
    std::array<ReplyTarget, 14> peers;
    for (auto& peer : peers) {
        send(r, peer, {"GET", "0"});
        r.advance();
    }
    require(db.cleaned == 1 && r.copy_yields > 0);
    r.shutdown();
    for (auto& peer : peers)
        require(peer.output == bulk("value"));
    require(io.order.empty());
}

void copy_failure(int mode) {
    Media io;
    Engine db(io, 6, true);
    db.put({"key", "persist"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, false, 1, false, true);
    db.checkpoint();
    io.corrupt = mode == 1;
    io.fail_read = mode == 2;
    r.advance();
    require(io.order.size() == 1);
    if (mode == 3)
        io.truncate_slot = io.order.front();
    bool failed = false;
    try {
        if (mode == 0)
            r.shutdown();
        else
            r.advance();
    } catch (const Fault&) {
        require(mode == 2);
        failed = true;
    } catch (const std::runtime_error& error) {
        require(View(error.what()).starts_with(mode == 1 ? "invalid record" : "invalid checkpoint DMA"));
        failed = true;
    }
    require(failed == (mode != 0) && db.cleaned == 0);
    if (!mode)
        require(io.order.empty() && r.copy_inflight() == 0);
    Engine recovered(io, 6);
    require(recovered.get("key", 0)->value == "persist");
}

void pass_budgets() {
    Media io;
    Engine db(io, 16, true);
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 false, 1, true);
    // Misses consume no slots. Queue and socket work share the same limit.
    std::array<ReplyTarget, 14> reads;
    for (size_t i = 0; i < 9; ++i)
        send(r, reads[i], {"GET", "missing"});
    require(!r.submitted && r.waiting() == 5 && r.read_budget_stops == 5);
    r.advance();
    require(r.waiting() == 1 && reads[8].awaiting_reply && !reads[7].awaiting_reply);
    r.advance();
    for (size_t i = 9; i < reads.size(); ++i)
        send(r, reads[i], {"GET", "missing"});
    require(r.waiting() == 2);
    r.advance();
    for (auto& client : reads)
        require(client.output == "$-1\r\n");
    // Checkpointing spends at most four index positions per maintenance turn.
    db.checkpoint();
    auto passes = (Index(16).slots() + 3) / 4;
    for (size_t i = 0; i < passes; ++i) {
        require(db.copying());
        r.advance();
    }
    require(!db.copying() && db.cleaned == 1);
    // A no-op DEL uses a write turn even without an asynchronous publication.
    ReplyTarget a, b, writer, follow;
    send(r, a, {"DEL", "absent"});
    send(r, b, {"DEL", "absent"});
    require(a.output == ":0\r\n" && b.awaiting_reply && r.group_budget_stops == 1);
    send(r, writer, {"SET", "key", "persist"});
    send(r, follow, {"GET", "key"});
    r.disconnect(writer);
    r.shutdown();
    require(!r.waiting() && b.output == ":0\r\n" && writer.output.empty());
    require(follow.output == bulk("persist") && io.sequence == "DFWF");
    Engine recovered(io, 16);
    require(recovered.get("key", 0)->value == "persist");
}

void async_expiry_order(bool detach, bool oldest, bool scan = false) {
    Media io;
    Engine db(io, 9, true, Engine::Format::ring);
    db.enable_expiry_budget(8);
    const std::string value(8192, 'x');
    for (int i = 0; i < 8; ++i)
        db.put({std::to_string(i), value, 1000});
    db.put({"safe", "keep"});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true, false, false, true);
    r.enable_resume_gets(scan ? ResumeGets::maintenance : ResumeGets::queued);
    io.forbid_sync = io.hold_copy = true;
    time.steady = 10;
    auto before = r.visible_counts();
    r.advance();
    require(r.expiring() && r.copy_inflight() == 8 && !r.reclaiming() && r.timeout_ms() == 0);
    // Allow two GETs while even the oldest candidate is stalled. Both
    // retain the admission time if the wall clock rolls forward again.
    ReplyTarget live, prior, extra, safe, changed, replacement, dependent;
    time.wall = 999;
    send(r, live, {"GET", "safe"});
    send(r, prior, {"GET", "0"});
    send(r, extra, {"GET", "safe"});
    ReplyTarget bypass;
    if (scan) {
        // With the source read allowance exhausted, queue a dependent GET
        // and a miss. Roll back the wall clock during publication below.
        send(r, changed, {"GET", "3"});
        send(r, bypass, {"GET", "missing"}, true);
    }
    require(r.waiting() == (scan ? 3 : 1));
    time.wall = 1000;
    r.advance();
    r.advance();
    require(live.output == bulk("keep") && prior.output == bulk(value) && extra.output.empty());
    require(r.gets_during_expiry_reads == 2 && !db.expired && io.sequence.empty());
    io.hold_copy = false;
    io.oldest_first = oldest;
    for (int n = 0; io.sequence.empty(); ++n) {
        require(n < 10 && r.visible_counts() == before);
        r.advance();
    }
    require(db.expired == 8 && db.size() == 1 && r.visible_counts() == before);
    require(!r.copy_inflight() && r.expiry_reads == 8 && io.sequence == "D");
    // A changed key waits through the final flush. An independent GET
    // can still complete, including the queued one from the prior phase.
    time.wall = 999;
    if (!scan)
        send(r, changed, {"GET", "3"});
    send(r, safe, {"GET", "safe"});
    send(r, replacement, {"SET", "3", "new"});
    send(r, dependent, {"GET", "3"});
    if (detach)
        r.disconnect(replacement);
    for (int n = 0; r.expiring(); ++n) {
        require(n < 10 && r.visible_counts() == before && changed.output.empty());
        require(dependent.output.empty() && replacement.output.empty());
        r.advance();
    }
    require(r.expiry_commits == 1 && io.sequence == "DFWF");
    require(extra.output == bulk("keep") && safe.output == bulk("keep"));
    require(r.gets_during_expiry_commit == (scan ? 3 : 2) && r.visible_counts().first == 1);
    require(r.maintenance_gets == size_t(scan) && bypass.output == (scan ? "_\r\n" : ""));
    r.shutdown();
    require(changed.output == "$-1\r\n" && dependent.output == bulk("new"));
    require(replacement.output == (detach ? "" : "+OK\r\n"));
    require(io.order.empty() && io.sequence == "DFWFDFWF");
    io.forbid_sync = false;
    Engine reopened(io, 9, false, Engine::Format::ring);
    require(reopened.size() == 2 && reopened.get("3", 0)->value == "new");
    require(reopened.get("safe", 0)->value == "keep");
}

void async_expiry_clock(bool warm) {
    Media io;
    if (warm)
        io.configure_cache(32);
    Engine db(io, 50, true, Engine::Format::ring);
    db.enable_expiry_budget(2);
    for (int i = 0; i < 7; ++i)
        db.put({std::to_string(i), "old", 1000});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true, false, false, true);
    io.forbid_sync = true;
    time.steady = 10;
    r.advance();
    require(r.expiring() && r.copy_inflight() == (warm ? 0 : 2));
    time.wall = 999;
    for (int i = 0; !r.timeout_ms(); ++i) {
        require(i < 50);
        r.advance();
    }
    require(db.size() == 7 && !db.expired && !r.expiry_commits && io.sequence.empty());
    time.wall = 1001;
    time.steady += 10;
    for (int i = 0; !r.timeout_ms(); ++i) {
        require(i < 80);
        r.advance();
    }
    require(!db.size() && db.expired == 7 && r.expiry_commits == 4);
    require(r.expiry_reads == (warm ? 0 : 14) && io.order.empty());
}

// Keep the clock fixed during each wave. All old records are logically
// absent, but their slots compete with the cleaner and replacement writes.
void async_expiry_wrap(size_t budget) {
    Media io;
    io.blocks = 1024;
    io.bytes.resize(io.blocks * page);
    Engine db(io, 512, true, Engine::Format::ring);
    db.enable_expiry_budget(budget);
    db.ring_start(75);
    auto key = [](int i) { return std::to_string(i) + std::string(250, char(i)); };
    auto payload = [](int i, int generation) {
        return std::string(i % 8 ? 1024 : 8192, char(generation));
    };
    for (int i = 0; i < 512; ++i) {
        db.put({key(i), payload(i, 0), 1000});
        db.commit();
    }
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true, true, false, true);
    r.enable_resume_gets(ResumeGets::queued);
    for (int wave = 1; wave <= 3; ++wave) {
        io.oldest_first = wave % 2;
        db.checkpoint();
        time.steady += 10;
        time.wall = wave * 1000;
        r.advance();
        require(r.expiring());
        std::array<ReplyTarget, 4> commands;
        for (int j = 0; j < 512; ++j) {
            auto& target = commands[j % commands.size()];
            for (int turns = 0; target.awaiting_reply; ++turns) {
                require(turns < 500);
                r.advance();
            }
            if (j >= 4)
                require(target.output == "+OK\r\n");
            target.output.clear();
            auto i = j * 137 % 512;
            send(r, target, {"SET", key(i), payload(i, wave), "PX", "1000"});
        }
        for (int turns = 0; !r.timeout_ms(); ++turns) {
            require(turns < 20000);
            r.advance();
        }
        for (auto& command : commands)
            require(command.output == "+OK\r\n");
        require(!r.expiring() && !r.reclaiming() && !r.waiting() && io.order.empty());
        // Replay with the default sweep and check the value and TTL even
        // for keys updated behind the scan cursor during relocation.
        Engine recovered(io, 512, false, Engine::Format::ring);
        require(recovered.size() == 512);
        for (int i = 0; i < 512; ++i) {
            auto record = recovered.get(key(i), time.wall);
            require(record && record->value == payload(i, wave) &&
                    record->expires == time.wall + 1000);
        }
    }
    require(r.expiry_interleaves && r.expiry_commits && r.reclaim_commits && db.ring_stats.wraps);
    require(!r.storage_refusals && !r.key_limit_refusals);
}

void async_expiry_failure(int fault) {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    db.enable_expiry_budget(1);
    db.put({"dead", "old", 1000});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true, false, false, true);
    time.steady = 10;
    io.forbid_sync = true;
    io.fail_read = fault == -1;
    io.corrupt = fault == -2;
    io.truncate_slot = fault == -3 ? 2 : SIZE_MAX;
    io.fault = fault;
    ReplyTarget queued;
    r.advance();
    send(r, queued, {"SET", "dead", "new"});
    bool failed = false;
    try {
        r.shutdown();
    } catch (const Fault&) {
        failed = fault >= -1;
    } catch (const std::runtime_error& e) {
        auto expected = fault == -2 ? "invalid record" : "invalid checkpoint DMA size";
        failed = fault < -1 && View(e.what()) == expected;
    }
    require(failed && queued.output.empty() && !r.expiry_commits && !r.commits);
}

void expiry_between_publications(bool async, bool pressure) {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    db.enable_expiry_budget(1);
    auto count = pressure ? 82 : 16;
    const std::string value(8192, 'x');
    for (int i = 0; i < count; ++i)
        db.put({std::to_string(i), value, i % 2 ? 0ULL : 1000ULL});
    db.commit();
    db.checkpoint();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, async, async);
    r.advance();
    if (pressure) {
        // No extra tombstone may consume the cleaner or foreground reserve.
        require(!r.expiry_interleaves);
        require(async ? r.reclaiming() : db.cleaned == 1);
    } else {
        require(r.expiry_interleaves == 1 && db.expired == 1 && db.cleaned == 0);
        Engine reopened(io, 100, false, Engine::Format::ring);
        require(reopened.size() == 15);
        r.advance();
        require(r.expiry_interleaves == 1 && (async ? r.reclaiming() : db.cleaned == 1));
    }
    for (int turn = 0; db.copying() || r.reclaiming(); ++turn) {
        require(turn < 2000);
        r.advance();
        // Another expiry turn requires a completed cleaner publication.
        require(r.expiry_interleaves <= db.cleaned + 1);
    }
    require(db.cleaned && db.expired == size_t(count / 2));
    Engine reopened(io, 100, false, Engine::Format::ring);
    for (int i = 0; i < count; ++i) {
        auto record = reopened.get(std::to_string(i), 0);
        require(i % 2 ? record && record->value == value : !record);
    }
}

void expiry_turns() {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    db.enable_expiry_budget(2);
    for (int i = 0; i < 7; ++i)
        db.put({std::to_string(i), "old", 1010});
    db.put({"safe", "live", 5000});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time}, true, 1, true);
    time.steady = 9;
    time.wall = 1009;
    r.advance();
    require(db.expired == 0 && r.timeout_ms() == 1);
    time.steady = 10;
    time.wall = 1010;
    for (int turn = 0; turn < 5; ++turn) {
        auto old = db.expired;
        r.advance();
        require(db.expired - old <= 2);
        // Keep the monotonic clock frozen at the original 10 ms tick.
        // Another read is admitted between successive expiry slices.
        if (db.expired == 7 && r.timeout_ms() > 0)
            break;
        require(r.timeout_ms() == 0);
        ReplyTarget request;
        send(r, request, {"GET", "safe"});
        require(request.awaiting_reply);
        r.advance();
        require(request.output == bulk("live") && db.expired - old <= 2);
    }
    require(db.expired == 7 && r.timeout_ms() == 10);
    // Expiration tombstones have already crossed both durable barriers.
    Engine reopened(io, 100, false, Engine::Format::ring);
    require(reopened.size() == 1 && reopened.get("safe", 0)->value == "live");
}

void yielding_reads(bool budgets) {
    Media io;
    Engine db(io, 16, true);
    db.put({"key", "old"});
    db.put({"safe", "ok"});
    db.put({"ttl", "temporary", 1001});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time}, true, 1, budgets);
    ReplyTarget a, b, full, writer, follow, other;
    send(r, a, {"GET", "key"});
    send(r, b, {"GET", "safe"});
    send(r, full, {"GET", "key"});
    send(r, writer, {"SET", "key", "new"});
    send(r, follow, {"GET", "key"});
    send(r, other, {"GET", "safe"});
    require(!io.released && r.waiting() == 4 && r.read_yields == 4 && !r.full);
    time.steady = 10;
    r.advance();
    require(io.released == 1 && !io.services && r.maintenance_yields == 1);
    require(b.output == bulk("ok") && a.awaiting_reply);
    r.advance();
    require(io.released == 2 && a.output == bulk("old") && !io.services);
    r.advance();
    require(io.services == 1 && r.waiting() == 3 && !io.submitted);
    r.advance();
    require(full.output == bulk("old") && !io.submitted && writer.awaiting_reply);
    r.advance();
    require(io.submitted && writer.awaiting_reply && follow.awaiting_reply);
    // Keep an unrelated read arriving on every poll. Neither the accepted
    // write nor the second maintenance tick may starve under this pressure.
    std::array<ReplyTarget, 24> arrivals;
    time.steady = 20;
    time.wall = 1001;
    for (auto& client : arrivals) {
        send(r, client, {"GET", "safe"});
        r.advance();
    }
    require(io.services == 2 && r.commits == 1 && !r.full && db.expired == 1);
    require(follow.output == bulk("new") && other.output == bulk("ok"));
    require(writer.output == "+OK\r\n");
    r.shutdown();
    for (auto& client : arrivals)
        require(client.output == bulk("ok"));
    require(!r.waiting());
    Engine recovered(io, 16);
    require(recovered.get("key", 0)->value == "new");
}

void virtual_deadlines() {
    for (unsigned step = 0; step < 8; ++step)
        for (unsigned elapsed : {9, 10, 11, 500})
            for (bool oldest : {false, true})
                for (bool detach : {false, true}) {
                    try {
                        schedule(step, elapsed, oldest, detach);
                    } catch (const std::exception& e) {
                        throw std::runtime_error(std::string(e.what()) + " step=" +
                            std::to_string(step) + " elapsed=" + std::to_string(elapsed) +
                            " oldest=" + std::to_string(oldest) + " detach=" + std::to_string(detach));
                    }
                }
    Media io;
    Engine db(io, 16, true);
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "periodic", 7, 2, false, false, {time});
    auto generation = db.epoch();
    ReplyTarget writer;
    send(r, writer, {"SET", "key", "value"});
    time.steady = 6;
    time.wall = 1; // A wall-clock correction must not move either deadline.
    r.advance();
    require(db.epoch() == generation && r.timeout_ms() == 1);
    time.steady = 7;
    r.advance();
    require(db.epoch() == generation + 1 && r.timeout_ms() == 3 && !io.services);
    time.steady = 10;
    r.advance();
    require(io.services == 1 && r.timeout_ms() == 4);
    r.shutdown();
}

void deferred_maintenance() {
    Media io;
    Engine db(io, 64, true);
    db.put({"other", "safe"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true);
    ReplyTarget writer, reader, second;
    db.checkpoint(); // Force maintenance due without depending on the wall clock.
    send(r, writer, {"SET", "key", "first"});
    send(r, reader, {"GET", "other"});
    r.advance();
    require(writer.output.empty() && writer.awaiting_reply && reader.output == bulk("safe"));
    require(io.services == 0 && r.timeout_ms() == 0);
    // A second mutation must service the deferred work before its publication.
    send(r, second, {"SET", "key", "second"});
    require(second.awaiting_reply && writer.awaiting_reply && !io.services);
    while (writer.awaiting_reply)
        r.advance();
    require(writer.output == "+OK\r\n" && second.awaiting_reply && io.services == 1);
    require(r.waiting() == 1 && io.sequence == "DFWF");
    while (db.copying())
        r.advance();
    r.shutdown();
    require(second.output == "+OK\r\n" && db.cleaned == 1);
    Engine recovered(io, 64);
    require(recovered.get("key", 0)->value == "second");
}

void publication_filter() {
    Media io;
    Engine db(io, 32, true);
    std::string alias;
    for (size_t i = 0; i < 1000000; ++i) {
        alias = std::to_string(i);
        if ((hash_key(alias) % 4096) == (hash_key("ttl") % 4096))
            break;
    }
    require(hash_key(alias) % 4096 == hash_key("ttl") % 4096);
    io.configure_cache(16);
    db.put({alias, "unrelated"});
    db.put({"ttl", "keep"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true);
    ReplyTarget writer, reader;
    send(r, writer, {"PEXPIRE", "ttl", "60000"});
    require(!db.unchanged(alias) && !db.unchanged("ttl"));
    send(r, reader, {"GET", alias});
    require(reader.awaiting_reply);
    while (reader.awaiting_reply)
        r.advance();
    require(writer.output == ":1\r\n" && reader.output == bulk("unrelated"));
    require(r.deferred == 1 && !r.overlapped && r.commits == 1);
    writer.output.clear();
    send(r, writer, {"SET", "ttl", "other", "NX"});
    require(writer.output == "$-1\r\n" && !writer.awaiting_reply && r.commits == 1);
    writer.output.clear();
    send(r, writer, {"SET", "ttl", "next"});
    send(r, reader, {"TOWER.CHECKPOINT"});
    require(reader.awaiting_reply && !db.copying());
    while (reader.awaiting_reply)
        r.advance();
    require(r.commits == 2 && r.deferred == 2 && db.copying() && writer.output == "+OK\r\n");
    r.shutdown();
}

void waiting_commands() {
    Media io;
    Engine db(io, 64, true);
    db.put({"safe", "untouched"});
    db.put({"remove", "old"});
    db.commit();
    auto profile = std::make_unique<ReadProfile>();
    Reactor r(io, db, profile.get(), "durable", 10, 2, true, true);
    ReplyTarget first, gone, read, deleted, other, last, snapshot;
    send(r, first, {"SET", "key", "1"});
    send(r, gone, {"MSET", "key", "2", "next", "value"});
    r.disconnect(gone); // Reuse the target before its accepted write runs.
    send(r, read, {"GET", "next"});
    send(r, gone, {"DEL", "absent", "remove"});
    send(r, deleted, {"GET", "remove"}, true);
    send(r, last, {"GET", "key"});
    Args info{"INFO"};
    require(r.dispatch(snapshot, info, false, false, [&] {
        require(r.commits == 3);
        return integer(db.size());
    }));
    require(r.waiting() == 6 && r.queue_peak == 6 && r.queued == 6 && r.deferred == 1);
    require(read.awaiting_reply && deleted.awaiting_reply && last.awaiting_reply);
    require(first.output.empty() && snapshot.output.empty());
    send(r, other, {"GET", "safe"});
    r.advance();
    require(other.output == bulk("untouched") && first.awaiting_reply && r.waiting() == 6);
    require(profile->total.samples.count == 1);
    r.shutdown();
    require(!r.waiting() && r.commits == 3 && first.output == "+OK\r\n");
    require(gone.output == ":1\r\n" && read.output == bulk("value"));
    require(deleted.output == "_\r\n" && last.output == bulk("2") && snapshot.output == ":3\r\n");
    require(profile->total.samples.count == 4 && profile->queue.samples.sum > 0);
    Engine recovered(io, 64);
    require(!recovered.get("remove", 0) && recovered.get("next", 0)->value == "value");
}

// Start the old-record check while a GET of the same key owns slot 0.
// Both completion orders must expose old, then new, including after a
// disconnect reuses the reply target and after a cold reopen.
void early_probe(bool oldest, bool detach, bool timed, bool ring) {
    Media io;
    io.oldest_first = oldest;
    const auto format = ring ? Engine::Format::ring : Engine::Format::banks;
    Engine db(io, 16, true, format);
    const std::string key(256, '\0'), prior(8192, 'p'), next(8192, 'n');
    db.put({key, prior});
    db.commit();
    auto generation = db.epoch();
    VirtualClock::State t{1, 1000};
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {t},
                                 true, 1, true, false, true);
    r.enable_early_probes();
    if (timed)
        r.enable_async_ttl_sets(true, false);
    ReplyTarget before, writer, after;
    RequestTrace trace{1, 0, false};
    if (!detach)
        writer.request = &trace;
    send(r, before, {"GET", key});
    send(r, writer, timed ? Args{"SET", key, next, "PX", "5"} : Args{"SET", key, next});
    require(r.early_probe_reads == 1 && r.probe_reads == 1 && r.ttl_probe_reads == timed);
    require(!r.waiting() && io.order == std::vector<size_t>({0, 1}));
    if (detach) {
        r.disconnect(writer);
        send(r, writer, {"GET", key});
    }
    send(r, after, {"GET", key});
    io.forbid_sync = true;
    ++t.steady;
    r.advance();
    require(before.output == (oldest ? bulk(prior) : "") && db.unchanged(key));
    require(io.sequence.empty() && db.epoch() == generation && after.output.empty());
    ++t.steady;
    t.wall += 20;
    r.advance();
    require(io.sequence == "D" && before.output == bulk(prior) && writer.output.empty());
    require(after.output.empty() && !db.unchanged(key));
    if (!detach) {
        require(trace.issued == trace.probe_start && trace.submitted == VirtualClock{t}.now());
        require(trace.probe_done - trace.probe_start == std::chrono::milliseconds(oldest ? 2 : 1));
        io.observe = &writer;
    }
    r.shutdown();
    io.forbid_sync = false;
    require(io.sequence == "DFWF" && writer.output == (detach ? bulk(next) : "+OK\r\n"));
    require(after.output == bulk(next) && !r.gets_during_probe);
    Engine opened(io, 16, false, format);
    require(opened.epoch() == generation + 1 && opened.get(key, 1024)->value == next);
    require(bool(opened.get(key, 1025)) != timed);
}

// Leave a hole at slot 0. A leader in slot 4, a follower in slot 3
// and earlier GETs in slots 1 and 2 leave no admission credits.
void early_group() {
    Media io;
    io.oldest_first = true;
    Engine db(io, 16, true);
    for (auto k : {"a", "b", "c"})
        db.put({k, "prior"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 5, true, true, {}, true, 4, true, false, true);
    r.enable_early_probes();
    r.enable_group_probes();
    ReplyTarget old[3], leader, follower, safe, dependent;
    for (auto& t : old)
        send(r, t, {"GET", "c"});
    r.advance();
    require(io.order == std::vector<size_t>({1, 2}));
    send(r, leader, {"SET", "a", "first"});
    send(r, follower, {"SET", "b", "second"});
    send(r, safe, {"GET", "c"});
    send(r, dependent, {"GET", "b"});
    require(io.order == std::vector<size_t>({1, 2, 4, 3}));
    require(!r.gets_during_probe && r.waiting() == 3 && r.group_probe_reads == 1);
    io.oldest_first = false;
    r.advance();
    r.advance();
    require(io.sequence.empty() && leader.output.empty() && follower.output.empty());
    r.shutdown();
    require(r.commits == 1 && r.group_probe_joins == 1 && r.early_probe_reads == 1);
    require(leader.output == "+OK\r\n" && follower.output == leader.output);
    require(safe.output == bulk("prior") && dependent.output == bulk("second"));
    for (auto& t : old)
        require(t.output == bulk("prior"));
}

// An existing mutation can leave several reads and a SET in the queue.
// The writer may start its check on resumption only if no tick is due.
void queued_early_probe(bool tick) {
    Media io;
    Engine db(io, 16, true);
    db.put({"key", "prior"});
    db.commit();
    VirtualClock::State t{1, 1000};
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 4, true, true, {t},
                                 true, 1, true, false, true);
    r.enable_early_probes();
    ReplyTarget gate, writer, readers[2];
    send(r, gate, {"SET", "gate", "ok"});
    // Force queuing during the publication by reading the changed key.
    for (auto& reader : readers)
        send(r, reader, {"GET", "gate"});
    send(r, writer, {"SET", "key", "changed"});
    require(r.waiting() == 3 && !r.probe_reads);
    for (int i = 0; i < 12 && io.order.empty(); ++i)
        r.advance();
    require(io.order == std::vector<size_t>({0, 1}) && r.waiting() == 1);
    if (tick)
        t.steady += 10;
    r.advance();
    require(r.early_probe_reads == !tick && r.probe_reads == !tick);
    require(r.waiting() == size_t(tick) && io.order.size() == (tick ? 1 : 2));
    r.shutdown();
    require(r.commits == 2 && r.probe_reads == 1 && writer.output == "+OK\r\n");
    for (auto& reader : readers)
        require(reader.output == bulk("ok"));
    require(db.get("key", 0)->value == "changed");
}

void early_controls() {
    // At depth two both slots are busy. Even after releasing slot 0 the
    // leader cannot take slot 1, or cross this batch's admission limit.
    for (bool enabled : {false, true}) {
        Media io;
        io.oldest_first = true;
        Engine db(io, 16, true);
        db.put({"key", "prior"});
        db.commit();
        Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true, 1, true, false, true);
        if (enabled)
            r.enable_early_probes();
        ReplyTarget before, other, writer;
        send(r, before, {"GET", "key"});
        if (enabled)
            send(r, other, {"GET", "key"});
        send(r, writer, {"SET", "key", "new"});
        r.advance();
        require(!r.probe_reads && !r.early_probe_reads && r.waiting() == 1);
        r.shutdown();
        require(r.probe_reads == 1 && !r.early_probe_reads && writer.output == "+OK\r\n");
    }
    for (bool warm : {false, true}) {
        Media io;
        Engine db(io, 4, true);
        db.put({"gate", std::string(8192, 'g')});
        db.commit();
        io.configure_cache(warm ? 8 : 0);
        // Same home slot and fingerprint. Verification must compare the key.
        db.put({"88274", "untouched"});
        db.put({"45500", "old"});
        db.commit();
        Reactor r(io, db, nullptr, "durable", 10, 4, true, true, {}, true, 1, true, false, true);
        r.enable_early_probes();
        ReplyTarget gate, writer, after, conditional;
        send(r, gate, {"GET", "gate"});
        send(r, writer, {"SET", "45500", "new"});
        require(r.early_probe_cached == warm && r.early_probe_reads == !warm);
        require(io.order.size() == (warm ? 1 : 2) && io.sequence.empty());
        send(r, after, {"GET", "45500"});
        send(r, conditional, {"SET", "45500", "bad", "NX"});
        r.shutdown();
        require(after.output == bulk("new") && conditional.output == "$-1\r\n");
        io.configure_cache(0);
        Engine reopened(io, 4);
        require(reopened.get("88274", 0)->value == "untouched" &&
                reopened.get("45500", 0)->value == "new");
    }
}

void pending_overwrite(bool oldest, bool detach, bool timed) {
    Media io;
    io.oldest_first = oldest;
    Engine db(io, 16, true);
    std::string key(256, '\0'), old(8192, 'x'), next(8192, 'n');
    db.put({key, old, 1});
    db.put({"other", "safe"});
    db.commit();
    auto epoch = db.epoch();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, true);
    if (timed)
        r.enable_async_ttl_sets(true, false);
    ReplyTarget writer, dependent, separate, extra;
    RequestTrace trace{1, 0, false};
    time.steady = 1;
    if (!detach)
        writer.request = &trace;
    send(r, writer, timed ? Args{"set", key, next, "pX", "5"} : Args{"set", key, next}, true);
    require(r.publishing() && r.probe_reads == 1 && r.timeout_ms() == 0);
    require(r.ttl_probe_reads == timed);
    // The entire requested TTL can pass before the device read completes.
    time.wall += 12;
    require(io.order == std::vector<size_t>{1} && db.unchanged(key));
    send(r, dependent, {"GET", key});
    send(r, separate, {"GET", "other"});
    send(r, extra, {"GET", "other"});
    require(r.gets_during_probe == 1 && r.waiting() == 2 && r.submitted == 1);
    require(io.order == std::vector<size_t>({1, 0}));
    if (detach) {
        r.disconnect(writer);
        send(r, writer, {"GET", key});
    }
    time.steady = 12;
    r.advance();
    require(separate.awaiting_reply == oldest && io.sequence.empty());
    require(io.services == 0 && db.epoch() == epoch && db.unchanged(key));
    r.advance();
    require(io.order.empty() && io.sequence == "D" && separate.output == bulk("safe"));
    require(!db.unchanged(key) && io.released == 2 && io.services == 0);
    if (!detach) {
        require(trace.issued <= trace.probe_start && trace.probe_done <= trace.submitted);
        require(trace.probe_done - trace.probe_start == std::chrono::milliseconds(11));
    }
    for (int step = 0; step < 8; ++step) {
        require(writer.output.empty() && dependent.output.empty());
        r.advance();
    }
    require(io.sequence == "DFWF" && db.epoch() == epoch + 1 && io.services == 1);
    require(writer.output == (detach ? "" : "+OK\r\n") && dependent.output.empty());
    r.shutdown();
    require(extra.output == bulk("safe") && dependent.output == bulk(next));
    if (detach)
        require(writer.output == bulk(next));
    Engine reopened(io, 16);
    require(reopened.size() == 2 && reopened.get(key, 1016)->value == next);
    require(reopened.get(key, 0)->expires == (timed ? 1017 : 0));
    require(bool(reopened.get(key, 1017)) == !timed);
}

void timed_overwrite(bool cache, bool enabled) {
    Media io;
    Engine db(io, 4, true);
    io.configure_cache(cache ? 16 : 0);
    db.put({"88274", "untouched"});
    db.put({"45500", "old"});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 4, false, false, true);
    if (enabled)
        r.enable_async_ttl_sets(true, false);
    ReplyTarget invalid, conditional, first, timed, last, ttl, other;
    for (auto v : {"-1", "00", "01", "0", "x", "9223372036854775807"}) {
        send(r, invalid, {"SET", "45500", "bad", "EX", v});
        require(invalid.output == "-ERR invalid expire time in set\r\n" && !r.probe_reads);
        invalid.output.clear();
    }
    send(r, conditional, {"SET", "45500", "bad", "PX", "10", "NX"}, true);
    require(conditional.output == "_\r\n" && !r.probe_reads);
    // Two keys with the same home slot and fingerprint. The timed SET
    // must verify the right key, including on the cache collision path.
    send(r, first, {"SET", "88274", "changed"});
    send(r, timed, {"SET", "45500", "new", "eX", "2"});
    send(r, last, {"SET", "88274", "last"});
    send(r, ttl, {"PTTL", "45500"});
    send(r, other, {"PTTL", "88274"});
    r.shutdown();
    require(first.output == "+OK\r\n" && timed.output == "+OK\r\n" && last.output == "+OK\r\n");
    require(ttl.output == ":2000\r\n" && other.output == ":-1\r\n");
    require(!r.shared_commits && r.commits == 3 && r.ttl_probe_reads == (enabled && !cache));
    io.configure_cache(0);
    Engine recovered(io, 4);
    require(recovered.get("88274", 3000)->value == "last");
    require(recovered.get("45500", 2999)->value == "new" && !recovered.get("45500", 3000));
}

void overflow_after_probe() {
    Media io;
    Engine db(io, 4, true);
    db.put({"key", "prior"});
    db.commit();
    VirtualClock::State time;
    time.wall = INT64_MAX - 10;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, false, false, true);
    r.enable_async_ttl_sets(true, false);
    ReplyTarget timed;
    send(r, timed, {"SET", "key", "bad", "PX", "10"});
    require(timed.awaiting_reply && r.ttl_probe_reads == 1);
    ++time.wall;
    r.shutdown();
    require(!r.commits && timed.output == "-ERR invalid expire time in set\r\n");
    require(db.get("key", 0)->value == "prior");
}

void overwrite_collision(bool cache) {
    Media io;
    Engine db(io, 4, true);
    io.configure_cache(cache ? 16 : 0);
    // Two resident keys have the same home slot and the same fingerprint.
    db.put({"88274", "untouched"});
    db.put({"45500", "old"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true, 4, false, false, true);
    ReplyTarget leader, follower, last, check, conditional;
    send(r, leader, {"SET", "45500", "new"});
    require(r.probe_reads == !cache);
    send(r, follower, {"SET", "88274", "second"});
    send(r, last, {"SET", "45500", "last"});
    send(r, check, {"GET", "45500"});
    send(r, conditional, {"SET", "45500", "wrong", "NX"});
    r.disconnect(leader);
    r.shutdown();
    require(leader.output.empty() && follower.output == "+OK\r\n" && last.output == "+OK\r\n");
    require(check.output == bulk("last") && conditional.output == "$-1\r\n");
    require(r.shared_commits == 1 && r.commits == 1 + cache);
    io.configure_cache(0);
    Engine recovered(io, 4);
    require(recovered.size() == 2 && recovered.get("88274", 0)->value == "second");
    require(recovered.get("45500", 0)->value == "last");
}

void overwrite_failure(int fault, bool timed, bool early) {
    Media io;
    Engine db(io, 4, true);
    db.put({"k", std::string(8192, 'o')});
    db.commit();
    auto epoch = db.epoch();
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, true, 1, early, false, true);
    ReplyTarget writer, read, prior;
    if (early) {
        r.enable_early_probes();
        send(r, prior, {"GET", "k"});
    }
    if (fault < 8)
        io.fault = fault;
    if (timed)
        r.enable_async_ttl_sets(true, false);
    send(r, writer, timed ? Args{"SET", "k", "new", "PX", "100"} : Args{"SET", "k", "new"});
    require(r.ttl_probe_reads == timed && r.early_probe_reads == early);
    send(r, read, {"GET", "k"});
    io.fail_read = fault == 8;
    if (fault == 9)
        io.truncate_slot = 1;
    if (fault == 10)
        io.data[1][page + 1] ^= 1;
    bool failed = false;
    try {
        r.shutdown();
    } catch (const Fault&) {
        failed = fault <= 8;
    } catch (const std::runtime_error& e) {
        failed = (fault == 9 && View(e.what()) == "invalid overwrite DMA size") ||
                 (fault == 10 && View(e.what()) == "record CRC32C");
    }
    require(failed && writer.output.empty() && read.output.empty() && db.epoch() == epoch);
    require(!r.commits && io.sequence == View("DFWF").substr(0, fault < 8 ? (fault + 1) / 2 : 0));
    if (fault >= 8)
        require(io.sequence.empty() && db.unchanged("k"));
    if (fault >= 9)
        require(io.released == 1);
}

void parallel_group(bool oldest, bool detach, bool prequeued, bool ring) {
    Media io;
    io.oldest_first = oldest;
    Engine db(io, 16, true, ring ? Engine::Format::ring : Engine::Format::banks);
    const std::string binary(256, '\0'), prior(8192, 'p'), next(8192, 'v');
    db.put({"leader", prior});
    db.put({binary, prior, 1});
    db.put({"third", prior});
    db.put({"other", "independent"});
    db.commit();
    auto generation = db.epoch();
    Reactor r(io, db, nullptr, "durable", 10, 4, true, true, {}, true, 4, true, false, true);
    r.enable_group_probes();
    ReplyTarget gate, first, second, third, read, blocked, dependent;
    RequestTrace trace{1, 0, false};
    second.request = &trace;
    if (prequeued)
        send(r, gate, {"SET", "gate", "1"});
    send(r, first, {"SET", "leader", next});
    send(r, second, {"SET", binary, next});
    send(r, third, {"SET", "third", next});
    if (prequeued) {
        require(r.waiting() == 3 && !r.probe_reads);
        while (!r.probe_reads)
            r.advance();
        require(gate.output == "+OK\r\n");
        io.sequence.clear();
    }
    require(r.waiting() == 2 && r.probe_reads == 1 && r.group_probe_reads == 2);
    require(io.order == std::vector<size_t>({3, 2, 1}));
    io.forbid_sync = true;
    if (detach) {
        r.disconnect(first);
        r.disconnect(third);
    }
    send(r, read, {"GET", "other"});
    send(r, dependent, {"GET", binary});
    send(r, blocked, {"GET", "other"});
    require(io.order == std::vector<size_t>({3, 2, 1, 0}));
    require(r.gets_during_probe == 1 && r.waiting() == 4);
    for (int i = 0; i < 3; ++i) {
        r.advance();
        require(io.sequence.empty() && db.unchanged(binary));
        require(first.output.empty() && second.output.empty() && third.output.empty());
    }
    r.advance();
    require(io.order.empty() && io.sequence == "D" && r.group_probe_joins == 2);
    require(trace.issued == trace.probe_start && trace.issued != RequestTrace::Time{} &&
            trace.probe_done >= trace.issued && trace.submitted >= trace.probe_done);
    require(read.output == bulk("independent") && dependent.output.empty());
    io.observe = &second;
    r.shutdown();
    io.observe = nullptr;
    io.forbid_sync = false;
    require(io.sequence == "DDDFWF" && r.commits == 1 + size_t(prequeued) && r.joined_sets == 2);
    require(first.output == (detach ? "" : "+OK\r\n") && third.output == first.output);
    require(second.output == "+OK\r\n" && dependent.output == bulk(next) &&
            blocked.output == bulk("independent"));
    Engine restored(io, 16, false, ring ? Engine::Format::ring : Engine::Format::banks);
    require(restored.epoch() == generation + 1 + prequeued);
    for (auto k : {std::string("leader"), binary, std::string("third")})
        require(restored.get(k, 100)->value == next);
}

// Model the key and request order from the interrupted 100 ms churn
// run. Wall time alone determines persisted expiry. Advancing the
// maintenance clock must never expire this record on its own.
void group_probe_expiry(bool parallel, unsigned wall_delta) {
    Media io;
    Engine db(io, 32, true, Engine::Format::ring);
    db.enable_expiry_budget(8);
    std::string key(8, '\0');
    key[0] = char(3351 & 255);
    key[1] = char(3351 >> 8);
    for (unsigned i = 0; i < 248; ++i)
        key += char(i);
    const std::string value(8192, 'v');
    db.put({key, "prior"});
    db.put({"first", "a"});
    db.put({"next", "b"});
    db.commit();
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 4, true, true, {time},
                                 true, 4, true, false, true);
    if (parallel)
        r.enable_group_probes();
    ReplyTarget first, next, timed, get;
    send(r, first, {"SET", "first", "new"});
    send(r, next, {"SET", "next", "new"});
    send(r, timed, {"SET", key, value, "PX", "100"});
    for (size_t i = 0; i < 100 && timed.awaiting_reply; ++i)
        r.advance();
    require(timed.output == "+OK\r\n" && r.group_probe_joins == size_t(parallel));
    require(r.commits == 2 && r.joined_sets == 1 && db.get(key, 1000)->expires == 1100);
    time.steady = 96;
    time.wall += wall_delta;
    r.advance();
    send(r, get, {"GET", key});
    r.shutdown();
    bool expired = wall_delta >= 100;
    require(get.output == (expired ? "$-1\r\n" : bulk(value)));
    Engine after(io, 32, false, Engine::Format::ring);
    require(after.get(key, time.wall).has_value() == !expired);
    if (!expired)
        require(after.get(key, time.wall)->value == value);
}

void group_probe_failure(int fault) {
    Media io;
    Engine db(io, 4, true);
    db.put({"a", "old"});
    db.put({"b", std::string(8192, 'x')});
    db.commit();
    auto epoch = db.epoch();
    Reactor r(io, db, nullptr, "durable", 10, 3, true, true, {}, true, 3, false, false, true);
    r.enable_group_probes();
    ReplyTarget first, second, read;
    send(r, first, {"SET", "a", "one"});
    send(r, second, {"SET", "b", "two"});
    send(r, read, {"GET", "b"});
    require(io.order == std::vector<size_t>({2, 1}));
    if (fault == 0)
        io.fail_read = true;
    if (fault == 1)
        io.truncate_slot = 1;
    if (fault == 2)
        io.data[1][page + 100] ^= 1;
    if (fault >= 3)
        io.fault = fault - 3;
    bool caught = false;
    try {
        r.shutdown();
    } catch (const Fault&) {
        caught = fault == 0 || fault >= 3;
    } catch (const std::runtime_error& e) {
        caught = (fault == 1 && View(e.what()) == "invalid overwrite DMA size") ||
                 (fault == 2 && View(e.what()) == "record CRC32C");
    }
    require(caught && first.output.empty() && second.output.empty() && read.output.empty());
    require(!r.commits && db.epoch() == epoch);
    if (fault < 3)
        require(io.sequence.empty() && !r.group_probe_joins && db.unchanged("a") && db.unchanged("b"));
}

void group_probe_fallback(bool collision, bool warm) {
    Media io;
    Engine db(io, 4, true);
    db.put({"88274", "first"});
    db.put({"45500", "second"});
    db.commit();
    db.put({"leader", "old"});
    db.commit();
    io.configure_cache(warm ? 16 : 0);
    if (warm)
        require(db.get("88274", 1)->value == "first");
    Reactor r(io, db, nullptr, "durable", 10, 4, true, true, {}, true, 4, false, false, true);
    r.enable_group_probes();
    ReplyTarget first, follow, repeat, condition, last;
    const auto key = collision ? "45500" : "88274";
    send(r, first, {"SET", "leader", "1"});
    send(r, follow, {"SET", key, "2"});
    send(r, repeat, {"SET", key, "3"});
    send(r, condition, {"SET", key, "4", "NX"});
    send(r, last, {"GET", key});
    require(r.group_probe_reads == size_t(!warm) && r.group_probe_cached == size_t(warm));
    r.shutdown();
    require(first.output == "+OK\r\n" && follow.output == first.output && repeat.output == first.output);
    require(r.group_probe_joins == size_t(!collision) && r.joined_sets == 2);
    require(condition.output == "$-1\r\n" && last.output == bulk("3"));
    io.configure_cache(0);
    Engine after(io, 4);
    require(after.get(key, 0)->value == "3");
    require(after.get(collision ? "88274" : "45500", 0)->value == (collision ? "first" : "second"));
}

void grouped_sets(bool combine) {
    Media io;
    Engine db(io, 32, true);
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, false, {3, combine});
    ReplyTarget first, gone, second, third, fourth, check, conditional, after, detached;
    RequestTrace trace{2, 0, false};
    second.request = &trace;
    send(r, first, {"SET", "start", "v"});
    send(r, gone, {"SET", "a", "1"});
    send(r, second, {"set", "b", std::string(8192, 'b')});
    send(r, third, {"SET", "a", "2"});
    send(r, fourth, {"SET", "a", "3"});
    send(r, check, {"GET", "a"});
    send(r, conditional, {"SET", "b", "unexpected", "NX"});
    send(r, after, {"SET", "last", "one"});
    send(r, detached, {"SET", "lost", "accepted"});
    r.disconnect(detached); // A follower disconnects before it joins a group.
    while (r.waiting() == 8)
        r.advance();
    require(first.output == "+OK\r\n" && r.waiting() == 5 && r.commits == 1);
    require(gone.awaiting_reply && second.awaiting_reply && third.awaiting_reply);
    require(!db.unchanged("a") && !db.unchanged("b"));
    r.disconnect(gone);  // Disconnect the leader during publication.
    r.disconnect(third); // Reuse a follower before its shared flush.
    send(r, third, {"GET", "b"});
    require(third.output.empty() && third.awaiting_reply);
    io.observe = &second;
    while (second.awaiting_reply)
        r.advance();
    io.observe = nullptr;
    require(second.output == "+OK\r\n" && gone.output.empty() && third.output.empty());
    require(trace.issued <= trace.submitted && trace.submitted <= trace.data_done &&
            trace.data_done <= trace.flush_done && trace.flush_done <= trace.descriptor_done &&
            trace.descriptor_done <= trace.ready && trace.ready != RequestTrace::Time{});
    r.shutdown();
    require(fourth.output == "+OK\r\n" && check.output == bulk("3"));
    require(conditional.output == "$-1\r\n" && third.output == bulk(std::string(8192, 'b')));
    require(after.output == "+OK\r\n" && detached.output.empty());
    require(r.commits == 4 && r.shared_commits == 2 && r.largest_group == 3 && r.joined_sets == 3);
    // The first two records share an extent and both short trailing
    // records already fit together. Combining saves just one submission.
    require(r.group_extents == 3 && r.group_commands == (combine ? 2u : 3u));
    Engine reopened(io, 32);
    require(reopened.get("a", 0)->value == "3" && reopened.get("lost", 0)->value == "accepted");

    Media full;
    Engine small(full, 2, true);
    Reactor limited(full, small, nullptr, "durable", 10, 2, true, true, {}, false, {8, combine});
    ReplyTarget a, b, rejected, last;
    send(limited, a, {"SET", "a", "0"});
    send(limited, b, {"SET", "b", "1"});
    send(limited, rejected, {"SET", "c", "no space"});
    send(limited, last, {"SET", "a", "2"});
    limited.shutdown();
    require(rejected.output.starts_with("-OOM") && b.output == "+OK\r\n" && last.output == "+OK\r\n");
    require(!limited.shared_commits && limited.commits == 3 && !small.get("c", 0));
    // A follower that cannot join is retried at the head. Count only the
    // final refusal, never the speculative attempt to join a group.
    require(limited.storage_refusals == 1 && limited.key_limit_refusals == 1);
}

void multi_set_run(bool combine, bool nx, bool detached, int fault = -1) {
    constexpr auto format = Engine::Format::ring;
    Media io;
    Engine db(io, 16, true, format);
    io.configure_cache(64);
    db.put({"safe", "unchanged"});
    db.commit();
    const auto initial = db.epoch();
    Reactor r(io, db, nullptr, "durable", 10, 4, true, true, {}, true, {1, false, combine});
    ReplyTarget write, dependent, independent;
    Args args{nx ? "mSeTnX" : "MSET"};
    for (size_t i = 0; i < 7; ++i) {
        args.emplace_back(256, char(i));
        args.emplace_back(8192, char('a'+i));
    }
    const auto commands = combine ? 2u : 7u;
    io.fault = fault;
    try {
        send(r, write, args);
        send(r, dependent, {"GET", args[13]});
        send(r, independent, {"GET", "safe"});
        require(write.output.empty() && dependent.output.empty() && independent.output == bulk("unchanged"));
        require(r.visible_counts().first == 1 && !r.mset_commits && !r.mset_commands);
        if (detached)
            r.disconnect(write);
        else
            io.observe = &write;
        r.shutdown();
        require(fault < 0 && io.sequence == std::string(commands, 'D')+"FWF");
        require(r.mset_commits == 1 && r.mset_extents == 7 && r.mset_commands == commands);
        require(!r.group_commands && !r.joined_sets && r.data_pages == 21);
        require(dependent.output == bulk(args[14]));
    } catch (const Fault&) {
        require(fault >= 0 && dependent.output.empty() && !r.mset_commits && !r.mset_commands);
    }
    require(write.output == (fault >= 0 || detached ? "" : nx ? ":1\r\n" : "+OK\r\n"));
    // This device makes a completed descriptor visible before the final flush.
    const bool published = fault < 0 || fault >= int(2*(commands+2));
    io.configure_cache(0);
    Engine cold(io, 16, false, format);
    require(cold.get("safe", 0)->value == "unchanged" && cold.epoch() == initial+published);
    for (size_t i = 1; i < args.size(); i += 2) {
        auto row = cold.get(args[i], 0);
        require(published ? row && row->value == args[i+1] : !row);
    }
}

void multi_set_limits() {
    Media io;
    constexpr auto format = Engine::Format::ring;
    Engine db(io, 66, true, format);
    Reactor r(io, db, nullptr, "durable", 10, 4, true, true, {}, true, {8, true, true});
    // Maximum legal pair count, within a 64 KiB RESP frame. Five
    // records seal a two-page extent and the last three seal one page.
    Args args{"MSETNX"};
    for (size_t i = 0; i < 63; ++i) {
        args.emplace_back(8, char(i));
        args.emplace_back(990, char(i));
    }
    std::string frame = "*127\r\n";
    for (auto& arg : args)
        frame += bulk(arg);
    Args parsed;
    require(parse(frame, parsed) == frame.size() && parsed == args);
    ReplyTarget a, b, c, d, e, f;
    send(r, a, args);
    send(r, b, {"MSETNX", "blocked", "x", args[args.size()-2], "collision"});
    send(r, c, {"MSETNX", "repeat", "one", "repeat", "two"});
    send(r, d, {"SET", "plain", "ok"});
    send(r, e, {"SET", "last", "ok"});
    send(r, f, {"MSETNX", "over-limit", "no"});
    r.shutdown();
    require(a.output == ":1\r\n" && b.output == ":0\r\n" && c.output == ":1\r\n");
    require(d.output == "+OK\r\n" && e.output == d.output && f.output.starts_with("-OOM"));
    require(r.mset_commits == 2 && r.mset_extents == 14 && r.mset_commands == 5);
    require(r.joined_sets == 1 && r.group_commands == 1 && r.commits == 3);
    Engine cold(io, 66, false, format);
    require(cold.size() == 66 && cold.get("repeat", 0)->value == "two");
    require(!cold.get("blocked", 0) && !cold.get("over-limit", 0));
    for (size_t i = 1; i < args.size(); i += 2)
        require(cold.get(args[i], 0)->value == args[i+1]);
}

void full_set_group(bool combine, bool wrap, bool mirror) {
    Media io;
    const auto format = mirror ? Engine::Format::banks : Engine::Format::ring;
    { Engine seed(io, 32, true, format); }
    if (wrap) {
        // One short leader, three full records, two padding pages, then
        // five full records at the low end. A run must end before padding.
        auto desc = io.read(1);
        auto put = [&](size_t at, uint64_t n, size_t bytes) {
            for (size_t i = 0; i < bytes; ++i)
                desc[at + i] = char(n >> (8 * i));
        };
        put(16, io.blocks - 2 - 12, 8);
        put(page - 4, crc32c::compute(View(desc).substr(0, page - 4)), 4);
        io.write(1, desc);
    }
    Engine db(io, 32, false, format);
    io.configure_cache(mirror ? 0 : 64);
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true, {}, false, {8, combine}, false, mirror);
    if (mirror) {
        std::string seed = "seed";
        while (hash_key(seed) % 40 >= 8)
            seed += "x";
        db.put({seed, "old"});
        db.commit();
        db.checkpoint();
        io.hold_copy = true;
        r.advance();
        require(r.copy_inflight() == 1);
    }
    ReplyTarget first, read;
    std::array<ReplyTarget, 8> group;
    auto key = [](size_t i) { return std::string(256, char('a' + i)); };
    auto value = [](size_t i) { return std::string(8192, char('A' + i)); };
    send(r, first, {"SET", "prior", "v"});
    for (size_t i = 0; i < group.size(); ++i)
        send(r, group[i], {"SET", key(i), value(i)});
    send(r, read, {"GET", key(7)});
    while (first.awaiting_reply)
        r.advance();
    require(first.output == "+OK\r\n");
    io.observe = &group.back();
    while (group.back().awaiting_reply) {
        require(read.output.empty());
        for (const auto& target : group)
            require(target.output.empty());
        r.advance();
    }
    io.observe = nullptr;
    for (const auto& target : group)
        require(target.output == "+OK\r\n");
    require(r.shared_commits == 1 && r.joined_sets == 7);
    if (mirror) {
        require(db.checkpoints.mirrored == 9 && r.group_extents > 8);
        require(r.group_commands == r.group_extents);
    } else {
        const size_t commands = combine ? (wrap ? 3 : 2) : 8;
        require(r.group_extents == 8 && r.group_commands == commands);
        require(io.sequence == "DFWF" + std::string(commands, 'D') + "FWF");
        require(r.data_pages == 25 && db.gap_pages() == (wrap ? 2u : 0u));
    }
    io.hold_copy = false;
    r.shutdown();
    require(read.output == bulk(value(7)));
    io.configure_cache(0);
    Engine reopened(io, 32, false, format);
    for (size_t i = 0; i < group.size(); ++i)
        require(reopened.get(key(i), 0)->value == value(i));
}

void saturation() {
    Media io;
    Engine db(io, 64, true);
    Reactor r(io, db, nullptr, "durable", 10, 2, true, true);
    ReplyTarget first, target;
    send(r, first, {"SET", "key", "1"});
    for (size_t i = 0; i < 512; ++i) {
        send(r, target, {"GET", "key"});
        r.disconnect(target);
    }
    Args rejected{"SET", "key", "rejected"};
    require(!r.dispatch(target, rejected, false, false));
    require(!target.awaiting_reply && target.output.empty() && r.waiting() == 512);
    send(r, target, {"GET", "independent"});
    require(target.output == "$-1\r\n" && r.overlapped == 1);
    while (first.awaiting_reply)
        r.advance();
    require(r.waiting() == 512 && r.timeout_ms() == 0);
    r.advance();
    require(r.waiting() == 496 && r.timeout_ms() == 0);
    r.shutdown();
    require(!r.waiting() && target.output == "$-1\r\n" && db.get("key", 0)->value == "1");
}

void failure(int fault) {
    Media io;
    Engine db(io, 64, true);
    db.put({"key", "old"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2);
    ReplyTarget a, b;
    io.configure_cache(8);
    io.fail_read = fault == 2;
    io.corrupt = fault == 3;
    if (fault < 2)
        io.fail_barrier = fault;
    send(r, a, {"GET", "key"});
    bool failed = false;
    try {
        send(r, b, {"SET", "key", "new"});
    } catch (const Fault&) {
        failed = fault != 3;
    } catch (const std::runtime_error& e) {
        failed = fault == 3 && View(e.what()) == "invalid record";
    }
    require(failed && b.output.empty());
    if (fault >= 2)
        require(!io.cached_read(db.plan_get("key")->block, 1));
    require(a.output == (fault < 2 ? bulk("old") : ""));
}

void buffered() {
    Media io;
    Engine db(io, 64, true);
    Reactor r(io, db, nullptr, "buffered", 10, 2);
    ReplyTarget a;
    auto before = db.epoch();
    send(r, a, {"SET", "k", "pending"});
    send(r, a, {"GET", "k"});
    require(!a.awaiting_reply && a.output == "+OK\r\n" + bulk("pending") && r.submitted == 0);
    require(db.epoch() == before);
    r.shutdown();
    require(db.epoch() == before + 1);
}
} // namespace
int main() {
    read_only_recovery();
    multi_set_limits();
    for (bool nx : {false, true})
        for (bool detached : {false, true}) {
            multi_set_run(false, nx, detached);
            for (int fault = -1; fault < 10; ++fault)
                multi_set_run(true, nx, detached, fault);
        }
    work_clock();
    adaptive_notifications();
    admission_limits();
    reply_loans();
    exercise();
    page_boundaries();
    cached();
    read_slots();
    for (bool nx : {false, true}) {
        batch_pressure(false, nx, true);
        batch_pressure(true, nx, true);
        batch_pressure(true, nx, false);
    }
    for (bool option : {false, true}) {
        reclaim_resume(option, true);
        shared_gets(option, false, true);
        shared_gets(option, true, true);
        shared_gets(option);
        shared_packed(option);
        shared_bad_read(option);
        shared_gets(option, true);
        shared_packed(option, true);
        shared_bad_read(option, true);
    }
    for (bool oldest : {false, true})
        for (bool sectors : {false, true})
            for (bool detach : {false, true})
                for (bool dense : {false, true}) {
                    compact_chain(oldest, sectors, detach, dense);
                    compact_chain(oldest, sectors, detach, dense, true);
                }
    sector_slices(Engine::Format::ring);
    sector_slices(Engine::Format::banks);
    shared_sparse();
    high_ring_addresses();
    high_ring_addresses(true);
    wrap_relocation();
    for (bool slow : {false, true})
        for (bool detached : {false, true})
            for (bool late : {false, true})
                for (bool timed : {false, true})
                    reclaim_probe(slow, detached, late, timed);
    reclaim_probe_limits();
    cleanup_set_limits();
    packed_cleanup_layouts();
    for (bool oldest : {false, true})
        for (bool detach : {false, true}) {
            for (bool pack : {false,true}) {
                joined_cleanup(false, true, detach, oldest, false, pack);
                for (bool cached : {false, true})
                    for (bool inside : {false, true})
                        joined_cleanup(inside, false, detach, oldest, cached, pack);
            }
        }
    async_reclamation();
    async_reclamation(true);
    async_reclamation(false, true);
    async_reclamation(true, true);
    for (auto mode : {YieldCase::off, YieldCase::simple, YieldCase::group, YieldCase::disconnected,
                      YieldCase::manual, YieldCase::pressure, YieldCase::tick, YieldCase::expiry,
                      YieldCase::timed, YieldCase::conditional, YieldCase::read})
        yield_reclamation(mode);
    wide_bounds();
    page_bounds();
    page_record_budget();
    // Above the planning cap the entire image must match ordered packing.
    require(page_record_budget(true, true) == page_record_budget(true, false));
    for (bool merge : {false, true}) {
        for (bool reuse : {false, true})
            for (size_t prefix : {10, 11, 12})
                page_reclamation(prefix, merge, false, false, reuse);
        page_corruption(merge, false);
        page_corruption(merge, true);
        page_corruption(merge, false, true);
        page_corruption(merge, true, true);
        page_reclamation(12, merge, true, false);
        page_reclamation(12, merge, false, true);
    }
    for (bool merge : {false, true}) {
        for (bool variant : {false, true}) {
            reuse_reclamation(merge, variant);
            reuse_across_gap(merge, variant);
        }
        reuse_under_pressure(merge);
        wide_source_wrap(merge);
        wide_reclamation(merge, false, false);
        wide_reclamation(merge, false, true);
        wide_reclamation(merge, true, false);
    }
    reclaim_read_cache();
    reclaim_resume(false);
    reclaim_resume(true);
    maintenance_order(false, false);
    maintenance_order(true, false);
    maintenance_order(true, true);
    read_before_clean(true);
    read_before_clean(false);
    for (auto policy : {ResumeGets::commit, ResumeGets::queued, ResumeGets::independent,
                        ResumeGets::maintenance}) {
        queued_publication(policy, false);
        queued_publication(policy, true);
    }
    independent_order();
    independent_bounds(true);
    independent_bounds(false);
    for (int fault = 0; fault < 10; ++fault) {
        queued_failure(fault, false);
        queued_failure(fault, true);
    }
    for (int fault = -3; fault < 8; ++fault) {
        reclaim_failure(fault, true);
        reclaim_failure(fault, true, true);
    }
    churn("durable", true, true, true, true, false, false, true, false, true, true,
          ResumeGets::queued, true);
    churn("durable", true, true, true, true, false, false, true, false, true, true);
    for (auto policy : {ResumeGets::clean, ResumeGets::commit, ResumeGets::queued,
                        ResumeGets::independent, ResumeGets::maintenance})
        churn("durable", true, true, true, true, false, false, true, false, true, true, policy);
    publication_counts();
    reclaim_expiry();
    reclaim_expiry(true);
    reclaim_expiry(true, true);
    reclaim_collision();
    hot_prefix(false, false);
    hot_prefix(true, false);
    hot_prefix(false, true);
    hot_prefix(true, true);
    hot_prefix(false, false, true);
    hot_prefix(true, true, true);
    reclaim_early(true);
    reclaim_early(false);
    reclaim_group(true, true);
    reclaim_group(true, false);
    reclaim_group(false, true);
    reclaim_pause(false, false);
    reclaim_pause(false, true);
    reclaim_pause(true, false);
    reclaim_pause(false, false, true);
    reclaim_pause(false, true, true);
    reclaim_pause(true, false, true);
    reclaim_duty_restart(false);
    reclaim_duty_restart(true);
    reclaim_duty(25, 2, 6);
    reclaim_duty(50, 4, 4, true);
    reclaim_duty(1, 2, 10);
    reclaim_duty(99, 1980, 10);
    reclaim_duty(50, 4, 0, false, true);
    reclaim_duty(25, 0, 0);
    reclaim_read_duty(false, false, false);
    reclaim_read_duty(true, false, false);
    reclaim_read_duty(false, true, false);
    reclaim_read_duty(false, false, true);
    reclaim_after_idle();
    reclaim_growth();
    reclaim_growth(100);
    feedback_limits();
    feedback_growth();
    reclaim_pause(true, false, true, true);
    reclaim_pause(false, true, true, true);
    reclaim_pressure(true, true, false, false, true, false, 100, true);
    reclaim_pressure(false, true, false, false, true, false, 100, true);
    reclaim_pressure(true, true, false, false, true, false, 100);
    reclaim_pressure(false, true, false, false, true, false, 100);
    reclaim_pressure(true, true, false, false, false, true);
    reclaim_pressure(false, true, false, false, false, true);
    reclaim_pressure(true, true, false, false, true);
    reclaim_pressure(false, true, false, false, true);
    reclaim_pressure(true, true, false, true);
    reclaim_pressure(false, true, false, true);
    reclaim_pressure(true);
    reclaim_pressure(false);
    reclaim_pressure(false, true);
    reclaim_pressure(true, true);
    reclaim_pressure(false, true, true);
    reclaim_pressure(true, true, true);
    for (int fault = -3; fault < 14; ++fault)
        reclaim_failure(fault);
    churn("durable", true, true, true, true, false, false, true, false, true);
    churn("durable", true, true, false, false, false, false, false, false, true);
    churn("durable");
    churn("buffered");
    churn("durable", true);
    churn("durable", true, true);
    publication_filter();
    staged_collision(false);
    staged_collision(true);
    deferred_maintenance();
    virtual_deadlines();
    trace_publication();
    trace_reclaim(false);
    trace_reclaim(true);
    trace_reclaim(false, true);
    trace_reclaim(true, true);
    yielding_reads(false);
    yielding_reads(true);
    pass_budgets();
    expiry_turns();
    for (bool flag : {false, true}) {
        async_expiry_order(true, flag);
        async_expiry_order(false, flag);
        async_expiry_order(true, flag, true);
        async_expiry_order(false, flag, true);
        async_expiry_clock(flag);
    }
    async_expiry_wrap(1);
    async_expiry_wrap(8);
    for (int i = -3; i < 8; ++i)
        async_expiry_failure(i);
    for (bool async : {false, true}) {
        expiry_between_publications(async, false);
        expiry_between_publications(async, true);
    }
    for (bool reserved : {false, true})
        for (bool oldest : {false, true})
            for (bool abort : {false, true})
                checkpoint_reads(reserved, oldest, abort);
    for (bool wrap : {false, true})
        for (bool reserved : {false, true})
            mirror_reinsert(wrap, reserved);
    for (bool reserved : {false, true})
        for (bool defer : {false, true})
            sparse_copy(reserved, defer);
    for (int fault = -1; fault < 8; ++fault)
        pending_shadow(fault, false);
    pending_shadow(-1, true);
    writer_exclusion();
    retired_shadow(false);
    retired_shadow(true);
    copy_pressure();
    for (int mode = 0; mode < 4; ++mode)
        copy_failure(mode);
    churn("durable", true, true, false, false, true);
    churn("durable", true, true, true, true, true);
    churn("durable", true, true, false, false, true, true);
    churn("durable", true, true, true, true, true, true);
    churn("durable", true, true, true, true, true, true, true, true);
    churn("durable", true, true, false, false, true, false, false, true);
    churn("durable", true, true, false, true);
    churn("durable", true, true, true);
    waiting_commands();
    early_group();
    early_controls();
    queued_early_probe(false);
    queued_early_probe(true);
    for (unsigned bits = 0; bits < 16; ++bits)
        early_probe(bits & 1, bits & 2, bits & 4, bits & 8);
    for (unsigned bits = 0; bits < 16; ++bits)
        parallel_group(bits & 1, bits & 2, bits & 4, bits & 8);
    for (bool parallel : {false, true})
        for (auto delta : {96, 99, 100, 101})
            group_probe_expiry(parallel, delta);
    for (int fault = 0; fault < 11; ++fault)
        group_probe_failure(fault);
    for (unsigned bits = 0; bits < 4; ++bits)
        group_probe_fallback(bits & 1, bits & 2);
    for (bool combine : {false, true}) {
        grouped_sets(combine);
        full_set_group(combine, false, false);
        full_set_group(combine, true, false);
    }
    full_set_group(true, false, true);
    for (bool oldest : {false, true}) {
        for (bool detach : {false, true})
            for (bool timed : {false, true})
                pending_overwrite(oldest, detach, timed);
        overwrite_collision(oldest);
        timed_overwrite(oldest, false);
        timed_overwrite(oldest, true);
    }
    overflow_after_probe();
    for (int fault = 0; fault <= 10; ++fault)
        for (bool timed : {false, true})
            for (bool early : {false, true})
                overwrite_failure(fault, timed, early);
    churn("durable", true, true, true, true, true, true, true);
    churn("durable", true, true, false, false, false, false, true);
    saturation();
    for (int i = -1; i < 10; ++i) {
        publication(i, false);
        publication(i, true);
        publication(i, false, true);
        publication(i, true, true);
    }
    for (int i = 0; i < 4; ++i)
        failure(i);
    buffered();
}
