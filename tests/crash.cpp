// SPDX-License-Identifier: BUSL-1.1
// Sweep all pre-operation crash boundaries and tear each commit-page write.
#include "reactor_media.hpp"
#include "crc32c.hpp"
#include <source_location>
#include <cstring>
#include <iostream>
using namespace tower;

struct Loss {};
struct Media : Device {
    std::string stable, cache;
    int remaining = -1;
    size_t tear = 0;
    Media() {
        blocks = 64;
        stable.resize(page * blocks);
        cache = stable;
    }
    bool cut() { return remaining >= 0 && remaining-- == 0; }
    void transfer(uint64_t b, char* p, size_t n, bool w) override {
        if (w) {
            if (cut()) {
                // A failed command can still persist some or all of its bytes.
                std::memcpy(stable.data() + b * page, p, std::min(tear, n * page));
                throw Loss{};
            }
            std::memcpy(cache.data() + b * page, p, n * page);
        } else
            std::memcpy(p, cache.data() + b * page, n * page);
    }
    void sync() override {
        if (cut())
            throw Loss{};
        stable = cache;
    }
};

// Use the same volatile/stable image model for asynchronous publication.
// Only a warm independent GET is allowed to bypass the committing MSET.
struct ReactorMedia : Media, AsyncReader, AsyncCommit {
    std::string pending;
    bool force_descriptor = false;
    uint64_t slot = 0;
    bool allow_runs = false;
    AsyncCommit* async_commit(bool coalesce = false) override {
        allow_runs = coalesce;
        return this;
    }
    void submit_run(std::span<const DataWrite> run) override {
        if (!allow_runs || run.size() < 2 || run.size() > max_reclaim_pages || current_stage() != Stage::data)
            throw std::logic_error("unexpected relocation run");
        std::string data;
        auto block = run.front().block;
        for (auto& e : run) {
            if (block < 2 || e.block != block + data.size() / page)
                throw std::logic_error("non-contiguous relocation");
            data += e.data;
        }
        if (block + data.size() / page > blocks || data.size() > max_reclaim_pages * page)
            throw std::logic_error("relocation outside device");
        submit_write(block, data);
    }
    AsyncReader* async_reader(size_t) override { return this; }
    void submit(size_t, uint64_t, size_t) override {
        throw std::logic_error("unexpected cold read");
    }
    void poll_reads() override { throw std::logic_error("unexpected read poll"); }
    void release(size_t) noexcept override { std::terminate(); }
    std::optional<View> completed(size_t) override {
        throw std::logic_error("unexpected read completion");
    }
    void submit_flush() override { pending.clear(); }
    bool submit_descriptor(uint64_t block, View data) override {
        submit_write(block, data);
        return force_descriptor;
    }
    void submit_write(uint64_t block, View data) override {
        slot = block;
        pending = data;
    }
    bool step_done() override {
        if (pending.empty())
            sync();
        else {
            transfer(slot, pending.data(), pending.size() / page, true);
            // FUA persists only the descriptor, never other dirty blocks.
            if (force_descriptor && current_stage() == Stage::descriptor)
                std::memcpy(stable.data() + slot * page, pending.data(), page);
        }
        return true;
    }
};

static void reactor_cuts() {
    size_t traces = 0;
    for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12288}) {
        for (int boundary = 0; boundary <= 9; ++boundary) {
            ReactorMedia media;
            ReplyTarget writer, reader, middle, second, last;
            std::string value(8192, 'n');
            {
                Engine db(media, 32, true);
                media.configure_cache(16);
                db.batch({{"left", "old"}, {"right", "old"}, {"other", "safe"}});
                db.commit();
                Reactor reactor(media, db, nullptr, "durable", 10, 2, true, true);
                media.tear = tear;
                media.remaining = boundary;
                Args set{"MSET", "left", value, "right", "new"}, get{"GET", "other"};
                try {
                    reactor.dispatch(writer, set, false, false);
                    Args first_read{"GET", "right"}, last_read{"GET", "right"};
                    Args next{"MSET", "left", "final", "right", "final"};
                    reactor.dispatch(middle, first_read, false, true);
                    reactor.dispatch(second, next, false, false);
                    reactor.dispatch(last, last_read, false, true);
                    if (reactor.waiting() != 3 || !middle.output.empty() || !last.output.empty())
                        throw std::runtime_error("reactor queue order");
                    reactor.dispatch(reader, get, false, true);
                    if (reader.output != bulk("safe") || !writer.output.empty())
                        throw std::runtime_error("reactor publication order");
                    reactor.shutdown();
                } catch (const Loss&) {
                }
            }
            // Drop volatile writes and the entire page cache before replay.
            media.cache = media.stable;
            media.configure_cache(0);
            media.remaining = -1;
            Engine reopened(media, 32);
            auto left = reopened.get("left", 0), right = reopened.get("right", 0);
            bool before = left && right && left->value == "old" && right->value == "old";
            bool after = left && right && left->value == value && right->value == "new";
            bool final = left && right && left->value == "final" && right->value == "final";
            // The first MSET writes two extents, the second writes one.
            // Each also needs a data flush, a descriptor and a final flush.
            bool ack = boundary >= 5, ack2 = boundary == 9;
            bool valid = !ack ? (before || after) : ack2 ? final : (after || final);
            if (!valid || writer.output != (ack ? "+OK\r\n" : "") ||
                middle.output != (ack ? bulk("new") : "") ||
                second.output != (ack2 ? "+OK\r\n" : "") ||
                last.output != (ack2 ? bulk("final") : "") ||
                reopened.get("other", 0).value().value != "safe")
                throw std::runtime_error("reactor torn publication");
            ++traces;
        }
    }
    std::cout << traces << " reactor publication fault traces passed" << std::endl;
}

// Keep slot zero in flight through the entire commit, including the
// final flush. Only leader and follower verification reads return.
struct HeldGetMedia final : ReactorMedia {
    std::array<std::string, 4> reads;
    size_t sector_bytes() const override { return 512; }
    void submit_range(size_t i, uint64_t block, size_t count, size_t skip, size_t bytes) override {
        testing::require(!i && count == 1 && !skip && bytes == 512);
        submit(i, block, count);
        reads[i].resize(bytes);
    }
    void submit(size_t i, uint64_t block, size_t count) override {
        testing::require(reads.at(i).empty() && count && block + count <= blocks);
        reads[i] = cache.substr(block * page, count * page);
    }
    void poll_reads() override {}
    std::optional<View> completed(size_t i) override {
        testing::require(!reads.at(i).empty());
        if (!i)
            return {};
        return reads[i];
    }
    void release(size_t i) noexcept override { reads[i].clear(); }
};

static void publish_during_gets_cuts(bool shared, bool sectors, bool fua, bool trim = false) {
    using testing::require;
    constexpr auto ring = Engine::Format::ring;
    const std::string first(8192, 'n'), second(8192, 's'), key(256, '\0');
    size_t traces = 0;
    for (bool grouped : {false, true}) {
        // One or two data extents, data flush, descriptor, optional final flush.
        const int steps = (grouped ? 5 : 4) - fua;
        for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12288}) {
            for (int boundary = 0; boundary <= steps; ++boundary) {
                HeldGetMedia media;
                media.force_descriptor = fua;
                ReplyTarget reader, joined, leader, follower;
                bool ack = boundary == steps;
                {
                    Engine db(media, 16, true, ring, {}, Engine::RingIndex::standard, false, trim);
                    if (trim) {
                        // The head would become eligible during the outstanding read.
                        db.put({key, "old"});
                        db.commit();
                        db.batch({{"b", "old"}, {"other", "safe"}});
                    } else {
                        db.batch({{key, "old"}, {"b", "old"}, {"other", "safe"}});
                    }
                    db.commit();
                    testing::VirtualClock::State time;
                    BasicReactor<testing::VirtualClock> r(media, db, nullptr, "durable", 10, 4,
                        true, true, {time}, true, 4, true, false, true, false, true);
                    if (shared)
                        r.enable_shared_gets();
                    if (sectors)
                        r.enable_sector_gets();
                    r.enable_publish_during_gets();
                    r.enable_early_probes();
                    r.enable_group_probes();
                    media.tear = tear;
                    media.remaining = boundary;
                    try {
                        testing::send(r, reader, {"GET", "other"});
                        if (shared) {
                            testing::send(r, joined, {"GET", "other"});
                            r.disconnect(reader);
                            require(r.submitted == 1 && r.shared_gets == 1);
                        }
                        testing::send(r, leader, {"SET", key, first});
                        if (grouped)
                            testing::send(r, follower, {"SET", "b", second});
                        for (int i = 0; i < 16 && leader.output.empty(); ++i)
                            r.advance();
                        require(ack && media.remaining == 0);
                    } catch (const Loss&) {
                        require(!ack);
                    }
                    require(media.reads[0].size() == (sectors ? 512 : page) && reader.output.empty());
                    require(r.trimmed_gets == size_t(sectors));
                    require(r.overlap_publications == 1 && r.overlap_readers == (shared ? 2u : 1u));
                    require(!db.ring_stats.trim_pages);
                    require(joined.output.empty() && joined.awaiting_reply == shared);
                    require(leader.output == (ack ? "+OK\r\n" : ""));
                    require(follower.output == (ack && grouped ? "+OK\r\n" : ""));
                }
                // A new device gets only stable bytes, never pending DMA
                // buffers, unflushed data or the first owner's page cache.
                Media cold;
                cold.cache = cold.stable = media.stable;
                Engine reopened(cold, 16, false, ring);
                const auto a = reopened.get(key, 0), b = reopened.get("b", 0);
                require(a && b && reopened.get("other", 0).value().value == "safe");
                bool before = a->value == "old" && b->value == "old";
                bool after = a->value == first && b->value == (grouped ? second : "old");
                require(after || (!ack && before));
                ++traces;
            }
        }
    }
    std::cout << traces << (trim ? " prefix" : "") << (shared ? " shared" : "") << (sectors ? " sector" : "")
              << " publication traces with an outstanding GET passed fua=" << fua << std::endl;
}

static void prefix_cuts() {
    using testing::require;
    constexpr auto ring = Engine::Format::ring;
    const std::string key(256, 'a'), old(8192, 'o'), next(8192, 'n');
    size_t cases = 0;
    for (size_t gap : {0, 1, 2}) {
        Media seed;
        seed.blocks = 62 + gap;
        {
            Engine db(seed, 16, true, ring, {}, Engine::RingIndex::compact, true, true);
            for (int i = 0; i < 20; ++i) {
                db.put({i%2 ? "b" : key, old});
                db.commit();
            }
            require(db.pages() == 6 && db.ring_stats.trim_pages == 54 && db.epoch() == 21);
        }
        for (bool fua : {false, true}) {
            for (const auto& args : {Args{"SET", key, next}, Args{"DEL", key},
                                     Args{"MSET", key, next, "b", next}}) {
                const bool del = args[0] == "DEL", both = args[0] == "MSET";
                // Separate data writes, one data flush, one descriptor and
                // either its final flush or the descriptor's own FUA.
                const int commands = 4 + both - fua;
                for (size_t tear : {0, 1, 16, 64, 512, 4092, 4095, 4096, 8192, 12287, 12288}) {
                    for (int cut = 0; cut <= commands; ++cut) {
                        ReactorMedia disk;
                        disk.blocks = seed.blocks;
                        disk.force_descriptor = fua;
                        disk.stable = disk.cache = seed.stable;
                        const bool ack = cut == commands;
                        ReplyTarget reply;
                        {
                            Engine db(disk, 16, false, ring, {}, Engine::RingIndex::word, false, true);
                            db.configure_ring_cache(16);
                            Reactor r(disk, db, nullptr, "durable", 10, 2, true, true);
                            disk.tear = tear;
                            disk.remaining = cut;
                            try {
                                auto command = args;
                                r.dispatch(reply, command, false, false);
                                require(reply.output.empty() && db.ring_stats.trim_pages == 0 &&
                                        db.pages() >= 7);
                                r.shutdown();
                                require(ack && disk.remaining == 0 && db.ring_stats.trim_commits == 1 &&
                                        db.ring_stats.trim_pages == (both ? 6u : 3u));
                            } catch (const Loss&) {
                                require(!ack && !db.ring_stats.trim_pages && db.pages() >= 7);
                            }
                        }
                        require(reply.output == (ack ? (del ? ":1\r\n" : "+OK\r\n") : ""));
                        Media cold;
                        cold.blocks = disk.blocks;
                        cold.stable = cold.cache = disk.stable;
                        Engine opened(cold, 16, false, ring);
                        const bool committed = opened.epoch() == 22;
                        require((committed || opened.epoch() == 21) && (!ack || committed));
                        auto a = opened.get(key, 0), b = opened.get("b", 0);
                        require(b && b->value == (committed && both ? next : old));
                        require(del && committed ? !a : a && a->value == (committed ? next : old));
                        require(opened.ring_extents() == 2 && opened.gap_pages() == (committed && !del && !both ? gap : 0));
                        require(opened.pages() - opened.gap_pages() == (committed && del ? 4u : 6u));
                        ++cases;
                    }
                }
            }
        }
    }
    std::cout << cases << " prefix retirement crash traces passed" << std::endl;
}

// Pause the first barrier after the owner has sealed the data extent.
// Promises order all access to Media, even on a single-core runner.
struct PausedMedia : Media {
    std::promise<void> started, resume;
    struct Writer : Device {
        PausedMedia& media;
        explicit Writer(PausedMedia& m) : media(m) { blocks = m.blocks; }
        void transfer(uint64_t b, char* p, size_t n, bool w) override {
            media.transfer(b, p, n, w);
        }
        void sync() override {
            if (!barriers++) {
                media.started.set_value();
                media.resume.get_future().wait();
            }
            media.sync();
        }
    };
    std::unique_ptr<Device> publisher() override { return std::make_unique<Writer>(*this); }
};

static void periodic_cut(bool failure) {
    PausedMedia media;
    {
        Engine e(media, 100, true);
        e.put({"k", "prior"});
        e.commit();
        e.put({"k", "sealed"});
        e.periodic();
        media.started.get_future().wait();
        // Force a later extent to disk before the earlier flush returns.
        e.put({"k", std::string(8192, 'x')});
        e.periodic();
        if (failure)
            media.remaining = 1; // data flush succeeds, metadata write fails
        media.resume.set_value();
        if (failure) {
            try {
                e.commit();
                throw std::runtime_error("lost async error");
            } catch (const Loss&) {
            }
        }
        // Destroy without committing later work. The outstanding future joins.
    }
    media.cache = media.stable;
    media.remaining = -1;
    Engine reopened(media, 100);
    auto saved = reopened.get("k", 0);
    if (!saved || saved->value != (failure ? "prior" : "sealed"))
        throw std::runtime_error("periodic publication crossed its boundary");
}

// Mutate a key before and after the copy cursor reaches it. Once the
// source commit is acknowledged, cut both the bank switch and the following
// reuse of that original bank. No recovery may resurrect a removed key.
static void reuse_cuts(bool reserved, bool repeat, bool defer = false) {
    size_t traces = 0, completed = 0;
    for (bool copied : {false, true}) {
        std::string key = "victim";
        while ((hash_key(key) % 160 < 80) != copied)
            key += "x";
        for (bool removed : {false, true}) {
            for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12288}) {
                for (int boundary = 0; boundary < 32; ++boundary) {
                    Media d;
                    std::string value(8192, 'n');
                    bool finished = false;
                    {
                        Engine db(d, 128, true);
                        if (defer)
                            db.defer_mirrors();
                        if (reserved)
                            db.reserve_checkpoint();
                        db.put({key, std::string(8192, 'o')});
                        db.put({"sentinel", std::string(8192, 's')});
                        db.commit();
                        db.checkpoint();
                        db.maintain(10, 80);
                        if (!db.copying())
                            throw std::runtime_error("expected partial checkpoint");
                        if (repeat)
                            db.checkpoint();
                        db.put({key, removed ? "" : value, 0, removed});
                        if (db.checkpoints.deferred != size_t(defer && !copied))
                            throw std::runtime_error("incorrect mirror decision");
                        db.commit();
                        if (repeat)
                            db.checkpoint();
                        d.tear = tear;
                        d.remaining = boundary;
                        try {
                            // Exactly the remaining half of the source. A
                            // restarted cursor must not pass this assertion.
                            db.maintain(10, 80);
                            if (db.cleaned != 1 || db.copying())
                                throw std::runtime_error("interrupted copy restarted");
                            db.checkpoint();
                            if (repeat)
                                db.checkpoint();
                            db.maintain(10, reserved ? 81 : 80);
                            if (repeat)
                                db.checkpoint();
                            db.maintain(10, 80);
                            if (db.cleaned != 2)
                                throw std::runtime_error("bank reuse was not reached");
                            finished = true;
                        } catch (const Loss&) {
                        }
                    }
                    d.remaining = -1;
                    d.cache = d.stable;
                    Engine reopened(d, 128);
                    auto victim = reopened.get(key, 10), other = reopened.get("sentinel", 10);
                    if (!other || other->value != std::string(8192, 's') ||
                        (removed ? bool(victim) : (!victim || victim->value != value)))
                        throw std::runtime_error("lost source commit on checkpoint or reuse");
                    ++traces;
                    if (finished) {
                        ++completed;
                        break;
                    }
                    if (boundary == 31)
                        throw std::runtime_error("fault sweep exhausted");
                }
            }
        }
    }
    if (traces != (defer ? 351 : 342) || completed != 36)
        throw std::runtime_error("unexpected reuse fault coverage");
    std::cout << traces - completed << " cuts and " << completed << " completions"
              << (defer ? " selective" : "") << (reserved ? " reserved" : "") << (repeat ? " repeated" : "")
              << " checkpoint and bank reuse traces passed" << std::endl;
}

// Suspend the entire source batch until after a durable mutation, then
// release one read per poll in reverse slot order. Power loss may also
// happen at read submission and completion, before any destination write.
struct CopyMedia final : ReactorMedia {
    // Foreground slots 0 and 1 stay live while the copy window is held.
    std::array<std::string, 2 + copy_slots> reads_in_flight;
    bool paused = true, hold_probe = false;
    size_t ready = SIZE_MAX;
    void submit(size_t slot, uint64_t block, size_t count) override {
        auto& bytes = reads_in_flight.at(slot);
        if (!bytes.empty() || !count || block + count > blocks)
            throw std::logic_error("invalid checkpoint read");
        if (cut())
            throw Loss{};
        bytes = cache.substr(block * page, count * page);
    }
    void poll_reads() override {
        if (paused && reads_in_flight[0].empty() && reads_in_flight[1].empty())
            return;
        if (cut())
            throw Loss{};
        if (hold_probe && !reads_in_flight[1].empty())
            return;
        for (size_t i = paused ? 2 : reads_in_flight.size(); i; --i)
            if (!reads_in_flight[i - 1].empty()) {
                ready = i - 1;
                return;
            }
        throw std::logic_error("empty checkpoint poll");
    }
    std::optional<View> completed(size_t slot) override {
        if (ready != slot)
            return {};
        return reads_in_flight.at(ready);
    }
    void release(size_t slot) noexcept override {
        reads_in_flight[slot].clear();
        ready = SIZE_MAX;
    }
};

static void copy_cuts(bool defer, bool pair = false, bool skip = false, bool probes = false,
                      bool appends = false) {
    // At capacity 16 the first window covers 0..7, or 1..8 after skipping 0.
    // Change the last planned slot and the first unplanned one together.
    auto at = [](std::string key, size_t position) {
        while (hash_key(key) % 20 != position)
            key += "x";
        return key;
    };
    auto victim_key = pair ? at("victim", 7 + skip) : "victim";
    auto other_key = pair ? at("other", 1) : "other";
    auto next_key = at("next", 8 + skip);
    auto capacity = pair ? 16 : 6;
    size_t traces = 0, succeeded = 0, acknowledged = 0;
    const std::string before(8192, 'b'), after(8192, 'a'), keep(8192, 'k');
    for (bool reserved : {false, true})
        for (bool remove : {false, true})
            for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12288}) {
                if (probes && remove)
                    continue;
                for (int boundary = 0; boundary < 40; ++boundary) {
                    CopyMedia media;
                    ReplyTarget writer;
                    bool finished = false;
                    {
                        Engine db(media, capacity, true);
                        if (defer)
                            db.defer_mirrors();
                        if (reserved)
                            db.reserve_checkpoint();
                        if (skip)
                            db.skip_empty_slots();
                        db.batch({{victim_key, before}, {other_key, keep}});
                        if (pair)
                            db.put({next_key, before});
                        db.commit();
                        Reactor r(media, db, nullptr, "durable", 10, 2, true, true, {}, false,
                                  1, false, true, probes, appends);
                        db.checkpoint();
                        media.tear = tear;
                        media.remaining = boundary;
                        try {
                            r.advance();
                            if (r.copy_inflight() != 2 || db.checkpoints.skipped != size_t(skip))
                                throw std::runtime_error("expected both source reads");
                            Args cmd = remove ? Args{"DEL", victim_key} : Args{"SET", victim_key, after};
                            if (pair) {
                                cmd = remove ? Args{"DEL", victim_key, next_key}
                                             : Args{"MSET", victim_key, after, next_key, after};
                            }
                            r.dispatch(writer, cmd, false, false);
                            for (int i = 0; i < 16 && writer.awaiting_reply; ++i)
                                r.advance();
                            if (writer.output != (remove ? (pair ? ":2\r\n" : ":1\r\n") : "+OK\r\n") ||
                                r.copy_inflight() != 2)
                                throw std::runtime_error("foreground write stalled behind copy");
                            if (r.probe_reads != size_t(probes))
                                throw std::runtime_error("missing overwrite read during copying");
                            media.paused = false;
                            for (size_t expected : {1, 2}) {
                                db.checkpoint();
                                for (int i = 0; i < 16 && db.copying(); ++i)
                                    r.advance();
                                if (db.cleaned != expected || r.copy_inflight())
                                    throw std::runtime_error("checkpoint or reuse stalled");
                            }
                            if (bool(r.append_extents) != appends || r.shadow_pending())
                                throw std::runtime_error("missing or pending checkpoint append");
                            if (r.copy_changed != 1 || db.checkpoints.deferred != size_t(pair && defer))
                                throw std::runtime_error("missed changed checkpoint entry");
                            r.shutdown();
                            finished = true;
                        } catch (const Loss&) {
                        }
                    }
                    media.cache = media.stable;
                    media.remaining = -1;
                    Engine reopened(media, capacity);
                    auto victim = reopened.get(victim_key, 0);
                    if (pair) {
                        auto next = reopened.get(next_key, 0);
                        if (bool(next) != bool(victim) || (next && next->value != victim->value))
                            throw std::runtime_error("split mutation across checkpoint window");
                    }
                    bool old = victim && victim->value == before;
                    bool changed = remove ? !victim : victim && victim->value == after;
                    if (!(changed || (old && writer.output.empty())) ||
                        reopened.get(other_key, 0).value().value != keep)
                        throw std::runtime_error("lost acknowledged mutation during asynchronous copy");
                    ++traces;
                    if (finished) {
                        ++succeeded;
                        break;
                    }
                    acknowledged += !writer.output.empty();
                }
            }
    // Per overwrite, two source submissions, two probe boundaries, one
    // mirrored extent and four publication steps precede the ACK. The
    // two copy windows then consume six and nine steps respectively.
    if (succeeded != (probes ? 18u : 36u) ||
        traces - succeeded != (probes ? 18u * (9 + 6 + 9) : pair ? 846u : 720u) ||
        acknowledged != (probes ? 18u * (6 + 9) : pair ? 594u : 486u))
        throw std::runtime_error("missing asynchronous checkpoint coverage " +
                                 std::to_string(traces - succeeded) + " cuts " +
                                 std::to_string(acknowledged) + " acknowledged");
    std::cout << traces - succeeded << (probes ? " overwrite" : "")
              << (defer ? " selective" : "") << (pair ? " paired" : "")
              << (appends ? " destination" : "") << (skip ? " sparse" : "")
              << " asynchronous checkpoint cuts (" << acknowledged
              << " after acknowledgment) and " << succeeded << " completions passed\n";
}

static void step_cuts() {
    // At 24/31 live pages, the 50% step needs three pages, 25% and 10%
    // each need one. Six one-page and six three-page extents always fit.
    size_t cuts = 0, completed = 0;
    for (size_t pct : {10, 25, 50})
        for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12288})
            for (int boundary = 0; boundary <= 15; ++boundary) {
                Media d;
                auto value = [](size_t i) {
                    return std::string(i < 6 ? 4075 : 8192, char('a' + i));
                };
                auto key = [](size_t i) { return std::string(1, char(i)); };
                auto latest = value(0);
                {
                    Engine db(d, 16, true);
                    db.checkpoint_step(pct);
                    for (size_t i = 0; i < 12; ++i)
                        db.put({key(i), value(i)});
                    db.commit();
                    db.maintain(1, 128);
                    if (db.cleaned != 1 || db.pages() != 24 || db.needs_cleaning())
                        throw std::runtime_error("first high-fill switch");
                    for (int j = 0; j < (pct == 50 ? 3 : 1); ++j) {
                        if (db.needs_cleaning())
                            throw std::runtime_error("early high-fill copy");
                        ++latest.front();
                        db.put({key(0), latest});
                        db.commit();
                    }
                    if (!db.needs_cleaning())
                        throw std::runtime_error("missing high-fill copy");
                    d.remaining = boundary;
                    d.tear = tear;
                    try {
                        db.maintain(2, 128);
                        if (db.cleaned != 2 || boundary != 15)
                            throw std::runtime_error("missing high-fill reuse");
                        ++completed;
                    } catch (const Loss&) {
                        ++cuts;
                    }
                }
                d.cache = d.stable;
                d.remaining = -1;
                // Recovery uses the default step, independent of the source.
                Engine check(d, 16);
                for (size_t i = 0; i < 12; ++i)
                    if (check.get(key(i), 0).value().value != (i ? value(i) : latest))
                        throw std::runtime_error("lost high-fill value");
            }
    if (cuts != 405 || completed != 27)
        throw std::runtime_error("high-fill cut coverage");
    std::cout << cuts << " high-fill reuse cuts and " << completed << " completions passed\n";
}

static void grouped_cuts(bool combine, bool probes = false, bool warm_keys = false) {
    size_t traces = 0;
    const auto format = warm_keys ? Engine::Format::ring : Engine::Format::banks;
    const int acknowledged = (probes && !warm_keys ? 7 : 5) - combine;
    const int complete = acknowledged + (probes ? 2 : 0);
    for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12288, 12289, 24575, 24576}) {
        // An exact key hit drops the probe and keeps both cold GET boundaries.
        for (int boundary = 0; boundary <= complete; ++boundary) {
            CopyMedia media;
            media.paused = false;
            ReplyTarget first, a, b, read;
            const std::string x(8192, 'x'), y(8192, 'y');
            {
                Engine db(media, 32, true, format);
                if (warm_keys)
                    db.configure_overwrite_cache(16384);
                media.configure_cache(probes ? 0 : 16);
                db.batch({{"a", "1"}, {"b", "2"}});
                db.commit();
                Reactor r(media, db, nullptr, "durable", 10, 2, true, true, {}, false,
                          {8, combine}, false, false, probes);
                Args start{"SET", "prior", "yes"}, left{"SET", "a", x}, right{"SET", "b", y};
                Args get{"GET", "b"};
                r.dispatch(first, start, false, false);
                r.dispatch(a, left, false, false);
                r.dispatch(b, right, false, false);
                r.dispatch(read, get, false, true);
                while (first.awaiting_reply)
                    r.advance();
                if (r.waiting() != 3 || first.output != "+OK\r\n")
                    throw std::runtime_error("missing queued group");
                media.tear = tear;
                media.remaining = boundary;
                try {
                    r.shutdown();
                } catch (const Loss&) {
                }
                if (warm_keys && (r.probe_reads || db.overwrite_hits != 2))
                    throw std::runtime_error("grouped keys were not verified in memory");
            }
            media.cache = media.stable;
            media.configure_cache(0);
            media.remaining = -1;
            Engine reopened(media, 32, false, format);
            auto left = reopened.get("a", 0).value().value, right = reopened.get("b", 0).value().value;
            bool old = left == "1" && right == "2", updated = left == x && right == y;
            bool ack = boundary >= acknowledged;
            bool visible = boundary == complete;
            if (!(updated || (!ack && old)) || reopened.get("prior", 0).value().value != "yes" ||
                a.output != (ack ? "+OK\r\n" : "") || b.output != a.output ||
                read.output != (visible ? bulk(y) : ""))
                throw std::runtime_error("split SET group, lost acknowledgment or early reply");
            ++traces;
        }
    }
    std::cout << traces << (warm_keys ? " cached-key" : probes ? " overwrite" : "")
              << (combine ? " combined" : "") << " shared SET publication fault traces passed" << std::endl;
}

// One seven-record command, including a run that must stop before
// the gap at the end of the ring. Only stable bytes survive.
static void multi_set_cuts(Engine::RingIndex width, Engine::RingIndex reopen, bool fua, bool pack = false) {
    using testing::require;
    constexpr auto format = Engine::Format::ring;
    size_t traces = 0;
    using Width = Engine::RingIndex;
    // All four compact fingerprints collide at home slot 39 of 40.
    constexpr uint64_t ids[] = {98378, 183250, 216948, 248846};
    // The first two would spill onto a second page. With append packing
    // the middle three share a prefix with the large record unless the
    // device ends first. The wrap case forces a second submission.
    constexpr size_t mixed[] = {3500, 512, 512, 1800, 8192, 4096, 128};
    for (bool wrap : {false, true}) {
        const int runs = (wrap ? 3 : 2) - int(pack);
        for (bool nx : {false, true}) {
            ReactorMedia seed;
            { Engine blank(seed, 32, true, format); }
            if (wrap) {
                // Mixed writes seal a partial prefix at the boundary,
                // leaving one skipped page. Full values skip two.
                auto desc = seed.read(1);
                const uint64_t head = seed.blocks - 2 - (pack ? 4 : 6);
                for (int j = 0; j < 8; ++j)
                    desc[16+j] = char(head >> (8*j));
                const auto crc = crc32c::compute(View(desc).substr(0, page-4));
                for (int j = 0; j < 4; ++j)
                    desc[page-4+j] = char(crc >> (8*j));
                seed.write(1, desc);
                seed.sync();
            }
            Args args{nx ? "MSETNX" : "MSET"};
            {
                Engine db(seed, 32, false, format);
                db.put({"prior", "durable"});
                for (size_t i = 0; i < 7; ++i) {
                    args.emplace_back(256, char(i));
                    if ((width != Width::standard || reopen != Width::standard) && i < 4) {
                        auto& key = args.back();
                        key.assign(256, '\0');
                        for (size_t j = 0; j < 8; ++j)
                            key[248+j] = char(ids[i] >> (8*j));
                        const auto hash = hash_key(key);
                        require(hash % 40 == 39 && uint16_t((hash >> 32) ^ (hash >> 56)) == 2245);
                    }
                    if (!nx)
                        db.put({args.back(), "old"});
                    args.emplace_back(pack ? mixed[i] : 8192, char(i+1));
                }
                db.commit();
            }
            for (size_t tear : {0, 1, 512, 4092, 4095, 4096, 8192, 12287, 12288, 12289,
                                24575, 24576, 24577, 36863, 36864, 36865, 49151, 49152}) {
                const int commands = runs + (fua ? 2 : 3);
                for (int cut = 0; cut <= commands; ++cut) {
                    ReactorMedia media;
                    media.force_descriptor = fua;
                    media.cache = media.stable = seed.stable;
                    ReplyTarget writer;
                    const bool ack = cut == commands;
                    {
                        Engine db(media, width == Width::dense ? 34 : width == Width::word ? 35 : 32,
                                  false, format, {}, width);
                        if (pack)
                            db.enable_append_packing();
                        Reactor r(media, db, nullptr, "durable", 10, 2, true, true, {}, false,
                                  {1, false, true});
                        media.remaining = cut;
                        media.tear = tear;
                        try {
                            testing::send(r, writer, args);
                            r.shutdown();
                            require(ack && r.mset_commits == 1 && r.mset_commands == size_t(runs));
                            require(r.mset_pages == (pack ? 7u + wrap : 21u));
                        } catch (const Loss&) {
                            require(!ack && !r.mset_commits && !r.mset_pages);
                        }
                    }
                    require(writer.output == (ack ? nx ? ":1\r\n" : "+OK\r\n" : ""));
                    media.cache = media.stable;
                    media.remaining = -1;
                    Engine cold(media, reopen == Width::dense ? 34 : reopen == Width::word ? 35 : 32,
                                false, format, {}, reopen);
                    require(cold.get("prior", 0)->value == "durable");
                    const bool applied = cold.epoch() == 3;
                    require((applied || cold.epoch() == 2) && (!ack || applied));
                    require(cold.gap_pages() == (applied && wrap ? (pack ? 1u : 2u) : 0u));
                    for (size_t i = 1; i < args.size(); i += 2) {
                        auto row = cold.get(args[i], 0);
                        if (applied)
                            require(row && row->value == args[i+1]);
                        else
                            require(nx ? !row : row && row->value == "old");
                    }
                    ++traces;
                }
            }
        }
    }
    require(traces == (fua ? 396u : 468u) - (pack ? 72u : 0u));
    std::cout << traces << (pack ? " packed" : "") << " coalesced MSET and MSETNX fault traces passed, layout=" << int(width)
              << " reopen=" << int(reopen) << " fua=" << fua << std::endl;
}

static void full_set_cuts(bool fua) {
    // Two 48 KiB runs, data flush, descriptor, optional final flush. Tear both
    // runs inside every record and immediately around each extent end.
    size_t traces = 0;
    const auto format = Engine::Format::ring;
    auto value = [](size_t i) { return std::string(8192, char('a' + i)); };
    for (size_t tear : {0, 1, 512, 4092, 4095, 4096, 12287, 12288, 12289, 24575, 24576,
                        24577, 36863, 36864, 36865, 49151, 49152}) {
        const int commands = fua ? 4 : 5;
        for (int cut = 0; cut <= commands; ++cut) {
            ReactorMedia media;
            media.force_descriptor = fua;
            ReplyTarget prior;
            std::array<ReplyTarget, 8> set;
            {
                Engine db(media, 32, true, format);
                for (size_t i = 0; i < set.size(); ++i)
                    db.put({std::to_string(i), "old"});
                db.commit();
                Reactor r(media, db, nullptr, "durable", 10, 2, true, true, {}, false, {8, true});
                testing::send(r, prior, {"SET", "prior", "safe"});
                for (size_t i = 0; i < set.size(); ++i)
                    testing::send(r, set[i], {"SET", std::to_string(i), value(i)});
                while (prior.awaiting_reply)
                    r.advance();
                testing::require(prior.output == "+OK\r\n" && r.waiting() == 8);
                media.remaining = cut;
                media.tear = tear;
                try {
                    r.shutdown();
                    testing::require(cut == commands && r.group_extents == 8 && r.group_commands == 2);
                } catch (const Loss&) {
                    testing::require(cut < commands);
                }
            }
            media.remaining = -1;
            media.cache = media.stable;
            Engine recovered(media, 32, false, format);
            testing::require(recovered.size() == 9 && recovered.get("prior", 0)->value == "safe");
            const bool old = recovered.get("0", 0).value().value == "old";
            testing::require(!old || cut < commands);
            for (size_t i = 0; i < set.size(); ++i) {
                testing::require(set[i].output == (cut == commands ? "+OK\r\n" : ""));
                testing::require(recovered.get(std::to_string(i), 0).value().value ==
                                 (old ? "old" : value(i)));
            }
            ++traces;
        }
    }
    std::cout << traces << " maximum SET group fault traces passed fua=" << fua << std::endl;
}

constexpr auto ring = Engine::Format::ring;
static void check_ring(bool ok, std::source_location loc = std::source_location::current()) {
    if (!ok)
        throw std::runtime_error("ring invariant at " + std::to_string(loc.line()));
}

// Only the last record can cross page one. Test the final legal header
// position and the final byte available without an additional page.
static void packed_boundary(size_t prefix, size_t last, bool merge) {
    Media media;
    Engine db(media, 4, true, ring);
    db.enable_reclaim_packing();
    const std::string a(prefix - 21, 'a'), b(3080 - 21, 'b'), c(last - 21, 'c');
    db.put({"a", a, 300});
    db.commit();
    db.batch({{"b", b}, {"c", c}});
    db.commit();
    check_ring(db.pages() == 3 && db.ring_extents() == 2);
    db.checkpoint();
    db.maintain(10, 4);
    check_ring(db.ring_stats.packed_pages_saved == size_t(merge));
    check_ring(db.pages() + merge == 3 && db.ring_extents() + merge == 2);
    check_ring(db.get("c", 0)->value == c && db.get("a", 0)->expires == 300);
    Engine opened(media, 4, false, ring);
    check_ring(opened.ring_extents() == db.ring_extents());
    check_ring(opened.get("a", 0)->value == a && opened.get("b", 0)->value == b &&
               opened.get("c", 0)->value == c && !opened.get("a", 300));
}

static void packed_siblings() {
    Media media;
    Engine db(media, 4, true, ring);
    db.enable_reclaim_packing();
    // Equal fingerprints and home slots, separately committed. Merge all
    // four, supersede the first, delete one and expire a packed sibling.
    for (auto k : {"88274", "45500", "ttl", "gone"}) {
        db.put({k, k, std::string_view(k) == "ttl" ? 9u : 0u});
        db.commit();
    }
    db.checkpoint();
    db.maintain(1, 4);
    check_ring(db.ring_extents() == 1 && db.ring_stats.packed_pages_saved == 3);
    db.put({"88274", "replacement"});
    db.commit();
    db.put({"gone", "", 0, true});
    db.commit();
    db.checkpoint();
    db.maintain(10, 4);
    check_ring(db.ring_extents() == 1 && db.ring_stats.packed_pages_saved == 4);
    check_ring(db.size() == 2 && db.expired == 1);
    Engine opened(media, 4, false, ring);
    check_ring(opened.size() == 2 && opened.ring_extents() == 1 && !opened.get("ttl", 0) &&
               !opened.get("gone", 0) && opened.get("45500", 0)->value == "45500" &&
               opened.get("88274", 0)->value == "replacement");
}

// Pack across a physical wrap, overwrite a record which changed
// extents, and reuse the retired prefix. Check every durable image
// including failures after the SET reply and before the next barrier.
static void repack_cuts(bool combined, bool fua) {
    using Layout = Engine::RingIndex;
    CopyMedia base;
    Engine seed(base, 32, true, ring);
    for (int i = 0; i < 53; ++i) {
        seed.put({"temporary", "old"});
        seed.commit();
    }
    seed.put({"temporary", "", 0, true});
    seed.commit();
    seed.checkpoint();
    while (seed.copying())
        seed.maintain(0, 4);
    check_ring(!seed.pages());
    std::vector<Record> records;
    auto group = [&](std::initializer_list<size_t> sizes) {
        std::vector<Record> batch;
        for (size_t bytes : sizes) {
            char id = char('a' + records.size());
            batch.push_back({std::string(256,id), std::string(bytes - 276,id)});
            records.push_back(batch.back());
        }
        seed.batch(batch);
        seed.commit();
    };
    group({3692});
    group({404,404,7788});
    group({404,404,404,404,404,404});
    group({404,404,404,404,404,404});
    check_ring(seed.pages()==6 && seed.ring_extents()==4);
    size_t cuts = 0, after = 0;
    for (size_t tear : {0,1,16,512,3691,3692,4092,4095,4096,4097,8191,8192,12288,16383,16384}) {
        for (int boundary = 0;; ++boundary) {
            check_ring(boundary < 80);
            CopyMedia media;
            media.cache = media.stable = base.stable;
            media.paused = false;
            media.force_descriptor = fua;
            ReplyTarget reply;
            bool done = false;
            Engine db(media, 32, false, ring, {}, Layout::word, true, true);
            db.enable_reclaim_packing(true);
            db.configure_ring_cache(16,true);
            Reactor r(media, db, nullptr, "durable", 10, 2, true, true, {}, true,
                      1, false, false, false, false, true, combined);
            media.remaining = boundary;
            media.tear = tear;
            try {
                db.checkpoint();
                while (db.copying() || r.reclaiming())
                    r.advance();
                check_ring(r.reclaim_commits==1 && db.ring_stats.wraps==1 && db.gap_pages()==1);
                check_ring(db.ring_stats.repack_splits==2 && db.ring_stats.repack_shrunk_pages==1 &&
                           db.ring_stats.packed_pages_saved==1 && db.ring_stats.relocated==5);
                testing::send(r,reply,{"SET",records[1].key,"new"});
                while (reply.awaiting_reply)
                    r.advance();
                check_ring(reply.output=="+OK\r\n");
                db.checkpoint();
                while (db.copying() || r.reclaiming())
                    r.advance();
                r.shutdown();
                done = true;
            } catch (const Loss&) {
                if (!r.reclaim_commits)
                    check_ring(!db.ring_stats.repack_splits && !db.ring_stats.repack_shrunk_pages &&
                               !db.ring_stats.packed_pages_saved);
            }
            media.remaining = -1;
            media.cache = media.stable;
            media.configure_cache(0);
            Engine reopened(media,32,false,ring);
            check_ring(reopened.size()==records.size() && !reopened.get("temporary",0));
            const bool ack = reply.output=="+OK\r\n";
            for (size_t i=0; i<records.size(); ++i) {
                auto record = reopened.get(records[i].key,0);
                check_ring(record && (i==1 ? record->value=="new" || (!ack && record->value==records[i].value)
                                            : record->value==records[i].value));
            }
            if (done)
                break;
            ++cuts;
            after += ack;
        }
    }
    check_ring(after && after<cuts);
    std::cout << cuts << " record packing cuts, " << after << " after ACK, combined=" << combined
              << " fua=" << fua << std::endl;
}

static void packed_reserve() {
    Media media;
    media.blocks = 32;
    Engine db(media, 32, true, ring);
    db.enable_reclaim_packing();
    for (size_t i = 0; i < 24; ++i) {
        db.put({std::to_string(i), "live"});
        db.commit();
    }
    // The tombstone uses the last available foreground page. Holding
    // the first survivor must count as an entire page against the reserve.
    db.put({"3", "", 0, true});
    db.commit();
    check_ring(db.pages() == 25);
    // The fourth slice can also scan key 4 because key 3 is stale.
    for (size_t scanned : {1, 2, 3, 5}) {
        db.maintain(0, 4);
        check_ring(db.ring_stats.scanned == scanned && !db.ring_stats.packed_pages_saved);
        Engine reopened(media, 32, false, ring);
        check_ring(reopened.size() == 23 && !reopened.get("3", 0));
    }
    db.maintain(0, 4);
    check_ring(db.ring_stats.scanned == 9 && db.ring_stats.packed_pages_saved == 3);
    check_ring(db.pages() == 21);
    Engine opened(media, 32, false, ring);
    for (size_t i = 0; i < 24; ++i)
        if (i != 3)
            check_ring(opened.get(std::to_string(i), 0)->value == "live");
}

static void ring_replay(bool pack = false) {
    Media media;
    media.configure_cache(24);
    Engine db(media, 4, true, ring);
    if (pack)
        db.enable_reclaim_packing();
    // Equal fingerprints and home slots. Only an exact address identifies
    // the still-live member, even if a packed sibling has been superseded.
    std::string first = "88274", other = "45500", key(256, '\0');
    db.batch({{first, "old"}, {other, "safe"}, {"ttl", "gone", 8}, {first, "current"}});
    db.commit();
    check_ring(db.ring_extents() == 1); // four packed records
    db.checkpoint();
    db.maintain(10, 4);
    check_ring(!db.get("ttl", 0) && db.expired == 1 && db.size() == 2);
    for (size_t i = 0; i <= 8192; ++i) {
        std::string value(i, char(i));
        db.batch({{"x", "old"}, {key, value}, {"x", "", 0, true}});
        db.commit();
        if (i % 71 == 0)
            db.checkpoint();
        db.maintain(10, 4);
        auto plan = db.plan_get(key);
        check_ring(plan && plan->block + plan->pages <= media.blocks);
        auto values = db.multi_get({first, other, key, key, "x", "ttl"}, 10);
        check_ring(values[0] && values[0]->value == "current" && values[1] &&
                   values[1]->value == "safe" && values[2] && values[2]->value == value &&
                   values[3] && values[3]->value == value && !values[4] && !values[5]);
        if (i % 31 == 0 || i == 8192) {
            media.configure_cache(24);
            Engine reopened(media, 4, false, ring);
            check_ring(reopened.ring_extents() == db.ring_extents());
            check_ring(reopened.size() == 3 && reopened.pages() == db.pages() &&
                       reopened.get(key, 0)->value == value &&
                       reopened.get(first, 0)->value == "current" &&
                       reopened.get(other, 0)->value == "safe");
        }
    }
    // A three-page record preceded by a partial page can drain the last
    // page exactly. Force unaligned standalone writes as a separate case.
    for (size_t i = 0; i < 120; ++i) {
        db.put({key, std::string(8192, char(i))});
        db.commit();
        db.maintain(10, 4);
        Engine reopened(media, 4, false, ring);
        check_ring(reopened.ring_extents() == db.ring_extents());
        check_ring(reopened.get(key, 0)->value == std::string(8192, char(i)));
    }
    check_ring(db.ring_stats.wraps > 100 && db.ring_stats.skipped_pages &&
               db.ring_stats.released_padding + db.gap_pages() == db.ring_stats.skipped_pages);
    std::cout << (pack ? "packing enabled, " : "") << "8193 ring value sizes, " << db.ring_stats.wraps << " wraps passed\n";
}

static void ring_full() {
    Media media;
    media.blocks = 32;
    Engine db(media, 32, true, ring);
    for (size_t i = 0; i < 24; ++i) {
        db.put({std::to_string(i), "live"});
        db.commit();
    }
    auto drain = [&] {
        for (size_t i = 0; db.copying() || db.needs_cleaning(); ++i) {
            check_ring(i < 32);
            auto before = db.ring_stats.scanned;
            db.maintain(0, 1000);
            check_ring(db.ring_stats.scanned - before <= 4);
            Engine reopened(media, 32, false, ring);
            check_ring(reopened.size() == db.size());
        }
    };
    drain();
    check_ring(db.pages() == 24);
    try {
        db.batch({{"0", "", 0, true}, {"1", "changed"}});
        check_ring(false);
    } catch (const Full&) {
    }
    check_ring(db.get("0", 0) && db.get("1", 0)->value == "live");
    db.put({"0", "", 0, true});
    db.commit();
    drain();
    check_ring(db.pages() == 23 && !db.get("0", 0));
    db.put({"new", "value"});
    db.commit();
    Engine reopened(media, 32, false, ring);
    check_ring(reopened.size() == 24 && reopened.get("new", 0)->value == "value");
}

static void ring_overwrite_behind_head() {
    Media media;
    media.blocks = 32;
    Engine db(media, 8, true, ring);
    for (size_t i = 0; i < 7; ++i) {
        db.put({std::to_string(i), std::string(8192, 'v')});
        db.commit();
    }
    // Move key zero behind the scan cursor. Its replacement consumes
    // the last available three pages. No subsequent SET can wake the
    // cleaner until it sweeps the obsolete copy from the previous lap.
    db.maintain(0, 1);
    check_ring(db.copying() && db.pages() == 21);
    db.put({"0", std::string(8192, 'a')});
    db.commit();
    try {
        db.put({"1", std::string(8192, 'b')});
        check_ring(false);
    } catch (const Full&) {
    }
    for (size_t i = 0; db.copying() || db.needs_cleaning(); ++i) {
        check_ring(i < 20); // A log with only live data must eventually rest.
        db.maintain(0, 1);
    }
    check_ring(db.pages() == 21);
    db.put({"1", std::string(8192, 'b')});
    db.commit();
    Engine reopened(media, 8, false, ring);
    check_ring(reopened.size() == 7 && reopened.get("0", 0)->value == std::string(8192, 'a') &&
               reopened.get("1", 0)->value == std::string(8192, 'b'));
}

static void ring_slice_reserve() {
    Media media;
    media.blocks = 1024;
    media.cache.resize(media.blocks * page);
    media.stable.resize(media.blocks * page);
    Engine db(media, 400, true, ring);
    auto value = std::string(8192, 'v');
    for (size_t i = 0; i < 335; ++i)
        db.put({std::to_string(i), value});
    db.commit();
    // Of the 17 unused pages, keep two for wrap, twelve for relocation
    // and one for a deletion. A failed batch must not change its first key.
    try {
        db.batch({{"0", "small"}, {"1", value}});
        check_ring(false);
    } catch (const Full&) {
    }
    check_ring(db.get("0", 0)->value == value);
    db.put({"last", std::string(4096, 'z')});
    db.commit();
    try {
        db.put({"new", "denied"});
        check_ring(false);
    } catch (const Full&) {
    }
    db.put({"300", "", 0, true});
    db.commit();
    db.maintain(0, 4);
    check_ring(db.ring_stats.scanned == 4 && db.ring_stats.relocated == 12);
    Engine reopened(media, 400, false, ring);
    check_ring(reopened.size() == 335 && !reopened.get("300", 0) && !reopened.get("new", 0) &&
               reopened.get("0", 0)->value == value && reopened.get("last", 0)->value.size() == 4096);
}

static void ring_start() {
    Media media;
    Engine db(media, 32, true, ring);
    for (size_t pct : {0, 74, 96, 100}) {
        try {
            db.ring_start(pct);
            check_ring(false);
        } catch (const std::invalid_argument&) {
        }
    }
    db.ring_start(94);
    // 62 data pages less five emergency pages. 94% starts at 54.
    for (size_t i = 0; i < 18; ++i) {
        check_ring(!db.needs_cleaning());
        db.put({"key", std::string(8192, char(i))});
        db.commit();
    }
    check_ring(db.needs_cleaning());
    db.maintain(0, 4);
    check_ring(db.pages() == 42 && !db.copying() && !db.needs_cleaning());
    Engine reopened(media, 32, false, ring);
    check_ring(reopened.get("key", 0)->value == std::string(8192, char(17)));
    reopened.put({"key", std::string(8192, 'v')});
    reopened.commit();
    check_ring(reopened.needs_cleaning()); // Reopen uses the default 75%.
    Media tiny;
    tiny.blocks = 32;
    Engine small(tiny, 32, true, ring);
    small.ring_start(95);
    for (size_t i = 0; i < 22; ++i) {
        small.put({"key", "value"});
        small.commit();
    }
    check_ring(small.needs_cleaning());
}

static void ring_format() {
    Media bank, circular;
    Engine original(bank, 8, true);
    Engine db(circular, 8, true, ring);
    db.put({"key", "committed"});
    db.commit();
    auto reject = [](Media media, Engine::Format format) {
        auto before = media.stable;
        try {
            Engine wrong(media, 8, true, format);
        } catch (const std::runtime_error&) {
            check_ring(before == media.stable);
            return;
        }
        check_ring(false);
    };
    reject(circular, Engine::Format::banks);
    reject(bank, ring);
    auto mixed = circular;
    mixed.stable.replace(page, page, bank.stable, page, page);
    mixed.cache = mixed.stable;
    reject(mixed, ring);
    reject(mixed, Engine::Format::banks);
    for (size_t off : {16, 24, 64}) {
        auto bad = circular;
        bad.stable[off] = char(255);
        auto crc = crc32c::compute(View(bad.stable).substr(0, page - 4));
        for (size_t j = 0; j < 4; ++j)
            bad.stable[page - 4 + j] = char(crc >> (8 * j));
        bad.cache = bad.stable;
        reject(bad, ring);
    }
    circular.stable[2 * page + 16] ^= 1;
    circular.cache = circular.stable;
    reject(circular, ring);
    Media slice;
    slice.slice = NamespaceSlice{128, 2, 1};
    Engine::preflight_slice(slice, true, ring);
    Engine empty(slice, 8, true, ring);
    Engine::preflight_slice(slice, false, ring);
    reject(slice, Engine::Format::banks);
    slice.slice->owner = 0;
    reject(slice, ring);
}

// With 62 pages, the SET needs one page more than is available.
// With 64 pages it fits, but it arrives during an unproductive slice.
// With 65 pages the fixed two-page hint does not fire. After the
// first three extents, 45 source pages need a scaled hint of three.
// Only the fifth extent is stale in all three cases.
static void batch_pressure_cuts(bool fua) {
    CopyMedia base;
    Engine seed(base, 20, true, ring);
    const std::string old(8192, 'o'), latest(8192, 'v'), next(8192, 'n');
    Args batch{"MSET"};
    for (int i = 0; i < 12; ++i)
        seed.put({std::to_string(i), old});
    for (int i = 0; i < 6; ++i) {
        seed.put({std::to_string(i), latest});
        batch.push_back(std::to_string(i+6));
        batch.push_back(next);
    }
    seed.commit();
    size_t traces = 0, acks = 0;
    for (size_t tear : {0, 1, 16, 64, 512, 4092, 4095, 4096, 8192, 12288, 12289, 24576, 36864, 49151, 49152}) {
        for (int boundary = 0; ; ++boundary) {
            check_ring(boundary < 120);
            CopyMedia media;
            media.cache = media.stable = base.stable;
            media.force_descriptor = fua;
            media.paused = false;
            ReplyTarget writer;
            bool done = false;
            try {
                Engine db(media, 20, false, ring);
                Reactor r(media, db, nullptr, "durable", 10, 2, true, true, {}, true,
                          SetGroup{8, false, true}, true, false, false, false, true, true, true);
                media.remaining = boundary;
                media.tear = tear;
                testing::send(r, writer, batch);
                for (int i = 0; i < 512 && (writer.awaiting_reply || r.reclaim_commits < 3); ++i)
                    r.advance();
                check_ring(writer.output == "+OK\r\n");
                check_ring(r.reclaim_extra_slices == 1 && r.mset_commits == 1);
                // Two slices before ACK reclaim six old records and one
                // after ACK frees four more. 42 data pages remain.
                check_ring(r.reclaim_commits == 3 && db.pages() - db.gap_pages() == 42);
                check_ring(!db.copying() && !db.needs_cleaning());
                r.shutdown();
                done = true;
            } catch (const Loss&) {
            }
            media.remaining = -1;
            media.cache = media.stable;
            Engine reopened(media, 20, false, ring);
            const bool ack = writer.output == "+OK\r\n";
            auto first = reopened.get("6", 0);
            check_ring(first && (first->value == next || (!ack && first->value == old)));
            for (int i = 0; i < 12; ++i) {
                auto entry = reopened.get(std::to_string(i), 0);
                check_ring(entry && entry->value == (i < 6 ? latest : first->value));
            }
            if (done)
                break;
            ++traces;
            acks += ack;
        }
    }
    check_ring(acks && traces > acks);
    std::cout << traces << " MSET pressure cuts, " << acks << " after ACK passed fua=" << fua << '\n';
}

static void reclaim_pressure_cuts(bool early, bool coalesce = false, bool scaled = false) {
    CopyMedia base;
    if (early) {
        base.blocks += scaled ? 3 : 2;
        base.stable.resize(base.blocks * page);
        base.cache = base.stable;
    }
    Engine seed(base, 20, true, ring);
    const std::string old(8192, 'o'), next(8192, 'n'), latest(8192, 'v');
    for (size_t i = 0; i < 17; ++i)
        seed.put({std::to_string(i), old});
    seed.put({"4", latest});
    seed.commit();
    size_t traces = 0, acks = 0;
    for (size_t tear : {0, 1, 16, 64, 512, 4092, 4095, 4096, 8192, 12288,
                        12289, 24576, 36864, 49151, 49152}) {
        if (!coalesce && tear > 12288)
            continue;
        for (int boundary = 0; ; ++boundary) {
            check_ring(boundary < 100);
            CopyMedia media;
            media.blocks = base.blocks;
            media.cache = media.stable = base.stable;
            media.paused = false;
            ReplyTarget writer;
            bool done = false;
            try {
                Engine db(media, 20, false, ring);
                Reactor r(media, db, nullptr, "durable", 10, 2, true, true, {}, true,
                          1, true, false, false, false, true, coalesce);
                if (scaled)
                    r.enable_scaled_reclaim();
                Args set{"SET", "0", next};
                media.remaining = boundary;
                media.tear = tear;
                if (early) {
                    r.advance();
                    check_ring(r.reclaiming());
                }
                check_ring(r.dispatch(writer, set, false, false) && writer.awaiting_reply);
                while (writer.awaiting_reply)
                    r.advance();
                const size_t extra = scaled ? 1 : 2;
                check_ring(r.reclaim_extra_slices == extra && writer.output == "+OK\r\n");
                check_ring(r.reclaim_early_slices == (early ? extra : 0));
                check_ring(r.reclaim_scaled_slices == (scaled ? 1 : 0));
                // Reuse a retired location after acknowledging the new value.
                while (r.reclaim_commits < 4)
                    r.advance();
                r.shutdown();
                done = true;
            } catch (const Loss&) {
            }
            media.remaining = -1;
            media.cache = media.stable;
            Engine reopened(media, 20, false, ring);
            auto first = reopened.get("0", 0);
            bool ack = writer.output == "+OK\r\n";
            check_ring(first && (first->value == next || (!ack && first->value == old)));
            for (size_t i = 1; i < 17; ++i) {
                auto witness = reopened.get(std::to_string(i), 0);
                check_ring(witness && witness->value == (i == 4 ? latest : old));
            }
            if (done)
                break;
            ++traces;
            acks += ack;
        }
    }
    check_ring(acks > 0 && traces > acks);
    std::cout << (scaled ? "scaled " : "") << (coalesce ? "combined " : "")
              << (early ? "early " : "") << traces
              << " reclamation pressure cuts, " << acks << " after ACK passed\n";
}

static void yield_reclaim_cuts(bool grouped) {
    // All three SETs are admitted before the first ACK. SET 2 takes
    // the cleaner's turn. SET 3 either joins it or waits for retirement.
    constexpr auto ring = Engine::Format::ring;
    CopyMedia base;
    base.blocks = 100;
    base.stable.resize(base.blocks * page);
    base.cache = base.stable;
    Engine seed(base, 32, true, ring);
    const std::string old(8192, 'o'), next(8192, 'n');
    for (size_t i = 0; i < 23; ++i)
        seed.put({std::to_string(i), old});
    seed.commit();
    size_t traces = 0, acknowledged = 0, granted = 0;
    for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12288, 24576, 36864, 49151, 49152}) {
        for (int boundary = 0;; ++boundary) {
            check_ring(boundary < 64);
            CopyMedia media;
            media.blocks = base.blocks;
            media.cache = media.stable = base.stable;
            media.paused = false;
            ReplyTarget replies[3];
            bool done = false;
            try {
                Engine db(media, 32, false, ring);
                testing::VirtualClock::State time;
                BasicReactor<testing::VirtualClock> r(media, db, nullptr, "durable", 10, 2, true,
                                                       true, {time}, true, grouped ? 2 : 1, true,
                                                       false, false, false, true, true, grouped);
                r.enable_yield_reclaim();
                media.remaining = boundary;
                media.tear = tear;
                for (int i = 0; i < 3; ++i) {
                    Args set{"SET", std::to_string(22 - i), next};
                    check_ring(r.dispatch(replies[i], set, false, false));
                }
                for (int i = 0; i < 128 && !r.reclaim_commits; ++i)
                    r.advance();
                check_ring(r.reclaim_commits == 1 && r.reclaim_yields == 1 && r.joined_sets == grouped);
                check_ring(replies[0].output == "+OK\r\n" && replies[1].output == "+OK\r\n" &&
                           replies[2].output == (grouped ? "+OK\r\n" : ""));
                r.shutdown();
                check_ring(replies[2].output == "+OK\r\n" && r.commits == (grouped ? 2u : 3u));
                done = true;
            } catch (const Loss&) {
            }
            media.remaining = -1;
            media.cache = media.stable;
            Engine reopened(media, 32, false, ring);
            check_ring(reopened.size() == 23);
            bool updated[3]{}, ack[3]{};
            for (int i = 0; i < 23; ++i) {
                auto record = reopened.get(std::to_string(22 - i), 0);
                if (i >= 3) {
                    check_ring(record && record->value == old);
                    continue;
                }
                ack[i] = replies[i].output == "+OK\r\n";
                updated[i] = record && record->value == next;
                check_ring(updated[i] || (!ack[i] && record && record->value == old));
            }
            // A whole group can survive before its response. A later
            // group cannot appear before the prior reply was released.
            check_ring(!updated[1] || ack[0]);
            check_ring(grouped ? (updated[1] == updated[2] && ack[1] == ack[2])
                               : (!updated[2] || ack[1]));
            if (done)
                break;
            ++traces;
            acknowledged += ack[0];
            granted += ack[1];
        }
    }
    check_ring(granted && granted < acknowledged && acknowledged < traces);
    std::cout << (grouped ? "grouped " : "") << traces << " yield cuts, " << acknowledged
              << " after first ACK, " << granted << " after priority ACK passed\n";
}

enum class PageCase { small, spill, packed, window };

static void page_reclaim_cuts(PageCase layout, bool merged, bool fua) {
    // The replacement is page 43, crossing the 75% trigger. The first
    // publication writes twelve adjacent one-page extents, or stops at
    // ten when only two pages of the next three-page extent were read.
    // The second publication wraps and skips the superseded copy of 18.
    constexpr auto ring = Engine::Format::ring;
    CopyMedia base;
    const bool spill = layout == PageCase::spill, packed = layout == PageCase::packed;
    const bool window = layout == PageCase::window;
    const size_t count = spill ? 40 : 42;
    auto value = [&](size_t i) {
        // With two-byte keys and a 20-byte header, 12 leaves exactly
        // 404 bytes free. Lift 13 into that space to shrink the next
        // extent from three to two pages. Then merge 16, 17 and 19.
        constexpr size_t sizes[] = {3692, 404, 404, 7788, 522, 522};
        // The second window can pair each long record with a short
        // one, saving one more page than consecutive packing at wrap.
        if (window && i >= 12 && i < 16)
            return std::string((i < 14 ? 2600 : 1496) - 22, char(i));
        const auto n = packed && i >= 12 && i < 18 ? sizes[i - 12] - 22 :
                       spill && i == 10 ? 8192 : 3000;
        return std::string(n, char(i));
    };
    const std::string next(3000, 'x');
    Engine seed(base, 64, true, ring);
    for (size_t i = 0; i < count; ++i) {
        if (packed && i == 13) {
            std::vector<Record> group{{"13", value(13)}, {"14", value(14)}, {"15", value(15)}};
            seed.batch(group);
            i += 2;
        } else
            seed.put({std::to_string(i), value(i)});
        seed.commit();
    }
    check_ring(seed.pages() == 42 && seed.ring_extents() == count - (packed ? 2 : 0) &&
               !seed.needs_cleaning());
    size_t traces = 0, acknowledged = 0;
    for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12288, 24576, 36864, 40960, 49151, 49152}) {
        for (int boundary = 0;; ++boundary) {
            check_ring(boundary < 64);
            CopyMedia media;
            media.cache = media.stable = base.stable;
            media.paused = false;
            media.force_descriptor = fua;
            ReplyTarget reply;
            bool done = false;
            try {
                Engine db(media, 64, false, ring, {}, Engine::RingIndex::word);
                if (packed || window)
                    db.enable_reclaim_packing(true, false, window);
                testing::VirtualClock::State time;
                BasicReactor<testing::VirtualClock> r(media, db, nullptr, "durable", 10, 2, true,
                                                       true, {time}, true, 1, true, false, false,
                                                       false, true, true);
                r.enable_reclaim_by_page();
                r.enable_reclaim_reuse();
                if (merged)
                    r.enable_coalesced_reclaim_reads();
                media.remaining = boundary;
                media.tear = tear;
                Args set{"SET", "18", next};
                check_ring(r.dispatch(reply, set, false, false));
                for (int i = 0; i < 128 && r.reclaim_commits < 2; ++i)
                    r.advance();
                check_ring(r.reclaim_commits == 2 && r.page_extended_commits == 2 && r.reclaim_writes == 3);
                check_ring(r.reclaim_read_pages == (spill ? 22u : 24u) &&
                           db.checkpoints.retired_pages == r.reclaim_read_pages &&
                           r.reclaim_reused_pages == (spill ? 2u : 0u) &&
                           r.page_extra_extents == (spill ? 12u : packed ? 14u : 16u));
                if (packed)
                    check_ring(db.ring_stats.repack_splits == 1 && db.ring_stats.repack_shrunk_pages == 1 &&
                               db.ring_stats.packed_pages_saved == 3 && db.ring_stats.relocated == 20);
                if (window)
                    check_ring(db.ring_stats.window_pages_saved == 1 && db.ring_stats.repacked_windows == 1 &&
                               db.ring_stats.packed_pages_saved == 2 && db.ring_stats.relocated == 21);
                check_ring(reply.output == "+OK\r\n" && db.ring_stats.wraps == 1);
                r.shutdown();
                done = true;
            } catch (const Loss&) {}
            media.remaining = -1;
            media.cache = media.stable;
            Engine reopened(media, 64, false, ring);
            const bool ack = reply.output == "+OK\r\n";
            check_ring(reopened.size() == count && (!ack || reopened.epoch() > seed.epoch()));
            for (size_t i = 0; i < count; ++i) {
                auto record = reopened.get(std::to_string(i), 0);
                check_ring(record && (i == 18 ? record->value == next || (!ack && record->value == value(i))
                                              : record->value == value(i)));
            }
            if (done)
                break;
            ++traces;
            acknowledged += ack;
        }
    }
    check_ring(acknowledged && acknowledged < traces);
    std::cout << traces << (window ? " repacked window cuts, " : " page-limited cuts, ")
              << acknowledged << " after ACK passed spill="
              << spill << " packed=" << packed << " merged=" << merged << " fua=" << fua << '\n';
}

static void wide_reclaim_cuts(bool merged, bool reuse, bool fua) {
    // The acknowledged replacement crosses 75%. The first slice emits
    // four then three extents. Only five pages remain to the physical end,
    // so the second emits one, skips two pages, then emits four and two.
    constexpr auto ring = Engine::Format::ring;
    CopyMedia base;
    base.blocks = 100;
    base.stable.resize(base.blocks * page);
    base.cache = base.stable;
    Engine seed(base, 32, true, ring);
    const std::string old(8192, 'o'), next(8192, 'n');
    // Keep occupancy constant while moving two pages into the second
    // window. Its first record now straddles the retained/read boundary.
    const std::string small("small"), extra(4096, 'x');
    if (reuse) {
        seed.put({"0", small});
        seed.commit();
    }
    for (size_t i = reuse; i < 23; ++i)
        seed.put({std::to_string(i), old});
    seed.commit();
    if (reuse) {
        seed.put({"extra", extra});
        seed.commit();
    }
    size_t traces = 0, acknowledged = 0;
    for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12288, 24576, 36864, 49151, 49152}) {
        for (int boundary = 0;; ++boundary) {
            check_ring(boundary < 64);
            CopyMedia media;
            media.blocks = base.blocks;
            media.cache = media.stable = base.stable;
            media.paused = false;
            media.force_descriptor = fua;
            ReplyTarget reply;
            bool done = false;
            try {
                Engine db(media, 32, false, ring);
                testing::VirtualClock::State time;
                BasicReactor<testing::VirtualClock> r(media, db, nullptr, "durable", 10, 2, true,
                                                       true, {time}, true, 1, true, false, false,
                                                       false, true, true);
                r.enable_wide_reclaim();
                if (reuse)
                    r.enable_reclaim_reuse();
                if (merged)
                    r.enable_coalesced_reclaim_reads();
                media.remaining = boundary;
                media.tear = tear;
                Args set{"SET", "22", next};
                check_ring(r.dispatch(reply, set, false, false));
                for (int i = 0; i < 128 && r.reclaim_commits < 2; ++i)
                    r.advance();
                check_ring(r.reclaim_commits == 2 && r.wide_commits == 2 && r.reclaim_writes == 5);
                check_ring(r.reclaim_reused_pages == (reuse ? 2u : 0u));
                check_ring(r.reclaim_read_pages == (reuse ? 40u : 42u));
                check_ring(reply.output == "+OK\r\n" && db.ring_stats.wraps == 1);
                r.shutdown();
                done = true;
            } catch (const Loss&) {
            }
            media.remaining = -1;
            media.cache = media.stable;
            Engine reopened(media, 32, false, ring);
            check_ring(reopened.size() == (reuse ? 24u : 23u));
            if (reuse) {
                check_ring(reopened.get("0", 0)->value == small);
                check_ring(reopened.get("extra", 0)->value == extra);
            }
            const bool ack = reply.output == "+OK\r\n";
            for (size_t i = reuse; i < 23; ++i) {
                auto record = reopened.get(std::to_string(i), 0);
                check_ring(record && (i == 22 ? record->value == next || (!ack && record->value == old)
                                             : record->value == old));
            }
            if (done)
                break;
            ++traces;
            acknowledged += ack;
        }
    }
    check_ring(acknowledged && acknowledged < traces);
    std::cout << (reuse ? "reuse " : "") << (merged ? "merged " : "") << traces << " wide cuts, " << acknowledged
              << " after ACK passed fua=" << fua << '\n';
}

// One generation must recover either the pre-cleanup state or all of
// the new extents, including a SET whose previous bytes might be retired.
enum class CleanupLayout { separate, merged, split };
static void joined_cleanup_cuts(bool inside, bool fua, int shift, CleanupLayout layout) {
    const bool pack = layout != CleanupLayout::separate, split = layout == CleanupLayout::split;
    const std::string old(8192, 'o'), small(128, 's'), next(pack ? 128 : 8192, 'n');
    // The short SET can share the first live extent unless the tail
    // has just two pages left (shift 5). There it must seal in place.
    const bool shared = pack && shift != 5;
    const bool wrap = shift == 5 || shift == 4 || (shift == 2 && !(shared && inside));
    const size_t gap = wrap ? (pack && shift == 5 ? 1 : 2) : 0;
    const int count = split ? 34 : 15, capacity = split ? 40 : 32;
    auto name = [&](int i) { return split ? std::string(256, char(i)) : std::to_string(i); };
    auto prior = [&](int i) -> const std::string& { return split && i < 20 ? small : old; };
    const auto key = name(inside ? 0 : split ? 33 : 12);
    CopyMedia base;
    Engine seed(base, capacity, true, ring);
    // Move the head without consuming more data pages. The new layout
    // always begins with keys 0..3. Wrap in relocation (2), in the SET
    // itself (5), or consume a pre-existing gap at the source (18).
    auto id = [&](int i) { return name((i + count - shift % count) % count); };
    for (int i = 0; i < count; ++i) {
        seed.put({id(i), prior(i)});
        // Four short groups of 6, 6, 6 and 2. Overwriting a source
        // leaves 20 records including the SET. Otherwise 21 survive.
        if (split && (i == 5 || i == 11 || i == 17 || i == 19))
            seed.commit();
    }
    seed.commit();
    for (int i = 0; i < shift; ++i) {
        seed.put({id(i), old});
        seed.commit();
        seed.maintain(0, 1);
    }
    check_ring(seed.gap_pages() == (shift == 18 ? 2 : 0));
    check_ring(seed.pages() - seed.gap_pages() == (split ? 46u : 45u));
    size_t traces = 0, acks = 0, controls = 0;
    const std::array<size_t, 15> runs{0, 1, 16, 512, 4092, 4095, 4096, 8192, 12287, 12288,
                                      12289, 24576, 36864, 49151, 49152};
    const std::array<size_t, 15> records{0, 1, 16, 403, 404, 405, 512, 4039, 4040, 4095,
                                         4096, 4097, 8191, 8192, 12288};
    for (size_t tear : split ? records : runs) {
        for (int boundary = 0;; ++boundary) {
            check_ring(boundary < 64);
            CopyMedia media;
            media.cache = media.stable = base.stable;
            media.paused = false;
            media.force_descriptor = fua;
            ReplyTarget writer, dependent;
            bool done = false;
            try {
                Engine db(media, capacity, false, ring, {}, Engine::RingIndex::dense);
                if (pack)
                    db.enable_reclaim_packing(true, true);
                testing::VirtualClock::State time{1, 1000};
                BasicReactor<testing::VirtualClock> r(media, db, nullptr, "durable", 10, 2, true,
                    true, {time}, true, 1, true, false, true, false, true, true);
                r.enable_join_reclaim_set();
                media.remaining = boundary;
                media.tear = tear;
                r.advance();
                testing::send(r, writer, {"SET", key, next});
                testing::send(r, dependent, {"GET", key});
                for (int turn = 0; turn < 64 && writer.awaiting_reply; ++turn) {
                    check_ring(dependent.output.empty());
                    r.advance();
                }
                check_ring(writer.output == "+OK\r\n" && !r.commits && r.reclaim_sets == 1 &&
                           r.reclaim_commits == 1 && db.epoch() == seed.epoch()+1);
                const auto moved = split ? (inside ? 1u : 2u) : (inside ? 9u : 12u) - shared;
                check_ring(db.ring_stats.wraps == wrap && db.ring_stats.relocated == moved);
                check_ring(db.ring_stats.packed_sets == shared);
                check_ring(db.ring_stats.packed_pages_saved == (split ? 4 - moved : shared));
                check_ring(db.ring_stats.repack_splits == (split ? moved : 0));
                done = true;
            } catch (const Loss&) {
                check_ring(writer.output.empty() || writer.output == "+OK\r\n");
            }
            const bool ack = !writer.output.empty();
            Media cold;
            cold.cache = cold.stable = media.stable;
            Engine reopened(cold, capacity, false, ring);
            const bool published = reopened.epoch() == seed.epoch()+1;
            check_ring(reopened.gap_pages() == (published ? gap : seed.gap_pages()));
            check_ring(reopened.size() == size_t(count) && (published || reopened.epoch() == seed.epoch()));
            check_ring(!ack || published);
            for (int i = 0; i < count; ++i) {
                auto k = name(i);
                auto value = reopened.get(k, 0);
                check_ring(value && value->value == (k == key && published ? next : prior(i)));
            }
            ++traces;
            acks += ack;
            controls += done;
            if (done)
                break;
        }
    }
    check_ring(controls == runs.size() && acks > controls);
    std::cout << traces - controls << (split ? " split" : pack ? " packed" : "")
              << " cleanup SET cuts (" << acks - controls << " after ACK, " << controls
              << " controls, inside=" << inside << ", FUA=" << fua << ", shift=" << shift
              << ") passed" << std::endl;
}

// Lose power at every read submission, completion poll, write and flush
// from source selection through the queued SET's acknowledgment. Recover
// with neither the prior cache nor the in-flight verification buffer.
static void reclaim_probe_cuts(bool slow, bool coalesce) {
    const std::string old(8192, 'o'), next(8192, 'n'), key(256, '\0');
    CopyMedia base;
    Engine seed(base, 16, true, ring);
    for (auto k : {"a", "b", "c", "d", "other"})
        seed.put({k, old});
    seed.put({key, old});
    seed.commit();
    size_t traces = 0, acks = 0;
    for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12287, 12288, 12289,
                        24576, 36864, 49151, 49152}) {
        if (!coalesce && tear > 12288)
            continue;
        for (int boundary = 0;; ++boundary) {
            check_ring(boundary < 64);
            CopyMedia media;
            media.cache = media.stable = base.stable;
            media.paused = false;
            media.hold_probe = slow;
            ReplyTarget writer;
            bool done = false;
            try {
                Engine db(media, 16, false, ring);
                testing::VirtualClock::State time{1, 1000};
                BasicReactor<testing::VirtualClock> owner(media, db, nullptr, "durable", 10, 2, true,
                    true, {time}, true, 1, true, false, true, false, true, coalesce);
                owner.enable_reclaim_probes();
                db.checkpoint();
                media.remaining = boundary;
                media.tear = tear;
                owner.advance();
                testing::send(owner, writer, {"SET", key, next});
                for (int turn = 0; turn < 64 && writer.awaiting_reply; ++turn) {
                    if (owner.reclaim_commits)
                        media.hold_probe = false;
                    owner.advance();
                }
                check_ring(owner.reclaim_probe_reads == 1 && owner.reclaim_probe_ready == !slow);
                check_ring(owner.commits == 1 && owner.reclaim_commits == 1 && writer.output == "+OK\r\n");
                done = true;
            } catch (const Loss&) {
                // The same turn can ACK and submit the next cleaner read.
                check_ring(writer.output.empty() || writer.output == "+OK\r\n");
            }
            const bool ack = !writer.output.empty();
            Media cold;
            cold.cache = cold.stable = media.stable;
            Engine reopened(cold, 16, false, ring);
            check_ring(reopened.size() == 6);
            for (auto k : {"a", "b", "c", "d", "other"}) {
                auto record = reopened.get(k, 0);
                check_ring(record && record->value == old);
            }
            auto current = reopened.get(key, 0);
            check_ring(current && (current->value == next || (!ack && current->value == old)));
            ++traces;
            acks += ack;
            if (done)
                break;
        }
    }
    std::cout << traces << " reclaim probe traces (" << acks << " ACKs, slow=" << slow
              << ", coalesced=" << coalesce << ") passed" << std::endl;
}

// The first relocation leaves five pages at the end of the device.
// Resume either on the idle timer after one SET or on growth from the
// second SET. Both paths wrap and reuse space retired by the first flush.
static void paced_cuts(bool timer, bool duty = false, size_t idle_ms = 0, bool read_duty = false,
                       bool feedback = false) {
    CopyMedia base;
    Engine seed(base, 16, true, ring);
    const std::string old(8192, 'o'), next(8192, 'n');
    for (size_t i = 0; i < 15; ++i)
        seed.put({std::to_string(i), old});
    seed.commit();
    size_t traces = 0, acks = 0;
    for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12288, 24576, 36864, 49151, 49152}) {
        for (int boundary = 0;; ++boundary) {
            check_ring(boundary < 64);
            CopyMedia media;
            media.cache = media.stable = base.stable;
            media.paused = false;
            // With zero pages freed, feedback needs three full SETs to
            // cross the growth target. Stop one earlier for the timer case.
            const size_t writes = (feedback ? 3u : 2u) - size_t(timer);
            ReplyTarget replies[3];
            bool done = false;
            try {
                Engine db(media, 16, false, ring);
                testing::VirtualClock::State time;
                BasicReactor<testing::VirtualClock> r(media, db, nullptr, "durable", 10, 2, true,
                                                       true, {time}, true, 1, true, false, false,
                                                       false, true, true);
                if (duty)
                    r.set_reclaim_duty(25);
                else
                    r.enable_page_pacing(idle_ms, read_duty ? 50 : 0, feedback);
                media.remaining = boundary;
                media.tear = tear;
                r.advance();
                if (duty)
                    time.steady = 1;
                for (int i = 0; i < 64; ++i)
                    r.advance();
                check_ring(r.reclaim_commits == 1 && r.timeout_ms() == (duty ? 3 : 10));
                if (feedback)
                    check_ring(r.feedback->extended == 1 && r.feedback->outstanding == 24);
                for (size_t i = 0; i < writes; ++i) {
                    Args set{"SET", std::to_string(i), next};
                    check_ring(r.dispatch(replies[i], set, false, false));
                    for (int turn = 0; turn < 64 && replies[i].awaiting_reply; ++turn)
                        r.advance();
                    check_ring(replies[i].output == "+OK\r\n");
                    if (i + 1 < writes || timer)
                        check_ring(r.reclaim_commits == 1 && !r.reclaiming());
                }
                if (timer)
                    time.steady = duty ? 4 : idle_ms ? idle_ms : 10;
                ReplyTarget read;
                if (read_duty) {
                    r.advance();
                    check_ring(r.reclaiming());
                    testing::send(r, read, {"GET", "0"});
                    time.steady += 2;
                }
                for (int i = 0; i < 64 && r.reclaim_commits < 2; ++i)
                    r.advance();
                check_ring(r.reclaim_commits == 2 && db.ring_stats.wraps == 1);
                check_ring(r.reclaim_timer_slices == timer && r.reclaim_growth_slices == !timer);
                if (read_duty) {
                    // The read overlaps relocation after an acknowledged SET.
                    // Interrupt both that relocation and the one after its pause.
                    check_ring(read.output == bulk(next) && r.reclaim_read_pauses == 1);
                    ++time.steady;
                    r.advance();
                    check_ring(!r.reclaiming() && r.timeout_ms() == 1);
                    ++time.steady;
                    for (int i = 0; i < 64 && r.reclaim_commits < 3; ++i)
                        r.advance();
                    check_ring(r.reclaim_commits == 3 && r.reclaim_read_pause_ns == 2000000);
                }
                r.shutdown();
                done = true;
            } catch (const Loss&) {
            }
            media.remaining = -1;
            media.cache = media.stable;
            Engine reopened(media, 16, false, ring);
            check_ring(reopened.size() == 15);
            bool prior = true;
            for (size_t i = 0; i < 15; ++i) {
                auto record = reopened.get(std::to_string(i), 0);
                bool ack = i < writes && replies[i].output == "+OK\r\n";
                bool allowed = prior && i < writes;
                check_ring(record && ((!ack && record->value == old) || (allowed && record->value == next)));
                prior = ack;
            }
            if (done)
                break;
            ++traces;
            acks += replies[0].output == "+OK\r\n";
        }
    }
    check_ring(acks > 0 && traces > acks);
    if (feedback)
        std::cout << "feedback ";
    if (read_duty)
        std::cout << "read duty ";
    if (idle_ms)
        std::cout << "idle " << idle_ms << "ms ";
    std::cout << (duty ? "duty " : timer ? "timer " : "growth ") << traces << " paced cuts, " << acks
              << " after first ACK passed\n";
}

static void expiry_cuts(bool async, bool fua = false) {
    // At the key limit, move the first four TTL records behind the head
    // while still live. The first reactor turn then expires all TTLs
    // together, across one or more tombstone writes. Replace a moved key
    // and publish another cleaner slice before dropping volatile state.
    const size_t count = async ? 8 : 32;
    Media base;
    Engine seed(base, count + 1, true, ring);
    auto key = [](int i) { return std::string(256, char(i)); };
    for (size_t i = 0; i < count; ++i) {
        seed.put({key(i), "old", 1000});
        seed.commit();
    }
    seed.put({"keep", "witness"});
    seed.commit();
    size_t traces = 0, acked = 0;
    for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12288}) {
        for (int boundary = 0;; ++boundary) {
            check_ring(boundary < 64);
            CopyMedia media;
            media.paused = false;
            media.cache = media.stable = base.stable;
            media.force_descriptor = fua;
            ReplyTarget reply;
            bool finished = false, expired = false;
            {
                Engine db(media, count + 1, false, ring);
                db.enable_expiry_budget(count);
                db.checkpoint();
                db.maintain(999, 4);
                check_ring(db.copying() && db.size() == count + 1);
                Reactor r(media, db, nullptr, "durable", 10, async ? 2 : 1, async, async, {},
                          async, 1, async, false, false, false, async, false, false, async);
                media.remaining = boundary;
                media.tear = tear;
                try {
                    r.advance();
                    if (async) {
                        check_ring(r.expiring() && r.copy_inflight() == count);
                        while (r.expiring())
                            r.advance();
                        check_ring(r.expiry_commits == 1);
                    }
                    check_ring(r.expiry_interleaves == 1 && db.expired == count && db.size() == 1);
                    expired = true;
                    Args args{"SET", key(0), "new"};
                    check_ring(r.dispatch(reply, args, false, false));
                    for (int pass = 0; db.cleaned < 2; ++pass) {
                        check_ring(pass < 64);
                        r.advance();
                    }
                    check_ring(reply.output == "+OK\r\n");
                    check_ring(db.cleaned == 2);
                    finished = true;
                } catch (const Loss&) {
                }
            }
            media.cache = media.stable;
            media.remaining = -1;
            Engine reopened(media, count + 1, false, ring);
            auto witness = reopened.get("keep", 0);
            check_ring(witness && witness->value == "witness");
            const auto first = reopened.get(key(0), 0);
            bool updated = first && first->value == "new";
            bool original = reopened.size() == count + 1;
            bool ack = reply.output == "+OK\r\n";
            check_ring(!original || !expired);
            check_ring(!ack || updated);
            check_ring(!updated || expired);
            check_ring(original || reopened.size() == (updated ? 2 : 1));
            for (size_t i = 0; i < count; ++i) {
                auto record = reopened.get(key(i), 0);
                if (original)
                    check_ring(record && record->value == "old" && record->expires == 1000);
                else if (i || !updated)
                    check_ring(!record);
                auto live = reopened.get(key(i), 1000);
                check_ring(!i && updated ? live && live->value == "new" : !live);
            }
            if (finished)
                break;
            ++traces;
            acked += ack;
        }
    }
    check_ring(acked && acked < traces);
    std::cout << (async ? "async " : "") << traces << " expiry publication cuts, " << acked
              << " after ACK passed fua=" << fua << '\n';
}

static void ring_cuts(bool async, bool coalesce = false, bool pack = false,
                      bool combine_reads = false, bool ring_cache = false, bool protect = false) {
    // Roll the log one generation at a time. At each starting offset cut
    // every data write, flush and descriptor during a relocation, an atomic
    // update, then another relocation that can reuse the retired prefix.
    Media base;
    Engine seed(base, 8, true, ring);
    std::string cold(8192, 'c');
    if (pack) {
        for (auto k : {"anchor", "left", "right"}) {
            seed.put({k, k});
            seed.commit();
        }
    }
    seed.put({"dead", "initial"});
    seed.commit();
    seed.batch({{"cold", cold}, {"first", "old"}, {"second", "old"}, {"dead", "old"}});
    seed.commit();
    size_t traces = 0, acks = 0, merged = 0;
    for (size_t i = 0; i < 32; ++i) {
        std::string v(8192, char(i));
        seed.put({"hot", v});
        seed.commit();
        seed.maintain(0, 4);
        for (size_t tear : {0, 1, 16, 64, 512, 4092, 4095, 4096, 8192, 12288,
                            12289, 24576, 36864, 49151, 49152}) {
            if (!coalesce && tear > 12288)
                continue;
            for (int boundary = 0; ; ++boundary) {
                check_ring(boundary < 64);
                CopyMedia media;
                media.cache = media.stable = base.stable;
                media.paused = false;
                Engine db(media, 8, false, ring);
                if (ring_cache)
                    db.configure_ring_cache(16, protect);
                if (pack)
                    db.enable_reclaim_packing();
                media.remaining = boundary;
                media.tear = tear;
                bool ack = false, done = false;
                ReplyTarget writer;
                try {
                    db.checkpoint();
                    if (async) {
                        Reactor owner(media, db, nullptr, "durable", 10, 2, true, true, {}, true,
                                      1, false, false, false, false, true, coalesce);
                        if (combine_reads)
                            owner.enable_coalesced_reclaim_reads();
                        owner.advance();
                        Args set{"MSET", "first", cold, "second", "new", "dead", "new"};
                        check_ring(owner.reclaiming() && owner.dispatch(writer, set, false, false));
                        while (writer.awaiting_reply)
                            owner.advance();
                        check_ring(writer.output == "+OK\r\n");
                        if (!owner.reclaiming())
                            db.checkpoint();
                        while (owner.reclaim_commits < 2)
                            owner.advance();
                        owner.shutdown();
                    } else {
                        db.maintain(0, 4);
                        db.batch({{"first", cold}, {"second", "new"}, {"dead", "", 0, true}});
                        db.commit();
                        ack = true;
                        db.checkpoint();
                        db.maintain(0, 4);
                    }
                    done = true;
                } catch (const Loss&) {
                }
                if (async)
                    ack = writer.output == "+OK\r\n";
                media.remaining = -1;
                media.cache = media.stable;
                Engine r(media, 8, false, ring);
                if (ring_cache)
                    check_ring(!media.cache_hits && !media.cache_misses);
                auto a = r.get("first", 0), b = r.get("second", 0), gone = r.get("dead", 0);
                bool before = a && b && gone && a->value == "old" && b->value == "old" &&
                              gone->value == "old";
                bool after = a && b && a->value == cold && b->value == "new" &&
                             (async ? gone && gone->value == "new" : !gone);
                check_ring((after || (!ack && before)) && r.get("cold", 0)->value == cold &&
                           r.get("hot", 0)->value == v);
                if (pack)
                    for (auto k : {"anchor", "left", "right"})
                        check_ring(r.get(k, 0)->value == k);
                if (done) {
                    merged += db.ring_stats.packed_pages_saved;
                    break;
                }
                ++traces;
                acks += ack;
            }
        }
    }
    check_ring(bool(merged) == pack);
    check_ring(seed.ring_stats.wraps && seed.ring_stats.skipped_pages);
    std::cout << (protect ? "protected " : "") << (ring_cache ? "ring cache " : "")
              << (combine_reads ? "wide reads " : "")
              << (pack ? "packed " : "") << (coalesce ? "combined " : "")
              << (async ? "async " : "") << traces
              << " ring cuts, " << acks << " after ACK passed\n";
}

// The original trigger would already start at 43 pages. With 39
// indexed pages the adjusted one is 48. Cross it with one durable SET,
// then interrupt the reader, relocation, wrap and publication paths.
static void headroom_cuts(bool fua) {
    CopyMedia base;
    const std::string old(8192, 'o'), next(8192, 'n');
    Engine seed(base, 32, true, ring);
    for (int i = 0; i < 13; ++i)
        seed.put({std::to_string(i), old});
    seed.put({"12", old});
    seed.put({"12", old});
    seed.commit();
    check_ring(seed.needs_cleaning() && seed.pages() == 45);
    size_t cuts = 0, acknowledged = 0;
    for (size_t tear : {0, 1, 16, 512, 4092, 4095, 4096, 8192, 12287, 12288, 24576, 36864, 49151, 49152}) {
        for (int boundary = 0;; ++boundary) {
            check_ring(boundary < 192);
            CopyMedia media;
            media.cache = media.stable = base.stable;
            media.paused = false;
            media.force_descriptor = fua;
            ReplyTarget reply;
            bool done = false;
            try {
                Engine db(media, 32, false, ring, {}, Engine::RingIndex::dense, true);
                check_ring(!db.needs_cleaning() && db.indexed_pages() == 39 && db.cleaning_trigger() == 48);
                testing::VirtualClock::State time;
                BasicReactor<testing::VirtualClock> r(media, db, nullptr, "durable", 10, 2, true,
                                                      true, {time}, true, 1, true, false, false,
                                                      false, true, true);
                r.enable_coalesced_reclaim_reads();
                media.tear = tear;
                media.remaining = boundary;
                testing::send(r, reply, {"SET", "12", next});
                for (int i = 0; i < 256 && r.reclaim_commits < 4; ++i)
                    r.advance();
                check_ring(r.reclaim_commits == 4 && db.ring_stats.wraps == 1 &&
                           db.indexed_pages() == 39 && db.pages()-db.gap_pages() == 39 &&
                           !db.copying() && !db.needs_cleaning() && reply.output == "+OK\r\n");
                r.shutdown();
                done = true;
            } catch (const Loss&) {
                check_ring(reply.output.empty() || reply.output == "+OK\r\n");
            }
            const bool ack = !reply.output.empty();
            Media cold;
            cold.cache = cold.stable = media.stable;
            Engine reader(cold, 32, false, ring, {}, Engine::RingIndex::compact, true);
            check_ring(reader.indexed_pages() == 39 && reader.cleaning_trigger() == 48 && reader.size() == 13);
            check_ring(reader.epoch() >= seed.epoch() && reader.epoch() <= seed.epoch()+5);
            const bool published = reader.epoch() != seed.epoch();
            check_ring(!ack || published);
            for (int i = 0; i < 13; ++i) {
                auto value = reader.get(std::to_string(i), 0);
                check_ring(value && value->value == (i == 12 && published ? next : old));
            }
            if (done)
                break;
            ++cuts;
            acknowledged += ack;
        }
    }
    check_ring(acknowledged && acknowledged < cuts);
    std::cout << cuts << " headroom cuts, " << acknowledged << " after ACK passed fua=" << fua << std::endl;
}

int main() {
    batch_pressure_cuts(false);
    batch_pressure_cuts(true);
    prefix_cuts();
    for (bool fua : {false, true})
        publish_during_gets_cuts(true, true, fua, true);
    headroom_cuts(false);
    headroom_cuts(true);
    for (bool inside : {false, true}) {
        for (bool fua : {false, true}) {
            for (int shift : {0, 2, 5, 18})
                joined_cleanup_cuts(inside, fua, shift, CleanupLayout::separate);
            for (int shift : {0, 2, 4, 5, 18})
                joined_cleanup_cuts(inside, fua, shift, CleanupLayout::merged);
            joined_cleanup_cuts(inside, fua, 0, CleanupLayout::split);
        }
    }
    packed_boundary(1000, 4112, true);
    packed_boundary(1001, 4097, false);
    packed_boundary(1000, 4113, false);
    packed_siblings();
    for (bool combined : {false,true})
        for (bool fua : {false,true})
            repack_cuts(combined,fua);
    packed_reserve();
    for (auto layout : {PageCase::small, PageCase::spill, PageCase::packed, PageCase::window})
        for (bool merged : {false, true})
            for (bool fua : {false, true})
                page_reclaim_cuts(layout, merged, fua);
    ring_format();
    ring_full();
    ring_overwrite_behind_head();
    ring_slice_reserve();
    ring_start();
    ring_replay();
    ring_replay(true);
    yield_reclaim_cuts(false);
    yield_reclaim_cuts(true);
    for (bool merged : {false, true})
        for (bool reuse : {false, true})
            for (bool fua : {false, true})
                wide_reclaim_cuts(merged, reuse, fua);
    for (bool slow : {false, true})
        for (bool coalesce : {false, true})
            reclaim_probe_cuts(slow, coalesce);
    paced_cuts(false);
    paced_cuts(true);
    paced_cuts(true, true);
    paced_cuts(false, false, 100);
    paced_cuts(true, false, 100);
    paced_cuts(true, false, 100, true);
    paced_cuts(false, false, 100, false, true);
    paced_cuts(true, false, 100, false, true);
    expiry_cuts(false);
    expiry_cuts(true);
    expiry_cuts(true, true);
    ring_cuts(false);
    ring_cuts(true);
    ring_cuts(true, true);
    ring_cuts(false, false, true);
    ring_cuts(true, false, true);
    ring_cuts(true, true, true);
    ring_cuts(true, true, true, true);
    ring_cuts(true, true, true, true, true);
    ring_cuts(true, true, true, true, true, true);
    reclaim_pressure_cuts(true, true, true);
    reclaim_pressure_cuts(true, false, true);
    reclaim_pressure_cuts(false, true);
    reclaim_pressure_cuts(true, true);
    reclaim_pressure_cuts(false);
    reclaim_pressure_cuts(true);
    copy_cuts(false);
    copy_cuts(true);
    copy_cuts(true, true);
    copy_cuts(true, true, true);
    copy_cuts(true, true, false, false, true);
    copy_cuts(true, true, true, false, true);
    reuse_cuts(false, true, true);
    reuse_cuts(true, true, true);
    step_cuts();
    for (bool combine : {false, true}) {
        grouped_cuts(combine);
        grouped_cuts(combine, true);
        grouped_cuts(combine, true, true);
    }
    full_set_cuts(false);
    full_set_cuts(true);
    using Width = Engine::RingIndex;
    for (auto width : {Width::standard, Width::compact, Width::dense, Width::word})
        for (auto reopen : {Width::standard, Width::compact, Width::dense, Width::word})
            for (bool fua : {false, true})
                multi_set_cuts(width, reopen, fua);
    for (bool fua : {false, true}) {
        multi_set_cuts(Width::word, Width::standard, fua, true);
        multi_set_cuts(Width::standard, Width::word, fua, true);
    }
    copy_cuts(true, false, false, true);
    for (bool repeat : {false, true}) {
        reuse_cuts(false, repeat);
        reuse_cuts(true, repeat);
    }
    reactor_cuts();
    for (bool shared : {false, true})
        for (bool sectors : {false, true})
            for (bool fua : {false, true})
                publish_during_gets_cuts(shared, sectors, fua);
    periodic_cut(false);
    periodic_cut(true);
    Media baseline;
    Engine seed(baseline, 128, true);
    seed.put({"a", "before"});
    seed.put({"b", "before"});
    seed.put({"deleted", "live"});
    seed.commit();
    seed.checkpoint();
    seed.maintain(10, 1000);
    seed.put({"other", "committed"});
    seed.commit();
    size_t traces = 0;
    for (bool copy : {false, true})
        for (size_t tear : {0, 1, 16, 128, 512, 1024, 4092, 4095, 4096, 8192}) {
            for (int boundary = 0; boundary < 32; ++boundary) {
                Media d = baseline;
                Engine db(d, 128);
                d.remaining = boundary;
                d.tear = tear;
                bool acknowledged = false;
                try {
                    if (copy) {
                        db.checkpoint();
                        db.maintain(10, 80);
                    }
                    db.batch(
                        {{"a", std::string(8192, 'A')}, {"b", "after"}, {"deleted", "", 0, true}});
                    if (copy)
                        db.maintain(10, 1000);
                    else
                        db.commit();
                    acknowledged = true;
                } catch (const Loss&) {
                }
                d.cache = d.stable;
                d.remaining = -1;
                Engine r(d, 128);
                auto a = r.get("a", 10), b = r.get("b", 10), gone = r.get("deleted", 10),
                     other = r.get("other", 10);
                bool before = a && b && gone && a->value == "before" && b->value == "before" &&
                              gone->value == "live";
                bool after =
                    a && b && !gone && a->value == std::string(8192, 'A') && b->value == "after";
                if (!other || other->value != "committed" ||
                    !(after || (!acknowledged && before))) {
                    std::cerr << "checkpoint=" << copy << " tear=" << tear
                              << " boundary=" << boundary << std::endl;
                    return 1;
                }
                ++traces;
                if (acknowledged)
                    break;
                if (boundary == 31)
                    return 2;
            }
        }
    std::cout << traces << " publication fault traces passed" << std::endl;
}
