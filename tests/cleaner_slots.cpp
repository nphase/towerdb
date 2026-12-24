// SPDX-License-Identifier: BUSL-1.1
#include "reactor_media.hpp"
#include <iostream>
#include <thread>
#include <vector>

using namespace tower;
using namespace tower::testing;
using namespace std::chrono_literals;

namespace {
void reservation_clock() {
    auto buffer = std::make_unique<OwnerWatch::Buffer>();
    OwnerWatch watch(buffer.get());
    OwnerWatch::Reservation r;
    r.attempt(watch, 1, true, false, false);
    require(!buffer->count);
    r.attempt(watch, 5, false, false, false);
    r.attempt(watch, 7, false, false, false);
    r.attempt(watch, 16, true, false, false);
    r.attempt(watch, 20, false, false, false);
    r.attempt(watch, 250020, true, true, false);
    r.attempt(watch, 260000, true, false, true);
    const auto& e = buffer->entries;
    require(buffer->count == 3 && e[0].kind == 'L' && e[0].start == 5 && e[0].end == 16 &&
            e[0].gap_end == 2 && e[0].gap == 9);
    require(e[1].kind == 'T' && e[1].gap_end == 1 && e[1].gap == 250000);
    require(e[2].kind == 'U' && e[2].start == e[2].end && !e[2].gap_end && !e[2].gap);
}

void limits() {
    auto peers = std::make_shared<CleanerGroup>(250us);
    for (auto delay : {0us, 10001us}) {
        try {
            CleanerGroup invalid(delay);
            require(false);
        } catch (const std::invalid_argument&) {
        }
    }
    {
        CleanerSlot interrupted;
        interrupted.enable(peers);
        require(interrupted.start({}, false));
        try {
            interrupted.start({}, true);
            require(false);
        } catch (const std::logic_error&) {
        }
        require(peers->active == 1);
    }
    require(!peers->active);
    CleanerSlot a, b, c, d;
    for (auto* p : {&a, &b, &c, &d})
        p->enable(peers);
    auto t = std::chrono::steady_clock::time_point{};
    require(a.start(t, false) && b.start(t, false));
    require(!c.start(t, false) && !c.start(t + 249us, false));
    require(d.start(t, true) && d.urgent == 1 && peers->active == 3);
    a.finish();
    require(!c.start(t + 249us, false));
    require(c.start(t + 250us, false) && c.elapsed == 1 && c.deferred == 1);
    c.finish();
    require(!c.start(t + 251us, false));
    b.finish();
    require(c.start(t + 252us, false) && !c.waiting() && c.elapsed == 1);
    require(!a.start(t + 253us, false) && a.start(t + 254us, true));
    require(!a.waiting() && a.deferred == 1 && a.urgent == 1 && a.elapsed == 0);
    a.finish();
    c.finish();
    d.finish();
    require(peers->active == 0);
}

void parallel() {
    auto peers = std::make_shared<CleanerGroup>(250us);
    std::vector<std::jthread> workers;
    for (int i = 0; i < 4; ++i)
        workers.emplace_back([&] {
            CleanerSlot slot;
            slot.enable(peers);
            for (size_t j = 0; j < 10000; ++j)
                if (slot.start({}, false)) {
                    require(peers->active <= 2);
                    slot.finish();
                }
        });
    workers.clear();
    require(peers->active == 0);
}

// A foreground overwrite is acknowledged while the cleaner has no slot.
// Stop at every submission and completion in the first relocation after
// the wait. Check the completed image and prefixes of an in-flight write.
void interrupted(bool release) {
    const std::string value(8192, 'o');
    auto peers = std::make_shared<CleanerGroup>(2000us);
    size_t images = 0;
    for (int cut = 0; cut < 32; ++cut) {
        Media io;
        bool failed = false;
        {
            Engine db(io, 100, true, Engine::Format::ring);
            db.enable_expiry_budget(8);
            for (size_t i = 0; i < 68; ++i)
                db.put({std::to_string(i), value, 0});
            db.commit();
            VirtualClock::State time;
            BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                         true, 1, true, false, false, false, true, false, false, true);
            CleanerSlot a, b;
            a.enable(peers);
            b.enable(peers);
            require(a.start({}, false) && b.start({}, false));
            r.cleaner_slot.enable(peers);
            r.advance();
            ReplyTarget set;
            send(r, set, {"SET", "48", "acknowledged"});
            for (int step = 0; step < 64; ++step)
                r.advance();
            require(set.output == "+OK\r\n" && r.cleaner_slot.waiting() && !io.submitted);
            io.sequence.clear();
            io.fault = cut;
            if (release)
                b.finish();
            else
                time.steady = 2;
            try {
                for (int step = 0; step < 64 && !r.reclaim_commits; ++step)
                    r.advance();
                require(r.reclaim_commits == 1 && io.sequence.starts_with('D') &&
                        io.sequence.ends_with("FWF") && cut == int(2*io.sequence.size()));
            } catch (const Fault&) {
                failed = true;
                require(!r.reclaim_commits && peers->active == (release ? 2u : 3u));
            }
            require(r.cleaner_slot.elapsed == !release && r.cleaner_slot.deferred == 1);
        }
        require(!peers->active);
        auto verify = [&](size_t prefix) {
            ++images;
            Media cold;
            cold.bytes = io.bytes;
            if (prefix)
                cold.bytes.replace(io.slot * page, prefix, io.submitted_bytes, 0, prefix);
            Engine recovered(cold, 100, false, Engine::Format::ring);
            for (size_t i = 0; i < 68; ++i) {
                auto item = recovered.get(std::to_string(i), 0);
                require(item && item->value == (i == 48 ? "acknowledged" : value));
            }
        };
        verify(0);
        if (io.submitted && io.sequence.back() != 'F')
            for (size_t prefix : {size_t{1}, size_t{512}, io.submitted_bytes.size()-1, io.submitted_bytes.size()})
                verify(prefix);
        if (!failed) {
            std::cout << (release ? "release" : "deadline") << " interrupted at " << cut
                      << " boundaries, " << images << " images, " << 68 * images << " key checks\n";
            return;
        }
    }
    require(false);
}

void lifecycle(bool manual, bool release, size_t population = 68) {
    Media io;
    Engine db(io, 100, true, Engine::Format::ring);
    db.enable_expiry_budget(8);
    const std::string value(8192, 'v');
    for (size_t i = 0; i < population; ++i)
        db.put({std::to_string(i), value, 0});
    db.commit();
    if (manual)
        db.checkpoint();
    auto peers = std::make_shared<CleanerGroup>(2000us);
    CleanerSlot a, b;
    a.enable(peers);
    b.enable(peers);
    require(a.start({}, false) && b.start({}, false));
    VirtualClock::State time;
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {time},
                                 true, 1, true, false, false, false, true, false, false, true);
    r.cleaner_slot.enable(peers);
    r.advance();
    bool forced = manual || population > 68;
    if (!forced) {
        require(r.cleaner_slot.waiting() && !r.publishing() && !r.copy_inflight() && !r.timeout_ms());
        ReplyTarget get, set;
        send(r, get, {"GET", "48"});
        send(r, set, {"SET", "48", "changed"});
        for (int i = 0; i < 64; ++i)
            r.advance();
        require(get.output == bulk(value) && set.output == "+OK\r\n");
        time.steady = 1;
        r.advance();
        require(r.cleaner_slot.waiting() && !r.reclaiming() && !r.reclaim_commits);
        if (release)
            b.finish();
        else
            time.steady = 2;
        r.advance();
        require(!r.cleaner_slot.waiting() && r.cleaner_slot.elapsed == !release);
    }
    unsigned other = release ? 1 : 2;
    require(r.cleaner_slot.urgent == forced && r.reclaiming() && peers->active == other + 1);
    for (int i = 0; i < 64 && io.current_stage() != AsyncCommit::Stage::final_flush; ++i)
        r.advance();
    require(io.current_stage() == AsyncCommit::Stage::final_flush && peers->active == other + 1);
    for (int i = 0; !r.reclaim_commits && i < 16; ++i)
        r.advance();
    require(r.reclaim_commits == 1 && !r.reclaiming() && peers->active == other);
    a.finish();
    b.finish();
    r.shutdown();
    require(!peers->active);
    Engine reopened(io, 100, false, Engine::Format::ring);
    for (size_t i = 0; i < population; ++i) {
        auto item = reopened.get(std::to_string(i), 0);
        require(item && item->value == (!forced && i == 48 ? "changed" : value));
    }
}
} // namespace

int main() {
    reservation_clock();
    limits();
    parallel();
    interrupted(true);
    interrupted(false);
    lifecycle(false, true);
    lifecycle(false, false);
    lifecycle(true, false);
    lifecycle(false, false, 80);
}
