#pragma once
#include "resp.hpp"
#include "read_profile.hpp"
#include <array>
#include <algorithm>
#include <chrono>

namespace tower {
// Stable until the connection is removed. A disconnect detaches the reply
// destination, but never returns an in-flight DMA buffer to the free list.
struct ReplyTarget {
    std::string output;
    bool reading = false;
    void append(std::string reply) {
        if (output.empty())
            output = std::move(reply);
        else
            output += reply;
    }
};

class Reactor {
    using Clock = std::chrono::steady_clock;
    using Time = Clock::time_point;
    using Ms = std::chrono::milliseconds;
    struct Slot {
        bool active = false;
        ReplyTarget* target = nullptr;
        bool resp3 = false;
        Engine::ReadPlan plan{};
        std::string key;
        uint64_t now = 0;
        std::optional<ReadTrace> trace;
        Time issued;
    };
    Engine& db;
    ReadProfile* profile;
    AsyncReader* reader = nullptr;
    bool durable;
    Ms interval;
    Time tick = Clock::now() + Ms(10), flush;
    std::vector<Slot> slots;
    size_t pending = 0;

    static uint64_t wall_ms() {
        return std::chrono::duration_cast<Ms>(std::chrono::system_clock::now().time_since_epoch())
            .count();
    }
    void publish(ReplyTarget& target, std::string reply, std::optional<ReadTrace>& trace) {
        if (trace) {
            trace->published = trace->executed = Clock::now();
            profile->record(*trace, trace->published);
        }
        target.append(std::move(reply));
    }
    void progress() {
        if (!pending)
            return;
        reader->poll_reads();
        for (size_t i = 0; i < slots.size(); ++i) {
            auto& s = slots[i];
            if (!s.active)
                continue;
            auto data = reader->take(i);
            if (!data)
                continue;
            if (s.trace)
                s.trace->storage_ns =
                    std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - s.issued)
                        .count();
            auto before = db.read_ns();
            auto record = db.finish_get(s.plan, s.key, s.now, std::move(*data));
            if (s.trace)
                s.trace->storage_ns += db.read_ns() - before;
            if (s.target) {
                s.target->reading = false;
                publish(*s.target,
                        record    ? bulk(record->value)
                        : s.resp3 ? "_\r\n"
                                  : "$-1\r\n",
                        s.trace);
            }
            s = {};
            --pending;
        }
    }
    void drain() {
        while (pending)
            progress();
    }

  public:
    size_t submitted = 0, peak = 0, full = 0;
    Reactor(Device& io, Engine& engine, ReadProfile* timing, View mode, size_t flush_ms,
            size_t depth)
        : db(engine), profile(timing), durable(mode == "durable"), interval(flush_ms),
          flush(mode == "periodic" ? Clock::now() + interval : Time::max()) {
        if (!depth || depth > AsyncReader::limit)
            throw std::invalid_argument("invalid read depth");
        if (depth > 1) {
            reader = io.async_reader(depth);
            if (!reader)
                throw std::invalid_argument("async reads unavailable");
            slots.resize(depth);
        }
    }
    void disconnect(ReplyTarget& target) {
        if (target.reading) {
            for (auto& s : slots)
                if (s.target == &target)
                    s.target = nullptr;
            target.reading = false;
        }
    }
    void dispatch(ReplyTarget& target, Args& args, bool resp3, bool get) {
        std::optional<ReadTrace> trace;
        if (profile && get)
            trace.emplace();
        if (reader && get) {
            if (pending == slots.size()) {
                ++full;
                do {
                    progress();
                } while (pending == slots.size());
            }
            if (trace)
                trace->started = Clock::now();
            auto now = wall_ms();
            if (auto plan = db.plan_get(args[1])) {
                auto i =
                    std::find_if(slots.begin(), slots.end(), [](auto& s) { return !s.active; }) -
                    slots.begin();
                auto& s = slots[i];
                s = {true, &target, resp3, *plan, std::move(args[1]), now, trace, {}};
                if (trace)
                    s.issued = Clock::now();
                reader->submit(i, plan->block, plan->pages);
                target.reading = true;
                ++submitted;
                peak = std::max(peak, ++pending);
                return;
            }
        }
        // Never allow writes, explicit commits, MGET or maintenance to
        // invalidate a planned read. Index misses and unsealed reads are safe.
        if (!get)
            drain();
        if (trace && !reader)
            trace->started = Clock::now();
        auto before = db.read_ns();
        std::string reply;
        try {
            reply = execute(db, args, wall_ms(), resp3);
        } catch (const Full&) {
            reply = "-OOM storage capacity reached\r\n";
        }
        if (trace)
            trace->storage_ns = db.read_ns() - before;
        if (durable && !get)
            db.commit();
        publish(target, std::move(reply), trace);
    }
    // Called even when sockets stay busy. Timers never depend on an idle poll.
    void advance() {
        progress();
        auto now = Clock::now();
        if (now >= flush) {
            drain();
            db.periodic();
            flush = Clock::now() + interval;
        }
        if (now >= tick || db.copying() || db.needs_cleaning()) {
            drain();
            if (now >= tick)
                tick = Clock::now() + Ms(10);
            db.maintain(wall_ms(), db.copying() ? 8 : 32);
            if (durable)
                db.commit();
        }
    }
    int timeout_ms() const {
        if (pending || db.copying())
            return 0;
        return std::max<int>(0,
                             std::chrono::ceil<Ms>(std::min(tick, flush) - Clock::now()).count());
    }
    void shutdown() {
        drain();
        db.commit();
    }
};
} // namespace tower
