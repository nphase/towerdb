// SPDX-License-Identifier: BUSL-1.1
// Reproduce the first 8,192 operations of endurance 99 ... --ring --mixed-records.
// Only the disposable blank loopback namespace in ci/stall.sh is supported.
#include "reactor.hpp"
#include "mixed_records.hpp"
#include <iostream>
#include <random>

using namespace tower;

namespace {
constexpr size_t population = 2048, steps = 8192, blocks = 4155;
constexpr std::array<uint64_t, 5> witnesses{284, 302, 500, 524, 859};
constexpr auto ring = Engine::Format::ring;
struct Version {
    uint64_t value, expires;
};
struct StepClock {
    uint64_t& step;
    auto now() const {
        return ReadTrace::Clock::time_point{} + std::chrono::milliseconds(step);
    }
    uint64_t wall_ms() const { return step; }
    ReclaimTrace::Point point() const { return {now(), 0}; }
};
void require(bool ok, const char* message) {
    if (!ok)
        throw std::runtime_error(message);
}
std::string bytes(uint64_t n, size_t count) {
    std::string result(count, char(n));
    for (unsigned i = 0; i < 8; ++i)
        result[i] = char(n >> (8 * i));
    return result;
}
std::string key(size_t id) {
    return bytes(id, bench::mixed::key_sizes[bench::mixed::width(id)]);
}
std::string value(size_t id, uint64_t v) {
    return bytes(v, bench::mixed::value_sizes[bench::mixed::width(id)]);
}
bool expired(Version v, uint64_t now) { return v.expires && v.expires <= now; }
void verify(Engine& db, size_t i, Version v, uint64_t now) {
    auto r = db.get(key(i), now);
    require(expired(v, now) ? !r : r && r->expires == v.expires && r->value == value(i, v.value),
            "version or expiry mismatch");
}
} // namespace

int main(int argc, char** argv) try {
    require(argc == 2, "expected sync-single, sync-packed, async-single or async-packed");
    const View mode = argv[1];
    require(mode == "sync-single" || mode == "sync-packed" || mode == "async-single" ||
                mode == "async-packed", "unknown policy");
    const bool async = mode.starts_with("async-"), pack = mode.ends_with("-packed");
    auto devices = open_nvme_set("trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 "
                                 "subnqn:nqn.2025-01.io.towerdb:stall", 1, true, 1, "TOWER0001");
    Device& io = *devices.owners.front();
    require(io.blocks == blocks, "unexpected size");
    const std::string blank(3 * page, 0);
    for (size_t block = 0; block < blocks; block += 3)
        require(io.read(block, 3) == blank, "test requires a blank namespace");

    auto db = std::make_unique<Engine>(io, population, true, ring);
    std::array<Version, population> versions{};
    for (size_t i = 0; i < population; ++i) {
        versions[i].value = i;
        db->put({key(i), value(i, i)});
        db->commit();
    }
    require(db->bank_pages() == 4153 && db->pages() == 4111, "wrong initial fill");
    db->ring_start(93);
    if (pack)
        db->enable_reclaim_packing();
    io.configure_cache(256);
    uint64_t step = 0;
    using Owner = BasicReactor<StepClock>;
    std::unique_ptr<Owner> owner;
    if (async) {
        // One outstanding request. Keep grouping and TTL extensions off.
        owner = std::make_unique<Owner>(io, *db, nullptr, "durable", 10, 8, true, true,
                                        StepClock{step}, true, 1, true, false, true, false, true, true);
        owner->enable_scaled_reclaim();
    }
    auto command = [&](Args args, bool get) {
        ReplyTarget target;
        require(owner->dispatch(target, args, false, get), "unexpected queue rejection");
        while (target.awaiting_reply)
            owner->advance();
        return target.output;
    };
    auto check_read = [&](size_t id) {
        if (async) {
            auto v = versions[id];
            auto reply = command({"GET", key(id)}, true);
            require(reply == (expired(v, step) ? "$-1\r\n" : bulk(value(id, v.value))),
                    "incorrect GET");
        } else
            verify(*db, id, versions[id], step);
    };
    std::mt19937_64 random(42);
    size_t writes = 0, ttl = 0, rejected = 0;
    size_t tested = 0, admitted = 0;
    uint64_t first = 0, last = 0;
    auto written = io.writes;
    while (step < steps) {
        ++step;
        if (async)
            owner->advance();
        const auto i = random() % population;
        auto& current = versions[i];
        if (random() % 100 < 15) {
            ++writes;
            const auto witness = std::ranges::find(witnesses, step) != witnesses.end();
            if (witness) {
                ++tested;
                require(bench::mixed::width(i) == 2, "unexpected witness size");
            }
            Version next{step + population, step % 127 == 0 ? step + 4096 : 0};
            bool accepted = true;
            if (async) {
                Args args{"SET", key(i), value(i, next.value)};
                if (next.expires)
                    args.insert(args.end(), {"PX", "4096"});
                auto reply = command(std::move(args), false);
                accepted = reply == "+OK\r\n";
                require(accepted || reply == "-OOM storage capacity reached\r\n", "unexpected SET reply");
            } else {
                try {
                    db->put({key(i), value(i, next.value), next.expires});
                    db->commit();
                } catch (const Full&) {
                    accepted = false;
                }
            }
            if (accepted) {
                admitted += witness;
                current = next;
                ttl += bool(next.expires);
            } else {
                ++rejected;
                if (!first)
                    first = step;
                last = step;
                check_read(i);
            }
        } else
            check_read(i);
        if (!async && step % 4 == 0) {
            db->maintain(step, 32);
            db->commit();
        }
    }
    require(writes == 1238 && tested == witnesses.size(), "wrong input schedule");
    if (async) {
        owner->shutdown();
        require(owner->storage_refusals == rejected && !owner->key_limit_refusals, "refusal mismatch");
        if (pack)
            require(rejected == 0, "bounded packing refused an update");
    } else if (pack) {
        require(rejected == witnesses.size() && !admitted,
                "did not reproduce endurance refusals");
    }
    const auto extra = async ? owner->reclaim_extra_slices : 0;
    const auto hits = async ? owner->reclaim_limit_hits : 0;
    const auto savings = db->ring_stats.packed_pages_saved;
    const auto cleaned = db->cleaned;
    const auto pages = io.writes - written;
    const auto generation = db->epoch();
    owner.reset();
    db.reset();
    io.configure_cache(0);
    Engine recovered(io, population, false, ring);
    require(recovered.epoch() == generation, "generation mismatch");
    for (size_t i = 0; i < population; ++i)
        verify(recovered, i, versions[i], step);
    std::cout << "REPLAY policy=" << mode << " ops=" << steps << " writes=" << writes
              << " refused=" << rejected << " ttl=" << ttl << " saved=" << savings
              << " cleaned=" << cleaned << " extra=" << extra << " hits=" << hits
              << " pages=" << pages << " verified=" << population << " first=" << first
              << " last=" << last << " witnesses_accepted=" << admitted << std::endl;
} catch (const std::exception& e) {
    std::cerr << "replay: " << e.what() << '\n';
    return 1;
}
