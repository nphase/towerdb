// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
#include "read_profile.hpp"
#include "record_location.hpp"
#include "resp.hpp"
#include <memory>
#include <random>
#include <cstring>
#include <stdexcept>
#include <source_location>
using namespace tower;

namespace {
void require(bool ok, std::source_location loc = std::source_location::current()) {
    if (!ok)
        throw std::runtime_error("unexpected read or response on line " +
                                 std::to_string(loc.line()));
}
void profile_boundaries() {
    using namespace std::chrono_literals;
    auto p = std::make_unique<ReadProfile>();
    ReadTrace t;
    t.started = t.submitted + 10us;
    t.executed = t.started + 205us;
    t.storage_ns = 200000;
    t.published = t.executed + 20us;
    p->record(t, t.published + 14999ns);
    require(!p->slow_count);
    p->record(t, t.published + 15us);
    require(p->slow_count == 1 && p->storage_over_budget == 0);
    require(p->queue.slow_sum == 10000 && p->storage.slow_sum == 200000);
    require(p->execution.slow_sum == 5000 && p->batch.slow_sum == 20000);
    require(p->pickup.slow_sum == 15000 && p->total.slow_sum == 250000);
    t.started = t.submitted;
    t.executed = t.published = t.started + 250us;
    t.storage_ns = 250000;
    p->record(t, t.published);
    require(p->slow_count == 2 && p->storage_over_budget == 1);
    require(p->total.samples.count == 3 && p->total.samples.sum == 749999);
    require(p->storage.samples.sum == 650000 && p->storage.slow_sum == 450000);
}
struct Counted : Device {
    std::string data;
    size_t calls = 0;
    Counted() {
        blocks = 256;
        data.resize(blocks * page);
    }
    void transfer(uint64_t block, char* buffer, size_t n, bool writing) override {
        if (writing)
            std::memcpy(data.data() + block * page, buffer, n * page);
        else {
            ++calls;
            std::memcpy(buffer, data.data() + block * page, n * page);
        }
    }
    void sync() override {}
};
const std::string value(8192, 'v');
void verify(Counted& disk, Engine& db) {
    auto before = disk.calls;
    require(db.get("wide", 0).value().value == value);
    require(disk.calls == before + 1);
    before = disk.reads;
    db.maintain(10, 125);
    require(disk.reads == before);
    require(db.get("a", 0).value().value == "1");
    db.put({"temp", "pending", 21});
    auto results = db.multi_get({"wide", "wide", "temp", "missing", "a"}, 20);
    require(results[0]->value == value && results[1]->value == value &&
            results[2]->value == "pending" && !results[3] && results[4]->value == "1");
    db.put({"temp", "", 0, true});
    db.commit();
}
void protection_test() {
    try {
        PageCache invalid(8, 0, 0, true);
        require(false);
    } catch (const std::invalid_argument&) {
    }
    PageCache cache(8, 32, 0, true);
    auto add = [&](uint64_t block) {
        cache.install(block, std::string(page, char(block)).data());
    };
    for (size_t i = 2; i < 10; ++i)
        add(i);
    for (size_t i = 2; i < 8; ++i)
        require(cache.find(i));
    require(cache.find(8, true));
    add(10);
    add(11);
    require(!cache.find(8) && !cache.find(9));
    // Promote a seventh page, then displace the oldest protected page.
    require(cache.find(10));
    add(12);
    require(!cache.find(11) && cache.find(2, true));
    add(13);
    require(!cache.find(2) && cache.find(3));
    // A superseded page stays readable until replacement. A cleaner
    // scan cannot undo its eviction priority.
    cache.cool(3, 2);
    require(cache.find(3, true) && cache.find(4, true));
    require(cache.find(3, true)[page - 1] == 3 && cache.find(4, true)[0] == 4);
    add(14);
    add(15);
    require(!cache.find(3) && !cache.find(4));
    for (size_t block = 16; block < 34; ++block)
        add(block);
    require(cache.find(5) && cache.find(10));
    require(cache.find(5)[0] == 5 && cache.find(10)[0] == 10);
    cache.retire(9, 9);
    require(!cache.find(5) && !cache.find(10));
}
void ring_cache_test(bool protect) {
    // With an odd span and two sets, the active prefix can occupy nine
    // ways in one physical set. Check every head and every wrap position.
    constexpr size_t span = 19, capacity = 16;
    auto block = [](size_t i) { return 2 + i % span; };
    try {
        PageCache invalid(capacity, span, span);
        require(false);
    } catch (const std::invalid_argument&) {
    }
    PageCache guard(capacity, span);
    guard.install(2, value.data());
    try {
        guard.retire(1, 2);
        require(false);
    } catch (const std::logic_error&) {
        require(guard.find(2));
    }
    for (size_t start = 0; start < span; ++start) {
        PageCache pool(capacity, span, start, protect);
        auto write = [&](size_t i) {
            pool.install(block(i), std::string(page, char(i)).data());
        };
        std::string metadata(page, 'm');
        for (auto k : {0, 1}) {
            pool.install(k, metadata.data());
            require(!pool.find(k));
        }
        for (size_t i = start; i < start + capacity; ++i)
            write(i);
        for (size_t head = start; head < start + 10 * span;) {
            for (size_t i = head; i < head + capacity; ++i) {
                auto p = pool.find(block(i));
                require(p && p[0] == char(i) && p[page - 1] == char(i));
            }
            // Even the most recently touched page is retired. A fresh
            // copy at the same address must not inherit its old value.
            auto count = head % 3 + 1;
            require(pool.find(block(head)));
            pool.retire(count, (head + count) % span);
            for (size_t i = head; i < head + count; ++i) {
                require(!pool.find(block(i)));
                write(i + capacity);
            }
            head += count;
        }
    }

    Counted disk;
    constexpr auto ring = Engine::Format::ring;
    Engine db(disk, 4, true, ring);
    db.configure_ring_cache(224, protect);
    db.enable_reclaim_packing();
    db.put({"anchor", "preserved"});
    db.commit();
    auto before = disk.reads;
    for (size_t i = 0; i < 1000; ++i) {
        auto updated = std::string(8192, char(i));
        db.put({"hot", updated});
        db.commit();
        db.maintain(10, 4);
        require(db.get("hot", 10)->value == updated && db.get("anchor", 10)->value == "preserved");
    }
    require(db.ring_stats.wraps > 10 && db.ring_stats.released_padding && disk.reads == before);
    Engine opened(disk, 4, false, ring);
    require(disk.reads > before + 2 && !disk.cache_hits && !disk.cache_misses);
    opened.configure_ring_cache(16, protect);
    require(opened.get("hot", 10)->value == std::string(8192, char(999)));
    require(opened.get("anchor", 10)->value == "preserved");
}
void cache_test() {
    Counted disk;
    disk.configure_cache(8);
    auto bytes = [](int i) { return std::string(page, char(i)); };
    for (size_t i = 0; i < 10; ++i)
        disk.write(i, bytes(i));
    for (size_t i = 0; i < 2; ++i)
        require(disk.read(i) == bytes(i));
    require(disk.reads == 2 && !disk.cache_hits && !disk.cache_misses);
    require(disk.read(2) == bytes(2));
    disk.write(10, bytes(10)); // LRU evicts 3, not 2
    require(disk.read(2, 3) == bytes(2) + bytes(3) + bytes(4));
    require(disk.calls == 3 && disk.cache_hits == 1 && disk.cache_misses == 3);
    auto pages = disk.gather({3, 0, 4, 2, 23});
    require(pages == std::vector<std::string>{bytes(3), bytes(0), bytes(4), bytes(2), bytes(0)});
    require(disk.cache_hits == 4 && disk.cache_misses == 4);
    disk.write(2, bytes(17));
    require(disk.read(2) == bytes(17));
    disk.configure_cache(0);
    require(disk.read(2) == bytes(17));

    Counted media;
    Engine db(media, 100, true);
    media.configure_cache(32);
    // Reuse physical addresses after two swaps. Each generation must
    // replace any cached page at the same address.
    for (int i = 1; i <= 6; ++i) {
        auto updated = bytes(i) + bytes(i + 1);
        db.put({"key", updated});
        db.put({"other", "expires", 200});
        db.commit();
        db.checkpoint();
        db.maintain(10, 125);
        require(!db.copying() && db.get("key", 10)->value == updated);
        require(!db.get("other", 201));
        require(db.multi_get({"key", "other", "key"}, 10)[1]->value == "expires");
    }
    require(media.cache_hits && !media.cache_misses && media.reads == 2);
    media.configure_cache(0);
    Engine recovered(media, 100);
    require(recovered.get("key", 10)->value == bytes(6) + bytes(7));
}
void expiry_boundaries() {
    Counted disk;
    Engine db(disk, 32, true);
    auto run = [&](uint64_t now, Args args) { return execute(db, args, now, false); };
    constexpr uint64_t limit = INT64_MAX;
    for (bool seconds : {false, true}) {
        auto unit = seconds ? "EX" : "PX";
        auto command = seconds ? "EXPIRE" : "PEXPIRE";
        uint64_t scale = seconds ? 1000 : 1;
        db.put({"x", "stable"});
        for (auto now : std::array<uint64_t, 4>{limit - scale + 1, limit, limit + 1, UINT64_MAX}) {
            require(run(now, {"SET", "x", "wrong", unit, "1"}).starts_with("-ERR"));
            require(run(now, {command, "x", "1"}).starts_with("-ERR"));
            require(run(now, {"GET", "x"}) == bulk("stable"));
            require(run(now, {"PTTL", "x"}) == integer(-1));
        }
        require(run(limit - scale, {"SET", "x", "edge", unit, "1"}) == "+OK\r\n");
        require(run(limit - scale, {command, "x", "1"}) == integer(1));
        require(run(limit - 1, {"PTTL", "x"}) == integer(1));
        require(run(limit - 1, {command, "x", "2"}).starts_with("-ERR"));
        auto max_delta = std::to_string(limit / scale);
        require(run(limit % scale, {command, "x", max_delta}) == integer(1));
        require(run(limit % scale + 1, {command, "x", max_delta}).starts_with("-ERR"));
        require(run(0, {"PTTL", "x"}) == integer(INT64_MAX));
        require(run(limit - 500, {"TTL", "x"}) == integer(1));
        require(run(limit - 499, {"TTL", "x"}) == integer(0));
        require(run(limit, {"PTTL", "x"}) == integer(-2));
        for (auto bad : {"-0", "00", "01", "-01", "+1", "9223372036854775808"}) {
            require(run(0, {command, "x", bad}).starts_with("-ERR"));
            require(run(0, {"SET", "x", "wrong", unit, bad}).starts_with("-ERR"));
        }
        db.commit();
        Engine replay(disk, 32);
        auto r = replay.get("x", limit - 1);
        require(r && r->expires == limit && r->value == "edge");
        require(!replay.get("x", limit));
    }
    require(run(0, {"EXPIRE", "x", "-9223372036854776"}).starts_with("-ERR"));
    require(run(0, {"PTTL", "x"}) == integer(INT64_MAX));
    require(run(0, {"EXPIRE", "x", "-9223372036854775"}) == integer(1));
    require(!db.get("x", 0));
    db.put({"x", "raw", UINT64_MAX});
    require(run(0, {"PTTL", "x"}).starts_with("-ERR"));
    require(run(0, {"TTL", "x"}) == integer(18446744073709552LL));
    require(run(0, {"PEXPIRE", "x", "-9223372036854775808"}) == integer(1));
    require(!db.get("x", 0));
}

void packed_addresses() {
    constexpr uint64_t end = (((1ULL << 40) - 2) / 2) * 4096;
    static_assert(end == max_bank_bytes);
    auto rejects = [](size_t pos, size_t bytes) {
        try {
            (void)location(pos, bytes, 0);
        } catch (const std::runtime_error&) {
            return;
        }
        throw std::runtime_error("invalid location accepted");
    };
    for (size_t off = 0; off < page; ++off) {
        // Check the complete record size range at each offset in the last
        // three pages. The oracle uses the absolute first and last pages.
        const size_t pos = end - 3 * page + off;
        for (size_t bytes = 20; bytes <= 20 + 256 + 8192; ++bytes) {
            if (bytes > end - pos)
                break;
            auto ttl = (bytes & 1) ? UINT64_MAX : 0;
            auto word = location(pos, bytes, ttl);
            require(position(word) == pos && (word & address_mask) > 1);
            require(extent(word) == 1 + (pos + bytes - 1) / page - pos / page);
            require(bool(word & has_ttl) == bool(ttl) && (word >> 55) == 0);
            for (size_t sector : {512, 1024, 2048, 4096}) {
                auto range = read_range(word, sector);
                require(range.skip == (off / sector) * sector && !(range.bytes % sector) &&
                        off + bytes <= range.skip + range.bytes &&
                        range.skip + range.bytes <= page * extent(word));
                if (sector == page)
                    require(!range.skip && range.bytes == extent(word) * page);
            }
        }
    }
    for (size_t sector : {0, 768, 8192}) {
        try {
            (void)read_range(location(0, 20, 0), sector);
            require(false);
        } catch (const std::logic_error&) {
        }
    }
    require(location(0, 20, 0) == 2);
    require(extent(location(end - 3 * page, 3 * page, 0)) == 3);
    rejects(0, 0);
    rejects(0, SIZE_MAX);
    rejects(1, 3 * page);
    rejects(end - 19, 20);
    rejects(end, 1);
    rejects(SIZE_MAX, 1);
}

void sector_crc() {
    Counted io;
    Engine db(io, 32, true);
    // The CRC straddles the 512-byte boundary.
    db.put({"x", std::string(493, 'x'), 100});
    db.commit();
    const auto plan = db.plan_get("x").value();
    auto bytes = io.read(plan.block, plan.pages);
    require(db.inspect_record(plan, "x", 99, bytes).state == Engine::Candidate::hit);
    require(db.inspect_record(plan, "x", 100, bytes).state == Engine::Candidate::expired);
    require(db.inspect_record(plan, "y", 99, bytes).state == Engine::Candidate::collision);
    auto rejects = [&](Engine::ReadPlan p, View view) {
        try {
            (void)db.inspect_record(p, "x", 0, view);
        } catch (const std::runtime_error&) {
            return;
        }
        throw std::runtime_error("invalid sector read accepted");
    };
    rejects(plan, View(bytes).substr(0, 513));
    auto bad = plan;
    bad.address ^= has_ttl;
    rejects(bad, bytes);
    bad.address = location(position(plan.address), 512, 100);
    rejects(bad, bytes);
    for (size_t i : {0, 6, 510, 513}) {
        bytes[i] ^= 1;
        rejects(plan, bytes);
        bytes[i] ^= 1;
    }
}

void expiry_tree() {
    std::mt19937_64 random(64);
    for (size_t count : {1, 63, 64, 65, 4133, 262145}) {
        ExpiryBounds bounds(count);
        std::vector<uint64_t> flat(count);
        auto note = [&](size_t i, uint64_t value) {
            bounds.note(i, value);
            if (value && (!flat[i] || flat[i] > value))
                flat[i] = value;
        };
        // Include the incomplete trailing group and the maximum legal TTL.
        note(count - 1, UINT64_MAX);
        bounds.build();
        require(!bounds.due(UINT64_MAX - 1));
        require(bounds.next(0, UINT64_MAX) == count - 1);
        bounds.clear(count - 1);
        flat.back() = 0;
        require(!bounds.due(UINT64_MAX));
        for (size_t step = 0; step < 3000; ++step) {
            auto i = random() % count;
            note(i, random() % 100);
            auto now = random() % 105;
            auto start = random() % count;
            size_t expected = count;
            for (size_t k = 0; k < count; ++k) {
                auto p = (start + k) % count;
                if (flat[p] && flat[p] <= now) {
                    expected = p;
                    break;
                }
            }
            require(bounds.next(start, now) == expected);
            if (expected != count && random() % 3) {
                bounds.clear(expected);
                flat[expected] = 0;
            }
        }
    }
}

void indexed_expiry() {
    Counted disk;
    constexpr size_t capacity = 20000, slots = 25000;
    auto key = [](size_t slot) {
        for (size_t i = 0;; ++i) {
            auto k = std::to_string(i);
            if (hash_key(k) % slots == slot)
                return k;
        }
    };
    auto a = key(0), b = key(64), c = key(255), d = key(slots - 1);
    Engine initial(disk, capacity, true, Engine::Format::ring);
    initial.put({a, "not yet", 200});
    initial.put({b, value, 100});
    initial.put({c, "about to be overwritten", 100});
    initial.put({d, value, 100});
    initial.commit();
    // Build the upper levels from replayed deadlines.
    Engine db(disk, capacity, false, Engine::Format::ring);
    db.enable_expiry_budget(1);
    auto reads = disk.calls;
    db.maintain(99, slots);
    require(disk.calls == reads);
    db.maintain(100, slots);
    require(disk.calls == reads + 1 && db.size() == 4);
    db.put({a, "changed behind cursor", 100});
    db.put({c, "persistent"});
    db.commit();
    db.maintain(100, slots);
    require(db.expired == 1 && !db.get(b, 0));
    // One region per slice. A fresh TTL behind the cursor must not
    // starve the last region, even after a wrap or a clock rollback.
    db.maintain(99, slots);
    require(db.expired == 1);
    db.maintain(100, slots);
    require(db.expired == 2 && !db.get(d, 0) && db.get(a, 0));
    db.maintain(100, slots);
    require(db.expired == 3 && !db.get(a, 0) && db.get(c, 100)->value == "persistent");
    db.commit();
    Engine reopened(disk, capacity, false, Engine::Format::ring);
    reopened.enable_expiry_budget(32);
    require(reopened.size() == 1 && reopened.get(c, 0)->value == "persistent");
    reads = disk.calls;
    for (int i = 0; i < 10; ++i)
        reopened.maintain(999, slots);
    require(reopened.size() == 1 && disk.calls == reads);
}

void ttl_test() {
    Counted disk;
    Engine db(disk, 1000, true);
    auto key = [](size_t slot) {
        for (size_t i = 0;; ++i) {
            auto k = std::to_string(i);
            if (hash_key(k) % 1250 == slot)
                return k;
        }
    };
    db.put({key(0), "move earlier", 900});
    db.put({key(255), "trigger", 100});
    db.put({key(256), "other region", 500});
    db.put({key(1249), "last", 101});
    db.commit();
    auto calls = disk.calls;
    db.maintain(99, 1250);
    require(calls == disk.calls);
    std::atomic<bool> waiting{true};
    db.maintain(100, 1250, &waiting);
    require(disk.calls == calls + 1 && db.expired == 0);
    db.put({key(0), "behind cursor", 101});
    db.commit();
    calls = disk.calls;
    db.maintain(100, 1250);
    require(disk.calls == calls + 1 && db.expired == 1);
    db.maintain(101, 1250);
    require(db.expired == 3 && db.size() == 1);
    db.checkpoint();
    db.maintain(101, 1250, &waiting);
    require(db.copying());
    db.put({key(255), "during copy", 300});
    waiting = false;
    db.maintain(101, 1250, &waiting);
    require(!db.copying() && db.size() == 2);
    calls = disk.calls;
    db.maintain(299, 1250);
    require(disk.calls == calls);
    db.maintain(300, 1250);
    require(db.size() == 1);
    db.maintain(500, 1250);
    require(db.size() == 0);
    db.commit();
    Engine recovered(disk, 1000);
    require(recovered.size() == 0);
}
} // namespace

int main() {
    profile_boundaries();
    expiry_boundaries();
    packed_addresses();
    sector_crc();
    ttl_test();
    expiry_tree();
    indexed_expiry();
    cache_test();
    protection_test();
    ring_cache_test(false);
    ring_cache_test(true);
    Counted disk;
    Engine db(disk, 100, true);
    db.put({"a", "1"});
    db.put({"b", "2"});
    db.put({"wide", value});
    auto before = disk.reads;
    auto values = db.multi_get({"a", "wide", "b", "a", "wide"}, 10);
    require(disk.reads == before + 3);
    require(values[0]->value == "1" && values[1]->value == value && values[2]->value == "2" &&
            values[3]->value == "1" && values[4]->value == value);
    db.commit();
    verify(disk, db);
    Engine recovered(disk, 100);
    verify(disk, recovered);
    recovered.checkpoint();
    recovered.maintain(10, 125);
    require(!recovered.copying());
    verify(disk, recovered);
    recovered.put({"a", "expiring", 100});
    recovered.put({"wide", value, 100});
    recovered.commit();
    Engine last(disk, 100);
    auto reads = disk.calls;
    last.maintain(20, 125);
    require(disk.calls == reads);
    // Replay sees the old TTL of a deleted key. Rebuild the conservative
    // minimum once, then skip the group until the two live keys expire.
    last.maintain(21, 125);
    require(disk.calls == reads + 2 && last.expired == 0);
    reads = disk.calls;
    last.maintain(99, 125);
    require(disk.calls == reads);
    last.maintain(100, 125);
    require(disk.calls == reads + 2);
    require(last.size() == 1 && last.expired == 2);
    require(!last.get("a", 0) && !last.get("wide", 0));
    last.commit();
    Engine final(disk, 100);
    require(final.size() == 1 && final.get("b", 0)->value == "2");
}
