// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
#include "read_profile.hpp"
#include <memory>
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
    ttl_test();
    cache_test();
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
