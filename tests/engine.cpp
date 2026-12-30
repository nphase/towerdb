// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
#include "crc32c.hpp"
#include "resp.hpp"
#include "../tools/export.hpp"
#include <cstring>
#include <random>
#include <map>
#include <unistd.h>
using namespace tower;
#define CHECK(x)                                                                                   \
    do {                                                                                           \
        if (!(x))                                                                                  \
            throw std::runtime_error(#x);                                                          \
    } while (0)
struct Disk : Device {
    std::string stable, cache;
    int cut = -1;
    Disk() {
        blocks = 1024;
        stable.resize(blocks * page);
        cache = stable;
    }
    void fault() {
        if (cut == 0)
            throw std::runtime_error("power cut");
        if (cut > 0)
            --cut;
    }
    void transfer(uint64_t b, char* p, size_t n, bool w) override {
        if (w) {
            fault();
            std::memcpy(cache.data() + b * page, p, n * page);
        } else
            std::memcpy(p, cache.data() + b * page, n * page);
    }
    void sync() override {
        fault();
        stable = cache;
    }
};
static void conditional_batch(Engine::Format format) {
    Disk disk;
    Engine db(disk, 2, true, format);
    db.put({"expiry", "old", 9});
    db.commit();
    auto generation = db.epoch(), writes = disk.writes;
    Args command{"MSETNX", "new", std::string(8192, 'n'), "expiry", "fresh"};
    CHECK(execute(db, command, 8, true) == ":0\r\n");
    CHECK(!db.get("new", 8) && db.get("expiry", 8)->value == "old");
    try {
        execute(db, {"MSETNX", "one", "a", "two", "b"}, 8, false);
        CHECK(false);
    } catch (const Full&) {
    }
    db.commit();
    CHECK(db.epoch() == generation && disk.writes == writes && db.size() == 1);
    CHECK(execute(db, command, 9, true) == ":1\r\n");
    db.commit();
    CHECK(db.epoch() == generation + 1);
    Engine opened(disk, 2, false, format);
    CHECK(opened.size() == 2 && opened.get("new", 10)->value == command[2]);
    CHECK(opened.get("expiry", 10)->value == "fresh" && opened.get("expiry", 10)->expires == 0);
}

static void replay_windows(Engine::Format format, size_t gap = 0) {
    using Run = std::pair<uint64_t, size_t>;
    struct TrackingDisk : Disk {
        bool supports_read_ahead() const override { return true; }
        std::vector<Run> runs;
        uint64_t fail_at = 0;
        void transfer(uint64_t b, char* p, size_t n, bool w) override {
            CHECK(n && b < blocks && n <= blocks - b);
            if (!w && b >= 2) {
                if (b == fail_at)
                    throw std::runtime_error("injected read fault");
                runs.emplace_back(b, n);
                if (n > 3)
                    CHECK(reinterpret_cast<uintptr_t>(p) % page == 0);
            }
            Disk::transfer(b, p, n, w);
        }
    } disk;
    const bool wrap = format == Engine::Format::ring;
    if (!wrap) {
        auto buffer = std::make_unique_for_overwrite<Device::ReplayBuffer>();
        for (auto [b, carry, n] : std::vector<std::array<size_t, 3>>{
                 {1, 0, 1}, {2, 0, 0}, {2, 0, 33}, {2, 3, 1}, {disk.blocks - 1, 0, 2}}) {
            try {
                disk.read_replay(b, *buffer, carry, n, n);
                CHECK(false);
            } catch (const std::out_of_range&) {
            }
        }
        try {
            disk.read(2, 4);
            CHECK(false);
        } catch (const std::out_of_range&) {
        }
    }
    { Engine init(disk, 64, true, format); }
    // Place an empty circular log 33 data pages from the end. The
    // twelfth extent must start at page two, skipping any wrap gap.
    const size_t first = wrap ? disk.blocks - 33 - gap : 2;
    if (wrap) {
        auto desc = disk.read(1);
        auto set = [&](size_t at, size_t n, uint64_t value) {
            for (size_t i = 0; i < n; ++i)
                desc.at(at + i) = char(value >> (8 * i));
        };
        set(16, 8, first - 2);
        set(page - 4, 4, crc32c::compute(View(desc).substr(0, page - 4)));
        disk.write(1, desc);
    }
    const std::string value(8192, 'v');
    {
        Engine db(disk, 64, false, format);
        CHECK(disk.runs.empty());
        for (size_t i = 0; i < 22; ++i) {
            auto k = std::to_string(i);
            if (i == 11) // A smaller leading record would fit in the gap.
                db.put({k, value, 100});
            else
                db.batch({{"s" + k, k}, {k, value, 100}});
        }
        db.commit();
        CHECK(db.pages() == 66 + gap && db.gap_pages() == gap);
    }
    // The bank has two incomplete extents at refill (two pages, then
    // one). Neither their prefixes nor the unused tail should be fetched.
    const std::vector<Run> expected = wrap ?
        std::vector<Run>{{first, 32}, {first + 32, 1}, {2, 32}, {34, 1}} :
        std::vector<Run>{{2, 32}, {34, 32}, {66, 2}};
    disk.runs.clear();
    auto before = disk.reads;
    {
        Engine db(disk, 64, false, format);
        CHECK(db.size() == 43 && disk.runs == expected && disk.reads - before == 68);
        disk.runs.clear();
        const auto writes = disk.writes, barriers = disk.barriers;
        size_t count = 0;
        db.visit_committed([&](const Record& r) {
            CHECK(!r.deleted);
            if (r.key.starts_with("s"))
                CHECK(!r.expires && r.value == r.key.substr(1));
            else
                CHECK(r.expires == 100 && r.value == value);
            ++count;
        });
        CHECK(count == 43 && disk.runs == expected && disk.reads-before == 134);
        CHECK(writes == disk.writes && disk.barriers == barriers);
        disk.fail_at = first + 32;
        try {
            db.visit_committed([](const Record&) {});
            CHECK(false);
        } catch (const std::runtime_error& e) {
            CHECK(View(e.what()) == "injected read fault");
        }
        disk.fail_at = 0;
        for (size_t i = 0; i < 22; ++i) {
            auto k = std::to_string(i);
            if (i != 11)
                CHECK(db.get("s" + k, 0)->value == k);
            CHECK(db.get(k, 99)->value == value && !db.get(k, 100));
        }
        db.put({"1", "replacement"});
        try {
            db.visit_committed([](const Record&) {});
            CHECK(false);
        } catch (const std::logic_error&) {
        }
    }
    auto rejected = [&](View message) {
        try {
            Engine invalid(disk, 64, false, format);
            CHECK(false);
        } catch (const std::runtime_error& e) {
            CHECK(message == e.what());
        }
    };
    disk.fail_at = first + 32;
    rejected("injected read fault");
    disk.fail_at = 0;
    for (size_t offset : {0, 1000}) {
        auto& byte = disk.cache.at((first + 32) * page + offset);
        byte ^= 1;
        rejected(offset ? "invalid page padding" : "record CRC32C");
        byte ^= 1;
    }
    {
        Engine db(disk, 64, false, format);
        db.batch({{"s0", "", 0, true}, {"s1", "new"}, {"88274", "a"}, {"45500", "b"},
                  {"88274", "c"}});
        db.commit();
    }
    for (size_t cache : {0, 16}) {
        disk.configure_cache(cache);
        CHECK(disk.can_read_ahead() == !cache);
        Engine db(disk, 64, false, format);
        CHECK(!db.get("s0", 0) && db.get("s1", 0)->value == "new");
        CHECK(db.get("88274", 0)->value == "c" && db.get("45500", 0)->value == "b");
    }
}

// One durable SET per commit, as in the capacity model in docs/performance.md.
void durable_page_boundaries() {
    Disk disk;
    disk.blocks = 34; // Two commit pages and two banks of 16 pages.
    Engine db(disk, 8, true);
    CHECK(db.bank_pages() == 16);
    size_t used = 0;
    for (size_t bytes : {0, 3820, 3821, 7916, 7917, 8192}) {
        CHECK(!db.needs_cleaning());
        std::string key(256, char(db.size()));
        std::string value(bytes, 'v');
        db.put({key, value});
        db.commit();
        used += bytes <= 3820 ? 1 : bytes <= 7916 ? 2 : 3;
        CHECK(db.pages() == used);
        Engine reopened(disk, 8);
        CHECK(reopened.pages() == used);
        auto record = reopened.get(key, 0);
        CHECK(record && record->value == value);
    }
    CHECK(used == 12 && db.needs_cleaning());
}

static void checkpoint_steps() {
    // At 75% live occupancy, a new bank has 40 free pages. The delay
    // must not change the first trigger or cause re-copying without writes.
    for (size_t pct : {1, 10, 25, 50}) {
        Disk disk;
        disk.blocks = 322;
        Engine db(disk, 160, true);
        for (auto bad : {0, 51}) {
            try {
                db.checkpoint_step(bad);
                CHECK(false);
            } catch (const std::invalid_argument&) {
            }
        }
        db.checkpoint_step(pct);
        std::string payload(4075, 'x');
        for (size_t i = 0; i < 120; ++i) {
            CHECK(!db.needs_cleaning());
            db.put({std::string(1, char(i)), payload});
            db.commit();
        }
        CHECK(db.needs_cleaning());
        for (size_t round = 1; round <= 3; ++round) {
            db.maintain(10, 256);
            CHECK(db.cleaned == round && db.pages() == 120);
            db.maintain(20, 256);
            CHECK(db.cleaned == round && !db.copying());
            for (size_t i = 0; i < std::max<size_t>(1, 40*pct/100); ++i) {
                CHECK(!db.needs_cleaning());
                payload.front() = char(i + round);
                db.put({"w", payload}); // Replace a live key.
                db.commit();
            }
            CHECK(db.needs_cleaning());
            Engine reopened(disk, 160);
            CHECK(reopened.size() == 120 && reopened.get("w", 0)->value == payload);
        }
    }
}

static void reserved_checkpoints() {
    Disk disk;
    // 1,252 slots, five regions including a partial last one.
    Engine db(disk, 1001, true);
    db.reserve_checkpoint();
    db.reserve_checkpoint();
    db.put({"old", "a", 100});
    db.put({"gone", "b"});
    db.put({"soon", "c", 30});
    db.commit();
    db.checkpoint();
    db.maintain(10, 1252);
    CHECK(db.cleaned == 1 && !db.copying());
    for (size_t round = 2; round <= 8; ++round) {
        db.checkpoint();
        CHECK(db.resetting() && db.copying() && !db.needs_cleaning());
        std::atomic<bool> waiting{true};
        db.maintain(20, 100, &waiting);
        CHECK(db.resetting());
        db.put({"old", std::to_string(round)});
        db.put({"gone", "", 0, true});
        db.put({"fresh", std::string(8192, char(round)), 1000});
        db.commit();
        // An interruption before copying always replays the active bank.
        Engine interrupted(disk, 1001);
        CHECK(interrupted.get("old", 20)->value == std::to_string(round));
        CHECK(!interrupted.get("gone", 20));
        db.checkpoint(); // Do not restart the reset.
        db.maintain(30, 3);
        CHECK(db.resetting());
        db.maintain(30, 1);
        CHECK(!db.resetting() && db.copying());
        db.maintain(30, 1251);
        CHECK(db.copying());
        db.put({"final", std::to_string(round)});
        db.maintain(30, 1);
        CHECK(!db.copying() && db.cleaned == round && db.size() == 3);
        Engine reopened(disk, 1001);
        for (auto current : {&db, &reopened}) {
            CHECK(current->size() == 3 && !current->get("gone", 1) && !current->get("soon", 1));
            CHECK(current->get("old", 100)->value == std::to_string(round));
            CHECK(current->get("final", 100)->value == std::to_string(round));
            CHECK(current->get("fresh", 999)->value == std::string(8192, char(round)));
            CHECK(!current->get("fresh", 1000));
        }
    }
}

static void namespace_layout() {
    Disk d;
    d.slice = NamespaceSlice{2049, 2, 1};
    CHECK(d.slice->base() == 1024 && d.slice->length() == d.blocks);
    Engine db(d, 8, true);
    db.put({"key", "committed"});
    db.commit();
    auto image = d.cache;
    auto reject = [&] {
        try {
            Engine wrong(d, 8, true);
        } catch (const std::runtime_error&) {
            CHECK(d.cache == image);
            return;
        }
        throw std::runtime_error("accepted a different namespace layout");
    };
    d.slice.reset();
    reject();
    for (auto layout : {NamespaceSlice{2049, 2, 0}, NamespaceSlice{2048, 2, 1},
                        NamespaceSlice{3072, 3, 1}}) {
        d.slice = layout;
        reject();
    }
    d.slice = NamespaceSlice{2049, 2, 1};
    CHECK(Engine(d, 8).get("key", 0)->value == "committed");
    Disk original;
    Engine legacy(original, 8, true);
    // A checksum-valid foreign alternate fences the entire image.
    image.replace(page, page, original.cache, page, page);
    d.cache = image;
    reject();
    // A torn alternate still permits recovery from the newer slot.
    d.cache[page + 16] ^= 1;
    CHECK(Engine(d, 8).get("key", 0)->value == "committed");
}
static void offline_export(const std::string& prefix) {
    std::vector<std::unique_ptr<Device>> owners;
    const std::string key(256, '\0'), first(8192, 'a'), second(8192, 'b');
    for (size_t i = 0; i < 2; ++i) {
        auto d = std::make_unique<Disk>();
        d->slice = NamespaceSlice{2049, 2, i};
        Engine db(*d, 8, true);
        db.put({key, first, 99});
        db.commit();
        db.checkpoint();
        db.maintain(10, 64);
        CHECK(db.cleaned == 1 && db.epoch() == 3);
        db.put({key, second, 100});
        db.commit();
        // One owner must fall back to the preceding valid descriptor.
        if (i)
            d->cache[page - 1] ^= 1;
        owners.push_back(std::move(d));
    }
    auto name = [&](size_t i) { return prefix + ".2." + std::to_string(i); };
    auto refused = [&](auto service, View expected) {
        try {
            export_files(owners, prefix, service);
        } catch (const std::runtime_error& e) {
            CHECK(View(e.what()).find(expected) != View::npos);
            return;
        }
        throw std::runtime_error("invalid export succeeded");
    };
    std::swap(owners[0], owners[1]);
    refused([] {}, "export layout");
    std::swap(owners[0], owners[1]);
    auto damaged = static_cast<Disk&>(*owners[1]).cache;
    static_cast<Disk&>(*owners[1]).cache[2 * page - 1] ^= 1;
    refused([] {}, "no valid commit page");
    CHECK(access(name(0).c_str(), F_OK) != 0);
    static_cast<Disk&>(*owners[1]).cache = damaged;
    auto before = owners[0]->writes + owners[1]->writes;
    export_files(owners, prefix, [] {});
    CHECK(before == owners[0]->writes + owners[1]->writes);
    refused([] {}, "open/lock database");
    for (size_t i = 0; i < 2; ++i) {
        auto file = open_file(name(i), 1024, false, OpenMode::existing);
        Engine restored(*file, 8);
        CHECK(restored.epoch() == (i ? 3 : 4));
        CHECK(restored.get(key, 0)->value == (i ? first : second));
        CHECK(restored.get(key, 0)->expires == (i ? 99 : 100));
        CHECK(file->read(2, 3) == std::string(3 * page, 0)); // Retired bank.
        CHECK(file->read(1 - restored.epoch() % 2) == std::string(page, 0));
        CHECK(unlink(name(i).c_str()) == 0);
    }
    // A publisher on the first shard races the rest of the copy.
    bool changed = false;
    refused([&] {
        if (!changed && access(name(1).c_str(), F_OK) == 0) {
            Engine writer(*owners[0], 8);
            writer.put({"late", "publication"});
            writer.commit();
            changed = true;
        }
    }, "source changed during export");
    CHECK(changed);
    for (size_t i = 0; i < 2; ++i)
        CHECK(unlink(name(i).c_str()) == 0);
}

static void headroom(Engine::RingIndex index) {
    constexpr auto ring = Engine::Format::ring;
    Disk disk;
    disk.blocks = 107; // 100 data pages, two descriptors and five reserves.
    Engine db(disk, 64, true, ring, {}, index, true);
    db.enable_reclaim_packing();
    db.configure_overwrite_cache(4096);
    CHECK(db.cleaning_trigger() == 75 && db.indexed_pages() == 0);
    const std::string key(256, '\0'), full(8192, 'x');
    auto verify = [&](size_t expected) {
        db.commit();
        CHECK(db.indexed_pages() == expected && expected <= db.pages() - db.gap_pages());
        Engine replay(disk, 64, false, ring, {}, Engine::RingIndex::standard, true);
        CHECK(replay.indexed_pages() == expected && replay.cleaning_trigger() == db.cleaning_trigger());
        CHECK(replay.size() == db.size());
    };
    // Only one record pays for the first page. Supersede the prefix,
    // then repack during a forced pass and expire the trailing value.
    db.batch({{"prefix", "v"}, {"middle", "value"}, {key, full, 100}});
    verify(3);
    db.put({"prefix", "", 0, true});
    verify(2);
    db.put({"middle", "new"});
    verify(3);
    db.checkpoint();
    while (db.copying())
        db.maintain(0, 4);
    verify(4);
    db.checkpoint();
    while (db.copying())
        db.maintain(100, 4);
    verify(1);
    CHECK(!db.get(key, 100) && db.get("middle", 100)->value == "new");
    db.put({"middle", "", 0, true});
    verify(0);
    for (size_t i = 0; i < 26; ++i)
        db.put({std::to_string(i), full});
    verify(78);
    CHECK(db.cleaning_trigger() == 89 && !db.needs_cleaning());
    db.put({"26", full});
    verify(81);
    CHECK(db.cleaning_trigger() == 90);
    db.ring_start(95);
    CHECK(db.cleaning_trigger() == 95);
    db.ring_start(75);
    db.put({"1", full});
    db.put({"2", full});
    verify(81);
    CHECK(db.pages()-db.gap_pages() == 89 && !db.needs_cleaning());
    db.put({"0", "x"});
    verify(79);
    CHECK(db.cleaning_trigger() == 89 && db.needs_cleaning());
    while (db.copying() || db.needs_cleaning())
        db.maintain(0, 4);
    verify(79);
    CHECK(db.pages()-db.gap_pages() < db.cleaning_trigger());
}

// Try all legal final extent boundaries, independent of the append policy.
// These batches start on a fresh ring with no wrap or space pressure.
static size_t minimum_pages(const std::vector<Record>& records) {
    std::vector<size_t> best(records.size()+1, 3*records.size());
    best[0] = 0;
    for (size_t i = 0; i < records.size(); ++i) {
        size_t bytes = 0;
        for (size_t j = i; j < records.size() && bytes + 16 <= page; ++j) {
            bytes += 20 + records[j].key.size() + records[j].value.size();
            if (bytes > 3*page)
                break;
            best[j+1] = std::min(best[j+1], best[i] + (bytes + page - 1) / page);
        }
    }
    return best.back();
}

static void append_packing() {
    constexpr auto ring = Engine::Format::ring;
    Disk disk;
    disk.blocks = 224;
    disk.cache.resize(disk.blocks * page);
    disk.stable = disk.cache;
    std::mt19937 rng(2217);
    for (int round = 0; round < 256; ++round) {
        std::vector<Record> batch;
        const size_t pairs = round == 0 ? 32 : 1 + rng()%63;
        for (size_t i = 0; i < pairs; ++i) {
            // Target the final legal header, the first illegal header,
            // exact page ends and both sides of a continuation boundary.
            constexpr size_t lengths[]{0, 128, 512, 3804, 3805, 3819, 3820, 3821, 7915, 7916, 7917, 8192};
            const auto n = round == 0 ? 128 : round%2 ? lengths[rng()%12] : rng()%8193;
            batch.push_back({std::string(256, char(i)), std::string(n, char(round)), i%3 ? 100u : 0u});
        }
        std::fill(disk.cache.begin(), disk.cache.end(), 0);
        disk.stable = disk.cache;
        {
            Engine db(disk, 64, true, ring, {}, Engine::RingIndex::word);
            db.enable_append_packing();
            db.batch(batch);
            db.commit();
            CHECK(db.pages() == minimum_pages(batch));
            CHECK(round != 0 || db.pages() == 4);
        }
        Engine cold(disk, 64, false, ring);
        CHECK(cold.size() == pairs);
        for (const auto& entry : batch) {
            auto found = cold.get(entry.key, 99);
            CHECK(found && found->value == entry.value && found->expires == entry.expires);
            CHECK(bool(cold.get(entry.key, 100)) == !entry.expires);
        }
    }
}

static void reclaim_records() {
    constexpr auto ring = Engine::Format::ring;
    using Layout = Engine::RingIndex;
    // Use encoded lengths. Each source batch seals a single extent.
    auto exercise = [&](const std::vector<std::vector<size_t>>& groups, bool split) {
        Disk disk;
        disk.blocks = 96;
        disk.stable.resize(disk.blocks * page);
        disk.cache = disk.stable;
        std::vector<Record> all;
        Engine db(disk, 64, true, ring, {}, Layout::word, true, true);
        db.enable_reclaim_packing(split);
        size_t pages = 0;
        for (auto& group : groups) {
            std::vector<Record> batch;
            size_t total = 0;
            for (size_t bytes : group) {
                CHECK(total + 16 <= page && bytes >= 276 && bytes <= 8468);
                total += bytes;
                const char id = char(all.size());
                batch.push_back({std::string(256,id), std::string(bytes-276,id), id%2 ? 300u : 0u});
                all.push_back(batch.back());
            }
            db.batch(batch);
            db.commit();
            pages += (total + page - 1) / page;
        }
        CHECK(db.ring_extents() == groups.size() && db.pages() == pages);
        db.checkpoint();
        db.maintain(100, 4);
        auto stats = db.ring_stats;
        CHECK(!db.copying() && stats.scanned == groups.size());
        CHECK(stats.relocated == db.pages() && stats.relocated >= minimum_pages(all));
        CHECK(stats.relocated + stats.packed_pages_saved == pages);
        CHECK(stats.repack_shrunk_pages <= stats.repack_splits);
        CHECK(db.ring_extents() + stats.packed_pages_saved - stats.repack_shrunk_pages == groups.size());
        CHECK(split || (!stats.repack_splits && !stats.repack_shrunk_pages));
        Engine cold(disk, 64, false, ring, {}, Layout::standard, true);
        CHECK(cold.size() == all.size() && cold.pages() == db.pages() && cold.indexed_pages() == db.indexed_pages());
        for (const auto& r : all) {
            for (auto* image : {&db, &cold}) {
                auto got = image->get(r.key, 299);
                CHECK(got && got->value == r.value && got->expires == r.expires);
                CHECK(bool(image->get(r.key, 300)) == !r.expires);
            }
        }
        return stats;
    };
    const std::vector<std::vector<size_t>> groups(3, std::vector<size_t>(6, 404));
    auto previous = exercise(groups, false);
    auto packed = exercise(groups, true);
    CHECK(previous.relocated == 3 && packed.relocated == 2 && packed.repack_splits == 1);
    CHECK(!packed.repack_shrunk_pages && packed.packed_pages_saved == 1);
    // The third header cannot follow the pending page. Moving one
    // record leaves a shorter one- or two-page suffix. Test both sides
    // of an exact fit and of the suffix's page boundary.
    for (size_t tail : {3692, 3693, 7788, 7789}) {
        for (size_t prefix : {3692, 3693}) {
            auto r = exercise({{prefix}, {404,404,tail}}, true);
            CHECK(r.repack_splits == size_t(prefix == 3692));
            CHECK(r.repack_shrunk_pages == size_t(prefix == 3692 && (tail == 3692 || tail == 7788)));
        }
    }
    std::mt19937 rng(77899);
    for (int round = 0; round < 256; ++round) {
        std::vector<std::vector<size_t>> batches(4);
        for (auto& batch : batches) {
            size_t total = 0;
            while (total + 16 <= page && batch.size() < 10 && rng()%5) {
                auto n = 276 + rng()%768;
                batch.push_back(n);
                total += n;
            }
            if (total + 16 <= page)
                batch.push_back(276 + rng()%8193);
        }
        exercise(batches, true);
    }
}

static void trim_churn(bool pack_appends, bool records = false) {
    constexpr auto ring = Engine::Format::ring;
    using Layout = Engine::RingIndex;
    constexpr Layout layouts[]{Layout::standard, Layout::compact, Layout::dense, Layout::word};
    Disk disk;
    disk.blocks = 193;
    disk.stable.resize(disk.blocks * page);
    disk.cache = disk.stable;
    std::mt19937 rng(19031);
    std::map<std::string, Record> expected;
    uint64_t now = 0, trimmed = 0, wraps = 0, copied = 0;
    auto verify = [&](Engine& db) {
        for (int i = 0; i < 24; ++i) {
            auto key = std::to_string(i);
            auto got = db.get(key, now);
            auto it = expected.find(key);
            if (it == expected.end() || (it->second.expires && it->second.expires <= now)) {
                CHECK(!got);
            } else {
                CHECK(got && got->value == it->second.value && got->expires == it->second.expires);
            }
        }
    };
    // Alternate replay layouts, mix shared pages with singleton extents,
    // and reuse old physical head and continuation pages many times.
    for (int lap = 0; lap < 16; ++lap) {
        Engine db(disk, 32, lap == 0, ring, {}, layouts[lap%4], lap%2, true);
        db.enable_reclaim_packing(records);
        if (pack_appends)
            db.enable_append_packing();
        db.configure_ring_cache(24, lap >= 8);
        verify(db);
        for (int group = 0; group < 100; ++group) {
            ++now;
            const int width = 1 + rng()%5;
            for (int j = 0; j < width; ++j) {
                auto key = std::to_string(rng()%24);
                if (rng()%9 == 0) {
                    db.put({key, "", 0, true});
                    expected.erase(key);
                } else {
                    constexpr size_t sizes[]{0, 18, 500, 4064, 4080, 4096, 8010, 8192};
                    auto data = std::string(sizes[rng()%8], char(rng()));
                    Record entry{key, data, rng()%7 ? 0 : now+3};
                    db.put(entry);
                    expected[key] = entry;
                }
            }
            db.commit();
            if (group == 42)
                db.checkpoint();
            while (db.copying() || db.needs_cleaning())
                db.maintain(now, 4);
            if (group%10 == 9)
                verify(db);
        }
        trimmed += db.ring_stats.trim_pages;
        wraps += db.ring_stats.wraps;
        copied += db.ring_stats.relocated;
    }
    Engine final(disk, 32, false, ring);
    verify(final);
    CHECK(trimmed > 500 && wraps > 20 && copied > 100);
}

static void trim_tests() {
    constexpr auto ring = Engine::Format::ring;
    using Layout = Engine::RingIndex;
    const std::string key(256, '\0'), full(8192, 'x');
    {
        Disk disk;
        Engine db(disk, 64, true, ring, {}, Layout::word, true, true);
        CHECK(db.prefix_bytes() == 256);
        // The oldest key pins eleven obsolete extents. Replay must
        // reconstruct their widths without trusting new RAM metadata.
        for (int i = 0; i < 12; ++i) {
            db.put({std::to_string(i), std::string(i%3*page, 'x')});
            db.commit();
        }
        for (int i = 1; i < 12; ++i) {
            db.put({std::to_string(i), "new"});
            db.commit();
        }
        CHECK(db.pages() == 35 && db.ring_stats.trim_commits == 0);
        Engine reopened(disk, 64, false, ring, {}, Layout::dense, false, true);
        reopened.configure_ring_cache(64);
        reopened.put({"0", "new"});
        reopened.commit();
        CHECK(reopened.ring_stats.trim_extents == 8 && reopened.ring_stats.trim_pages == 15 &&
              reopened.ring_extents() == 16 && reopened.pages() == 21);
        reopened.put({"more", "end"});
        reopened.commit();
        CHECK(reopened.ring_stats.trim_extents == 12 && reopened.pages() == 13);
        Engine cold(disk, 64, false, ring);
        CHECK(cold.pages() == 13 && cold.size() == 13 && !cold.prefix_bytes());
        for (int i = 0; i < 12; ++i)
            CHECK(cold.get(std::to_string(i), 0)->value == "new");
    }
    {
        Disk disk;
        Engine db(disk, 32, true, ring, {}, Layout::compact, true, true);
        db.batch({{"first", "a"}, {"second", "b"}, {key, full, 200}});
        db.commit();
        db.put({"first", "c"});
        db.commit();
        CHECK(!db.ring_stats.trim_pages && db.pages() == 4);
        Engine again(disk, 32, false, ring, {}, Layout::word, false, true);
        again.put({"second", "", 0, true});
        again.commit();
        CHECK(!again.ring_stats.trim_pages && again.get(key, 199)->value == full);
        again.checkpoint();
        again.put({"first", "d"});
        again.commit();
        CHECK(!again.ring_stats.trim_pages);
        while (again.copying())
            again.maintain(200, 1);
        CHECK(again.size() == 1 && !again.get(key, 0) && !again.ring_stats.trim_commits);
        Engine cold(disk, 32, false, ring);
        CHECK(cold.get("first", 0)->value == "d" && !cold.get("second", 0) && !cold.get(key, 0));
    }
    for (size_t gap = 0; gap <= 2; ++gap) {
        Disk disk;
        disk.blocks = 32 + gap;
        Engine db(disk, 8, true, ring, {}, Layout::word, true, true);
        db.configure_ring_cache(16);
        for (int i = 0; i < 121; ++i) {
            std::string data(8192, char(i));
            db.put({key, data});
            db.commit();
            CHECK(db.pages() == 3 && !db.gap_pages() && db.ring_extents() == 1 &&
                  db.get(key, 0)->value == data && db.indexed_pages() == 3);
        }
        CHECK(db.ring_stats.trim_pages == 360 && db.ring_stats.trim_commits == 120 &&
              db.ring_stats.released_padding == 12*gap && db.ring_stats.wraps == 12);
        db.put({key, "", 0, true});
        db.commit();
        CHECK(db.size() == 0 && !db.pages() && !db.ring_extents());
        Engine cold(disk, 8, false, ring);
        CHECK(cold.size() == 0 && !cold.pages());
    }
}

static std::string encode_wire(const Record& r) {
    auto add = [](std::string& s, uint64_t v, int n) {
        for (int i = 0; i < n; ++i)
            s.push_back(char(v >> (8 * i)));
    };
    std::string out("TDR1");
    add(out, r.key.size(), 2);
    add(out, r.deleted ? 65535 : r.value.size(), 2);
    add(out, r.expires, 8);
    out += r.key;
    if (!r.deleted)
        out += r.value;
    add(out, crc32c::compute(out), 4);
    return out;
}

static void expect_extent_mismatch(auto fn) {
    bool failed = false;
    try {
        fn();
    } catch (const std::runtime_error& e) {
        CHECK(View(e.what()) == "record extent mismatch");
        failed = true;
    }
    CHECK(failed);
}

static void indexed_record_validation() {
    struct Case {
        Engine::Format format;
        Engine::RingIndex index;
    };
    const std::vector<Case> cases{
        {Engine::Format::banks, Engine::RingIndex::standard},
        {Engine::Format::ring, Engine::RingIndex::standard},
        {Engine::Format::ring, Engine::RingIndex::word},
    };
    for (auto [format, index] : cases) {
        for (bool packed : {false, true}) {
            for (int kind = 0; kind < 4; ++kind) {
                Disk disk;
                Engine db(disk, 32, true, format, {}, index);
                const uint64_t orig_exp = kind == 2 ? 500u : 0u;
                const std::string orig_val(64, 'v');
                if (packed)
                    db.put({"lead", "lead-val", 0});
                db.put({"target", orig_val, orig_exp});
                db.commit();
                const Disk clean = disk;
                auto plan = db.plan_get("target");
                CHECK(plan && plan->pages == 1);
                const size_t off = position(plan->address) % page;
                CHECK(packed ? off > 0 : off == 0);

                Record corrupt{"target", orig_val, orig_exp, false};
                if (kind == 0) {
                    corrupt.value.clear();
                    corrupt.expires = 0;
                    corrupt.deleted = true;
                } else if (kind == 1) {
                    corrupt.expires = 500;
                } else if (kind == 2) {
                    corrupt.expires = 0;
                } else {
                    corrupt.value.assign(700, 'w');
                }
                const auto wire = encode_wire(corrupt);
                CHECK(off + wire.size() <= page);
                auto page_at = plan->block * page;
                std::memset(disk.cache.data() + page_at + off, 0, page - off);
                std::memcpy(disk.cache.data() + page_at + off, wire.data(), wire.size());
                disk.stable = disk.cache;

                expect_extent_mismatch([&] { (void)db.get("target", 10); });
                PageViews views{};
                views[0] = View(disk.cache).substr(page_at, page);
                expect_extent_mismatch([&] { (void)db.inspect_get(*plan, "target", 10, views); });
                expect_extent_mismatch([&] {
                    (void)db.inspect_record(*plan, "target", 10, views[0].substr(off));
                });
                expect_extent_mismatch([&] {
                    (void)db.multi_get(packed ? std::vector<View>{"lead", "target"}
                                              : std::vector<View>{"target"},
                                       10);
                });
                expect_extent_mismatch([&] { db.visit_committed([](const Record&) {}); });

                const auto epoch = db.epoch();
                const auto barriers = disk.barriers;
                const auto desc0 = disk.read(0), desc1 = disk.read(1);
                db.checkpoint();
                expect_extent_mismatch([&] {
                    while (db.copying())
                        db.maintain(10, 4);
                });
                // Failure must fence before publishing a new descriptor.
                CHECK(db.epoch() == epoch && disk.barriers == barriers);
                CHECK(disk.read(0) == desc0 && disk.read(1) == desc1);

                // Restoring the damaged page leaves uncommitted tail bytes
                // ignored on cold reopen.
                Disk restored = disk;
                std::memcpy(restored.cache.data() + page_at, clean.cache.data() + page_at, page);
                restored.stable = restored.cache;
                Engine reopened(restored, 32, false, format, {}, index);
                CHECK(reopened.epoch() == epoch);
                auto recovered = reopened.get("target", 10);
                CHECK(recovered && recovered->value == orig_val && recovered->expires == orig_exp);
                if (packed)
                    CHECK(reopened.get("lead", 10)->value == "lead-val");

                // Cold reopen of the mutated log reflects the valid on-disk record.
                Engine mutated(disk, 32, false, format, {}, index);
                CHECK(mutated.epoch() == epoch);
                auto after = mutated.get("target", 10);
                if (kind == 0)
                    CHECK(!after);
                else
                    CHECK(after && after->value == corrupt.value && after->expires == corrupt.expires);
            }
        }
    }
}

int main(int argc, char**) {
    indexed_record_validation();
    trim_tests();
    trim_churn(false);
    trim_churn(true);
    trim_churn(true, true);
    append_packing();
    reclaim_records();
    for (auto layout : {Engine::RingIndex::standard, Engine::RingIndex::compact, Engine::RingIndex::dense,
                        Engine::RingIndex::word})
        headroom(layout);
    try {
        Disk disk;
        Engine invalid(disk, 8, true, Engine::Format::banks, {}, Engine::RingIndex::standard, true);
        CHECK(false);
    } catch (const std::invalid_argument&) {
    }
    conditional_batch(Engine::Format::banks);
    conditional_batch(Engine::Format::ring);
    replay_windows(Engine::Format::banks);
    for (size_t gap = 0; gap <= 2; ++gap)
        replay_windows(Engine::Format::ring, gap);
    namespace_layout();
    checkpoint_steps();
    reserved_checkpoints();
    durable_page_boundaries();
    Disk d;
    Engine db(d, 100, true);
    db.put({"key", "old"});
    db.commit();
    for (int cut = 0; cut <= 4; ++cut) {
        Disk copy = d;
        Engine e(copy, 100);
        copy.cut = cut;
        try {
            e.put({"key", "new"});
            e.commit();
            CHECK(cut == 4);
        } catch (const std::runtime_error& x) {
            CHECK(View(x.what()) == "power cut");
        }
        copy.cache = copy.stable;
        Engine recovered(copy, 100);
        CHECK(recovered.get("key", 0)->value == (cut == 4 ? "new" : "old"));
    }
    db.put({"key", "new"});
    db.commit();
    auto backup = d;
    backup.cache[page + 10] ^= 1;
    CHECK(Engine(backup, 100).get("key", 0)->value == "old");
    Disk bad = d;
    bad.cache[page * 2 + 16] ^= 1;
    try {
        Engine broken(bad, 100);
        CHECK(false);
    } catch (const std::runtime_error& e) {
        CHECK(View(e.what()) == "record CRC32C");
    }
    db.put({"short", "v", 100});
    CHECK(db.get("short", 99) && !db.get("short", 100));
    db.maintain(100, 130);
    CHECK(db.size() == 1);
    db.checkpoint();
    db.maintain(100, 70);
    db.put({"key", "during"});
    db.put({"other", "foo"});
    db.put({"other", "", 0, true});
    db.maintain(100, 100);
    CHECK(!db.copying() && db.cleaned == 1);
    Engine recovered(d, 100);
    CHECK(recovered.get("key", 0)->value == "during" && recovered.size() == 1);
    Disk small;
    small.blocks = 32;
    Engine full(small, 20, true);
    for (int i = 0; i < 14; ++i) {
        full.put({std::to_string(i), std::string(4074, 'x')});
        full.commit();
    }
    full.maintain(10, 100);
    CHECK(full.cleaned == 1 && !full.needs_cleaning());
    for (int i = 0; i < 10; ++i)
        full.maintain(10, 100);
    CHECK(full.cleaned == 1);
    try {
        full.put({"overflow", std::string(4096, 'x')});
        CHECK(false);
    } catch (const Full&) {
    }
    full.put({"0", "", 0, true});
    full.commit();
    full.maintain(10, 100);
    CHECK(full.cleaned == 2 && full.size() == 13 && !full.get("0", 10));
    full.put({"extra", "v"});
    full.commit();
    Engine check(small, 20);
    CHECK(check.get("extra", 10)->value == "v" && check.size() == 14);
    char path[] = "/tmp/tower-test-XXXXXX";
    CHECK(mkdtemp(path));
    std::string file = std::string(path) + "/db";
    offline_export(file);
    std::map<std::string, std::string> model;
    std::mt19937 rng(44);
    for (int i = 0; i < 12; ++i) {
        auto disk = open_file(file, 2049, argc > 1, OpenMode::regular, true);
        Engine e(*disk, 128, i == 0);
        CHECK(e.size() == model.size());
        for (auto& [k, v] : model)
            CHECK(e.get(k, 0)->value == v);
        for (int j = 0; j < 600; ++j) {
            auto k = std::to_string(rng() % 100);
            if (rng() % 5 == 0) {
                model.erase(k);
                e.put({k, "", 0, true});
            } else {
                auto& v = model[k];
                v.assign(j % 5 == 0 ? 8192 : rng() % 600, char(rng()));
                e.put({k, v});
                CHECK(e.get(k, 0)->value == v);
            }
            if (j % 151 == 0)
                e.periodic();
            if (j % 200 == 0)
                e.checkpoint();
            if (e.copying())
                e.maintain(0, 4);
        }
        e.commit();
    }
    unlink(file.c_str());
    rmdir(path);
}
