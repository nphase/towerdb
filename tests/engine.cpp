// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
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

int main(int argc, char**) {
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
