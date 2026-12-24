// SPDX-License-Identifier: BUSL-1.1
#include "store.hpp"
#include <random>
#include <stdexcept>
#include <unordered_map>

using namespace tower;
#define CHECK(expr)                                                                                \
    do {                                                                                           \
        if (!(expr))                                                                               \
            throw std::runtime_error(#expr);                                                       \
    } while (0)

template <class F> void rejects(F f) {
    try {
        f();
    } catch (const std::length_error&) {
        return;
    }
    throw std::runtime_error("expected length_error");
}

void exercise(Layout layout) {
    Store s(2, [](View) -> uint64_t { return 2; }, layout);
    std::string k(256, '\0'), v(8192, '\xff');
    s.put("", "");
    s.put(k, v);
    rejects([&] { s.put(k + "!", ""); });
    rejects([&] { s.put(k, v + "!"); });
    rejects([&] { s.put("third", ""); });
    CHECK(s.get("") == "" && s.get(k) == v);
    CHECK(s.erase("") && !s.erase(""));
    s.put(k, "replacement");
    CHECK(s.size() == 1);
    s.put("third", v, Ack::durable);
    s.crash();
    CHECK(s.get(k) == "replacement" && s.get("third") == v && !s.get(""));
    s.erase(k, Ack::durable);
    s.put(k, "pending");
    s.crash();
    CHECK(!s.get(k));

    Store base(4, hash_key, layout);
    base.put("k", "old", Ack::durable);
    auto boundary = base.log_bytes();
    base.put("k", "new");
    auto bytes = base.log_bytes() - boundary;
    for (size_t i = 0; i <= bytes; ++i) {
        auto copy = base;
        copy.crash(i);
        CHECK(copy.get("k") == (i == bytes ? "new" : "old"));
        copy.put("b", "next", Ack::durable);
        copy.crash();
        CHECK(copy.get("b") == "next");
    }

    Store db(64, hash_key, layout);
    std::mt19937 rng(42);
    std::unordered_map<std::string, std::string> model;
    for (int i = 0; i < 20000; ++i) {
        auto key = std::to_string(rng() % 64);
        if (rng() % 3) {
            model[key] = std::to_string(i);
            db.put(key, model.at(key));
        } else {
            CHECK(db.erase(key) == bool(model.erase(key)));
        }
        if (i % 1000 == 999) {
            db.flush();
            db.crash();
            CHECK(db.size() == model.size());
            for (auto& [id, value] : model)
                CHECK(db.get(id) == value);
        }
    }
}

static void counted_paths(Layout choice) {
    Index index(514, choice);
    CHECK(index.bytes() == index.slots() * (choice == Layout::compact_linear ? 10 : 12));
    const auto home = index.slots() - 2;
    auto find = [&](uint64_t id) {
        return index.find(home, [=](uint64_t a) { return a == id; });
    };
    // Two crossing paths wrap around slot zero. Reusing the first hole
    // must keep its old continuation count, even after an overwrite.
    for (auto id : {2, 3, 4})
        index.set(find(id), id);
    index.erase(find(2));
    index.erase(find(3));
    CHECK(index.deleted() == 2 && find(4).found && index.at(home) == 1);
    index.set(find(5), 5);
    index.set(find(5), Index::location_mask);
    CHECK(index.address(find(Index::location_mask)) == Index::location_mask);
    index.erase(find(Index::location_mask));
    CHECK(find(4).found && index.deleted() == 2);
    index.erase(find(4));
    CHECK(!index.deleted() && find(4).probes == 1);
    bool rejected = false;
    try {
        index.set(find(6), Index::location_mask + 1);
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    CHECK(rejected && index.at(home) == 0);

    // All keys share both fingerprint and origin. Three slots reach
    // saturation and must retain their markers until the next reset.
    for (size_t id = 2; id < 516; ++id)
        index.set(find(id), id);
    for (size_t id = 2; id < 515; ++id) {
        index.erase(find(id));
        CHECK(find(515).found);
    }
    index.erase(find(515));
    CHECK(index.deleted() == 3 && find(515).probes == 4);
    index.clear();
    CHECK(!index.deleted() && find(515).probes == 1);
    for (auto layout : {Layout::linear, Layout::bucket4}) {
        Index other(1, layout);
        auto missing = other.find(0, [](auto) { return false; });
        other.set(missing, UINT64_MAX);
        CHECK(other.at(missing.pos) == UINT64_MAX);
    }
}

int main() {
    counted_paths(Layout::counted_linear);
    counted_paths(Layout::compact_linear);
    for (auto layout : {Layout::linear, Layout::bucket4, Layout::counted_linear, Layout::compact_linear}) {
        exercise(layout);
        Store collisions(100, [](View) -> uint64_t { return 0x300000001ULL; }, layout);
        for (int i = 0; i < 100; ++i)
            collisions.put(std::to_string(i), "first");
        for (int i = 0; i < 50; ++i)
            collisions.erase(std::to_string(i));
        for (int i = 50; i < 150; ++i)
            collisions.put(std::to_string(i), "last");
        collisions.flush();
        collisions.crash();
        CHECK(collisions.size() == 100);
        for (int i = 50; i < 150; ++i)
            CHECK(collisions.get(std::to_string(i)) == "last");
    }
}
