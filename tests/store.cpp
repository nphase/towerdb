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
    const bool word = choice == Layout::word_linear;
    Index index(514, choice, word ? (1ULL << 33) - 1 : max_bank_bytes / page);
    CHECK(index.bytes() == index.slots() * (word ? 8 : choice == Layout::dense_linear ? 9 :
                                           choice == Layout::compact_linear ? 10 : 12));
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
    const auto highest = word ? location(((1ULL << 33)-1)*page-32, 32, 1) : Index::location_mask;
    index.set(find(5), highest);
    CHECK(index.address(find(highest)) == highest);
    index.erase(find(highest));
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

    // All keys share both fingerprint and origin. Some slots reach
    // saturation and must retain their markers until the next reset.
    for (size_t id = 2; id < 516; ++id)
        index.set(find(id), id);
    for (size_t id = 2; id < 515; ++id) {
        index.erase(find(id));
        CHECK(find(515).found);
        CHECK(index.lookup(home, [](auto addr) { return addr == 515; }).found);
    }
    index.erase(find(515));
    const auto marked = word ? 514u-63 : 3u;
    CHECK(index.deleted() == marked && find(515).probes == marked+1);
    index.clear();
    CHECK(!index.deleted() && find(515).probes == 1);
    // Consecutive occupied homes with identical tags. A reader can
    // stop at its own slot. A writer still needs the first free one.
    for (size_t i = 0; i < 10; ++i) {
        auto h = (home+i) % index.slots();
        index.set(index.find(h, [](auto) { return false; }), i+2);
    }
    auto miss = index.lookup(home, [](auto) { return false; });
    CHECK(!miss.found && miss.pos == index.slots() && miss.probes == 1);
    auto write = find(123);
    CHECK(!write.found && write.probes == 11);
    index.set(write, 123);
    CHECK(index.lookup(home, [](auto id) { return id == 123; }).probes == 11);
    index.erase(find(2));
    CHECK(index.lookup(home, [](auto id) { return id == 123; }).found);
    index.erase(find(123));
    CHECK(index.lookup(home, [](auto) { return false; }).probes == 1);
    for (auto layout : {Layout::linear, Layout::bucket4}) {
        Index other(1, layout);
        auto missing = other.find(0, [](auto) { return false; });
        other.set(missing, UINT64_MAX);
        CHECK(other.at(missing.pos) == UINT64_MAX);
    }
}

static void dense_geometry() {
    for (unsigned bits = 43; bits <= 51; ++bits) {
        const auto span = (1ULL << (bits - 12)) - 1;
        Index db(34, Layout::dense_linear, span);
        CHECK(db.slots() == 40 && db.bytes() == 360 && db.tag_bits() == 59 - bits);
        // A full fingerprint in the unused offset bits must survive
        // path updates, tombstones and reuse across slot zero.
        constexpr uint64_t hash = (0xffffULL << 32) + 39;
        auto home = hash - (hash % 40);
        const auto h = home + 39;
        CHECK((h >> 32) == 65535);
        for (unsigned i = 0; i < read_ends.size(); ++i) {
            for (uint64_t expires : {0, 1}) {
                const auto address = location((span - 3)*page, read_ends[i], expires);
                auto p = db.find(h, [](auto) { return false; });
                CHECK(p.tag == (1u << db.tag_bits()) - 1 && p.home == 39);
                db.set(p, address);
                CHECK(db.at(p.pos) == address);
            }
        }
        for (unsigned i = 0; i < read_ends.size(); ++i) {
            auto addr = location((span - 3)*page, read_ends[i], 0);
            auto p = db.find(h, [=](auto a) { return a == addr; });
            CHECK(p.found);
            db.erase(p);
            auto next = db.find(h, [=](auto a) { return a == (addr | has_ttl); });
            CHECK(next.found);
        }
        auto last = location(span*page-20, 20, 1);
        auto vacant = db.find(h, [](auto) { return false; });
        CHECK(vacant.pos == 39);
        db.set(vacant, last);
        CHECK(db.at(39) == last);
        if (bits < 51) {
            bool rejected = false;
            try {
                db.set(db.find(h, [](auto) { return false; }), (1ULL << bits) | 2);
            } catch (const std::invalid_argument&) {
                rejected = true;
            }
            CHECK(rejected && db.deleted() == 7);
            Index next(34, Layout::dense_linear, span + 1);
            CHECK(next.tag_bits() + 1 == db.tag_bits());
        }
    }
}

static void word_geometry() {
    const auto layout = Layout::word_linear;
    for (uint64_t bad : {uint64_t{0}, uint64_t{1} << 33}) {
        try {
            Index invalid(35, layout, bad);
            CHECK(false);
        } catch (const std::invalid_argument&) {
        }
    }
    for (unsigned bits = 37; bits <= 45; ++bits) {
        const auto span = (1ULL << (bits - 12)) - 1;
        Index index(35, layout, span);
        CHECK(index.slots() == 40 && index.bytes() == 320 && index.tag_bits() == 53 - bits);
        if (bits < 45)
            CHECK(Index(35, layout, span+1).tag_bits() + 1 == index.tag_bits());
        const auto tag_home = [](uint64_t prefix) {
            auto h = prefix << 32;
            return h + 39 - h % 40;
        };
        auto h = tag_home(65535), other = tag_home((1u << index.tag_bits())-1);
        auto absent = [](auto) { return false; };
        for (auto end : read_ends) {
            for (uint64_t ttl : {0, 1}) {
                index.clear();
                auto pos = (span - 3)*page;
                auto addr = location(pos, end, ttl);
                auto shared = location(pos+28, end-28, ttl);
                auto p = index.find(h, absent);
                CHECK(p.pos == 39 && p.tag == 65535);
                index.set(p, addr);
                index.set(index.find(other, absent), shared);
                size_t seen = 0;
                auto q = index.lookup(other, [&](uint64_t a) { ++seen; return a == shared; });
                CHECK(q.found && q.pos == 0 && seen == (h == other ? 2u : 1u));
                index.erase(index.find(h, [=](auto a) { return a == addr; }));
                CHECK(index.deleted() == 1 && index.at(0) == shared);
                index.erase(index.find(other, [=](auto a) { return a == shared; }));
                CHECK(index.deleted() == 0);
                index.set(index.find(h, absent), shared);
                auto move = index.find(h, [=](auto a) { return a == shared; });
                CHECK(move.found && move.tag == 65535);
                index.set(move, addr);
                CHECK(index.at(39) == addr && index.lookup(h, [=](auto a) { return a == addr; }).found);
                index.set(index.find(h, [=](auto a) { return a == addr; }), shared);
                CHECK(index.at(39) == shared);
            }
        }
        index.clear();
        auto final = location(span * page - 20, 20, 1);
        index.set(index.find(h, absent), final);
        CHECK(index.at(39) == final);
        try {
            index.set(index.find(h, absent), (1ULL << bits) + 2);
            CHECK(false);
        } catch (const std::invalid_argument&) {
        }
        CHECK(index.at(0) == 0 && index.deleted() == 0);
    }
}

static void lookup_churn(Layout layout) {
    // Replace one in a full set of 1,024 live keys at a time. This
    // changes the homes, tags and lengths of probe paths under churn.
    Index index(1024, layout, 6'250'437'158);
    std::mt19937_64 rng(1919);
    std::array<uint64_t, 1024> keys{};
    const auto match = [](uint64_t id) { return [=](uint64_t addr) { return addr == id+2; }; };
    for (size_t i = 0; i < keys.size(); ++i) {
        keys[i] = rng();
        index.set(index.find(keys[i], match(i)), i+2);
    }
    for (unsigned step = 0; step < 100'000; ++step) {
        auto i = rng() % keys.size();
        auto old = index.lookup(keys[i], match(i));
        CHECK(old.found && index.address(old) == i+2);
        index.erase(old);
        CHECK(!index.lookup(keys[i], match(i)).found);
        keys[i] = rng();
        auto read = index.lookup(keys[i], match(i));
        auto write = index.find(keys[i], match(i));
        CHECK(!read.found && !write.found && read.probes <= write.probes);
        index.set(write, i+2);
    }
    for (size_t i = 0; i < keys.size(); ++i)
        CHECK(index.lookup(keys[i], match(i)).found);
}

int main() {
    dense_geometry();
    word_geometry();
    for (auto layout : {Layout::counted_linear, Layout::compact_linear, Layout::dense_linear, Layout::word_linear})
        lookup_churn(layout);
    counted_paths(Layout::counted_linear);
    counted_paths(Layout::compact_linear);
    counted_paths(Layout::dense_linear);
    counted_paths(Layout::word_linear);
    for (auto layout : {Layout::linear, Layout::bucket4, Layout::counted_linear, Layout::compact_linear,
                        Layout::dense_linear}) {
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
