#include "store.hpp"
#include <random>
#include <stdexcept>
#include <unordered_map>

using namespace tower;
#define CHECK(expr) do { if (!(expr)) throw std::runtime_error(#expr); } while (0)

template<class F> void rejects(F f) {
    try { f(); } catch (const std::length_error&) { return; }
    throw std::runtime_error("expected length_error");
}

int main() {
    Store s(2, [](View) -> uint64_t { return 2; });
    std::string k(256, '\0'), v(8192, '\xff');
    s.put("", "");
    s.put(k, v);
    rejects([&]{ s.put(k+"!", ""); });
    rejects([&]{ s.put(k, v+"!"); });
    rejects([&]{ s.put("third", ""); });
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

    Store base(4);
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

    Store db(64);
    std::mt19937 rng(42);
    std::unordered_map<std::string,std::string> model;
    for (int i = 0; i < 20000; ++i) {
        auto key = std::to_string(rng()%64);
        if (rng()%3) {
            model[key] = std::to_string(i);
            db.put(key, model.at(key));
        } else {
            CHECK(db.erase(key) == bool(model.erase(key)));
        }
        if (i%1000 == 999) {
            db.flush();
            db.crash();
            CHECK(db.size() == model.size());
            for (auto& [id, value] : model) CHECK(db.get(id) == value);
        }
    }
}
