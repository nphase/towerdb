// Sweep all pre-operation crash boundaries and tear each commit-page write.
#include "engine.hpp"
#include <cstring>
#include <iostream>
using namespace tower;

struct Loss {};
struct Media : Device {
    std::string stable, cache;
    int remaining = -1;
    size_t tear = 0;
    Media() {
        blocks = 64;
        stable.resize(page * blocks);
        cache = stable;
    }
    bool cut() { return remaining >= 0 && remaining-- == 0; }
    void transfer(uint64_t b, char* p, size_t n, bool w) override {
        if (w) {
            if (cut()) {
                // A failed command can still persist some or all of its bytes.
                std::memcpy(stable.data() + b * page, p, std::min(tear, n * page));
                throw Loss{};
            }
            std::memcpy(cache.data() + b * page, p, n * page);
        } else
            std::memcpy(p, cache.data() + b * page, n * page);
    }
    void sync() override {
        if (cut())
            throw Loss{};
        stable = cache;
    }
};

int main() {
    Media baseline;
    Engine seed(baseline, 128, true);
    seed.put({"a", "before"});
    seed.put({"b", "before"});
    seed.put({"deleted", "live"});
    seed.commit();
    seed.checkpoint();
    seed.maintain(10, 1000);
    seed.put({"other", "committed"});
    seed.commit();
    size_t traces = 0;
    for (bool copy : {false, true})
        for (size_t tear : {0, 1, 16, 128, 512, 1024, 4092, 4095, 4096, 8192}) {
            for (int boundary = 0; boundary < 32; ++boundary) {
                Media d = baseline;
                Engine db(d, 128);
                d.remaining = boundary;
                d.tear = tear;
                bool acknowledged = false;
                try {
                    if (copy) {
                        db.checkpoint();
                        db.maintain(10, 80);
                    }
                    db.batch(
                        {{"a", std::string(8192, 'A')}, {"b", "after"}, {"deleted", "", 0, true}});
                    if (copy)
                        db.maintain(10, 1000);
                    else
                        db.commit();
                    acknowledged = true;
                } catch (const Loss&) {
                }
                d.cache = d.stable;
                d.remaining = -1;
                Engine r(d, 128);
                auto a = r.get("a", 10), b = r.get("b", 10), gone = r.get("deleted", 10),
                     other = r.get("other", 10);
                bool before = a && b && gone && a->value == "before" && b->value == "before" &&
                              gone->value == "live";
                bool after =
                    a && b && !gone && a->value == std::string(8192, 'A') && b->value == "after";
                if (!other || other->value != "committed" ||
                    !(after || (!acknowledged && before))) {
                    std::cerr << "checkpoint=" << copy << " tear=" << tear
                              << " boundary=" << boundary << std::endl;
                    return 1;
                }
                ++traces;
                if (acknowledged)
                    break;
                if (boundary == 31)
                    return 2;
            }
        }
    std::cout << traces << " publication fault traces passed" << std::endl;
}
