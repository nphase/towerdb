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

// Pause the first barrier after the owner has sealed the data extent.
// Promises order all access to Media, even on a single-core runner.
struct PausedMedia : Media {
    std::promise<void> started, resume;
    struct Writer : Device {
        PausedMedia& media;
        explicit Writer(PausedMedia& m) : media(m) { blocks = m.blocks; }
        void transfer(uint64_t b, char* p, size_t n, bool w) override {
            media.transfer(b, p, n, w);
        }
        void sync() override {
            if (!barriers++) {
                media.started.set_value();
                media.resume.get_future().wait();
            }
            media.sync();
        }
    };
    std::unique_ptr<Device> publisher() override {
        return std::make_unique<Writer>(*this);
    }
};

static void periodic_cut(bool failure) {
    PausedMedia media;
    {
        Engine e(media, 100, true);
        e.put({"k", "prior"});
        e.commit();
        e.put({"k", "sealed"});
        e.periodic();
        media.started.get_future().wait();
        // Force a later extent to disk before the earlier flush returns.
        e.put({"k", std::string(8192, 'x')});
        e.periodic();
        if (failure)
            media.remaining = 1; // data flush succeeds, metadata write fails
        media.resume.set_value();
        if (failure) {
            try {
                e.commit();
                throw std::runtime_error("lost async error");
            } catch (const Loss&) {
            }
        }
        // Destroy without committing later work. The outstanding future joins.
    }
    media.cache = media.stable;
    media.remaining = -1;
    Engine reopened(media, 100);
    auto saved = reopened.get("k", 0);
    if (!saved || saved->value != (failure ? "prior" : "sealed"))
        throw std::runtime_error("periodic publication crossed its boundary");
}

int main() {
    periodic_cut(false);
    periodic_cut(true);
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
