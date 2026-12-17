// SPDX-License-Identifier: BUSL-1.1
// Deterministic steady population. A different quarter leaves each round.
#include "engine.hpp"
#include <algorithm>
#include <cstring>
#include <iostream>

using namespace tower;

namespace {
void require(bool ok) {
    if (!ok)
        throw std::runtime_error("circular churn mismatch");
}
struct Memory final : Device {
    std::string bytes;
    explicit Memory(size_t span) {
        blocks = span + 2;
        bytes.resize(blocks * page);
    }
    void transfer(uint64_t block, char* p, size_t count, bool write) override {
        require(block < blocks && count && count <= blocks - block);
        auto dst = bytes.data() + block * page;
        if (write)
            std::memcpy(dst, p, count * page);
        else
            std::memcpy(p, dst, count * page);
    }
    void sync() override {}
};
std::string bytes(size_t id, size_t length) {
    std::string result(length, char(id));
    for (size_t j = 0; j < 8; ++j)
        result[j] = char(id >> (j * 8));
    return result;
}
void run(size_t live, size_t rounds, bool ttl) {
    constexpr auto ring = Engine::Format::ring;
    const auto batch = live / 4, slots = live + batch;
    Memory io(live * 32 / 9); // 84.4% live, three pages per record.
    Engine db(io, live, true, ring);
    auto expiry = [&](size_t i) { return ttl ? i / batch + 1 : size_t{0}; };
    auto add = [&](size_t i) {
        db.put({bytes(i, 256), bytes(i, 8192), expiry(i)});
        db.commit();
    };
    for (size_t i = 0; i < live; ++i)
        add(i);
    for (size_t turn = 0; turn <= rounds; ++turn) {
        size_t first = turn * batch;
        if (turn) {
            if (!ttl)
                for (size_t i = first - batch; i < first; ++i) {
                    db.put({bytes(i, 256), "", 0, true});
                    db.commit();
                }
            db.checkpoint();
            while (db.copying())
                db.maintain(turn, 4);
            require(db.size() == live - batch && db.expired == (ttl ? first : 0));
            for (size_t i = first - batch; i < first; ++i) {
                require(!db.get(bytes(i, 256), turn));
                add(live + i);
            }
        }
        require(db.size() == live && db.pages() - db.gap_pages() == 3 * live);
        // Exercise every possible first slot exactly once.
        std::vector<size_t> probes;
        for (size_t h = 0; h < slots; ++h)
            probes.push_back(db.miss_probes(h));
        std::sort(probes.begin(), probes.end());
        std::cout << (ttl ? "expiry" : "delete") << " turn=" << turn << " live=" << live
                  << " slots=" << slots << " deleted=" << db.deleted_slots()
                  << " median=" << probes[(slots-1)/2] << " p99=" << probes[(slots*99+99)/100-1]
                  << " max=" << probes.back() << " pages_written=" << io.writes
                  << " wraps=" << db.ring_stats.wraps << '\n';
    }
    Engine reopened(io, live, false, ring);
    const auto first = rounds * batch;
    require(reopened.size() == live && db.ring_stats.wraps >= rounds * 3 / 4);
    for (size_t i = 0; i < first + live; ++i) {
        for (auto engine : {&db, &reopened}) {
            auto r = engine->get(bytes(i, 256), rounds);
            if (i < first)
                require(!r);
            else
                require(r && r->expires == expiry(i) && r->value == bytes(i, 8192));
        }
    }
}
} // namespace

int main(int argc, char** argv) {
    bool full = argc == 2 && View(argv[1]) == "--full";
    if (argc != 1 && !full)
        return 2;
    for (bool ttl : {false, true})
        run(full ? 4096 : 256, 16, ttl);
}
