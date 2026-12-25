// SPDX-License-Identifier: BUSL-1.1
#include "reactor_media.hpp"
#include "repack_window.hpp"
#include <random>

using namespace tower;
using namespace tower::testing;

namespace {
size_t verify(const std::vector<size_t>& lengths, size_t original) {
    RepackWindow plan;
    if (!plan.plan(lengths, original))
        return original;
    std::vector<bool> seen(lengths.size());
    size_t pages = 0;
    for (size_t i = 0; i < plan.extents(); ++i) {
        size_t n = 0;
        plan.visit(i, [&](size_t j) {
            require(j < seen.size() && !seen[j] && n + 16 <= page);
            seen[j] = true;
            n += lengths[j];
        });
        require(n && n <= 3 * page);
        pages += (n + page - 1) / page;
    }
    require(std::all_of(seen.begin(), seen.end(), [](bool b) { return b; }));
    require(pages == plan.page_count() && pages < original);
    return pages;
}

void layouts() {
    require(verify({2600, 2600, 1496, 1496}, 3) == 2);
    require(verify({8193, 4080}, 4) == 3);
    require(verify({8193, 4081}, 4) == 4);
    require(verify({4097, 4080, 4096}, 4) == 3);
    require(verify({4096, 4096}, 2) == 2);
    require(verify(std::vector<size_t>(128, 32), 2) == 1);
    require(verify(std::vector<size_t>(129, 25), 2) == 2);
    require(verify({19, 200}, 2) == 2);
    require(verify({20, 3 * page + 1}, 6) == 6);
    require(verify({220, 300}, 13) == 13);
    std::mt19937 random(273);
    unsigned improved = 0;
    for (int trial = 0; trial < 10000; ++trial) {
        std::vector<size_t> records;
        size_t original = 0;
        while (records.size() < 128) {
            const size_t bytes = 20 + random() % (random() % 4 ? 1500 : 8449);
            size_t n = (bytes + page - 1) / page;
            if (n + original > 12)
                break;
            original += n;
            records.push_back(bytes);
        }
        improved += verify(records, original) < original;
    }
    require(improved > 5000);
}

void relocate(bool trim, bool manual, bool spill) {
    Media io;
    constexpr auto ring = Engine::Format::ring;
    Engine db(io, 512, true, ring, {}, Engine::RingIndex::word, false, trim);
    db.enable_reclaim_packing(true, false, true);
    auto key = [](size_t i) { return std::to_string(i); };
    auto value = [&](size_t i) {
        const size_t size = spill ? (i == 0 ? 8193 : i == 1 ? 4080 : 3000)
                                  : (i < 2 ? 2600 : i < 4 ? 1496 : 3000);
        return std::string(size - 20 - key(i).size(), char(i));
    };
    for (size_t i = 0; i < 190; ++i) {
        db.put({key(i), value(i), i == 0 ? 2123u : i == 7 ? 999u : 0u});
        db.commit();
    }
    db.put({key(6), "new"});
    db.commit();
    require(db.needs_cleaning());
    if (manual)
        db.checkpoint();
    VirtualClock::State clock{1, 1000};
    BasicReactor<VirtualClock> r(io, db, nullptr, "durable", 10, 2, true, true, {clock},
                                  true, 1, true, false, false, false, true, true);
    r.enable_reclaim_by_page();
    r.enable_reclaim_reuse();
    io.forbid_sync = true;
    r.advance();
    for (int i = 0; i < 64 && io.current_stage() != AsyncCommit::Stage::final_flush; ++i)
        r.advance();
    auto& stats = db.ring_stats;
    require(io.current_stage() == AsyncCommit::Stage::final_flush);
    require(!stats.window_pages_saved && !stats.repacked_windows && !stats.packed_pages_saved);
    r.shutdown();
    require(r.reclaim_commits == 1 && stats.repacked_windows == !manual && stats.window_pages_saved == !manual);
    require(stats.packed_pages_saved == size_t(!spill) + !manual);
    require(db.checkpoints.retired_pages == (manual ? (spill ? 6 : 4) : 12));
    io.forbid_sync = false;
    Engine reopened(io, 512, false, ring);
    for (size_t i = 0; i < 190; ++i) {
        auto record = reopened.get(key(i), 998);
        if (i == 7 && !manual)
            require(!record);
        else {
            require(record && record->value == (i == 6 ? "new" : value(i)));
            require(record->expires == (i == 0 ? 2123u : i == 7 ? 999u : 0u));
        }
    }
}
} // namespace

int main() {
    layouts();
    for (bool trim : {false, true})
        for (bool manual : {false, true})
            for (bool spill : {false, true})
                relocate(trim, manual, spill);
}
