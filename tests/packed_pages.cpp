// SPDX-License-Identifier: BUSL-1.1
// Count the actual preload pages including padding, without using the
// client batching code or the storage engine. One row per storage owner.
#include "store.hpp"
#include <array>
#include <iostream>
#include <random>
#include <vector>

namespace {
constexpr size_t page = 4096;
size_t width(size_t id) {
    const auto slot = (id % 128) ^ (id / 128 % 128);
    return slot == 0 ? 8192 : slot <= 15 ? 512 : 128;
}

struct Owner {
    size_t keys = 0, groups = 0, pages = 0, sets = 0, large = 0;
};
struct Batch {
    size_t pairs = 0, wire = 0, used = 0;

    void seal(Owner& out) {
        out.pages += (used + page - 1) / page;
        used = 0;
    }
    void publish(Owner& out) {
        if (pairs) {
            seal(out);
            ++out.groups;
            pairs = wire = 0;
        }
    }
    void append(Owner& out, size_t value, bool pack) {
        // Two bulk strings with 3-digit lengths, except 8192.
        const auto bytes = 256 + value + 16 + (value == 8192);
        if (pairs == 32 || wire + bytes > 65536 - 32)
            publish(out);
        wire += bytes;
        ++pairs;
        ++out.keys;
        const auto record = 20 + 256 + value;
        const auto room = pack ? (page - record % page) % page : 3 * page - record;
        if (used > page - 16 || used > room)
            seal(out);
        used += record;
        if (used >= page)
            seal(out);
    }
};
} // namespace

int main(int argc, char** argv) {
    const bool pack = argc >= 2 && tower::View(argv[argc - 1]) == "--pack-appends";
    const auto profile = argc == 2 + int(pack) ? tower::View(argv[1]) : tower::View{};
    const bool pilot = profile == "--pilot", expanded = profile == "--expanded";
    const bool sparse = profile == "--sparse", spare = profile == "--spare";
    const bool windows = argc == 2 && tower::View(argv[1]) == "--window-pages";
    if (argc != 1 + int(pack) && !pilot && !windows && !expanded && !sparse && !spare)
        return 2;
    const size_t count = pilot ? 65536 : sparse ? 8650752 : expanded ? 6553600 : 4194304;
    const size_t seconds = pilot ? 5 : spare ? 150 : 60;
    const size_t commands = seconds * 16000;
    std::array<Owner, 4> owners{};
    std::array<std::array<Batch, 4>, 8> pending{};
    std::vector<uint8_t> route(count);
    std::string key(256, 0);
    for (size_t j = 8; j < key.size(); ++j)
        key[j] = char(j - 8);
    for (uint64_t id = 0; id < count; ++id) {
        for (size_t j = 0; j < 8; ++j)
            key[j] = char(id >> (j * 8));
        auto i = tower::owner_for(key, owners.size());
        route[id] = uint8_t(i);
        pending[id % 8][i].append(owners[i], width(id), pack);
    }
    for (auto& worker : pending)
        for (size_t i = 0; i < owners.size(); ++i)
            worker[i].publish(owners[i]);
    // One extent per scheduled SET is an upper bound, even when
    // publication groups straddle an arrival-second boundary.
    std::vector<std::array<size_t, 4>> upper(seconds);
    for (size_t lane = 0; lane < 16; ++lane) {
        std::mt19937 rng(42 + lane);
        for (size_t j = lane; j < commands; j += 16) {
            const auto id = (rng() % (count / 16)) * 16 + lane;
            if (rng() % 100 >= 85) {
                auto& owner = owners[route[id]];
                ++owner.sets;
                owner.large += width(id) == 8192;
                upper[j / 16000][route[id]] += width(id) == 8192 ? 3 : 1;
            }
        }
    }
    if (windows) {
        for (const auto& row : upper)
            std::cout << row[0] << ' ' << row[1] << ' ' << row[2] << ' ' << row[3] << '\n';
        return 0;
    }
    for (const auto& o : owners)
        std::cout << o.keys << ' ' << o.groups << ' ' << o.pages << ' ' << o.sets << ' ' << o.large << '\n';
}
