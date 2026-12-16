// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
#include <iostream>
#include <filesystem>
#include <charconv>
using namespace tower;

int main(int argc, char** argv) try {
    if (argc < 4 ||
        !((View(argv[1]) == "verify" && argc == 4) || (View(argv[1]) == "copy" && argc == 5)))
        throw std::invalid_argument(
            "towerctl verify FILE MAX_KEYS | towerctl copy FILE MAX_KEYS NEW_FILE");
    View arg = argv[3];
    size_t keys = 0;
    auto r = std::from_chars(arg.data(), arg.data() + arg.size(), keys);
    if (r.ec != std::errc{} || r.ptr != arg.data() + arg.size() || !keys)
        throw std::invalid_argument("invalid capacity");
    auto pages = std::filesystem::file_size(argv[2]) / page;
    auto d = open_file(argv[2], pages, false, OpenMode::existing);
    Engine source(*d, keys);
    std::cout << "format=TOWER001 generation=" << source.epoch() << " pages=" << source.pages()
              << " indexed=" << source.size() << std::endl;
    if (argc == 5) {
        auto target = open_file(argv[4], pages, false, OpenMode::create);
        Engine dest(*target, keys, true);
        source.visit([&](Record rec) { dest.put(std::move(rec)); });
        dest.commit();
        Engine check(*target, keys);
        if (check.size() != source.size())
            throw std::runtime_error("count mismatch");
        source.visit([&](Record rec) {
            auto v = check.get(rec.key, 0);
            if (!v || v->value != rec.value || v->expires != rec.expires)
                throw std::runtime_error("copy verification failed");
        });
        std::cout << "copy verified" << std::endl;
    }
} catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
}
