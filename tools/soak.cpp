// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
#include <iostream>
#include <random>
#include <chrono>
#include <unistd.h>
#include <filesystem>
using namespace tower;

int main(int argc, char** argv) try {
    uint64_t loops = argc > 1 ? std::stoull(argv[1]) : 100000;
    const bool cached = argc == 3 && View(argv[2]) == "--cache";
    if (!loops || (argc > 2 && !cached))
        return 2;
    constexpr int n = 2048;
    std::vector<std::string> model(n);
    std::mt19937_64 rng(42);
    char path[] = "/tmp/tower-soak-XXXXXX";
    if (!mkdtemp(path))
        throw std::runtime_error("temp directory");
    auto file = std::string(path) + "/work";
    auto d = open_file(file, 2048, false);
    auto e = std::make_unique<Engine>(*d, n, true);
    const size_t cache_pages = cached ? 256 : 0;
    uint64_t hits = 0, misses = 0;
    d->configure_cache(cache_pages);
    auto start = std::chrono::steady_clock::now();
    uint64_t logical = 0, checkpoints = 0, updates = 0, restarts = 0;
    for (int i = 0; i < n; ++i) {
        model[i] = std::string(128, 'a');
        e->put({std::to_string(i), model[i]});
    }
    auto verify = [&] {
        e->commit();
        logical += e->logical_bytes;
        checkpoints += e->cleaned;
        hits += d->cache_hits;
        misses += d->cache_misses;
        d->configure_cache(0);
        e = std::make_unique<Engine>(*d, n);
        d->configure_cache(cache_pages);
        ++restarts;
        for (int i = 0; i < n; ++i) {
            auto r = e->get(std::to_string(i), 0);
            if (!r || r->value != model[i])
                throw std::runtime_error("restart mismatch");
        }
    };
    for (uint64_t j = 1; j <= loops; ++j) {
        auto i = rng() % n;
        auto key = std::to_string(i);
        if (rng() % 100 < 15) {
            ++updates;
            auto v = std::to_string(j);
            v.resize(128, char(j));
            e->put({key, v});
            model[i] = v;
        } else {
            auto r = e->get(key, 0);
            if (!r || r->value != model[i])
                throw std::runtime_error("value mismatch");
        }
        if (j % 512 == 0)
            e->commit();
        if (j % 64 == 0)
            e->maintain(0, 128);
        if (j % 500000 == 0)
            verify();
    }
    verify();
    std::cout << "ops=" << loops << " updates=" << updates << " checkpoints=" << checkpoints
              << " verified_reopens=" << restarts << " logical_bytes=" << logical
              << " cache_pages=" << cache_pages << " hits=" << hits + d->cache_hits
              << " misses=" << misses + d->cache_misses << " pages_read=" << d->reads
              << " host_bytes=" << d->writes * page
              << " amplification=" << double(d->writes * page) / logical << " seconds="
              << std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count()
              << std::endl;
    unlink(file.c_str());
    rmdir(path);
} catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
}
