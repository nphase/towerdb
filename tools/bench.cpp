// SPDX-License-Identifier: BUSL-1.1
#include "store.hpp"
#include "histogram.hpp"
#include <charconv>
#include <chrono>
#include <iostream>
#include <random>

size_t number(tower::View arg) {
    size_t n = 0;
    auto end = arg.data() + arg.size();
    auto result = std::from_chars(arg.data(), end, n);
    if (result.ec != std::errc{} || result.ptr != end || !n)
        throw std::invalid_argument("expected positive integer");
    return n;
}

int main(int argc, char** argv) try {
    if (argc > 4)
        throw std::invalid_argument("usage: tower_bench [keys [ops [value_bytes]]]");
    size_t keys = argc > 1 ? number(argv[1]) : 1000000;
    size_t ops = argc > 2 ? number(argv[2]) : 1000000;
    size_t bytes = argc > 3 ? number(argv[3]) : 128;
    if (bytes > 8192)
        throw std::invalid_argument("value exceeds 8 KiB");
    std::string value(bytes, 'x');
    tower::Histogram gets, puts;
    tower::Store db(keys);
    for (size_t i = 0; i < keys; ++i)
        db.put(std::to_string(i), value);
    db.flush();
    std::mt19937_64 rng(42);
    size_t reads = 0;
    auto start = std::chrono::steady_clock::now();
    for (size_t i = 0; i < ops; ++i) {
        auto key = std::to_string(rng() % keys);
        bool read = rng() % 100 < 85;
        auto before = std::chrono::steady_clock::now();
        if (read) {
            if (db.get(key) != value)
                return 1;
            ++reads;
        } else
            db.put(key, value);
        auto duration = std::chrono::steady_clock::now() - before;
        (read ? gets : puts)
            .add(std::chrono::duration_cast<std::chrono::nanoseconds>(duration).count());
    }
    std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start;
    std::cout << "simulation keys=" << keys << " reads=" << reads << " writes=" << ops - reads
              << " slot_bytes=" << db.index_bytes()
              << " bytes/key=" << double(db.index_bytes()) / keys << " log_bytes=" << db.log_bytes()
              << " ops/s=" << ops / elapsed.count() << '\n';
    for (const auto* h : {&gets, &puts}) {
        if (!h->count)
            continue;
        std::cout << (h == &gets ? "GET" : "PUT") << " p50_ns=" << h->percentile(5000)
                  << " p99_ns=" << h->percentile(9900) << " p999_ns=" << h->percentile(9990)
                  << " p9999_ns=" << h->percentile(9999) << " max_ns=" << h->maximum << std::endl;
    }
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 2;
}
