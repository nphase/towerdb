// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
#include "histogram.hpp"
#include <chrono>
#include <iostream>
#include <random>
using namespace tower;
int main(int argc, char** argv) try {
    if (argc != 3)
        throw std::invalid_argument("disk_bench file|direct|tcp|pcie TARGET");
    View mode = argv[1];
    std::unique_ptr<Device> d;
    if (mode == "file" || mode == "direct")
        d = open_file(argv[2], 65536, mode == "direct");
#ifdef TOWER_SPDK
    else if (mode == "tcp" || mode == "pcie")
        d = open_nvme(argv[2], 1, mode == "tcp");
#endif
    else
        throw std::invalid_argument("unsupported backend");
    if (mode == "pcie")
        throw std::invalid_argument(
            "use an isolated TCP test namespace for the destructive benchmark");
    Engine e(*d, 20000, true);
    if (e.size())
        throw std::runtime_error("expected empty benchmark target");
    std::string v(256, 'x');
    for (int i = 0; i < 10000; ++i)
        e.put({std::to_string(i), v});
    e.commit();
    std::vector<std::string> names;
    for (int i = 0; i < 100; ++i)
        names.push_back(std::to_string(i * 87));
    auto batch = e.multi_get(std::vector<View>(names.begin(), names.end()), 0);
    for (auto& item : batch)
        if (!item || item->value != v)
            throw std::runtime_error("gather mismatch");
    std::mt19937 gen(43);
    Histogram gets, puts;
    using Clock = std::chrono::steady_clock;
    for (int i = 0; i < 20000; ++i) {
        auto key = std::to_string(gen() % 10000);
        auto read = gen() % 100 < 85;
        auto start = Clock::now();
        if (read) {
            auto r = e.get(key, 0);
            if (!r || r->value != v)
                throw std::runtime_error("missing record");
        } else
            e.put({key, v});
        if (i % 128 == 127)
            e.commit();
        (read ? gets : puts)
            .add(
                std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count());
    }
    e.commit();
    Engine check(*d, 20000);
    if (check.size() != 10000 || check.get("777", 0)->value != v)
        throw std::runtime_error("recovery");
    std::cout << "backend=" << mode << " reads=" << gets.count << " puts=" << puts.count
              << " get_p99_ns=" << gets.percentile(9900) << " put_p99_ns=" << puts.percentile(9900)
              << " pages_written=" << d->writes << " barriers=" << d->barriers << std::endl;
} catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
}
