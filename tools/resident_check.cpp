// SPDX-License-Identifier: BUSL-1.1
// Keep every production index allocated until all partitions finish verification.
// Numeric keys and synthetic offsets stand in for on-device records.
#include "record_location.hpp"
#include "store.hpp"
#include <atomic>
#include <charconv>
#include <chrono>
#include <fstream>
#include <iostream>
#include <memory>
#include <thread>

using namespace tower;
using namespace std::chrono;
namespace {
constexpr uint64_t limit = 100000000000ULL;
uint64_t number(std::string_view input) {
    uint64_t n;
    auto end = input.data() + input.size();
    auto result = std::from_chars(input.data(), end, n);
    if (result.ec != std::errc{} || result.ptr != end || n > limit)
        throw std::invalid_argument("invalid range");
    return n;
}
uint64_t hash_id(uint64_t id) {
    char key[8];
    for (int i = 0; i < 8; ++i)
        key[i] = char(id >> (8 * i));
    return hash_key({key, sizeof(key)});
}
uint64_t address(uint64_t id) {
    return location(id * 3 * page, 20 + 8 + 8192, id & 1);
}
uint64_t epoch_ms() {
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
uint64_t memory_kib(const std::string& field) {
    std::ifstream status("/proc/self/status");
    std::string line;
    while (std::getline(status, line))
        if (line.starts_with(field + ":"))
            return std::stoull(line.substr(field.size() + 1));
    return 0;
}
} // namespace

int main(int argc, char** argv) try {
    if (argc != 6)
        throw std::invalid_argument("resident_check FIRST COUNT PARTITIONS WORKERS HOLD_SECONDS");
    auto first = number(argv[1]), count = number(argv[2]), parts = number(argv[3]);
    auto workers = number(argv[4]), hold = number(argv[5]);
    if (!count || first + count > limit || !parts || count % parts || !workers ||
        workers > parts || workers > 128 || hold > 900)
        throw std::invalid_argument("invalid partition geometry");
    auto n = count / parts;
    std::vector<std::unique_ptr<Index>> indexes(parts);
    std::atomic<uint64_t> checked{0}, misses{0}, fingerprint{0}, bytes{0};
    std::atomic<bool> failed{false};
    auto report = [&](const char* phase) {
        std::cout << "RESIDENT " << phase << " epoch_ms=" << epoch_ms() << " first=" << first
                  << " keys=" << count << " partitions=" << parts << " workers=" << workers
                  << " bytes=" << bytes.load() << " rss_kib=" << memory_kib("VmRSS")
                  << " anon_kib=" << memory_kib("RssAnon") << " swap_kib=" << memory_kib("VmSwap")
                  << " checked=" << checked.load() << " misses=" << misses.load()
                  << " checksum=" << fingerprint.load() << std::endl;
    };
    auto phase = [&](bool verify) {
        std::atomic<uint64_t> next{0}, done{0};
        std::vector<std::jthread> pool;
        for (size_t t = 0; t < workers; ++t)
            pool.emplace_back([&] {
                try {
                    while (!failed) {
                        auto p = next++;
                        if (p >= parts)
                            return;
                        auto base = first + p * n;
                        if (!verify)
                            indexes[p] = std::make_unique<Index>(n);
                        auto& index = *indexes[p];
                        uint64_t local = 0;
                        for (uint64_t i = 0; i < n; ++i) {
                            auto id = base + (verify ? n - i - 1 : i);
                            auto addr = address(id);
                            auto probe = index.find(hash_id(id), [addr](uint64_t v) { return v == addr; });
                            if (probe.found != verify)
                                throw std::runtime_error("duplicate or missing ID");
                            if (!verify) {
                                index.set(probe, addr);
                            } else {
                                auto found = index.address(probe);
                                if (position(found) != id * 3 * page || extent(found) != 3 ||
                                    read_end(found) != 8704 || bool(found & has_ttl) != bool(id & 1))
                                    throw std::runtime_error("location mismatch");
                                // Preserve the published checksum of decoded page extents
                                // across changes to the in-memory hint encoding.
                                local += (position(found) + 2) | ((extent(found) - 1) << 52) |
                                         (found & has_ttl);
                            }
                        }
                        if (verify) {
                            auto missing = base + limit;
                            if (index.find(hash_id(missing), [=](uint64_t v) {
                                    return v == address(missing);
                                }).found)
                                throw std::runtime_error("spurious hit");
                            ++misses;
                            checked += n;
                            fingerprint += local;
                        } else {
                            bytes += index.bytes();
                        }
                        auto completed = ++done;
                        if (completed % std::max<uint64_t>(1, parts / 10) == 0)
                            std::cout << (verify ? "CHECK " : "LOAD ") << completed * n << std::endl;
                    }
                } catch (const std::exception& e) {
                    failed = true;
                    std::cerr << "capacity error " << e.what() << std::endl;
                }
            });
        pool.clear();
        if (failed || done != parts)
            throw std::runtime_error("incomplete phase");
    };
    report("start");
    phase(false);
    report("populated");
    phase(true);
    report("verified");
    std::this_thread::sleep_for(seconds(hold));
    report("release");
} catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
}
