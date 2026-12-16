// SPDX-License-Identifier: BUSL-1.1
#include "crc32c.hpp"
#include <chrono>
#include <iostream>
#include <random>
#include <stdexcept>
using namespace tower;

static void benchmark(const char* label, uint32_t (*fn)(std::string_view), std::string data) {
    using namespace std::chrono;
    uint32_t digest = 0;
    constexpr int repetitions = 20000;
    auto start = steady_clock::now();
    for (int i = 0; i < repetitions; ++i) {
        data[i % data.size()] ^= char(i);
        digest ^= fn(data);
    }
    auto elapsed = duration_cast<nanoseconds>(steady_clock::now() - start).count();
    std::cout << "crc32c=" << label << " bytes=" << data.size()
              << " mean_ns=" << elapsed / repetitions << " digest=" << digest << std::endl;
}

int main(int argc, char**) {
    if (crc32c::compute("123456789") != 0xe3069283u || crc32c::compute("") != 0)
        throw std::runtime_error("CRC32C check vector");
    std::mt19937 rng(42);
    std::string data(8496, 0);
    for (char& c : data)
        c = char(rng());
    for (size_t n = 0; n <= 8468; ++n) {
        auto view = std::string_view(data).substr(n % 17, n);
        auto a = view.substr(0, n / 2), b = view.substr(n / 2);
        auto expected = crc32c::portable(view);
        if (crc32c::compute(view) != expected ||
            crc32c::extend(crc32c::compute(a), b) != expected ||
            crc32c::portable_extend(crc32c::portable(a), b) != expected)
            throw std::runtime_error("CRC32C parity");
    }
    std::cout << "hardware_crc32c=" << crc32c::available() << std::endl;
    if (argc > 1) {
        data.resize(8192);
        benchmark("portable", crc32c::portable, data);
        benchmark("selected", crc32c::compute, data);
    }
}
