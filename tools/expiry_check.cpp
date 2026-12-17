// SPDX-License-Identifier: BUSL-1.1
// Exercise the actual in-memory deadline arrays without allocating key slots or values.
#include "expiry.hpp"
#include <charconv>
#include <chrono>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>

using namespace std::chrono;
using tower::ExpiryBounds;

namespace {
size_t number(std::string_view text, size_t limit) {
    size_t n;
    auto end = text.data() + text.size();
    auto result = std::from_chars(text.data(), end, n);
    if (result.ec != std::errc{} || result.ptr != end || !n || n > limit)
        throw std::invalid_argument("invalid range");
    return n;
}
uint64_t future(size_t owner, size_t region) {
    return 1001 + ((region * 2654435761ULL + owner) % 1000000007);
}
int64_t kib(const std::string& field) {
    std::ifstream status("/proc/self/status");
    std::string s;
    while (std::getline(status, s))
        if (s.starts_with(field + ":"))
            return std::stoll(s.substr(field.size() + 1));
    // Missing process counters must never count as a zero-swap observation.
    return -1;
}
void check(bool valid) {
    if (!valid)
        throw std::runtime_error("incorrect expiry order or deadline");
}
} // namespace

int main(int argc, char** argv) try {
    if (argc != 3)
        throw std::invalid_argument("expiry_check KEYS_PER_OWNER OWNERS");
    const auto keys = number(argv[1], 100000000000ULL);
    const auto owners = number(argv[2], 64);
    // Allow headroom above the 100B target for measured owner imbalance.
    if (keys > 101000000000ULL / owners)
        throw std::invalid_argument("benchmark exceeds 101 billion key positions");
    const auto regions = (keys + (keys + 3) / 4 + 255) / 256;
    constexpr size_t stride = 4093;
    std::vector<ExpiryBounds> tables;
    tables.reserve(owners);
    auto begin = steady_clock::now();
    uint64_t bytes = 0, sparse = 0, dense = 0;
    auto report = [&](std::string_view step) {
        auto elapsed = duration_cast<milliseconds>(steady_clock::now() - begin).count();
        std::cout << "EXPIRY " << step << " owners=" << owners << " limit=" << keys
                  << " regions=" << regions * owners << " bytes=" << bytes
                  << " sparse=" << sparse << " dense=" << dense << " elapsed_ms=" << elapsed
                  << " rss_kib=" << kib("VmRSS") << " anon_kib=" << kib("RssAnon")
                  << " swap_kib=" << kib("VmSwap") << std::endl;
    };
    report("start");
    for (size_t owner = 0; owner < owners; ++owner) {
        auto& table = tables.emplace_back(regions);
        for (size_t i = 0; i < regions; ++i)
            table.note(i, future(owner, i));
        table.build();
        check(!table.due(1000));
        bytes += table.bytes();
    }
    report("built");
    // All owners remain allocated. Lower sparse deadlines in reverse
    // order, including the last region, then drain in ascending order.
    for (size_t owner = 0; owner < owners; ++owner) {
        auto& table = tables[owner];
        for (size_t i = regions - 1;; i -= stride) {
            table.note(i, 1000);
            if (i < stride)
                break;
        }
        check(!table.due(999));
        size_t from = 0;
        for (size_t i = (regions - 1) % stride; i < regions; i += stride) {
            check(table.next(from, 1000) == i && table.at(i) == 1000);
            table.clear(i);
            table.note(i, future(owner, i));
            from = i + 1;
            ++sparse;
        }
        check(table.next(0, 1000) == regions);
    }
    report("rearmed");
    // Start halfway around each owner to force wrap. Confirm each
    // original deadline, retire every region, then check every leaf.
    for (size_t owner = 0; owner < owners; ++owner) {
        auto& table = tables[owner];
        size_t cursor = regions / 2;
        for (size_t i = 0; i < regions; ++i) {
            auto pos = table.next(cursor, UINT64_MAX);
            check(pos == (cursor == regions ? 0 : cursor) && table.at(pos) == future(owner, pos));
            table.clear(pos);
            cursor = pos + 1;
            ++dense;
        }
        check(!table.due(UINT64_MAX));
        for (size_t i = 0; i < regions; ++i)
            check(!table.at(i));
    }
    report("empty");
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 2;
}
