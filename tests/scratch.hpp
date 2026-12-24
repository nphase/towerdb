// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <cstdint>
#include <cstdlib>
#include <stdexcept>
#include <string_view>

namespace tower::scratch {
// Test binary only. Keep the start of the namespace out of bounds, and
// give each arm a different 512 MiB region. No erase or reuse between arms.
constexpr uint64_t pages = 131072;
constexpr size_t trace_limit = 60 * 16000;
struct Region {
    uint64_t slot, total, length;
    uint64_t rotation = 0;
    // The latency controls reserve 2 GiB per trial starting at 8 GiB.
    // The narrow arm uses just the first 512 MiB of its own reservation.
    uint64_t base() const { return slot <= 8 ? slot * pages : (16 + 4 * (slot - 9)) * pages; }
};
inline Region region{};
inline Region select(std::string_view expected, std::string_view actual,
                     std::string_view index, uint64_t total) {
    if (index.starts_with("pipe-")) {
        if (expected.empty() || expected != actual || index.size() != 7 ||
            index[5] < '0' || index[5] > '2' || index[6] < '0' || index[6] > '9')
            throw std::invalid_argument("invalid pipeline serial or trial");
        const auto trial = uint64_t((index[5]-'0')*10 + index[6]-'0');
        Region r{121 + trial, total, pages, 512};
        if (!trial || trial > 20 || r.base() + r.length + 4*r.rotation > total)
            throw std::invalid_argument("invalid pipeline region");
        return r;
    }
    const bool partial = index.starts_with("partial-");
    const bool cache = partial || index.starts_with("cache-");
    // Slots 74 through 89 belong to the separate phase probe.
    const bool duty = index.starts_with("duty-");
    const bool ahead = index.starts_with("ahead-");
    const bool source = index.starts_with("source-");
    const bool replies = index.starts_with("replies-");
    if (replies || source || ahead || duty || cache || index.starts_with("rotate-")) {
        const size_t length = replies ? 9 : duty ? 6 : partial ? 9 : (ahead || cache) ? 7 : 8;
        if (expected.empty() || expected != actual || index.size() != length ||
            index.back() < '1' || index.back() > (partial ? '4' : '8'))
            throw std::invalid_argument("invalid rotation serial or trial");
        const auto trial = uint64_t(index.back() - '0');
        const bool wide = replies || source || ahead || duty || cache || trial == 2 || trial == 3 || trial == 5 || trial == 8;
        const auto base = replies ? 113 : source ? 105 : ahead ? 97 : duty ? 89 : partial ? 69 : cache ? 61 : 53;
        Region r{base + trial, total, pages, wide ? 512ULL : 2ULL};
        // Both treatments reserve 512 additional pages per owner.
        if (r.base() + r.length + 4 * 512 > total)
            throw std::invalid_argument("rotation outside namespace");
        return r;
    }
    const bool commands = index.starts_with("write-") && index.size() == 7;
    if (commands)
        index.remove_prefix(6);
    const bool maintenance = index.starts_with("maint-") && index.size() == 7;
    if (maintenance)
        index.remove_prefix(6);
    const bool minute = index == "minute-1";
    if (minute)
        index.remove_prefix(7);
    const bool sockets = index.starts_with("split-");
    if (sockets)
        index.remove_prefix(6);
    const bool wide = index.starts_with("wide-");
    const bool control = wide || index.starts_with("near-");
    if (control)
        index.remove_prefix(5);
    if ((sockets && !control) || expected.empty() || expected != actual || index.size() != 1 ||
        index.front() < '1' || index.front() > (commands ? '4' : '8'))
        throw std::invalid_argument("invalid scratch serial or trial number");
    const uint64_t offset = commands ? 33 : maintenance ? 25 : sockets ? 16 : control ? 8 : 0;
    auto slot = minute ? uint64_t(25) : uint64_t(index.front() - '0') + offset;
    Region trial{slot, total, wide ? 4 * pages : pages};
    if (trial.base() + trial.length > total)
        throw std::invalid_argument("scratch trial outside namespace");
    return trial;
}
// Separate namespace for the write-order experiment. Neither the server nor
// towerctl accepts probe slots. Only the probe may address these regions.
inline Region select_probe(std::string_view expected, std::string_view actual,
                           std::string_view index, uint64_t total) {
    if (expected.empty() || expected != actual || index.size() != 8 ||
        !index.starts_with("probe-") || index[6] < '0' || index[6] > '1' ||
        index[7] < '0' || index[7] > '9')
        throw std::invalid_argument("invalid probe serial or trial");
    const auto trial = uint64_t((index[6] - '0') * 10 + index[7] - '0');
    Region result{37 + trial, total, pages};
    if (!trial || trial > 16 || result.base() + pages > total)
        throw std::invalid_argument("invalid probe region");
    return result;
}
// A different binary and a disjoint range for offset/rate controls.
inline Region select_phase(std::string_view expected, std::string_view actual,
                           std::string_view index, uint64_t total) {
    if (expected.empty() || expected != actual || index.size() != 8 ||
        !index.starts_with("phase-") || index[6] < '0' || index[6] > '1' ||
        index[7] < '0' || index[7] > '9')
        throw std::invalid_argument("invalid phase serial or trial");
    const auto trial = uint64_t((index[6] - '0') * 10 + index[7] - '0');
    Region result{73 + trial, total, pages};
    if (!trial || trial > 16 || result.base() + pages > total)
        throw std::invalid_argument("invalid phase region");
    return result;
}
inline std::string_view setting(const char* name) {
    auto* value = std::getenv(name);
    return value ? value : "";
}
} // namespace tower::scratch
