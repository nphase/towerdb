// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "resp.hpp"
#include <algorithm>
#include <array>
#include <utility>

namespace tower {
// One owner holds the sealed index and a single expiry timestamp until
// the entire array is encoded. Parts own their replies, never DMA views.
class AsyncMget {
    // Look past duplicates, hits and absent keys without scanning a
    // maximum-size request in one pass. Each window can fill the device
    // budget more than once, but only after its older reads drain.
    static constexpr size_t dma_limit = 8, limit = 2 * dma_limit;
    struct Part {
        Engine::ReadPlan plan{};
        ReadRange range{}; // Aligned span of the group, only on its source.
        size_t source = limit; // Index of the first part reading this extent.
        size_t slot = 0;
        std::string encoded;
    };
    std::array<Part, limit> parts;
    Args args;
    uint64_t now;
    bool paired;
    std::string nil;
    size_t sector, depth, width, begin = 1, count = 0, pending = 0;
    std::string output;
    // Offsets survive output reallocation. A repeated key in a later
    // window can use the exact bytes verified at this snapshot.
    std::vector<size_t> ends;

  public:
    struct Stats {
        size_t commands = 0, paired = 0, reads = 0, shared = 0, collisions = 0, gets = 0;
        uint64_t read_bytes = 0, trimmed = 0, bytes_saved = 0;
    };
    size_t independent;
    static bool valid(const Args& a) {
        if (a.size() < 2 || a.size() > max_arguments)
            return false;
        if (a[0].size() == 4) {
            if (upper(a[0]) != "MGET")
                return false;
        } else if (a[0].size() != mget_pttl.size() || a.size() - 1 > max_paired_keys ||
                   upper(a[0]) != mget_pttl)
            return false;
        return std::all_of(a.begin() + 1, a.end(), [](const auto& k) { return k.size() <= 256; });
    }
    AsyncMget(Args&& request, uint64_t wall, bool resp3, size_t slots, size_t sector_size)
        : args(std::move(request)), now(wall), paired(args[0].size() == mget_pttl.size()),
          nil(resp3 ? "_\r\n" : "$-1\r\n"),
          sector(sector_size), depth(slots), width(std::min({dma_limit, depth - 1, args.size() - 1})),
          output("*" + std::to_string((args.size() - 1) * (paired ? 2 : 1)) + "\r\n"),
          independent(depth - width) {
        if (paired)
            nil += integer(-2);
        if (args.size() - 1 > 2 * width) {
            ends.reserve(args.size());
            ends.push_back(output.size());
        }
    }
    bool reading() const { return pending != 0; }
    bool with_ttl() const { return paired; }
    std::string take() { return std::move(output); }

  private:
    void encode(size_t i, const Engine::Candidate& candidate, Stats& stats) {
        auto& p = parts[i];
        if (candidate.state == Engine::Candidate::collision) {
            // An empty encoding requests another candidate on the next
            // turn. Even a zero-length value has a nonempty RESP encoding.
            ++stats.collisions;
        } else if (candidate.state == Engine::Candidate::hit) {
            append_bulk(p.encoded, candidate.value);
            if (paired)
                p.encoded += lifetime(candidate.expires, now);
        } else
            p.encoded = nil;
    }

  public:
    void poll(Engine& db, Device& device, AsyncReader& reader, Stats& stats) {
        for (size_t i = 0; i < count; ++i) {
            if (parts[i].source != i)
                continue;
            if (reader.consume(parts[i].slot, [&](View data) {
                    const auto& plan = parts[i].plan;
                    const auto range = parts[i].range;
                    if (data.size() != range.bytes)
                        throw std::runtime_error("invalid MGET DMA size");
                    const bool full = data.size() == plan.pages * page;
                    PageViews pages{};
                    if (full)
                        for (size_t n = 0; n < plan.pages; ++n)
                            pages[n] = data.substr(n * page, page);
                    for (size_t j = i; j < count; ++j) {
                        if (parts[j].source != i)
                            continue;
                        const auto& candidate = parts[j].plan;
                        const auto& key = args[begin + j];
                        if (full)
                            encode(j, db.inspect_get(candidate, key, now, pages), stats);
                        else {
                            auto record = data.substr(position(candidate.address) % page - range.skip);
                            encode(j, db.inspect_record(candidate, key, now, record), stats);
                        }
                        parts[j].source = limit;
                    }
                    if (full)
                        device.cache_fill(plan.block, data);
                }))
                --pending;
        }
    }

    // At most one window per turn, even for cached keys or index misses.
    // The highest slots belong exclusively to this command. A completed
    // slot is reused only after all older reads in this window drain.
    bool step(Engine& db, Device& device, AsyncReader& reader, Stats& stats) {
        if (reading())
            return false;
        if (!count)
            count = std::min(2 * width, args.size() - begin);
        for (size_t i = 0; i < count; ++i) {
            auto& p = parts[i];
            if (!p.encoded.empty())
                continue;
            const auto& key = args[begin + i];
            if (begin > 1 && !p.plan.address) {
                auto where = std::find(args.begin() + 1, args.begin() + begin, key);
                if (where != args.begin() + begin) {
                    const size_t j = where - args.begin();
                    p.encoded.assign(output, ends[j - 1], ends[j] - ends[j - 1]);
                    ++stats.shared;
                    continue;
                }
            }
            auto plan = p.plan.address ? db.plan_after(key, p.plan.address) : db.plan_get(key);
            if (!plan) {
                p.encoded = nil;
                continue;
            }
            if (auto hit = device.cached_pages(plan->block, plan->pages)) {
                p.plan = *plan;
                encode(i, db.inspect_get(p.plan, key, now, *hit), stats);
                continue;
            }
            const auto range = sector == page ? ReadRange{0, plan->pages * page}
                                              : read_range(plan->address, sector);
            for (size_t j = 0; j < i; ++j) {
                auto& prior = parts[j];
                if (prior.source == j && prior.plan.block == plan->block &&
                    prior.plan.pages == plan->pages) {
                    // Packed records may occupy disjoint sectors on the
                    // same page. Preserve one transfer for the whole group.
                    const auto end = std::max(prior.range.skip + prior.range.bytes, range.skip + range.bytes);
                    prior.range.skip = std::min(prior.range.skip, range.skip);
                    prior.range.bytes = end - prior.range.skip;
                    p.source = j;
                    ++stats.shared;
                    break;
                }
            }
            if (p.source == limit) {
                // A deferred candidate must retain its last verified
                // non-match, never the address we have yet to read.
                if (pending == width)
                    continue;
                p.slot = depth - 1 - pending;
                p.range = range;
                p.source = i;
                ++pending;
            }
            p.plan = *plan;
        }
        // Submit only after every follower has contributed its range.
        if (pending) {
            for (size_t i = 0; i < count; ++i) {
                const auto& p = parts[i];
                if (p.source != i)
                    continue;
                const auto bytes = p.plan.pages * page;
                if (p.range.bytes == bytes)
                    reader.submit(p.slot, p.plan.block, p.plan.pages);
                else {
                    reader.submit_range(p.slot, p.plan.block, p.plan.pages, p.range.skip, p.range.bytes);
                    ++stats.trimmed;
                    stats.bytes_saved += bytes - p.range.bytes;
                }
                ++stats.reads;
                stats.read_bytes += p.range.bytes;
            }
            return false;
        }
        for (size_t i = 0; i < count; ++i)
            if (parts[i].encoded.empty())
                return false;
        for (size_t i = 0; i < count; ++i) {
            output += parts[i].encoded;
            if (!ends.empty())
                ends.push_back(output.size());
            parts[i].encoded.clear();
            parts[i].plan = {};
        }
        begin += count;
        count = 0;
        return begin == args.size();
    }
};
} // namespace tower
