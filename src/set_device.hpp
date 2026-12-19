// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "crc32c.hpp"
#include "io.hpp"
#include <algorithm>
#include <cstring>

namespace tower {
// Optional physical layout for NVMe sets. Keep logical record addresses
// unchanged. Reserve two permanent guards and a 2 MiB tail per owner.
// Only the two most recent generations are ever exposed to the engine.
class SetDevice : public Device {
    static constexpr std::string_view guard_magic = "TWRGRD01";
    static constexpr std::string_view entry_magic = "TWRROT01";
    static constexpr size_t origin = 4056;
    static_assert(74 + 33 + 64 * 60 <= origin);
    bool enabled = false;
    uint64_t first = 0, newest = 0;

    static uint64_t number(std::string_view bytes, size_t pos, size_t n = 8) {
        uint64_t x = 0;
        for (size_t i = 0; i < n; ++i)
            x |= uint64_t(static_cast<unsigned char>(bytes[pos + i])) << (8 * i);
        return x;
    }
    static void put(char* bytes, size_t pos, uint64_t x, size_t n = 8) {
        for (size_t i = 0; i < n; ++i)
            bytes[pos + i] = char(x >> (8 * i));
    }
    static bool valid(std::string_view s) {
        return number(s, page - 4, 4) == crc32c::compute(s.substr(0, page - 4));
    }
    static void seal(char* data) {
        put(data, page - 4, crc32c::compute({data, page - 4}), 4);
    }
    void identity(char* p) const {
        put(p, 32, blocks);
        put(p, 40, slice->pages);
        put(p, 48, slice->count);
        put(p, 56, slice->owner);
        put(p, 72, set_identity.size(), 2);
        std::memcpy(p + 74, set_identity.data(), set_identity.size());
    }
    void check_identity(std::string_view s) const {
        if (number(s, 32) != blocks || number(s, 40) != slice->pages ||
            number(s, 48) != slice->count || number(s, 56) != slice->owner ||
            number(s, 72, 2) != set_identity.size() || s.substr(74, set_identity.size()) != set_identity)
            throw std::runtime_error("rotated set identity mismatch");
    }
    std::string guards(uint64_t start) const {
        std::string result(2 * page, 0);
        for (size_t i = 0; i < 2; ++i) {
            auto* p = result.data() + i * page;
            std::memcpy(p, guard_magic.data(), 8);
            put(p, 8, start);
            put(p, 16, slots);
            put(p, 24, i);
            identity(p);
            seal(p);
        }
        return result;
    }
    void check_guards(uint64_t start, const std::string& bytes) const {
        if (!start || bytes != guards(start))
            throw std::runtime_error("rotated set guard or identity mismatch");
    }
    uint64_t entry(std::string_view s, uint64_t slot, uint64_t start) const {
        const auto g = number(s, 8);
        if (!s.starts_with(entry_magic) || !start || number(s, origin) != start ||
            g < start || g % slots != slot)
            throw std::runtime_error("misplaced rotated descriptor");
        check_identity(s);
        return g;
    }

    // Only the next victim may be torn or missing. A restored log can
    // start at any nonzero generation, including after several wraps.
    std::pair<uint64_t, uint64_t> scan(bool reserved = false) {
        std::string buf(replay_pages * page, 0);
        physical(0, buf.data(), 2, false);
        std::string head(buf.data(), 2 * page);
        const uint64_t start = number(head, 8);
        if (head.find_first_not_of('\0') != head.npos)
            check_guards(start, head);
        std::array<uint64_t, slots> seen{};
        uint64_t high = 0, torn = slots;
        static_assert(slots % replay_pages == 0);
        for (size_t i = 0; i < slots; i += replay_pages) {
            physical(blocks + i, buf.data(), replay_pages, false);
            for (size_t j = 0; j < replay_pages; ++j) {
                std::string_view s(buf.data() + j * page, page);
                static constexpr char blank[page]{};
                if (std::memcmp(s.data(), blank, page) == 0)
                    continue;
                if (!valid(s)) {
                    if (torn != slots)
                        throw std::runtime_error("multiple torn rotated descriptors");
                    torn = i + j;
                    continue;
                }
                seen[i + j] = entry(s, i + j, start);
                high = std::max(high, seen[i + j]);
            }
        }
        // An unpublished reservation is legitimate only within the call
        // that made it. Never resume one from disk after an interruption.
        if (start && !high && !reserved)
            throw std::runtime_error("unpublished rotated set");
        if (torn != slots && (!high || high == UINT64_MAX || torn != (high + 1) % slots))
            throw std::runtime_error("damage outside next publication");
        for (uint64_t delta = 0; high && delta < slots; ++delta) {
            const auto g = delta <= high - start ? high - delta : 0;
            const auto actual = seen[(high % slots + slots - delta) % slots];
            if (actual != g && (delta != slots - 1 || actual || high == UINT64_MAX))
                throw std::runtime_error("discontinuous rotated history");
        }
        return {start, high};
    }

  protected:
    // Raw offsets are relative to the physical slice, including its tail.
    virtual void physical(uint64_t block, char* data, size_t n, bool write) = 0;
    uint64_t physical_blocks() const { return blocks + (enabled ? slots : 0); }
    // Both synchronous writes and the asynchronous DMA path call this.
    // A submission or completion failure fences this owner.
    uint64_t prepare_descriptor(char* data, uint64_t parity) {
        std::string_view s(data, page);
        const auto g = number(s, 8);
        if (!first || !s.starts_with("TOWERRM1") || !valid(s) || number(s, origin) ||
            !g || g % 2 != parity || g != (newest ? newest + 1 : first))
            throw std::runtime_error("unexpected rotated publication");
        check_identity(s);
        std::memcpy(data, entry_magic.data(), 8);
        put(data, origin, first);
        seal(data);
        newest = g;
        return blocks + g % slots;
    }

  public:
    static constexpr uint64_t slots = 512;
    SetDevice* rotated() final { return enabled ? this : nullptr; }
    // Attach is read-only. Blank guards alone never authorize a format.
    void open_rotated() {
        if (enabled || !slice || member_count() < 2 || blocks != slice->length() ||
            slice->pages % slice->count || blocks < slots + 32)
            throw std::invalid_argument("invalid rotated set geometry");
        enabled = true;
        blocks -= slots;
        slice->pages = blocks * slice->count;
        auto [start, high] = scan();
        first = start;
        newest = high;
    }
    void recheck() {
        if (!enabled || scan(first && !newest) != std::pair{first, newest})
            throw std::runtime_error("rotated set changed during inspection");
    }
    // Only after every physical slice passed the full blank check.
    void reserve(uint64_t start) {
        if (!enabled || first || !start)
            throw std::logic_error("invalid rotated reservation");
        recheck();
        auto bytes = guards(start);
        physical(0, bytes.data(), 2, true);
        writes += 2;
        sync();
        physical(0, bytes.data(), 2, false);
        check_guards(start, bytes);
        first = start;
    }
    void transfer(uint64_t block, char* data, size_t n, bool write) final {
        if (!n || block >= blocks || n > blocks - block)
            throw std::out_of_range("set transfer boundary");
        if (!enabled || block >= 2)
            return physical(block, data, n, write);
        if (block + n > 2 || (write && n != 1))
            throw std::logic_error("rotated descriptor transfer");
        if (write) {
            std::string copy(data, page);
            auto dest = prepare_descriptor(copy.data(), block);
            return physical(dest, copy.data(), 1, true);
        }
        for (size_t i = 0; i < n; ++i, data += page) {
            if (!newest || (newest == first && newest % 2 != block + i)) {
                std::memset(data, 0, page);
                continue;
            }
            const auto g = newest % 2 == block + i ? newest : newest - 1;
            physical(blocks + g % slots, data, 1, false);
            std::string_view s(data, page);
            if (!valid(s) || entry(s, g % slots, first) != g)
                throw std::runtime_error("stale or damaged rotated descriptor");
            std::memcpy(data, "TOWERRM1", 8);
            put(data, origin, 0);
            seal(data);
        }
    }
};
} // namespace tower
