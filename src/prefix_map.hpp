// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "record_location.hpp"
#include <cstdint>
#include <vector>

namespace tower {
// Owner-local hints for complete sealed extents. Only a singleton can
// become dead without parsing the source again. Reuse always replaces
// every marker before a new extent can participate in a trim.
class PrefixMap {
    enum State : uint8_t { shared, single, dead, continuation };
    std::vector<uint8_t> bits;
    State get(size_t i) const {
        return State((bits.at(i / 4) >> (2 * (i % 4))) & 3);
    }
    void set(size_t i, State state) {
        auto& byte = bits.at(i / 4);
        const auto shift = 2 * (i % 4);
        byte = uint8_t((byte & ~(3u << shift)) | (uint32_t(state) << shift));
    }

  public:
    static constexpr size_t budget = 8;
    struct Plan {
        size_t pages = 0, extents = 0, padding = 0;
        size_t advance() const { return pages + padding; }
    };
    explicit PrefixMap(size_t span) : bits((span + 3) / 4) {}
    size_t bytes() const { return bits.size(); }
    void seal(size_t block, size_t pages, bool packed, bool tombstone) {
        set(block, packed ? shared : tombstone ? dead : single);
        for (size_t j = 1; j < pages; ++j)
            set(block + j, continuation);
    }
    // Only called after matching an existing index entry. A tag or
    // elapsed TTL alone never proves that a record is superseded.
    void supersede(uint64_t address) {
        auto offset = position(address);
        if (offset % page == 0 && get(offset / page) == single)
            set(offset / page, dead);
    }
    Plan plan(size_t span, size_t head, size_t occupied, size_t gap) const {
        Plan out;
        const size_t data = occupied - gap;
        while (out.extents < budget && out.pages < data && get(head) == dead) {
            ++out.extents;
            size_t n = 1;
            while (out.pages + n < data && head + n < span - gap &&
                   get(head + n) == continuation) {
                if (++n > 3)
                    throw std::logic_error("invalid prefix extent");
            }
            out.pages += n;
            head += n;
            if (head == span - gap) {
                out.padding = gap;
                head = 0;
            }
        }
        return out;
    }
};
} // namespace tower
