// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "io.hpp"

namespace tower {
// Each physical read slot holds three pages. A contiguous cleaner read
// borrows consecutive slots from the eight already reserved for maintenance.
// Only the leading slot owns a completion and can release the span.
class NvmeReadSlots {
    static constexpr uint8_t continuation = 255;
    std::array<uint8_t, AsyncReader::limit + AsyncReader::copy_slots> lengths{};
    size_t slots = 0;

  public:
    void initialize(size_t n) {
        if (slots || !n || n > lengths.size())
            throw std::invalid_argument("NVMe read depth");
        slots = n;
    }
    void reserve(size_t slot, size_t count) {
        if (slot >= slots || lengths[slot] || !count || count > 3)
            throw std::logic_error("invalid NVMe read slot or extent");
        lengths[slot] = count;
    }
    void reserve_reclaim(size_t slot, size_t count) {
        const auto n = (count + 2) / 3;
        if (slots < AsyncReader::copy_slots + 2 || slot < slots - AsyncReader::copy_slots ||
            slot >= slots || count <= 3 || count > AsyncCommit::max_reclaim_pages || n > slots - slot)
            throw std::logic_error("invalid NVMe reclamation read");
        for (size_t j = 0; j < n; ++j)
            if (lengths[slot + j])
                throw std::logic_error("overlapping NVMe reclamation read");
        lengths[slot] = count;
        for (size_t j = 1; j < n; ++j)
            lengths[slot + j] = continuation;
    }
    size_t length(size_t slot) const {
        if (slot >= slots || !lengths[slot] || lengths[slot] == continuation)
            throw std::logic_error("inactive NVMe read slot");
        return lengths[slot];
    }
    // Called only for a reserved leading slot, including submission failure.
    size_t release(size_t slot) noexcept {
        const size_t count = lengths[slot];
        lengths[slot] = 0;
        for (size_t j = 3; j < count; j += 3)
            lengths[slot + j / 3] = 0;
        return count;
    }
};
} // namespace tower
