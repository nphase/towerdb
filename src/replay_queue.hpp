// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <stdexcept>

namespace tower {
// One contiguous committed run at a time. Completion order is arbitrary,
// but decoding, tag probes and index updates always see log order.
class ReplayQueue {
  public:
    static constexpr size_t pages = 32, limit = 8;
    explicit ReplayQueue(size_t depth) : width(depth) {
        if (width < 2 || width > limit)
            throw std::invalid_argument("invalid replay queue depth");
    }
    virtual ~ReplayQueue() = default;

    size_t read(uint64_t block, size_t count, size_t remaining, char* output) {
        if (failed || !count || count != std::min(pages, remaining) || remaining > UINT64_MAX - block)
            throw std::logic_error("invalid replay window");
        // A failed submit or completion fences startup. The device owns
        // all outstanding slots until it has torn down the queue pair.
        failed = true;
        if (!used) {
            next = block;
            end = block + remaining;
            fill();
        }
        auto& item = slots[head];
        if (block + remaining != end || item.block != block || item.count != count)
            throw std::logic_error("discontinuous replay");
        auto pending = used;
        receive(head, output, count);
        head = (head + 1) % width;
        --used;
        fill();
        failed = false;
        return pending;
    }
    void finish() const {
        if (failed || used)
            throw std::logic_error("unfinished replay");
    }

  private:
    struct Run {
        uint64_t block;
        size_t count;
    };
    const size_t width;
    size_t head = 0, used = 0;
    uint64_t next = 0, end = 0;
    bool failed = false;
    std::array<Run, limit> slots{};
    virtual void post(size_t slot, uint64_t block, size_t count) = 0;
    virtual void receive(size_t slot, char* output, size_t count) = 0;
    void fill() {
        while (used < width && next < end) {
            const size_t index = (head + used) % width;
            const size_t count = std::min<uint64_t>(pages, end - next);
            slots[index] = {next, count};
            post(index, next, count);
            next += count;
            ++used;
        }
    }
};

struct ReplayStats {
    uint64_t ns = 0, windows = 0, pages = 0, peak = 0;
};
} // namespace tower
