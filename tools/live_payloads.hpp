// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <array>
#include <atomic>
#include <cstdint>
#include <stdexcept>
#include <string>

namespace bench::live {
// One producer for all sockets, one consumer per socket. The producer
// never reads acknowledgment or TTL state. The consumer owns the bytes
// until it has verified the reply, even when this ring wraps.
class PayloadQueue {
  public:
    static constexpr size_t depth = 16;

  private:
    struct alignas(64) Cell {
        std::atomic<bool> ready{false};
        int64_t slot = -1;
        std::string data;
    };
    std::array<Cell, depth> cells;
    alignas(64) uint64_t written = 0;
    alignas(64) uint64_t taken = 0;

  public:
    bool offer(int64_t slot, auto&& make) {
        auto& cell = cells[written % depth];
        if (cell.ready.load(std::memory_order_acquire))
            return false;
        cell.data = make();
        cell.slot = slot;
        ++written;
        cell.ready.store(true, std::memory_order_release);
        return true;
    }
    bool take(int64_t slot, std::string& data) {
        auto& cell = cells[taken % depth];
        if (!cell.ready.load(std::memory_order_acquire))
            return false;
        if (cell.slot != slot)
            throw std::runtime_error("prepared value out of order");
        data.swap(cell.data);
        ++taken;
        cell.ready.store(false, std::memory_order_release);
        return true;
    }
    // Only after joining both threads.
    uint64_t completed() const {
        if (written != taken)
            throw std::runtime_error("unused prepared values");
        return taken;
    }
};
} // namespace bench::live
