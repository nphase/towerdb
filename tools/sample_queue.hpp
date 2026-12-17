// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <stdexcept>

namespace bench {
// Exactly one writer (the connection owner) and one reader (the reporter).
// Never pace requests behind the reporter or silently drop late samples.
template <class Sample, size_t Capacity = 16384>
class SampleQueue {
    static_assert(Capacity > 0);
    std::array<Sample, Capacity> ring;
    alignas(64) std::atomic<uint64_t> consumed{0};
    alignas(64) std::atomic<uint64_t> published{0};
    uint64_t peak = 0;

  public:
    static constexpr size_t capacity = Capacity;
    void push(const Sample& sample) {
        const auto next = published.load(std::memory_order_relaxed);
        const auto used = next - consumed.load(std::memory_order_acquire);
        if (used == Capacity)
            throw std::runtime_error("window reporter queue full");
        ring[next % Capacity] = sample;
        if (used + 1 > peak)
            peak = used + 1;
        published.store(next + 1, std::memory_order_release);
    }
    bool pop(Sample& sample) {
        const auto pos = consumed.load(std::memory_order_relaxed);
        if (pos == published.load(std::memory_order_acquire))
            return false;
        sample = ring[pos % Capacity];
        consumed.store(pos + 1, std::memory_order_release);
        return true;
    }
    // Read only after joining the worker.
    uint64_t high_water() const { return peak; }
};
} // namespace bench
