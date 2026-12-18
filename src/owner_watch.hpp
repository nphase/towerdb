// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <iterator>
#include <new>
#include <stdexcept>
#ifdef __linux__
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#endif

namespace tower {
// A local benchmark process passes a sealed, initially empty memfd. One
// writer per slice, one reader after waitpid (including after SIGKILL).
class OwnerWatch {
  public:
    static constexpr uint64_t threshold = 5'000'000, stride = 4 << 20;
    // Phase intervals carry a CPU upper bound. R/W/F carry the number of
    // completion checks and the end and length of the longest gap.
    struct Event {
        uint64_t kind, start, end, cpu_or_checks, gap_end, gap;
    };
    static_assert(sizeof(Event) == 48);
    struct Buffer {
        uint64_t version, owner, first, last, count, lost, marks, threshold_ns;
        Event entries[(stride - 64) / sizeof(Event)];
    };
    static_assert(sizeof(Buffer) <= stride && offsetof(Buffer, entries) == 64);

  private:
    Buffer* buffer;
    uint64_t last_cpu = 0, refresh = 0, previous = 0;
    void append(Event entry) {
        auto slot = buffer->count;
        if (slot >= std::size(buffer->entries)) {
            ++buffer->lost;
            return;
        }
        buffer->entries[slot] = entry;
        std::atomic_ref(buffer->count).store(slot + 1, std::memory_order_release);
    }
    static uint64_t now() {
        using namespace std::chrono;
        return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
    }
    static uint64_t cpu() {
        timespec t{};
        if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t))
            throw std::runtime_error("owner CPU clock failed");
        return uint64_t(t.tv_sec) * 1'000'000'000 + t.tv_nsec;
    }

  public:
    explicit OwnerWatch(Buffer* b) : buffer(b) {
        last_cpu = cpu();
        previous = now();
        buffer->first = previous;
        refresh = previous;
    }
    void mark(char phase) {
        uint64_t at = now();
        // Ordinarily read only the steady clock. Refresh CPU time just
        // before a new endpoint, so the baseline precedes the interval
        // even if the owner is descheduled inside a clock call.
        uint64_t floor = last_cpu;
        if (at - refresh >= 250'000) {
            last_cpu = cpu();
            refresh = at = now();
        }
        if (at - previous >= threshold)
            append({uint64_t(phase), previous, at, cpu() - floor, 0, 0});
        ++buffer->marks;
        previous = at;
        std::atomic_ref(buffer->last).store(at, std::memory_order_release);
    }
    void io(char op, uint64_t start, uint64_t end, uint64_t checks, uint64_t gap_end, uint64_t gap) {
        if (end - start >= threshold)
            append({uint64_t(op), start, end, checks, gap_end, gap});
    }
};

#ifdef __linux__
class WatchMapping {
    void* memory = nullptr;
    size_t bytes = 0;

  public:
    WatchMapping(int fd, size_t owners) {
        if (!fd)
            return;
        bytes = owners * OwnerWatch::stride;
        struct stat st{};
        auto seals = fcntl(fd, F_GET_SEALS);
        constexpr int required = F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL;
        if (fd < 3 || seals != required || fstat(fd, &st) || !S_ISREG(st.st_mode) ||
            st.st_size != static_cast<off_t>(bytes) || st.st_nlink != 0)
            throw std::invalid_argument("owner watch requires a correctly sized sealed memfd");
        memory = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (memory == MAP_FAILED)
            throw std::runtime_error("owner watch mmap failed");
        for (size_t i = 0; i < owners; ++i) {
            auto* b = new (slice(i)) OwnerWatch::Buffer{};
            b->version = 1;
            b->owner = i;
            b->threshold_ns = OwnerWatch::threshold;
        }
    }
    WatchMapping(const WatchMapping&) = delete;
    WatchMapping& operator=(const WatchMapping&) = delete;
    ~WatchMapping() {
        if (memory)
            munmap(memory, bytes);
    }
    OwnerWatch::Buffer* slice(size_t id) const {
        return memory ? reinterpret_cast<OwnerWatch::Buffer*>(
                            static_cast<char*>(memory) + id * OwnerWatch::stride) : nullptr;
    }
};
#endif
} // namespace tower
