// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <algorithm>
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
    static constexpr uint64_t threshold = 5'000'000;
#ifdef TOWER_LARGE_OWNER_WATCH
    static constexpr uint64_t stride = 64 << 20;
#else
    static constexpr uint64_t stride = 4 << 20;
#endif
    // Phase intervals carry a CPU upper bound. R/W/F carry the number of
    // completion checks and the end and length of the longest gap.
    struct Event {
        uint64_t kind, start, end, cpu_or_checks, gap_end, gap;
    };
    static_assert(sizeof(Event) == 48);
    // Optional per-owner recording for ring sets and the scratch SSD fixture.
    // Count is published only after the callback's complete row is visible.
    struct PublicationLog {
        uint64_t count, lost;
        Event entries[1 << 19];
        void record(Event event) {
            const auto index = count;
            if (index >= std::size(entries)) {
                ++lost;
                return;
            }
            entries[index] = event;
            std::atomic_ref(count).store(index + 1, std::memory_order_release);
        }
    };
    static_assert(sizeof(PublicationLog) == 16 + (sizeof(Event) << 19));
    struct Buffer {
        uint64_t version, owner, first, last, count, lost, marks, threshold_ns;
        Event entries[(stride - 64) / sizeof(Event)];
    };
    static_assert(sizeof(Buffer) <= stride && offsetof(Buffer, entries) == 64);

    // Optional version 2 extension. Keep exact 5 ms events, but count
    // sub-millisecond overruns without consuming an event per command.
    static constexpr uint64_t budget = 250'000;
    struct Counts {
        uint64_t total, late, wide_gap, slow;
    };
    struct Second {
        uint64_t tick;
        Counts io[3]; // R, W, F
        uint32_t phases[4]; // A, I, P, S over budget
        uint64_t slow_phases;
    };
    struct Timeline {
        Second seconds[512];
        Second& ending(uint64_t end) {
            uint64_t tick = end / 1'000'000'000;
            auto& second = seconds[tick % std::size(seconds)];
            if (second.tick != tick) {
                second = {};
                second.tick = tick;
            }
            return second;
        }
        void phase(char kind, uint64_t end, uint64_t elapsed) {
            if (elapsed < budget)
                return;
            auto& s = ending(end);
            ++s.phases[kind == 'A' ? 0 : kind == 'I' ? 1 : kind == 'P' ? 2 : 3];
            s.slow_phases += elapsed >= threshold;
        }
        void command(char op, uint64_t end, uint64_t elapsed, uint64_t gap) {
            auto& c = ending(end).io[op == 'R' ? 0 : op == 'W' ? 1 : 2];
            ++c.total;
            c.late += elapsed >= budget;
            c.wide_gap += gap >= budget;
            c.slow += elapsed >= threshold;
        }
    };
    static_assert(sizeof(Second) == 128 && sizeof(Timeline) == 65536);

  private:
    Buffer* buffer;
    Timeline* timeline;
    PublicationLog* publications = nullptr;
    uint64_t last_cpu = 0, refresh = 0, previous = 0;
    Event* append(Event entry) {
        auto slot = buffer->count;
        if (slot >= std::size(buffer->entries)) {
            ++buffer->lost;
            return nullptr;
        }
        buffer->entries[slot] = entry;
        std::atomic_ref(buffer->count).store(slot + 1, std::memory_order_release);
        return &buffer->entries[slot];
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
    explicit OwnerWatch(Buffer* b, Timeline* t = nullptr, uint64_t interval = threshold)
        : buffer(b), timeline(t) {
        buffer->threshold_ns = interval;
        last_cpu = cpu();
        previous = now();
        buffer->first = previous;
        refresh = previous;
    }
    // Version 3 shares the fixed event array with the slow phase and I/O
    // events. Reserve at start so a killed process leaves an explicit open
    // interval. Fields after end are source-loaded, drained and staged.
    class Slice {
        Event* row = nullptr;

      public:
        void begin(OwnerWatch& watch, char op) {
            row = watch.append({uint64_t(op), now(), 0, 0, 0, 0});
        }
        void loaded() {
            if (row)
                row->cpu_or_checks = now();
        }
        void drained() {
            if (row)
                row->gap_end = now();
        }
        void staged() {
            if (row)
                row->gap = now();
        }
        void finish(bool published = true) {
            if (!row)
                return;
            auto at = now();
            if (!published) {
                row->kind = 'X'; // expired candidates, no publication
                row->gap = at;
            }
            std::atomic_ref(row->end).store(at, std::memory_order_release);
            row = nullptr;
        }
    };
    void enable_slices(bool writes = false) { buffer->version = writes ? 4 : 3; }
#ifdef TOWER_CLEANER_SLOTS
    // A single optional record per deferred slice. Retrying only updates
    // owner-local state. CPU samples follow the first and last attempts
    // and include intervening foreground work. The C end marks release.
    class Reservation {
        uint64_t first = 0, baseline = 0, last = 0, gap = 0, failures = 0;
      public:
        void attempt(OwnerWatch& watch, uint64_t at, bool acquired, bool timed, bool urgent) {
            if (first)
                gap = std::max(gap, at - last);
            else if (!acquired) {
                first = at;
                baseline = cpu();
            }
            if (!acquired) {
                ++failures;
                last = at;
                return;
            }
            if (first || urgent) {
                auto kind = urgent ? 'U' : timed ? 'T' : 'L';
                watch.append({uint64_t(kind), first ? first : at, at, first ? cpu()-baseline : 0,
                              failures, gap});
                *this = {};
            }
        }
    };
#endif
    void record_publications(PublicationLog& log) { publications = &log; }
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
        if (timeline)
            timeline->phase(phase, at, at - previous);
        if (at - previous >= buffer->threshold_ns)
            append({uint64_t(phase), previous, at, cpu() - floor, 0, 0});
        ++buffer->marks;
        previous = at;
        std::atomic_ref(buffer->last).store(at, std::memory_order_release);
    }
    void io(char op, uint64_t start, uint64_t end, uint64_t checks, uint64_t gap_end, uint64_t gap,
            bool descriptor = false) {
        if (publications && (op == 'W' || op == 'F')) {
            char kind = op == 'F' ? 'F' : descriptor ? 'D' : 'B';
            publications->record({uint64_t(kind), start, end, checks, gap_end, gap});
        }
        // Version 4 adds one row per write at or above 250 us. The 5 ms
        // subset still has the original W events and independent counters.
        if (buffer->version == 4 && op == 'W' && end - start >= budget)
            append({uint64_t(descriptor ? 'D' : 'B'), start, end, checks, gap_end, gap});
        if (timeline)
            timeline->command(op, end, end - start, gap);
        if (end - start >= buffer->threshold_ns)
            append({uint64_t(op), start, end, checks, gap_end, gap});
    }
};

#ifdef __linux__
class WatchMapping {
    void* memory = nullptr;
    size_t bytes = 0, extension = 0, command_offset = 0;

  public:
    WatchMapping(int fd, size_t owners, bool ring_set = false) {
        if (!fd)
            return;
        bytes = owners * OwnerWatch::stride;
        struct stat st{};
        auto seals = fcntl(fd, F_GET_SEALS);
        constexpr int required = F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL;
        if (fd < 3 || seals != required || fstat(fd, &st) || !S_ISREG(st.st_mode) || st.st_nlink != 0)
            throw std::invalid_argument("owner watch requires a sealed memfd");
        const size_t extra = owners * sizeof(OwnerWatch::Timeline);
        // An extended memfd explicitly opts a native ring set into a
        // bounded log of data writes, descriptors and both barriers.
        const size_t commands = owners * sizeof(OwnerWatch::PublicationLog);
        if (ring_set && st.st_size == static_cast<off_t>(bytes + extra + commands)) {
            extension = bytes;
            command_offset = bytes + extra;
            bytes += extra + commands;
        } else if (st.st_size == static_cast<off_t>(bytes + extra)) {
            extension = bytes;
            bytes += extra;
        } else if (st.st_size != static_cast<off_t>(bytes)) {
            throw std::invalid_argument("incorrect owner watch size");
        }
        memory = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (memory == MAP_FAILED)
            throw std::runtime_error("owner watch mmap failed");
        for (size_t i = 0; i < owners; ++i) {
            auto* b = new (slice(i)) OwnerWatch::Buffer{};
            if (extension)
                new (timeline(i)) OwnerWatch::Timeline{};
            if (command_offset)
                new (publications(i)) OwnerWatch::PublicationLog{};
            b->version = extension ? 2 : 1;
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
    OwnerWatch::PublicationLog* publications(size_t id) const {
        if (!command_offset)
            return nullptr;
        return reinterpret_cast<OwnerWatch::PublicationLog*>(
            static_cast<char*>(memory) + command_offset + id * sizeof(OwnerWatch::PublicationLog));
    }
    OwnerWatch::Timeline* timeline(size_t id) const {
        return extension ? reinterpret_cast<OwnerWatch::Timeline*>(
                               static_cast<char*>(memory) + extension + id * sizeof(OwnerWatch::Timeline))
                         : nullptr;
    }
    OwnerWatch::Buffer* slice(size_t id) const {
        return memory ? reinterpret_cast<OwnerWatch::Buffer*>(
                            static_cast<char*>(memory) + id * OwnerWatch::stride) : nullptr;
    }
};
#endif
} // namespace tower
