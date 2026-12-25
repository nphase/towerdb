// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "sparse_acks.hpp"
#include <cerrno>
#include <chrono>
#include <sys/stat.h>
#include <unistd.h>

namespace bench {
// The file is a prediction, never a receipt. Each lane serializes a
// disjoint set of keys. A refusal invalidates all later predictions.
class Continuous {
    using Clock = std::chrono::steady_clock;
    static constexpr size_t block = 512, header = 10;
    struct alignas(64) Lane {
        unsigned char data[8 * block];
        uint64_t checksum = 0, reads = 0, total_ns = 0, max_ns = 0;
    };
    std::vector<Lane> lanes;
    uint64_t period;

    static uint64_t word(const unsigned char* p) {
        uint64_t v = 0;
        for (unsigned i = 0; i < 8; ++i)
            v |= uint64_t(p[i]) << (8*i);
        return v;
    }

    static void load(unsigned char* dest, size_t bytes, off_t offset) {
        while (bytes) {
            auto n = pread(STDIN_FILENO, dest, bytes, offset);
            if (n < 0 && errno == EINTR)
                continue;
            if (n <= 0)
                throw std::runtime_error("unreadable continuous schedule");
            dest += n;
            bytes -= n;
            offset += n;
        }
    }

public:
    Continuous(uint64_t seconds, uint64_t interval, uint64_t owners, uint64_t keys,
               uint64_t clients, uint64_t rate, uint64_t hot, uint64_t percent)
        : lanes(clients), period(rate * interval) {
        struct stat st{};
        if (!interval || seconds % interval || seconds / interval > SparseEpoch::limit ||
            period > SparseAcks::max_operations || !clients || period % clients ||
            fstat(STDIN_FILENO, &st) || !S_ISREG(st.st_mode) ||
            st.st_size != off_t(8 * (header + seconds * rate)))
            throw std::invalid_argument("invalid continuous schedule");
        unsigned char buf[8 * header];
        load(buf, sizeof(buf), 0);
        size_t pos = 0;
        for (auto expected : std::array<uint64_t,header>{2,seconds,interval,owners,keys,clients,rate,hot,percent,block}) {
            if (word(buf + pos) != expected)
                throw std::invalid_argument("mismatched continuous plan");
            pos += 8;
        }
    }

    void reseed(uint64_t j, unsigned i, std::mt19937& rng, std::mt19937& cohort) const {
        if (j && j % period == i && j >= period) {
            auto seed = uint32_t((j / period) * 2048 + i);
            rng.seed(seed + 42);
            cohort.seed(seed + 1042);
        }
    }

    uint64_t prepare(uint64_t j, unsigned i, bool read) {
        auto& lane = lanes[i];
        const auto epoch = j / period, local = j % period;
        const auto rounds = period / lanes.size(), pos = local / lanes.size();
        if (pos % block == 0) {
            // File order is interval, lane, round. Never read a full
            // interval into the worker or synchronize with another lane.
            auto begin = Clock::now();
            load(lane.data, 8 * std::min<uint64_t>(block, rounds-pos),
                 8 * (header + epoch * period + i * rounds + pos));
            auto elapsed = uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now()-begin).count());
            ++lane.reads;
            lane.total_ns += elapsed;
            lane.max_ns = std::max(lane.max_ns, elapsed);
        }
        const auto v = word(lane.data + 8 * (pos % block));
        const auto stride = SparseAcks::max_operations;
        const auto source = (v-1) % stride;
        if (read ? v && (v >= epoch*stride + local + 1 || source >= period || source % lanes.size() != i)
                 : v != epoch*stride + local + 1)
            throw std::runtime_error("invalid continuous version");
        return v;
    }

    static uint64_t update(uint64_t checksum, uint64_t id, bool read, uint64_t version) {
        constexpr uint64_t prime = 1099511628211ULL;
        return (((checksum ^ (2*id + read)) * prime) ^ version) * prime;
    }

    bool confirm(unsigned i, uint64_t id, uint64_t version, bool read, bool accepted) {
        if (!accepted)
            throw std::runtime_error("continuous workload refused");
        auto& lane = lanes[i];
        // Order-sensitive replay check over verified replies only.
        lane.checksum = update(lane.checksum, id, read, version);
        return read && version;
    }

    void report(std::ostream& out, unsigned i, uint64_t count, uint64_t sets,
                uint64_t updated, size_t pending, uint64_t attempted,
                bool pipeline = false, bool sending = false) const {
        const auto& lane = lanes[i];
        out << "PREFIX lane=" << i << " replies=" << count << " sets=" << sets
            << " updated=" << updated << " pending=" << pending;
        if (pipeline)
            out << " sending=" << sending << " pending_checksum=" << attempted;
        else
            out << " attempted=" << attempted;
        out << " checksum=" << lane.checksum << " blocks=" << lane.reads
            << " read_ns=" << lane.total_ns << " max_ns=" << lane.max_ns << '\n';
    }
};
} // namespace bench
