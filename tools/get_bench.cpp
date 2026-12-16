// SPDX-License-Identifier: BUSL-1.1
// Isolate dispatch through RESP encoding. No simulated storage or network delay.
#include "reactor.hpp"
#include "histogram.hpp"
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <new>
using namespace tower;

namespace {
size_t allocations, requested;
}

// This benchmark is single-threaded. Count ordinary C++ allocations only.
void* operator new(size_t bytes) {
    ++allocations;
    requested += bytes;
    if (void* p = std::malloc(bytes ? bytes : 1))
        return p;
    throw std::bad_alloc();
}
void operator delete(void* p) noexcept { std::free(p); }
void operator delete(void* p, size_t) noexcept { std::free(p); }

namespace {
struct Media final : Device, AsyncReader {
    std::string bytes;
    View pending;
    Media() {
        blocks = 256;
        bytes.resize(blocks * page);
    }
    void transfer(uint64_t block, char* p, size_t count, bool write) override {
        auto base = bytes.data() + block * page;
        if (write)
            std::memcpy(base, p, count * page);
        else
            std::memcpy(p, base, count * page);
    }
    void sync() override {}
    AsyncReader* async_reader(size_t) override { return this; }
    void submit(size_t, uint64_t block, size_t count) override {
        if (!pending.empty())
            throw std::logic_error("unexpected concurrent read");
        pending = View(bytes).substr(block * page, count * page);
    }
    void poll_reads() override {}
#ifdef TOWER_OWNED_READS
    // Build this same fixture against the old NVMe completion contract.
    std::optional<std::string> take(size_t) override {
        std::string data(pending);
        pending = {};
        return data;
    }
#else
    std::optional<View> completed(size_t) override { return pending; }
    void release(size_t) noexcept override { pending = {}; }
#endif
};

void run(bool cached, size_t size) {
    constexpr size_t keys = 16, warmup = 1024, iterations = 100000;
    Media media;
    Engine db(media, 64, true);
    std::array<std::string, keys> key, expected;
    for (size_t i = 0; i < keys; ++i) {
        key[i] = "key-" + std::to_string(1000 + i);
        std::string value(size, char(i));
        db.put({key[i], value});
        expected[i] = "$" + std::to_string(size) + "\r\n" + value + "\r\n";
    }
    db.commit();
    if (cached)
        media.configure_cache(128);
    Reactor reactor(media, db, nullptr, "durable", 10, 8);
    ReplyTarget target;
    Args args{"GET", ""};
    Histogram latency;
    using namespace std::chrono;
    auto get = [&](size_t i, bool measure) {
        auto id = i % keys;
        args[1] = key[id];
        target.output.clear();
        auto start = steady_clock::now();
        if (!reactor.dispatch(target, args, false, true))
            throw std::runtime_error("rejected GET");
        if (target.awaiting_reply)
            reactor.advance();
        auto end = steady_clock::now();
        if (target.awaiting_reply || target.output != expected[id])
            throw std::runtime_error("wrong reply");
        if (measure)
            latency.add(duration_cast<nanoseconds>(end - start).count());
    };
    for (size_t i = 0; i < warmup; ++i)
        get(i, false);
    auto before = reactor.submitted;
    allocations = requested = 0;
    for (size_t i = 0; i < iterations; ++i)
        get(i, true);
    auto count = allocations, bytes = requested;
    if (reactor.submitted - before != (cached ? 0 : iterations))
        throw std::runtime_error("unexpected read path");
    std::cout << "cache=" << cached << " value=" << size << " gets=" << iterations
              << " allocations=" << count << " allocated_bytes=" << bytes
              << " p50_ns=" << latency.percentile(5000)
              << " p99_ns=" << latency.percentile(9900) << '\n';
}
} // namespace

int main() {
    for (size_t size : {128, 8192})
        for (bool cached : {false, true})
            run(cached, size);
}
