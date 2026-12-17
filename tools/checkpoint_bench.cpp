// SPDX-License-Identifier: BUSL-1.1
// Isolate allocation, publication and reset stalls with a large, sparse index.
#include "engine.hpp"
#include <charconv>
#include <chrono>
#include <cstring>
#include <iostream>

using namespace tower;
namespace {
using Clock = std::chrono::steady_clock;
uint64_t elapsed(Clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
}

struct Memory final : Device {
    std::string bytes;
    Memory() {
        blocks = 2048;
        bytes.resize(page * blocks);
    }
    void transfer(uint64_t b, char* p, size_t n, bool write) override {
        auto slot = bytes.data() + b * page;
        std::memcpy(write ? slot : p, write ? p : slot, n * page);
    }
    void sync() override {}
};

void run(size_t keys, bool reserved) {
    Memory disk;
    auto start = Clock::now();
    Engine db(disk, keys, true);
    if (reserved)
        db.reserve_checkpoint();
    auto startup = elapsed(start);
    for (size_t i = 0; i < 128; ++i)
        db.put({std::to_string(i), std::string(8192, char(i))});
    db.commit();
    for (size_t round = 1; round <= 3; ++round) {
        uint64_t longest = 0, reset_calls = 0, reset_max = 0, late = 0, steps = 0;
        start = Clock::now();
        db.checkpoint();
        auto first = elapsed(start);
        while (db.copying()) {
            bool reset = db.resetting();
            auto t = Clock::now();
            db.maintain(10, 8);
            auto duration = elapsed(t);
            longest = std::max(longest, duration);
            ++steps;
            late += duration >= 250000;
            if (reset) {
                ++reset_calls;
                reset_max = std::max(reset_max, duration);
            }
        }
        auto total = elapsed(start);
        if (db.cleaned != round || db.size() != 128)
            throw std::runtime_error("checkpoint progress");
        for (size_t i = 0; i < 128; ++i) {
            auto record = db.get(std::to_string(i), 10);
            if (!record || record->value != std::string(8192, char(i)))
                throw std::runtime_error("data changed");
        }
        std::cout << "SWITCH keys=" << keys << " reserved=" << reserved << " round=" << round
                  << " startup_ns=" << startup << " begin_ns=" << first << " steps=" << steps
                  << " max_step_ns=" << longest << " steps_ge250us=" << late
                  << " reset_steps=" << reset_calls << " max_reset_ns=" << reset_max
                  << " total_ns=" << total << std::endl;
    }
}
} // namespace

int main(int argc, char** argv) try {
    size_t keys = 0;
    View arg = argc == 2 ? argv[1] : "";
    auto end = arg.data() + arg.size();
    auto r = std::from_chars(arg.data(), end, keys);
    if (r.ec != std::errc{} || r.ptr != end || keys < 128 || keys > 100000000)
        throw std::invalid_argument("checkpoint_bench KEY_CAPACITY (128 through 100000000)");
    for (bool reserved : {false, true, true, false})
        run(keys, reserved);
} catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
}
