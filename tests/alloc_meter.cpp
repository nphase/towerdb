// SPDX-License-Identifier: BUSL-1.1
#include "../tools/alloc_meter.hpp"
#include <cstdint>
#include <new>
#include <stdexcept>
#include <thread>

int main() {
    using tower::meter::sample;
    // Use the entry points directly so the compiler cannot elide a new-expression.
    auto before = sample();
    auto* wide = ::operator new(8202);
    auto* aligned = ::operator new[](19, std::align_val_t{4096}, std::nothrow);
    auto* small = ::operator new(0, std::nothrow);
    auto active = sample();
    if (!small || !aligned || reinterpret_cast<uintptr_t>(aligned) % 4096 ||
        active.calls - before.calls != 3 || active.bytes - before.bytes != 8221 ||
        active.wide - before.wide != 1)
        throw std::runtime_error("meter allocation or alignment");
    ::operator delete(small);
    ::operator delete[](aligned, std::align_val_t{4096});
    auto local = sample();
    if (local.frees - active.frees != 2 || local.cross != active.cross)
        throw std::runtime_error("meter local frees");
    // Take both snapshots on the worker, inside the thread's lifetime.
    std::thread worker([wide] {
        auto start = sample();
        ::operator delete(wide);
        auto end = sample();
        if (end.frees - start.frees != 1 || end.cross - start.cross != 1 ||
            end.cross_bytes - start.cross_bytes != 8202 || end.wide_cross - start.wide_cross != 1)
            throw std::runtime_error("meter remote free");
    });
    worker.join();
}
