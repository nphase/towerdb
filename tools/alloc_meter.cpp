// SPDX-License-Identifier: BUSL-1.1
// Separate diagnostic executable. These headers change size classes, so
// never use this build for the RSS or latency comparison.
#include "alloc_meter.hpp"
#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <cstring>
#include <dlfcn.h>
#include <limits>
#include <memory>
#include <new>

namespace {
constexpr size_t wide = 8202; // libstdc++ reserve(8192 + RESP framing) and NUL
struct alignas(128) Row {
    std::atomic<uint64_t> calls{}, bytes{}, frees{}, cross{}, cross_bytes{}, wide{}, wide_cross{};
};
constinit Row rows[256];
constinit std::atomic<size_t> next{0};

Row* local() noexcept {
    thread_local size_t id = next.fetch_add(1, std::memory_order_relaxed);
    if (id >= std::size(rows))
        std::abort();
    return rows + id;
}
struct Header {
    void* base;
    Row* thread;
    size_t size;
};

void* allocate(size_t n, size_t alignment) {
    alignment = std::max(alignment, alignof(Header));
    size_t bytes = n ? n : 1;
    if (bytes > std::numeric_limits<size_t>::max() - sizeof(Header) - (alignment - 1))
        throw std::bad_alloc();
    size_t space = bytes + alignment - 1;
    auto* raw = static_cast<char*>(std::malloc(sizeof(Header) + space));
    if (!raw)
        throw std::bad_alloc();
    void* ptr = raw + sizeof(Header);
    if (!std::align(alignment, bytes, ptr, space))
        std::abort();
    auto* row = local();
    ::new (static_cast<char*>(ptr) - sizeof(Header)) Header{raw, row, n};
    row->calls.fetch_add(1, std::memory_order_relaxed);
    row->bytes.fetch_add(n, std::memory_order_relaxed);
    if (n == wide)
        row->wide.fetch_add(1, std::memory_order_relaxed);
    return ptr;
}

void release(void* ptr) noexcept {
    if (!ptr)
        return;
    auto* header = reinterpret_cast<Header*>(static_cast<char*>(ptr) - sizeof(Header));
    auto* row = local();
    row->frees.fetch_add(1, std::memory_order_relaxed);
    if (header->thread != row) {
        row->cross.fetch_add(1, std::memory_order_relaxed);
        row->cross_bytes.fetch_add(header->size, std::memory_order_relaxed);
        if (header->size == wide)
            row->wide_cross.fetch_add(1, std::memory_order_relaxed);
    }
    std::free(header->base);
}
} // namespace

void* operator new(size_t n) { return allocate(n, __STDCPP_DEFAULT_NEW_ALIGNMENT__); }
void* operator new[](size_t n) { return allocate(n, __STDCPP_DEFAULT_NEW_ALIGNMENT__); }
void* operator new(size_t n, std::align_val_t a) { return allocate(n, size_t(a)); }
void* operator new[](size_t n, std::align_val_t a) { return allocate(n, size_t(a)); }
// A preloaded allocator can supply its own nothrow overloads. They must
// use the same header as throwing new, including on constructor failure.
void* operator new(size_t n, const std::nothrow_t&) noexcept {
    try { return ::operator new(n); } catch (...) { return nullptr; }
}
void* operator new[](size_t n, const std::nothrow_t&) noexcept {
    try { return ::operator new[](n); } catch (...) { return nullptr; }
}
void* operator new(size_t n, std::align_val_t a, const std::nothrow_t&) noexcept {
    try { return ::operator new(n, a); } catch (...) { return nullptr; }
}
void* operator new[](size_t n, std::align_val_t a, const std::nothrow_t&) noexcept {
    try { return ::operator new[](n, a); } catch (...) { return nullptr; }
}
void operator delete(void* p, const std::nothrow_t&) noexcept { release(p); }
void operator delete[](void* p, const std::nothrow_t&) noexcept { release(p); }
void operator delete(void* p, std::align_val_t, const std::nothrow_t&) noexcept { release(p); }
void operator delete[](void* p, std::align_val_t, const std::nothrow_t&) noexcept { release(p); }
void operator delete(void* p) noexcept { release(p); }
void operator delete[](void* p) noexcept { release(p); }
void operator delete(void* p, size_t) noexcept { release(p); }
void operator delete[](void* p, size_t) noexcept { release(p); }
void operator delete(void* p, std::align_val_t) noexcept { release(p); }
void operator delete[](void* p, std::align_val_t) noexcept { release(p); }
void operator delete(void* p, size_t, std::align_val_t) noexcept { release(p); }
void operator delete[](void* p, size_t, std::align_val_t) noexcept { release(p); }

namespace tower::meter {
Counts sample() {
    Counts c;
    for (auto& row : rows) {
        c.calls += row.calls.load(std::memory_order_relaxed);
        c.bytes += row.bytes.load(std::memory_order_relaxed);
        c.frees += row.frees.load(std::memory_order_relaxed);
        c.cross += row.cross.load(std::memory_order_relaxed);
        c.cross_bytes += row.cross_bytes.load(std::memory_order_relaxed);
        c.wide += row.wide.load(std::memory_order_relaxed);
        c.wide_cross += row.wide_cross.load(std::memory_order_relaxed);
    }
    return c;
}
bool mimalloc() {
    Dl_info info{};
    return dladdr(reinterpret_cast<void*>(&std::malloc), &info) && info.dli_fname &&
           std::strstr(info.dli_fname, "libmimalloc.so");
}
} // namespace tower::meter
