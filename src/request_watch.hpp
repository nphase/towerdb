// SPDX-License-Identifier: BUSL-1.1
#pragma once
#ifdef TOWER_SCRATCH
#include "scratch.hpp"
#endif
#include "request_trace.hpp"
#include <new>
#ifdef __linux__
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#endif

namespace tower {
// The benchmark owns the anonymous file and reads it only after the
// server exits. Neither the file size nor the row addresses can change.
class RequestWatch {
    std::span<RequestSample> rows;

  public:
    explicit RequestWatch(int fd) {
        if (!fd)
            return;
#ifdef __linux__
        constexpr int seals = F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL;
        struct stat st{};
#ifdef TOWER_EXPIRY_WATCH
        constexpr size_t limit = 60 * 16000;
#elif defined(TOWER_SCRATCH)
        constexpr auto limit = scratch::trace_limit;
#else
        constexpr auto limit = RequestTrace::group_limit;
#endif
        if (fd < 3 || fcntl(fd, F_GET_SEALS) != seals || fstat(fd, &st) ||
            !S_ISREG(st.st_mode) || st.st_nlink || st.st_size <= 0 ||
            st.st_size % sizeof(RequestSample) ||
            st.st_size / sizeof(RequestSample) > limit)
            throw std::invalid_argument("invalid request recording");
        auto data = mmap(nullptr, st.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (data == MAP_FAILED)
            throw std::runtime_error("cannot map request recording");
        auto count = st.st_size / sizeof(RequestSample);
        rows = {new (data) RequestSample[count]{}, count};
#else
        throw std::invalid_argument("request recording requires Linux");
#endif
    }
    RequestWatch(const RequestWatch&) = delete;
    RequestWatch& operator=(const RequestWatch&) = delete;
    ~RequestWatch() {
#ifdef __linux__
        if (!rows.empty())
            munmap(rows.data(), rows.size_bytes());
#endif
    }
    std::span<RequestSample> samples() const { return rows; }
};
} // namespace tower
