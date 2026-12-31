// SPDX-License-Identifier: BUSL-1.1
#include "repl_watermark.hpp"
#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <stdexcept>
#include <string>
#include <unistd.h>

namespace {

struct TempWatermarkPath {
    int fd = -1;
    std::string path;

    TempWatermarkPath() {
        std::string tmpl = "/tmp/tower_fuzz_wm_XXXXXX";
        fd = ::mkstemp(tmpl.data());
        if (fd < 0)
            throw std::runtime_error("mkstemp failed for fuzz_watermark");
        path = std::move(tmpl);
    }

    ~TempWatermarkPath() {
        if (fd >= 0) {
            ::close(fd);
            fd = -1;
        }
        if (!path.empty())
            ::unlink(path.c_str());
    }

    void rewrite(const uint8_t* data, size_t size) {
        if (::ftruncate(fd, 0) != 0)
            throw std::runtime_error("ftruncate failed");
        size_t done = 0;
        while (done < size) {
            ssize_t n = ::pwrite(fd, data + done, size - done, static_cast<off_t>(done));
            if (n > 0) {
                done += static_cast<size_t>(n);
            } else if (n < 0 && errno == EINTR) {
                continue;
            } else {
                throw std::runtime_error("pwrite failed");
            }
        }
    }
};

TempWatermarkPath& fuzz_temp_file() {
    static TempWatermarkPath tmp;
    return tmp;
}

} // namespace

void fuzz_watermark_one(const uint8_t* data, size_t size) {
    if (!data && size != 0)
        return;

    const size_t clamped = std::min<size_t>(size, 256);
    auto& tmp = fuzz_temp_file();
    tmp.rewrite(data, clamped);

    auto wf = tower::repl::WatermarkFile::open(tmp.path);
    auto loaded = wf.load();
    if (wf.has_watermark() != loaded.has_value())
        __builtin_trap();

    if (loaded) {
        if (loaded->seq == 0)
            __builtin_trap();
        if (wf.partition_id() != loaded->partition_id || wf.epoch() != loaded->epoch ||
            wf.lsn() != loaded->lsn || wf.seq() != loaded->seq)
            __builtin_trap();

        // Exercise A/B alternate-slot save + reopen roundtrip when a valid slot was decoded.
        const uint64_t next_lsn = loaded->lsn + 1;
        if (loaded->seq < UINT64_MAX && wf.save(loaded->partition_id, loaded->epoch, next_lsn)) {
            auto reopened = tower::repl::WatermarkFile::open(tmp.path);
            if (!reopened.has_watermark() || reopened.lsn() != next_lsn ||
                reopened.epoch() != loaded->epoch || reopened.partition_id() != loaded->partition_id)
                __builtin_trap();
        }
    }
}

#ifndef TOWER_FUZZ_SMOKE
extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    fuzz_watermark_one(data, size);
    return 0;
}
#endif
