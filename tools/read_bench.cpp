// SPDX-License-Identifier: BUSL-1.1
// Reopen a latency-client fixture without initializing, writing or committing it.
#include "engine.hpp"
#include "histogram.hpp"
#include <charconv>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <random>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#ifdef __linux__
#include <linux/fs.h>
#include <sys/ioctl.h>
#endif

using namespace tower;
namespace {
class Reader final : public Device {
    struct File {
        int fd;
        ~File() {
            if (fd >= 0)
                close(fd);
        }
    } file;
    alignas(page) char buffer[page * 3];

  public:
    Reader(const char* path, bool direct)
        : file{open(path, O_RDONLY | O_CLOEXEC | O_NONBLOCK | O_EXCL
#ifdef __linux__
                              | (direct ? O_DIRECT : 0)
#endif
                        )} {
#ifndef __linux__
        if (direct)
            throw std::invalid_argument("direct requires Linux");
#endif
        struct stat st {};
        if (file.fd < 0 || fstat(file.fd, &st) || flock(file.fd, LOCK_EX | LOCK_NB))
            throw std::runtime_error("cannot open and exclusively lock fixture");
        uint64_t bytes = 0;
        if (S_ISREG(st.st_mode))
            bytes = st.st_size;
#ifdef __linux__
        else if (S_ISBLK(st.st_mode) && direct) {
            if (ioctl(file.fd, BLKGETSIZE64, &bytes))
                throw std::runtime_error("cannot determine device size");
        }
#endif
        else
            throw std::runtime_error("expected regular file or direct Linux block device");
        if (bytes % page)
            throw std::runtime_error("unaligned image size");
        blocks = bytes / page;
    }
    void transfer(uint64_t block, char* data, size_t count, bool write) override {
        if (write || !count || count > 3 || block >= blocks || count > blocks - block)
            throw std::runtime_error("invalid read-only operation");
        ssize_t rc;
        do {
            rc = pread(file.fd, buffer, count * page, block * page);
        } while (rc < 0 && errno == EINTR);
        if (rc != ssize_t(count * page))
            throw std::runtime_error("read failed");
        std::memcpy(data, buffer, count * page);
    }
    void sync() override { throw std::logic_error("read-only"); }
};
size_t number(View text, size_t high) {
    size_t n = 0;
    auto end = text.data() + text.size();
    auto result = std::from_chars(text.data(), end, n);
    if (result.ec != std::errc{} || result.ptr != end || n == 0 || n > high)
        throw std::invalid_argument("invalid benchmark size");
    return n;
}
} // namespace

int main(int argc, char** argv) try {
    if (argc != 6)
        throw std::invalid_argument(
            "read_bench file|direct|tcp|pcie TARGET KEYS VALUE_BYTES READS");
    View mode = argv[1];
    size_t count = number(argv[3], 100000000), bytes = number(argv[4], 8192);
    size_t samples = number(argv[5], 1000000000);
    std::unique_ptr<Device> device;
    if (mode == "file" || mode == "direct")
        device = std::make_unique<Reader>(argv[2], mode == "direct");
#ifdef TOWER_SPDK
    else if (mode == "tcp" || mode == "pcie")
        device = open_nvme(argv[2], 1, mode == "tcp");
#endif
    else
        throw std::invalid_argument("unsupported backend");
    Engine db(*device, count);
    if (db.size() != count)
        throw std::runtime_error("fixture key count");
    std::string expected(bytes, 'x');
    Histogram time;
    std::mt19937 rng(43);
    using namespace std::chrono;
    uint64_t slow = 0;
    auto lookup = [&](uint64_t id, bool timed) {
        auto key = "bench:" + std::to_string(id);
        for (size_t j = 0; j < std::min(bytes, sizeof(id)); ++j)
            expected[j] = static_cast<char>(id >> (8 * j));
        auto start = steady_clock::now();
        auto record = db.get(key, 0);
        auto ns = duration_cast<nanoseconds>(steady_clock::now() - start).count();
        if (!record || record->key != key || record->value != expected || record->expires)
            throw std::runtime_error("fixture mismatch");
        if (timed) {
            time.add(ns);
            slow += ns >= 250000;
        }
    };
    for (size_t i = 0; i < count; ++i)
        lookup(i, false);
    auto reads = device->reads;
    for (size_t i = 0; i < samples; ++i)
        lookup(rng() % count, true);
    if (device->writes || device->barriers)
        throw std::runtime_error("unexpected mutation");
    std::cout << "READ backend=" << mode << " keys=" << count << " value_bytes=" << bytes
              << " samples=" << time.count << " generation=" << db.epoch()
              << " pages_read=" << device->reads - reads << " p50_ns=" << time.percentile(5000)
              << " p99_ns=" << time.percentile(9900) << " p999_ns=" << time.percentile(9990)
              << " max_ns=" << time.maximum << " over_budget=" << slow << std::endl;
} catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
}
