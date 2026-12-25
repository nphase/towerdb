// SPDX-License-Identifier: BUSL-1.1
#include "io.hpp"
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <stdexcept>
#include <system_error>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace tower {
std::optional<PageViews> Device::cached_pages(uint64_t block, size_t count, bool scan) {
    if (!count || count > 3 || block >= blocks || count > blocks - block)
        throw std::out_of_range("invalid read extent");
    if (!pool.enabled() || block < 2)
        return {};
    PageViews pages{};
    for (size_t i = 0; i < count; ++i) {
        auto data = pool.find(block + i, scan);
        if (!data) {
            // Keep one contiguous transfer even on a partial hit.
            cache_misses += count;
            return {};
        }
        pages[i] = std::string_view(data, page);
    }
    cache_hits += count;
    return pages;
}
std::optional<std::string> Device::cached_read(uint64_t block, size_t count, bool scan) {
    auto pages = cached_pages(block, count, scan);
    if (!pages)
        return {};
    std::string data;
    data.reserve(count * page);
    for (size_t i = 0; i < count; ++i)
        data.append((*pages)[i]);
    return data;
}
void Device::cache_fill(uint64_t block, std::string_view data) {
    if (!pool.enabled())
        return;
    size_t count = data.size() / page;
    if (!count || count > 3 || data.size() % page || block >= blocks || count > blocks - block)
        throw std::out_of_range("invalid cache extent");
    for (size_t i = 0; i < count; ++i)
        pool.install(block + i, data.data() + i * page);
}
std::string Device::read(uint64_t block, size_t count) {
    if (auto hit = cached_read(block, count))
        return std::move(*hit);
    std::string data(count * page, 0);
    read_media(block, data.data(), count);
    cache_fill(block, data);
    return data;
}
void Device::read_replay(uint64_t block, ReplayBuffer& buffer, size_t carry, size_t count,
                         size_t remaining) {
    if (!can_read_ahead() || carry > 2 || !count || count > replay_pages ||
        block < 2 || block >= blocks || remaining > blocks - block ||
        count != std::min(remaining, replay_pages))
        throw std::out_of_range("invalid replay read");
    auto* output = buffer.data + carry * page;
    size_t peak = 1;
    if (auto* queue = replay_queue()) {
        peak = queue->read(block, count, remaining, output);
        reads += count;
    } else {
        read_media(block, output, count);
    }
    replay_stats.peak = std::max<uint64_t>(replay_stats.peak, peak);
    ++replay_stats.windows;
    replay_stats.pages += count;
}
void Device::read_media(uint64_t block, char* data, size_t count) {
    if (profile_reads) {
        using namespace std::chrono;
        auto start = steady_clock::now();
        transfer(block, data, count, false);
        read_ns += duration_cast<nanoseconds>(steady_clock::now() - start).count();
    } else {
        transfer(block, data, count, false);
    }
    reads += count;
}
void Device::write(uint64_t block, std::string data) {
    require_writable();
    size_t count = data.size() / page;
    if (!count || count > 3 || data.size() % page || block >= blocks || count > blocks - block)
        throw std::out_of_range("invalid write extent");
    transfer(block, data.data(), count, true);
    writes += count;
    cache_fill(block, data);
}

std::vector<std::string> Device::gather_uncached(const std::vector<uint64_t>& addresses) {
    std::vector<std::string> result;
    result.reserve(addresses.size());
    for (auto block : addresses) {
        auto& bytes = result.emplace_back(page, 0);
        transfer(block, bytes.data(), 1, false);
        ++reads;
    }
    return result;
}

std::vector<std::string> Device::gather(const std::vector<uint64_t>& addresses) {
    for (auto block : addresses)
        if (block >= blocks)
            throw std::out_of_range("gather address");
    if (!pool.enabled())
        return gather_uncached(addresses);
    std::vector<uint64_t> missing;
    std::vector<std::string> result(addresses.size());
    for (size_t i = 0; i < addresses.size(); ++i) {
        auto block = addresses[i];
        if (auto hit = pool.find(block)) {
            result[i].assign(hit, page);
            ++cache_hits;
        } else {
            missing.push_back(block);
            cache_misses += block >= 2;
        }
    }
    if (!missing.empty()) {
        auto fetched = gather_uncached(missing);
        size_t next = 0;
        for (size_t i = 0; i < result.size(); ++i) {
            if (!result[i].empty())
                continue;
            result[i] = std::move(fetched.at(next++));
            pool.install(addresses[i], result[i].data());
        }
    }
    return result;
}

namespace {
[[noreturn]] void fail(const char* operation) {
    throw std::system_error(errno, std::generic_category(), operation);
}
struct File final : Device {
    int fd = -1;
    alignas(page) char buffer[page * 3];
    ~File() override {
        if (fd >= 0)
            close(fd);
    }
    void transfer(uint64_t b, char* data, size_t count, bool write) override {
        // Long replay reads already have an aligned destination. Ordinary
        // reads and writes still use the small aligned bounce buffer.
        if (!count || count > replay_pages || (write && count > 3))
            throw std::out_of_range("invalid file transfer");
        char* bytes = count > 3 ? data : buffer;
        const size_t n = count * page;
        if (write)
            std::memcpy(bytes, data, n);
        ssize_t rc;
        do {
            rc = write ? pwrite(fd, bytes, n, b * page) : pread(fd, bytes, n, b * page);
        } while (rc < 0 && errno == EINTR);
        if (rc < 0)
            fail("data I/O");
        if (size_t(rc) != n)
            throw std::runtime_error("short data I/O");
        if (!write && bytes != data)
            std::memcpy(data, bytes, n);
    }
    bool supports_read_ahead() const override { return true; }
    std::unique_ptr<Device> publisher() override {
        require_writable();
        auto other = std::make_unique<File>();
        other->fd = fcntl(fd, F_DUPFD_CLOEXEC, 0);
        if (other->fd < 0)
            fail("duplicate database fd");
        other->blocks = blocks;
        return other;
    }
    void sync() override {
        require_writable();
#ifdef __APPLE__
        if (fcntl(fd, F_FULLFSYNC) < 0)
            fail("F_FULLFSYNC");
#else
        if (fdatasync(fd))
            fail("fdatasync");
#endif
        ++barriers;
    }
};
} // namespace
std::unique_ptr<Device> open_backup_fd(int fd) {
    auto f = std::make_unique<File>();
    f->fd = fcntl(fd, F_DUPFD_CLOEXEC, 3);
    if (f->fd < 0)
        fail("duplicate backup fd");
    struct stat st {};
    if (fstat(f->fd, &st))
        fail("stat backup");
    if (!S_ISREG(st.st_mode) || (fcntl(f->fd, F_GETFL) & O_ACCMODE) != O_RDONLY ||
        st.st_size < 32 * off_t(page) || st.st_size % page || uint64_t(st.st_size) / page > (1ULL << 40))
        throw std::invalid_argument("invalid read-only backup file");
    if (flock(f->fd, LOCK_EX | LOCK_NB))
        fail("lock backup");
    f->blocks = uint64_t(st.st_size) / page;
    f->prohibit_writes();
    return f;
}

std::unique_ptr<Device> open_file(const std::string& path, uint64_t blocks, bool direct,
                                  OpenMode mode, bool prefill) {
    if (blocks < 32 || blocks > (1ULL << 40))
        throw std::invalid_argument("file geometry");
    auto f = std::make_unique<File>();
    int flags = (mode == OpenMode::existing ? O_RDONLY : O_RDWR) | O_CLOEXEC | O_NOFOLLOW;
#ifdef O_DIRECT
    if (direct)
        flags |= O_DIRECT;
#else
    if (direct)
        throw std::invalid_argument("O_DIRECT requires Linux");
#endif
    if (mode != OpenMode::existing)
        f->fd = open(path.c_str(), flags | O_CREAT | O_EXCL, 0600);
    bool created = f->fd >= 0;
    if (mode == OpenMode::existing || (mode == OpenMode::regular && !created && errno == EEXIST))
        f->fd = open(path.c_str(), flags);
    if (f->fd < 0 || flock(f->fd, LOCK_EX | LOCK_NB))
        fail("open/lock database");
    struct stat st {};
    if (fstat(f->fd, &st))
        fail("stat database");
    if (!S_ISREG(st.st_mode))
        throw std::runtime_error("expected regular file");
    f->created = created;
    if (mode == OpenMode::existing)
        f->prohibit_writes();
    if (created) {
        if (ftruncate(f->fd, blocks * page))
            fail("size database");
        if (prefill) {
            // Only a freshly O_EXCL-created file reaches here. Force data
            // allocation before accepting clients, including the final tail.
            struct alignas(page) Chunk {
                char bytes[256 * page]{};
            };
            auto zeros = std::make_unique<Chunk>();
            for (uint64_t block = 0; block < blocks; block += 256) {
                size_t len = std::min<uint64_t>(256, blocks - block) * page;
                ssize_t rc;
                do {
                    rc = pwrite(f->fd, zeros->bytes, len, block * page);
                } while (rc < 0 && errno == EINTR);
                if (rc < 0)
                    fail("prefill database");
                if (size_t(rc) != len)
                    throw std::runtime_error("short prefill");
            }
        }
        f->sync();
        auto slash = path.rfind('/');
        auto dir = slash == std::string::npos ? "." : path.substr(0, slash + 1);
        int d = open(dir.c_str(), O_RDONLY | O_DIRECTORY);
        if (d < 0)
            fail("open parent");
        int rc = fsync(d);
        int err = errno;
        close(d);
        if (rc)
            throw std::system_error(err, std::generic_category(), "fsync parent");
    } else if (uint64_t(st.st_size) != blocks * page)
        throw std::runtime_error("database size mismatch");
    f->blocks = blocks;
    return f;
}
} // namespace tower
