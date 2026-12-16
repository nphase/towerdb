#include "io.hpp"
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <stdexcept>
#include <system_error>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace tower {
std::string Device::read(uint64_t block, size_t count) {
    if (!count || count > 3 || block >= blocks || count > blocks - block)
        throw std::out_of_range("invalid read extent");
    std::string data(count * page, 0);
    transfer(block, data.data(), count, false);
    reads += count;
    return data;
}
void Device::write(uint64_t block, std::string data) {
    size_t count = data.size() / page;
    if (!count || count > 3 || data.size() % page || block >= blocks || count > blocks - block)
        throw std::out_of_range("invalid write extent");
    transfer(block, data.data(), count, true);
    writes += count;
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
        const size_t n = count * page;
        if (write)
            std::memcpy(buffer, data, n);
        ssize_t rc;
        do {
            rc = write ? pwrite(fd, buffer, n, b * page) : pread(fd, buffer, n, b * page);
        } while (rc < 0 && errno == EINTR);
        if (rc < 0)
            fail("data I/O");
        if (size_t(rc) != n)
            throw std::runtime_error("short data I/O");
        if (!write)
            std::memcpy(data, buffer, n);
    }
    std::unique_ptr<Device> publisher() override {
        auto other = std::make_unique<File>();
        other->fd = fcntl(fd, F_DUPFD_CLOEXEC, 0);
        if (other->fd < 0)
            fail("duplicate database fd");
        other->blocks = blocks;
        return other;
    }
    void sync() override {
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
std::unique_ptr<Device> open_file(const std::string& path, uint64_t blocks, bool direct,
                                  OpenMode mode) {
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
    if (created) {
        if (ftruncate(f->fd, blocks * page))
            fail("size database");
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
