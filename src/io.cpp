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
#ifdef TOWER_IO_URING
#include <liburing.h>
#endif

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
struct File final : Device
#ifdef TOWER_IO_URING
    , AsyncReader, AsyncCommit
#endif
{
    int fd = -1;
    alignas(page) char buffer[page * 3];
#ifdef TOWER_IO_URING
    static constexpr uint64_t kCommitTag = 0x10000ULL;
    struct UringSlot {
        size_t count = 0;
        size_t bytes = 0;
        bool active = false;
        bool done = false;
        int res = 0;
    };
    bool ring_init = false;
    io_uring ring{};
    size_t pending_sqes = 0;
    char* read_dma = nullptr;
    size_t read_slots_count = 0;
    std::vector<UringSlot> read_slots;
    char* commit_dma = nullptr;
    size_t commit_pages = 0;
    bool commit_active = false;
    bool commit_done = false;
    bool commit_is_flush = false;
    size_t commit_expected = 0;
    int commit_res = 0;

    static char* alloc_aligned_pages(size_t pages) {
        void* ptr = nullptr;
        if (posix_memalign(&ptr, page, pages * page) != 0 || !ptr)
            throw std::bad_alloc();
        std::memset(ptr, 0, pages * page);
        return static_cast<char*>(ptr);
    }
    void ensure_ring() {
        if (ring_init)
            return;
        int rc = io_uring_queue_init(256, &ring, 0);
        if (rc < 0)
            throw std::system_error(-rc, std::generic_category(), "io_uring_queue_init");
        ring_init = true;
    }
    void flush_sqes() {
        if (!pending_sqes)
            return;
        int rc;
        do {
            rc = io_uring_submit(&ring);
        } while (rc == -EINTR);
        if (rc < 0)
            throw std::system_error(-rc, std::generic_category(), "io_uring_submit");
        pending_sqes = 0;
    }
    void drain_cqes() {
        if (!ring_init)
            return;
        flush_sqes();
        io_uring_cqe* cqe = nullptr;
        while (io_uring_peek_cqe(&ring, &cqe) == 0 && cqe) {
            const uint64_t tag = io_uring_cqe_get_data64(cqe);
            const int res = cqe->res;
            io_uring_cqe_seen(&ring, cqe);
            if (tag == kCommitTag) {
                commit_done = true;
                commit_res = res;
            } else if (tag < read_slots.size()) {
                read_slots[tag].done = true;
                read_slots[tag].res = res;
            }
        }
    }
    io_uring_sqe* acquire_sqe() {
        io_uring_sqe* sqe = io_uring_get_sqe(&ring);
        if (!sqe) {
            flush_sqes();
            sqe = io_uring_get_sqe(&ring);
            if (!sqe)
                throw std::runtime_error("io_uring SQ full");
        }
        return sqe;
    }
    void submit_ring(bool immediate = true) {
        ++pending_sqes;
        if (immediate || pending_sqes >= 8)
            flush_sqes();
    }
    AsyncReader* async_reader(size_t n) override {
        if (!n || n > AsyncReader::limit + AsyncReader::copy_slots)
            throw std::invalid_argument("invalid io_uring read depth");
        if (read_dma)
            throw std::logic_error("duplicate async reader");
        ensure_ring();
        read_dma = alloc_aligned_pages(n * 3);
        read_slots_count = n;
        read_slots.assign(n, UringSlot{});
        return this;
    }
    void submit(size_t slot, uint64_t block, size_t count) override {
        if (slot >= read_slots_count || read_slots[slot].active || !count || count > 3 ||
            block >= blocks || count > blocks - block)
            throw std::out_of_range("invalid io_uring read extent");
        read_slots[slot] = UringSlot{count, count * page, true, false, 0};
        io_uring_sqe* sqe = acquire_sqe();
        io_uring_prep_read(sqe, fd, read_dma + slot * 3 * page,
                           static_cast<unsigned>(count * page), block * page);
        io_uring_sqe_set_data64(sqe, static_cast<uint64_t>(slot));
        submit_ring(false);
    }
    void submit_reclaim(size_t slot, uint64_t block, size_t count) override {
        if (slot >= read_slots_count || read_slots[slot].active || !count ||
            count > AsyncCommit::max_reclaim_pages || block < 2 || block >= blocks ||
            count > blocks - block || slot * 3 + count > read_slots_count * 3)
            throw std::out_of_range("invalid io_uring reclaim read extent");
        read_slots[slot] = UringSlot{count, count * page, true, false, 0};
        io_uring_sqe* sqe = acquire_sqe();
        io_uring_prep_read(sqe, fd, read_dma + slot * 3 * page,
                           static_cast<unsigned>(count * page), block * page);
        io_uring_sqe_set_data64(sqe, static_cast<uint64_t>(slot));
        submit_ring(false);
    }
    void poll_reads() override { drain_cqes(); }
    std::optional<std::string_view> completed(size_t slot) override {
        if (slot >= read_slots_count || !read_slots[slot].active)
            throw std::logic_error("inactive io_uring read slot");
        if (!read_slots[slot].done)
            return {};
        if (read_slots[slot].res < 0)
            throw std::system_error(-read_slots[slot].res, std::generic_category(), "io_uring read");
        if (static_cast<size_t>(read_slots[slot].res) != read_slots[slot].bytes)
            throw std::runtime_error("short io_uring read");
        return std::string_view(read_dma + slot * 3 * page, read_slots[slot].bytes);
    }
    void release(size_t slot) noexcept override {
        if (slot < read_slots_count && read_slots[slot].active) {
            reads += read_slots[slot].count;
            read_slots[slot] = {};
        }
    }
    AsyncCommit* async_commit(bool coalesce = false) override {
        if (commit_dma)
            throw std::logic_error("duplicate async publisher");
        ensure_ring();
        commit_pages = coalesce ? AsyncCommit::max_reclaim_pages : 3;
        commit_dma = alloc_aligned_pages(commit_pages);
        return this;
    }
    void submit_write(uint64_t block, std::string_view data) override {
        require_writable();
        const size_t count = data.size() / page;
        if (!count || count > commit_pages || data.size() % page || block >= blocks ||
            count > blocks - block)
            throw std::logic_error("invalid io_uring commit extent");
        std::memcpy(commit_dma, data.data(), data.size());
        commit_active = true;
        commit_done = false;
        commit_is_flush = false;
        commit_expected = data.size();
        commit_res = 0;
        io_uring_sqe* sqe = acquire_sqe();
        io_uring_prep_write(sqe, fd, commit_dma, static_cast<unsigned>(data.size()), block * page);
        io_uring_sqe_set_data64(sqe, kCommitTag);
        submit_ring();
        writes += count;
    }
    void submit_run(std::span<const DataWrite> run) override {
        require_writable();
        if (!commit_dma || run.size() < 2 || run.size() > AsyncCommit::max_reclaim_pages ||
            current_stage() != Stage::data)
            throw std::logic_error("unexpected io_uring data run");
        const uint64_t block = run.front().block;
        size_t used = 0;
        for (const auto& e : run) {
            if (block < 2 || e.block != block + used / page ||
                e.data.size() > commit_pages * page - used)
                throw std::logic_error("invalid io_uring data run");
            std::memcpy(commit_dma + used, e.data.data(), e.data.size());
            used += e.data.size();
        }
        const size_t count = used / page;
        if (block >= blocks || count > blocks - block)
            throw std::out_of_range("io_uring data run out of range");
        commit_active = true;
        commit_done = false;
        commit_is_flush = false;
        commit_expected = used;
        commit_res = 0;
        io_uring_sqe* sqe = acquire_sqe();
        io_uring_prep_write(sqe, fd, commit_dma, static_cast<unsigned>(used), block * page);
        io_uring_sqe_set_data64(sqe, kCommitTag);
        submit_ring();
        writes += count;
    }
    void submit_flush() override {
        require_writable();
        commit_active = true;
        commit_done = false;
        commit_is_flush = true;
        commit_expected = 0;
        commit_res = 0;
        io_uring_sqe* sqe = acquire_sqe();
        io_uring_prep_fsync(sqe, fd, IORING_FSYNC_DATASYNC);
        io_uring_sqe_set_data64(sqe, kCommitTag);
        submit_ring();
        ++barriers;
    }
    bool step_done() override {
        if (!commit_done)
            drain_cqes();
        if (!commit_done)
            return false;
        commit_active = false;
        commit_done = false;
        if (commit_res < 0)
            throw std::system_error(-commit_res, std::generic_category(),
                                    commit_is_flush ? "io_uring fdatasync" : "io_uring write");
        if (!commit_is_flush && static_cast<size_t>(commit_res) != commit_expected)
            throw std::runtime_error("short io_uring write");
        return true;
    }
#endif
    ~File() override {
#ifdef TOWER_IO_URING
        if (ring_init)
            io_uring_queue_exit(&ring);
        std::free(read_dma);
        std::free(commit_dma);
#endif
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
