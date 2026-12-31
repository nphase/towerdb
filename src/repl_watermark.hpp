// SPDX-License-Identifier: BUSL-1.1
// Crash-safe double-buffered (A/B slot) per-owner (epoch, lsn) watermark persistence.
#pragma once

#include "crc32c.hpp"
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unistd.h>
#include <utility>

namespace tower::repl {

struct WatermarkRecord {
    uint32_t partition_id = 0;
    uint64_t epoch = 0;
    uint64_t lsn = 0;
    uint32_t flags = 0;
    uint64_t seq = 0;
};

// Fixed 128-byte double-buffered A/B watermark file (two 64-byte CRC32C-protected slots).
// Each save() writes the alternate slot via full pwrite + fsync so a crash mid-write
// never corrupts the last committed watermark.
class WatermarkFile {
  public:
    static constexpr size_t kRecordBytes = 64;
    static constexpr size_t kFileBytes = 128;
    static constexpr std::array<char, 8> kMagic = {'T', 'W', 'R', 'W', 'M', '0', '1', '\0'};

    WatermarkFile() = default;

    WatermarkFile(const WatermarkFile&) = delete;
    WatermarkFile& operator=(const WatermarkFile&) = delete;

    WatermarkFile(WatermarkFile&& other) noexcept
        : fd_(std::exchange(other.fd_, -1)), path_(std::move(other.path_)),
          current_(std::exchange(other.current_, std::nullopt)),
          seq_(std::exchange(other.seq_, 0)), next_slot_(std::exchange(other.next_slot_, 0)) {}

    WatermarkFile& operator=(WatermarkFile&& other) noexcept {
        if (this != &other) {
            close_fd();
            fd_ = std::exchange(other.fd_, -1);
            path_ = std::move(other.path_);
            current_ = std::exchange(other.current_, std::nullopt);
            seq_ = std::exchange(other.seq_, 0);
            next_slot_ = std::exchange(other.next_slot_, 0);
        }
        return *this;
    }

    ~WatermarkFile() { close_fd(); }

    static WatermarkFile open(const std::string& path) {
        int fd = ::open(path.c_str(), O_RDWR | O_CREAT, 0644);
        if (fd < 0) {
            throw std::runtime_error("WatermarkFile open failed (" + path +
                                     "): " + std::strerror(errno));
        }
        WatermarkFile wf(fd, path);
        wf.reload_state();
        return wf;
    }

    std::optional<WatermarkRecord> load() const {
        if (fd_ < 0)
            return std::nullopt;
        auto [rec, slot] = read_best_slot(fd_);
        (void)slot;
        return rec;
    }

    bool save(uint32_t partition_id, uint64_t epoch, uint64_t lsn) {
        if (fd_ < 0)
            return false;
        const uint64_t next_seq = seq_ + 1;
        WatermarkRecord rec;
        rec.partition_id = partition_id;
        rec.epoch = epoch;
        rec.lsn = lsn;
        rec.flags = 0;
        rec.seq = next_seq;

        std::array<char, kRecordBytes> buf{};
        encode_record(rec, buf);

        const off_t offset = static_cast<off_t>(next_slot_ * kRecordBytes);
        if (!pwrite_all(fd_, buf.data(), buf.size(), offset))
            return false;
        while (::fsync(fd_) < 0) {
            if (errno == EINTR)
                continue;
            return false;
        }

        seq_ = next_seq;
        current_ = rec;
        next_slot_ ^= 1u;
        return true;
    }

    bool has_watermark() const noexcept { return current_.has_value(); }
    const std::optional<WatermarkRecord>& current() const noexcept { return current_; }
    uint32_t partition_id() const noexcept { return current_ ? current_->partition_id : 0; }
    uint64_t epoch() const noexcept { return current_ ? current_->epoch : 0; }
    uint64_t lsn() const noexcept { return current_ ? current_->lsn : 0; }
    uint64_t seq() const noexcept { return seq_; }
    const std::string& path() const noexcept { return path_; }
    int fd() const noexcept { return fd_; }

  private:
    int fd_ = -1;
    std::string path_;
    std::optional<WatermarkRecord> current_;
    uint64_t seq_ = 0;
    uint32_t next_slot_ = 0;

    WatermarkFile(int fd, std::string path) : fd_(fd), path_(std::move(path)) {}

    void close_fd() noexcept {
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
    }

    void reload_state() {
        auto [rec, best_slot] = read_best_slot(fd_);
        current_ = rec;
        if (rec) {
            seq_ = rec->seq;
            next_slot_ = best_slot ^ 1u;
        } else {
            seq_ = 0;
            next_slot_ = 0;
        }
    }

    static void put_le32(char* dst, uint32_t v) noexcept {
        dst[0] = static_cast<char>(v & 0xffu);
        dst[1] = static_cast<char>((v >> 8) & 0xffu);
        dst[2] = static_cast<char>((v >> 16) & 0xffu);
        dst[3] = static_cast<char>((v >> 24) & 0xffu);
    }

    static void put_le64(char* dst, uint64_t v) noexcept {
        for (int i = 0; i < 8; ++i)
            dst[i] = static_cast<char>((v >> (i * 8)) & 0xffu);
    }

    static uint32_t get_le32(const char* src) noexcept {
        return static_cast<uint32_t>(static_cast<unsigned char>(src[0])) |
               (static_cast<uint32_t>(static_cast<unsigned char>(src[1])) << 8) |
               (static_cast<uint32_t>(static_cast<unsigned char>(src[2])) << 16) |
               (static_cast<uint32_t>(static_cast<unsigned char>(src[3])) << 24);
    }

    static uint64_t get_le64(const char* src) noexcept {
        uint64_t v = 0;
        for (int i = 0; i < 8; ++i)
            v |= static_cast<uint64_t>(static_cast<unsigned char>(src[i])) << (i * 8);
        return v;
    }

    static void encode_record(const WatermarkRecord& rec,
                              std::array<char, kRecordBytes>& out) noexcept {
        out.fill('\0');
        std::memcpy(out.data(), kMagic.data(), kMagic.size());
        put_le64(out.data() + 8, rec.epoch);
        put_le64(out.data() + 16, rec.lsn);
        put_le32(out.data() + 24, rec.partition_id);
        put_le32(out.data() + 28, rec.flags);
        put_le64(out.data() + 32, rec.seq);
        const uint32_t crc = crc32c::compute(std::string_view(out.data(), 40));
        put_le32(out.data() + 40, crc);
    }

    static std::optional<WatermarkRecord> decode_record(
        const std::array<char, kRecordBytes>& in) noexcept {
        if (std::memcmp(in.data(), kMagic.data(), kMagic.size()) != 0)
            return std::nullopt;
        const uint32_t expected_crc = get_le32(in.data() + 40);
        const uint32_t actual_crc = crc32c::compute(std::string_view(in.data(), 40));
        if (actual_crc != expected_crc)
            return std::nullopt;
        WatermarkRecord rec;
        rec.epoch = get_le64(in.data() + 8);
        rec.lsn = get_le64(in.data() + 16);
        rec.partition_id = get_le32(in.data() + 24);
        rec.flags = get_le32(in.data() + 28);
        rec.seq = get_le64(in.data() + 32);
        if (rec.seq == 0)
            return std::nullopt;
        return rec;
    }

    static bool pread_exact(int fd, char* buf, size_t len, off_t offset) noexcept {
        size_t done = 0;
        while (done < len) {
            ssize_t n = ::pread(fd, buf + done, len - done, offset + static_cast<off_t>(done));
            if (n > 0) {
                done += static_cast<size_t>(n);
            } else if (n == 0) {
                return false;
            } else if (errno == EINTR) {
                continue;
            } else {
                return false;
            }
        }
        return true;
    }

    static bool pwrite_all(int fd, const char* buf, size_t len, off_t offset) noexcept {
        size_t done = 0;
        while (done < len) {
            ssize_t n = ::pwrite(fd, buf + done, len - done, offset + static_cast<off_t>(done));
            if (n > 0) {
                done += static_cast<size_t>(n);
            } else if (n < 0 && errno == EINTR) {
                continue;
            } else {
                return false;
            }
        }
        return true;
    }

    static std::pair<std::optional<WatermarkRecord>, uint32_t> read_best_slot(int fd) noexcept {
        std::optional<WatermarkRecord> best;
        uint32_t best_slot = 0;
        for (uint32_t slot = 0; slot < 2; ++slot) {
            std::array<char, kRecordBytes> buf{};
            if (!pread_exact(fd, buf.data(), buf.size(),
                             static_cast<off_t>(slot * kRecordBytes)))
                continue;
            auto rec = decode_record(buf);
            if (!rec)
                continue;
            if (!best || rec->seq > best->seq) {
                best = *rec;
                best_slot = slot;
            }
        }
        return {best, best_slot};
    }
};

} // namespace tower::repl
