// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "page_cache.hpp"
#include "replay_queue.hpp"
#include <array>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <cstdint>
#include <vector>

namespace tower {
struct CommitPublisher {
    virtual ~CommitPublisher() = default;
    // Return only after both durability barriers. Errors fence the owner.
    virtual void publish(uint64_t slot, std::string data) = 0;
};
// A record spans at most three pages. Cached pages may be discontiguous.
using PageViews = std::array<std::string_view, 3>;

// A completion may be borrowed only inside consume(). The reactor must copy
// any bytes needed for socket output before releasing the slot.
struct AsyncReader {
    static constexpr size_t limit = 32;
    // Keep foreground depth unchanged when checkpoint reads are enabled.
    static constexpr size_t copy_slots = 8;
    virtual ~AsyncReader() = default;
    virtual void submit(size_t slot, uint64_t block, size_t count) = 0;
    // A sub-page GET receives exactly the requested bytes. Other reads
    // use whole pages, including every page that can enter the cache.
    virtual size_t sector_bytes() const { return page; }
    virtual void submit_range(size_t, uint64_t, size_t, size_t, size_t) {
        throw std::logic_error("sector reads unavailable");
    }
    // Contiguous runs use consecutive maintenance slots. Implementations
    // with an owned buffer per request can handle them like ordinary reads.
    virtual void submit_reclaim(size_t slot, uint64_t block, size_t count) {
        submit(slot, block, count);
    }
    virtual void poll_reads() = 0;
    template <class Visitor> bool consume(size_t slot, Visitor visit) {
        auto data = completed(slot);
        if (!data)
            return false;
        struct Release {
            AsyncReader& reader;
            size_t slot;
            ~Release() { reader.release(slot); }
        } guard{*this, slot};
        visit(*data);
        return true;
    }

  private:
    virtual std::optional<std::string_view> completed(size_t slot) = 0;
    virtual void release(size_t slot) noexcept = 0;
};
// The engine owns foreground bytes through the final barrier. Shadow
// bytes remain live through the last transfer of the entire batch.
struct DataWrite {
    uint64_t block;
    std::string data;
};
// One publication group at a time. The owner polls until the final barrier
// completes. A submission or completion error is fatal at every stage.
class AsyncCommit {
  public:
    // The normal four-extent run and a page-limited run both fit in
    // the same 12-page DMA buffer. A wrap always starts another run.
    static constexpr size_t run_extents = 4;
    static constexpr size_t max_reclaim_pages = 3 * run_extents;
    static constexpr size_t wide_extents = AsyncReader::copy_slots - 1;
    static_assert(wide_extents == 7);
    static constexpr size_t set_extents = 8;
    // A single MSET or MSETNX has at most 63 pairs. A fresh ring
    // command starts with no pending bytes and each extent holds
    // at least one record, so it cannot seal more extents than pairs.
    static constexpr size_t multi_extents = 63;
    enum class Packing { separate, reclaim, sets, multi_set, reclaim_pages };
    enum class Stage { idle, shadow, data, data_flush, descriptor, final_flush };
    Stage current_stage() const { return stage; }
    size_t unissued_extents() const { return unissued.size(); }
    size_t data_commands() const { return commands; }
    bool descriptor_fua() const { return forced; }

  private:
    Stage stage = Stage::idle;
    uint64_t slot = 0;
    std::string bytes;

    std::span<const DataWrite> unissued;
    size_t run_limit = 1;
    bool forced = false;
    size_t commands = 0;
    void issue_extent() {
        const auto& first = unissued.front();
        size_t count = 1;
        if (run_limit > 1) {
            // Stop at a physical discontinuity, including the end of
            // the owner's circular range. The logical extents stay intact.
            size_t pages = first.data.size() / page;
            while (count < run_limit && count < unissued.size() &&
                   unissued[count].block == first.block + pages) {
                pages += unissued[count].data.size() / page;
                ++count;
            }
        }
        auto run = unissued.first(count);
        unissued = unissued.subspan(count);
        ++commands;
        if (count == 1)
            submit_write(first.block, first.data);
        else
            submit_run(run);
    }
    void next_extent() {
        if (unissued.empty()) {
            stage = Stage::data_flush;
            submit_flush();
        } else {
            stage = Stage::data;
            issue_extent();
        }
    }

    virtual void submit_run(std::span<const DataWrite> run) = 0;
    virtual void submit_flush() = 0;
    virtual void submit_write(uint64_t block, std::string_view data) = 0;
    // Return true only when successful completion of this specific write
    // guarantees persistence. Never infer that from the data flush.
    virtual bool submit_descriptor(uint64_t block, std::string_view data) {
        submit_write(block, data);
        return false;
    }
    virtual bool step_done() = 0;

  public:
    virtual ~AsyncCommit() = default;
    // Use the same DMA slot for unpublished checkpoint data. It stays
    // exclusive until the owner consumes the last completion. Only the
    // later bank switch can flush and publish this data.
    void start_shadow(std::span<const DataWrite> extents) {
        if (stage != Stage::idle || extents.empty() || extents.size() > AsyncReader::copy_slots + 1)
            throw std::logic_error("invalid shadow batch");
        for (auto& e : extents)
            if (e.block < 2)
                throw std::logic_error("shadow extent overlaps descriptor");
        stage = Stage::shadow;
        run_limit = 1;
        commands = 0;
        unissued = extents;
        issue_extent();
    }
    bool poll_shadow() {
        if (stage != Stage::shadow)
            throw std::logic_error("no active shadow batch");
        if (!step_done())
            return false;
        if (!unissued.empty()) {
            issue_extent();
            return false;
        }
        stage = Stage::idle;
        return true;
    }
    bool writing_data() const { return stage == Stage::data; }
    void start(uint64_t block, std::string data, std::span<const DataWrite> extents,
               Packing packing = Packing::separate) {
        if (stage != Stage::idle || block > 1 || data.size() != page)
            throw std::logic_error("invalid async commit");
        const bool by_page = packing == Packing::reclaim_pages;
        if (packing != Packing::separate) {
            const auto limit = packing == Packing::multi_set ? multi_extents :
                               by_page ? max_reclaim_pages :
                               packing == Packing::sets ? set_extents : wide_extents;
            if (extents.size() > limit)
                throw std::logic_error("oversized data batch");
            size_t pages = 0;
            for (const auto& e : extents) {
                if (e.block < 2 || e.block > UINT64_MAX - 3 || e.data.empty() ||
                    e.data.size() > 3 * page || e.data.size() % page)
                    throw std::logic_error("invalid data extent");
                pages += e.data.size() / page;
            }
            if (by_page && pages > max_reclaim_pages)
                throw std::logic_error("oversized relocation window");
            if (packing != Packing::reclaim || extents.size() > run_extents) {
                unsigned breaks = 0;
                for (size_t i = 1; i < extents.size(); ++i) {
                    const auto& prior = extents[i - 1];
                    if (extents[i].block != prior.block + prior.data.size() / page && ++breaks > 1)
                        throw std::logic_error("fragmented data batch");
                }
            }
        }
        run_limit = packing == Packing::separate ? 1 : by_page ? max_reclaim_pages : run_extents;
        forced = false;
        commands = 0;
        bytes = std::move(data);
        slot = block;
        unissued = extents;
        next_extent();
    }
    bool poll_commit() {
        if (stage == Stage::idle || stage == Stage::shadow)
            throw std::logic_error("no active commit");
        if (!step_done())
            return false;
        if (stage == Stage::data) {
            next_extent();
            return false;
        }
        if (stage == Stage::data_flush) {
            stage = Stage::descriptor;
            forced = submit_descriptor(slot, bytes);
            return false;
        }
        if (stage == Stage::descriptor && !forced) {
            stage = Stage::final_flush;
            submit_flush();
            return false;
        }
        stage = Stage::idle;
        return true;
    }
};
// All addresses above the transport are local to the owning engine.
struct NamespaceSlice {
    uint64_t pages, count, owner;
    uint64_t length() const {
        if (count < 2 || count > 64 || owner >= count || pages / count < 32 ||
            pages / count > (1ULL << 40))
            throw std::invalid_argument("NVMe slice geometry");
        return pages / count;
    }
    uint64_t base() const { return length() * owner; }
    bool operator==(const NamespaceSlice&) const = default;
};
class ProgressTrace;
class SetDevice;
struct Device : CommitPublisher {
    // Set once before replay, shared by the maintenance and submission paths.
    void prohibit_writes() { protected_media = true; }
    bool read_only() const { return protected_media; }
    void require_writable() const {
        if (protected_media)
            throw std::logic_error("write on read-only storage");
    }
    std::shared_ptr<ProgressTrace> progress_trace;
    // A slice spans the logical group. The NVMe transport translates its
    // owner to a controller-local offset exactly once at startup.
    std::optional<NamespaceSlice> slice;
    std::string set_identity;
    size_t member_count() const {
        if (set_identity.empty())
            return 1;
        size_t n = static_cast<unsigned char>(set_identity.front());
        if (!slice || n < 2 || n > slice->count || slice->count % n ||
            set_identity.size() != 33 + 60 * n)
            throw std::invalid_argument("invalid NVMe membership");
        return n;
    }
    virtual AsyncCommit* async_commit(bool = false) { return nullptr; }
    virtual void enable_descriptor_fua() {
        throw std::invalid_argument("descriptor FUA requires direct PCIe");
    }
    virtual AsyncReader* async_reader(size_t) { return nullptr; }
    bool created = false, profile_reads = false;
    uint64_t read_ns = 0;
    uint64_t blocks = 0, reads = 0, writes = 0, barriers = 0;
    virtual ~Device() = default;
    // Available only on explicitly rotated NVMe sets.
    virtual SetDevice* rotated() { return nullptr; }
    virtual void transfer(uint64_t block, char* data, size_t count, bool write) = 0;
    virtual void sync() = 0;
    // The device owner calls this on its maintenance timer even while idle.
    virtual void service() {}
    void publish(uint64_t slot, std::string data) override {
        require_writable();
        sync();
        write(slot, std::move(data));
        sync();
    }
    // A separate handle and scratch buffer for publishing a sealed file extent.
    virtual std::unique_ptr<Device> publisher() { return {}; }
    uint64_t cache_hits = 0, cache_misses = 0;
    void configure_cache(size_t pages, std::optional<uint64_t> ring_head = {}, bool protect_hits = false) {
        pool = PageCache(pages, ring_head ? blocks - 2 : 0, ring_head.value_or(0), protect_hits);
        cache_hits = cache_misses = 0;
    }
    void reset_ring_cache() {
        if (pool.ring_order())
            configure_cache(0);
    }
    void retire_cache(uint64_t pages, uint64_t next) { pool.retire(pages, next); }
    bool protecting_cache() const { return pool.protecting(); }
    void cool_cache(uint64_t block, size_t count) { pool.cool(block, count); }
    std::vector<std::string> gather(const std::vector<uint64_t>& addresses);
    // Check an entire extent before reserving a device slot. The owner must
    // prevent block reuse until completion and install only complete pages.
    // Borrowed only until the next cache installation or reconfiguration.
    std::optional<PageViews> cached_pages(uint64_t block, size_t count, bool scan = false);
    std::optional<std::string> cached_read(uint64_t block, size_t count, bool scan = false);
    void cache_fill(uint64_t block, std::string_view data);
    std::string read(uint64_t block, size_t count = 1);
    void write(uint64_t block, std::string data);

    // Keep partial extents in the first two pages, so every refill is
    // aligned for direct I/O. Speculation stops at the committed run end.
    static constexpr size_t replay_pages = ReplayQueue::pages;
    struct alignas(page) ReplayBuffer {
        char data[(replay_pages + 2) * page];
    };
    bool can_read_ahead() const { return !pool.enabled() && supports_read_ahead(); }
    ReplayStats replay_stats;
    virtual void configure_replay(size_t) {
        throw std::invalid_argument("parallel replay requires NVMe");
    }
    void read_replay(uint64_t block, ReplayBuffer& buffer, size_t carry, size_t count,
                     size_t remaining);

  private:
    bool protected_media = false;
    virtual ReplayQueue* replay_queue() { return nullptr; }
    virtual bool supports_read_ahead() const { return false; }
    void read_media(uint64_t block, char* data, size_t count);
    PageCache pool;
    virtual std::vector<std::string> gather_uncached(const std::vector<uint64_t>& addresses);
};
enum class OpenMode { regular, existing, create };
std::unique_ptr<Device> open_file(const std::string& path, uint64_t blocks, bool direct,
                                  OpenMode mode = OpenMode::regular, bool prefill = false);
// Inherit the exact read-only file descriptions locked and hashed by snapshot.py.
std::unique_ptr<Device> open_backup_fd(int fd);
#ifdef TOWER_SPDK
struct NvmeHealth {
    std::string identity;
    uint16_t group_id = 0;
    std::array<uint8_t, 512> smart{}, endurance{};
};

struct NvmeAdmin {
    virtual ~NvmeAdmin() = default;
    virtual std::vector<NvmeHealth> health() = 0;
    virtual void service() = 0;
};
struct NvmeSet {
    std::shared_ptr<NvmeAdmin> admin;
    std::vector<std::unique_ptr<Device>> owners;
};
std::vector<NvmeHealth> nvme_layout_health(const std::string& path, size_t owners,
                                           std::string& identity);
NvmeSet open_nvme_layout(const std::string& path, size_t owners,
                         std::optional<std::string_view> expected_serials = {});
NvmeSet open_nvme_set(const std::string& transport, unsigned nsid, bool no_pci, size_t count,
                      std::optional<std::string_view> restore_serial = {});
std::unique_ptr<Device> open_nvme(const std::string& transport, unsigned nsid, bool no_pci);
#endif
} // namespace tower
