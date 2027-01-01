// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "io.hpp"
#include "expiry.hpp"
#include "prefix_map.hpp"
#include "work_profile.hpp"
#include "store.hpp"
#include <memory>
#include <future>
#include <atomic>
#include <array>
#include <bitset>
#include <functional>

namespace tower {
struct Record {
    std::string key, value;
    uint64_t expires = 0;
    bool deleted = false;
};
struct Full : std::runtime_error {
    enum class Limit { pages, keys };
    Limit limit;
    explicit Full(const char* message, Limit which = Limit::pages)
        : std::runtime_error(message), limit(which) {}
};

// One reactor owns the engine. Device errors are fatal and must fence the owner.
class Engine {
  public:
    enum class Format { banks, ring };
    enum class RingIndex { standard, compact, dense, word };
    // A standalone backup has no embedded slice identity. Validate routing
    // during offline replay, before any replacement writes.
    struct ReplayOwner {
        size_t id, count;
    };

  private:
    struct Bank {
        static constexpr size_t region = 256;
        Bank(size_t capacity, unsigned id, Layout layout = Layout::linear, size_t span = 0)
            : index(capacity, layout, span), id(id), earliest((index.slots() + region - 1) / region) {}
        // A stale lower bound may prompt an early scan. Insertions must
        // lower it even if the sweep has already passed this slot.
        void note(size_t slot, uint64_t expires) {
            if (expires)
                earliest.note(slot / region, expires);
        }
        Index index;
        unsigned id;
        ExpiryBounds earliest;
        size_t used = 0, count = 0;
        std::string pending;
    };
    Device& io;
    size_t capacity, span;
    uint64_t generation = 0;
    Bank active;
    // Ring slots never move between keys except through erase and insert.
    // Keep exact, owned key bytes only. No cached value, TTL or locator.
    struct OverwriteKey {
        size_t slot = SIZE_MAX;
        uint16_t length = 0;
        char bytes[256];
    };
    std::unique_ptr<OverwriteKey[]> overwrite_keys;
    size_t overwrite_slots = 0;
    bool known_key(Index::Probe candidate, View key) const;
    void set_active(Index::Probe p, uint64_t address);
    void supersede(Index::Probe p);
    void erase_active(Index::Probe p);
    // In the circular layout used is the physical append position. Occupied
    // includes at most two skipped pages when an extent cannot fit at the end.
    bool ring;
    struct Ring {
        size_t head = 0, occupied = 0, gap = 0, remaining = 0, start = 0;
        // Rebuilt during replay. One extent can hold several records or
        // span several pages. Wrap padding never contributes an extent.
        size_t extents = 0, remaining_extents = 0;
        bool automatic = false, changed = false, pack = false, pack_appends = false;
        bool pack_records = false, pack_set = false, pack_window = false;
        // Optional estimate rebuilt during replay. No per-key state.
        bool headroom = false;
        size_t indexed = 0, ceiling = 0;
    } log;
    std::unique_ptr<PrefixMap> prefix;
    PrefixMap::Plan trim;
    void plan_trim();
    void finish_trim();
    static constexpr size_t relocation_reserve = 3, wrap_reserve = 2, slice_extents = 4;
    size_t put_reserve() const {
        // Leave one deletion page. At high fill, keep enough additional
        // space for the rest of a cleanup slice, capped at 1% on small logs.
        constexpr auto extra = relocation_reserve * (slice_extents - 1);
        return 1 + (ring ? std::min(extra, span / 100) : 0);
    }
    size_t data_limit() const {
        return ring ? span - wrap_reserve - relocation_reserve : span;
    }
    size_t trigger_pages(size_t percent) const {
        return std::min((data_limit() * percent + 99) / 100,
                        data_limit() - put_reserve() - (relocation_reserve - 1));
    }
    bool contains(const Bank& b, size_t block, size_t count) const;
    void wrap(size_t pages);
    struct Retirement {
        size_t before = 0, retired = 0, released = 0, written = 0;
        size_t saved = 0, splits = 0, shrunk = 0;
        bool shared_set = false;
        size_t window_saved = 0;
    } retirement;
    struct ReclaimSet {
        Record value;
        std::optional<uint64_t> verified;
    };
    void reclaim(uint64_t now, size_t budget, const std::atomic<bool>* waiting,
                 View prefetched = {}, ReclaimSet* joined = nullptr, bool by_page = false);
    void finish_reclaim(bool keep_for_batch = false);
    std::unique_ptr<Bank> shadow, spare;
    bool reserved = false, preparing = false;
    size_t reset_region = 0;
    void retire_shadow();
    size_t cursor = 0, sweep = 0, retry_after = 0;
    size_t expiry_budget = 0;
    bool expiry_pending(uint64_t now) const {
        return expiry_budget && (sweep % Bank::region || active.earliest.due(now));
    }
    // A turn with 32 maximum tombstones has fewer than three pages
    // of bytes. Each of the two drains can add one partial page. Keep
    // the reserves and a maximum foreground SET available throughout.
    bool can_sweep_during_reclaim() const {
        return expiry_budget && log.remaining && !needs_set_space(256, 8192, true) &&
               pages() - log.gap + 5 + put_reserve() + 3 <= data_limit();
    }
    size_t step_pct = 50;
    bool dirty = false;
    uint64_t live_scan_retired_pages = 0;
    uint64_t live_scan_bank_switches = 0;
    // Collisions can only postpone an unrelated GET. No key bytes retained.
    using Pending = std::bitset<4096>;
    std::unique_ptr<Pending> pending_keys;
    size_t offset(const Bank& b) const { return 2 + b.id * span; }
    void drain(Bank& b);
    std::string descriptor(const Bank& b) const;
    void publish(Bank& b, CommitPublisher* helper = nullptr);
    std::future<void> pending_commit;
    void finish_commit();
    // Only the reactor may interleave unchanged GETs between these calls.
    template <class> friend class BasicReactor;
    // Counts before staging the foreground group or cleaner publication.
    // Only the owning reactor uses these while the final flush is pending.
    size_t prior_keys = 0;
    uint64_t prior_logical = 0;
    // A foreground command, checkpoint window or reclamation slice owns
    // these bytes exclusively until its last DMA completion.
    bool collecting = false;
    std::vector<DataWrite> staged;
    View staged_at(uint64_t block) const;
    void begin_command(bool stage_data);
    bool begin_publication(AsyncCommit& writer,
                           AsyncCommit::Packing packing = AsyncCommit::Packing::separate,
                           bool readers_idle = true);
    bool poll_publication(AsyncCommit& writer);
    void finish_extents();
    // Planning doesn't move the copy cursor. Collect a small window of sealed
    // extents, then validate the window again on the owner before applying it.
    struct CopyBatch {
        struct Source {
            uint64_t address = 0, block = 0;
            size_t pages = 0, index_slot = 0;
            std::string bytes;
            // Number of adjacent sources owned by this pending completion.
            size_t reading = 0;
        };
        std::array<Source, AsyncReader::copy_slots> sources;
        uint64_t checkpoint = 0;
        unsigned bank = 0;
        size_t start = 0, count = 0, changed = 0;
        size_t reclaim_limit = slice_extents;
        // Only the next ring prefix may reuse the undecoded suffix. These
        // bytes are owned by the reactor, never borrowed from a DMA slot.
        struct ReadAhead {
            explicit ReadAhead(size_t capacity) { bytes.reserve(capacity); }
            std::string bytes;
            size_t head = 0;
            uint64_t completed = 0;
        };
        std::optional<ReadAhead> ahead;
    };
    uint64_t checkpoint_id = 0;
    bool defer_unscanned = false, skip_empty = false;
    size_t planned_end = 0;
    static size_t record_pages(size_t key, size_t value);
    bool needs_set_space(size_t key, size_t value, bool early = false,
                         size_t extents_per_turn = 0) const;
    void inspect_expiry(uint64_t now, size_t slot, const Record& r);
    void plan_expiry(uint64_t now, CopyBatch& batch);
    bool stage_expiry(uint64_t now, CopyBatch& batch, AsyncCommit& writer);
    void plan_reclaim(CopyBatch& batch, bool wide);
    void stage_reclaim(uint64_t now, CopyBatch& batch, AsyncCommit& writer, bool coalesce,
                       ReclaimSet* joined = nullptr, bool by_page = false);
    void plan_copy(CopyBatch& batch, size_t budget);
    bool apply_copy(uint64_t now, CopyBatch& batch, AsyncCommit* writer);
    void maintenance(uint64_t now, size_t budget, const std::atomic<bool>* waiting, CopyBatch* batch);
    void replay(std::optional<ReplayOwner> owner);
    template <class Visitor> size_t walk_committed(Visitor visitor, PrefixMap* rebuilding = nullptr);
    Record load(const Bank& b, size_t addr, View first = {});
    Index::Probe probe(const Bank& b, View key, Record* out = nullptr);
    void append(Bank& b, const Record& r, Index::Probe p);
    // Only the owning reactor can supply an address verified by inspect_get.
    void put_checked(Record r, std::optional<uint64_t> verified);
    // Conservative even for staged bytes. A fingerprint match alone
    // could lead to another candidate on disk. Never treat it as a hit.
    bool needs_key_check(View key) const {
        auto p = active.index.find(hash_key(key), [](uint64_t) { return true; });
        return p.found && !known_key(p, key);
    }

  public:
    WorkProfile* work = nullptr;
    static void preflight_slice(Device& device, bool initialize, Format format = Format::banks);
    struct FileImage {
        uint64_t first, pages, slot;
        std::string descriptor;
        uint64_t low_pages = 0; // Wrapped data starting at physical page two.
        Format format = Format::banks;
        std::string descriptor_for(const Device& target) const;
    };
    // Convert only a validated committed layout, without replay or initialization.
    static FileImage file_image(Device& device);
    Engine(Device& device, size_t max_keys, bool initialize = false, Format format = Format::banks,
           std::optional<ReplayOwner> owner = {}, RingIndex index = RingIndex::standard,
           bool reclaim_headroom = false, bool trim_prefix = false);
    size_t prefix_bytes() const { return prefix ? prefix->bytes() : 0; }
    size_t index_bytes() const { return active.index.bytes(); }
    unsigned index_tag_bits() const { return active.index.tag_bits(); }
    std::optional<Record> get(View key, uint64_t now);
    // Valid only until the next mutation, maintenance pass or bank switch.
    struct ReadPlan {
        uint64_t address, block;
        size_t pages;
    };
  private:
    std::optional<ReadPlan> plan_candidate(Index::Probe candidate) const;
    Index::Probe candidate_after(View key, uint64_t previous) const;
    std::optional<ReadPlan> plan_overwrite(View key) const;

  public:
    std::optional<ReadPlan> plan_get(View key) const;
    // Continue a full-key collision search on an unchanged, sealed index.
    std::optional<ReadPlan> plan_after(View key, uint64_t previous) const;
    // Value pieces borrow the supplied pages. A collision carries no
    // borrowed bytes and can continue with the next matching tag.
    struct Candidate {
        enum State { hit, expired, collision } state;
        PageViews value{};
        uint64_t expires = 0; // Verified together with value on a hit.
    };
    Candidate inspect_get(const ReadPlan& plan, View key, uint64_t now, const PageViews& pages) const;
    // Contiguous bytes starting at the record header, with no borrowed
    // prefix or padding outside the completed transfer.
    Candidate inspect_record(const ReadPlan& plan, View key, uint64_t now, View bytes) const;
    std::vector<std::optional<Record>> multi_get(const std::vector<View>& keys, uint64_t now);
    void configure_overwrite_cache(size_t bytes);
    size_t overwrite_cache_bytes() const { return overwrite_slots * sizeof(OverwriteKey); }
    size_t overwrite_hits = 0;
    void put(Record r);
    void batch(std::vector<Record> records);
    void commit(CommitPublisher* helper = nullptr);
    void track_mutations() {
        if (dirty || pending_commit.valid())
            throw std::logic_error("cannot start tracking an uncommitted group");
        pending_keys = std::make_unique<Pending>();
    }
    bool unchanged(View key) const {
        return pending_keys && !pending_keys->test(hash_key(key) % pending_keys->size());
    }
    void periodic();
    // Optional startup allocation. Keep both banks through subsequent switches.
    void reserve_checkpoint();
    void defer_mirrors() {
        if (copying())
            throw std::logic_error("cannot change mirroring during a checkpoint");
        defer_unscanned = true;
    }
    void skip_empty_slots() {
        if (copying())
            throw std::logic_error("cannot change scanning during a checkpoint");
        skip_empty = true;
    }
    // When the new bank still exceeds the high-water mark, wait for
    // this fraction of the remaining pages before starting another copy.
    void checkpoint_step(size_t percent) {
        if (!percent || percent > 50)
            throw std::invalid_argument("invalid checkpoint step");
        step_pct = percent;
    }
    void ring_start(size_t percent) {
        if (!ring || percent < 75 || percent > 95 || copying())
            throw std::invalid_argument("invalid ring cleaning trigger");
        // On tiny devices even the largest foreground extent must fit
        // immediately below the trigger, with all reserves intact.
        log.start = trigger_pages(percent);
        log.ceiling = trigger_pages(90);
        retry_after = 0;
    }
    size_t indexed_pages() const { return log.indexed; }
    size_t cleaning_trigger() const {
        if (!log.headroom)
            return log.start;
        // Spend at most half the distance between the indexed page
        // estimate and the data limit before commencing another pass.
        // Never lower an explicit threshold or raise it past 90%.
        return std::max(log.start, std::min(log.ceiling, (data_limit() + log.indexed) / 2));
    }
    void configure_ring_cache(size_t pages, bool protect_hits = false) {
        if (!ring || !pages || copying() || retirement.retired)
            throw std::invalid_argument("ring cache requires an idle circular log");
        io.configure_cache(pages, log.head, protect_hits);
    }
    void enable_reclaim_packing(bool records = false, bool joined = false, bool window = false) {
        if (!ring || copying())
            throw std::invalid_argument("reclamation packing requires an idle circular log");
        log.pack = true;
        log.pack_records = records || joined || window;
        log.pack_set = joined;
        log.pack_window = window;
    }
    void enable_append_packing() {
        if (!ring || copying() || dirty || collecting || pending_commit.valid())
            throw std::invalid_argument("append packing requires an idle circular log");
        log.pack_appends = true;
    }
    void enable_expiry_budget(size_t reads) {
        if (!ring || !reads || reads > 32 || expiry_budget || copying())
            throw std::invalid_argument("expiry budget requires a circular log and 1 to 32 reads");
        active.earliest.build();
        expiry_budget = reads;
    }
    void checkpoint();
    // For fenced offline readers. Walk in physical log order with bounded
    // read-ahead. Include current expired values until actually removed.
    bool can_visit_committed() const noexcept {
        return !dirty && !pending_commit.valid() && !collecting && staged.empty() &&
               !retirement.retired && !copying() && active.pending.empty();
    }
    void visit_committed(const std::function<void(const Record&)>& visitor);
    // Incremental O(1)-RAM committed-record cursor for non-blocking live streaming.
    struct LiveScanCursor {
        size_t block = 0;
        size_t left = 0;
        size_t gap = 0;
        unsigned bank_id = 0;
        uint64_t start_retired = 0;
        uint64_t scanned_pages = 0;
        uint64_t start_bank_switches = 0;
        bool ring_mode = false;
        bool active = false;
        bool done = false;
        bool invalidated = false;
        std::vector<Record> buffered;
        size_t buffered_pos = 0;

        bool finished() const noexcept { return done || invalidated; }
    };
    LiveScanCursor begin_live_scan() const;
    // Advances cursor by up to max_records / max_bytes (0 = unlimited bytes), populating out.
    // Returns true while cursor remains valid (even when done == true); returns false if
    // concurrent reclamation or a dual-bank switch invalidated the cursor's remaining range.
    bool next_live_scan(LiveScanCursor& cur, std::vector<Record>& out, size_t max_records = 1024,
                        size_t max_bytes = 256ULL * 1024, uint64_t now_ms = 0);
    template <class Visitor> void visit(Visitor visitor) {
        for (size_t i = 0; i < active.index.slots(); ++i)
            if (auto addr = active.index.at(i); addr >= 2)
                visitor(load(active, addr));
    }
    std::vector<Record> records();
    void maintain(uint64_t now, size_t budget, const std::atomic<bool>* waiting = nullptr);
    bool needs_cleaning() const {
        if (io.read_only())
            return false;
        if (ring)
            return !copying() && pages() - log.gap >= retry_after &&
                   pages() - log.gap >= cleaning_trigger();
        return !copying() && pages() >= retry_after &&
               (pages() * 4 >= span * 3 || active.index.deleted() * 8 > active.index.slots());
    }
    bool copying() const { return log.remaining || preparing || bool(shadow); }
    bool resetting() const { return preparing; }
    size_t size() const { return active.count; }
    size_t deleted_slots() const { return active.index.deleted(); }
    // Diagnostic only. Walk the probe sequence of a key known to be
    // absent, including every tag collision, without reading payloads.
    size_t miss_probes(uint64_t hash) const {
        return active.index.find(hash, [](uint64_t) { return false; }).probes;
    }
    size_t pages() const {
        return (ring ? log.occupied : active.used) + (active.pending.size() + page - 1) / page;
    }
    size_t gap_pages() const { return log.gap; }
    struct RingStats {
        uint64_t scanned = 0, relocated = 0, wraps = 0, skipped_pages = 0, released_padding = 0;
        uint64_t packed_pages_saved = 0, repack_splits = 0, repack_shrunk_pages = 0;
        uint64_t repacked_windows = 0, window_pages_saved = 0;
        uint64_t packed_sets = 0;
        uint64_t trim_commits = 0, trim_pages = 0, trim_extents = 0;
    } ring_stats;
    size_t bank_pages() const { return span; }
    size_t ring_extents() const { return log.extents; }
    uint64_t read_ns() const { return io.read_ns; }
    uint64_t epoch() const { return generation; }
    struct CheckpointStats {
        // Cumulative since open. Counts include an abandoned destination's
        // work, except for the three fields sampled only at publication.
        uint64_t skipped = 0;
        uint64_t copied = 0, mirrored = 0, deferred = 0, shadow_pages = 0, aborted = 0;
        uint64_t retired_pages = 0, published_pages = 0, min_free_pages = 0;
    } checkpoints;
    uint64_t expired = 0, cleaned = 0, logical_bytes = 0;
};
} // namespace tower
