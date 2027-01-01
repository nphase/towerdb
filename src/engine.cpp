// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
#include "record_location.hpp"
#include "repack_window.hpp"
#include "crc32c.hpp"
#include <cstring>
#include <set>
#include <algorithm>
#include <utility>

namespace tower {
namespace {
constexpr size_t header = 20;
void add(std::string& s, uint64_t v, int n) {
    for (int i = 0; i < n; ++i)
        s.push_back(char(v >> (8 * i)));
}
uint64_t number(View s, size_t pos, int n) {
    uint64_t v = 0;
    for (int i = 0; i < n; ++i)
        v |= uint64_t((unsigned char)s.at(pos + i)) << (8 * i);
    return v;
}
std::string encode(const Record& r) {
    std::string out("TDR1");
    add(out, r.key.size(), 2);
    add(out, r.deleted ? 65535 : r.value.size(), 2);
    add(out, r.expires, 8);
    out += r.key;
    if (!r.deleted)
        out += r.value;
    add(out, crc32c::compute(out), 4);
    return out;
}
size_t length(View s) {
    if (s.size() < 16 || !s.starts_with("TDR1"))
        throw std::runtime_error("invalid record");
    size_t k = number(s, 4, 2), v = number(s, 6, 2);
    if (k > 256 || (v > 8192 && v != 65535))
        throw std::runtime_error("invalid lengths");
    return header + k + (v == 65535 ? 0 : v);
}
size_t verified_length(View s) {
    size_t n = length(s);
    if (n > s.size() || crc32c::compute(s.substr(0, n - 4)) != number(s, n - 4, 4))
        throw std::runtime_error("record CRC32C");
    return n;
}
Record decode(View s) {
    size_t n = verified_length(s), k = number(s, 4, 2);
    return {std::string(s.substr(16, k)), std::string(s.substr(16 + k, n - header - k)),
            number(s, 8, 8), number(s, 6, 2) == 65535};
}
Record decode_indexed(View s, uint64_t addr) {
    const auto n = verified_length(s);
    const auto expires = number(s, 8, 8);
    if (number(s, 6, 2) == 65535 || location(position(addr), n, expires) != addr)
        throw std::runtime_error("record extent mismatch");
    const auto k = number(s, 4, 2);
    return {std::string(s.substr(16, k)), std::string(s.substr(16 + k, n - header - k)),
            expires, false};
}
const char* magic(const Device& io, bool ring) {
    if (!io.set_identity.empty())
        return ring ? "TOWERRM1" : "TOWERMB1";
    return ring ? (io.slice ? "TOWERRS2" : "TOWERR02") : (io.slice ? "TOWERS01" : "TOWER001");
}

void seal(std::string& s, const Device& io) {
    if (!io.set_identity.empty()) {
        (void)io.member_count();
        s.resize(72, 0);
        add(s, io.set_identity.size(), 2);
        s += io.set_identity;
    }
    s.resize(page - 4, 0);
    add(s, crc32c::compute(s), 4);
}

bool valid(View s, const Device& io, std::optional<bool>& ring) {
    const bool multi = s.starts_with("TOWERRM1") || s.starts_with("TOWERMB1");
    const bool circular = s.starts_with("TOWERR02") || s.starts_with("TOWERRS2") || s.starts_with("TOWERRM1");
    const bool sliced = multi || s.starts_with("TOWERS01") || s.starts_with("TOWERRS2");
    if ((!circular && !sliced && !s.starts_with("TOWER001")) ||
        crc32c::compute(s.substr(0, page - 4)) != number(s, page - 4, 4))
        return false;
    // A valid descriptor for a different layout is not a torn write.
    // Even the older alternate must agree before we can reuse its slot.
    if (ring && circular != *ring)
        throw std::runtime_error("storage format mismatch");
    ring = circular;
    const bool expect_set = !io.set_identity.empty();
    if (multi != expect_set ||
        (multi && (number(s, 72, 2) != io.set_identity.size() ||
                   s.substr(74, io.set_identity.size()) != io.set_identity)))
        throw std::runtime_error("NVMe set identity mismatch");
    if (sliced != io.slice.has_value() ||
        (io.slice && *io.slice != NamespaceSlice{number(s, 40, 8), number(s, 48, 8),
                                                  number(s, 56, 8)}))
        throw std::runtime_error("NVMe slice mismatch");
    return true;
}
// Only offline readers may autodetect. A writer must name its expected format.
std::string read_descriptor(Device& io, bool initialize, std::optional<bool> expected) {
    if (io.blocks < 32 || io.blocks > (1ULL << 40))
        throw std::invalid_argument("device size");
    auto a = io.read(0), b = io.read(1);
    if (io.slice && io.slice->length() != io.blocks)
        throw std::invalid_argument("NVMe slice length");
    const bool first = valid(a, io, expected), second = valid(b, io, expected);
    const bool ring = expected.value_or(false);
    if (ring && io.blocks - 2 > max_bank_bytes / page)
        throw std::invalid_argument("device size");
    if (!first && !second) {
        if (!initialize || a != std::string(page, 0) || b != a)
            throw std::runtime_error("no valid commit page");
        return {};
    }
    auto& s = (!first || (second && number(b, 8, 8) > number(a, 8, 8))) ? b : a;
    const auto head = number(s, 16, 8), used = number(s, 24, 8), span = io.blocks - 2;
    if (number(s, 32, 8) != io.blocks || !number(s, 8, 8) ||
        (!ring && (head > 1 || used > span / 2)))
        throw std::runtime_error("commit geometry");
    if (ring) {
        const auto gap = number(s, 64, 8);
        if (gap > 2 || head >= span - gap || used < gap || used - gap > span - 5 ||
            (gap && head + used <= span))
            throw std::runtime_error("ring geometry");
    }
    return std::move(s);
}
} // namespace

Engine::FileImage Engine::file_image(Device& device) {
    auto s = read_descriptor(device, false, std::nullopt);
    if (s.starts_with("TOWERR")) {
        const auto head = number(s, 16, 8), used = number(s, 24, 8), gap = number(s, 64, 8);
        const auto high = std::min(used, device.blocks - 2 - gap - head);
        const auto low = used - high - gap;
        // Clear slice identity. Keep both data ranges in their original
        // physical positions and leave all retired pages sparse.
        std::string flat = "TOWERR02";
        flat.append(s, 8, 32);
        flat.resize(64, 0);
        add(flat, gap, 8);
        flat.resize(page - 4, 0);
        add(flat, crc32c::compute(flat), 4);
        return {2 + head, high, number(s, 8, 8) % 2, std::move(flat), low, Format::ring};
    }
    auto first = 2 + number(s, 16, 8) * ((device.blocks - 2) / 2);
    // Keep generation, active bank, used pages and geometry. The standalone
    // file has no namespace/owner fields and no historical alternate slot.
    std::string flat = "TOWER001";
    flat.append(s, 8, 32);
    flat.resize(page - 4, 0);
    add(flat, crc32c::compute(flat), 4);
    return {first, number(s, 24, 8), number(s, 8, 8) % 2, std::move(flat)};
}

std::string Engine::FileImage::descriptor_for(const Device& target) const {
    if (descriptor.size() != page || number(descriptor, 32, 8) != target.blocks)
        throw std::invalid_argument("replacement size mismatch");
    if (!target.slice)
        return descriptor;
    const auto& slice = *target.slice;
    if (slice.length() != target.blocks)
        throw std::invalid_argument("replacement slice length");
    // Match descriptor() without changing generation, bank/head, occupancy or wrap gap.
    std::string out = magic(target, format == Format::ring);
    out.append(descriptor, 8, 32);
    add(out, slice.pages, 8);
    add(out, slice.count, 8);
    add(out, slice.owner, 8);
    out.append(descriptor, 64, 8);
    seal(out, target);
    return out;
}

void Engine::preflight_slice(Device& device, bool initialize, Format format) {
    if (!device.slice)
        throw std::invalid_argument("missing NVMe slice");
    if (format == Format::ring && device.blocks > max_bank_bytes / page + 2)
        throw std::invalid_argument("device size");
    if (!initialize)
        (void)read_descriptor(device, false, format == Format::ring);
    else if (device.read(0, 2) != std::string(2 * page, 0))
        throw std::runtime_error("NVMe group requires blank commit pages");
}

Engine::Engine(Device& device, size_t max_keys, bool initialize, Format format,
               std::optional<ReplayOwner> owner, RingIndex index, bool reclaim_headroom, bool trim_prefix)
    : io(device), capacity(max_keys), span((io.blocks - 2) / (format == Format::ring ? 1 : 2)),
      active(max_keys, 0, format != Format::ring ? Layout::linear :
             index == RingIndex::compact ? Layout::compact_linear :
             index == RingIndex::word ? Layout::word_linear :
             index == RingIndex::dense ? Layout::dense_linear : Layout::counted_linear, span),
      ring(format == Format::ring) {
    if (reclaim_headroom && !ring)
        throw std::invalid_argument("reclaim headroom requires a circular log");
    log.headroom = reclaim_headroom;
    if (!ring && index != RingIndex::standard)
        throw std::invalid_argument(index == RingIndex::word ? "word index requires circular log" :
                                    index == RingIndex::dense ? "dense index requires circular log" :
                                    "compact index requires circular log");
    static_assert(Index::location_mask == ((has_ttl << 1) - 1));
    if (owner && (initialize || owner->count > 64 || owner->id >= owner->count))
        throw std::invalid_argument("invalid replay owner");
    // A previous owner may have attached a cache at a different head.
    io.reset_ring_cache();
    auto s = read_descriptor(device, initialize, ring);
    if (trim_prefix) {
        if (!ring)
            throw std::invalid_argument("prefix trimming requires a circular log");
        prefix = std::make_unique<PrefixMap>(span);
    }
    if (ring)
        ring_start(75);
    if (s.empty()) {
        publish(active);
        return;
    }
    generation = number(s, 8, 8);
    if (ring) {
        log.head = number(s, 16, 8);
        log.occupied = number(s, 24, 8);
        log.gap = number(s, 64, 8);
        active.used = (log.head + log.occupied) % span;
    } else {
        active.id = number(s, 16, 8);
        active.used = number(s, 24, 8);
    }
    replay(owner);
}

// Appends may probe an earlier record of the same MSET. Fingerprint
// collisions can also select a staged extent during an independent GET.
View Engine::staged_at(uint64_t block) const {
    for (auto it = staged.rbegin(); it != staged.rend(); ++it)
        if (it->block == block)
            return it->data;
    return {};
}

bool Engine::contains(const Bank& b, size_t block, size_t count) const {
    if (!ring)
        return block + count <= b.used;
    return block + count <= span - log.gap &&
           (block + span - log.head) % span + count <= log.occupied;
}

Record Engine::load(const Bank& b, size_t addr, View first) {
    size_t pos = position(addr), block = pos / page, off = pos % page;
    if (block == b.used)
        return decode_indexed(View(b.pending).substr(off), addr);
    const auto count = extent(addr);
    if (!contains(b, block, count))
        throw std::runtime_error("record past committed extent");
    std::string owned;
    if (first.empty() && !staged.empty())
        first = staged_at(offset(b) + block);
    if (first.empty()) {
        owned = io.read(offset(b) + block, count);
        first = owned;
    }
    auto record = first.substr(off);
    if ((off + length(record) + page - 1) / page != count)
        throw std::runtime_error("record extent mismatch");
    return decode_indexed(record, addr);
}

Index::Probe Engine::probe(const Bank& b, View key, Record* out) {
    WorkProfile::Scope timing(work, &b == &active ? WorkProfile::source_probe
                                                 : WorkProfile::shadow_probe);
    auto matches = [&](uint64_t addr) {
        auto r = load(b, addr);
        if (r.key != key)
            return false;
        if (out)
            *out = std::move(r);
        return true;
    };
    return out ? b.index.lookup(hash_key(key), matches) : b.index.find(hash_key(key), matches);
}

// Replay and reclamation must agree about exactly which bytes make up a
// sealed extent. Only the last record can continue beyond the first page.
template <class Visitor>
static size_t walk_extent(Device& io, size_t first, size_t limit, Visitor visit, View window = {}) {
    std::string owned;
    auto read = [&](size_t pages) -> View {
        if (!window.empty()) {
            if (window.size() < pages * page)
                throw std::runtime_error("short extent window");
            return window.substr(0, pages * page);
        }
        if (pages == 1)
            owned = io.read(first);
        else
            owned += io.read(first + 1, pages - 1);
        return owned;
    };
    auto data = read(1);
    size_t pos = 0;
    while (pos < page && data[pos]) {
        auto n = length(View(data).substr(pos));
        auto pages = (pos + n + page - 1) / page;
        if (pages > limit || pages > 3)
            throw std::runtime_error("torn record");
        if (pages > 1)
            data = read(pages);
        auto bytes = View(data).substr(pos, n);
        visit(decode(bytes), pos, bytes);
        pos += n;
    }
    if (!pos || View(data).substr(pos).find_first_not_of('\0') != View::npos)
        throw std::runtime_error("invalid page padding");
    return data.size() / page;
}

template <class Visitor> size_t Engine::walk_committed(Visitor visitor, PrefixMap* rebuilding) {
    size_t extents = 0;
    size_t block = log.head, left = ring ? log.occupied : active.used;
    std::unique_ptr<Device::ReplayBuffer> buffer;
    if (left && io.can_read_ahead())
        buffer = std::make_unique_for_overwrite<Device::ReplayBuffer>();
    View window;
    while (left) {
        const auto limit = std::min(left, span - log.gap - block);
        // Keep enough bytes for the longest possible next extent. Never
        // fetch the wrap gap, the inactive bank or an unpublished tail.
        if (buffer && window.size() < std::min<size_t>(3, limit) * page) {
            const size_t carry = window.size() / page;
            if (carry)
                std::memmove(buffer->data, window.data(), window.size());
            const size_t count = std::min(Device::replay_pages, limit - carry);
            io.read_replay(offset(active) + block + carry, *buffer, carry, count, limit - carry);
            window = View(buffer->data, (carry + count) * page);
        }
        bool packed = false, tombstone = false;
        const auto pages = walk_extent(io, offset(active) + block, limit,
                                       [&](const Record& r, size_t pos, View bytes) {
            packed = pos != 0;
            tombstone = r.deleted;
            visitor(r, location(block * page + pos, bytes.size(), r.expires));
        }, window);
        if (rebuilding)
            rebuilding->seal(block, pages, packed, tombstone);
        if (buffer)
            window.remove_prefix(pages * page);
        ++extents;
        left -= pages;
        block += pages;
        if (ring && block == span - log.gap) {
            left -= log.gap;
            block = 0;
        }
    }
    return extents;
}

void Engine::replay(std::optional<ReplayOwner> owner) {
    const auto extents = walk_committed([&](const Record& r, uint64_t address) {
        if (owner && owner->count > 1 && owner_for(r.key, owner->count) != owner->id)
            throw std::runtime_error("backup key on wrong owner");
        auto p = probe(active, r.key);
        if (r.deleted) {
            if (p.found)
                --active.count;
            erase_active(p);
        } else {
            if (!p.found && ++active.count > capacity)
                throw Full("increase recovery capacity", Full::Limit::keys);
            set_active(p, address);
            active.note(p.pos, r.expires);
        }
    }, prefix.get());
    if (ring)
        log.extents = extents;
}

void Engine::visit_committed(const std::function<void(const Record&)>& visitor) {
    if (dirty || pending_commit.valid() || collecting || !staged.empty() || retirement.retired ||
        copying() || !active.pending.empty())
        throw std::logic_error("offline scan requires an idle committed engine");
    size_t visited = 0;
    walk_committed([&](const Record& r, uint64_t address) {
        // A tag match alone cannot distinguish an old copy, a deletion
        // followed by reinsertion, or a different key in the same chain.
        const auto pos = position(address);
        auto p = active.index.lookup(hash_key(r.key),
                                     [pos](uint64_t candidate) { return position(candidate) == pos; });
        if (!p.found)
            return;
        if (r.deleted || active.index.address(p) != address)
            throw std::runtime_error("record extent mismatch");
        visitor(r);
        ++visited;
    });
    if (visited != active.count)
        throw std::runtime_error("offline scan missed an indexed record");
}

Engine::LiveScanCursor Engine::begin_live_scan() const {
    if (!can_visit_committed())
        throw std::logic_error("live scan requires an idle committed engine");
    LiveScanCursor cur;
    cur.block = ring ? log.head : 0;
    cur.left = ring ? log.occupied : active.used;
    cur.gap = ring ? log.gap : 0;
    cur.bank_id = active.id;
    cur.start_retired = live_scan_retired_pages;
    cur.scanned_pages = 0;
    cur.start_bank_switches = live_scan_bank_switches;
    cur.ring_mode = ring;
    cur.active = true;
    cur.done = (cur.left == 0);
    cur.invalidated = false;
    return cur;
}

bool Engine::next_live_scan(LiveScanCursor& cur, std::vector<Record>& out, size_t max_records,
                            size_t max_bytes, uint64_t now_ms) {
    out.clear();
    if (!cur.active)
        throw std::logic_error("uninitialized live scan cursor");
    if (cur.invalidated)
        return false;
    if (cur.done)
        return true;
    if (max_records == 0)
        throw std::invalid_argument("max_records must be positive");

    auto record_wire_bytes = [](const Record& r) -> size_t {
        return 14 + r.key.size() + r.value.size();
    };

    size_t out_bytes = 0;
    auto drain_buffered = [&]() {
        while (cur.buffered_pos < cur.buffered.size() && out.size() < max_records) {
            auto& r = cur.buffered[cur.buffered_pos];
            if (r.deleted || (r.expires && r.expires <= now_ms)) {
                ++cur.buffered_pos;
                continue;
            }
            const size_t rbytes = record_wire_bytes(r);
            if (max_bytes > 0 && !out.empty() && out_bytes + rbytes > max_bytes)
                return;
            out.push_back(std::move(r));
            out_bytes += rbytes;
            ++cur.buffered_pos;
        }
        if (cur.buffered_pos == cur.buffered.size()) {
            cur.buffered.clear();
            cur.buffered_pos = 0;
        }
    };

    drain_buffered();

    auto invalidate = [&]() {
        cur.invalidated = true;
        cur.buffered.clear();
        cur.buffered_pos = 0;
        out.clear();
        return false;
    };

    while (cur.left > 0 && out.size() < max_records) {
        if (max_bytes > 0 && !out.empty() && out_bytes >= max_bytes)
            break;

        if (cur.ring_mode != ring || cur.bank_id != active.id)
            return invalidate();
        if (ring) {
            if (live_scan_retired_pages - cur.start_retired > cur.scanned_pages)
                return invalidate();
        } else {
            if (live_scan_bank_switches != cur.start_bank_switches)
                return invalidate();
        }

        const auto limit = std::min(cur.left, span - cur.gap - cur.block);
        if (limit == 0)
            return invalidate();

        const auto pages = walk_extent(io, offset(active) + cur.block, limit,
                                       [&](const Record& r, size_t pos, View bytes) {
            const uint64_t address = location(cur.block * page + pos, bytes.size(), r.expires);
            const auto p_pos = position(address);
            auto p = active.index.lookup(hash_key(r.key), [p_pos](uint64_t candidate) {
                return position(candidate) == p_pos;
            });
            if (!p.found)
                return;
            if (r.deleted || active.index.address(p) != address)
                throw std::runtime_error("record extent mismatch");
            if (r.expires && r.expires <= now_ms)
                return;
            cur.buffered.push_back(r);
        });

        cur.left -= pages;
        cur.block += pages;
        cur.scanned_pages += pages;
        if (ring && cur.block == span - cur.gap) {
            if (cur.left < cur.gap)
                return invalidate();
            cur.left -= cur.gap;
            cur.scanned_pages += cur.gap;
            cur.block = 0;
        }

        drain_buffered();
        if (cur.buffered_pos < cur.buffered.size())
            break;
    }

    if (cur.left == 0 && cur.buffered_pos == cur.buffered.size()) {
        cur.buffered.clear();
        cur.buffered_pos = 0;
        cur.done = true;
    }
    return true;
}

void Engine::drain(Bank& b) {
    if (b.pending.empty())
        return;
    size_t n = (b.pending.size() + page - 1) / page;
    if (prefix)
        prefix->seal(b.used, n, length(b.pending) != b.pending.size(), number(b.pending, 6, 2) == 65535);
    b.pending.resize(n * page, 0);
    if (collecting)
        staged.push_back({offset(b) + b.used, std::move(b.pending)});
    else
        io.write(offset(b) + b.used, std::move(b.pending));
    b.pending.clear();
    b.used += n;
    if (ring) {
        ++log.extents;
        log.occupied += n;
        if (b.used == span) {
            b.used = 0;
            ++ring_stats.wraps;
        }
    }
    if (&b != &active)
        checkpoints.shadow_pages += n;
}

void Engine::plan_trim() {
    // An active pass owns its entire prefix. Never interfere with its
    // pinned input, read-ahead or progress accounting. A foreground
    // commit can instead carry a new head in its existing descriptor.
    if (log.remaining || retirement.retired)
        return;
    trim = prefix->plan(span, log.head, log.occupied, log.gap);
    if (trim.extents > log.extents)
        throw std::logic_error("invalid prefix retirement");
}

void Engine::finish_trim() {
    // No credit for space or cache eviction until the final barrier.
    log.head = (log.head + trim.advance()) % span;
    live_scan_retired_pages += trim.advance();
    log.occupied -= trim.advance();
    log.gap -= trim.padding;
    log.extents -= trim.extents;
    io.retire_cache(trim.advance(), log.head);
    ring_stats.released_padding += trim.padding;
    ring_stats.trim_pages += trim.pages;
    ring_stats.trim_extents += trim.extents;
    ++ring_stats.trim_commits;
    retry_after = 0;
    trim = {};
}

std::string Engine::descriptor(const Bank& b) const {
    std::string s = magic(io, ring);
    add(s, generation + 1, 8);
    const auto head = trim.pages ? (log.head + trim.advance()) % span : log.head;
    add(s, ring ? head : b.id, 8);
    add(s, ring ? log.occupied - trim.advance() : b.used, 8);
    add(s, io.blocks, 8);
    if (io.slice) {
        add(s, io.slice->pages, 8);
        add(s, io.slice->count, 8);
        add(s, io.slice->owner, 8);
    }
    if (ring) {
        s.resize(64, 0);
        add(s, log.gap - trim.padding, 8);
    }
    seal(s, io);
    return s;
}
void Engine::finish_commit() {
    if (!pending_commit.valid())
        return;
    pending_commit.get();
    ++generation;
    ++io.writes;
    io.barriers += 2;
}
void Engine::begin_command(bool stage_data) {
    if (!pending_keys || dirty || collecting || !staged.empty() || pending_commit.valid())
        throw std::logic_error("invalid publication mode");
    prior_keys = active.count;
    prior_logical = logical_bytes;
    collecting = stage_data;
}
bool Engine::begin_publication(AsyncCommit& writer, AsyncCommit::Packing packing, bool readers_idle) {
    if (dirty)
        drain(active);
    collecting = false;
    if (!dirty)
        return false;
    if (prefix && readers_idle)
        plan_trim();
    writer.start((generation + 1) % 2, descriptor(active), staged, packing);
    return true;
}
bool Engine::poll_publication(AsyncCommit& writer) {
    if (!writer.poll_commit())
        return false;
    finish_extents();
    if (trim.pages)
        finish_trim();
    ++generation;
    ++io.writes;
    io.barriers += writer.descriptor_fua() ? 1 : 2;
    pending_keys->reset();
    dirty = false;
    return true;
}
void Engine::finish_extents() {
    for (const auto& extent : staged) {
        io.cache_fill(extent.block, extent.data);
        io.writes += extent.data.size() / page;
    }
    staged.clear();
}
void Engine::periodic() {
    if (pending_keys)
        throw std::logic_error("durable read overlap requires synchronous group completion");
    if (pending_commit.valid() &&
        pending_commit.wait_for(std::chrono::seconds(0)) != std::future_status::ready)
        return;
    finish_commit();
    if (!dirty)
        return;
    auto writer = io.publisher();
    if (!writer) {
        commit();
        return;
    }
    // Seal before handing off. Later appends can only touch higher addresses.
    drain(active);
    auto slot = (generation + 1) % 2;
    pending_commit = std::async(
        std::launch::async, [disk = std::move(writer), slot, data = descriptor(active)]() mutable {
            disk->publish(slot, std::move(data));
        });
    dirty = false;
}
void Engine::publish(Bank& b, CommitPublisher* helper) {
    WorkProfile::Scope timing(&b == &active ? nullptr : work, WorkProfile::shadow_publish);
    finish_commit();
    drain(b);
    if (prefix)
        plan_trim();
    auto slot = (generation + 1) % 2;
    if (helper) {
        helper->publish(slot, descriptor(b));
        ++io.writes;
        io.barriers += 2;
    } else {
        io.publish(slot, descriptor(b));
    }
    if (trim.pages)
        finish_trim();
    if (pending_keys)
        pending_keys->reset();
    ++generation;
    dirty = false;
}
void Engine::commit(CommitPublisher* helper) {
    finish_commit();
    if (dirty)
        publish(active, helper);
}

// Keep data I/O contiguous. A skipped suffix is part of the occupied arc
// until the durable head passes it. No padding I/O or sentinel is needed.
void Engine::wrap(size_t pages) {
    if (active.used + pages <= span)
        return;
    if (log.gap || !active.pending.empty() || pages > 3)
        throw std::logic_error("invalid ring wrap");
    log.gap = span - active.used;
    log.occupied += log.gap;
    active.used = 0;
    ring_stats.skipped_pages += log.gap;
    ++ring_stats.wraps;
}

void Engine::configure_overwrite_cache(size_t bytes) {
    if (!ring || overwrite_keys || bytes < sizeof(OverwriteKey))
        throw std::invalid_argument("invalid ring overwrite cache");
    auto n = std::min(active.index.slots(), bytes / sizeof(OverwriteKey));
    overwrite_keys = std::make_unique<OverwriteKey[]>(n);
    overwrite_slots = n;
}

bool Engine::known_key(Index::Probe p, View key) const {
    if (!p.found || !overwrite_keys)
        return false;
    const auto& entry = overwrite_keys[p.pos % overwrite_slots];
    return entry.slot == p.pos && key == View(entry.bytes, entry.length);
}

// Each record starts on its extent's first page. Only a record
// starting at byte zero pays for that page. Only the last record
// can cross its end, so continuation pages are never counted twice.
// A superseded prefix can leave the shared page uncounted.
static size_t indexed_charge(uint64_t address) {
    return extent(address) - (position(address) % page != 0);
}

void Engine::supersede(Index::Probe p) {
    if (!p.found || (!prefix && !io.protecting_cache()))
        return;
    const auto address = active.index.address(p);
    if (prefix)
        prefix->supersede(address);
    // A record starting at page offset zero and reaching a second
    // page cannot share its extent with a later header.
    if (io.protecting_cache() && position(address) % page == 0 && extent(address) > 1)
        io.cool_cache(offset(active) + position(address) / page, extent(address));
}
void Engine::set_active(Index::Probe p, uint64_t address) {
    supersede(p);
    if (log.headroom) {
        if (p.found)
            log.indexed -= indexed_charge(active.index.address(p));
        log.indexed += indexed_charge(address);
    }
    active.index.set(p, address);
}

void Engine::erase_active(Index::Probe p) {
    supersede(p);
    if (log.headroom && p.found)
        log.indexed -= indexed_charge(active.index.address(p));
    if (overwrite_keys && p.found) {
        auto& entry = overwrite_keys[p.pos % overwrite_slots];
        if (entry.slot == p.pos)
            entry.slot = SIZE_MAX;
    }
    active.index.erase(p);
}

void Engine::append(Bank& b, const Record& r, Index::Probe p) {
    WorkProfile::Scope timing(&b == &active ? nullptr : work, WorkProfile::shadow_append);
    auto data = encode(r);
    // Only the last record may spill. When adding a short record would
    // seal a second page, starting it on a fresh page costs the same and
    // leaves its suffix available to the next append. A long record can
    // still absorb a prefix within its own one-to-three-page allocation.
    const auto limit = log.pack_appends ? ((data.size() + page - 1) / page) * page : 3 * page;
    if (b.pending.size() + 16 > page || b.pending.size() + data.size() > limit)
        drain(b);
    const size_t reserve = (&b == &active && !r.deleted) ? put_reserve() : 0;
    auto needed = (b.pending.size() + data.size() + page - 1) / page;
    if (ring && b.used + needed > span && !b.pending.empty()) {
        drain(b);
        needed = (data.size() + page - 1) / page;
    }
    const size_t sealed = ring ? log.occupied - log.gap : b.used;
    if (sealed + needed + reserve > data_limit())
        throw Full("bank full");
    if (ring)
        wrap(needed);
    auto addr = location(b.used * page + b.pending.size(), data.size(), r.expires);
    if (pending_keys && &b == &active)
        pending_keys->set(hash_key(r.key) % pending_keys->size());
    b.pending += data;
    if (r.deleted) {
        if (p.found)
            --b.count;
        if (&b == &active)
            erase_active(p);
        else
            b.index.erase(p);
    } else {
        if (&b == &active)
            set_active(p, addr);
        else
            b.index.set(p, addr);
        if (overwrite_keys && &b == &active) {
            auto& entry = overwrite_keys[p.pos % overwrite_slots];
            entry.slot = p.pos;
            entry.length = static_cast<uint16_t>(r.key.size());
            std::memcpy(entry.bytes, r.key.data(), r.key.size());
        }
        b.note(p.pos, r.expires);
        if (!p.found)
            ++b.count;
    }
    if (b.pending.size() >= page)
        drain(b);
}
size_t Engine::record_pages(size_t key, size_t value) {
    return (header + key + value + page - 1) / page;
}
void Engine::batch(std::vector<Record> records) {
    // All command validations precede writes. An I/O error fences the worker.
    std::set<std::string> added;
    size_t reserve = pages() - log.gap;
    if (std::any_of(records.begin(), records.end(), [](auto& r) { return !r.deleted; }))
        reserve += put_reserve();
    for (const auto& r : records) {
        if (r.key.size() > 256 || r.value.size() > 8192)
            throw std::length_error("key/value limit");
        if (!r.deleted && !probe(active, r.key).found)
            added.insert(r.key);
        reserve += record_pages(r.key.size(), r.value.size());
    }
    if (added.size() > capacity - active.count)
        throw Full("batch too large", Full::Limit::keys);
    if (reserve > data_limit())
        throw Full("batch too large");
    for (auto& r : records)
        put(std::move(r));
}
void Engine::put(Record r) { put_checked(std::move(r), {}); }

void Engine::put_checked(Record r, std::optional<uint64_t> verified) {
    if (r.key.size() > 256 || r.value.size() > 8192)
        throw std::length_error("key/value limit");
    // Recheck the current first candidate at staging, even for grouped
    // writes. Another member may have replaced a slot or evicted the key.
    const bool lookup = !verified && overwrite_keys && !r.deleted;
    auto p = verified || lookup ? active.index.find(hash_key(r.key), [](uint64_t) { return true; })
                                : probe(active, r.key);
    const bool hit = lookup && known_key(p, r.key);
    if (lookup && p.found && !hit)
        p = probe(active, r.key);
    if (verified && (!p.found || active.index.address(p) != *verified))
        throw std::logic_error("stale overwrite probe");
    if (!p.found && r.deleted)
        return;
    if (!p.found && active.count == capacity)
        throw Full("key limit", Full::Limit::keys);
    append(active, r, p);
    overwrite_hits += hit;
    if (log.remaining)
        log.changed = true;
    dirty = true;
    logical_bytes += header + r.key.size() + r.value.size();
    if (shadow) {
        // The fixed source index never relocates a live key. An unplanned
        // slot will be scanned in its latest state. A deletion behind the
        // frontier is mirrored even if reinsertion chooses another slot.
        if (defer_unscanned && p.pos >= std::max(cursor, planned_end)) {
            ++checkpoints.deferred;
            return;
        }
        try {
            append(*shadow, r, probe(*shadow, r.key));
            ++checkpoints.mirrored;
        } catch (const Full&) {
            ++checkpoints.aborted;
            retire_shadow();
            retry_after = 0;
        }
    }
}

std::optional<Record> Engine::get(View key, uint64_t now) {
    Record r;
    if (!probe(active, key, &r).found || (r.expires && r.expires <= now))
        return {};
    return r;
}

std::optional<Engine::ReadPlan> Engine::plan_overwrite(View key) const {
    auto p = active.index.lookup(hash_key(key), [](uint64_t) { return true; });
    if (known_key(p, key))
        return {};
    return plan_candidate(p);
}

std::optional<Engine::ReadPlan> Engine::plan_get(View key) const {
    return plan_candidate(active.index.lookup(hash_key(key), [](uint64_t) { return true; }));
}

std::optional<Engine::ReadPlan> Engine::plan_after(View key, uint64_t previous) const {
    return plan_candidate(candidate_after(key, previous));
}

Index::Probe Engine::candidate_after(View key, uint64_t previous) const {
    // Collision only. Locate the verified non-match before considering
    // the next fingerprint, without loading that extent a second time.
    bool seen = false;
    auto p = active.index.lookup(hash_key(key), [&](uint64_t address) {
        if (seen)
            return true;
        seen = address == previous;
        return false;
    });
    if (!seen)
        throw std::logic_error("stale read candidate");
    return p;
}

std::optional<Engine::ReadPlan> Engine::plan_candidate(Index::Probe p) const {
    if (!p.found)
        return {};
    auto address = active.index.address(p);
    auto block = position(address) / page;
    if (block == active.used || (!staged.empty() && !staged_at(offset(active) + block).empty()))
        return {}; // Probe in memory until the extent is published.
    auto count = extent(address);
    if (!contains(active, block, count))
        throw std::runtime_error("read plan outside active records");
    return ReadPlan{address, offset(active) + block, count};
}

Engine::Candidate Engine::inspect_get(const ReadPlan& plan, View key, uint64_t now,
                                      const PageViews& pages) const {
    if (!plan.pages || plan.pages > pages.size() || extent(plan.address) != plan.pages)
        throw std::runtime_error("invalid planned extent");
    for (size_t i = 0; i < plan.pages; ++i)
        if (pages[i].size() != page)
            throw std::runtime_error("short planned read");
    size_t off = position(plan.address) % page;
    // The encoder keeps the 16-byte header on the first page. Everything
    // after it, including the key and the CRC itself, may cross a boundary.
    View first = pages[0].substr(off);
    size_t n = length(first);
    if ((off + n + page - 1) / page != plan.pages)
        throw std::runtime_error("record extent mismatch");
    auto visit = [&](size_t pos, size_t count, auto fn) {
        pos += off;
        while (count) {
            View part = pages[pos / page].substr(pos % page, count);
            fn(part);
            pos += part.size();
            count -= part.size();
        }
    };
    uint32_t crc = 0;
    visit(0, n - 4, [&](View part) { crc = crc32c::extend(crc, part); });
    size_t end = off + n - 4;
    for (size_t i = 0; i < 4; ++i, ++end)
        if (uint8_t(pages[end / page][end % page]) != uint8_t(crc >> (8 * i)))
            throw std::runtime_error("record CRC32C");
    const auto expires = number(first, 8, 8);
    if (number(first, 6, 2) == 65535 || location(position(plan.address), n, expires) != plan.address)
        throw std::runtime_error("record extent mismatch");
    size_t k = number(first, 4, 2);
    bool match = key.size() == k;
    if (match)
        visit(16, k, [&](View part) {
            match &= key.starts_with(part);
            key.remove_prefix(part.size());
        });
    if (!match)
        return {Candidate::collision};
    if (expires && expires <= now)
        return {Candidate::expired};
    Candidate result{Candidate::hit};
    result.expires = expires;
    size_t i = 0;
    visit(16 + k, n - header - k, [&](View part) { result.value[i++] = part; });
    return result;
}

Engine::Candidate Engine::inspect_record(const ReadPlan& plan, View key, uint64_t now, View bytes) const {
    const auto n = verified_length(bytes);
    const auto expires = number(bytes, 8, 8);
    if (number(bytes, 6, 2) == 65535 || plan.pages != extent(plan.address) ||
        location(position(plan.address), n, expires) != plan.address)
        throw std::runtime_error("record extent mismatch");
    const size_t k = number(bytes, 4, 2);
    if (bytes.substr(16, k) != key)
        return {Candidate::collision};
    if (expires && expires <= now)
        return {Candidate::expired};
    Candidate result{Candidate::hit};
    result.expires = expires;
    result.value[0] = bytes.substr(16 + k, n - header - k);
    return result;
}

void Engine::reserve_checkpoint() {
    if (ring)
        throw std::logic_error("no shadow index in ring layout");
    if (copying())
        throw std::logic_error("checkpoint already in progress");
    if (reserved)
        return;
    spare = std::make_unique<Bank>(capacity, 1 - active.id);
    reset_region = spare->earliest.size(); // initially zeroed
    reserved = true;
}
void Engine::retire_shadow() {
    if (reserved) {
        spare = std::move(shadow);
        spare->used = spare->count = reset_region = 0;
        spare->pending.clear();
    } else {
        shadow.reset();
    }
}
void Engine::checkpoint() {
    if (copying())
        return;
    if (ring) {
        drain(active);
        log.remaining = log.occupied - log.gap;
        log.remaining_extents = log.extents;
        log.automatic = log.changed = false;
        return;
    }
    ++checkpoint_id;
    cursor = planned_end = 0;
    if (!reserved)
        shadow = std::make_unique<Bank>(capacity, 1 - active.id);
    else if (reset_region == spare->earliest.size())
        shadow = std::move(spare);
    else
        preparing = true;
}
void Engine::plan_copy(CopyBatch& batch, size_t budget) {
    if (!shadow || dirty || !staged.empty() || !budget || cursor >= active.index.slots())
        throw std::logic_error("checkpoint requires a published source");
    if (skip_empty) {
        // Only this owner mutates the fixed index. Pass empty positions before
        // yielding so later inserts behind the cursor are mirrored. Keep a
        // final slot for the normal publication path, even on an empty bank.
        auto start = cursor;
        while (cursor - start < 64 && cursor + 1 < active.index.slots() &&
               active.index.at(cursor) < 2)
            ++cursor;
        checkpoints.skipped += cursor - start;
    }
    batch.checkpoint = checkpoint_id;
    batch.bank = active.id;
    batch.start = cursor;
    batch.count = std::min({batch.sources.size(), budget, active.index.slots() - cursor});
    // Include empty positions. A new key may occupy one while DMA is pending.
    planned_end = cursor + batch.count;
    batch.changed = 0;
    for (size_t j = 0; j < batch.count; ++j) {
        auto& source = batch.sources[j];
        source.address = active.index.at(cursor + j);
        source.bytes.clear();
        if (source.address < 2)
            continue;
        auto block = position(source.address) / page;
        source.pages = extent(source.address);
        if (block + source.pages > active.used)
            throw std::runtime_error("checkpoint past sealed records");
        source.block = offset(active) + block;
    }
}

bool Engine::apply_copy(uint64_t now, CopyBatch& batch, AsyncCommit* writer) {
    // The final window can publish. Keep it synchronous so no descriptor
    // can reference a pending extent. A canceled read window is a no-op.
    if (!writer || !shadow || batch.checkpoint != checkpoint_id ||
        batch.start + batch.count >= active.index.slots()) {
        maintenance(now, batch.count, nullptr, &batch);
        return false;
    }
    const auto destination = offset(*shadow);
    begin_command(true);
    maintenance(now, batch.count, nullptr, &batch);
    collecting = false;
    if (staged.empty())
        return false;
    // At most one partially filled page from the previous window plus
    // one sealed extent per copied key. Even if the destination filled
    // and was retired, drain these writes before allowing any bank reuse.
    for (const auto& e : staged)
        if (e.block < destination || e.block >= destination + span ||
            e.data.size() / page > destination + span - e.block)
            throw std::logic_error("checkpoint write outside destination");
    writer->start_shadow(staged);
    return true;
}

// Only called between durable publications. The next ordinary SET will
// occupy its own sealed extent and cannot borrow relocation reserves.
bool Engine::needs_set_space(size_t key, size_t value, bool early, size_t extents_per_turn) const {
    const auto needed = record_pages(key, value);
    // Start helping while at most 64 maximum-size SETs still fit.
    // Cap the hint at 1/32 of the data span. Never increase the reserve.
    constexpr auto slack = 64 * relocation_reserve;
    auto extra = early ? std::min(slack, span / 32) : 0;
    if (early && extents_per_turn) {
        // Cleaning is bounded by extent count. If short source extents
        // precede large overwrites, pages alone underestimate the work.
        // Keep the original page estimate as a floor when writes shrink.
        const auto source = log.remaining ? log.remaining : log.occupied - log.gap;
        const auto extents = log.remaining ? log.remaining_extents : log.extents;
        const auto demand = std::max(source, extents * needed);
        extra = std::max(extra, (demand + extents_per_turn - 1) / extents_per_turn);
    }
    return log.occupied - log.gap + needed + put_reserve() + extra > data_limit();
}

void Engine::inspect_expiry(uint64_t now, size_t slot, const Record& r) {
    if (!r.expires || r.expires > now) {
        active.note(slot, r.expires);
        return;
    }
    // The verified locator identifies the exact slot even on a tag collision.
    const auto home = ring ? hash_key(r.key) % active.index.slots() : 0;
    if (io.read_only()) {
        // A read-only open never reuses a page. Drop the exact expired
        // locator in RAM only, so a subsequent open replays the same image.
        erase_active({slot, 0, true, 0, home});
        --active.count;
        ++expired;
        return;
    }
    append(active, {r.key, "", 0, true}, {slot, 0, true, 0, home});
    dirty = true;
    // The old copy may already have moved behind the head.
    if (log.remaining)
        log.changed = true;
    logical_bytes += header + r.key.size();
    ++expired;
}

// Only the owner's expiry cursor and lower bounds move during planning.
// The reactor excludes all mutations until this batch drains and publishes.
void Engine::plan_expiry(uint64_t now, CopyBatch& batch) {
    static_assert(AsyncReader::copy_slots * (header + 256) <= page);
    if (!ring || !expiry_budget || expiry_budget > batch.sources.size() || dirty ||
        !staged.empty() || !active.pending.empty() || batch.count || retirement.retired ||
        needs_cleaning() || (log.remaining && !can_sweep_during_reclaim()))
        throw std::logic_error("invalid expiry window");
    io.service();
    if (sweep % Bank::region == 0) {
        auto region = active.earliest.next(sweep / Bank::region, now);
        if (region == active.earliest.size())
            return;
        sweep = region * Bank::region;
        active.earliest.clear(region);
    }
    batch.checkpoint = generation;
    const auto end = std::min(active.index.slots(), sweep - sweep % Bank::region + Bank::region);
    while (sweep < end && batch.count < expiry_budget) {
        auto i = sweep++;
        auto addr = active.index.at(i);
        if (!(addr & has_ttl))
            continue;
        // A bounded batch of tombstones fits in one page. If the last
        // deletion page is occupied, let the cleaner retire a prefix first.
        if (pages() - log.gap >= data_limit()) {
            active.note(i, 1);
            sweep = i;
            checkpoint();
            return;
        }
        auto& source = batch.sources[batch.count++];
        source.index_slot = i;
        source.address = addr;
        source.pages = extent(addr);
        auto block = position(addr) / page;
        if (!contains(active, block, source.pages))
            throw std::runtime_error("expiry outside live arc");
        source.block = offset(active) + block;
        source.bytes.clear();
    }
    if (sweep == active.index.slots())
        sweep = 0;
    batch.start = sweep;
}

bool Engine::stage_expiry(uint64_t now, CopyBatch& batch, AsyncCommit& writer) {
    if (!batch.count || batch.count > expiry_budget || batch.checkpoint != generation ||
        batch.start != sweep)
        throw std::logic_error("stale expiry window");
    begin_command(true);
    for (size_t j = 0; j < batch.count; ++j) {
        auto& s = batch.sources[j];
        if (s.reading || s.bytes.size() != s.pages * page ||
            active.index.at(s.index_slot) != s.address)
            throw std::logic_error("incomplete or changed expiry source");
        // Use the time at application, including wall-clock rollback during I/O.
        auto record = load(active, s.address, s.bytes);
        inspect_expiry(now, s.index_slot, record);
    }
    batch.count = 0;
    return begin_publication(writer);
}

// Read a bounded prefix in parallel, before decoding its extent boundaries.
// Each record is at most three pages. A wrapped prefix can need one extra
// DMA slot, since neither the device end nor a skipped suffix is readable.
void Engine::plan_reclaim(CopyBatch& batch, bool wide) {
    if (!ring || dirty || !staged.empty() || batch.count || retirement.retired)
        throw std::logic_error("invalid reclamation source");
    io.service();
    if (needs_cleaning()) {
        checkpoint();
        log.automatic = true;
    }
    if (!log.remaining)
        throw std::logic_error("empty reclamation source");
    // Never change foreground reserves to fund an extra relocation.
    // At most six three-page extents may need space before the last
    // uses the normal relocation reserve. The eighth read slot covers wrap.
    constexpr auto larger = AsyncCommit::wide_extents;
    static_assert(larger + 1 <= AsyncReader::copy_slots);
    const bool room = log.occupied - log.gap + (larger - 1) * relocation_reserve <= data_limit();
    batch.reclaim_limit = wide && log.automatic && log.remaining_extents > slice_extents && room
                              ? larger : slice_extents;
    batch.start = log.head;
    batch.checkpoint = generation;
    size_t block = log.head;
    size_t left = std::min(log.remaining, batch.reclaim_limit * relocation_reserve);
    if (batch.ahead) {
        auto& saved = *batch.ahead;
        // Foreground appends and TTL sweeps cannot modify a sealed source.
        // Another retirement, even a full lap back to this same physical
        // address, invalidates the suffix. A narrower turn may use less.
        if (saved.head != block || saved.completed != cleaned + ring_stats.trim_commits)
            saved.bytes.clear();
        const auto carry = std::min(left, saved.bytes.size() / page);
        saved.bytes.resize(carry * page);
        left -= carry;
        block += carry;
        if (block >= span - log.gap)
            block -= span - log.gap;
    }
    while (left) {
        auto& s = batch.sources.at(batch.count++);
        s.block = offset(active) + block;
        s.pages = std::min({left, relocation_reserve, span - log.gap - block});
        if (!s.pages || !contains(active, block, s.pages))
            throw std::logic_error("reclamation outside live arc");
        s.bytes.clear();
        block += s.pages;
        if (block == span - log.gap)
            block = 0;
        left -= s.pages;
    }
}

void Engine::stage_reclaim(uint64_t now, CopyBatch& batch, AsyncCommit& writer, bool coalesce,
                           ReclaimSet* joined, bool by_page) {
    static_assert(slice_extents * relocation_reserve == AsyncCommit::max_reclaim_pages);
    if (!ring || (!batch.count && (!batch.ahead || batch.ahead->bytes.empty())) ||
        batch.start != log.head || batch.checkpoint != generation)
        throw std::logic_error("stale reclamation source");
    if (batch.reclaim_limit != slice_extents &&
        !(batch.reclaim_limit == AsyncCommit::wide_extents && coalesce && log.automatic))
        throw std::logic_error("invalid automatic reclamation width");
    const auto expected = std::min(log.remaining, batch.reclaim_limit * relocation_reserve);
    std::string local;
    auto& window = batch.ahead ? batch.ahead->bytes : local;
    window.reserve(expected * page);
    for (size_t j = 0; j < batch.count; ++j) {
        auto& s = batch.sources[j];
        if (s.reading || s.bytes.size() != s.pages * page)
            throw std::logic_error("incomplete reclamation read");
        window += s.bytes;
    }
    if (window.size() != expected * page)
        throw std::logic_error("invalid reclamation window");
    if (joined && (!coalesce || !log.automatic || batch.reclaim_limit != slice_extents))
        throw std::logic_error("invalid SET during automatic cleanup");
    if (by_page && (!coalesce || !log.automatic || joined || batch.reclaim_limit != slice_extents))
        throw std::logic_error("invalid page-limited cleanup");
    reclaim(now, batch.reclaim_limit, nullptr, window, joined, by_page);
    if (batch.ahead) {
        // Retirement counts data pages only. The read plan skipped any
        // wrap gap. finish_reclaim advances cleaned after the final flush.
        window.erase(0, retirement.retired * page);
        batch.ahead->head = log.head;
        batch.ahead->completed = cleaned + 1 + ring_stats.trim_commits;
    }
    const auto packing = by_page ? AsyncCommit::Packing::reclaim_pages :
                         coalesce ? AsyncCommit::Packing::reclaim : AsyncCommit::Packing::separate;
    if (!begin_publication(writer, packing))
        throw std::logic_error("missing reclamation descriptor");
    batch.count = 0;
}

// Only the last record can spill. Inspect lengths before touching any
// index entry when an optional extra extent may end outside the window.
// walk_extent still validates every checksum, physical limit and padding
// byte of an extent before its source pages can be retired.
static bool complete_source(View tail) {
    if (tail.empty())
        return false;
    if (tail.size() >= 3 * page)
        return true;
    size_t pos = 0;
    while (pos < page && tail[pos])
        pos += length(tail.substr(pos));
    return pos <= tail.size();
}

// Move a bounded FIFO prefix. A live subset of one packed extent still
// fits in that extent's page count. Reserve three pages plus the possible
// wrap gap even when the last available foreground page holds a tombstone.
void Engine::reclaim(uint64_t now, size_t budget, const std::atomic<bool>* waiting,
                     View prefetched, ReclaimSet* joined, bool by_page) {
    if (collecting || !staged.empty() || retirement.retired)
        throw std::logic_error("ring reclamation during publication");
    finish_commit();
    drain(active);
    if (!prefetched.empty())
        begin_command(true);
    if (joined) {
        // Pay for the entire SET before taking any credit for the old
        // prefix. Index the SET first so a superseded
        // source then fails the exact address check below, even if the
        // new bytes have the same fingerprint or the old TTL has elapsed.
        if (!collecting || joined->value.deleted || joined->value.expires ||
            needs_set_space(joined->value.key.size(), joined->value.value.size(), true))
            throw std::logic_error("unsafe SET during cleanup");
        put_checked(std::move(joined->value), joined->verified);
        if (!log.pack_set || active.pending.size() + 16 > page)
            drain(active);
    }
    // Charge the entire foreground page, even when it still has room
    // for survivors. Only additional pages count as relocation writes.
    const auto before = pages(), old_gap = log.gap;
    size_t retired = 0, released = 0, head = log.head;
    struct Move {
        Index::Probe probe;
        size_t pos, bytes;
        uint64_t expires;
    };
    struct Output {
        std::vector<Move> moves;
        std::string bytes;
    } pending, current;
    // A short joined SET is already indexed at the start of this page.
    // It has no Move and must stay at this physical address. The first
    // emit always contains it, even if all source records were stale.
    bool holding_set = !active.pending.empty(), shared_set = false;
    if (holding_set)
        pending.bytes.swap(active.pending);
    auto seal = [&](Output& out) {
        if (holding_set) {
            if (out.bytes.size() > (span - active.used) * page)
                throw std::logic_error("relocated joined SET");
            shared_set = !out.moves.empty();
            holding_set = false;
        }
        wrap((out.bytes.size() + page - 1) / page);
        for (auto& m : out.moves)
            // Relocation preserves the index slot and full key. Only the address changes.
            set_active(m.probe, location(active.used * page + m.pos, m.bytes, m.expires));
        active.pending.swap(out.bytes);
        drain(active);
        checkpoints.copied += out.moves.size();
        out.moves.clear();
    };
    // A staged page-limited slice contains only independently verified
    // live versions. Keep their original placement as a fallback. Account
    // for every deferred page until the destination layout is committed.
    const bool alternate = by_page && log.pack_window;
    std::vector<Output> outputs;
    size_t deferred = 0, survivors = 0;
    auto emit = [&](Output& out) {
        if (!alternate) {
            seal(out);
            return;
        }
        deferred += (out.bytes.size() + page - 1) / page;
        survivors += out.moves.size();
        outputs.push_back(std::exchange(out, {}));
    };
    size_t saved = 0, splits = 0, shrunk = 0;
    // Keep every source page pinned until this entire slice is published.
    // Charge a deferred partial page in full before reading another extent.
    // Match the original worst-case number of records even if all the
    // additional pages are full of tiny keys. Reserve one whole extent
    // before inspecting its headers. Count obsolete and expired records too.
    constexpr size_t max_records = (page + header - 1) / header;
    size_t visited = 0;
    budget = by_page ? AsyncCommit::max_reclaim_pages :
             std::min(budget, prefetched.empty() ? slice_extents : AsyncCommit::wide_extents);
    while (budget-- && log.remaining &&
           log.occupied - log.gap + deferred + size_t(!pending.bytes.empty()) <= data_limit()) {
        const View tail = prefetched.empty() ? View{} : prefetched.substr(retired * page);
        if (by_page && (visited > (slice_extents - 1) * max_records || !complete_source(tail)))
            break;
        auto limit = std::min(log.remaining, span - log.gap - head);
        auto pages = walk_extent(io, offset(active) + head, limit,
                                 [&](const Record& r, size_t pos, View bytes) {
            ++visited;
            const auto offset_bytes = head * page + pos;
            const auto address = location(offset_bytes, bytes.size(), r.expires);
            auto p = active.index.lookup(hash_key(r.key),
                                         [&](uint64_t a) { return position(a) == offset_bytes; });
            // A newer put, delete or expiry supersedes this exact location.
            if (!p.found)
                return;
            if (r.deleted || active.index.address(p) != address)
                throw std::runtime_error("record extent mismatch");
            if (r.expires && r.expires <= now) {
                erase_active(p);
                --active.count;
                ++expired;
                return;
            }
            current.moves.push_back({p, current.bytes.size(), bytes.size(), r.expires});
            current.bytes.append(bytes);
        }, tail);
        if (!current.bytes.empty()) {
            // Prefer a whole merge. The final header must lie in page
            // one and the next group must absorb the pending page without
            // needing another page. Each such merge saves exactly one.
            if (const auto prefix = pending.bytes.size()) {
                const auto n = current.bytes.size();
                // If a multi-page merge would wrap, seal the SET in
                // place. A split can still fill the rest of its page.
                if ((!holding_set || prefix + n <= (span - active.used) * page) &&
                    prefix + current.moves.back().pos + 16 <= page &&
                    prefix + n <= ((n + page - 1) / page) * page) {
                    for (auto move : current.moves) {
                        move.pos += prefix;
                        pending.moves.push_back(move);
                    }
                    pending.bytes += current.bytes;
                    current.moves.clear();
                    current.bytes.clear();
                    std::swap(pending, current);
                    ++saved;
                } else {
                    // Fill the pending page with complete leading records.
                    // The suffix keeps its original order and all its
                    // headers move left. Neither extent can grow in pages.
                    if (log.pack_records && current.moves.size() > 1 &&
                        current.moves[1].pos <= page - prefix) {
                        size_t count = 1;
                        while (count + 1 < current.moves.size() &&
                               current.moves[count + 1].pos <= page - prefix)
                            ++count;
                        const auto bytes = current.moves[count].pos;
                        pending.bytes.append(current.bytes, 0, bytes);
                        for (size_t i = 0; i < count; ++i) {
                            auto move = current.moves[i];
                            move.pos += prefix;
                            pending.moves.push_back(move);
                        }
                        current.moves.erase(current.moves.begin(), current.moves.begin() + count);
                        current.bytes.erase(0, bytes);
                        for (auto& move : current.moves)
                            move.pos -= bytes;
                        ++splits;
                        shrunk += (n - 1) / page - (current.bytes.size() - 1) / page;
                    }
                    emit(pending);
                }
            }
            if (log.pack && current.bytes.size() + 16 <= page)
                std::swap(pending, current);
            else
                emit(current);
        }
        ++ring_stats.scanned;
        retired += pages;
        head += pages;
        log.remaining -= pages;
        --log.extents;
        --log.remaining_extents;
        if (head == span - log.gap) {
            released = log.gap;
            head = 0;
        }
        if (waiting && waiting->load(std::memory_order_relaxed))
            break;
    }
    if (!pending.bytes.empty())
        emit(pending);
    if (!retired)
        throw std::logic_error("no ring relocation space");
    size_t window_saved = 0;
    if (deferred > 1 && survivors <= RepackWindow::limit) {
        struct Source {
            const Move* move;
            View bytes;
        };
        std::array<Source, RepackWindow::limit> sources;
        std::array<size_t, RepackWindow::limit> lengths;
        size_t n = 0;
        for (const auto& out : outputs)
            for (const auto& m : out.moves) {
                sources[n] = {&m, View(out.bytes).substr(m.pos, m.bytes)};
                lengths[n++] = m.bytes;
            }
        RepackWindow plan;
        if (plan.plan({lengths.data(), n}, deferred)) {
            window_saved = deferred - plan.page_count();
            Output packed;
            for (size_t i = 0; i < plan.extents(); ++i) {
                plan.visit(i, [&](size_t index) {
                    auto m = *sources[index].move;
                    m.pos = packed.bytes.size();
                    packed.moves.push_back(m);
                    packed.bytes.append(sources[index].bytes);
                });
                seal(packed);
            }
        }
    }
    if (!window_saved)
        for (auto& out : outputs)
            seal(out);
    const auto written = (log.occupied - log.gap) - (before - old_gap);
    if (alternate && written + window_saved != deferred)
        throw std::logic_error("unexpected repacked page count");
    log.head = head;
    live_scan_retired_pages += retired + released;
    log.occupied -= retired + released;
    log.gap -= released;
    dirty = true;
    retirement = {before, retired, released, written, saved + shrunk + window_saved,
                  splits, shrunk, shared_set, window_saved};
    if (!prefetched.empty())
        return; // Only read-only work may overlap the publication.
    commit();
    finish_reclaim();
}

// Count a slice only after the descriptor's final flush. Until this point
// the old prefix is still pinned, including when every source was obsolete.
void Engine::finish_reclaim(bool keep_for_batch) {
    if (dirty || !retirement.retired || !staged.empty())
        throw std::logic_error("unpublished reclamation");
    const auto [before, retired, released, written, saved, splits, shrunk, shared_set, window_saved] = retirement;
    io.retire_cache(retired + released, log.head);
    retirement = {};
    ring_stats.released_padding += released;
    ring_stats.relocated += written;
    ring_stats.packed_pages_saved += saved;
    ring_stats.repack_splits += splits;
    ring_stats.repack_shrunk_pages += shrunk;
    ring_stats.repacked_windows += window_saved != 0;
    ring_stats.window_pages_saved += window_saved;
    ring_stats.packed_sets += shared_set;
    checkpoints.retired_pages += retired;
    checkpoints.published_pages += written;
    if (!cleaned || span - before < checkpoints.min_free_pages)
        checkpoints.min_free_pages = span - before;
    ++cleaned;
    const auto data = log.occupied - log.gap;
    const auto trigger = cleaning_trigger();
    if (log.automatic && data < trigger && !keep_for_batch)
        log.remaining = log.remaining_extents = 0;
    // A concurrent overwrite can invalidate a copy behind the head. It
    // may also have consumed the last foreground pages. Never depend on a
    // subsequent write to wake reclamation until a quiet lap has finished.
    if (!log.remaining)
        retry_after = !log.changed && data >= trigger ? data + 1 : 0;
}

void Engine::maintain(uint64_t now, size_t budget, const std::atomic<bool>* waiting) {
    if (ring && (copying() || needs_cleaning())) {
        io.service();
        if (!copying()) {
            checkpoint();
            log.automatic = true;
        }
        if (budget)
            reclaim(now, budget, waiting);
        return;
    }
    maintenance(now, budget, waiting, nullptr);
}

void Engine::maintenance(uint64_t now, size_t budget, const std::atomic<bool>* waiting,
                         CopyBatch* batch) try {
    io.service();
    if (batch) {
        // A foreground append can run out of space in the destination and
        // abandon it. A new copy can already be at the same cursor and bank.
        if (!shadow || batch->checkpoint != checkpoint_id)
            return;
        if (batch->bank != active.id || batch->start != cursor || budget != batch->count ||
            dirty || !staged.empty())
            throw std::logic_error("invalid checkpoint window");
    }
    if (needs_cleaning())
        checkpoint();
    size_t reads_left = expiry_budget;
    while (budget--) {
        if (preparing) {
            // Foreground changes still go only to active. No entry has
            // crossed the copy cursor, so none needs mirroring yet.
            spare->index.reset_region(reset_region * Bank::region, Bank::region);
            spare->earliest.clear(reset_region++);
            if (reset_region == spare->earliest.size()) {
                shadow = std::move(spare);
                preparing = false;
            }
            if (waiting && waiting->load(std::memory_order_relaxed))
                break;
            continue;
        }
        auto n = active.index.slots();
        if (!shadow && sweep % Bank::region == 0) {
            auto region = sweep / Bank::region;
            if (expiry_budget) {
                region = active.earliest.next(region, now);
                if (region == active.earliest.size())
                    break;
                sweep = region * Bank::region;
            } else if (auto earliest = active.earliest.at(region); !earliest || earliest > now) {
                sweep += Bank::region;
                if (sweep >= n) {
                    sweep = 0;
                    break;
                }
                continue;
            }
            // Rebuild this bound over one or more maintenance calls. A
            // nonzero offset resumes the scan unconditionally.
            active.earliest.clear(region);
        }
        auto i = shadow ? cursor++ : sweep++;
        if (sweep == n)
            sweep = 0;
        auto addr = active.index.at(i);
        View bytes;
        if (batch) {
            auto& source = batch->sources[i - batch->start];
            if (source.address != addr) {
                // All such changes were mirrored by put(). Never resurrect
                // a deleted record or overwrite an updated one with old DMA.
                ++batch->changed;
                addr = 0;
            } else if (addr >= 2) {
                if (source.reading || source.bytes.size() != source.pages * page)
                    throw std::logic_error("incomplete checkpoint source");
                bytes = source.bytes;
            }
        }
        if (addr >= 2 && (shadow || (addr & has_ttl))) {
            if (expiry_budget)
                --reads_left;
            auto r = load(active, addr, bytes);
            if (!shadow) {
                inspect_expiry(now, i, r);
                if (needs_cleaning())
                    break;
            } else if (r.expires && r.expires <= now) {
                auto p = probe(*shadow, r.key);
                if (p.found) {
                    r.deleted = true;
                    append(*shadow, r, p);
                    ++checkpoints.copied;
                }
                ++expired;
            } else {
                auto p = probe(*shadow, r.key);
                if (!p.found) {
                    append(*shadow, r, p);
                    ++checkpoints.copied;
                }
            }
        }
        if (shadow && cursor == n) {
            publish(*shadow);
            auto source_pages = pages();
            checkpoints.retired_pages += source_pages;
            checkpoints.published_pages += shadow->used;
            if (!cleaned || span - source_pages < checkpoints.min_free_pages)
                checkpoints.min_free_pages = span - source_pages;
            std::swap(active, *shadow);
            ++live_scan_bank_switches;
            sweep = 0;
            retire_shadow();
            // A mostly-live bank can remain above the high-water mark.
            // Avoid copying it again on every idle tick until more data arrives.
            retry_after = active.used * 4 >= span * 3
                              ? active.used + std::max<size_t>(1, (span - active.used) * step_pct / 100)
                              : 0;
            ++cleaned;
            break;
        }
        // Return to the reactor after one region or the candidate limit.
        // The next turn resumes a partial region even with a cleared bound.
        if (expiry_budget && (!reads_left || sweep % Bank::region == 0))
            break;
        // Always make progress before yielding to a queued request.
        if ((!shadow && sweep == 0) || (waiting && waiting->load(std::memory_order_relaxed)))
            break;
    }
} catch (const Full&) {
    // Packing order and foreground updates may exhaust the destination.
    // The authoritative bank remains intact until publication succeeds.
    if (!shadow) {
        // A failed tombstone may leave an expired record behind. Keep
        // its region eligible if this emergency checkpoint also fails.
        auto failed = sweep ? sweep - 1 : active.index.slots() - 1;
        active.note(failed, 1);
        checkpoint();
    } else {
        ++checkpoints.aborted;
        retire_shadow();
        retry_after = pages() + 1;
    }
}
} // namespace tower

std::vector<tower::Record> tower::Engine::records() {
    std::vector<Record> result;
    result.reserve(size());
    visit([&](Record r) { result.push_back(std::move(r)); });
    return result;
}

std::vector<std::optional<tower::Record>> tower::Engine::multi_get(const std::vector<View>& keys,
                                                                   uint64_t now) {
    // Collect first candidates without touching disk. A fingerprint collision
    // falls back to the full probe chain after the parallel read.
    std::vector<size_t> addresses(keys.size(), 0);
    std::vector<uint64_t> blocks;
    for (size_t i = 0; i < keys.size(); ++i) {
        auto p = active.index.lookup(hash_key(keys[i]), [](uint64_t) { return true; });
        if (!p.found)
            continue;
        addresses[i] = active.index.address(p);
        auto block = position(addresses[i]) / page;
        if (block != active.used && contains(active, block, extent(addresses[i]))) {
            for (size_t j = 0; j < extent(addresses[i]); ++j)
                blocks.push_back(offset(active) + block + j);
        }
    }
    // Packed keys and duplicate requests frequently share pages. Read each
    // page once and reconstruct replies in original request order.
    std::sort(blocks.begin(), blocks.end());
    blocks.erase(std::unique(blocks.begin(), blocks.end()), blocks.end());
    auto pages = io.gather(blocks);
    std::vector<std::optional<Record>> result(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!addresses[i])
            continue;
        std::string first;
        auto block = position(addresses[i]) / page;
        if (block != active.used && contains(active, block, extent(addresses[i]))) {
            const auto start =
                std::lower_bound(blocks.begin(), blocks.end(), offset(active) + block);
            first.reserve(page * extent(addresses[i]));
            for (size_t j = 0; j < extent(addresses[i]); ++j)
                first += pages.at((start - blocks.begin()) + j);
        }
        auto r = load(active, addresses[i], first);
        if (r.key != keys[i])
            result[i] = get(keys[i], now);
        else if (!r.expires || r.expires > now)
            result[i] = std::move(r);
    }
    return result;
}
