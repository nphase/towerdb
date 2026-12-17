// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
#include "record_location.hpp"
#include "crc32c.hpp"
#include <set>
#include <algorithm>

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
Record decode(View s) {
    size_t n = length(s), k = number(s, 4, 2);
    if (n > s.size() || crc32c::compute(s.substr(0, n - 4)) != number(s, n - 4, 4))
        throw std::runtime_error("record CRC32C");
    return {std::string(s.substr(16, k)), std::string(s.substr(16 + k, n - header - k)),
            number(s, 8, 8), number(s, 6, 2) == 65535};
}
bool valid(View s, const Device& io) {
    if ((!s.starts_with("TOWER001") && !s.starts_with("TOWERS01")) ||
        crc32c::compute(s.substr(0, page - 4)) != number(s, page - 4, 4))
        return false;
    // A valid descriptor for a different layout is not a torn write.
    // Even the older alternate must agree before we can reuse its slot.
    if (s.starts_with("TOWERS01") != io.slice.has_value() ||
        (io.slice && *io.slice != NamespaceSlice{number(s, 40, 8), number(s, 48, 8),
                                                  number(s, 56, 8)}))
        throw std::runtime_error("NVMe slice mismatch");
    return true;
}
std::string read_descriptor(Device& io, bool initialize) {
    if (io.blocks < 32 || io.blocks > (1ULL << 40))
        throw std::invalid_argument("device size");
    auto a = io.read(0), b = io.read(1);
    if (io.slice && io.slice->length() != io.blocks)
        throw std::invalid_argument("NVMe slice length");
    const bool first = valid(a, io), second = valid(b, io);
    if (!first && !second) {
        if (!initialize || a != std::string(page, 0) || b != a)
            throw std::runtime_error("no valid commit page");
        return {};
    }
    auto& s = (!first || (second && number(b, 8, 8) > number(a, 8, 8))) ? b : a;
    if (number(s, 16, 8) > 1 || number(s, 24, 8) > (io.blocks - 2) / 2 ||
        number(s, 32, 8) != io.blocks || !number(s, 8, 8))
        throw std::runtime_error("commit geometry");
    return std::move(s);
}
} // namespace

Engine::FileImage Engine::file_image(Device& device) {
    auto s = read_descriptor(device, false);
    auto first = 2 + number(s, 16, 8) * ((device.blocks - 2) / 2);
    // Keep generation, active bank, used pages and geometry. The standalone
    // file has no namespace/owner fields and no historical alternate slot.
    std::string flat = "TOWER001";
    flat.append(s, 8, 32);
    flat.resize(page - 4, 0);
    add(flat, crc32c::compute(flat), 4);
    return {first, number(s, 24, 8), number(s, 8, 8) % 2, std::move(flat)};
}

void Engine::preflight_slice(Device& device, bool initialize) {
    if (!device.slice)
        throw std::invalid_argument("missing NVMe slice");
    if (!initialize)
        (void)read_descriptor(device, false);
    else if (device.read(0, 2) != std::string(2 * page, 0))
        throw std::runtime_error("NVMe group requires blank commit pages");
}

Engine::Engine(Device& device, size_t max_keys, bool initialize)
    : io(device), capacity(max_keys), span((io.blocks - 2) / 2), active(max_keys, 0) {
    auto s = read_descriptor(device, initialize);
    if (s.empty()) {
        publish(active);
        return;
    }
    generation = number(s, 8, 8);
    active.id = number(s, 16, 8);
    active.used = number(s, 24, 8);
    replay();
}

// Appends may probe an earlier record of the same MSET. Fingerprint
// collisions can also select a staged extent during an independent GET.
View Engine::staged_at(uint64_t block) const {
    for (auto it = staged.rbegin(); it != staged.rend(); ++it)
        if (it->block == block)
            return it->data;
    return {};
}

Record Engine::load(const Bank& b, size_t addr, View first) {
    size_t pos = position(addr), block = pos / page, off = pos % page;
    if (block == b.used)
        return decode(View(b.pending).substr(off));
    const auto count = extent(addr);
    if (block + count > b.used)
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
    return decode(record);
}

Index::Probe Engine::probe(const Bank& b, View key, Record* out) {
    WorkProfile::Scope timing(work, &b == &active ? WorkProfile::source_probe
                                                 : WorkProfile::shadow_probe);
    return b.index.find(hash_key(key), [&](uint64_t addr) {
        auto r = load(b, addr);
        if (r.key != key)
            return false;
        if (out)
            *out = std::move(r);
        return true;
    });
}

void Engine::replay() {
    for (size_t block = 0; block < active.used;) {
        auto data = io.read(offset(active) + block);
        size_t pos = 0;
        while (pos < page && data[pos]) {
            auto n = length(View(data).substr(pos));
            auto pages = (pos + n + page - 1) / page;
            if (block + pages > active.used)
                throw std::runtime_error("torn record");
            if (pages > 1)
                data += io.read(offset(active) + block + 1, pages - 1);
            auto r = decode(View(data).substr(pos));
            auto p = probe(active, r.key);
            if (r.deleted) {
                if (p.found)
                    --active.count;
                active.index.erase(p);
            } else {
                if (!p.found && ++active.count > capacity)
                    throw Full("increase recovery capacity");
                active.index.set(p, location(block * page + pos, n, r.expires));
                active.note(p.pos, r.expires);
            }
            pos += n;
        }
        if (!pos || View(data).substr(pos).find_first_not_of('\0') != View::npos)
            throw std::runtime_error("invalid page padding");
        block += data.size() / page;
    }
}

void Engine::drain(Bank& b) {
    if (b.pending.empty())
        return;
    size_t n = (b.pending.size() + page - 1) / page;
    b.pending.resize(n * page, 0);
    if (collecting)
        staged.push_back({offset(b) + b.used, std::move(b.pending)});
    else
        io.write(offset(b) + b.used, std::move(b.pending));
    b.pending.clear();
    b.used += n;
    if (&b != &active)
        checkpoints.shadow_pages += n;
}

std::string Engine::descriptor(const Bank& b) const {
    std::string s(io.slice ? "TOWERS01" : "TOWER001");
    add(s, generation + 1, 8);
    add(s, b.id, 8);
    add(s, b.used, 8);
    add(s, io.blocks, 8);
    if (io.slice) {
        add(s, io.slice->pages, 8);
        add(s, io.slice->count, 8);
        add(s, io.slice->owner, 8);
    }
    s.resize(page - 4, 0);
    add(s, crc32c::compute(s), 4);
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
    collecting = stage_data;
}
bool Engine::begin_publication(AsyncCommit& writer) {
    if (dirty)
        drain(active);
    collecting = false;
    if (!dirty)
        return false;
    writer.start((generation + 1) % 2, descriptor(active), staged);
    return true;
}
bool Engine::poll_publication(AsyncCommit& writer) {
    if (!writer.poll_commit())
        return false;
    finish_extents();
    ++generation;
    ++io.writes;
    io.barriers += 2;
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
    auto slot = (generation + 1) % 2;
    if (helper) {
        helper->publish(slot, descriptor(b));
        ++io.writes;
        io.barriers += 2;
    } else {
        io.publish(slot, descriptor(b));
    }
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

void Engine::append(Bank& b, const Record& r, Index::Probe p) {
    WorkProfile::Scope timing(&b == &active ? nullptr : work, WorkProfile::shadow_append);
    auto data = encode(r);
    // Keep every record header in its first page and extents within three pages.
    if (b.pending.size() + 16 > page || b.pending.size() + data.size() > 3 * page)
        drain(b);
    // Reserve room for a tombstone so a full bank can still reclaim a key.
    const size_t reserve = (&b == &active && !r.deleted) ? 1 : 0;
    if (b.used + (b.pending.size() + data.size() + page - 1) / page + reserve > span)
        throw Full("bank full");
    auto addr = location(b.used * page + b.pending.size(), data.size(), r.expires);
    if (pending_keys && &b == &active)
        pending_keys->set(hash_key(r.key) % pending_keys->size());
    b.pending += data;
    if (r.deleted) {
        if (p.found)
            --b.count;
        b.index.erase(p);
    } else {
        b.index.set(p, addr);
        b.note(p.pos, r.expires);
        if (!p.found)
            ++b.count;
    }
    if (b.pending.size() >= page)
        drain(b);
}
void Engine::batch(std::vector<Record> records) {
    // All command validations precede writes. An I/O error fences the worker.
    std::set<std::string> added;
    size_t reserve = pages();
    if (std::any_of(records.begin(), records.end(), [](auto& r) { return !r.deleted; }))
        ++reserve;
    for (const auto& r : records) {
        if (r.key.size() > 256 || r.value.size() > 8192)
            throw std::length_error("key/value limit");
        if (!r.deleted && !probe(active, r.key).found)
            added.insert(r.key);
        reserve += (header + r.key.size() + r.value.size() + page - 1) / page;
    }
    if (reserve > span || added.size() > capacity - active.count)
        throw Full("batch too large");
    for (auto& r : records)
        put(std::move(r));
}
void Engine::put(Record r) { put_checked(std::move(r), {}); }

void Engine::put_checked(Record r, std::optional<uint64_t> verified) {
    if (r.key.size() > 256 || r.value.size() > 8192)
        throw std::length_error("key/value limit");
    auto p = verified ? active.index.find(hash_key(r.key), [](uint64_t) { return true; })
                      : probe(active, r.key);
    if (verified && (!p.found || active.index.address(p) != *verified))
        throw std::logic_error("stale overwrite probe");
    if (!p.found && r.deleted)
        return;
    if (!p.found && active.count == capacity)
        throw Full("key limit");
    append(active, r, p);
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

std::optional<Engine::ReadPlan> Engine::plan_get(View key) const {
    auto p = active.index.find(hash_key(key), [](uint64_t) { return true; });
    if (!p.found)
        return {};
    auto address = active.index.address(p);
    auto block = position(address) / page;
    if (block == active.used || (!staged.empty() && !staged_at(offset(active) + block).empty()))
        return {}; // Probe in memory until the extent is published.
    auto count = extent(address);
    if (block + count > active.used)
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
    size_t k = number(first, 4, 2);
    bool match = key.size() == k;
    if (match)
        visit(16, k, [&](View part) {
            match &= key.starts_with(part);
            key.remove_prefix(part.size());
        });
    if (!match)
        return {Candidate::collision};
    auto expires = number(first, 8, 8);
    if (expires && expires <= now)
        return {Candidate::expired};
    Candidate result{Candidate::hit};
    size_t i = 0;
    visit(16 + k, n - header - k, [&](View part) { result.value[i++] = part; });
    return result;
}

void Engine::reserve_checkpoint() {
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

void Engine::maintain(uint64_t now, size_t budget, const std::atomic<bool>* waiting) {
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
    while (budget--) {
        if (preparing) {
            // Foreground changes still go only to active. No entry has
            // crossed the copy cursor, so none needs mirroring yet.
            spare->index.reset_region(reset_region * Bank::region, Bank::region);
            spare->earliest[reset_region++] = 0;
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
            auto& earliest = active.earliest[sweep / Bank::region];
            if (!earliest || earliest > now) {
                sweep += Bank::region;
                if (sweep >= n) {
                    sweep = 0;
                    break;
                }
                continue;
            }
            // Rebuild this bound over one or more maintenance calls. A
            // nonzero offset resumes the scan unconditionally.
            earliest = 0;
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
            auto r = load(active, addr, bytes);
            if (r.expires && r.expires <= now) {
                if (shadow) {
                    auto p = probe(*shadow, r.key);
                    if (p.found) {
                        r.deleted = true;
                        append(*shadow, r, p);
                        ++checkpoints.copied;
                    }
                } else {
                    // We already validated the indexed record. Avoid a
                    // second read to locate the same key for deletion.
                    append(active, {r.key, "", 0, true}, {i, 0, true, 0});
                    dirty = true;
                    logical_bytes += header + r.key.size();
                }
                ++expired;
                if (needs_cleaning())
                    break;
            } else if (shadow) {
                auto p = probe(*shadow, r.key);
                if (!p.found) {
                    append(*shadow, r, p);
                    ++checkpoints.copied;
                }
            } else {
                active.note(i, r.expires);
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
        auto p = active.index.find(hash_key(keys[i]), [](uint64_t) { return true; });
        if (!p.found)
            continue;
        addresses[i] = active.index.address(p);
        auto block = position(addresses[i]) / page;
        if (block < active.used) {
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
        if (block < active.used) {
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
