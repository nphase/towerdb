#include "store.hpp"
#include <algorithm>
#include <limits>
#include <stdexcept>

namespace tower {
uint64_t hash_key(View key) {
    uint64_t h = 14695981039346656037ULL;
    for (unsigned char c : key) h = (h ^ c) * 1099511628211ULL;
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    h *= 0xc4ceb9fe1a85ec53ULL;
    return h ^ (h >> 33);
}

namespace {
constexpr size_t header = 4, checksum = 4;
constexpr uint16_t tombstone = 0xffff;
void encode(std::string& out, uint32_t n, unsigned bytes) {
    for (unsigned i = 0; i < bytes; ++i) out.push_back(char(n >> (8*i)));
}
uint32_t decode(View data, unsigned bytes) {
    uint32_t n = 0;
    for (unsigned i = 0; i < bytes; ++i)
        n |= uint32_t(static_cast<unsigned char>(data[i])) << (8*i);
    return n;
}
View key_of(View record) { return record.substr(header, decode(record, 2)); }
size_t capacity(size_t n) {
    if (!n || n > std::numeric_limits<size_t>::max()/2)
        throw std::invalid_argument("invalid capacity");
    return n + (n+3)/4;
}
}

Store::Store(size_t n, Hash hash) : limit_(n), hash_(hash), slots_(capacity(n)) {
    if (!hash) throw std::invalid_argument("missing hash");
}

Store::Probe Store::find(View key) const {
    if (key.size() > 256) throw std::length_error("key exceeds 256 bytes");
    const auto h = hash_(key);
    const auto tag = uint32_t(h >> 32);
    const auto n = slots_.size();
    size_t free = n, i = h % n;
    // 0 ends a chain, 1 is reusable but must not terminate a lookup.
    for (size_t step = 0; step < n; ++step, i = (i+1)%n) {
        const auto slot = slots_[i];
        const auto addr = slot.address();
        if (addr < 2) {
            if (free == n) free = i;
            if (!addr) break;
        } else if (slot.tag == tag && key_of(View(log_).substr(addr-2)) == key) {
            return {i, tag, true};
        }
    }
    return {free, tag, false};
}

void Store::apply(Probe p, size_t offset, bool deleted) {
    if (deleted) {
        if (p.found) {
            slots_[p.pos] = {0, 1, 0};
            --count_;
        }
        return;
    }
    const uint64_t addr = offset + 2;
    slots_[p.pos] = {p.tag, uint32_t(addr), uint32_t(addr >> 32)};
    if (!p.found) ++count_;
}

void Store::append(Probe p, View key, View value, bool deleted, Ack ack) {
    std::string record;
    encode(record, key.size(), 2);
    encode(record, deleted ? tombstone : value.size(), 2);
    record.append(key).append(value);
    const uint32_t check = hash_key(record);
    encode(record, check, 4);
    const size_t start = log_.size();
    log_.append(record);
    if (ack == Ack::durable) flush();
    apply(p, start, deleted);
}

void Store::put(View key, View value, Ack ack) {
    if (value.size() > 8192) throw std::length_error("value exceeds 8 KiB");
    auto p = find(key);
    if (!p.found && count_ == limit_) throw std::length_error("index full");
    append(p, key, value, false, ack);
}

bool Store::erase(View key, Ack ack) {
    auto p = find(key);
    if (p.found) append(p, key, {}, true, ack);
    return p.found;
}

std::optional<std::string> Store::get(View key) const {
    auto p = find(key);
    if (!p.found) return std::nullopt;
    auto r = View(log_).substr(slots_[p.pos].address()-2);
    return std::string(r.substr(header + key.size(), decode(r.substr(2), 2)));
}

void Store::crash(size_t extra) {
    log_.resize(stable_ + std::min(extra, log_.size()-stable_));
    std::fill(slots_.begin(), slots_.end(), Slot{});
    count_ = 0;
    size_t offset = 0;
    while (log_.size()-offset >= header + checksum) {
        auto r = View(log_).substr(offset);
        const auto k = decode(r, 2), v = decode(r.substr(2), 2);
        const bool deleted = v == tombstone;
        const size_t length = header + k + (deleted ? 0 : v);
        if (k > 256 || (!deleted && v > 8192))
            throw std::runtime_error("invalid record length");
        if (length + checksum > r.size()) break;
        if (uint32_t(hash_key(r.substr(0, length))) != decode(r.substr(length), 4))
            throw std::runtime_error("checksum mismatch");
        apply(find(key_of(r)), offset, deleted);
        offset += length + checksum;
    }
    log_.resize(offset);
    flush();
}
}
