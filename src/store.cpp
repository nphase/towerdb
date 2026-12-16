// SPDX-License-Identifier: BUSL-1.1
#include "store.hpp"
#include <algorithm>
#include <utility>
#include <stdexcept>

namespace tower {
uint64_t hash_key(View key) {
    uint64_t h = 14695981039346656037ULL;
    for (unsigned char c : key)
        h = (h ^ c) * 1099511628211ULL;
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
    for (unsigned i = 0; i < bytes; ++i)
        out.push_back(char(n >> (8 * i)));
}
uint32_t decode(View data, unsigned bytes) {
    uint32_t n = 0;
    for (unsigned i = 0; i < bytes; ++i)
        n |= uint32_t(static_cast<unsigned char>(data[i])) << (8 * i);
    return n;
}
View key_of(View record) {
    return record.substr(header, decode(record, 2));
}
} // namespace

Store::Store(size_t n, Hash hash, Layout layout) : limit_(n), hash_(hash), index_(n, layout) {
    if (!hash)
        throw std::invalid_argument("missing hash");
}

Store::Probe Store::find(View key) const {
    if (key.size() > 256)
        throw std::length_error("key exceeds 256 bytes");
    return index_.find(hash_(key),
                       [&](uint64_t addr) { return key_of(View(log_).substr(addr - 2)) == key; });
}

void Store::apply(Probe p, size_t offset, bool deleted) {
    if (deleted) {
        if (p.found) {
            index_.erase(p);
            --count_;
        }
        return;
    }
    const uint64_t addr = offset + 2;
    index_.set(p, addr);
    if (!p.found)
        ++count_;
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
    if (ack == Ack::durable)
        flush();
    apply(p, start, deleted);
}

void Store::put(View key, View value, Ack ack) {
    if (value.size() > 8192)
        throw std::length_error("value exceeds 8 KiB");
    auto p = find(key);
    if (!p.found && count_ == limit_)
        throw std::length_error("index full");
    append(p, key, value, false, ack);
}

bool Store::erase(View key, Ack ack) {
    auto p = find(key);
    if (p.found)
        append(p, key, {}, true, ack);
    return p.found;
}

std::optional<std::string> Store::get(View key) const {
    auto p = find(key);
    if (!p.found)
        return std::nullopt;
    auto r = View(log_).substr(index_.address(p) - 2);
    return std::string(r.substr(header + key.size(), decode(r.substr(2), 2)));
}

Store Store::recover(size_t max_keys, std::string image, Layout layout) {
    Store store(max_keys, hash_key, layout);
    const auto length = image.size();
    store.log_ = std::move(image);
    store.crash(length);
    if (store.log_bytes() != length)
        throw std::runtime_error("incomplete image");
    return store;
}

void Store::crash(size_t extra) {
    log_.resize(stable_ + std::min(extra, log_.size() - stable_));
    index_.clear();
    count_ = 0;
    size_t offset = 0;
    while (log_.size() - offset >= header + checksum) {
        auto r = View(log_).substr(offset);
        const auto k = decode(r, 2), v = decode(r.substr(2), 2);
        const bool deleted = v == tombstone;
        const size_t length = header + k + (deleted ? 0 : v);
        if (k > 256 || (!deleted && v > 8192))
            throw std::runtime_error("invalid record length");
        if (length + checksum > r.size())
            break;
        if (uint32_t(hash_key(r.substr(0, length))) != decode(r.substr(length), 4))
            throw std::runtime_error("checksum mismatch");
        auto p = find(key_of(r));
        if (!deleted && !p.found && count_ == limit_)
            throw std::length_error("recovery exceeds index capacity");
        apply(p, offset, deleted);
        offset += length + checksum;
    }
    log_.resize(offset);
    flush();
}
} // namespace tower
