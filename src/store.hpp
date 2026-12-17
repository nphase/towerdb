// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include "index.hpp"

namespace tower {
using View = std::string_view;
using Hash = uint64_t (*)(View);
uint64_t hash_key(View key);
inline size_t owner_for(View key, size_t count) {
    return (hash_key(key) >> 48) % count;
}

enum class Ack { buffered, durable };

// Single-owner model. The disk is simulated by a byte string and a flush boundary.
class Store {
  public:
    explicit Store(size_t max_keys, Hash hash = hash_key, Layout layout = Layout::linear);
    void put(View key, View value, Ack ack = Ack::buffered);
    bool erase(View key, Ack ack = Ack::buffered);
    std::optional<std::string> get(View key) const;
    void flush() { stable_ = log_.size(); }
    // Model a crash that preserves a prefix of unflushed bytes.
    void crash(size_t extra_bytes = 0);
    // Simulation bridge. The caller supplies the exact logical log length.
    std::string image() const { return log_; }
    static Store recover(size_t max_keys, std::string image, Layout layout = Layout::linear);
    size_t size() const { return count_; }
    size_t log_bytes() const { return log_.size(); }
    size_t index_bytes() const { return index_.bytes(); }

  private:
    using Probe = Index::Probe;
    Probe find(View key) const;
    void apply(Probe p, size_t offset, bool deleted);
    void append(Probe p, View key, View value, bool deleted, Ack ack);

    size_t limit_, count_ = 0, stable_ = 0;
    Hash hash_;
    Index index_;
    std::string log_;
};
} // namespace tower
