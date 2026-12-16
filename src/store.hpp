#pragma once
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace tower {
using View = std::string_view;
using Hash = uint64_t (*)(View);
uint64_t hash_key(View key);

enum class Ack { buffered, durable };

// Single-owner model. The disk is simulated by a byte string and a flush boundary.
class Store {
public:
    explicit Store(size_t max_keys, Hash hash = hash_key);
    void put(View key, View value, Ack ack = Ack::buffered);
    bool erase(View key, Ack ack = Ack::buffered);
    std::optional<std::string> get(View key) const;
    void flush() { stable_ = log_.size(); }
    // Model a crash that preserves a prefix of unflushed bytes.
    void crash(size_t extra_bytes = 0);
    size_t size() const { return count_; }
    size_t log_bytes() const { return log_.size(); }
    size_t index_bytes() const { return slots_.capacity() * sizeof(Slot); }

private:
    struct Slot {
        uint32_t tag, low, high;
        uint64_t address() const { return (uint64_t(high) << 32) | low; }
    };
    static_assert(sizeof(Slot) == 12);
    struct Probe { size_t pos; uint32_t tag; bool found; };
    Probe find(View key) const;
    void apply(Probe p, size_t offset, bool deleted);
    void append(Probe p, View key, View value, bool deleted, Ack ack);

    size_t limit_, count_ = 0, stable_ = 0;
    Hash hash_;
    std::vector<Slot> slots_;
    std::string log_;
};
}
