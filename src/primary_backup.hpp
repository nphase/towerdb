// SPDX-License-Identifier: BUSL-1.1
// Unified Circular-Log Primary-Backup Replication Engine (1x storage write amplification,
// epoch-fenced (epoch, lsn) batch replication, per-namespace durability tiers,
// bounded log-tail delta catchup, and snapshot-free live-record partition streaming).
#pragma once

#include "cluster_topology.hpp"
#include "crc32c.hpp"
#include "engine.hpp"
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace tower::repl {

enum class ReplTier : uint8_t {
    durable = 0,
    periodic = 1,
    async = 2,
};

enum class ReplOp : uint8_t {
    set = 0,
    del = 1,
};

enum class ReplicaRole : uint8_t {
    primary = 0,
    backup = 1,
};

enum class TailStatus : uint8_t {
    ok = 0,
    truncated = 1,
    epoch_mismatch = 2,
};

enum class ApplyStatus : uint8_t {
    ok = 0,
    stale_epoch = 1,
    out_of_order_lsn = 2,
    corrupt_batch = 3,
    wrong_partition = 4,
    role_violation = 5,
    empty_batch = 6,
};

inline constexpr std::string_view tier_name(ReplTier tier) noexcept {
    switch (tier) {
    case ReplTier::durable:
        return "durable";
    case ReplTier::periodic:
        return "periodic";
    case ReplTier::async:
        return "async";
    }
    return "unknown";
}

inline constexpr std::string_view role_name(ReplicaRole role) noexcept {
    switch (role) {
    case ReplicaRole::primary:
        return "primary";
    case ReplicaRole::backup:
        return "backup";
    }
    return "unknown";
}

namespace detail {

inline constexpr size_t max_key_bytes = 256;
inline constexpr size_t max_value_bytes = 8192;

inline void append_u8(std::string& out, uint8_t v) {
    out.push_back(static_cast<char>(v));
}

inline void append_u16(std::string& out, uint16_t v) {
    out.push_back(static_cast<char>(v & 0xffu));
    out.push_back(static_cast<char>((v >> 8) & 0xffu));
}

inline void append_u32(std::string& out, uint32_t v) {
    for (int i = 0; i < 4; ++i)
        out.push_back(static_cast<char>((v >> (i * 8)) & 0xffu));
}

inline void append_u64(std::string& out, uint64_t v) {
    for (int i = 0; i < 8; ++i)
        out.push_back(static_cast<char>((v >> (i * 8)) & 0xffu));
}

inline uint8_t take_u8(View& data) {
    if (data.empty())
        throw std::runtime_error("truncated u8");
    uint8_t v = static_cast<uint8_t>(static_cast<unsigned char>(data[0]));
    data.remove_prefix(1);
    return v;
}

inline uint16_t take_u16(View& data) {
    if (data.size() < 2)
        throw std::runtime_error("truncated u16");
    uint16_t v = static_cast<uint16_t>(static_cast<unsigned char>(data[0])) |
                 (static_cast<uint16_t>(static_cast<unsigned char>(data[1])) << 8);
    data.remove_prefix(2);
    return v;
}

inline uint32_t take_u32(View& data) {
    if (data.size() < 4)
        throw std::runtime_error("truncated u32");
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i)
        v |= static_cast<uint32_t>(static_cast<unsigned char>(data[i])) << (i * 8);
    data.remove_prefix(4);
    return v;
}

inline uint64_t take_u64(View& data) {
    if (data.size() < 8)
        throw std::runtime_error("truncated u64");
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i)
        v |= static_cast<uint64_t>(static_cast<unsigned char>(data[i])) << (i * 8);
    data.remove_prefix(8);
    return v;
}

inline void seal_trailer(std::string& out) {
    const uint32_t crc = crc32c::compute(out);
    append_u32(out, crc);
    const uint64_t digest = hash_key(out);
    append_u64(out, digest);
}

inline void verify_and_strip_trailer(View& data) {
    if (data.size() < 12)
        throw std::runtime_error("truncated replication frame trailer");
    View hash_view = data.substr(data.size() - 8);
    const uint64_t expected_hash = take_u64(hash_view);
    View body_with_crc = data.substr(0, data.size() - 8);
    if (hash_key(body_with_crc) != expected_hash)
        throw std::runtime_error("replication frame hash mismatch");

    View crc_view = body_with_crc.substr(body_with_crc.size() - 4);
    const uint32_t expected_crc = take_u32(crc_view);
    View body = body_with_crc.substr(0, body_with_crc.size() - 4);
    if (crc32c::compute(body) != expected_crc)
        throw std::runtime_error("replication frame CRC32C mismatch");

    data = body;
}

} // namespace detail

struct ReplMutation {
    ReplOp op = ReplOp::set;
    std::string key;
    std::string value;
    uint64_t expires = 0;
    bool deleted = false;

    static ReplMutation make_set(std::string key, std::string value, uint64_t expires = 0) {
        return {ReplOp::set, std::move(key), std::move(value), expires, false};
    }

    static ReplMutation make_del(std::string key) {
        return {ReplOp::del, std::move(key), {}, 0, true};
    }

    bool is_delete() const noexcept { return deleted || op == ReplOp::del; }

    Record to_record() const {
        const bool is_del = is_delete();
        return Record{key, is_del ? std::string{} : value, is_del ? 0ULL : expires, is_del};
    }

    bool operator==(const ReplMutation&) const = default;
};

struct ReplBatch {
    static constexpr std::string_view magic = "TWRPB01";
    static constexpr size_t header_bytes = 32;
    static constexpr size_t trailer_bytes = 12;
    static constexpr size_t min_encoded_bytes = header_bytes + trailer_bytes;
    static constexpr uint32_t max_mutations = 65536;

    uint32_t partition_id = 0;
    uint64_t epoch = 0;
    uint64_t lsn = 0;
    ReplTier tier = ReplTier::durable;
    std::vector<ReplMutation> mutations;

    bool operator==(const ReplBatch&) const = default;

    std::string encode() const {
        if (static_cast<uint8_t>(tier) > static_cast<uint8_t>(ReplTier::async))
            throw std::invalid_argument("invalid replication tier");
        if (mutations.size() > max_mutations)
            throw std::length_error("replication batch exceeds max_mutations");

        size_t payload_hint = header_bytes + trailer_bytes;
        for (const auto& m : mutations) {
            if (m.key.size() > detail::max_key_bytes)
                throw std::length_error("replication key exceeds 256 bytes");
            const bool is_del = m.is_delete();
            if (!is_del && m.value.size() > detail::max_value_bytes)
                throw std::length_error("replication value exceeds 8192 bytes");
            payload_hint += 16 + m.key.size() + (is_del ? 0 : m.value.size());
        }

        std::string out;
        out.reserve(payload_hint);
        out.append(magic.data(), magic.size());
        detail::append_u8(out, static_cast<uint8_t>(tier));
        detail::append_u32(out, partition_id);
        detail::append_u64(out, epoch);
        detail::append_u64(out, lsn);
        detail::append_u32(out, static_cast<uint32_t>(mutations.size()));

        for (const auto& m : mutations) {
            const bool is_del = m.is_delete();
            const uint8_t wire_op = static_cast<uint8_t>(is_del ? ReplOp::del : ReplOp::set);
            const uint8_t flags = is_del ? 1u : 0u;
            const uint16_t klen = static_cast<uint16_t>(m.key.size());
            const uint32_t vlen = is_del ? 0u : static_cast<uint32_t>(m.value.size());
            const uint64_t exp = is_del ? 0ULL : m.expires;

            detail::append_u8(out, wire_op);
            detail::append_u8(out, flags);
            detail::append_u16(out, klen);
            detail::append_u32(out, vlen);
            detail::append_u64(out, exp);
            out.append(m.key);
            if (!is_del)
                out.append(m.value);
        }

        detail::seal_trailer(out);
        return out;
    }

    static ReplBatch decode(View data) {
        if (data.size() < min_encoded_bytes)
            throw std::runtime_error("truncated ReplBatch frame");
        if (!data.starts_with(magic))
            throw std::runtime_error("invalid ReplBatch magic");

        detail::verify_and_strip_trailer(data);
        data.remove_prefix(magic.size());

        const uint8_t raw_tier = detail::take_u8(data);
        if (raw_tier > static_cast<uint8_t>(ReplTier::async))
            throw std::runtime_error("invalid ReplBatch tier");

        ReplBatch out;
        out.tier = static_cast<ReplTier>(raw_tier);
        out.partition_id = detail::take_u32(data);
        out.epoch = detail::take_u64(data);
        out.lsn = detail::take_u64(data);
        const uint32_t count = detail::take_u32(data);

        if (count > max_mutations || data.size() < static_cast<size_t>(count) * 16ULL)
            throw std::runtime_error("corrupt ReplBatch mutation count");

        out.mutations.reserve(count);
        for (uint32_t i = 0; i < count; ++i) {
            const uint8_t raw_op = detail::take_u8(data);
            const uint8_t flags = detail::take_u8(data);
            const uint16_t klen = detail::take_u16(data);
            const uint32_t vlen = detail::take_u32(data);
            const uint64_t exp = detail::take_u64(data);

            if (raw_op > static_cast<uint8_t>(ReplOp::del))
                throw std::runtime_error("invalid ReplMutation op");
            const bool is_del = (raw_op == static_cast<uint8_t>(ReplOp::del));
            if (flags != (is_del ? 1u : 0u))
                throw std::runtime_error("inconsistent ReplMutation flags");
            if (klen > detail::max_key_bytes || vlen > detail::max_value_bytes)
                throw std::runtime_error("ReplMutation length out of bounds");
            if (is_del && (vlen != 0 || exp != 0))
                throw std::runtime_error("delete mutation must have empty value and zero expiry");
            if (static_cast<size_t>(klen) + static_cast<size_t>(vlen) > data.size())
                throw std::runtime_error("truncated ReplMutation payload");

            std::string key(data.substr(0, klen));
            data.remove_prefix(klen);
            std::string value(data.substr(0, vlen));
            data.remove_prefix(vlen);
            out.mutations.push_back(
                ReplMutation{static_cast<ReplOp>(raw_op), std::move(key), std::move(value), exp, is_del});
        }

        if (!data.empty())
            throw std::runtime_error("trailing bytes in ReplBatch frame");
        return out;
    }

    static std::optional<ReplBatch> try_decode(View data) {
        try {
            return decode(data);
        } catch (const std::exception&) {
            return std::nullopt;
        }
    }
};

struct Ack {
    int node_id = 0;
    uint64_t epoch = 0;
    uint64_t lsn = 0;
    bool durable = false;
    uint32_t partition_id = 0;

    bool operator==(const Ack&) const = default;

    // Deterministic binary wire codec: [magic:7][durable:1][node_id:4][partition_id:4][epoch:8][lsn:8][crc32c:4][hash:8]
    static constexpr std::string_view magic = "TWRACK1";
    static constexpr size_t header_bytes = 32;
    static constexpr size_t trailer_bytes = 12;
    static constexpr size_t encoded_bytes = header_bytes + trailer_bytes;

    std::string encode() const {
        if (node_id <= 0)
            throw std::invalid_argument("Ack requires positive node_id");
        std::string out;
        out.reserve(encoded_bytes);
        out.append(magic.data(), magic.size());
        detail::append_u8(out, durable ? 1u : 0u);
        detail::append_u32(out, static_cast<uint32_t>(node_id));
        detail::append_u32(out, partition_id);
        detail::append_u64(out, epoch);
        detail::append_u64(out, lsn);
        detail::seal_trailer(out);
        return out;
    }

    static Ack decode(View data) {
        if (data.size() != encoded_bytes)
            throw std::runtime_error("invalid Ack frame length");
        if (!data.starts_with(magic))
            throw std::runtime_error("invalid Ack magic");
        detail::verify_and_strip_trailer(data);
        data.remove_prefix(magic.size());
        const uint8_t dur = detail::take_u8(data);
        if (dur > 1u)
            throw std::runtime_error("invalid Ack durable flag");
        const uint32_t nid = detail::take_u32(data);
        if (nid == 0 || nid > static_cast<uint32_t>(std::numeric_limits<int>::max()))
            throw std::runtime_error("invalid Ack node_id");
        Ack out;
        out.durable = (dur == 1u);
        out.node_id = static_cast<int>(nid);
        out.partition_id = detail::take_u32(data);
        out.epoch = detail::take_u64(data);
        out.lsn = detail::take_u64(data);
        if (!data.empty())
            throw std::runtime_error("trailing bytes in Ack frame");
        return out;
    }

    static std::optional<Ack> try_decode(View data) {
        try {
            return decode(data);
        } catch (const std::exception&) {
            return std::nullopt;
        }
    }
};

using ReplAck = Ack;

struct ApplyResult {
    ApplyStatus status = ApplyStatus::ok;
    std::optional<Ack> ack;
    std::string error;

    bool ok() const noexcept { return status == ApplyStatus::ok; }
};

struct ReadResult {
    bool ok = false;
    std::optional<Record> record;
    std::string error;
};

// Bounded circular in-memory tail buffer storing recent (epoch, lsn, encoded_batch) frames
// for O(missed) delta catchup without snapshots or full storage scans.
class ReplTailLog {
  public:
    struct Entry {
        uint64_t epoch = 0;
        uint64_t lsn = 0;
        std::string encoded;
    };

    struct Slice {
        TailStatus status = TailStatus::ok;
        uint64_t earliest_lsn = 0;
        uint64_t latest_lsn = 0;
        std::vector<std::string> frames;
    };

    explicit ReplTailLog(size_t max_entries = 1024, size_t max_bytes = 64ULL << 20)
        : max_entries_(max_entries), max_bytes_(max_bytes), ring_(max_entries) {}

    void append(uint64_t epoch, uint64_t lsn, std::string encoded) {
        if (epoch == 0 || lsn == 0)
            throw std::invalid_argument("tail log requires positive epoch and lsn");
        if (latest_epoch_ != 0 && epoch < latest_epoch_)
            throw std::logic_error("cannot append stale epoch to tail log");
        if (latest_lsn_ != 0 && lsn <= latest_lsn_)
            throw std::logic_error("tail log lsn must strictly advance");

        // Non-contiguous LSN jump invalidates any older retained prefix.
        if (count_ > 0 && lsn != latest_lsn_ + 1)
            clear_buffer();

        latest_epoch_ = epoch;
        latest_lsn_ = lsn;

        if (max_entries_ == 0 || encoded.size() > max_bytes_) {
            clear_buffer();
            return;
        }

        while (count_ == max_entries_ ||
               (count_ > 0 && total_bytes_ + encoded.size() > max_bytes_)) {
            evict_oldest();
        }

        const size_t slot = (head_ + count_) % max_entries_;
        total_bytes_ += encoded.size();
        ring_[slot] = Entry{epoch, lsn, std::move(encoded)};
        ++count_;
    }

    void reset(uint64_t epoch, uint64_t base_lsn) {
        clear_buffer();
        latest_epoch_ = epoch;
        latest_lsn_ = base_lsn;
    }

    Slice tail_since(uint64_t epoch, uint64_t after_lsn) const {
        if (epoch != 0 && latest_epoch_ != 0 && epoch > latest_epoch_)
            return {TailStatus::epoch_mismatch, earliest_lsn(), latest_lsn_, {}};

        if (after_lsn == latest_lsn_)
            return {TailStatus::ok, earliest_lsn(), latest_lsn_, {}};

        if (after_lsn > latest_lsn_ || count_ == 0)
            return {TailStatus::truncated, earliest_lsn(), latest_lsn_, {}};

        const uint64_t first = ring_[head_].lsn;
        if (after_lsn + 1 < first)
            return {TailStatus::truncated, first, latest_lsn_, {}};

        const size_t start_offset = static_cast<size_t>((after_lsn + 1) - first);
        if (start_offset >= count_)
            return {TailStatus::truncated, first, latest_lsn_, {}};

        Slice result;
        result.status = TailStatus::ok;
        result.earliest_lsn = first;
        result.latest_lsn = latest_lsn_;
        result.frames.reserve(count_ - start_offset);

        uint64_t expected_lsn = after_lsn + 1;
        for (size_t i = start_offset; i < count_; ++i) {
            const auto& entry = ring_[(head_ + i) % max_entries_];
            if (entry.lsn != expected_lsn || (epoch != 0 && entry.epoch < epoch))
                return {TailStatus::truncated, first, latest_lsn_, {}};
            result.frames.push_back(entry.encoded);
            ++expected_lsn;
        }
        return result;
    }

    size_t size() const noexcept { return count_; }
    bool empty() const noexcept { return count_ == 0; }
    size_t capacity_entries() const noexcept { return max_entries_; }
    size_t capacity_bytes() const noexcept { return max_bytes_; }
    size_t buffered_bytes() const noexcept { return total_bytes_; }
    uint64_t earliest_lsn() const noexcept { return count_ ? ring_[head_].lsn : 0; }
    uint64_t latest_lsn() const noexcept { return latest_lsn_; }
    uint64_t latest_epoch() const noexcept { return latest_epoch_; }

  private:
    void evict_oldest() {
        if (count_ == 0)
            return;
        total_bytes_ -= ring_[head_].encoded.size();
        ring_[head_] = Entry{};
        head_ = (head_ + 1) % max_entries_;
        --count_;
    }

    void clear_buffer() {
        for (size_t i = 0; i < count_; ++i)
            ring_[(head_ + i) % max_entries_] = Entry{};
        head_ = 0;
        count_ = 0;
        total_bytes_ = 0;
    }

    size_t max_entries_ = 0;
    size_t max_bytes_ = 0;
    std::vector<Entry> ring_;
    size_t head_ = 0;
    size_t count_ = 0;
    size_t total_bytes_ = 0;
    uint64_t latest_epoch_ = 0;
    uint64_t latest_lsn_ = 0;
};

// Tracks ISR replication acks and commit boundaries across durable, periodic, and async tiers.
class QuorumTracker {
  public:
    struct NodeProgress {
        uint64_t epoch = 0;
        uint64_t memory_lsn = 0;
        uint64_t durable_lsn = 0;
    };

    QuorumTracker(int primary_node, std::vector<int> isr_nodes) {
        set_isr(primary_node, std::move(isr_nodes));
    }

    void set_isr(int primary_node, std::vector<int> isr_nodes) {
        if (primary_node <= 0)
            throw std::invalid_argument("invalid primary node id");
        if (std::find(isr_nodes.begin(), isr_nodes.end(), primary_node) == isr_nodes.end())
            isr_nodes.push_back(primary_node);
        std::sort(isr_nodes.begin(), isr_nodes.end());
        isr_nodes.erase(std::unique(isr_nodes.begin(), isr_nodes.end()), isr_nodes.end());
        for (int id : isr_nodes) {
            if (id <= 0)
                throw std::invalid_argument("invalid ISR node id");
        }
        primary_node_ = primary_node;
        isr_ = std::move(isr_nodes);
        for (int id : isr_)
            (void)progress_[id];
        for (auto it = async_pending_.begin(); it != async_pending_.end();) {
            if (it->first == primary_node_ || !is_in_isr(it->first))
                it = async_pending_.erase(it);
            else
                ++it;
        }
        recompute_committed();
    }

    size_t isr_size() const noexcept { return isr_.size(); }
    // PacificA / Kafka ISR invariant: every member of the current ISR must acknowledge
    // before a durable/periodic write commits, so any surviving ISR member promoted by
    // Group 0 failover is mathematically guaranteed to hold all acknowledged writes.
    size_t quorum_size() const noexcept { return isr_.size(); }
    int primary_node() const noexcept { return primary_node_; }
    const std::vector<int>& isr() const noexcept { return isr_; }
    uint64_t current_epoch() const noexcept { return current_epoch_; }
    uint64_t committed_lsn() const noexcept { return committed_lsn_; }

    bool is_in_isr(int node_id) const {
        return std::binary_search(isr_.begin(), isr_.end(), node_id);
    }

    // Records the primary's local apply for (epoch, lsn, tier) and returns whether
    // the batch is already committed (always true for ReplTier::async).
    bool record_primary(uint64_t epoch, uint64_t lsn, ReplTier tier, bool durable) {
        if (epoch == 0 || lsn == 0)
            throw std::invalid_argument("invalid primary epoch/lsn");
        if (epoch < current_epoch_)
            return false;
        if (epoch > current_epoch_)
            advance_epoch(epoch);

        auto& p = progress_[primary_node_];
        if (p.epoch != epoch) {
            p.epoch = epoch;
            p.memory_lsn = 0;
            p.durable_lsn = 0;
        }
        p.memory_lsn = std::max(p.memory_lsn, lsn);
        if (durable)
            p.durable_lsn = std::max(p.durable_lsn, lsn);

        if (tier == ReplTier::async) {
            for (int id : isr_) {
                if (id != primary_node_)
                    async_pending_[id].push_back(lsn);
            }
        }

        const bool committed = is_committed(epoch, lsn, tier);
        pending_.push_back(Pending{epoch, lsn, tier, committed});
        recompute_committed();
        return committed;
    }

    // Records a replica's Ack. Returns true if the ack was accepted (in ISR and non-stale epoch).
    bool record_ack(const Ack& ack) {
        if (ack.epoch == 0 || ack.lsn == 0 || !is_in_isr(ack.node_id))
            return false;
        if (ack.epoch < current_epoch_)
            return false;
        if (ack.epoch > current_epoch_)
            advance_epoch(ack.epoch);

        auto& p = progress_[ack.node_id];
        if (p.epoch != ack.epoch) {
            p.epoch = ack.epoch;
            p.memory_lsn = 0;
            p.durable_lsn = 0;
        }
        p.memory_lsn = std::max(p.memory_lsn, ack.lsn);
        if (ack.durable)
            p.durable_lsn = std::max(p.durable_lsn, ack.lsn);

        auto it = async_pending_.find(ack.node_id);
        if (it != async_pending_.end()) {
            while (!it->second.empty() && it->second.front() <= p.memory_lsn)
                it->second.pop_front();
        }

        recompute_committed();
        return true;
    }

    bool is_committed(uint64_t epoch, uint64_t lsn, ReplTier tier) const {
        if (epoch == 0 || lsn == 0 || epoch != current_epoch_)
            return false;

        auto pit = progress_.find(primary_node_);
        if (pit == progress_.end() || pit->second.epoch != epoch)
            return false;
        if (tier == ReplTier::durable) {
            if (pit->second.durable_lsn < lsn)
                return false;
        } else {
            if (pit->second.memory_lsn < lsn)
                return false;
        }

        if (tier == ReplTier::async)
            return true;

        size_t acks = 0;
        for (int id : isr_) {
            auto it = progress_.find(id);
            if (it == progress_.end() || it->second.epoch != epoch)
                continue;
            const uint64_t node_lsn =
                (tier == ReplTier::durable) ? it->second.durable_lsn : it->second.memory_lsn;
            if (node_lsn >= lsn)
                ++acks;
        }
        return acks >= quorum_size();
    }

    uint64_t durable_quorum_lsn() const { return nth_highest_lsn(true); }
    uint64_t memory_quorum_lsn() const { return nth_highest_lsn(false); }

    NodeProgress node_progress(int node_id) const {
        auto it = progress_.find(node_id);
        return it == progress_.end() ? NodeProgress{} : it->second;
    }

    size_t async_pending_for(int node_id) const {
        auto it = async_pending_.find(node_id);
        return it == async_pending_.end() ? 0 : it->second.size();
    }

    size_t total_async_pending() const {
        size_t total = 0;
        for (const auto& [id, q] : async_pending_)
            total += q.size();
        return total;
    }

  private:
    struct Pending {
        uint64_t epoch = 0;
        uint64_t lsn = 0;
        ReplTier tier = ReplTier::durable;
        bool committed = false;
    };

    void advance_epoch(uint64_t new_epoch) {
        current_epoch_ = new_epoch;
        pending_.clear();
        async_pending_.clear();
        for (auto& [id, p] : progress_) {
            p.epoch = new_epoch;
            p.memory_lsn = 0;
            p.durable_lsn = 0;
        }
    }

    void recompute_committed() {
        for (auto& entry : pending_) {
            if (!entry.committed && is_committed(entry.epoch, entry.lsn, entry.tier))
                entry.committed = true;
        }
        while (!pending_.empty() && pending_.front().committed) {
            committed_lsn_ = std::max(committed_lsn_, pending_.front().lsn);
            pending_.pop_front();
        }
    }

    uint64_t nth_highest_lsn(bool durable_only) const {
        if (current_epoch_ == 0 || isr_.empty())
            return 0;
        std::vector<uint64_t> lsns;
        lsns.reserve(isr_.size());
        for (int id : isr_) {
            auto it = progress_.find(id);
            if (it == progress_.end() || it->second.epoch != current_epoch_) {
                lsns.push_back(0);
            } else {
                lsns.push_back(durable_only ? it->second.durable_lsn : it->second.memory_lsn);
            }
        }
        std::sort(lsns.begin(), lsns.end(), std::greater<uint64_t>{});
        return lsns[quorum_size() - 1];
    }

    int primary_node_ = 0;
    std::vector<int> isr_;
    uint64_t current_epoch_ = 0;
    uint64_t committed_lsn_ = 0;
    std::unordered_map<int, NodeProgress> progress_;
    std::unordered_map<int, std::deque<uint64_t>> async_pending_;
    std::deque<Pending> pending_;
};

// Checksummed chunk for snapshot-free live-record partition streaming (long outage / rebalance).
struct LivePartitionChunk {
    static constexpr std::string_view magic = "TWRLIVE1";
    static constexpr size_t header_bytes = 33;
    static constexpr size_t trailer_bytes = 12;
    static constexpr size_t min_encoded_bytes = header_bytes + trailer_bytes;
    static constexpr uint32_t max_records = 262144;

    uint32_t partition_id = 0;
    uint64_t epoch = 0;
    uint64_t base_lsn = 0;
    uint32_t chunk_index = 0;
    bool final_chunk = false;
    std::vector<Record> records;

    std::string encode() const {
        if (records.size() > max_records)
            throw std::length_error("live partition chunk exceeds max_records");
        size_t hint = header_bytes + trailer_bytes;
        for (const auto& r : records) {
            if (r.deleted)
                throw std::invalid_argument("live partition chunk cannot carry tombstones");
            if (r.key.size() > detail::max_key_bytes || r.value.size() > detail::max_value_bytes)
                throw std::length_error("live partition record exceeds key/value limit");
            hint += 14 + r.key.size() + r.value.size();
        }

        std::string out;
        out.reserve(hint);
        out.append(magic.data(), magic.size());
        detail::append_u32(out, partition_id);
        detail::append_u64(out, epoch);
        detail::append_u64(out, base_lsn);
        detail::append_u32(out, chunk_index);
        detail::append_u8(out, final_chunk ? 1u : 0u);
        detail::append_u32(out, static_cast<uint32_t>(records.size()));

        for (const auto& r : records) {
            detail::append_u64(out, r.expires);
            detail::append_u16(out, static_cast<uint16_t>(r.key.size()));
            detail::append_u32(out, static_cast<uint32_t>(r.value.size()));
            out.append(r.key);
            out.append(r.value);
        }

        detail::seal_trailer(out);
        return out;
    }

    static LivePartitionChunk decode(View data) {
        if (data.size() < min_encoded_bytes)
            throw std::runtime_error("truncated LivePartitionChunk");
        if (!data.starts_with(magic))
            throw std::runtime_error("invalid LivePartitionChunk magic");

        detail::verify_and_strip_trailer(data);
        data.remove_prefix(magic.size());

        LivePartitionChunk out;
        out.partition_id = detail::take_u32(data);
        out.epoch = detail::take_u64(data);
        out.base_lsn = detail::take_u64(data);
        out.chunk_index = detail::take_u32(data);
        const uint8_t fin = detail::take_u8(data);
        if (fin > 1u)
            throw std::runtime_error("invalid LivePartitionChunk final flag");
        out.final_chunk = (fin == 1u);
        const uint32_t count = detail::take_u32(data);
        if (count > max_records || data.size() < static_cast<size_t>(count) * 14ULL)
            throw std::runtime_error("corrupt LivePartitionChunk record count");

        out.records.reserve(count);
        for (uint32_t i = 0; i < count; ++i) {
            const uint64_t exp = detail::take_u64(data);
            const uint16_t klen = detail::take_u16(data);
            const uint32_t vlen = detail::take_u32(data);
            if (klen > detail::max_key_bytes || vlen > detail::max_value_bytes ||
                static_cast<size_t>(klen) + static_cast<size_t>(vlen) > data.size())
                throw std::runtime_error("corrupt record in LivePartitionChunk");
            std::string key(data.substr(0, klen));
            data.remove_prefix(klen);
            std::string val(data.substr(0, vlen));
            data.remove_prefix(vlen);
            out.records.push_back(Record{std::move(key), std::move(val), exp, false});
        }
        if (!data.empty())
            throw std::runtime_error("trailing bytes in LivePartitionChunk");
        return out;
    }
};

struct LivePartitionStream {
    uint32_t partition_id = 0;
    uint64_t epoch = 0;
    uint64_t base_lsn = 0;
    uint64_t total_records = 0;
    std::vector<std::string> encoded_chunks;
};

struct LiveExportCursor {
    uint32_t partition_id = 0;
    uint64_t epoch = 0;
    uint64_t base_lsn = 0;
    uint32_t next_chunk_index = 0;
    uint64_t total_records = 0;
    bool finished = false;
    bool invalidated = false;
    Engine::LiveScanCursor engine_cursor;
};

struct LiveExportChunkResult {
    bool ok = true;
    bool has_chunk = false;
    bool final_chunk = false;
    uint32_t chunk_index = 0;
    uint64_t record_count = 0;
    std::string encoded_chunk;
};

struct CatchupResult {
    TailStatus tail_status = TailStatus::ok;
    size_t frames_replayed = 0;
    uint64_t synced_lsn = 0;
    std::optional<Ack> last_ack;
    std::string error;

    bool ok() const noexcept { return tail_status == TailStatus::ok && error.empty(); }
};

struct ImportResult {
    ApplyStatus status = ApplyStatus::ok;
    uint64_t imported_records = 0;
    uint64_t removed_stale_keys = 0;
    uint64_t synced_lsn = 0;
    std::optional<Ack> ack;
    std::string error;

    bool ok() const noexcept { return status == ApplyStatus::ok; }
};

class PartitionReplica;

// Exports all live, non-expired committed records from a TowerDB Engine via Engine::visit_committed.
inline LivePartitionStream export_live_partition(Engine& engine, uint32_t partition_id,
                                                 uint64_t epoch, uint64_t now_ms,
                                                 uint64_t base_lsn = 0,
                                                 size_t max_records_per_chunk = 1024) {
    if (epoch == 0)
        throw std::invalid_argument("export_live_partition requires positive epoch");
    if (max_records_per_chunk == 0 || max_records_per_chunk > LivePartitionChunk::max_records)
        throw std::invalid_argument("invalid max_records_per_chunk");

    // Ensure Engine is idle and committed so visit_committed() sees every live mutation.
    while (engine.copying())
        engine.maintain(now_ms, 64);
    engine.commit();

    LivePartitionStream stream;
    stream.partition_id = partition_id;
    stream.epoch = epoch;
    stream.base_lsn = base_lsn;

    LivePartitionChunk current;
    current.partition_id = partition_id;
    current.epoch = epoch;
    current.base_lsn = base_lsn;
    current.chunk_index = 0;
    current.final_chunk = false;

    engine.visit_committed([&](const Record& r) {
        if (r.deleted || (r.expires && r.expires <= now_ms))
            return;
        if (current.records.size() == max_records_per_chunk) {
            stream.encoded_chunks.push_back(current.encode());
            current.records.clear();
            ++current.chunk_index;
        }
        current.records.push_back(r);
        ++stream.total_records;
    });

    current.final_chunk = true;
    stream.encoded_chunks.push_back(current.encode());
    return stream;
}

class PartitionReplica {
  public:
    struct Stats {
        uint64_t batches_proposed = 0;
        uint64_t batches_applied = 0;
        uint64_t stale_epoch_rejections = 0;
        uint64_t step_downs = 0;
        uint64_t delta_catchups = 0;
        uint64_t live_exports = 0;
        uint64_t live_imports = 0;
        uint64_t lease_reads = 0;
        uint64_t lease_read_rejections = 0;
        uint64_t periodic_flushes = 0;
    };

    PartitionReplica(int node_id, uint32_t partition_id, Engine& db,
                     ReplicaRole role = ReplicaRole::backup, uint64_t initial_epoch = 1,
                     uint64_t lease_duration_ms = 250, size_t tail_entries = 1024,
                     size_t tail_bytes = 64ULL << 20)
        : node_id_(node_id), partition_id_(partition_id), db_(db), role_(role),
          current_epoch_(initial_epoch), lease_(lease_duration_ms),
          tail_log_(tail_entries, tail_bytes) {
        if (node_id <= 0)
            throw std::invalid_argument("replica node_id must be positive");
        if (initial_epoch == 0)
            throw std::invalid_argument("initial_epoch must be positive");
    }

    int node_id() const noexcept { return node_id_; }
    uint32_t partition_id() const noexcept { return partition_id_; }
    void set_partition_id(uint32_t pid) noexcept { partition_id_ = pid; }
    Engine& engine() noexcept { return db_; }
    const Engine& engine() const noexcept { return db_; }
    ReplicaRole role() const noexcept { return role_; }
    uint64_t current_epoch() const noexcept { return current_epoch_; }
    uint64_t last_lsn() const noexcept { return last_lsn_; }
    uint64_t durable_lsn() const noexcept { return durable_lsn_; }
    const tower::cluster::LeaderLease& lease() const noexcept { return lease_; }
    const ReplTailLog& tail_log() const noexcept { return tail_log_; }
    const Stats& stats() const noexcept { return stats_; }

    bool lease_active(uint64_t now_ms) const noexcept {
        return lease_.active(current_epoch_, role_ == ReplicaRole::primary, now_ms);
    }

    void promote_primary(uint64_t new_epoch, uint64_t now_ms) {
        if (new_epoch == 0 || new_epoch < current_epoch_)
            throw std::invalid_argument("cannot promote replica to stale epoch");
        current_epoch_ = new_epoch;
        role_ = ReplicaRole::primary;
        lease_.renew(current_epoch_, now_ms);
    }

    void renew_lease(uint64_t now_ms) {
        if (role_ != ReplicaRole::primary || current_epoch_ == 0)
            throw std::logic_error("cannot renew lease on non-primary replica");
        lease_.renew(current_epoch_, now_ms);
    }

    void revoke_lease() noexcept { lease_.revoke(); }

    void step_down(uint64_t new_epoch) {
        if (new_epoch > current_epoch_)
            current_epoch_ = new_epoch;
        if (role_ == ReplicaRole::primary)
            ++stats_.step_downs;
        role_ = ReplicaRole::backup;
        lease_.revoke();
    }

    // Primary write path: assigns (current_epoch, ++last_lsn), applies directly to primary's
    // circular-log Engine (zero separate data-path WAL), commits immediately for durable tier,
    // appends to ReplTailLog, and returns the ReplBatch for backups.
    ReplBatch propose_batch(std::vector<ReplMutation> mutations, ReplTier tier, uint64_t now_ms) {
        if (role_ != ReplicaRole::primary)
            throw std::logic_error("propose_batch requires primary role");
        if (lease_.lease_ms > 0 && !lease_active(now_ms))
            throw std::runtime_error("primary leader lease expired");
        if (mutations.empty())
            throw std::invalid_argument("cannot propose empty replication batch");

        std::vector<Record> records;
        records.reserve(mutations.size());
        for (const auto& m : mutations)
            records.push_back(m.to_record());

        ReplBatch batch;
        batch.partition_id = partition_id_;
        batch.epoch = current_epoch_;
        batch.lsn = last_lsn_ + 1;
        batch.tier = tier;
        batch.mutations = std::move(mutations);

        // Validate wire constraints and pre-encode before mutating Engine so errors leave state clean.
        std::string encoded = batch.encode();

        db_.batch(std::move(records));
        if (tier == ReplTier::durable)
            db_.commit();

        last_lsn_ = batch.lsn;
        if (tier == ReplTier::durable)
            durable_lsn_ = batch.lsn;

        tail_log_.append(batch.epoch, batch.lsn, encoded);
        if (tier == ReplTier::async)
            async_outbox_.push_back(std::move(encoded));
        ++stats_.batches_proposed;
        return batch;
    }

    // Records a batch already staged/applied directly in db_ by an owning reactor
    // (1x storage write amplification: does not re-apply to db_ or force db_.commit()).
    // Validates primary role, active lease (when configured), non-empty mutations,
    // and wire encoding before advancing last_lsn_ and appending to tail_log_.
    std::pair<ReplBatch, std::string> record_staged_batch(std::vector<ReplMutation> mutations,
                                                          ReplTier tier, uint64_t now_ms,
                                                          bool local_durable = false) {
        if (role_ != ReplicaRole::primary)
            throw std::logic_error("record_staged_batch requires primary role");
        if (lease_.lease_ms > 0 && !lease_active(now_ms))
            throw std::runtime_error("primary leader lease expired");
        if (mutations.empty())
            throw std::invalid_argument("cannot record empty replication batch");

        ReplBatch batch;
        batch.partition_id = partition_id_;
        batch.epoch = current_epoch_;
        batch.lsn = last_lsn_ + 1;
        batch.tier = tier;
        batch.mutations = std::move(mutations);

        std::string encoded = batch.encode();
        last_lsn_ = batch.lsn;
        if (local_durable)
            durable_lsn_ = std::max(durable_lsn_, batch.lsn);
        tail_log_.append(batch.epoch, batch.lsn, encoded);
        ++stats_.batches_proposed;
        return {std::move(batch), std::move(encoded)};
    }

    // Advances primary's durable_lsn_ once an asynchronous local Engine publication completes.
    void note_local_durable(uint64_t epoch, uint64_t lsn) noexcept {
        if (epoch == current_epoch_ && lsn > durable_lsn_ && lsn <= last_lsn_)
            durable_lsn_ = lsn;
    }

    void note_lease_read() noexcept { ++stats_.lease_reads; }
    void note_lease_read_rejection() noexcept { ++stats_.lease_read_rejections; }

    Ack primary_ack(const ReplBatch& batch) const noexcept {
        return Ack{node_id_, batch.epoch, batch.lsn, batch.tier == ReplTier::durable, partition_id_};
    }

    // Periodic durability flush for periodic/async writes. Returns an updated durable Ack.
    Ack flush_periodic() {
        db_.commit();
        durable_lsn_ = last_lsn_;
        ++stats_.periodic_flushes;
        return Ack{node_id_, current_epoch_, durable_lsn_, true, partition_id_};
    }

    // Backup apply path (wire frame overload): verifies CRC32C + hash checksum, epoch fencing,
    // and sequential LSN before applying directly to the backup's Engine.
    ApplyResult apply_batch(View encoded_frame, uint64_t now_ms, bool defer_commit = false) {
        auto decoded = ReplBatch::try_decode(encoded_frame);
        if (!decoded)
            return {ApplyStatus::corrupt_batch, std::nullopt, "corrupt or truncated ReplBatch"};
        return apply_decoded(*decoded, std::string(encoded_frame), now_ms, defer_commit);
    }

    // Commits any deferred durable backup batches in one fsync/fdatasync and returns a
    // cumulative durable Ack for the latest applied LSN.
    Ack flush_deferred_durable() {
        if (last_lsn_ > durable_lsn_) {
            db_.commit();
            durable_lsn_ = last_lsn_;
        }
        return Ack{node_id_, current_epoch_, durable_lsn_, true, partition_id_};
    }

    ApplyResult apply_batch(const ReplBatch& batch, uint64_t now_ms) {
        std::string encoded;
        try {
            encoded = batch.encode();
        } catch (const std::exception& e) {
            return {ApplyStatus::corrupt_batch, std::nullopt, e.what()};
        }
        return apply_decoded(batch, std::move(encoded), now_ms);
    }

    ApplyResult apply_backup(View encoded_frame, uint64_t now_ms) {
        return apply_batch(encoded_frame, now_ms);
    }

    ApplyResult apply_backup(const ReplBatch& batch, uint64_t now_ms) {
        return apply_batch(batch, now_ms);
    }

    // Local linearizable read path: served directly from Engine with 0 network hops when
    // primary holds an active monotonic LeaderLease; rejected if lease expired or stepped down.
    ReadResult local_get(View key, uint64_t now_ms) {
        if (role_ != ReplicaRole::primary) {
            ++stats_.lease_read_rejections;
            return {false, std::nullopt, "replica is not primary"};
        }
        if (!lease_active(now_ms)) {
            ++stats_.lease_read_rejections;
            return {false, std::nullopt, "leader lease expired"};
        }
        ++stats_.lease_reads;
        return {true, db_.get(key, now_ms), {}};
    }

    // Short-outage log-tail delta catchup: replays only missing frames from ReplTailLog (0 full scans).
    CatchupResult catchup_delta(PartitionReplica& backup, uint64_t after_lsn, uint64_t now_ms) {
        auto slice = tail_log_.tail_since(current_epoch_, after_lsn);
        if (slice.status != TailStatus::ok) {
            return {slice.status, 0, backup.last_lsn(), std::nullopt,
                    slice.status == TailStatus::truncated
                        ? "tail truncated; live partition stream required"
                        : "tail epoch mismatch"};
        }

        size_t replayed = 0;
        std::optional<Ack> last_ack;
        for (const auto& frame : slice.frames) {
            auto res = backup.apply_backup(View(frame), now_ms);
            if (!res.ok())
                return {TailStatus::ok, replayed, backup.last_lsn(), last_ack, res.error};
            ++replayed;
            last_ack = res.ack;
        }
        ++stats_.delta_catchups;
        return {TailStatus::ok, replayed, backup.last_lsn(), last_ack, {}};
    }

    CatchupResult catchup_delta(PartitionReplica& backup, uint64_t now_ms) {
        return catchup_delta(backup, backup.last_lsn(), now_ms);
    }

    // Exports live, non-expired records from this replica's Engine at (current_epoch_, last_lsn_).
    LivePartitionStream export_live_partition(uint64_t now_ms,
                                              size_t max_records_per_chunk = 1024) {
        auto stream = tower::repl::export_live_partition(db_, partition_id_, current_epoch_, now_ms,
                                                         last_lsn_, max_records_per_chunk);
        durable_lsn_ = last_lsn_;
        ++stats_.live_exports;
        return stream;
    }

    // Non-blocking, O(1)-RAM incremental live partition export cursor.
    LiveExportCursor begin_live_export(uint64_t now_ms = 0) {
        if (current_epoch_ == 0)
            throw std::invalid_argument("begin_live_export requires positive epoch");
        while (db_.copying())
            db_.maintain(now_ms, 64);
        db_.commit();
        durable_lsn_ = last_lsn_;

        LiveExportCursor cursor;
        cursor.partition_id = partition_id_;
        cursor.epoch = current_epoch_;
        cursor.base_lsn = last_lsn_;
        cursor.engine_cursor = db_.begin_live_scan();
        ++stats_.live_exports;
        return cursor;
    }

    LiveExportChunkResult next_live_chunk(LiveExportCursor& cursor, uint64_t now_ms,
                                          size_t max_records = 1024,
                                          size_t max_bytes = 256ULL * 1024) {
        if (max_records == 0 || max_records > LivePartitionChunk::max_records)
            throw std::invalid_argument("invalid max_records");
        if (cursor.invalidated)
            return {false, false, false, cursor.next_chunk_index, 0, {}};
        if (cursor.finished)
            return {true, false, true, cursor.next_chunk_index, 0, {}};

        LivePartitionChunk chunk;
        chunk.partition_id = cursor.partition_id;
        chunk.epoch = cursor.epoch;
        chunk.base_lsn = cursor.base_lsn;
        chunk.chunk_index = cursor.next_chunk_index;

        if (!db_.next_live_scan(cursor.engine_cursor, chunk.records, max_records, max_bytes,
                                now_ms)) {
            cursor.invalidated = true;
            return {false, false, false, cursor.next_chunk_index, 0, {}};
        }

        chunk.final_chunk = cursor.engine_cursor.done;
        cursor.total_records += chunk.records.size();
        ++cursor.next_chunk_index;
        if (chunk.final_chunk)
            cursor.finished = true;

        LiveExportChunkResult res;
        res.ok = true;
        res.has_chunk = true;
        res.final_chunk = chunk.final_chunk;
        res.chunk_index = chunk.chunk_index;
        res.record_count = chunk.records.size();
        res.encoded_chunk = chunk.encode();
        return res;
    }

    // Async delivery outbox inspection and drain helpers.
    size_t async_outbox_size() const noexcept { return async_outbox_.size(); }
    const std::deque<std::string>& async_outbox() const noexcept { return async_outbox_; }

    std::optional<std::string> pop_async_frame() {
        if (async_outbox_.empty())
            return std::nullopt;
        auto frame = std::move(async_outbox_.front());
        async_outbox_.pop_front();
        return frame;
    }

    void note_stale_epoch_rejection() noexcept { ++stats_.stale_epoch_rejections; }

    // Internal watermark install used by import_live_partition().
    void install_imported_state(uint64_t epoch, uint64_t base_lsn) {
        current_epoch_ = epoch;
        role_ = ReplicaRole::backup;
        lease_.revoke();
        last_lsn_ = base_lsn;
        durable_lsn_ = base_lsn;
        tail_log_.reset(epoch, base_lsn);
        async_outbox_.clear();
        ++stats_.live_imports;
    }

  private:
    ApplyResult apply_decoded(const ReplBatch& batch, std::string encoded, uint64_t /*now_ms*/,
                              bool defer_commit = false) {
        if (batch.partition_id != partition_id_)
            return {ApplyStatus::wrong_partition, std::nullopt, "partition_id mismatch"};
        if (batch.mutations.empty())
            return {ApplyStatus::empty_batch, std::nullopt, "empty replication batch"};

        // Epoch fencing: reject lower epoch; step down stale primary and advance on higher epoch.
        if (batch.epoch == 0 || batch.epoch < current_epoch_) {
            ++stats_.stale_epoch_rejections;
            return {ApplyStatus::stale_epoch, std::nullopt, "stale epoch rejected"};
        }
        if (batch.epoch > current_epoch_) {
            step_down(batch.epoch);
        } else if (role_ == ReplicaRole::primary) {
            return {ApplyStatus::role_violation, std::nullopt,
                    "primary cannot apply peer batch at its own epoch"};
        }

        if (batch.lsn != last_lsn_ + 1) {
            return {ApplyStatus::out_of_order_lsn, std::nullopt,
                    "out-of-order lsn: expected " + std::to_string(last_lsn_ + 1) + ", got " +
                        std::to_string(batch.lsn)};
        }

        std::vector<Record> records;
        records.reserve(batch.mutations.size());
        for (const auto& m : batch.mutations)
            records.push_back(m.to_record());

        db_.batch(std::move(records));
        const bool is_durable = (batch.tier == ReplTier::durable);
        if (is_durable && !defer_commit)
            db_.commit();

        last_lsn_ = batch.lsn;
        if (is_durable && !defer_commit)
            durable_lsn_ = batch.lsn;

        tail_log_.append(batch.epoch, batch.lsn, std::move(encoded));
        ++stats_.batches_applied;

        return {ApplyStatus::ok,
                Ack{node_id_, batch.epoch, batch.lsn, is_durable && !defer_commit, partition_id_},
                {}};
    }

    int node_id_ = 0;
    uint32_t partition_id_ = 0;
    Engine& db_;
    ReplicaRole role_ = ReplicaRole::backup;
    uint64_t current_epoch_ = 1;
    uint64_t last_lsn_ = 0;
    uint64_t durable_lsn_ = 0;
    tower::cluster::LeaderLease lease_;
    ReplTailLog tail_log_;
    std::deque<std::string> async_outbox_;
    Stats stats_{};
};

// Imports a checksummed LivePartitionStream into a backup replica, removing any stale zombie
// keys that were deleted during a long outage, and setting the replica's durable watermark to
// (epoch, stream.base_lsn) so subsequent concurrent writes can be replayed via catchup_delta().
inline ImportResult import_live_partition(PartitionReplica& backup, const LivePartitionStream& stream,
                                          uint64_t epoch, uint64_t now_ms) {
    if (stream.partition_id != backup.partition_id())
        return {ApplyStatus::wrong_partition, 0, 0, backup.last_lsn(), std::nullopt,
                "stream partition_id mismatch"};
    if (epoch == 0 || epoch != stream.epoch)
        return {ApplyStatus::corrupt_batch, 0, 0, backup.last_lsn(), std::nullopt,
                "stream epoch mismatch"};
    if (epoch < backup.current_epoch()) {
        backup.note_stale_epoch_rejection();
        return {ApplyStatus::stale_epoch, 0, 0, backup.last_lsn(), std::nullopt,
                "stale epoch for live partition import"};
    }
    if (stream.encoded_chunks.empty())
        return {ApplyStatus::corrupt_batch, 0, 0, backup.last_lsn(), std::nullopt,
                "empty live partition stream"};

    // Validate and decode all chunks before mutating backup's Engine.
    std::vector<Record> imported;
    imported.reserve(static_cast<size_t>(std::min<uint64_t>(stream.total_records, 1000000ULL)));
    std::unordered_set<std::string> imported_keys;

    for (size_t i = 0; i < stream.encoded_chunks.size(); ++i) {
        LivePartitionChunk chunk;
        try {
            chunk = LivePartitionChunk::decode(stream.encoded_chunks[i]);
        } catch (const std::exception& e) {
            return {ApplyStatus::corrupt_batch, 0, 0, backup.last_lsn(), std::nullopt, e.what()};
        }
        const bool expect_final = (i + 1 == stream.encoded_chunks.size());
        if (chunk.partition_id != stream.partition_id || chunk.epoch != epoch ||
            chunk.base_lsn != stream.base_lsn || chunk.chunk_index != static_cast<uint32_t>(i) ||
            chunk.final_chunk != expect_final) {
            return {ApplyStatus::corrupt_batch, 0, 0, backup.last_lsn(), std::nullopt,
                    "live partition chunk metadata mismatch"};
        }
        for (auto& r : chunk.records) {
            if (r.expires && r.expires <= now_ms)
                continue;
            imported_keys.insert(r.key);
            imported.push_back(std::move(r));
        }
    }

    // Step down if backup was previously primary or at an older epoch.
    if (epoch > backup.current_epoch() || backup.role() == ReplicaRole::primary)
        backup.step_down(epoch);

    Engine& db = backup.engine();
    while (db.copying())
        db.maintain(now_ms, 64);
    db.commit();

    // Tombstone any stale keys present on backup that do not exist in the imported live state.
    std::vector<Record> stale_deletes;
    db.visit_committed([&](const Record& existing) {
        if (!existing.deleted && imported_keys.find(existing.key) == imported_keys.end())
            stale_deletes.push_back(Record{existing.key, {}, 0, true});
    });

    constexpr size_t apply_chunk = 32;
    auto clean_if_needed = [&]() {
        if (db.needs_cleaning()) {
            db.checkpoint();
            while (db.copying())
                db.maintain(now_ms, 64);
        }
    };
    auto apply_in_chunks = [&](std::vector<Record>& batch_src) {
        size_t pos = 0;
        while (pos < batch_src.size()) {
            clean_if_needed();
            const size_t n = std::min(apply_chunk, batch_src.size() - pos);
            std::vector<Record> slice;
            slice.reserve(n);
            for (size_t j = 0; j < n; ++j)
                slice.push_back(std::move(batch_src[pos + j]));
            pos += n;

            db.batch(std::move(slice));
            db.commit();
            clean_if_needed();
        }
    };

    const uint64_t removed_count = stale_deletes.size();
    apply_in_chunks(stale_deletes);
    const uint64_t imported_count = imported.size();
    apply_in_chunks(imported);
    db.commit();

    backup.install_imported_state(epoch, stream.base_lsn);
    return {ApplyStatus::ok,
            imported_count,
            removed_count,
            stream.base_lsn,
            Ack{backup.node_id(), epoch, stream.base_lsn, true, backup.partition_id()},
            {}};
}

} // namespace tower::repl
