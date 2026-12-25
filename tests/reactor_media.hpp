// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "reactor.hpp"
#include <cstring>
#include <source_location>

namespace tower::testing {
inline void require(bool ok, std::source_location loc = std::source_location::current()) {
    if (!ok)
        throw std::runtime_error(std::string(loc.file_name()) + ":" + std::to_string(loc.line()) +
                                 " reactor assertion");
}

struct Fault {};
// Up to eight foreground reads plus a checkpoint window. Poll normally releases the newest.
// Synchronous writes or barriers while any slot is occupied are test failures.
struct Media final : Device, AsyncReader, AsyncCommit {
    std::string bytes;
    std::array<std::string, 8 + AsyncReader::copy_slots> data;
    std::array<uint64_t, 8 + AsyncReader::copy_slots> blocks_read{};
    std::array<size_t, 8 + AsyncReader::copy_slots> pages_read{};
    size_t read_depth = 0, sector = page;
    bool forbid_sync = false;
    bool hold_copy = false, fail_shadow = false, hold_shadow = false;
    size_t truncate_slot = SIZE_MAX, hold_slot = SIZE_MAX;
    // Normal tests use every byte. For very large logical namespaces
    // retain only the first and last 128 pages. Reject middle addresses.
    size_t byte_offset(uint64_t block, size_t count) const {
        require(block < blocks && count && count <= blocks - block);
        const auto capacity = bytes.size() / page;
        if (blocks == capacity || block + count <= capacity / 2)
            return block * page;
        require(blocks - block <= capacity / 2);
        return (capacity - (blocks - block)) * page;
    }
    void check_writes(uint64_t block, size_t count) {
        for (auto i : order)
            require(block + count <= blocks_read[i] ||
                    blocks_read[i] + pages_read[i] <= block);
    }
    std::vector<size_t> order;
    int ready = -1;
    bool fail_read = false, corrupt = false, oldest_first = false;
    int fail_barrier = -1;

    size_t services = 0;
    void service() override { ++services; }
    int fault = -1;
    std::string sequence;
    std::string submitted_bytes;
    uint64_t slot = 0;
    bool submitted = false, polled = false;
    ReplyTarget* observe = nullptr;

    bool allow_runs = false;
    AsyncCommit* async_commit(bool coalesce = false) override {
        allow_runs = coalesce;
        return this;
    }
    void submit_run(std::span<const DataWrite> run) override {
        if (!allow_runs || run.size() < 2 || run.size() > max_reclaim_pages || current_stage() != Stage::data)
            throw std::logic_error("unexpected relocation run");
        std::string data;
        auto block = run.front().block;
        for (auto& e : run) {
            if (block < 2 || e.block != block + data.size() / page)
                throw std::logic_error("non-contiguous relocation");
            data += e.data;
        }
        if (block + data.size() / page > blocks || data.size() > max_reclaim_pages * page)
            throw std::logic_error("relocation outside device");
        submit_write(block, data);
    }
    void submit_step(char kind) {
        require(!submitted);
        if (fault == int(sequence.size()) * 2)
            throw Fault{};
        sequence += kind;
        polled = false;
        submitted = true;
    }
    void submit_flush() override { submit_step('F'); }
    void submit_write(uint64_t block, View data) override {
        require(data.size() && data.size() % page == 0 &&
                data.size() <= (allow_runs ? max_reclaim_pages : 3) * page);
        require(block + data.size() / page <= blocks);
        check_writes(block, data.size() / page);
        if (block < 2)
            require(data.size() == page);
        slot = block;
        submitted_bytes = data;
        submit_step(current_stage() == Stage::shadow ? 'S' : block < 2 ? 'W' : 'D');
    }
    bool step_done() override {
        require(submitted);
        if (hold_shadow && current_stage() == Stage::shadow)
            return false;
        if (observe)
            require(observe->awaiting_reply && observe->output.empty());
        if (!polled) {
            polled = true;
            return false;
        }
        if (fault == int(sequence.size()) * 2 - 1)
            throw Fault{};
        if (sequence.back() != 'F')
            bytes.replace(byte_offset(slot, submitted_bytes.size() / page),
                          submitted_bytes.size(), submitted_bytes);
        submitted = false;
        return true;
    }

    Media() {
        blocks = 256;
        bytes.resize(blocks * page);
    }
    void transfer(uint64_t block, char* buffer, size_t count, bool writing) override {
        require(!forbid_sync);
        auto base = bytes.data() + byte_offset(block, count);
        if (writing) {
            require(order.empty());
            std::memcpy(base, buffer, count * page);
        } else {
            if (fail_shadow && block >= 2 + (blocks - 2) / 2)
                throw Full("injected destination capacity failure");
            std::memcpy(buffer, base, count * page);
        }
    }
    void sync() override {
        require(!forbid_sync && order.empty());
        if (fail_barrier == 0)
            throw Fault{};
        --fail_barrier;
        ++barriers;
    }
    AsyncReader* async_reader(size_t depth) override {
        require(depth >= 2 && depth <= data.size());
        read_depth = depth;
        return this;
    }
    size_t sector_bytes() const override { return sector; }
    void submit_range(size_t slot, uint64_t block, size_t count, size_t skip, size_t size) override {
        require(block >= 2 && count && count <= 3 && skip < page && !(skip % sector) &&
                size && !(size % sector) && skip + size <= count * page && skip + size > (count - 1) * page);
        submit(slot, block, count);
        data[slot] = data[slot].substr(skip, size);
    }
    void submit(size_t slot, uint64_t block, size_t count) override {
        require(slot < read_depth && data[slot].empty());
        blocks_read[slot] = block;
        pages_read[slot] = count;
        order.push_back(slot);
        data[slot] = bytes.substr(byte_offset(block, count), count * page);
        if (corrupt)
            data[slot][0] ^= 1;
    }
    void poll_reads() override {
        require(!order.empty());
        if (oldest_first)
            std::rotate(order.begin(), order.begin() + 1, order.end());
        if (order.back() == hold_slot || (hold_copy && order.back() >= 2)) {
            ready = -1;
            return;
        }
        ready = int(order.back());
    }
    size_t released = 0;
    std::optional<View> completed(size_t slot) override {
        require(!data[slot].empty());
        if (int(slot) != ready)
            return {};
        if (fail_read)
            throw Fault{};
        return View(data[slot]).substr(0, slot == truncate_slot ? 1 : std::string::npos);
    }
    void release(size_t slot) noexcept override {
        ready = -1;
        order.pop_back();
        std::fill(data[slot].begin(), data[slot].end(), char(0xdb));
        data[slot].clear();
        ++released;
    }
};
void send(auto& r, ReplyTarget& target, Args args, bool resp3 = false) {
    require(!target.awaiting_reply);
    bool get = upper(args[0]) == "GET";
    require(r.dispatch(target, args, resp3, get));
}

struct VirtualClock {
    struct State {
        uint64_t steady = 0, wall = 1000;
    };
    State& time;
    auto now() const {
        return ReadTrace::Clock::time_point{} + std::chrono::milliseconds(time.steady);
    }
    uint64_t wall_ms() const { return time.wall; }
    ReclaimTrace::Point point() const { return {now(), time.steady * 10000}; }
};
} // namespace tower::testing
