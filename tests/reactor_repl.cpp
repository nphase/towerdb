// SPDX-License-Identifier: BUSL-1.1
// Comprehensive unit + multi-owner integration test suite for BasicReactor
// zero-hop primary-backup replication (M17).
#include "namespace_config.hpp"
#include "reactor_media.hpp"
#include "reactor_repl.hpp"
#include <cstdint>
#include <iostream>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

using namespace tower;
using namespace tower::testing;

namespace {

void check(bool ok, const char* msg,
           std::source_location loc = std::source_location::current()) {
    if (!ok)
        throw std::runtime_error(std::string(loc.file_name()) + ":" + std::to_string(loc.line()) +
                                 " FAILED: " + msg);
}

// Simulated block device extending Media with exact write/page/barrier accounting
// and an explicit hold_writer switch to deterministically control AsyncCommit completion.
struct CountedMedia final : Device, AsyncReader, AsyncCommit {
    std::string bytes;
    std::array<std::string, 8 + AsyncReader::copy_slots> data;
    std::array<uint64_t, 8 + AsyncReader::copy_slots> blocks_read{};
    std::array<size_t, 8 + AsyncReader::copy_slots> pages_read{};
    std::vector<size_t> order;
    size_t read_depth = 0;
    size_t sector = page;
    int ready = -1;
    bool hold_writer = false;
    bool submitted = false;
    bool polled = false;
    uint64_t slot = 0;
    std::string submitted_bytes;
    std::string sequence;

    // Exact storage accounting across both sync and async paths.
    uint64_t write_ops = 0;
    uint64_t pages_written = 0;
    uint64_t barrier_ops = 0;

    explicit CountedMedia(uint64_t num_blocks = 512) {
        blocks = num_blocks;
        bytes.assign(blocks * page, '\0');
    }

    std::unique_ptr<CountedMedia> clone_bytes() const {
        auto copy = std::make_unique<CountedMedia>(blocks);
        copy->bytes = bytes;
        return copy;
    }

    size_t byte_offset(uint64_t block, size_t count) const {
        check(block < blocks && count && count <= blocks - block, "CountedMedia out of bounds");
        return static_cast<size_t>(block) * page;
    }

    void check_no_overlap(uint64_t block, size_t count) const {
        for (auto i : order)
            check(block + count <= blocks_read[i] || blocks_read[i] + pages_read[i] <= block,
                  "write overlapped active DMA read");
    }

    AsyncCommit* async_commit(bool = false) override { return this; }

    void submit_run(std::span<const DataWrite> run) override {
        std::string combined;
        const uint64_t block = run.front().block;
        for (const auto& e : run) {
            check(e.block == block + combined.size() / page, "non-contiguous run");
            combined += e.data;
        }
        submit_write(block, combined);
    }

    void submit_step(char kind) {
        check(!submitted, "double async submit");
        sequence += kind;
        polled = false;
        submitted = true;
    }

    void submit_flush() override {
        ++barrier_ops;
        ++barriers;
        submit_step('F');
    }

    void submit_write(uint64_t block, View buf) override {
        check(buf.size() && buf.size() % page == 0, "unaligned async write");
        check(block + buf.size() / page <= blocks, "async write out of range");
        check_no_overlap(block, buf.size() / page);
        ++write_ops;
        pages_written += buf.size() / page;
        ++writes;
        slot = block;
        submitted_bytes.assign(buf);
        submit_step(current_stage() == Stage::shadow ? 'S' : block < 2 ? 'W' : 'D');
    }

    bool step_done() override {
        check(submitted, "step_done without submit");
        if (hold_writer)
            return false;
        if (!polled) {
            polled = true;
            return false;
        }
        if (sequence.back() != 'F')
            bytes.replace(byte_offset(slot, submitted_bytes.size() / page), submitted_bytes.size(),
                          submitted_bytes);
        submitted = false;
        return true;
    }

    void transfer(uint64_t block, char* buffer, size_t count, bool writing) override {
        auto* base = bytes.data() + byte_offset(block, count);
        if (writing) {
            check(order.empty(), "sync write during active DMA read");
            ++write_ops;
            pages_written += count;
            ++writes;
            std::memcpy(base, buffer, count * page);
        } else {
            std::memcpy(buffer, base, count * page);
        }
    }

    void sync() override {
        check(order.empty(), "sync barrier during active DMA read");
        ++barrier_ops;
        ++barriers;
    }

    AsyncReader* async_reader(size_t depth) override {
        check(depth >= 2 && depth <= data.size(), "invalid read depth");
        read_depth = depth;
        return this;
    }

    size_t sector_bytes() const override { return sector; }

    void submit_range(size_t slot_idx, uint64_t block, size_t count, size_t skip,
                      size_t size) override {
        submit(slot_idx, block, count);
        data[slot_idx] = data[slot_idx].substr(skip, size);
    }

    void submit(size_t slot_idx, uint64_t block, size_t count) override {
        check(slot_idx < read_depth && data[slot_idx].empty(), "read slot busy");
        blocks_read[slot_idx] = block;
        pages_read[slot_idx] = count;
        order.push_back(slot_idx);
        data[slot_idx] = bytes.substr(byte_offset(block, count), count * page);
    }

    void poll_reads() override {
        check(!order.empty(), "poll_reads on empty queue");
        ready = static_cast<int>(order.back());
    }

    std::optional<View> completed(size_t slot_idx) override {
        check(!data[slot_idx].empty(), "completed on empty slot");
        if (static_cast<int>(slot_idx) != ready)
            return {};
        return View(data[slot_idx]);
    }

    void release(size_t slot_idx) noexcept override {
        ready = -1;
        order.pop_back();
        data[slot_idx].clear();
    }
};

struct DefaultNsGuard {
    const NamespaceTable* prev;
    explicit DefaultNsGuard(const NamespaceTable* ns) : prev(default_namespaces()) {
        set_default_namespaces(ns);
    }
    ~DefaultNsGuard() { set_default_namespaces(prev); }
};

NamespaceTable make_test_namespaces() {
    static constexpr View kToml = R"(
[namespace.frequency_caps]
durability = "durable"
default_ttl = "30s"

[namespace.profiles]
durability = "periodic"
flush_interval_ms = 50

[namespace.audiences]
durability = "async"
)";
    return NamespaceTable::parse(kToml);
}

using TestReactor = BasicReactor<VirtualClock>;

ReactorOptions base_options() {
    ReactorOptions opt;
    opt.mode = "durable";
    opt.flush_ms = 10;
    opt.depth = 4;
    opt.overlap = true;
    opt.async_writes = true;
    opt.yield = true;
    opt.group = SetGroup{1, false, false};
    opt.budgets = true;
    opt.async_checkpoint = false;
    opt.probes = true;
    opt.appends = false;
    opt.async_reclaim = false;
    opt.coalesce = false;
    opt.pace = false;
    opt.async_expiry = false;
    return opt;
}

void pump_local(TestReactor& r, VirtualClock::State& clock, int steps = 40) {
    for (int i = 0; i < steps; ++i) {
        clock.steady += 1;
        r.advance();
    }
}

void dispatch_and_pump(TestReactor& r, VirtualClock::State& clock, ReplyTarget& t, Args args,
                       bool resp3 = false, int steps = 40) {
    send(r, t, std::move(args), resp3);
    pump_local(r, clock, steps);
}

std::map<std::string, std::pair<std::string, uint64_t>> live_snapshot(Engine& db, uint64_t now_ms) {
    std::map<std::string, std::pair<std::string, uint64_t>> out;
    for (const auto& rec : db.records()) {
        if (!rec.deleted && (!rec.expires || rec.expires > now_ms))
            out.emplace(rec.key, std::make_pair(rec.value, rec.expires));
    }
    return out;
}

std::string index_label(Engine::RingIndex idx) {
    return idx == Engine::RingIndex::word ? "word" : "standard";
}

// 1. Backward compatibility: 19-arg ctor and default ReactorOptions.
void test_backward_compat(Engine::RingIndex idx) {
    CountedMedia io_legacy(256), io_opt(256);
    Engine db_legacy(io_legacy, 128, true, Engine::Format::ring, std::nullopt, idx);
    Engine db_opt(io_opt, 128, true, Engine::Format::ring, std::nullopt, idx);
    VirtualClock::State clk_legacy{0, 1000}, clk_opt{0, 1000};

    TestReactor r_legacy(io_legacy, db_legacy, nullptr, "durable", 10, 4, true, true, {clk_legacy},
                         true, 1, true, false, true, false, false, false, false, false);
    ReactorOptions opt = base_options();
    check(!opt.repl.has_value(), "ReactorOptions::repl must default to nullopt");
    TestReactor r_opt(io_opt, db_opt, nullptr, opt, {clk_opt});

    check(!r_legacy.repl_enabled() && r_legacy.repl_replica() == nullptr,
          "19-arg ctor must have replication disabled");
    check(!r_opt.repl_enabled() && r_opt.repl_replica() == nullptr,
          "default ReactorOptions must have replication disabled");
    check(r_legacy.apply_repl_batch("bad").status == repl::ApplyStatus::role_violation,
          "apply_repl_batch on un-replicated reactor must fail with role_violation");
    check(!r_legacy.on_repl_ack(repl::Ack{1, 1, 1, true, 0}),
          "on_repl_ack on un-replicated reactor must return false");
    check(r_legacy.repl_stats().batches_sent == 0 && r_opt.repl_stats().batches_sent == 0,
          "un-replicated stats must be zero");

    for (int i = 0; i < 6; ++i) {
        ReplyTarget a, b;
        dispatch_and_pump(r_legacy, clk_legacy, a, {"SET", "k" + std::to_string(i), "v" + std::to_string(i)});
        dispatch_and_pump(r_opt, clk_opt, b, {"SET", "k" + std::to_string(i), "v" + std::to_string(i)});
        check(a.output == "+OK\r\n" && b.output == "+OK\r\n", "SET reply mismatch");
    }
    r_legacy.shutdown();
    r_opt.shutdown();
    check(io_legacy.write_ops == io_opt.write_ops &&
              io_legacy.pages_written == io_opt.pages_written &&
              io_legacy.barrier_ops == io_opt.barrier_ops &&
              io_legacy.barriers == io_opt.barriers,
          "19-arg ctor and default ReactorOptions I/O counts must match identically");
}

// 2. Exact 1x write amplification proof against an identical un-replicated BasicReactor.
void test_write_amp_1x(Engine::RingIndex idx) {
    const NamespaceTable ns = make_test_namespaces();
    CountedMedia io_plain(512), io_repl(512);
    Engine db_plain(io_plain, 256, true, Engine::Format::ring, std::nullopt, idx);
    Engine db_repl(io_repl, 256, true, Engine::Format::ring, std::nullopt, idx);
    VirtualClock::State clk_plain{0, 10000}, clk_repl{0, 10000};

    ReactorOptions opt_plain = base_options();
    ReactorOptions opt_repl = base_options();
    opt_repl.repl = repl::ReactorReplConfig{
        .enabled = true,
        .node_id = 1,
        .partition_id = 0,
        .initial_epoch = 1,
        .lease_ms = 60000,
        .role = repl::ReplicaRole::primary,
        .isr = {1, 2, 3},
        .namespaces = &ns,
    };

    TestReactor r_plain(io_plain, db_plain, nullptr, opt_plain, {clk_plain});
    TestReactor r_repl(io_repl, db_repl, nullptr, opt_repl, {clk_repl});

    // Synchronously ack every outbound batch from nodes 2 & 3 (full ISR) so both reactors commit in lockstep.
    std::vector<std::string> frames;
    r_repl.set_repl_send([&](uint32_t pid, View frame) {
        auto batch = repl::ReplBatch::decode(frame);
        frames.emplace_back(frame);
        r_repl.on_repl_ack(repl::Ack{2, batch.epoch, batch.lsn, true, pid});
        r_repl.on_repl_ack(repl::Ack{3, batch.epoch, batch.lsn, true, pid});
    });

    auto run_workload = [&](TestReactor& r, VirtualClock::State& clk) {
        ReplyTarget t;
        dispatch_and_pump(r, clk, t, {"SET", "frequency_caps:a", "10"});
        check(t.output == "+OK\r\n", "SET frequency_caps:a");
        t.output.clear();

        dispatch_and_pump(r, clk, t, {"SET", "frequency_caps:b", "20"});
        check(t.output == "+OK\r\n", "SET frequency_caps:b");
        t.output.clear();

        dispatch_and_pump(r, clk, t, {"DEL", "frequency_caps:b"});
        check(t.output == ":1\r\n", "DEL frequency_caps:b");
        t.output.clear();

        dispatch_and_pump(r, clk, t, {"INCR", "frequency_caps:a"});
        check(t.output == ":11\r\n", "INCR frequency_caps:a");
        t.output.clear();

        dispatch_and_pump(r, clk, t, {"MSET", "frequency_caps:m1", "x", "frequency_caps:m2", "y"});
        check(t.output == "+OK\r\n", "MSET");
        t.output.clear();

        const uint64_t ver_m1 = record_version("x", 0);
        dispatch_and_pump(r, clk, t, {"CAS", "frequency_caps:m1", std::to_string(ver_m1), "x2"});
        check(t.output.starts_with("*2\r\n:1\r\n"), "CAS hit");
        t.output.clear();

        dispatch_and_pump(r, clk, t, {"INCRLIMIT", "frequency_caps:lim", "2", "5"});
        check(t.output.starts_with("*3\r\n:1\r\n:2\r\n:3\r\n"), "INCRLIMIT hit");
        t.output.clear();

        dispatch_and_pump(r, clk, t, {"TOUCHTTL", "frequency_caps:m2", "PX", "20000"});
        check(t.output == ":1\r\n", "TOUCHTTL hit");
        t.output.clear();
    };

    {
        // Use the same namespace table on the un-replicated baseline so default_ttl records match 1:1.
        DefaultNsGuard guard(&ns);
        run_workload(r_plain, clk_plain);
    }
    run_workload(r_repl, clk_repl);

    r_plain.shutdown();
    r_repl.shutdown();

    check(frames.size() == 8, "expected exactly 8 replicated batches");
    check(r_repl.repl_stats().batches_sent == 8, "batches_sent must equal 8");
    check(io_repl.write_ops == io_plain.write_ops,
          "replicated write_ops must match un-replicated 1:1");
    check(io_repl.pages_written == io_plain.pages_written,
          "replicated pages_written must match un-replicated 1:1");
    check(io_repl.barrier_ops == io_plain.barrier_ops,
          "replicated barrier_ops must match un-replicated 1:1");
    check(io_repl.barriers == io_plain.barriers,
          "replicated Device::barriers must match un-replicated 1:1");
    check(live_snapshot(db_repl, clk_repl.wall) == live_snapshot(db_plain, clk_plain.wall),
          "replicated and un-replicated engines must hold identical state");
}

// 3. All 3 durability tiers via TOML NamespaceTable.
void test_durability_tiers(Engine::RingIndex idx) {
    const NamespaceTable ns = make_test_namespaces();
    CountedMedia io(512);
    Engine db(io, 256, true, Engine::Format::ring, std::nullopt, idx);
    VirtualClock::State clk{0, 5000};

    ReactorOptions opt = base_options();
    opt.repl = repl::ReactorReplConfig{
        .enabled = true,
        .node_id = 1,
        .partition_id = 7,
        .initial_epoch = 1,
        .lease_ms = 60000,
        .role = repl::ReplicaRole::primary,
        .isr = {1, 2, 3},
        .namespaces = &ns,
    };

    TestReactor r(io, db, nullptr, opt, {clk});
    std::vector<repl::ReplBatch> sent;
    r.set_repl_send([&](uint32_t, View frame) { sent.push_back(repl::ReplBatch::decode(frame)); });

    // 3A. durable tier: backup durable ack FIRST, local async writer finishes SECOND.
    {
        io.hold_writer = true;
        ReplyTarget t;
        send(r, t, {"SET", "frequency_caps:ack_first", "1"});
        check(sent.size() == 1, "durable batch sent immediately");
        check(sent.back().tier == repl::ReplTier::durable, "expected durable tier");
        check(sent.back().mutations.size() == 1 &&
                  sent.back().mutations[0].expires == clk.wall + 30000,
              "durable batch must carry default_ttl_ms");
        check(t.awaiting_reply && t.output.empty(), "durable reply held before ack & writer");

        // Full-ISR acks arrive while local writer is STILL held -> reply MUST remain held.
        check(r.on_repl_ack(repl::Ack{2, sent.back().epoch, sent.back().lsn, true, 7}),
              "durable backup 2 ack accepted");
        check(r.on_repl_ack(repl::Ack{3, sent.back().epoch, sent.back().lsn, true, 7}),
              "durable backup 3 ack accepted");
        check(t.awaiting_reply && t.output.empty(),
              "durable reply MUST stay held until local async writer finishes");

        // Now release local writer -> reply releases immediately.
        io.hold_writer = false;
        pump_local(r, clk);
        check(!t.awaiting_reply && t.output == "+OK\r\n",
              "durable reply must release once writer completes after ack");
    }

    // 3B. durable tier: local async writer finishes FIRST, backup durable ack arrives SECOND.
    {
        io.hold_writer = false;
        ReplyTarget t;
        dispatch_and_pump(r, clk, t, {"SET", "frequency_caps:writer_first", "2"});
        check(sent.size() == 2 && sent.back().tier == repl::ReplTier::durable,
              "second durable batch sent");
        check(t.awaiting_reply && t.output.empty(),
              "durable reply MUST stay held after local writer completes without backup ack");

        // Non-durable RAM ack is insufficient for durable tier.
        check(r.on_repl_ack(repl::Ack{2, sent.back().epoch, sent.back().lsn, false, 7}),
              "RAM ack recorded");
        check(t.awaiting_reply && t.output.empty(),
              "durable reply MUST NOT release on RAM-only ack");

        // Durable acks from full ISR release the reply.
        check(r.on_repl_ack(repl::Ack{2, sent.back().epoch, sent.back().lsn, true, 7}),
              "durable ack 2 accepted");
        check(r.on_repl_ack(repl::Ack{3, sent.back().epoch, sent.back().lsn, true, 7}),
              "durable ack 3 accepted");
        check(!t.awaiting_reply && t.output == "+OK\r\n",
              "durable reply must release on durable quorum ack");
    }

    // 3C. periodic tier: RAM quorum ack releases reply EVEN while local async writer is HELD.
    {
        io.hold_writer = true;
        ReplyTarget t;
        send(r, t, {"SET", "profiles:p1", "bio"});
        check(sent.size() == 3 && sent.back().tier == repl::ReplTier::periodic,
              "expected periodic tier");
        check(t.awaiting_reply && t.output.empty(),
              "periodic reply held before RAM quorum ack");

        check(r.on_repl_ack(repl::Ack{2, sent.back().epoch, sent.back().lsn, false, 7}),
              "periodic RAM ack 2 accepted");
        check(r.on_repl_ack(repl::Ack{3, sent.back().epoch, sent.back().lsn, false, 7}),
              "periodic RAM ack 3 accepted");
        check(!t.awaiting_reply && t.output == "+OK\r\n",
              "periodic reply must release on RAM ack even while local writer is held");

        io.hold_writer = false;
        pump_local(r, clk);
    }

    // 3D. async tier: immediate reply on primary with zero acks while on_send still delivers frame.
    {
        io.hold_writer = true;
        ReplyTarget t;
        send(r, t, {"SET", "audiences:a1", "seg1"});
        check(sent.size() == 4 && sent.back().tier == repl::ReplTier::async,
              "expected async tier");
        check(!t.awaiting_reply && t.output == "+OK\r\n",
              "async reply must release immediately on primary before ack or writer done");
        check(r.repl_stats().pending_replies == 0,
              "async write must not leave pending_replies");

        io.hold_writer = false;
        pump_local(r, clk);
    }

    r.shutdown();
}

// 4. End-to-end 3-replica reactor cluster with zero-hop wiring + cold reopen convergence.
void test_three_replica_cluster(Engine::RingIndex idx) {
    const NamespaceTable ns = make_test_namespaces();
    CountedMedia io1(512), io2(512), io3(512);
    Engine db1(io1, 256, true, Engine::Format::ring, std::nullopt, idx);
    Engine db2(io2, 256, true, Engine::Format::ring, std::nullopt, idx);
    Engine db3(io3, 256, true, Engine::Format::ring, std::nullopt, idx);
    VirtualClock::State clk{0, 20000};

    auto make_node = [&](CountedMedia& io, Engine& db, int node_id, repl::ReplicaRole role) {
        ReactorOptions opt = base_options();
        opt.repl = repl::ReactorReplConfig{
            .enabled = true,
            .node_id = node_id,
            .partition_id = 3,
            .initial_epoch = 1,
            .lease_ms = 60000,
            .role = role,
            .isr = {1, 2, 3},
            .namespaces = &ns,
        };
        return std::make_unique<TestReactor>(io, db, nullptr, opt, VirtualClock{clk});
    };

    auto n1 = make_node(io1, db1, 1, repl::ReplicaRole::primary);
    auto n2 = make_node(io2, db2, 2, repl::ReplicaRole::backup);
    auto n3 = make_node(io3, db3, 3, repl::ReplicaRole::backup);

    n1->set_repl_send([&](uint32_t, View frame) {
        auto r2 = n2->apply_repl_batch(frame);
        check(r2.ok() && r2.ack.has_value(), "backup 2 apply_repl_batch failed");
        n1->on_repl_ack(*r2.ack);

        auto r3 = n3->apply_repl_batch(frame);
        check(r3.ok() && r3.ack.has_value(), "backup 3 apply_repl_batch failed");
        n1->on_repl_ack(*r3.ack);
    });

    auto exec = [&](Args args, View expected_prefix = "") {
        ReplyTarget t;
        dispatch_and_pump(*n1, clk, t, std::move(args));
        check(!t.awaiting_reply, "cluster command left awaiting_reply");
        if (!expected_prefix.empty())
            check(t.output.starts_with(expected_prefix), "unexpected cluster reply");
        return t.output;
    };

    exec({"SET", "frequency_caps:u1", "3"}, "+OK\r\n");
    exec({"INCR", "frequency_caps:u1"}, ":4\r\n");
    exec({"SET", "profiles:u1", "alice"}, "+OK\r\n");
    exec({"SET", "profiles:u1", "alice_v2"}, "+OK\r\n");
    exec({"SET", "audiences:u1", "retarget"}, "+OK\r\n");
    exec({"SET", "audiences:drop", "temp"}, "+OK\r\n");
    exec({"DEL", "audiences:drop"}, ":1\r\n");
    exec({"MSET", "profiles:m1", "a", "profiles:m2", "b"}, "+OK\r\n");
    const uint64_t ver_a = record_version("a", 0);
    exec({"CAS", "profiles:m1", std::to_string(ver_a), "a2"}, "*2\r\n:1\r\n");
    exec({"INCRLIMIT", "frequency_caps:lim", "2", "10"}, "*3\r\n:1\r\n:2\r\n:8\r\n");
    exec({"TOUCHTTL", "profiles:m2", "PX", "45000"}, ":1\r\n");
    exec({"EXPIRE", "audiences:u1", "60"}, ":1\r\n");
    exec({"PERSIST", "audiences:u1"}, ":1\r\n");
    exec({"SET", "profiles:gd", "bye"}, "+OK\r\n");
    exec({"GETDEL", "profiles:gd"}, "$3\r\nbye\r\n");

    // Flush periodic/async writes on all three nodes and shut down cleanly.
    n1->shutdown();
    n2->shutdown();
    n3->shutdown();

    const auto s1 = live_snapshot(db1, clk.wall);
    const auto s2 = live_snapshot(db2, clk.wall);
    const auto s3 = live_snapshot(db3, clk.wall);
    check(s1 == s2 && s2 == s3 && s1.size() == 6,
          "all 3 live replica engines must converge identically");
    check(n2->repl_stats().batches_applied == n1->repl_stats().batches_sent &&
              n3->repl_stats().batches_applied == n1->repl_stats().batches_sent,
          "backups must apply every batch sent by primary");

    // Cold reopen all 3 storage images and verify durable convergence.
    auto r_io1 = io1.clone_bytes();
    auto r_io2 = io2.clone_bytes();
    auto r_io3 = io3.clone_bytes();
    Engine cold1(*r_io1, 256, false, Engine::Format::ring, std::nullopt, idx);
    Engine cold2(*r_io2, 256, false, Engine::Format::ring, std::nullopt, idx);
    Engine cold3(*r_io3, 256, false, Engine::Format::ring, std::nullopt, idx);
    check(live_snapshot(cold1, clk.wall) == s1 && live_snapshot(cold2, clk.wall) == s1 &&
              live_snapshot(cold3, clk.wall) == s1,
          "cold reopen must match across all 3 replicas");
}

// 5. Epoch fencing, future/stale ack rejection, step-down, LeaderLease, and ISR shrink flush.
void test_epoch_fencing_and_lease(Engine::RingIndex idx) {
    const NamespaceTable ns = make_test_namespaces();

    // 5A. Stale-epoch apply_repl_batch rejected on backup.
    {
        CountedMedia io(256);
        Engine db(io, 128, true, Engine::Format::ring, std::nullopt, idx);
        VirtualClock::State clk{0, 1000};
        ReactorOptions opt = base_options();
        opt.repl = repl::ReactorReplConfig{
            .enabled = true,
            .node_id = 2,
            .partition_id = 0,
            .initial_epoch = 3,
            .lease_ms = 500,
            .role = repl::ReplicaRole::backup,
            .isr = {1, 2, 3},
            .namespaces = &ns,
        };
        TestReactor b(io, db, nullptr, opt, {clk});
        repl::ReplBatch stale;
        stale.partition_id = 0;
        stale.epoch = 2;
        stale.lsn = 1;
        stale.tier = repl::ReplTier::durable;
        stale.mutations.push_back(repl::ReplMutation::make_set("profiles:x", "v"));
        auto res = b.apply_repl_batch(stale.encode());
        check(res.status == repl::ApplyStatus::stale_epoch, "stale batch must be rejected");
        check(b.repl_stats().stale_epoch_rejects == 1, "stale_epoch_rejects must increment");
        b.shutdown();
    }

    // 5B. Future-epoch on_repl_ack must NOT poison QuorumTracker.
    // 5C. Stale-epoch on_repl_ack right after promote_repl_primary(new_epoch) rejected.
    {
        CountedMedia io(256);
        Engine db(io, 128, true, Engine::Format::ring, std::nullopt, idx);
        VirtualClock::State clk{0, 1000};
        ReactorOptions opt = base_options();
        opt.repl = repl::ReactorReplConfig{
            .enabled = true,
            .node_id = 1,
            .partition_id = 0,
            .initial_epoch = 1,
            .lease_ms = 500,
            .role = repl::ReplicaRole::primary,
            .isr = {1, 2, 3},
            .namespaces = &ns,
        };
        TestReactor p(io, db, nullptr, opt, {clk});
        p.set_repl_send([](uint32_t, View) {});

        ReplyTarget t;
        dispatch_and_pump(p, clk, t, {"SET", "frequency_caps:f", "1"});
        check(t.awaiting_reply, "durable SET waiting for backup ack");

        check(!p.on_repl_ack(repl::Ack{2, 99, 1, true, 0}),
              "future-epoch ack must be rejected");
        check(p.repl_stats().current_epoch == 1,
              "future-epoch ack must not advance epoch");
        check(t.awaiting_reply, "future-epoch ack must not commit pending reply");

        // Legitimate epoch-1 full-ISR acks still commit cleanly (QuorumTracker was not poisoned).
        check(p.on_repl_ack(repl::Ack{2, 1, 1, true, 0}),
              "legitimate epoch-1 ack 2 must still be accepted");
        check(p.on_repl_ack(repl::Ack{3, 1, 1, true, 0}),
              "legitimate epoch-1 ack 3 must still be accepted");
        check(!t.awaiting_reply && t.output == "+OK\r\n",
              "pending reply must commit on legitimate epoch-1 ack");

        // Promote to epoch 2, then reject stale epoch-1 ack.
        p.promote_repl_primary(2, {1, 2, 3});
        const uint64_t stale_before = p.repl_stats().stale_epoch_rejects;
        check(!p.on_repl_ack(repl::Ack{2, 1, 2, true, 0}),
              "stale epoch-1 ack after promotion to epoch 2 must be rejected");
        check(p.repl_stats().stale_epoch_rejects == stale_before + 1,
              "stale epoch-1 ack must increment stale_epoch_rejects");
        p.shutdown();
    }

    // 5D. Higher-epoch apply_repl_batch (out-of-order LSN) steps down primary & fails pending replies.
    //     Also verify explicit step_down_repl fails pending replies with "-TRYAGAIN stepped down".
    {
        CountedMedia io(256);
        Engine db(io, 128, true, Engine::Format::ring, std::nullopt, idx);
        VirtualClock::State clk{0, 1000};
        ReactorOptions opt = base_options();
        opt.repl = repl::ReactorReplConfig{
            .enabled = true,
            .node_id = 1,
            .partition_id = 0,
            .initial_epoch = 1,
            .lease_ms = 500,
            .role = repl::ReplicaRole::primary,
            .isr = {1, 2, 3},
            .namespaces = &ns,
        };
        TestReactor p(io, db, nullptr, opt, {clk});
        p.set_repl_send([](uint32_t, View) {});

        // Explicit step_down_repl path.
        ReplyTarget t1;
        dispatch_and_pump(p, clk, t1, {"SET", "frequency_caps:sd1", "1"});
        check(t1.awaiting_reply, "t1 awaiting ack");
        p.step_down_repl(2);
        check(!t1.awaiting_reply && t1.output.starts_with("-TRYAGAIN stepped down"),
              "step_down_repl must fail pending replies with -TRYAGAIN stepped down");
        check(p.repl_stats().role == repl::ReplicaRole::backup &&
                  p.repl_stats().current_epoch == 2,
              "step_down_repl must move to backup epoch 2");

        // Re-promote to epoch 3, queue pending write, then inject epoch-4 out-of-order batch.
        p.promote_repl_primary(3, {1, 2, 3});
        ReplyTarget t2;
        dispatch_and_pump(p, clk, t2, {"SET", "frequency_caps:sd2", "2"});
        check(t2.awaiting_reply, "t2 awaiting ack");

        repl::ReplBatch higher;
        higher.partition_id = 0;
        higher.epoch = 4;
        higher.lsn = 99; // out-of-order LSN
        higher.tier = repl::ReplTier::durable;
        higher.mutations.push_back(repl::ReplMutation::make_set("profiles:hi", "v"));
        auto res = p.apply_repl_batch(higher.encode());
        check(res.status == repl::ApplyStatus::out_of_order_lsn,
              "out-of-order higher-epoch batch should return out_of_order_lsn");
        check(p.repl_stats().role == repl::ReplicaRole::backup &&
                  p.repl_stats().current_epoch == 4,
              "higher-epoch batch must step down old primary even when LSN is out of order");
        check(!t2.awaiting_reply && t2.output.starts_with("-TRYAGAIN"),
              "higher-epoch batch must fail pending client replies with -TRYAGAIN");
        p.shutdown();
    }

    // 5E. Expired LeaderLease rejects reads & writes while PING bypasses; renew restores service.
    {
        CountedMedia io(256);
        Engine db(io, 128, true, Engine::Format::ring, std::nullopt, idx);
        VirtualClock::State clk{0, 1000};
        ReactorOptions opt = base_options();
        opt.repl = repl::ReactorReplConfig{
            .enabled = true,
            .node_id = 1,
            .partition_id = 0,
            .initial_epoch = 1,
            .lease_ms = 500,
            .role = repl::ReplicaRole::primary,
            .isr = {1},
            .namespaces = &ns,
        };
        TestReactor p(io, db, nullptr, opt, {clk});
        ReplyTarget seed;
        dispatch_and_pump(p, clk, seed, {"SET", "profiles:lk", "val"});
        check(seed.output == "+OK\r\n", "seed SET under active lease");

        // Expire lease.
        clk.wall = 2000;
        const std::vector<Args> fenced = {
            {"GET", "profiles:lk"},
            {"GETMETA", "profiles:lk"},
            {"TTL", "profiles:lk"},
            {"PTTL", "profiles:lk"},
            {"EXISTS", "profiles:lk"},
            {"MGET", "profiles:lk"},
            {"SET", "profiles:lk", "new"},
            {"CAS", "profiles:lk", "1", "new"},
            {"INCRLIMIT", "profiles:cnt", "1", "10"},
        };
        const uint64_t rejects_before = p.repl_stats().lease_read_rejects;
        for (const auto& cmd : fenced) {
            ReplyTarget t;
            dispatch_and_pump(p, clk, t, cmd, false, 10);
            check(!t.awaiting_reply && t.output.starts_with("-TRYAGAIN"),
                  "expired lease must reject fenced command with -TRYAGAIN");
        }
        check(p.repl_stats().lease_read_rejects >= rejects_before + 6,
              "read rejections must be counted");

        // PING must bypass lease fencing.
        ReplyTarget ping;
        dispatch_and_pump(p, clk, ping, {"PING"}, false, 10);
        check(!ping.awaiting_reply && ping.output == "+PONG\r\n",
              "PING must bypass lease fence");

        // Renew lease restores service.
        p.renew_repl_lease(clk.wall);
        ReplyTarget g, s;
        dispatch_and_pump(p, clk, g, {"GET", "profiles:lk"});
        dispatch_and_pump(p, clk, s, {"SET", "profiles:lk", "val2"});
        check(g.output == "$3\r\nval\r\n" && s.output == "+OK\r\n",
              "renew_repl_lease must restore reads and writes");
        p.shutdown();
    }

    // 5F. Same-epoch promote_repl_primary shrinking ISR flushes newly committed pending_replies.
    {
        CountedMedia io(256);
        Engine db(io, 128, true, Engine::Format::ring, std::nullopt, idx);
        VirtualClock::State clk{0, 1000};
        ReactorOptions opt = base_options();
        opt.repl = repl::ReactorReplConfig{
            .enabled = true,
            .node_id = 1,
            .partition_id = 0,
            .initial_epoch = 1,
            .lease_ms = 500,
            .role = repl::ReplicaRole::primary,
            .isr = {1, 2, 3},
            .namespaces = &ns,
        };
        TestReactor p(io, db, nullptr, opt, {clk});
        p.set_repl_send([](uint32_t, View) {});

        ReplyTarget t;
        dispatch_and_pump(p, clk, t, {"SET", "frequency_caps:isr", "1"});
        check(t.awaiting_reply && p.repl_stats().pending_replies == 1,
              "durable SET waiting on backup ack in 3-node ISR");

        // Shrink ISR to {1} at the SAME epoch -> primary alone is now quorum.
        p.promote_repl_primary(1, {1});
        check(!t.awaiting_reply && t.output == "+OK\r\n",
              "same-epoch ISR shrink must flush newly committed pending reply");
        check(p.repl_stats().pending_replies == 0, "pending_replies must drain to 0");
        p.shutdown();
    }
}

// 6. No-op filtering, verified SET overwrite (put_checked fast path), and join_waiting_sets.
void test_noop_filtering_and_fast_paths(Engine::RingIndex idx) {
    const NamespaceTable ns = make_test_namespaces();
    CountedMedia io(512);
    Engine db(io, 256, true, Engine::Format::ring, std::nullopt, idx);
    VirtualClock::State clk{0, 10000};

    ReactorOptions opt = base_options();
    opt.group = SetGroup{4, true, false}; // Enable join_waiting_sets coalescing
    opt.probes = true;                    // Enable verified overwrite (put_checked) fast path
    opt.repl = repl::ReactorReplConfig{
        .enabled = true,
        .node_id = 1,
        .partition_id = 0,
        .initial_epoch = 1,
        .lease_ms = 60000,
        .role = repl::ReplicaRole::primary,
        .isr = {1},
        .namespaces = &ns,
    };

    TestReactor r(io, db, nullptr, opt, {clk});
    std::vector<repl::ReplBatch> sent;
    r.set_repl_send([&](uint32_t, View frame) { sent.push_back(repl::ReplBatch::decode(frame)); });

    // Seed keys (one plain, one with default_ttl = 30s, one numeric at limit).
    ReplyTarget t;
    dispatch_and_pump(r, clk, t, {"SET", "profiles:ov", "old"});
    dispatch_and_pump(r, clk, t, {"SET", "frequency_caps:ov", "old_ttl"});
    dispatch_and_pump(r, clk, t, {"SET", "frequency_caps:lim", "5"});
    check(sent.size() == 3, "expected 3 seed batches");

    // 6A. No-op writes must emit 0 replication batches.
    const size_t before_noops = sent.size();
    t.output.clear();
    dispatch_and_pump(r, clk, t, {"SET", "profiles:ov", "nope", "NX"});
    check(t.output == "$-1\r\n", "SET NX conflict reply");
    t.output.clear();
    dispatch_and_pump(r, clk, t, {"CAS", "profiles:ov", "999999", "nope"});
    check(t.output.starts_with("*2\r\n:0\r\n"), "CAS mismatch reply");
    t.output.clear();
    dispatch_and_pump(r, clk, t, {"INCRLIMIT", "frequency_caps:lim", "1", "5"});
    check(t.output.starts_with("*3\r\n:0\r\n"), "INCRLIMIT over limit reply");
    t.output.clear();
    dispatch_and_pump(r, clk, t, {"DEL", "profiles:missing"});
    check(t.output == ":0\r\n", "DEL miss reply");
    t.output.clear();
    dispatch_and_pump(r, clk, t, {"TOUCHTTL", "profiles:missing", "PX", "5000"});
    check(t.output == ":0\r\n", "TOUCHTTL miss reply");
    check(sent.size() == before_noops, "no-op commands must emit 0 replication batches");

    // 6B. Verified SET overwrite (put_checked fast path) preserves default_ttl_ms.
    clk.wall = 12000;
    t.output.clear();
    dispatch_and_pump(r, clk, t, {"SET", "profiles:ov", "new"});
    check(t.output == "+OK\r\n", "verified overwrite plain SET");
    check(sent.size() == before_noops + 1 &&
              sent.back().mutations.size() == 1 &&
              sent.back().mutations[0].key == "profiles:ov" &&
              sent.back().mutations[0].value == "new" &&
              sent.back().mutations[0].expires == 0,
          "plain verified overwrite must emit accurate batch with expires=0");

    t.output.clear();
    dispatch_and_pump(r, clk, t, {"SET", "frequency_caps:ov", "new_ttl"});
    check(t.output == "+OK\r\n", "verified overwrite default_ttl SET");
    check(sent.size() == before_noops + 2 &&
              sent.back().mutations.size() == 1 &&
              sent.back().mutations[0].key == "frequency_caps:ov" &&
              sent.back().mutations[0].value == "new_ttl" &&
              sent.back().mutations[0].expires == clk.wall + 30000,
          "default_ttl verified overwrite must preserve TOML default_ttl_ms");

    // 6C. join_waiting_sets: hold writer so multiple SETs queue, then release so leader joins followers.
    clk.wall = 15000;
    const size_t before_group = sent.size();
    io.hold_writer = true;
    ReplyTarget blocker, g1, g2, g3, g_ttl;
    send(r, blocker, {"SET", "profiles:blocker", "b"});
    // Queue 3 plain SETs (eligible for joining) followed by a default_ttl SET (must NOT be joined without TTL).
    send(r, g1, {"SET", "profiles:g1", "1"});
    send(r, g2, {"SET", "profiles:g2", "2"});
    send(r, g3, {"SET", "profiles:g3", "3"});
    send(r, g_ttl, {"SET", "frequency_caps:g_ttl", "t"});
    io.hold_writer = false;
    pump_local(r, clk, 100);

    check(!blocker.awaiting_reply && !g1.awaiting_reply && !g2.awaiting_reply &&
              !g3.awaiting_reply && !g_ttl.awaiting_reply,
          "all queued group SETs must complete");
    check(g1.output == "+OK\r\n" && g2.output == "+OK\r\n" && g3.output == "+OK\r\n" &&
              g_ttl.output == "+OK\r\n",
          "all group SET replies must be +OK");

    bool saw_joined = false;
    bool saw_ttl_ok = false;
    std::map<std::string, std::pair<std::string, uint64_t>> replayed;
    for (size_t i = before_group; i < sent.size(); ++i) {
        if (sent[i].mutations.size() >= 2)
            saw_joined = true;
        for (const auto& m : sent[i].mutations) {
            replayed[m.key] = {m.value, m.expires};
            if (m.key == "frequency_caps:g_ttl")
                saw_ttl_ok = (m.value == "t" && m.expires == clk.wall + 30000);
        }
    }
    check(saw_joined, "expected join_waiting_sets to coalesce plain SETs into a multi-mutation batch");
    check(saw_ttl_ok, "default_ttl SET behind joined SETs must preserve TOML default_ttl_ms");
    check(replayed["profiles:g1"].first == "1" && replayed["profiles:g2"].first == "2" &&
              replayed["profiles:g3"].first == "3",
          "all joined SET mutations must be accurately emitted");
    r.shutdown();
}

// 7. Tail catchup, re-entrant on_send->on_repl_ack, disconnect safety, and shutdown drain.
void test_tail_catchup_and_lifecycle(Engine::RingIndex idx) {
    const NamespaceTable ns = make_test_namespaces();

    // 7A. catchup_repl_tail replays missed frames onto a restarted backup reactor.
    {
        CountedMedia io_p(256), io_b(256);
        Engine db_p(io_p, 128, true, Engine::Format::ring, std::nullopt, idx);
        Engine db_b(io_b, 128, true, Engine::Format::ring, std::nullopt, idx);
        VirtualClock::State clk{0, 1000};

        auto mk = [&](CountedMedia& io, Engine& db, int id, repl::ReplicaRole role) {
            ReactorOptions opt = base_options();
            opt.repl = repl::ReactorReplConfig{
                .enabled = true,
                .node_id = id,
                .partition_id = 0,
                .initial_epoch = 1,
                .lease_ms = 60000,
                .role = role,
                .isr = {1, 2},
                .namespaces = &ns,
            };
            return std::make_unique<TestReactor>(io, db, nullptr, opt, VirtualClock{clk});
        };

        auto p = mk(io_p, db_p, 1, repl::ReplicaRole::primary);
        auto b = mk(io_b, db_b, 2, repl::ReplicaRole::backup);

        // First 2 writes delivered live.
        p->set_repl_send([&](uint32_t, View frame) {
            auto res = b->apply_repl_batch(frame);
            check(res.ok() && res.ack.has_value(), "live backup apply failed");
            p->on_repl_ack(*res.ack);
        });
        ReplyTarget t;
        dispatch_and_pump(*p, clk, t, {"SET", "profiles:c1", "v1"});
        dispatch_and_pump(*p, clk, t, {"SET", "profiles:c2", "v2"});
        const uint64_t backup_lsn = b->repl_stats().last_lsn;
        check(backup_lsn == 2, "backup synced to lsn 2");

        // Next 3 writes missed (dropped on the wire).
        p->set_repl_send([](uint32_t, View) {});
        dispatch_and_pump(*p, clk, t, {"SET", "audiences:c3", "v3"});
        dispatch_and_pump(*p, clk, t, {"SET", "audiences:c4", "v4"});
        dispatch_and_pump(*p, clk, t, {"DEL", "profiles:c1"});

        auto slice = p->catchup_repl_tail(backup_lsn);
        check(slice.status == repl::TailStatus::ok && slice.frames.size() == 3,
              "catchup_repl_tail must return exact 3 missed frames");
        for (const auto& f : slice.frames) {
            auto res = b->apply_repl_batch(f);
            check(res.ok(), "catchup frame apply failed");
        }
        check(b->repl_stats().last_lsn == 5, "backup caught up to lsn 5");
        p->shutdown();
        b->shutdown();
        check(live_snapshot(db_p, clk.wall) == live_snapshot(db_b, clk.wall),
              "primary and caught-up backup must converge identically");
    }

    // 7B. Re-entrant on_send invoking on_repl_ack synchronously inside execute_ready().
    {
        CountedMedia io(256);
        Engine db(io, 128, true, Engine::Format::ring, std::nullopt, idx);
        VirtualClock::State clk{0, 1000};
        ReactorOptions opt = base_options();
        opt.repl = repl::ReactorReplConfig{
            .enabled = true,
            .node_id = 1,
            .partition_id = 0,
            .initial_epoch = 1,
            .lease_ms = 60000,
            .role = repl::ReplicaRole::primary,
            .isr = {1, 2, 3},
            .namespaces = &ns,
        };
        TestReactor p(io, db, nullptr, opt, {clk});
        p.set_repl_send([&](uint32_t pid, View frame) {
            auto batch = repl::ReplBatch::decode(frame);
            // Synchronous re-entrant full-ISR acks (RAM for periodic, durable for durable).
            p.on_repl_ack(repl::Ack{2, batch.epoch, batch.lsn,
                                    batch.tier == repl::ReplTier::durable, pid});
            p.on_repl_ack(repl::Ack{3, batch.epoch, batch.lsn,
                                    batch.tier == repl::ReplTier::durable, pid});
        });

        ReplyTarget tp;
        send(p, tp, {"SET", "profiles:reent", "1"});
        check(!tp.awaiting_reply && tp.output == "+OK\r\n",
              "periodic re-entrant ack must commit cleanly with single +OK");
        pump_local(p, clk);
        check(tp.output == "+OK\r\n", "no double-reply after local writer finishes");

        ReplyTarget td;
        dispatch_and_pump(p, clk, td, {"SET", "frequency_caps:reent", "2"});
        check(!td.awaiting_reply && td.output == "+OK\r\n",
              "durable re-entrant ack must commit cleanly with single +OK");
        p.shutdown();
    }

    // 7C. disconnect(target) on a pending replicated write drops cleanly with no UAF on late ack.
    {
        CountedMedia io(256);
        Engine db(io, 128, true, Engine::Format::ring, std::nullopt, idx);
        VirtualClock::State clk{0, 1000};
        ReactorOptions opt = base_options();
        opt.repl = repl::ReactorReplConfig{
            .enabled = true,
            .node_id = 1,
            .partition_id = 0,
            .initial_epoch = 1,
            .lease_ms = 60000,
            .role = repl::ReplicaRole::primary,
            .isr = {1, 2, 3},
            .namespaces = &ns,
        };
        TestReactor p(io, db, nullptr, opt, {clk});
        p.set_repl_send([](uint32_t, View) {});

        {
            ReplyTarget doomed;
            send(p, doomed, {"SET", "frequency_caps:disc", "1"});
            check(doomed.awaiting_reply && p.repl_stats().pending_replies == 1,
                  "pending durable reply recorded");
            p.disconnect(doomed);
            check(!doomed.awaiting_reply, "disconnect cleared awaiting_reply");
            // `doomed` goes out of scope here; late ack + writer completion must not touch it.
        }
        pump_local(p, clk);
        check(p.on_repl_ack(repl::Ack{2, 1, 1, true, 0}),
              "late ack 2 on disconnected target must not crash");
        check(p.on_repl_ack(repl::Ack{3, 1, 1, true, 0}),
              "late ack 3 on disconnected target must not crash");
        check(p.repl_stats().pending_replies == 0, "pending reply retired cleanly");
        p.shutdown();
    }

    // 7D. shutdown() with unacked pending replies completes immediately with -TRYAGAIN shutting down.
    {
        CountedMedia io(256);
        Engine db(io, 128, true, Engine::Format::ring, std::nullopt, idx);
        VirtualClock::State clk{0, 1000};
        ReactorOptions opt = base_options();
        opt.repl = repl::ReactorReplConfig{
            .enabled = true,
            .node_id = 1,
            .partition_id = 0,
            .initial_epoch = 1,
            .lease_ms = 60000,
            .role = repl::ReplicaRole::primary,
            .isr = {1, 2, 3},
            .namespaces = &ns,
        };
        TestReactor p(io, db, nullptr, opt, {clk});
        p.set_repl_send([](uint32_t, View) {});

        ReplyTarget pending1, pending2;
        dispatch_and_pump(p, clk, pending1, {"SET", "frequency_caps:sh1", "1"});
        dispatch_and_pump(p, clk, pending2, {"SET", "frequency_caps:sh2", "2"});
        check(pending1.awaiting_reply && pending2.awaiting_reply,
              "both durable writes awaiting unacked backup");

        p.shutdown();
        check(!pending1.awaiting_reply && !pending2.awaiting_reply,
              "shutdown must release all pending replicated replies");
        check(pending1.output == "-TRYAGAIN shutting down\r\n" &&
                  pending2.output == "-TRYAGAIN shutting down\r\n",
              "shutdown must emit -TRYAGAIN shutting down");
        check(p.repl_stats().pending_replies == 0, "pending_replies must be empty after shutdown");
    }
}

} // namespace

int main() {
    for (auto idx : {Engine::RingIndex::standard, Engine::RingIndex::word}) {
        const std::string tag = index_label(idx);
        test_backward_compat(idx);
        std::cout << "[PASS] backward_compat (" << tag << ")\n";
        test_write_amp_1x(idx);
        std::cout << "[PASS] write_amp_1x (" << tag << ")\n";
        test_durability_tiers(idx);
        std::cout << "[PASS] durability_tiers (" << tag << ")\n";
        test_three_replica_cluster(idx);
        std::cout << "[PASS] three_replica_cluster (" << tag << ")\n";
        test_epoch_fencing_and_lease(idx);
        std::cout << "[PASS] epoch_fencing_and_lease (" << tag << ")\n";
        test_noop_filtering_and_fast_paths(idx);
        std::cout << "[PASS] noop_filtering_and_fast_paths (" << tag << ")\n";
        test_tail_catchup_and_lifecycle(idx);
        std::cout << "[PASS] tail_catchup_and_lifecycle (" << tag << ")\n";
    }
    std::cout << "ALL reactor_repl tests PASSED\n";
    return 0;
}
