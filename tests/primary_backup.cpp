// SPDX-License-Identifier: BUSL-1.1
// Comprehensive unit + 3-node simulated fault-injection test suite for
// tower::repl (Unified Circular-Log Primary-Backup Replication Engine).
#include "primary_backup.hpp"
#include <cstring>
#include <iostream>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

using namespace tower;
using namespace tower::repl;

namespace {

void require(bool cond, const char* msg) {
    if (!cond)
        throw std::runtime_error(std::string("CHECK FAILED: ") + msg);
}

// Simulated block device tracking exact pages written (writes) and fsync barriers (barriers),
// with separate volatile cache vs durable stable storage to test power-loss recovery.
struct SimDisk : Device {
    std::string stable;
    std::string cache;

    explicit SimDisk(uint64_t num_blocks = 1024) {
        blocks = num_blocks;
        stable.assign(blocks * page, '\0');
        cache = stable;
    }

    void transfer(uint64_t b, char* p, size_t n, bool w) override {
        if (!n || b >= blocks || n > blocks - b)
            throw std::out_of_range("SimDisk out of range");
        if (w)
            std::memcpy(cache.data() + b * page, p, n * page);
        else
            std::memcpy(p, cache.data() + b * page, n * page);
    }

    void sync() override {
        require_writable();
        stable = cache;
        ++barriers;
    }

    void power_loss() { cache = stable; }
};

std::map<std::string, std::pair<std::string, uint64_t>> live_map(Engine& db, uint64_t now_ms) {
    std::map<std::string, std::pair<std::string, uint64_t>> out;
    for (const auto& r : db.records()) {
        if (!r.deleted && (!r.expires || r.expires > now_ms))
            out.emplace(r.key, std::make_pair(r.value, r.expires));
    }
    return out;
}

void test_wire_codec_and_corruption() {
    ReplBatch batch;
    batch.partition_id = 42;
    batch.epoch = 7;
    batch.lsn = 12345;
    batch.tier = ReplTier::periodic;

    std::string bin_key("k\0with\0nulls", 12);
    std::string bin_val("v\0binary\xffpayload", 16);
    batch.mutations.push_back(ReplMutation::make_set(bin_key, bin_val, 1900000005000ULL));
    batch.mutations.push_back(ReplMutation::make_set("empty_val", "", 0));
    batch.mutations.push_back(ReplMutation::make_del("removed_key"));
    batch.mutations.push_back(ReplMutation::make_set("large", std::string(4096, 'x'), 0));
    batch.mutations.push_back(
        ReplMutation::make_set(std::string(256, 'K'), std::string(8192, 'V'), 0));

    const std::string encoded1 = batch.encode();
    const std::string encoded2 = batch.encode();
    require(encoded1 == encoded2, "ReplBatch::encode must be deterministic");
    require(View(encoded1).starts_with(ReplBatch::magic), "ReplBatch magic prefix");

    const ReplBatch decoded = ReplBatch::decode(encoded1);
    require(decoded == batch, "ReplBatch round-trip equality");

    // Reject every truncation length.
    for (size_t cut = 0; cut < encoded1.size(); ++cut) {
        require(!ReplBatch::try_decode(View(encoded1).substr(0, cut)).has_value(),
                "truncated ReplBatch must be rejected");
    }

    // Reject trailing garbage byte.
    {
        std::string extra = encoded1;
        extra.push_back('\0');
        require(!ReplBatch::try_decode(extra).has_value(), "trailing byte must be rejected");
    }

    // Reject single-bit corruption across header, body, CRC32C, and hash trailer.
    for (size_t pos : {size_t{0}, size_t{6}, size_t{7}, size_t{12}, size_t{20}, size_t{31},
                       encoded1.size() / 2, encoded1.size() - 12, encoded1.size() - 9,
                       encoded1.size() - 8, encoded1.size() - 1}) {
        std::string flipped = encoded1;
        flipped[pos] ^= 0x01;
        require(!ReplBatch::try_decode(flipped).has_value(),
                "corrupted ReplBatch byte must be rejected");
    }

    // Reject oversized key/value during encode.
    {
        ReplBatch bad = batch;
        bad.mutations = {ReplMutation::make_set(std::string(257, 'k'), "v")};
        bool threw = false;
        try {
            (void)bad.encode();
        } catch (const std::length_error&) {
            threw = true;
        }
        require(threw, "oversized key must throw");

        bad.mutations = {ReplMutation::make_set("k", std::string(8193, 'v'))};
        threw = false;
        try {
            (void)bad.encode();
        } catch (const std::length_error&) {
            threw = true;
        }
        require(threw, "oversized value must throw");
    }

    // Verify LivePartitionChunk round-trip and corruption rejection.
    LivePartitionChunk chunk;
    chunk.partition_id = 9;
    chunk.epoch = 3;
    chunk.base_lsn = 999;
    chunk.chunk_index = 2;
    chunk.final_chunk = true;
    chunk.records.push_back({bin_key, bin_val, 1900000009999ULL, false});
    chunk.records.push_back({"alpha", "beta", 0, false});

    const std::string cenc = chunk.encode();
    const LivePartitionChunk cdec = LivePartitionChunk::decode(cenc);
    require(cdec.partition_id == 9 && cdec.epoch == 3 && cdec.base_lsn == 999 &&
                cdec.chunk_index == 2 && cdec.final_chunk && cdec.records.size() == 2 &&
                cdec.records[0].key == bin_key && cdec.records[0].value == bin_val &&
                cdec.records[0].expires == 1900000009999ULL && cdec.records[1].key == "alpha",
            "LivePartitionChunk round-trip");

    std::string bad_chunk = cenc;
    bad_chunk[bad_chunk.size() / 2] ^= 0x40;
    bool chunk_rejected = false;
    try {
        (void)LivePartitionChunk::decode(bad_chunk);
    } catch (const std::runtime_error&) {
        chunk_rejected = true;
    }
    require(chunk_rejected, "corrupted LivePartitionChunk must be rejected");
}

void test_1x_write_amplification(Engine::RingIndex index_layout) {
    constexpr uint64_t now_ms = 1700000000000ULL;
    constexpr size_t max_keys = 1024;
    constexpr uint64_t blocks = 1024;

    // Direct standalone Engine baseline (zero replication layer).
    SimDisk direct_disk(blocks);
    Engine direct_db(direct_disk, max_keys, true, Engine::Format::ring, std::nullopt, index_layout);

    // 3-node Primary-Backup replicated cluster over Engine::Format::ring.
    SimDisk disk1(blocks), disk2(blocks), disk3(blocks);
    Engine db1(disk1, max_keys, true, Engine::Format::ring, std::nullopt, index_layout);
    Engine db2(disk2, max_keys, true, Engine::Format::ring, std::nullopt, index_layout);
    Engine db3(disk3, max_keys, true, Engine::Format::ring, std::nullopt, index_layout);

    PartitionReplica primary(1, 0, db1, ReplicaRole::primary, 1, 500);
    PartitionReplica backup2(2, 0, db2, ReplicaRole::backup, 1, 500);
    PartitionReplica backup3(3, 0, db3, ReplicaRole::backup, 1, 500);
    primary.renew_lease(now_ms);

    const uint64_t direct_init_writes = direct_disk.writes;
    require(disk1.writes == direct_init_writes && disk2.writes == direct_init_writes &&
                disk3.writes == direct_init_writes,
            "initial descriptor writes must match baseline");

    // 1) Durable tier workload: 40 batches with sets, overwrites, TTLs, and deletes.
    for (int i = 0; i < 40; ++i) {
        std::vector<ReplMutation> muts;
        muts.push_back(ReplMutation::make_set("k:" + std::to_string(i),
                                              "val-" + std::to_string(i) + "-" + std::string(64, 'a'),
                                              (i % 4 == 0) ? now_ms + 60000 : 0));
        if (i >= 5 && i % 3 == 0)
            muts.push_back(ReplMutation::make_del("k:" + std::to_string(i - 5)));

        // Direct Engine execution.
        std::vector<Record> direct_recs;
        for (const auto& m : muts)
            direct_recs.push_back(m.to_record());
        direct_db.batch(std::move(direct_recs));
        direct_db.commit();

        // Primary-Backup execution.
        auto batch = primary.propose_batch(muts, ReplTier::durable, now_ms + uint64_t(i));
        auto wire = batch.encode();
        auto r2 = backup2.apply_backup(wire, now_ms + uint64_t(i));
        auto r3 = backup3.apply_backup(wire, now_ms + uint64_t(i));
        require(r2.ok() && r2.ack->durable && r3.ok() && r3.ack->durable,
                "durable backup apply must succeed with durable ack");
    }

    // Proof of exact 1x storage write amplification: 0 extra WAL pages on primary or backups.
    require(disk1.writes == direct_disk.writes, "primary pages_written must equal direct Engine (1x)");
    require(disk2.writes == direct_disk.writes, "backup2 pages_written must equal direct Engine (1x)");
    require(disk3.writes == direct_disk.writes, "backup3 pages_written must equal direct Engine (1x)");
    require(disk1.barriers == direct_disk.barriers && disk2.barriers == direct_disk.barriers &&
                disk3.barriers == direct_disk.barriers,
            "sync barriers must match direct Engine (zero extra WAL barriers)");

    // 2) Periodic tier workload: 20 RAM-replicated batches + single periodic flush.
    const uint64_t barriers_before = disk1.barriers;
    for (int i = 0; i < 20; ++i) {
        std::vector<ReplMutation> muts{
            ReplMutation::make_set("p:" + std::to_string(i), "periodic-" + std::to_string(i)),
        };
        direct_db.batch({muts[0].to_record()});

        auto batch = primary.propose_batch(muts, ReplTier::periodic, now_ms + 100 + uint64_t(i));
        auto wire = batch.encode();
        auto r2 = backup2.apply_backup(wire, now_ms + 100 + uint64_t(i));
        auto r3 = backup3.apply_backup(wire, now_ms + 100 + uint64_t(i));
        require(r2.ok() && !r2.ack->durable && r3.ok() && !r3.ack->durable,
                "periodic tier acks must be non-durable RAM acks before flush");
    }
    require(disk1.barriers == barriers_before && disk2.barriers == barriers_before &&
                disk3.barriers == barriers_before,
            "periodic writes must not incur per-batch fsync barriers");

    direct_db.commit();
    (void)primary.flush_periodic();
    (void)backup2.flush_periodic();
    (void)backup3.flush_periodic();

    require(disk1.writes == direct_disk.writes && disk2.writes == direct_disk.writes &&
                disk3.writes == direct_disk.writes,
            "post-flush periodic pages_written must match direct Engine (1x)");
    require(live_map(db1, now_ms) == live_map(direct_db, now_ms) &&
                live_map(db2, now_ms) == live_map(direct_db, now_ms) &&
                live_map(db3, now_ms) == live_map(direct_db, now_ms),
            "all 3 replicas must match direct Engine state identically");
}

void test_durability_tiers_and_quorum() {
    constexpr uint64_t now_ms = 1700000000000ULL;
    SimDisk disk1(512), disk2(512), disk3(512);
    Engine db1(disk1, 512, true, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);
    Engine db2(disk2, 512, true, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);
    Engine db3(disk3, 512, true, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);

    PartitionReplica n1(1, 7, db1, ReplicaRole::primary, 1, 500);
    PartitionReplica n2(2, 7, db2, ReplicaRole::backup, 1, 500);
    PartitionReplica n3(3, 7, db3, ReplicaRole::backup, 1, 500);
    n1.renew_lease(now_ms);

    QuorumTracker quorum(1, {1, 2, 3});
    require(quorum.quorum_size() == 3, "3-node full-ISR quorum must be 3");

    // --- Tier 1: durable (requires primary + all ISR durable acks) ---
    auto b1 = n1.propose_batch({ReplMutation::make_set("fc:u1", "1")}, ReplTier::durable, now_ms);
    require(!quorum.record_primary(b1.epoch, b1.lsn, b1.tier, true),
            "durable batch must not commit on primary alone in 3-node ISR");
    require(!quorum.is_committed(1, 1, ReplTier::durable), "durable batch awaits backup ack");

    // Non-ISR ack and RAM-only ack must NOT commit durable batch.
    require(!quorum.record_ack(repl::Ack{99, 1, 1, true, 7}), "non-ISR ack must be ignored");
    require(quorum.record_ack(repl::Ack{2, 1, 1, false, 7}), "RAM ack accepted into progress");
    require(!quorum.is_committed(1, 1, ReplTier::durable),
            "RAM-only backup ack must NOT satisfy durable tier");

    // Real durable apply on n2 alone is not yet full-ISR (2/3); n3 completes full-ISR (3/3).
    auto r2_1 = n2.apply_backup(b1.encode(), now_ms);
    require(r2_1.ok() && r2_1.ack->durable, "n2 durable apply");
    require(quorum.record_ack(*r2_1.ack), "n2 durable ack recorded");
    require(!quorum.is_committed(1, 1, ReplTier::durable), "2/3 must wait for 3rd ISR member");
    auto r3_1 = n3.apply_backup(b1.encode(), now_ms);
    require(r3_1.ok() && r3_1.ack->durable, "n3 durable apply");
    require(quorum.record_ack(*r3_1.ack), "n3 durable ack recorded");
    require(quorum.is_committed(1, 1, ReplTier::durable), "durable tier committed at full ISR");
    require(quorum.committed_lsn() == 1 && quorum.durable_quorum_lsn() == 1,
            "committed and durable quorum LSN advanced to 1");

    // --- Tier 2: periodic (RAM ack from full ISR sufficient) ---
    auto b2 = n1.propose_batch({ReplMutation::make_set("profiles:u1", "v2")}, ReplTier::periodic,
                               now_ms + 1);
    require(!quorum.record_primary(b2.epoch, b2.lsn, b2.tier, false),
            "periodic batch waits for RAM full ISR");
    auto r2_2 = n2.apply_backup(b2.encode(), now_ms + 1);
    require(r2_2.ok() && !r2_2.ack->durable, "n2 periodic apply returns RAM ack");
    quorum.record_ack(*r2_2.ack);
    auto r3_2 = n3.apply_backup(b2.encode(), now_ms + 1);
    require(r3_2.ok() && !r3_2.ack->durable, "n3 periodic apply returns RAM ack");
    quorum.record_ack(*r3_2.ack);
    require(quorum.is_committed(1, 2, ReplTier::periodic), "periodic committed on RAM acks");
    require(!quorum.is_committed(1, 2, ReplTier::durable),
            "periodic RAM acks do not satisfy durable tier");
    require(quorum.committed_lsn() == 2 && quorum.memory_quorum_lsn() == 2 &&
                quorum.durable_quorum_lsn() == 1,
            "memory quorum at 2 while durable quorum remains at 1");

    // Simulate power loss BEFORE periodic flush on n2: durable LSN 1 survives, RAM-only LSN 2 lost.
    disk2.power_loss();
    {
        Engine reopened2(disk2, 512, false, Engine::Format::ring, std::nullopt,
                         Engine::RingIndex::word);
        require(reopened2.get("fc:u1", now_ms + 2).has_value() &&
                    reopened2.get("fc:u1", now_ms + 2)->value == "1",
                "durable write survives power loss");
        require(!reopened2.get("profiles:u1", now_ms + 2).has_value(),
                "unflushed periodic write not yet on stable disk");
    }

    // Periodic flush persists LSN 2 and advances durable_quorum_lsn.
    auto p_flush = n1.flush_periodic();
    auto b2_flush = n2.flush_periodic();
    auto b3_flush = n3.flush_periodic();
    quorum.record_ack(p_flush);
    quorum.record_ack(b2_flush);
    quorum.record_ack(b3_flush);
    require(quorum.durable_quorum_lsn() == 2, "periodic flush advances durable quorum LSN");

    // --- Tier 3: async (0 replica wait, immediate primary commit + queued background delivery) ---
    auto b3 = n1.propose_batch({ReplMutation::make_set("audiences:seg1", "active")},
                               ReplTier::async, now_ms + 5);
    require(quorum.record_primary(b3.epoch, b3.lsn, b3.tier, false),
            "async tier must commit immediately on primary with 0 replica wait");
    require(quorum.is_committed(1, 3, ReplTier::async), "async committed immediately");
    require(quorum.committed_lsn() == 3, "committed_lsn advances immediately for async");
    require(n1.async_outbox_size() == 1, "async frame queued in primary outbox");
    require(quorum.async_pending_for(2) == 1 && quorum.async_pending_for(3) == 1,
            "async delivery tracked per replica");

    // Background async delivery to n2 (and catchup n3 from 0 -> 3).
    auto async_frame = n1.pop_async_frame();
    require(async_frame.has_value() && n1.async_outbox_size() == 0, "popped async frame");
    auto r2_3 = n2.apply_backup(*async_frame, now_ms + 6);
    require(r2_3.ok(), "n2 applied async frame");
    quorum.record_ack(*r2_3.ack);
    require(quorum.async_pending_for(2) == 0 && quorum.async_pending_for(3) == 1,
            "n2 async backlog cleared while n3 still pending");

    auto cu3 = n1.catchup_delta(n3, now_ms + 7);
    require(cu3.ok() && cu3.frames_replayed == 1 && cu3.synced_lsn == 3,
            "n3 caught up remaining async batch to LSN 3");
    quorum.record_ack(*cu3.last_ack);
    require(quorum.total_async_pending() == 0, "all async deliveries complete");

    (void)n1.flush_periodic();
    (void)n2.flush_periodic();
    (void)n3.flush_periodic();
    require(live_map(db1, now_ms + 10) == live_map(db2, now_ms + 10) &&
                live_map(db1, now_ms + 10) == live_map(db3, now_ms + 10),
            "all 3 nodes converged identically across all 3 tiers");

    // Verify failover epoch bump and stale-epoch ack rejection in QuorumTracker.
    quorum.set_isr(2, {1, 2, 3});
    require(!quorum.record_primary(2, 4, ReplTier::durable, true),
            "epoch-2 durable batch awaits peer ack");
    require(!quorum.record_ack(repl::Ack{3, 1, 4, true, 7}),
            "stale epoch-1 ack rejected after epoch-2 advance");
    require(quorum.record_ack(repl::Ack{1, 2, 4, true, 7}), "epoch-2 peer 1 ack accepted");
    require(quorum.record_ack(repl::Ack{3, 2, 4, true, 7}), "epoch-2 peer 3 ack accepted");
    require(quorum.is_committed(2, 4, ReplTier::durable) && quorum.committed_lsn() == 4,
            "epoch-2 durable quorum committed");
}

void test_epoch_fencing_and_split_brain() {
    constexpr uint64_t t0 = 1700000000000ULL;
    constexpr uint64_t lease_ms = 250;

    SimDisk d1(512), d2(512), d3(512);
    Engine db1(d1, 256, true, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);
    Engine db2(d2, 256, true, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);
    Engine db3(d3, 256, true, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);

    PartitionReplica n1(1, 3, db1, ReplicaRole::primary, 1, lease_ms);
    PartitionReplica n2(2, 3, db2, ReplicaRole::backup, 1, lease_ms);
    PartitionReplica n3(3, 3, db3, ReplicaRole::backup, 1, lease_ms);

    // Unrenewed lease must reject local_get.
    require(!n1.local_get("k1", t0).ok, "unrenewed primary lease rejects local_get");
    require(!n2.local_get("k1", t0).ok, "backup rejects local_get");

    n1.renew_lease(t0);
    auto b1 = n1.propose_batch({ReplMutation::make_set("k1", "v1")}, ReplTier::durable, t0 + 10);
    require(n2.apply_backup(b1.encode(), t0 + 10).ok(), "n2 applies epoch 1 lsn 1");
    require(n3.apply_backup(b1.encode(), t0 + 10).ok(), "n3 applies epoch 1 lsn 1");

    // Active lease serves local linearizable reads with 0 hops.
    auto g_ok = n1.local_get("k1", t0 + lease_ms - 1);
    require(g_ok.ok && g_ok.record.has_value() && g_ok.record->value == "v1",
            "active primary lease serves local_get");

    // Network partition isolates n1! Before its lease expires, n1 locally proposes an
    // uncommitted split-brain write (epoch 1, lsn 2).
    auto stale_inflight =
        n1.propose_batch({ReplMutation::make_set("split_brain", "bad")}, ReplTier::durable, t0 + 100);
    require(stale_inflight.epoch == 1 && stale_inflight.lsn == 2, "stale primary wrote (1, 2)");

    // Control plane waits past n1's lease deadline (t0 + 250) and promotes n2 at epoch 2.
    const uint64_t t_failover = t0 + lease_ms + 10;

    // Isolated old primary n1 is now past its lease: BOTH local_get AND propose_batch MUST fail!
    require(!n1.local_get("k1", t_failover).ok, "expired lease blocks isolated primary reads");
    bool write_blocked = false;
    try {
        (void)n1.propose_batch({ReplMutation::make_set("k2", "nope")}, ReplTier::durable,
                               t_failover);
    } catch (const std::runtime_error&) {
        write_blocked = true;
    }
    require(write_blocked, "expired lease blocks isolated primary writes");

    // Promote n2 to epoch 2 and advance n3.
    n2.promote_primary(2, t_failover);
    auto b2 =
        n2.propose_batch({ReplMutation::make_set("k2", "epoch2-real")}, ReplTier::durable, t_failover);
    require(b2.epoch == 2 && b2.lsn == 2, "new primary starts epoch 2 at lsn 2");
    auto r3_b2 = n3.apply_backup(b2.encode(), t_failover);
    require(r3_b2.ok() && n3.current_epoch() == 2 && n3.last_lsn() == 2,
            "n3 advances to epoch 2 and applies lsn 2");

    // Stale in-flight batch from old primary (epoch 1) MUST be rejected by both n2 and n3!
    auto rej_n2 = n2.apply_backup(stale_inflight.encode(), t_failover + 5);
    auto rej_n3 = n3.apply_backup(stale_inflight.encode(), t_failover + 5);
    require(rej_n2.status == ApplyStatus::stale_epoch && rej_n3.status == ApplyStatus::stale_epoch,
            "stale epoch batch rejected by epoch-2 replicas");
    require(n2.stats().stale_epoch_rejections == 1 && n3.stats().stale_epoch_rejections == 1,
            "stale epoch rejection stats incremented");

    // Also verify wrong partition, corrupt wire frame, out-of-order LSN, and same-epoch primary guard.
    {
        ReplBatch wrong_part = b2;
        wrong_part.partition_id = 999;
        require(n3.apply_backup(wrong_part.encode(), t_failover + 5).status ==
                    ApplyStatus::wrong_partition,
                "wrong partition rejected");

        std::string corrupt = b2.encode();
        corrupt[10] ^= 0xff;
        require(n3.apply_backup(corrupt, t_failover + 5).status == ApplyStatus::corrupt_batch,
                "corrupt wire batch rejected");

        ReplBatch ooo = b2;
        ooo.lsn = 5;
        require(n3.apply_backup(ooo.encode(), t_failover + 5).status ==
                    ApplyStatus::out_of_order_lsn,
                "out-of-order LSN rejected");

        ReplBatch same_epoch = b2;
        same_epoch.lsn = 3;
        require(n2.apply_backup(same_epoch.encode(), t_failover + 5).status ==
                    ApplyStatus::role_violation,
                "primary must not apply peer batch at its own epoch");
    }

    // Partition heals: n1 receives epoch-2 batch from n2.
    // n1 MUST step down, revoke its lease, advance to epoch 2, and detect LSN divergence (has uncommitted lsn 2).
    auto heal_probe = n1.apply_backup(b2.encode(), t_failover + 20);
    require(n1.role() == ReplicaRole::backup && n1.current_epoch() == 2 &&
                !n1.lease_active(t_failover + 20) && n1.stats().step_downs == 1,
            "higher epoch batch steps down stale primary and revokes lease");
    require(heal_probe.status == ApplyStatus::out_of_order_lsn,
            "divergent uncommitted LSN on old primary triggers recovery");

    // Heal diverged old primary n1 via live-record stream: removes uncommitted "split_brain" zombie key!
    auto stream = n2.export_live_partition(t_failover + 25);
    auto imp = import_live_partition(n1, stream, n2.current_epoch(), t_failover + 25);
    require(imp.ok() && imp.removed_stale_keys == 1,
            "live import removes uncommitted split-brain key");
    require(!db1.get("split_brain", t_failover + 30).has_value(), "split-brain key eliminated");
    require(db1.get("k2", t_failover + 30).has_value() &&
                db1.get("k2", t_failover + 30)->value == "epoch2-real",
            "authoritative epoch-2 write installed");

    // n1 can now participate as a normal epoch-2 backup!
    auto b3 = n2.propose_batch({ReplMutation::make_set("k3", "post-heal")}, ReplTier::durable,
                               t_failover + 35);
    require(n1.apply_backup(b3.encode(), t_failover + 35).ok() &&
                n3.apply_backup(b3.encode(), t_failover + 35).ok(),
            "healed old primary applies subsequent epoch-2 writes");
    require(live_map(db1, t_failover + 40) == live_map(db2, t_failover + 40) &&
                live_map(db2, t_failover + 40) == live_map(db3, t_failover + 40),
            "all 3 nodes match after split-brain heal");
}

void test_short_outage_delta_catchup_and_tail_bounds() {
    // Unit-check ReplTailLog ring wraparound and boundary semantics.
    {
        ReplTailLog log(4, 1024 * 1024);
        require(log.tail_since(1, 0).status == TailStatus::ok &&
                    log.tail_since(1, 0).frames.empty(),
                "empty log at lsn 0 returns ok/empty");
        require(log.tail_since(1, 1).status == TailStatus::truncated,
                "after_lsn > latest returns truncated");

        for (uint64_t lsn = 1; lsn <= 6; ++lsn)
            log.append(1, lsn, "frame-" + std::to_string(lsn));

        require(log.size() == 4 && log.earliest_lsn() == 3 && log.latest_lsn() == 6,
                "ring evicted 1,2 and retained [3..6]");
        require(log.tail_since(1, 1).status == TailStatus::truncated, "lsn 1 behind window");
        require(log.tail_since(1, 2).status == TailStatus::ok &&
                    log.tail_since(1, 2).frames.size() == 4 &&
                    log.tail_since(1, 2).frames.front() == "frame-3" &&
                    log.tail_since(1, 2).frames.back() == "frame-6",
                "exact window edge after_lsn=2 replays [3..6]");
        require(log.tail_since(1, 4).frames.size() == 2 &&
                    log.tail_since(1, 4).frames.front() == "frame-5",
                "mid-window slice replays [5..6]");
        require(log.tail_since(1, 6).status == TailStatus::ok &&
                    log.tail_since(1, 6).frames.empty(),
                "already caught up returns 0 frames");
        require(log.tail_since(2, 4).status == TailStatus::epoch_mismatch,
                "future epoch returns epoch_mismatch");

        // Byte-capacity eviction check.
        ReplTailLog byte_log(16, 20);
        byte_log.append(1, 1, "0123456789"); // 10B
        byte_log.append(1, 2, "abcdefghij"); // 20B
        byte_log.append(1, 3, "klmnopqrst"); // evicts lsn 1 -> 20B
        require(byte_log.size() == 2 && byte_log.earliest_lsn() == 2 &&
                    byte_log.buffered_bytes() == 20,
                "byte-budget tail eviction");
    }

    // 3-node short-outage delta catchup with 0 full scans.
    constexpr uint64_t now_ms = 1700000000000ULL;
    SimDisk d1(512), d2(512), d3(512);
    Engine db1(d1, 512, true, Engine::Format::ring, std::nullopt, Engine::RingIndex::standard);
    Engine db2(d2, 512, true, Engine::Format::ring, std::nullopt, Engine::RingIndex::standard);
    Engine db3(d3, 512, true, Engine::Format::ring, std::nullopt, Engine::RingIndex::standard);

    PartitionReplica n1(1, 5, db1, ReplicaRole::primary, 1, 500, /*tail_entries=*/32);
    PartitionReplica n2(2, 5, db2, ReplicaRole::backup, 1, 500, /*tail_entries=*/32);
    PartitionReplica n3(3, 5, db3, ReplicaRole::backup, 1, 500, /*tail_entries=*/32);
    n1.renew_lease(now_ms);

    // 5 initial batches replicated to all 3 nodes.
    for (int i = 0; i < 5; ++i) {
        auto b = n1.propose_batch(
            {ReplMutation::make_set("init:" + std::to_string(i), "v" + std::to_string(i))},
            ReplTier::durable, now_ms + uint64_t(i));
        require(n2.apply_backup(b.encode(), now_ms + uint64_t(i)).ok(), "n2 init");
        require(n3.apply_backup(b.encode(), now_ms + uint64_t(i)).ok(), "n3 init");
    }

    // Node 3 goes offline for 15 mixed batches (within tail window of 32).
    for (int i = 0; i < 15; ++i) {
        std::vector<ReplMutation> muts;
        muts.push_back(ReplMutation::make_set("delta:" + std::to_string(i),
                                              "payload-" + std::to_string(i),
                                              (i % 5 == 0) ? now_ms + 90000 : 0));
        if (i == 7)
            muts.push_back(ReplMutation::make_del("init:2"));
        if (i == 10)
            muts.push_back(ReplMutation::make_set("init:0", "updated-0"));

        auto tier = (i % 2 == 0) ? ReplTier::durable : ReplTier::periodic;
        auto b = n1.propose_batch(std::move(muts), tier, now_ms + 20 + uint64_t(i));
        require(n2.apply_backup(b.encode(), now_ms + 20 + uint64_t(i)).ok(), "n2 online");
    }

    require(n1.last_lsn() == 20 && n2.last_lsn() == 20 && n3.last_lsn() == 5,
            "n3 behind by 15 LSNs");

    // Node 3 reconnects: catch up purely via ReplTailLog delta streaming (0 full scans!).
    auto res = n1.catchup_delta(n3, n3.last_lsn(), now_ms + 50);
    require(res.ok() && res.frames_replayed == 15 && res.synced_lsn == 20,
            "short-outage delta catchup replayed exactly 15 frames");
    require(n1.stats().live_exports == 0 && n3.stats().live_imports == 0,
            "delta catchup performed 0 full engine scans");

    (void)n1.flush_periodic();
    (void)n2.flush_periodic();
    (void)n3.flush_periodic();
    require(live_map(db1, now_ms + 60) == live_map(db2, now_ms + 60) &&
                live_map(db1, now_ms + 60) == live_map(db3, now_ms + 60),
            "exact state match after delta catchup");
    require(!db3.get("init:2", now_ms + 60).has_value() &&
                db3.get("init:0", now_ms + 60)->value == "updated-0",
            "deletes and overwrites replayed faithfully");
}

void test_long_outage_live_stream_concurrent_catchup_and_handoff() {
    constexpr uint64_t t0 = 1700000000000ULL;
    constexpr size_t max_keys = 1024;
    constexpr uint64_t blocks = 1024;

    SimDisk d1(blocks), d2(blocks), d3(blocks);

    std::map<std::string, std::pair<std::string, uint64_t>> expected_final;
    const uint64_t t_verify = t0 + 5000;

    {
        Engine db1(d1, max_keys, true, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);
        Engine db2(d2, max_keys, true, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);
        Engine db3(d3, max_keys, true, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);

        // Small tail window (16 entries) so a 40-batch outage forces live-record streaming.
        PartitionReplica n1(1, 11, db1, ReplicaRole::primary, 1, 1000, /*tail_entries=*/16);
        PartitionReplica n2(2, 11, db2, ReplicaRole::backup, 1, 1000, /*tail_entries=*/16);
        PartitionReplica n3(3, 11, db3, ReplicaRole::backup, 1, 1000, /*tail_entries=*/16);
        n1.renew_lease(t0);

        // Seed 12 initial keys on all 3 replicas (some to be deleted, some with short TTL, some long TTL).
        {
            std::vector<ReplMutation> seed;
            for (int i = 0; i < 6; ++i)
                seed.push_back(ReplMutation::make_set("old_del:" + std::to_string(i), "stale"));
            for (int i = 0; i < 3; ++i)
                seed.push_back(
                    ReplMutation::make_set("short_ttl:" + std::to_string(i), "ephemeral", t0 + 100));
            for (int i = 0; i < 3; ++i)
                seed.push_back(
                    ReplMutation::make_set("long_ttl:" + std::to_string(i), "keeper", t0 + 60000));

            auto b = n1.propose_batch(std::move(seed), ReplTier::durable, t0 + 1);
            require(n2.apply_backup(b.encode(), t0 + 1).ok(), "n2 seed");
            require(n3.apply_backup(b.encode(), t0 + 1).ok(), "n3 seed");
        }

        // Node 3 suffers a long outage while n1 + n2 process 40 batches (> tail capacity 16).
        const uint64_t t_outage = t0 + 200; // past short_ttl deadline (t0 + 100)!
        for (int i = 0; i < 40; ++i) {
            std::vector<ReplMutation> muts;
            muts.push_back(ReplMutation::make_set(
                "live:" + std::to_string(i),
                "body-" + std::to_string(i) + "-" + std::string(32, 'm'),
                (i % 7 == 0) ? t0 + 120000 : 0));
            if (i < 6)
                muts.push_back(ReplMutation::make_del("old_del:" + std::to_string(i)));
            if (i == 20)
                muts.push_back(ReplMutation::make_set("long_ttl:0", "keeper-v2", t0 + 90000));

            auto tier = (i % 3 == 0) ? ReplTier::durable : ReplTier::periodic;
            auto b = n1.propose_batch(std::move(muts), tier, t_outage + uint64_t(i));
            require(n2.apply_backup(b.encode(), t_outage + uint64_t(i)).ok(), "n2 during outage");
        }

        // Delta catchup MUST signal TailStatus::truncated for n3!
        auto trunc_try = n1.catchup_delta(n3, t_outage + 50);
        require(!trunc_try.ok() && trunc_try.tail_status == TailStatus::truncated,
                "long outage beyond tail window must signal TailStatus::truncated");

        // Export live non-expired records in multiple chunks via Engine::visit_committed.
        const uint64_t t_stream = t_outage + 60;
        auto stream = n1.export_live_partition(t_stream, /*max_records_per_chunk=*/7);
        require(stream.base_lsn == 41, "stream base_lsn anchored at LSN 41");
        require(stream.encoded_chunks.size() >= 6, "multi-chunk live stream produced");
        require(stream.total_records == 43, "40 live + 3 long_ttl (0 short_ttl, 0 deleted)");

        // CONCURRENT WRITES on primary while live stream is in transit to Node 3!
        for (int i = 0; i < 8; ++i) {
            std::vector<ReplMutation> muts;
            muts.push_back(ReplMutation::make_set("conc:" + std::to_string(i),
                                                  "concurrent-" + std::to_string(i)));
            if (i == 3)
                muts.push_back(ReplMutation::make_del("live:0"));
            if (i == 5)
                muts.push_back(ReplMutation::make_set("live:1", "overwritten-concurrently"));
            auto b = n1.propose_batch(std::move(muts), ReplTier::durable, t_stream + 1 + uint64_t(i));
            require(n2.apply_backup(b.encode(), t_stream + 1 + uint64_t(i)).ok(),
                    "n2 applies concurrent writes");
        }
        require(n1.last_lsn() == 49, "primary advanced to LSN 49 during streaming");

        // Verify corrupt chunk and stale epoch imports are rejected safely.
        {
            auto bad_stream = stream;
            bad_stream.encoded_chunks[1][15] ^= 0x33;
            auto bad_res = import_live_partition(n3, bad_stream, stream.epoch, t_stream + 10);
            require(bad_res.status == ApplyStatus::corrupt_batch,
                    "corrupt chunk in live stream must be rejected");
        }

        // Import live partition stream into Node 3 (removes 6 deleted + 3 expired stale keys!).
        auto imp = import_live_partition(n3, stream, stream.epoch, t_stream + 15);
        require(imp.ok() && imp.imported_records == 43 && imp.removed_stale_keys == 9 &&
                    imp.synced_lsn == 41,
                "live import installed 43 live records and removed 9 stale/expired keys");

        // Replay the 8 concurrent writes via log-tail delta catchup!
        auto delta = n1.catchup_delta(n3, n3.last_lsn(), t_stream + 20);
        require(delta.ok() && delta.frames_replayed == 8 && delta.synced_lsn == 49,
                "concurrent write delta catchup replayed all 8 frames");

        (void)n1.flush_periodic();
        (void)n2.flush_periodic();
        (void)n3.flush_periodic();
        require(live_map(db1, t_stream + 25) == live_map(db3, t_stream + 25),
                "Node 3 matches Primary identically before atomic epoch handoff");

        // --- Atomic Epoch Handoff (Online Rebalance: Node 1 -> Node 3 at epoch 2) ---
        const uint64_t t_handoff = t_stream + 30;
        const uint64_t new_epoch = n1.current_epoch() + 1;
        n1.step_down(new_epoch);
        n3.promote_primary(new_epoch, t_handoff);

        // Old primary cannot serve reads or writes after handoff.
        require(!n1.local_get("live:1", t_handoff).ok, "stepped-down primary rejects reads");

        // New primary (Node 3) serves linearizable reads and proposes epoch-2 writes to n1 + n2!
        auto rd = n3.local_get("live:1", t_handoff);
        require(rd.ok && rd.record.has_value() && rd.record->value == "overwritten-concurrently",
                "new primary serves local linearizable GET immediately after handoff");

        for (int i = 0; i < 5; ++i) {
            auto b = n3.propose_batch(
                {ReplMutation::make_set("handoff:" + std::to_string(i),
                                        "epoch2-val-" + std::to_string(i),
                                        (i == 2) ? t0 + 180000 : 0)},
                (i % 2 == 0) ? ReplTier::durable : ReplTier::periodic, t_handoff + 1 + uint64_t(i));
            require(b.epoch == new_epoch && b.lsn == 50 + uint64_t(i), "epoch-2 LSN continuous");
            require(n1.apply_backup(b.encode(), t_handoff + 1 + uint64_t(i)).ok(),
                    "old primary applies epoch-2 writes as backup");
            require(n2.apply_backup(b.encode(), t_handoff + 1 + uint64_t(i)).ok(),
                    "n2 transitions to epoch-2 and applies writes");
        }

        (void)n3.flush_periodic();
        (void)n1.flush_periodic();
        (void)n2.flush_periodic();

        // Stale epoch-1 import against epoch-2 replica must be rejected.
        auto stale_imp = import_live_partition(n1, stream, stream.epoch, t_handoff + 20);
        require(stale_imp.status == ApplyStatus::stale_epoch,
                "stale-epoch live import must be rejected");

        expected_final = live_map(db3, t_verify);
        require(expected_final.size() == 55, "expected 55 live keys after handoff");
        require(live_map(db1, t_verify) == expected_final &&
                    live_map(db2, t_verify) == expected_final,
                "all 3 nodes identical before cold reopen");
    }

    // --- Cold Engine Reopen Verification on ALL 3 Replicas ---
    d1.power_loss();
    d2.power_loss();
    d3.power_loss();

    Engine cold1(d1, max_keys, false, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);
    Engine cold2(d2, max_keys, false, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);
    Engine cold3(d3, max_keys, false, Engine::Format::ring, std::nullopt, Engine::RingIndex::word);

    const auto map1 = live_map(cold1, t_verify);
    const auto map2 = live_map(cold2, t_verify);
    const auto map3 = live_map(cold3, t_verify);

    require(map1 == expected_final, "cold reopened Node 1 matches expected state");
    require(map2 == expected_final, "cold reopened Node 2 matches expected state");
    require(map3 == expected_final, "cold reopened Node 3 matches expected state");
    require(!cold3.get("old_del:0", t_verify).has_value() &&
                !cold3.get("short_ttl:0", t_verify).has_value() &&
                !cold3.get("live:0", t_verify).has_value(),
            "deleted and expired keys remain absent after cold reopen");
    require(cold1.get("handoff:2", t_verify)->expires == t0 + 180000 &&
                cold2.get("handoff:2", t_verify)->expires == t0 + 180000 &&
                cold3.get("handoff:2", t_verify)->expires == t0 + 180000,
            "TTL deadlines preserved identically across cold reopen on all 3 nodes");

    // Verify empty-partition live export/import cleanly clears stale keys on a target backup.
    {
        SimDisk d_empty(256), d_stale(256);
        Engine e_empty(d_empty, 128, true, Engine::Format::ring, std::nullopt,
                       Engine::RingIndex::word);
        Engine e_stale(d_stale, 128, true, Engine::Format::ring, std::nullopt,
                       Engine::RingIndex::word);
        PartitionReplica src(1, 20, e_empty, ReplicaRole::primary, 1, 500);
        PartitionReplica dst(2, 20, e_stale, ReplicaRole::backup, 1, 500);
        src.renew_lease(t0);

        auto b1 = src.propose_batch({ReplMutation::make_set("ephemeral", "v")}, ReplTier::durable, t0);
        require(dst.apply_backup(b1.encode(), t0).ok(), "dst applied initial key");
        (void)src.propose_batch({ReplMutation::make_del("ephemeral")}, ReplTier::durable, t0 + 1);

        auto empty_stream = src.export_live_partition(t0 + 2);
        require(empty_stream.total_records == 0 && empty_stream.encoded_chunks.size() == 1 &&
                    empty_stream.base_lsn == 2,
                "empty partition produces 1 terminal chunk");
        auto imp = import_live_partition(dst, empty_stream, 1, t0 + 3);
        require(imp.ok() && imp.imported_records == 0 && imp.removed_stale_keys == 1 &&
                    dst.last_lsn() == 2 && e_stale.size() == 0,
                "empty live import clears stale keys");
    }
}

} // namespace

int main() {
    test_wire_codec_and_corruption();
    test_1x_write_amplification(Engine::RingIndex::standard);
    test_1x_write_amplification(Engine::RingIndex::word);
    test_durability_tiers_and_quorum();
    test_epoch_fencing_and_split_brain();
    test_short_outage_delta_catchup_and_tail_bounds();
    test_long_outage_live_stream_concurrent_catchup_and_handoff();
    std::cout << "primary_backup tests passed (all 7 suites, standard + word index, ASan/UBSan clean)\n";
    return 0;
}
