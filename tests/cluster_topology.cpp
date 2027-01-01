// SPDX-License-Identifier: BUSL-1.1
#include "cluster_topology.hpp"
#include "group0.hpp"
#include "rebalance.hpp"
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>

using namespace tower;
using namespace tower::cluster;

namespace {

void require(bool cond, const char* msg) {
    if (!cond)
        throw std::runtime_error(msg);
}

void check_slot_partitioning() {
    for (size_t g : {1UL, 2UL, 4UL, 8UL, 16UL, 64UL}) {
        ClusterTopology topo(g, 17000, {"10.0.0.1", "10.0.0.2", "10.0.0.3"});
        auto ranges = topo.ranges();
        require(ranges.size() == g, "expected one range per group");
        require(ranges.front().start == 0, "range must start at 0");
        require(ranges.back().end == 65535, "range must end at 65535");
        size_t covered = 0;
        for (size_t i = 0; i < ranges.size(); ++i) {
            require(ranges[i].group == i, "range group order mismatch");
            if (i)
                require(ranges[i].start == ranges[i - 1].end + 1, "non-contiguous ranges");
            covered += size_t(ranges[i].end - ranges[i].start) + 1;
        }
        require(covered == total_slots, "total slots mismatch");
    }

    // Verify port layout backward compatibility with single-group tests/cluster.py.
    require(raft_port(17000, 0, 1) == 17001, "group 0 voter 1 port");
    require(raft_port(17000, 0, 3) == 17003, "group 0 voter 3 port");
    require(client_port(17000, 1) == 17011, "client port 1");
    require(client_port(17000, 3) == 17013, "client port 3");
    require(raft_port(17000, 1, 1) == 17017, "group 1 voter 1 port");
    require(raft_port(17000, 3, 3) == 17051, "group 3 voter 3 port");
}

void check_moved_and_cluster_slots() {
    ClusterTopology topo(4, 18000, {"10.1.0.1", "10.1.0.2", "10.1.0.3"});
    require(topo.moved_reply(42, 2) == "-MOVED 42 10.1.0.2:18012\r\n", "moved reply format");
    require(topo.moved_reply(42, 0).starts_with("-TRYAGAIN"), "unknown leader fallback");

    // Reassign a slot and verify epoch monotonicity and split range.
    uint16_t slot = slot_of("user:alpha");
    uint8_t src = topo.group_of_slot(slot);
    uint8_t dst = static_cast<uint8_t>((src + 1) % 4);
    require(!topo.reassign_slot(slot, dst, 1), "stale epoch rejected");
    require(topo.reassign_slot(slot, dst, 2), "epoch advance accepted");
    require(topo.epoch == 2, "epoch updated");
    require(topo.group_of_key("user:alpha") == dst, "key routed to dst group");

    auto slots_resp = topo.cluster_slots_resp({1, 2, 3, 1});
    require(slots_resp.starts_with("*"), "CLUSTER SLOTS array header");
    require(slots_resp.find("10.1.0.2") != std::string::npos, "CLUSTER SLOTS host");
    require(slots_resp.find("g1-n2") != std::string::npos, "CLUSTER SLOTS node id");

    // Serialize / restore topology map.
    auto bytes = topo.serialize_map();
    ClusterTopology restored(4, 18000);
    View v(bytes);
    restored.restore_map(v);
    require(v.empty(), "topology map fully consumed");
    require(restored.epoch == 2, "restored epoch");
    require(restored.group_of_slot(slot) == dst, "restored slot group");
}

void check_leader_lease() {
    LeaderLease lease(250);
    require(!lease.active(1, true, 1000), "unrenewed lease inactive");
    lease.renew(1, 1000);
    require(lease.active(1, true, 1000), "lease active at start");
    require(lease.active(1, true, 1249), "lease active before expiry");
    require(!lease.active(1, true, 1250), "lease expired");
    require(!lease.active(1, false, 1100), "non-leader inactive");
    require(!lease.active(2, true, 1100), "new term invalidates lease");

    lease.renew(2, 2000);
    require(lease.active(2, true, 2100), "renewed lease active");
    lease.revoke();
    require(!lease.active(2, true, 2100), "revoked lease inactive");

    LeaderLease disabled(0);
    disabled.renew(1, 1000);
    require(!disabled.active(1, true, 1000), "disabled lease inactive");
}

void check_slot_transfer_codec() {
    std::string k1 = "mig:0";
    uint16_t target_slot = slot_of(k1);
    std::string k2;
    for (int i = 1; i < 500000; ++i) {
        std::string cand = "mig:" + std::to_string(i);
        if (slot_of(cand) == target_slot) {
            k2 = cand;
            break;
        }
    }
    require(!k2.empty(), "found second key in same slot");

    SlotTransfer tx;
    tx.slot = target_slot;
    tx.src_group = 0;
    tx.dst_group = 3;
    tx.new_epoch = 7;
    tx.records.push_back({k1, "value-one", 0, false});
    tx.records.push_back({k2, std::string(1024, 'z'), 1900000000000ULL, false});

    auto encoded = tx.encode();
    auto decoded = SlotTransfer::decode(encoded);
    require(decoded.slot == tx.slot, "decoded slot");
    require(decoded.src_group == 0 && decoded.dst_group == 3, "decoded groups");
    require(decoded.new_epoch == 7, "decoded epoch");
    require(decoded.records.size() == 2, "decoded record count");
    require(decoded.records[0].key == k1 && decoded.records[0].value == "value-one" &&
                decoded.records[0].expires == 0,
            "decoded record 0");
    require(decoded.records[1].key == k2 && decoded.records[1].value == std::string(1024, 'z') &&
                decoded.records[1].expires == 1900000000000ULL,
            "decoded record 1");

    // Flip a byte and confirm checksum rejection.
    auto corrupt = encoded;
    corrupt[corrupt.size() / 2] ^= 0x5a;
    bool rejected = false;
    try {
        (void)SlotTransfer::decode(corrupt);
    } catch (const std::runtime_error&) {
        rejected = true;
    }
    require(rejected, "corrupt payload rejected");

    // Verify wrong-slot key rejection.
    SlotTransfer bad = tx;
    bad.slot = static_cast<uint16_t>((target_slot + 1) & 0xffff);
    bool slot_rejected = false;
    try {
        (void)SlotTransfer::decode(bad.encode());
    } catch (const std::runtime_error&) {
        slot_rejected = true;
    }
    require(slot_rejected, "wrong-slot key rejected");
}

void check_command_classifiers() {
    require(is_read_only_command("GET"), "GET read-only");
    require(is_read_only_command("MGET"), "MGET read-only");
    require(is_read_only_command("PTTL"), "PTTL read-only");
    require(is_read_only_command("TOWER.SLOT"), "TOWER.SLOT read-only");
    require(!is_read_only_command("SET"), "SET mutating");
    require(!is_read_only_command("DEL"), "DEL mutating");
    require(!is_read_only_command("INCR"), "INCR mutating");
    require(!is_read_only_command("TOWER.MOVE"), "TOWER.MOVE mutating");
    require(is_keyed_command("GET") && is_keyed_command("SET") && is_keyed_command("TOWER.GROUP"),
            "keyed commands");
    require(!is_keyed_command("PING") && !is_keyed_command("ROLE") && !is_keyed_command("INFO"),
            "non-keyed commands");
}

void check_rebalance_parsers() {
    auto ep = rebalance::parse_moved_redirect("MOVED 12345 10.79.0.12:17012");
    require(ep.has_value() && ep->host == "10.79.0.12" && ep->port == 17012, "parse MOVED redirect");
    require(!rebalance::parse_moved_redirect("TRYAGAIN contact leader").has_value(), "ignore TRYAGAIN");
    require(!rebalance::parse_moved_redirect("MOVED 12345 bad").has_value(), "reject malformed MOVED");

    ClusterTopology topo(4, 17000, {"10.0.0.1", "10.0.0.2", "10.0.0.3"});
    auto sum = topo.summary({2, 3, 1, 2});
    auto parsed = rebalance::parse_topology_summary(sum);
    require(parsed.epoch == 1 && parsed.group_count == 4, "parsed topology header");
    require(parsed.slot_group[0] == 0 && parsed.slot_group[16384] == 1 &&
                parsed.slot_group[32768] == 2 && parsed.slot_group[65535] == 3,
            "parsed slot ranges");

    // Populate leaders from synthetic CLUSTER SLOTS RespValue array.
    rebalance::RespValue slots;
    slots.kind = rebalance::RespValue::Kind::array;
    for (size_t g = 0; g < 4; ++g) {
        rebalance::RespValue entry;
        entry.kind = rebalance::RespValue::Kind::array;
        rebalance::RespValue s, e, leader, h, p;
        s.kind = e.kind = p.kind = rebalance::RespValue::Kind::integer;
        s.number = static_cast<int64_t>(g * 16384);
        e.number = static_cast<int64_t>((g + 1) * 16384 - 1);
        h.kind = rebalance::RespValue::Kind::bulk;
        h.text = "10.0.0." + std::to_string((g % 3) + 1);
        p.number = 17011 + static_cast<int64_t>(g % 3);
        leader.kind = rebalance::RespValue::Kind::array;
        leader.items = {h, p};
        entry.items = {s, e, leader};
        slots.items.push_back(std::move(entry));
    }
    rebalance::populate_leaders_from_cluster_slots(slots, parsed);
    require(parsed.group_leaders[0].host == "10.0.0.1" && parsed.group_leaders[0].port == 17011, "leader 0");
    require(parsed.group_leaders[2].host == "10.0.0.3" && parsed.group_leaders[2].port == 17013, "leader 2");

    auto wire = rebalance::encode_command({"PING", "hi"});
    require(wire == "*2\r\n$4\r\nPING\r\n$2\r\nhi\r\n", "RESP command encoding");
}

void check_crc16_16384_slots() {
    require(slot_count(SlotScheme::hash65536) == 65536, "hash65536 slot count");
    require(slot_count(SlotScheme::crc16_16384) == 16384, "crc16_16384 slot count");

    // Official CRC16-CCITT (XMODEM) and Redis Cluster test vectors.
    static_assert(crc16_xmodem("123456789") == 0x31C3u);
    static_assert(crc16_xmodem("") == 0x0000u);
    require(crc16_xmodem("123456789") == 0x31C3u, "CRC16-XMODEM check vector");
    require(slot_of("123456789", SlotScheme::crc16_16384) == 12739, "123456789 Redis slot");
    require(slot_of("", SlotScheme::crc16_16384) == 0, "empty key Redis slot");
    require(slot_of("foo", SlotScheme::crc16_16384) == 12182, "foo Redis slot");
    require(slot_of("bar", SlotScheme::crc16_16384) == 5061, "bar Redis slot");
    require(slot_of("hello", SlotScheme::crc16_16384) == 866, "hello Redis slot");

    // Default slot_of remains hash65536 for backward compatibility.
    require(slot_of("123456789") == slot_of("123456789", SlotScheme::hash65536),
            "default slot_of uses hash65536");

    // Standard Redis Cluster {hash_tag} extraction rules.
    require(hash_tag("{user1000}.following") == "user1000", "basic hash tag");
    require(slot_of("{user1000}.following", SlotScheme::crc16_16384) ==
                slot_of("{user1000}.followers", SlotScheme::crc16_16384),
            "matching hash tags produce identical slots");
    require(slot_of("{user1000}.following", SlotScheme::crc16_16384) ==
                slot_of("user1000", SlotScheme::crc16_16384),
            "hash tag slot equals bare tag slot");

    // Empty {} must fall back to hashing the entire key (not a later {bar}).
    require(hash_tag("foo{}{bar}") == "foo{}{bar}", "empty {} falls back to whole key");
    require(slot_of("foo{}{bar}", SlotScheme::crc16_16384) ==
                (crc16_xmodem("foo{}{bar}") & 16383u),
            "empty {} slot uses whole key");
    require(slot_of("foo{}{bar}", SlotScheme::crc16_16384) !=
                slot_of("bar", SlotScheme::crc16_16384),
            "empty {} does not skip to later tag");
    require(hash_tag("{}") == "{}", "bare {} falls back to whole key");
    require(slot_of("{}", SlotScheme::crc16_16384) == (crc16_xmodem("{}") & 16383u),
            "bare {} slot");

    // Nested braces, multiple tags, unclosed brace, and stray closing brace before '{'.
    require(hash_tag("foo{{bar}}zap") == "{bar", "nested braces tag");
    require(slot_of("foo{{bar}}zap", SlotScheme::crc16_16384) ==
                slot_of("{bar", SlotScheme::crc16_16384),
            "nested braces slot");
    require(hash_tag("foo{bar}{zap}") == "bar", "first tag wins");
    require(hash_tag("foo{unclosed") == "foo{unclosed", "unclosed brace falls back");
    require(hash_tag("a}b{tag}c") == "tag", "closing brace before opening brace ignored");

    // ClusterTopology with crc16_16384 scheme.
    for (size_t g : {1UL, 2UL, 4UL, 8UL, 16UL, 64UL}) {
        ClusterTopology topo(g, 19000, {"10.2.0.1", "10.2.0.2", "10.2.0.3"},
                             SlotScheme::crc16_16384);
        require(topo.scheme == SlotScheme::crc16_16384, "scheme stored");
        require(topo.num_slots() == 16384, "16384 slots allocated");
        auto r = topo.slot_ranges();
        require(r.size() == g, "one range per group");
        require(r.front().start == 0 && r.back().end == 16383, "0..16383 bounds");
        size_t covered = 0;
        for (size_t i = 0; i < r.size(); ++i) {
            if (i)
                require(r[i].start == r[i - 1].end + 1, "contiguous crc16 ranges");
            covered += size_t(r[i].end - r[i].start) + 1;
        }
        require(covered == 16384, "full 16384 slot coverage");
    }

    ClusterTopology topo(4, 19000, {"10.2.0.1", "10.2.0.2", "10.2.0.3"}, SlotScheme::crc16_16384);
    require(topo.group_of_key("{user1000}.following") == topo.group_of_key("{user1000}.followers"),
            "co-located hash tag keys route to same group");
    require(topo.moved_error(12739, 3) == "-MOVED 12739 10.2.0.3:19013\r\n",
            "moved_error CRC16 slot");

    bool oob_moved = false;
    try {
        (void)topo.moved_error(16384, 1);
    } catch (const std::out_of_range&) {
        oob_moved = true;
    }
    require(oob_moved, "moved_error rejects slot >= 16384 for crc16_16384");

    bool oob_reassign = false;
    try {
        (void)topo.reassign_slot(16384, 1, 2);
    } catch (const std::out_of_range&) {
        oob_reassign = true;
    }
    require(oob_reassign, "reassign_slot rejects slot >= 16384 for crc16_16384");

    uint16_t s = topo.slot_for_key("{user1000}.following");
    uint8_t dst = static_cast<uint8_t>((topo.group_of_slot(s) + 1) % 4);
    require(topo.reassign_slot(s, dst, 2), "reassign CRC16 slot");
    require(topo.group_of_key("{user1000}.followers") == dst, "reassigned hash tag key routed");

    auto sum = topo.summary({1, 2, 3, 1});
    require(sum.find("scheme=crc16_16384 slots=16384") != std::string::npos,
            "summary includes crc16_16384 scheme");
    auto cs = topo.cluster_slots_resp({1, 2, 3, 1});
    require(cs.find(":16383\r\n") != std::string::npos, "CLUSTER SLOTS ends at 16383");
    require(cs.find(":65535\r\n") == std::string::npos, "CLUSTER SLOTS has no 65535 in CRC16 mode");

    auto map_bytes = topo.serialize_map();
    require(map_bytes.size() == 16 + 16384, "serialized CRC16 map size");
    ClusterTopology restored(4, 19000, {"10.2.0.1", "10.2.0.2", "10.2.0.3"},
                             SlotScheme::crc16_16384);
    View mv(map_bytes);
    restored.restore_map(mv);
    require(mv.empty() && restored.epoch == 2 && restored.group_of_slot(s) == dst,
            "restored CRC16 topology map");

    // SlotTransfer validation under crc16_16384.
    SlotTransfer tx;
    tx.scheme = SlotScheme::crc16_16384;
    tx.slot = slot_of("{user1000}.following", SlotScheme::crc16_16384);
    tx.src_group = 0;
    tx.dst_group = 2;
    tx.new_epoch = 9;
    tx.records.push_back({"{user1000}.following", "a", 0, false});
    tx.records.push_back({"{user1000}.followers", "b", 123456789ULL, false});
    auto encoded = tx.encode();
    require(encoded.starts_with("TWRXFER2"), "CRC16 transfer uses TWRXFER2");

    auto dec = SlotTransfer::decode(encoded);
    require(dec.scheme == SlotScheme::crc16_16384 && dec.slot == tx.slot &&
                dec.records.size() == 2,
            "decoded CRC16 SlotTransfer");
    auto dec_checked = SlotTransfer::decode(encoded, SlotScheme::crc16_16384);
    require(dec_checked.slot == tx.slot, "scheme-checked CRC16 decode");

    bool scheme_mismatch = false;
    try {
        (void)SlotTransfer::decode(encoded, SlotScheme::hash65536);
    } catch (const std::runtime_error&) {
        scheme_mismatch = true;
    }
    require(scheme_mismatch, "mismatched expected scheme rejected");

    SlotTransfer bad_slot = tx;
    bad_slot.slot = 16384;
    bool rejected_oob = false;
    try {
        (void)SlotTransfer::decode(bad_slot.encode(), SlotScheme::crc16_16384);
    } catch (const std::runtime_error&) {
        rejected_oob = true;
    }
    require(rejected_oob, "SlotTransfer rejects slot >= 16384 in CRC16 mode");

    SlotTransfer bad_key = tx;
    bad_key.records.push_back({"{other_user}.following", "c", 0, false});
    bool rejected_key = false;
    try {
        (void)SlotTransfer::decode(bad_key.encode(), SlotScheme::crc16_16384);
    } catch (const std::runtime_error&) {
        rejected_key = true;
    }
    require(rejected_key, "SlotTransfer rejects wrong-slot CRC16 key");
}

void check_group0_lifecycle() {
    Group0State g0(SlotScheme::crc16_16384, 500, 3000);
    Group0State replica_g0(SlotScheme::crc16_16384, 500, 3000);

    auto apply_both = [&](const Args& cmd, uint64_t now_ms) -> std::string {
        auto r1 = g0.apply(cmd, now_ms);
        auto r2 = replica_g0.apply(cmd, now_ms);
        require(r1 == r2, "Group0State apply must be deterministic");
        return r1;
    };

    // 1. Register 5 nodes x 4 owner cores each.
    for (int id = 1; id <= 5; ++id) {
        auto res = apply_both({"G0.REGISTER", std::to_string(id),
                               "10.50.0." + std::to_string(id),
                               std::to_string(17010 + id),
                               std::to_string(18010 + id), "4"},
                              1000);
        require(res == "+OK\r\n", "register node");
    }
    require(g0.nodes.size() == 5, "5 nodes registered");
    require(g0.topology_epoch == 5, "topology_epoch incremented per register");

    // Validation errors on G0.REGISTER.
    require(apply_both({"G0.REGISTER", "0", "10.0.0.1", "6379", "7379", "4"}, 1000)
                .starts_with("-ERR"),
            "reject node_id 0");
    require(apply_both({"G0.REGISTER", "6", "10.0.0.6", "70000", "7379", "4"}, 1000)
                .starts_with("-ERR"),
            "reject invalid port");

    // 2. Configure adtech namespace durability policies.
    require(apply_both({"G0.CONFIGURE_NS", "frequency_caps", "durable", "0", "86400000"}, 1000) ==
                "+OK\r\n",
            "configure frequency_caps namespace");
    require(apply_both({"G0.CONFIGURE_NS", "profiles", "periodic", "10", "2592000000"}, 1000) ==
                "+OK\r\n",
            "configure profiles namespace");
    require(apply_both({"G0.CONFIGURE_NS", "audiences", "async", "100", "604800000"}, 1000) ==
                "+OK\r\n",
            "configure audiences namespace");
    require(apply_both({"G0.CONFIGURE_NS", "bad", "invalid_tier", "0", "0"}, 1000)
                .starts_with("-ERR"),
            "reject invalid durability tier");
    require(g0.namespaces.at("frequency_caps").durability == DurabilityTier::durable,
            "frequency_caps durable");
    require(g0.namespaces.at("profiles").durability == DurabilityTier::periodic &&
                g0.namespaces.at("profiles").flush_interval_ms == 10,
            "profiles periodic");
    require(g0.namespaces.at("audiences").durability == DurabilityTier::async &&
                g0.namespaces.at("audiences").default_ttl_ms == 604800000ULL,
            "audiences async");

    // 3. Declustered partition placement: 60 partitions, RF=3 across 5 nodes x 4 cores.
    require(apply_both({"G0.INIT_PARTITIONS", "60", "3", "CRC16_16384"}, 1000) == "+OK\r\n",
            "init 60 declustered partitions");
    require(g0.partitions.size() == 60, "60 partitions created");

    // Verify exact contiguous slot bijection across all 16,384 CRC16 slots.
    size_t total_covered = 0;
    uint16_t expected_start = 0;
    for (uint32_t p = 0; p < 60; ++p) {
        auto [s, e] = g0.slot_range_of_partition(p);
        require(s == expected_start && s <= e, "contiguous non-empty partition slot range");
        require(g0.partition_of_slot(s) == p && g0.partition_of_slot(e) == p,
                "slot bijection endpoints");
        total_covered += size_t(e - s) + 1;
        expected_start = static_cast<uint16_t>(e + 1);
    }
    require(total_covered == 16384, "all 16384 slots covered");

    // Verify primary balance, per-core balance, total replica balance, and declustered peer spread.
    std::map<int, uint32_t> primary_counts;
    std::map<std::pair<int, uint32_t>, uint32_t> core_counts;
    std::map<int, uint32_t> replica_counts;
    std::map<int, std::map<int, uint32_t>> peer_matrix;
    for (const auto& p : g0.partitions) {
        require(p.replicas.size() == 3 && p.isr == p.replicas, "initial RF=3 and full ISR");
        require(p.replicas.front() == p.primary_node, "primary first in replicas");
        ++primary_counts[p.primary_node];
        ++core_counts[{p.primary_node, p.owner_core}];
        std::set<int> uniq(p.replicas.begin(), p.replicas.end());
        require(uniq.size() == 3, "distinct replicas per partition");
        for (int r : p.replicas) {
            ++replica_counts[r];
            if (r != p.primary_node)
                ++peer_matrix[p.primary_node][r];
        }
    }
    for (int id = 1; id <= 5; ++id) {
        require(primary_counts[id] == 12, "exact primary balance (12 per node)");
        require(replica_counts[id] == 36, "exact replica balance (36 per node)");
        for (uint32_t c = 0; c < 4; ++c)
            require(core_counts[{id, c}] == 3, "exact core balance (3 per node-core)");
        // Declustered check: each primary node's 12 partitions replicate equally (6 each) across all 4 peers!
        for (int peer = 1; peer <= 5; ++peer) {
            if (peer == id)
                continue;
            require(peer_matrix[id][peer] == 6,
                    "declustered placement spreads replicas evenly across all peers");
        }
    }

    // 4. Lease renewal and lease-fenced failover + ISR enforcement.
    const auto& p0 = g0.partitions[0];
    const int orig_primary = p0.primary_node;
    const int backup1 = p0.replicas[1];
    const int backup2 = p0.replicas[2];
    const uint64_t orig_part_epoch = p0.epoch;

    // Non-primary and stale-epoch lease renewal rejected.
    require(apply_both({"G0.RENEW_LEASE", "0", std::to_string(backup1),
                        std::to_string(orig_part_epoch)},
                       2000)
                .starts_with("-ERR"),
            "non-primary lease renewal rejected");
    require(apply_both({"G0.RENEW_LEASE", "0", std::to_string(orig_primary),
                        std::to_string(orig_part_epoch - 1)},
                       2000)
                .starts_with("-ERR"),
            "stale-epoch lease renewal rejected");

    // Primary renews lease at t=2000 for 500ms -> valid until 2500.
    require(apply_both({"G0.RENEW_LEASE", "0", std::to_string(orig_primary),
                        std::to_string(orig_part_epoch)},
                       2000) == ":2500\r\n",
            "primary lease renewed until 2500");
    require(g0.partitions[0].lease_until_ms == 2500, "lease_until_ms stored");

    // Shrink ISR to {orig_primary, backup1} (backup2 lagging).
    require(apply_both({"G0.SET_ISR", "0", std::to_string(orig_primary), std::to_string(backup1)},
                       2100) == "+OK\r\n",
            "shrink ISR");
    require(apply_both({"G0.SET_ISR", "0", "99"}, 2100).starts_with("-ERR"),
            "reject non-replica in ISR");

    // Promotion before lease expiry (t=2499 < 2500) MUST be rejected without mutating state!
    const uint64_t pre_fail_topo_epoch = g0.topology_epoch;
    require(apply_both({"G0.FAILOVER", "0", std::to_string(backup1)}, 2499)
                .starts_with("-ERR primary lease still active"),
            "lease-fenced failover rejected before lease expiry");
    require(g0.topology_epoch == pre_fail_topo_epoch &&
                g0.partitions[0].primary_node == orig_primary &&
                g0.partitions[0].epoch == orig_part_epoch,
            "rejected failover leaves state untouched");

    // Promoting out-of-ISR backup2 MUST be rejected even after lease expiry or with FORCE!
    require(apply_both({"G0.PROMOTE", "0", std::to_string(backup2)}, 2600)
                .starts_with("-ERR target node is not in ISR"),
            "non-ISR replica cannot be promoted");
    require(apply_both({"G0.PROMOTE", "0", std::to_string(backup2), "FORCE"}, 2600)
                .starts_with("-ERR target node is not in ISR"),
            "non-ISR replica cannot be force-promoted");

    // After lease expires (t=2500 >= 2500), failover promotes ISR member backup1 and bumps epochs.
    auto promote_reply = apply_both({"G0.FAILOVER", "0"}, 2500);
    require(promote_reply == ":" + std::to_string(orig_part_epoch + 1) + "\r\n",
            "failover returns incremented partition epoch");
    require(g0.partitions[0].primary_node == backup1, "ISR member promoted");
    require(g0.partitions[0].epoch == orig_part_epoch + 1, "partition epoch bumped");
    require(g0.topology_epoch == pre_fail_topo_epoch + 1, "topology_epoch bumped");
    require(g0.partitions[0].lease_until_ms == 0, "old lease cleared on failover");
    require(g0.partitions[0].isr.size() == 1 && g0.partitions[0].isr[0] == backup1,
            "fenced old primary removed from ISR");

    // Isolated old primary attempting lease renewal with stale epoch is fenced!
    require(apply_both({"G0.RENEW_LEASE", "0", std::to_string(orig_primary),
                        std::to_string(orig_part_epoch)},
                       2550)
                .starts_with("-ERR"),
            "fenced old primary cannot renew lease");

    // Forced promotion overrides an active lease when an ISR member exists.
    require(apply_both({"G0.SET_ISR", "0", std::to_string(backup1), std::to_string(backup2)},
                       2600) == "+OK\r\n",
            "re-add backup2 to ISR");
    require(apply_both({"G0.RENEW_LEASE", "0", std::to_string(backup1),
                        std::to_string(g0.partitions[0].epoch), "1000"},
                       2600) == ":3600\r\n",
            "new primary renews lease");
    auto force_reply = apply_both({"G0.PROMOTE", "0", std::to_string(backup2), "FORCE"}, 2700);
    require(force_reply == ":" + std::to_string(orig_part_epoch + 2) + "\r\n",
            "FORCE promote succeeds during active lease");
    require(g0.partitions[0].primary_node == backup2, "FORCE promoted backup2");

    // 5. Heartbeat liveness tracking.
    require(apply_both({"G0.HEARTBEAT", "1"}, 6000) == "+OK\r\n", "heartbeat node 1");
    require(g0.nodes.at(1).alive, "node 1 stays alive");
    require(!g0.nodes.at(3).alive && !g0.nodes.at(4).alive && !g0.nodes.at(5).alive,
            "stale nodes marked dead after heartbeat_timeout_ms");
    for (int id = 2; id <= 5; ++id)
        require(apply_both({"G0.HEARTBEAT", std::to_string(id)}, 6100) == "+OK\r\n",
                "revive nodes via heartbeat");
    for (int id = 1; id <= 5; ++id)
        require(g0.nodes.at(id).alive, "all nodes alive again");

    // 6. Atomic G0.REBALANCE to target (node, owner_core) bumping epoch.
    int outside_node = 0;
    for (int id = 1; id <= 5; ++id) {
        if (std::find(g0.partitions[0].replicas.begin(), g0.partitions[0].replicas.end(), id) ==
            g0.partitions[0].replicas.end()) {
            outside_node = id;
            break;
        }
    }
    require(outside_node > 0, "found node outside partition 0 replicas");
    const uint64_t pre_reb_epoch = g0.partitions[0].epoch;
    const uint64_t pre_reb_topo = g0.topology_epoch;
    auto reb_reply = apply_both({"G0.REBALANCE", "0", std::to_string(outside_node), "3"}, 6200);
    require(reb_reply == ":" + std::to_string(pre_reb_epoch + 1) + "\r\n",
            "rebalance bumps partition epoch");
    require(g0.topology_epoch == pre_reb_topo + 1, "rebalance bumps topology_epoch");
    require(g0.partitions[0].primary_node == outside_node && g0.partitions[0].owner_core == 3,
            "rebalance sets target (node, owner_core)");
    require(g0.partitions[0].replicas.size() == 3 && g0.partitions[0].replicas.front() == outside_node,
            "rebalance preserves replication factor with new primary first");

    // Intra-node core rebalance also bumps epoch.
    auto core_reb = apply_both({"G0.REBALANCE", "0", std::to_string(outside_node), "1"}, 6250);
    require(core_reb == ":" + std::to_string(pre_reb_epoch + 2) + "\r\n",
            "intra-node core rebalance bumps epoch");
    require(g0.partitions[0].owner_core == 1, "owner_core updated");

    // Reject invalid owner_core and no-op rebalance.
    require(apply_both({"G0.REBALANCE", "0", std::to_string(outside_node), "4"}, 6260)
                .starts_with("-ERR"),
            "reject out-of-range owner_core");
    require(apply_both({"G0.REBALANCE", "0", std::to_string(outside_node), "1"}, 6260)
                .starts_with("-ERR"),
            "reject no-op rebalance");

    // 7. Query commands: G0.TOPOLOGY, G0.CLUSTER_SLOTS, and MOVED routing.
    auto topo_resp = apply_both({"G0.TOPOLOGY"}, 6300);
    require(topo_resp.starts_with("$") &&
                topo_resp.find("scheme=crc16_16384") != std::string::npos &&
                topo_resp.find("ns=frequency_caps durability=durable") != std::string::npos &&
                topo_resp.find("primary=" + std::to_string(outside_node) + ":1") != std::string::npos,
            "G0.TOPOLOGY reflects nodes, namespaces, and rebalanced placement");

    auto slots_resp = apply_both({"G0.CLUSTER_SLOTS"}, 6300);
    require(slots_resp.starts_with("*60\r\n") &&
                slots_resp.find(":16383\r\n") != std::string::npos &&
                slots_resp.find("n" + std::to_string(outside_node) + "-c1") != std::string::npos,
            "G0.CLUSTER_SLOTS emits valid 60-partition Redis Cluster RESP2 array");

    require(g0.moved_error(0) ==
                "-MOVED 0 10.50.0." + std::to_string(outside_node) + ":" +
                    std::to_string(17010 + outside_node) + "\r\n",
            "Group0 moved_error routes to rebalanced primary");

    // 8. Deterministic snapshot/restore round-trip & corrupt snapshot rejection.
    auto snap1 = g0.snapshot();
    auto snap2 = replica_g0.snapshot();
    require(snap1.starts_with("TWRG0_1"), "snapshot has TWRG0_1 magic");
    require(snap1 == snap2, "independent replicas produce byte-identical snapshots");

    Group0State restored;
    restored.restore(snap1);
    require(restored == g0, "snapshot/restore round-trip exact match");
    require(restored.snapshot() == snap1, "re-serialized snapshot byte-identical");

    // Corrupt snapshot rejection with strong exception safety.
    auto expect_restore_fail = [&](View bad_data, const char* label) {
        Group0State guard = restored;
        bool threw = false;
        try {
            guard.restore(bad_data);
        } catch (const std::runtime_error&) {
            threw = true;
        }
        require(threw, label);
        require(guard == restored, "failed restore must not mutate existing state");
    };

    auto bad_magic = snap1;
    bad_magic[0] = 'X';
    expect_restore_fail(bad_magic, "reject bad magic");

    auto truncated = snap1.substr(0, snap1.size() / 2);
    expect_restore_fail(truncated, "reject truncated snapshot");

    auto bitflip = snap1;
    bitflip[snap1.size() / 2] ^= 0x3c;
    expect_restore_fail(bitflip, "reject flipped payload byte");

    auto bad_crc = snap1;
    bad_crc.back() ^= 0x01;
    expect_restore_fail(bad_crc, "reject flipped checksum byte");

    auto trailing = snap1 + "X";
    expect_restore_fail(trailing, "reject trailing byte");

    // Empty Group0State snapshot/restore round-trip.
    Group0State empty_g0;
    auto empty_snap = empty_g0.snapshot();
    Group0State empty_restored(SlotScheme::hash65536, 123, 456);
    empty_restored.restore(empty_snap);
    require(empty_restored == empty_g0, "empty snapshot round-trip");

    // Also verify HASH65536 and non-power-of-two partition count (P=3) bijection in Group0State.
    Group0State g0_64k(SlotScheme::hash65536);
    for (int id = 1; id <= 3; ++id)
        require(g0_64k.apply({"G0.REGISTER", std::to_string(id), "127.0.0.1",
                              std::to_string(17010 + id), std::to_string(18010 + id), "2"},
                             100) == "+OK\r\n",
                "register 64k nodes");
    require(g0_64k.apply({"G0.INIT_PARTITIONS", "3", "3", "HASH65536"}, 100) == "+OK\r\n",
            "init 3 partitions on HASH65536");
    size_t cov64 = 0;
    uint16_t exp64 = 0;
    for (uint32_t p = 0; p < 3; ++p) {
        auto [s, e] = g0_64k.slot_range_of_partition(p);
        require(s == exp64 && g0_64k.partition_of_slot(s) == p && g0_64k.partition_of_slot(e) == p,
                "non-power-of-two 65536 bijection");
        cov64 += size_t(e - s) + 1;
        exp64 = static_cast<uint16_t>(e + 1);
    }
    require(cov64 == 65536, "full 65536 slot coverage for P=3");
}

void check_group0_redis_cluster_protocol() {
    // 1. Verify cluster_node_hex_id produces strict 40-char lowercase hex [0-9a-f]{40}.
    auto is_hex40 = [](const std::string& s) {
        if (s.size() != 40)
            return false;
        for (char c : s) {
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')))
                return false;
        }
        return true;
    };
    std::set<std::string> hex_ids;
    for (int id : {1, 2, 3, 4, 10, 16, 255, 100000}) {
        auto h = Group0State::cluster_node_hex_id(id);
        require(is_hex40(h), "cluster_node_hex_id must be 40 lowercase hex chars");
        require(h == Group0State::cluster_node_hex_id(id), "cluster_node_hex_id must be deterministic");
        require(hex_ids.insert(h).second, "distinct node_ids must have distinct hex IDs");
    }

    auto unwrap_bulk = [](const std::string& resp) -> std::string {
        require(!resp.empty() && resp[0] == '$', "expected RESP bulk string");
        auto crlf = resp.find("\r\n");
        require(crlf != std::string::npos, "bulk header CRLF");
        size_t len = std::stoull(resp.substr(1, crlf - 1));
        require(resp.size() == crlf + 2 + len + 2, "bulk string exact length");
        require(resp.ends_with("\r\n"), "bulk string trailing CRLF");
        return resp.substr(crlf + 2, len);
    };

    Group0State g0(SlotScheme::crc16_16384, 500, 3000);
    for (int id = 1; id <= 5; ++id) {
        require(g0.apply({"G0.REGISTER", std::to_string(id),
                          "10.70.0." + std::to_string(id),
                          std::to_string(17010 + id),
                          std::to_string(18010 + id), "2"},
                         1000) == "+OK\r\n",
                "register node for Redis Cluster protocol test");
    }

    // Before partitions exist: all nodes default to master, cluster_info is fail with 0 slots.
    auto pre_nodes = unwrap_bulk(g0.cluster_nodes_resp(1));
    require(pre_nodes.find(Group0State::cluster_node_hex_id(1) +
                           " 10.70.0.1:17011@18011 myself,master - 0 1000 5 connected\n") !=
                std::string::npos,
            "pre-init self node is myself,master");
    auto pre_info = unwrap_bulk(g0.cluster_info_resp());
    require(pre_info.find("cluster_state:fail\r\n") != std::string::npos &&
                pre_info.find("cluster_slots_assigned:0\r\n") != std::string::npos &&
                pre_info.find("cluster_known_nodes:5\r\n") != std::string::npos &&
                pre_info.find("cluster_size:0\r\n") != std::string::npos,
            "pre-init CLUSTER INFO");

    // Init 4 partitions across 5 nodes -> nodes 1..4 are masters, node 5 is a pure backup (slave).
    require(g0.apply({"G0.INIT_PARTITIONS", "4", "3", "CRC16_16384"}, 1000) == "+OK\r\n",
            "init 4 partitions on 5 nodes");
    auto nodes_text = unwrap_bulk(g0.cluster_nodes_resp(1));
    require(nodes_text.find(Group0State::cluster_node_hex_id(1) +
                            " 10.70.0.1:17011@18011 myself,master - 0 1000 " +
                            std::to_string(g0.topology_epoch) + " connected 0-4095\n") !=
                std::string::npos,
            "node 1 CLUSTER NODES line with myself,master and slot range");
    require(nodes_text.find(Group0State::cluster_node_hex_id(2) +
                            " 10.70.0.2:17012@18012 master - 0 1000 " +
                            std::to_string(g0.topology_epoch) + " connected 4096-8191\n") !=
                std::string::npos,
            "node 2 CLUSTER NODES line");
    // Node 5 is a pure slave; find the primary of the first partition it replicates.
    int expected_master_for_5 = 0;
    for (const auto& p : g0.partitions) {
        if (std::find(p.replicas.begin(), p.replicas.end(), 5) != p.replicas.end()) {
            expected_master_for_5 = p.primary_node;
            break;
        }
    }
    require(expected_master_for_5 > 0, "node 5 replicates at least one partition");
    require(nodes_text.find(Group0State::cluster_node_hex_id(5) +
                            " 10.70.0.5:17015@18015 slave " +
                            Group0State::cluster_node_hex_id(expected_master_for_5) +
                            " 0 1000 " + std::to_string(g0.topology_epoch) + " connected\n") !=
                std::string::npos,
            "node 5 CLUSTER NODES line as slave with master hex40");

    // Verify cport fallback (client_port + 10000) when repl_port == 0.
    g0.nodes.at(5).repl_port = 0;
    auto fallback_text = unwrap_bulk(g0.cluster_nodes_resp(5));
    require(fallback_text.find("10.70.0.5:17015@27015 myself,slave ") != std::string::npos,
            "cport falls back to client_port + 10000 when repl_port == 0");
    g0.nodes.at(5).repl_port = 18015;

    // Healthy CLUSTER INFO.
    auto ok_info = unwrap_bulk(g0.cluster_info_resp());
    require(ok_info.find("cluster_state:ok\r\n") != std::string::npos &&
                ok_info.find("cluster_slots_assigned:16384\r\n") != std::string::npos &&
                ok_info.find("cluster_slots_ok:16384\r\n") != std::string::npos &&
                ok_info.find("cluster_slots_pfail:0\r\n") != std::string::npos &&
                ok_info.find("cluster_slots_fail:0\r\n") != std::string::npos &&
                ok_info.find("cluster_known_nodes:5\r\n") != std::string::npos &&
                ok_info.find("cluster_size:4\r\n") != std::string::npos &&
                ok_info.find("cluster_current_epoch:" + std::to_string(g0.topology_epoch) + "\r\n") !=
                    std::string::npos &&
                ok_info.find("cluster_my_epoch:" + std::to_string(g0.topology_epoch) + "\r\n") !=
                    std::string::npos,
            "healthy CLUSTER INFO fields");

    // Mark master node 2 dead -> CLUSTER NODES has master,fail + disconnected, CLUSTER INFO is fail.
    g0.nodes.at(2).alive = false;
    auto fail_nodes = unwrap_bulk(g0.cluster_nodes_resp(1));
    require(fail_nodes.find(Group0State::cluster_node_hex_id(2) +
                            " 10.70.0.2:17012@18012 master,fail - 0 1000 " +
                            std::to_string(g0.topology_epoch) + " disconnected 4096-8191\n") !=
                std::string::npos,
            "dead master emits master,fail and disconnected");
    auto fail_info = unwrap_bulk(g0.cluster_info_resp());
    require(fail_info.find("cluster_state:fail\r\n") != std::string::npos &&
                fail_info.find("cluster_slots_assigned:16384\r\n") != std::string::npos &&
                fail_info.find("cluster_slots_ok:12288\r\n") != std::string::npos &&
                fail_info.find("cluster_slots_fail:4096\r\n") != std::string::npos,
            "degraded CLUSTER INFO reports fail and exact failed slot count");

    // Verify G0.CLUSTER_NODES and G0.CLUSTER_INFO commands via apply().
    require(g0.apply({"G0.CLUSTER_NODES", "1"}, 1000) == g0.cluster_nodes_resp(1),
            "G0.CLUSTER_NODES via apply");
    require(g0.apply({"G0.CLUSTER_INFO"}, 1000) == g0.cluster_info_resp(),
            "G0.CLUSTER_INFO via apply");

    // Verify single-slot range formatting (start == end) without hyphen.
    Group0State g0_single(SlotScheme::crc16_16384, 500, 3000);
    require(g0_single.apply({"G0.REGISTER", "1", "127.0.0.1", "17011", "18011", "1"}, 100) ==
                "+OK\r\n",
            "register single-slot node");
    require(g0_single.apply({"G0.INIT_PARTITIONS", "16384", "1", "CRC16_16384"}, 100) == "+OK\r\n",
            "init 16384 single-slot partitions");
    auto single_nodes = unwrap_bulk(g0_single.cluster_nodes_resp(1));
    require(single_nodes.find(" connected 0 1 2 ") != std::string::npos &&
                single_nodes.find(" 16383\n") != std::string::npos &&
                single_nodes.find("0-0") == std::string::npos,
            "single-slot partitions emit bare slot numbers without hyphen");
}

void check_group0_autonomous_failover() {
    Group0State g0(SlotScheme::crc16_16384, 500, 3000);

    // Node 1 registered at t=0 (last_heartbeat_ms == 0); nodes 2..4 registered at t=1000.
    require(g0.apply({"G0.REGISTER", "1", "10.80.0.1", "17011", "18011", "2"}, 0) == "+OK\r\n",
            "register node 1 at t=0");
    for (int id = 2; id <= 4; ++id) {
        require(g0.apply({"G0.REGISTER", std::to_string(id),
                          "10.80.0." + std::to_string(id),
                          std::to_string(17010 + id),
                          std::to_string(18010 + id), "2"},
                         1000) == "+OK\r\n",
                "register node at t=1000");
    }

    // G0.SWEEP_DEAD treats last_heartbeat_ms == 0 as alive, marks nodes 2..4 dead at t=10000.
    require(g0.apply({"G0.SWEEP_DEAD", "10000"}, 10000) == ":3\r\n",
            "sweep marks 3 timed-out nodes dead");
    require(g0.nodes.at(1).alive, "node with last_heartbeat_ms==0 stays alive");
    require(!g0.nodes.at(2).alive && !g0.nodes.at(3).alive && !g0.nodes.at(4).alive,
            "timed-out nodes marked dead");
    require(g0.apply({"G0.SWEEP_DEAD", "10000"}, 10000) == ":0\r\n",
            "repeated sweep marks 0 newly dead nodes");

    // Revive all nodes at t=10000 and initialize 4 partitions with RF=3.
    for (int id = 1; id <= 4; ++id)
        require(g0.apply({"G0.HEARTBEAT", std::to_string(id)}, 10000) == "+OK\r\n",
                "heartbeat revive");
    require(g0.apply({"G0.INIT_PARTITIONS", "4", "3", "CRC16_16384"}, 10000) == "+OK\r\n",
            "init 4 partitions for failover test");

    // Exact boundary: elapsed == heartbeat_timeout_ms (3000) is NOT dead.
    require(g0.apply({"G0.SWEEP_DEAD", "13000"}, 13000) == ":0\r\n",
            "exact heartbeat_timeout_ms boundary does not mark dead");

    // Partition 0 primary is node 1. Renew lease until 15000.
    const uint64_t p0_epoch = g0.partitions[0].epoch;
    require(g0.partitions[0].primary_node == 1, "partition 0 primary is node 1");
    require(g0.apply({"G0.RENEW_LEASE", "0", "1", std::to_string(p0_epoch), "5000"}, 10000) ==
                ":15000\r\n",
            "renew partition 0 lease until 15000");

    // Put ISR in reverse order {1, 4, 2} to verify pick_failover_target picks lowest ID (2).
    require(g0.apply({"G0.ADD_REPLICA", "0", "4"}, 11000) == "+OK\r\n", "ensure node 4 replica");
    require(g0.apply({"G0.ADD_REPLICA", "0", "2"}, 11000) == "+OK\r\n", "ensure node 2 replica");
    require(g0.apply({"G0.SET_ISR", "0", "1", "4", "2"}, 11000) == "+OK\r\n",
            "set ISR in non-sorted order {1, 4, 2}");

    // Heartbeat nodes 2, 3, 4 at t=12500 while node 1 stays stuck at t=10000.
    for (int id = 2; id <= 4; ++id)
        require(g0.apply({"G0.HEARTBEAT", std::to_string(id)}, 12500) == "+OK\r\n",
                "heartbeat healthy peers");

    // Before G0.SWEEP_DEAD: at t=13001 node 1 is timed out, but lease is active until 15000.
    require(g0.stale_primaries_for_failover(14999).empty(),
            "lease-active primary must not be returned by stale_primaries_for_failover");

    // At t=15000 (lease expired): stale_primaries_for_failover detects node 1 even before sweep!
    auto stale_pre_sweep = g0.stale_primaries_for_failover(15000);
    require(stale_pre_sweep.size() == 1 && stale_pre_sweep[0] == 0,
            "stale_primaries_for_failover detects timed-out primary once lease expires");

    // Sweep dead at t=13001 marks node 1 dead.
    require(g0.apply({"G0.SWEEP_DEAD", "13001"}, 13001) == ":1\r\n", "sweep marks node 1 dead");
    require(!g0.nodes.at(1).alive, "node 1 is dead");

    // Still protected while lease active (t=14999), eligible at t=15000.
    require(g0.stale_primaries_for_failover(14999).empty(),
            "dead primary still fenced by active lease at t=14999");
    auto stale = g0.stale_primaries_for_failover(15000);
    require(stale.size() == 1 && stale[0] == 0,
            "dead primary eligible for failover at t=15000");

    // pick_failover_target deterministically picks lowest alive ISR ID (2 < 4).
    require(g0.pick_failover_target(0) == 2, "pick_failover_target chooses lowest alive ISR ID");
    require(g0.pick_failover_target(999) == 0, "out-of-range pid returns 0");

    // If all other ISR members of partition 0 are also dead, no failover target exists for pid 0.
    g0.nodes.at(2).alive = false;
    g0.nodes.at(4).alive = false;
    require(g0.pick_failover_target(0) == 0, "no alive ISR target returns 0");
    auto stale_no_backup = g0.stale_primaries_for_failover(15000);
    require(std::find(stale_no_backup.begin(), stale_no_backup.end(), 0u) == stale_no_backup.end(),
            "partition with no alive ISR backup excluded from stale_primaries_for_failover");
    g0.nodes.at(2).alive = true;
    g0.nodes.at(4).alive = true;

    // Execute autonomous failover to picked target.
    int target = g0.pick_failover_target(0);
    require(target == 2, "re-verified target is 2");
    require(g0.apply({"G0.FAILOVER", "0", std::to_string(target)}, 15000) ==
                ":" + std::to_string(p0_epoch + 1) + "\r\n",
            "autonomous failover promotes target");
    require(g0.partitions[0].primary_node == 2, "node 2 is new primary");
    require(g0.stale_primaries_for_failover(15000).empty(),
            "no stale primaries remain after failover");
}

void check_group0_dynamic_scaling_n_nodes() {
    // 1. 8-node declustered placement (56 partitions, RF=3 across 8 nodes x 4 cores).
    Group0State g8(SlotScheme::crc16_16384, 500, 3000);
    for (int id = 1; id <= 8; ++id) {
        require(g8.apply({"G0.REGISTER", std::to_string(id),
                          "10.90.0." + std::to_string(id),
                          std::to_string(17010 + id),
                          std::to_string(18010 + id), "4"},
                         1000) == "+OK\r\n",
                "register 8-node cluster member");
    }
    require(g8.apply({"G0.INIT_PARTITIONS", "56", "3", "CRC16_16384"}, 1000) == "+OK\r\n",
            "init 56 partitions on 8 nodes");
    std::map<int, uint32_t> prim8, rep8;
    std::map<int, std::map<int, uint32_t>> pair8;
    for (const auto& p : g8.partitions) {
        require(p.replicas.size() == 3, "RF=3 on 8-node cluster");
        ++prim8[p.primary_node];
        for (int r : p.replicas) {
            ++rep8[r];
            if (r != p.primary_node)
                ++pair8[p.primary_node][r];
        }
    }
    for (int id = 1; id <= 8; ++id) {
        require(prim8[id] == 7, "8-node exact primary balance (7 each)");
        require(rep8[id] == 21, "8-node exact replica balance (21 each)");
        for (int peer = 1; peer <= 8; ++peer) {
            if (peer != id)
                require(pair8[id][peer] == 2,
                        "8-node declustered spread (2 backups per peer pair)");
        }
    }

    // 2. Dynamic scaling lifecycle: 3-node cluster -> add data-only node #4 and #16.
    Group0State g0(SlotScheme::crc16_16384, 500, 3000);
    for (int id = 1; id <= 3; ++id) {
        require(g0.apply({"G0.REGISTER", std::to_string(id),
                          "10.91.0." + std::to_string(id),
                          std::to_string(17010 + id),
                          std::to_string(18010 + id), "4"},
                         1000) == "+OK\r\n",
                "register initial 3 nodes");
    }
    require(g0.apply({"G0.INIT_PARTITIONS", "6", "3", "CRC16_16384"}, 1000) == "+OK\r\n",
            "init 6 partitions on 3 nodes");

    // Dynamically register data-only node #4 and node #16 (no 3-node limit).
    require(g0.apply({"G0.REGISTER", "4", "10.91.0.4", "17014", "18014", "4"}, 2000) == "+OK\r\n",
            "register data-only node #4");
    require(g0.apply({"G0.REGISTER", "16", "10.91.0.16", "17026", "18026", "4"}, 2000) == "+OK\r\n",
            "register data-only node #16");

    // G0.ADD_REPLICA adds node 4 to replicas (NOT ISR), idempotent, bumps topology_epoch.
    const uint64_t ep_before_add = g0.topology_epoch;
    require(g0.apply({"G0.ADD_REPLICA", "0", "999"}, 2100).starts_with("-ERR"),
            "reject unregistered node in G0.ADD_REPLICA");
    require(g0.apply({"G0.ADD_REPLICA", "0", "4"}, 2100) == "+OK\r\n",
            "G0.ADD_REPLICA adds node 4");
    require(g0.topology_epoch == ep_before_add + 1, "G0.ADD_REPLICA increments topology_epoch");
    require(g0.partitions[0].replicas.size() == 4 &&
                std::find(g0.partitions[0].replicas.begin(), g0.partitions[0].replicas.end(), 4) !=
                    g0.partitions[0].replicas.end(),
            "node 4 added to replicas");
    require(g0.partitions[0].isr.size() == 3 &&
                std::find(g0.partitions[0].isr.begin(), g0.partitions[0].isr.end(), 4) ==
                    g0.partitions[0].isr.end(),
            "G0.ADD_REPLICA does NOT add node 4 to ISR");
    require(g0.apply({"G0.ADD_REPLICA", "0", "4"}, 2100) == "+OK\r\n",
            "G0.ADD_REPLICA is idempotent");
    require(g0.partitions[0].replicas.size() == 4, "no duplicate replica on repeat ADD_REPLICA");

    // G0.JOIN_ISR after catch-up.
    require(g0.apply({"G0.JOIN_ISR", "1", "4"}, 2200).starts_with("-ERR"),
            "G0.JOIN_ISR rejects non-replica");
    const uint64_t ep_before_join = g0.topology_epoch;
    require(g0.apply({"G0.JOIN_ISR", "0", "4"}, 2200) == "+OK\r\n",
            "G0.JOIN_ISR adds caught-up node 4 to ISR");
    require(g0.topology_epoch == ep_before_join + 1, "G0.JOIN_ISR increments topology_epoch");
    require(g0.partitions[0].isr.size() == 4 &&
                std::find(g0.partitions[0].isr.begin(), g0.partitions[0].isr.end(), 4) !=
                    g0.partitions[0].isr.end(),
            "node 4 present in ISR");
    require(g0.apply({"G0.JOIN_ISR", "0", "4"}, 2200) == "+OK\r\n",
            "G0.JOIN_ISR is idempotent");
    require(g0.partitions[0].isr.size() == 4, "no duplicate ISR entry");

    // G0.REBALANCE moves primary of partition 0 to node 4 core 2.
    const uint64_t p0_ep = g0.partitions[0].epoch;
    require(g0.apply({"G0.REBALANCE", "0", "4", "2"}, 2300) ==
                ":" + std::to_string(p0_ep + 1) + "\r\n",
            "G0.REBALANCE to node 4 core 2");
    require(g0.partitions[0].primary_node == 4 && g0.partitions[0].owner_core == 2,
            "node 4 is now primary of partition 0");

    // G0.REMOVE_REPLICA rejects primary, removes old backup cleanly from replicas & ISR.
    require(g0.apply({"G0.REMOVE_REPLICA", "0", "4"}, 2400) == "-ERR cannot remove primary\r\n",
            "G0.REMOVE_REPLICA rejects primary");
    const uint64_t ep_before_rm = g0.topology_epoch;
    require(g0.apply({"G0.REMOVE_REPLICA", "0", "1"}, 2400) == "+OK\r\n",
            "G0.REMOVE_REPLICA removes old replica 1");
    require(g0.topology_epoch == ep_before_rm + 1, "G0.REMOVE_REPLICA increments topology_epoch");
    require(g0.partitions[0].replicas.size() == 3 &&
                std::find(g0.partitions[0].replicas.begin(), g0.partitions[0].replicas.end(), 1) ==
                    g0.partitions[0].replicas.end() &&
                std::find(g0.partitions[0].isr.begin(), g0.partitions[0].isr.end(), 1) ==
                    g0.partitions[0].isr.end(),
            "replica 1 removed from both replicas and ISR");

    // Also add node #16 to partition 1 and verify TWRG0_1 snapshot round-trip with >3 nodes.
    require(g0.apply({"G0.ADD_REPLICA", "1", "16"}, 2500) == "+OK\r\n",
            "add node #16 as 4th replica of partition 1");
    auto snap = g0.snapshot();
    Group0State restored;
    restored.restore(snap);
    require(restored == g0, "TWRG0_1 snapshot preserves dynamic N-node scaling state");
    require(restored.snapshot() == snap, "re-serialized dynamic N-node snapshot byte-identical");
}

void check_group0_split_and_ask_migration() {
    Group0State g0(SlotScheme::crc16_16384, 500, 3000);
    for (int id = 1; id <= 3; ++id) {
        require(g0.apply({"G0.REGISTER", std::to_string(id), "10.0.0." + std::to_string(id),
                          std::to_string(6380 + id), std::to_string(7380 + id), "4"},
                         1000) == "+OK\r\n",
                "register node");
    }
    require(g0.apply({"G0.INIT_PARTITIONS", "2", "3"}, 1100) == "+OK\r\n", "init 2 partitions");
    const auto [lo0, hi0] = g0.slot_range_of_partition(0);
    const auto [lo1, hi1] = g0.slot_range_of_partition(1);
    require(lo0 == 0 && hi0 == 8191 && lo1 == 8192 && hi1 == 16383, "initial 2-partition split");

    // Split partition 0 at slot 4095 -> part 0 = [0..4095], new part 2 = [4096..8191].
    require(g0.apply({"G0.SPLIT_PARTITION", "0", "4095"}, 1200) == ":2\r\n",
            "G0.SPLIT_PARTITION returns new_pid=2");
    require(g0.partitions.size() == 3 && g0.partition_count == 3, "partition count now 3");
    require(g0.slot_range_of_partition(0) == std::pair<uint16_t, uint16_t>{0, 4095},
            "part 0 shrunk to [0..4095]");
    require(g0.slot_range_of_partition(2) == std::pair<uint16_t, uint16_t>{4096, 8191},
            "new part 2 owns [4096..8191]");
    require(g0.partition_of_slot(0) == 0 && g0.partition_of_slot(4095) == 0 &&
                g0.partition_of_slot(4096) == 2 && g0.partition_of_slot(8191) == 2 &&
                g0.partition_of_slot(8192) == 1,
            "partition_of_slot routes split ranges accurately");

    // Mark slot 100 migrating to partition 1 -> ask_reply points to partition 1's primary.
    require(g0.apply({"G0.SET_MIGRATING", "100", "1"}, 1300) == "+OK\r\n", "set migrating");
    const auto ask = g0.ask_reply(100);
    const auto& p1_node = g0.nodes.at(g0.partitions[1].primary_node);
    require(ask == "-ASK 100 " + p1_node.host + ":" + std::to_string(p1_node.client_port) + "\r\n",
            "ask_reply points to destination primary");

    // Snapshot & restore preserves explicit split slot ranges and migrating_slots.
    auto snap = g0.snapshot();
    Group0State restored;
    restored.restore(snap);
    require(restored == g0, "snapshot round-trip preserves split partitions and migrating_slots");
    require(restored.partition_of_slot(4096) == 2 && restored.ask_reply(100) == ask,
            "restored state routes split slots and -ASK identically");

    require(g0.apply({"G0.CLEAR_MIGRATING", "100"}, 1400) == "+OK\r\n", "clear migrating");
    require(!g0.migrating_slots.contains(100), "migrating slot cleared");
}

} // namespace

int main() {
    check_slot_partitioning();
    check_moved_and_cluster_slots();
    check_leader_lease();
    check_slot_transfer_codec();
    check_command_classifiers();
    check_rebalance_parsers();
    check_crc16_16384_slots();
    check_group0_lifecycle();
    check_group0_redis_cluster_protocol();
    check_group0_autonomous_failover();
    check_group0_dynamic_scaling_n_nodes();
    check_group0_split_and_ask_migration();
    std::cout << "cluster_topology tests passed\n";
    return 0;
}
