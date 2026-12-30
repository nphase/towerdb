// SPDX-License-Identifier: BUSL-1.1
#include "cluster_topology.hpp"
#include "rebalance.hpp"
#include <iostream>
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

} // namespace

int main() {
    check_slot_partitioning();
    check_moved_and_cluster_slots();
    check_leader_lease();
    check_slot_transfer_codec();
    check_command_classifiers();
    check_rebalance_parsers();
    std::cout << "cluster_topology tests passed\n";
    return 0;
}
