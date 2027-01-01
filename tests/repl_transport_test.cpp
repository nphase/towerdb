// SPDX-License-Identifier: BUSL-1.1
#include "repl_transport.hpp"
#include "repl_watermark.hpp"
#include <algorithm>
#include <arpa/inet.h>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <iostream>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace tower;
using namespace tower::repl;

namespace {

int pick_free_port() {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    assert(fd >= 0);
    int one = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    int rc = ::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    assert(rc == 0);
    socklen_t len = sizeof(addr);
    rc = ::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len);
    assert(rc == 0);
    int port = ntohs(addr.sin_port);
    ::close(fd);
    return port;
}

template <class Pred>
bool wait_until(Pred&& pred, std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred())
            return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return pred();
}

void corrupt_bytes(const std::string& path, off_t offset, char xor_mask) {
    int fd = ::open(path.c_str(), O_RDWR);
    assert(fd >= 0);
    char b = 0;
    ssize_t r = ::pread(fd, &b, 1, offset);
    assert(r == 1);
    b = static_cast<char>(b ^ xor_mask);
    ssize_t w = ::pwrite(fd, &b, 1, offset);
    assert(w == 1);
    assert(::fsync(fd) == 0);
    ::close(fd);
}

void test_watermark_file() {
    const std::string path =
        (std::filesystem::temp_directory_path() /
         ("tower_wm_test_" + std::to_string(::getpid()) + ".wm"))
            .string();
    std::filesystem::remove(path);

    // 1. Fresh open has no watermark.
    {
        auto wm = WatermarkFile::open(path);
        assert(!wm.has_watermark());
        assert(!wm.load().has_value());
        assert(wm.seq() == 0);

        // Save generation 1 -> slot A (offset 0)
        assert(wm.save(3, 10, 100));
        assert(wm.has_watermark());
        assert(wm.partition_id() == 3);
        assert(wm.epoch() == 10);
        assert(wm.lsn() == 100);
        assert(wm.seq() == 1);

        // Save generation 2 -> slot B (offset 64)
        assert(wm.save(3, 10, 200));
        assert(wm.lsn() == 200);
        assert(wm.seq() == 2);

        // Save generations 3, 4, 5 alternating A/B slots
        assert(wm.save(3, 11, 300)); // slot A, seq 3
        assert(wm.save(3, 11, 400)); // slot B, seq 4
        assert(wm.save(3, 12, 500)); // slot A, seq 5
        assert(wm.epoch() == 12);
        assert(wm.lsn() == 500);
        assert(wm.seq() == 5);
    }

    // 2. Reopen and verify latest generation (slot A, seq 5).
    {
        auto wm = WatermarkFile::open(path);
        assert(wm.has_watermark());
        assert(wm.partition_id() == 3);
        assert(wm.epoch() == 12);
        assert(wm.lsn() == 500);
        assert(wm.seq() == 5);
        auto loaded = wm.load();
        assert(loaded.has_value());
        assert(loaded->epoch == 12 && loaded->lsn == 500 && loaded->seq == 5);
    }

    // 3. Corrupt slot A (latest, seq 5) -> must recover cleanly to slot B (seq 4).
    corrupt_bytes(path, 12, 0x5a);
    {
        auto wm = WatermarkFile::open(path);
        assert(wm.has_watermark());
        assert(wm.partition_id() == 3);
        assert(wm.epoch() == 11);
        assert(wm.lsn() == 400);
        assert(wm.seq() == 4);

        // Next save overwrites corrupted slot A with seq 5.
        assert(wm.save(3, 13, 600));
        assert(wm.epoch() == 13);
        assert(wm.lsn() == 600);
        assert(wm.seq() == 5);
    }

    // 4. Corrupt slot B (older, seq 4) -> must still load slot A (seq 5) cleanly.
    corrupt_bytes(path, 64 + 1, 0x3c); // corrupt magic in slot B
    {
        auto wm = WatermarkFile::open(path);
        assert(wm.has_watermark());
        assert(wm.partition_id() == 3);
        assert(wm.epoch() == 13);
        assert(wm.lsn() == 600);
        assert(wm.seq() == 5);
    }

    // 5. Corrupt slot A too (both slots corrupted) -> load() rejects and returns nullopt.
    corrupt_bytes(path, 40, 0xff); // corrupt CRC in slot A
    {
        auto wm = WatermarkFile::open(path);
        assert(!wm.has_watermark());
        assert(!wm.load().has_value());
    }

    std::filesystem::remove(path);
    std::cout << "[PASS] WatermarkFile A/B double-buffered persistence & corruption recovery\n";
}

void test_repl_transport_dynamic_and_live_stream() {
    constexpr size_t kShards = 2;
    const int p1 = pick_free_port();
    const int p2 = pick_free_port();
    const int p3 = pick_free_port();
    const int p4 = pick_free_port();
    const int p4_alt = pick_free_port();

    ReplEndpoint ep1{1, "127.0.0.1", p1};
    ReplEndpoint ep2{2, "127.0.0.1", p2};
    ReplEndpoint ep3{3, "127.0.0.1", p3};
    ReplEndpoint ep4{4, "127.0.0.1", p4};

    // Start 2 nodes initially.
    ReplTransport n1(1, kShards, ep1, {ep2});
    ReplTransport n2(2, kShards, ep2, {ep1});
    n1.start();
    n2.start();

    assert(wait_until([&] {
        return n1.connected_peers() == std::vector<int>{2} &&
               n2.connected_peers() == std::vector<int>{1};
    }));

    // add_peer edge cases: self and duplicate identical peer.
    assert(!n1.add_peer(ep1));
    assert(!n1.add_peer(ep2));

    // Dynamically start and add node 3 and node 4 (node_id > 3) at runtime!
    ReplTransport n3(3, kShards, ep3, {ep1, ep2});
    ReplTransport n4(4, kShards, ep4, {ep1, ep2, ep3});
    n3.start();
    n4.start();

    assert(n1.add_peer(ep3));
    assert(n1.add_peer(ep4));
    assert(n2.add_peer(ep3));
    assert(n2.add_peer(ep4));
    assert(n3.add_peer(ep4));

    assert(wait_until([&] {
        return n1.connected_peers() == std::vector<int>{2, 3, 4} &&
               n4.connected_peers() == std::vector<int>{1, 2, 3};
    }));

    // 1. Exchange TWRPB01 ReplBatch from node 1 -> node 4 on partition 1.
    ReplBatch batch;
    batch.partition_id = 1;
    batch.epoch = 7;
    batch.lsn = 42;
    batch.tier = ReplTier::durable;
    batch.mutations.push_back(ReplMutation::make_set("user:4", "hello-node-4", 0));
    const std::string encoded_batch = batch.encode();
    n1.send_batch_to(4, encoded_batch);

    std::vector<ReplInboundEvent> n4_q1;
    assert(wait_until([&] {
        n4.queue(1).drain(n4_q1, 64);
        return !n4_q1.empty();
    }));
    assert(n4_q1.size() == 1);
    assert(n4_q1[0].type == ReplWireType::batch);
    assert(n4_q1[0].from_node == 1);
    assert(n4_q1[0].partition_id == 1);
    assert(n4_q1[0].epoch == 7);
    assert(n4_q1[0].after_lsn == 42);
    auto dec_batch = ReplBatch::try_decode(n4_q1[0].payload);
    assert(dec_batch.has_value());
    assert(dec_batch->mutations.size() == 1);
    assert(dec_batch->mutations[0].key == "user:4");
    assert(dec_batch->mutations[0].value == "hello-node-4");

    // 2. Exchange TWRACK1 Ack from node 4 -> node 1.
    tower::repl::Ack ack;
    ack.node_id = 4;
    ack.partition_id = 1;
    ack.epoch = 7;
    ack.lsn = 42;
    ack.durable = true;
    n4.send_ack(1, ack);

    std::vector<ReplInboundEvent> n1_q1;
    assert(wait_until([&] {
        n1.queue(1).drain(n1_q1, 64);
        return !n1_q1.empty();
    }));
    assert(n1_q1[0].type == ReplWireType::ack);
    assert(n1_q1[0].from_node == 4);
    auto dec_ack = tower::repl::Ack::try_decode(n1_q1[0].payload);
    assert(dec_ack.has_value());
    assert(*dec_ack == ack);

    // 3. Exchange catchup_req from node 4 -> node 1 on partition 0.
    n4.send_catchup_req(1, 0, 7, 15);
    std::vector<ReplInboundEvent> n1_q0;
    assert(wait_until([&] {
        n1.queue(0).drain(n1_q0, 64);
        return !n1_q0.empty();
    }));
    assert(n1_q0[0].type == ReplWireType::catchup_req);
    assert(n1_q0[0].from_node == 4);
    assert(n1_q0[0].partition_id == 0);
    assert(n1_q0[0].epoch == 7);
    assert(n1_q0[0].after_lsn == 15);

    // 4. Exchange multi-chunk TWRLIVE1 stream (live_begin, live_chunk x2, live_end) from node 1 -> node 4.
    LivePartitionChunk c0;
    c0.partition_id = 0;
    c0.epoch = 7;
    c0.base_lsn = 100;
    c0.chunk_index = 0;
    c0.final_chunk = false;
    c0.records.push_back(Record{"k1", "v1", 0, false});
    c0.records.push_back(Record{"k2", "v2", 999999, false});

    LivePartitionChunk c1;
    c1.partition_id = 0;
    c1.epoch = 7;
    c1.base_lsn = 100;
    c1.chunk_index = 1;
    c1.final_chunk = true;
    c1.records.push_back(Record{"k3", "v3", 0, false});

    assert(!n1.send_live_begin(1, 0, 7, 100)); // self rejected
    assert(!n1.send_live_begin(4, static_cast<uint32_t>(ReplTransport::kMaxPartitions), 7, 100)); // out-of-range partition rejected
    assert(n1.send_live_begin(4, 0, 7, 100));
    assert(n1.send_live_chunk(4, 0, 7, 0, c0.encode()));
    assert(n1.send_live_chunk(4, 0, 7, 1, c1.encode()));
    assert(n1.send_live_end(4, 0, 7, 100));

    std::vector<ReplInboundEvent> n4_q0;
    assert(wait_until([&] {
        n4.queue(0).drain(n4_q0, 64);
        return n4_q0.size() >= 4;
    }));
    assert(n4_q0.size() == 4);
    assert(n4_q0[0].type == ReplWireType::live_begin);
    assert(n4_q0[0].from_node == 1 && n4_q0[0].partition_id == 0 && n4_q0[0].epoch == 7 &&
           n4_q0[0].after_lsn == 100);

    assert(n4_q0[1].type == ReplWireType::live_chunk);
    assert(n4_q0[1].from_node == 1 && n4_q0[1].after_lsn == 0);
    auto dec_c0 = LivePartitionChunk::decode(n4_q0[1].payload);
    assert(dec_c0.chunk_index == 0 && !dec_c0.final_chunk && dec_c0.records.size() == 2);
    assert(dec_c0.records[0].key == "k1" && dec_c0.records[1].key == "k2");

    assert(n4_q0[2].type == ReplWireType::live_chunk);
    assert(n4_q0[2].from_node == 1 && n4_q0[2].after_lsn == 1);
    auto dec_c1 = LivePartitionChunk::decode(n4_q0[2].payload);
    assert(dec_c1.chunk_index == 1 && dec_c1.final_chunk && dec_c1.records.size() == 1);
    assert(dec_c1.records[0].key == "k3" && dec_c1.records[0].value == "v3");

    assert(n4_q0[3].type == ReplWireType::live_end);
    assert(n4_q0[3].from_node == 1 && n4_q0[3].partition_id == 0 && n4_q0[3].epoch == 7 &&
           n4_q0[3].after_lsn == 100);

    // 5. Update peer 4 endpoint (reconnect to a new port).
    n4.stop();
    ReplEndpoint ep4_alt{4, "127.0.0.1", p4_alt};
    ReplTransport n4_restarted(4, kShards, ep4_alt, {ep1});
    n4_restarted.start();
    assert(n1.add_peer(ep4_alt));
    assert(wait_until([&] {
        return n1.connected_peers() == std::vector<int>{2, 3, 4} &&
               n4_restarted.connected_peers() == std::vector<int>{1};
    }));

    // 6. Remove peer 4 cleanly from node 1.
    assert(n1.remove_peer(4));
    assert(!n1.remove_peer(4)); // already removed
    assert(wait_until([&] { return n1.connected_peers() == std::vector<int>{2, 3}; }));

    n4_restarted.stop();
    n3.stop();
    n2.stop();
    n1.stop();
    std::cout << "[PASS] ReplTransport dynamic N-node peers + TWRLIVE1 live streaming\n";
}

void test_repl_transport_multithreaded_and_decoupled() {
    const int p1 = pick_free_port();
    const int p2 = pick_free_port();
    ReplEndpoint ep1{1, "127.0.0.1", p1};
    ReplEndpoint ep2{2, "127.0.0.1", p2};

    // 2 local shards, 2 IO threads, decoupled partition mapping (auto_bind_default=false).
    ReplTransport n1(1, 2, ep1, {ep2}, 2, false);
    ReplTransport n2(2, 2, ep2, {ep1}, 2, false);
    assert(n1.io_threads() == 2 && n2.io_threads() == 2);
    assert(n1.owner_for_partition(17) == -1);
    assert(n1.ensure_partition_owner(17) == 0);
    assert(n1.ensure_partition_owner(19) == 1);
    assert(n1.ensure_partition_owner(21) == -1); // all 2 local shards occupied
    assert(n2.bind_partition_exact(17, 1));
    assert(n2.owner_for_partition(17) == 1 && n2.partition_for_owner(1) == 17);

    n1.start();
    n2.start();
    assert(wait_until([&] {
        return n1.connected_peers() == std::vector<int>{2} &&
               n2.connected_peers() == std::vector<int>{1};
    }));

    ReplBatch b;
    b.partition_id = 17;
    b.epoch = 3;
    b.lsn = 42;
    b.tier = ReplTier::durable;
    b.mutations.push_back(ReplMutation::make_set("decoupled_k", "decoupled_v", 0));
    n1.send_batch_to(2, b.encode());

    std::vector<ReplInboundEvent> q1;
    assert(wait_until([&] {
        n2.queue(1).drain(q1, 16);
        return !q1.empty();
    }));
    assert(q1[0].type == ReplWireType::batch && q1[0].partition_id == 17 && q1[0].after_lsn == 42);

    tower::repl::Ack ack{2, 3, 42, true, 17};
    n2.send_ack(1, ack);
    std::vector<ReplInboundEvent> q0;
    assert(wait_until([&] {
        n1.queue(0).drain(q0, 16);
        return !q0.empty();
    }));
    assert(q0[0].type == ReplWireType::ack && q0[0].partition_id == 17 && q0[0].after_lsn == 42);

    n1.release_partition_owner(17, 0);
    assert(n1.owner_for_partition(17) == -1 && n1.partition_for_owner(0) == -1);
    assert(n1.ensure_partition_owner(21) == 0);

    n2.stop();
    n1.stop();
    std::cout << "[PASS] ReplTransport multi-threaded IO + decoupled partition_id -> owner\n";
}

void test_repl_transport_paced_large_live_stream() {
    const int p1 = pick_free_port();
    const int p2 = pick_free_port();
    ReplEndpoint ep1{1, "127.0.0.1", p1};
    ReplEndpoint ep2{2, "127.0.0.1", p2};

    ReplTransport n1(1, 1, ep1, {ep2}, 2);
    ReplTransport n2(2, 1, ep2, {ep1}, 2);
    n1.start();
    n2.start();
    assert(wait_until([&] {
        return n1.connected_peers() == std::vector<int>{2} &&
               n2.connected_peers() == std::vector<int>{1};
    }));

    // Transfer 96 chunks x 256 KiB = 24 MiB (> kMaxBuf = 16 MiB) using 8-chunk ACK pacing.
    constexpr size_t kChunks = 96;
    constexpr size_t kWindow = 8;
    const std::string payload(256 * 1024, 'L');
    assert(n1.send_live_begin(2, 0, 9, 5000));

    size_t sent = 0, acked = 0, received = 0;
    bool end_received = false;
    auto pump_send = [&] {
        while (sent < kChunks && sent < acked + kWindow) {
            assert(n1.send_live_chunk(2, 0, 9, sent, payload));
            ++sent;
        }
        if (sent == kChunks && acked == kChunks)
            assert(n1.send_live_end(2, 0, 9, 5000));
    };
    pump_send();

    assert(wait_until([&] {
        std::vector<ReplInboundEvent> q2;
        if (n2.queue(0).drain(q2, 64)) {
            for (const auto& ev : q2) {
                if (ev.type == ReplWireType::live_chunk) {
                    assert(ev.after_lsn == received && ev.payload.size() == payload.size());
                    ++received;
                    assert(n2.send_live_ack(1, 0, 9, received));
                } else if (ev.type == ReplWireType::live_end) {
                    end_received = true;
                }
            }
        }
        std::vector<ReplInboundEvent> q1;
        if (n1.queue(0).drain(q1, 64)) {
            for (const auto& ev : q1) {
                if (ev.type == ReplWireType::live_ack && ev.after_lsn > acked) {
                    acked = static_cast<size_t>(ev.after_lsn);
                    pump_send();
                }
            }
        }
        return end_received && received == kChunks;
    }, std::chrono::milliseconds(15000)));

    n2.stop();
    n1.stop();
    std::cout << "[PASS] ReplTransport ACK-paced 24 MiB TWRLIVE1 stream (>16 MiB kMaxBuf)\n";
}

} // namespace

int main() {
    test_watermark_file();
    test_repl_transport_dynamic_and_live_stream();
    test_repl_transport_multithreaded_and_decoupled();
    test_repl_transport_paced_large_live_stream();
    std::cout << "All repl_transport_test checks passed.\n";
    return 0;
}
