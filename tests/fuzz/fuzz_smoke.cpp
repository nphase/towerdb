// SPDX-License-Identifier: BUSL-1.1
// Deterministic smoke-fuzz driver exercising fuzz_resp_one, fuzz_wire_one, and
// fuzz_watermark_one with 3,000+ seeded, boundary, bit-flipped, and re-sealed inputs.
#include "cluster_topology.hpp"
#include "crc32c.hpp"
#include "group0.hpp"
#include "primary_backup.hpp"
#include "repl_watermark.hpp"
#include "resp.hpp"
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <random>
#include <string>
#include <string_view>
#include <vector>

void fuzz_resp_one(const uint8_t* data, size_t size);
void fuzz_wire_one(const uint8_t* data, size_t size);
void fuzz_watermark_one(const uint8_t* data, size_t size);

namespace {

std::string resp_cmd(std::initializer_list<std::string_view> parts) {
    std::string out = "*" + std::to_string(parts.size()) + "\r\n";
    for (auto p : parts) {
        out += "$" + std::to_string(p.size()) + "\r\n";
        out.append(p.data(), p.size());
        out += "\r\n";
    }
    return out;
}

void run_resp(const std::string& s, size_t& count) {
    fuzz_resp_one(reinterpret_cast<const uint8_t*>(s.data()), s.size());
    ++count;
}

void run_wire(const std::string& s, size_t& count) {
    fuzz_wire_one(reinterpret_cast<const uint8_t*>(s.data()), s.size());
    ++count;
}

void run_wm(const std::string& s, size_t& count) {
    fuzz_watermark_one(reinterpret_cast<const uint8_t*>(s.data()), s.size());
    ++count;
}

std::string random_bytes(std::mt19937_64& rng, size_t len) {
    std::string out(len, '\0');
    for (size_t i = 0; i < len; ++i)
        out[i] = static_cast<char>(rng() & 0xffu);
    return out;
}

std::string mutate_copy(std::mt19937_64& rng, const std::string& base) {
    std::string s = base;
    if (s.empty())
        return random_bytes(rng, 1 + (rng() % 16));
    const unsigned mode = static_cast<unsigned>(rng() % 6);
    if (mode == 0) {
        // Single bit flip
        const size_t pos = rng() % s.size();
        s[pos] = static_cast<char>(static_cast<uint8_t>(s[pos]) ^ (1u << (rng() % 8)));
    } else if (mode == 1) {
        // 1..4 random byte overwrites
        const size_t flips = 1 + (rng() % 4);
        for (size_t i = 0; i < flips; ++i)
            s[rng() % s.size()] = static_cast<char>(rng() & 0xffu);
    } else if (mode == 2) {
        // Truncate
        s.resize(rng() % s.size());
    } else if (mode == 3) {
        // Append trailing garbage
        s += random_bytes(rng, 1 + (rng() % 16));
    } else if (mode == 4) {
        // Interesting boundary byte (0x00, 0x01, 0x7f, 0x80, 0xff)
        static constexpr uint8_t kEdge[] = {0x00, 0x01, 0x02, 0x7f, 0x80, 0xfe, 0xff};
        const size_t pos = rng() % s.size();
        s[pos] = static_cast<char>(kEdge[rng() % sizeof(kEdge)]);
    } else {
        // Delete a small slice
        const size_t pos = rng() % s.size();
        const size_t del = std::min<size_t>(s.size() - pos, 1 + (rng() % 8));
        s.erase(pos, del);
    }
    return s;
}

void put_le32(char* dst, uint32_t v) {
    for (int i = 0; i < 4; ++i)
        dst[i] = static_cast<char>((v >> (i * 8)) & 0xffu);
}

void put_le64(char* dst, uint64_t v) {
    for (int i = 0; i < 8; ++i)
        dst[i] = static_cast<char>((v >> (i * 8)) & 0xffu);
}

// Re-seals a frame ending in [crc32c:4][hash_key:8] (TWRPB01, TWRACK1, TWRLIVE1).
void reseal_crc_hash_trailer(std::string& frame) {
    if (frame.size() < 12)
        return;
    frame.resize(frame.size() - 12);
    tower::repl::detail::seal_trailer(frame);
}

// Re-seals a frame ending in [hash_key:8] (TWRG0_1, TWRXFER1, TWRXFER2).
void reseal_hash_trailer(std::string& frame) {
    if (frame.size() < 8)
        return;
    frame.resize(frame.size() - 8);
    tower::cluster::append_u64(frame, tower::hash_key(frame));
}

std::string make_watermark_slot(uint32_t pid, uint64_t epoch, uint64_t lsn, uint32_t flags,
                                uint64_t seq) {
    std::string slot(tower::repl::WatermarkFile::kRecordBytes, '\0');
    std::memcpy(slot.data(), tower::repl::WatermarkFile::kMagic.data(),
                tower::repl::WatermarkFile::kMagic.size());
    put_le64(slot.data() + 8, epoch);
    put_le64(slot.data() + 16, lsn);
    put_le32(slot.data() + 24, pid);
    put_le32(slot.data() + 28, flags);
    put_le64(slot.data() + 32, seq);
    const uint32_t crc = tower::crc32c::compute(std::string_view(slot.data(), 40));
    put_le32(slot.data() + 40, crc);
    return slot;
}

size_t run_resp_suite(std::mt19937_64& rng) {
    size_t count = 0;
    const uint64_t ver_v1 = tower::record_version("v1", 0);
    const std::string ver_str = std::to_string(ver_v1);

    std::vector<std::string> seeds = {
        resp_cmd({"SET", "k1", "v1"}),
        resp_cmd({"GET", "k1"}),
        resp_cmd({"GET", "missing"}),
        resp_cmd({"SET", "k2", "v2", "EX", "60"}),
        resp_cmd({"SET", "k3", "v3", "PX", "5000", "NX"}),
        resp_cmd({"SET", "k1", "v1_updated", "XX"}),
        resp_cmd({"INCRLIMIT", "rl:user1", "5", "60000"}),
        resp_cmd({"INCRLIMIT", "rl:user1", "5", "60000", "3"}),
        resp_cmd({"INCRLIMIT", "rl:user1", "0", "1000", "-1"}),
        resp_cmd({"GETMETA", "k1"}),
        resp_cmd({"GETMETA", "missing"}),
        resp_cmd({"CAS", "k1", ver_str, "v1_cas"}),
        resp_cmd({"CAS", "k1", "0", "v_create", "PX", "2000"}),
        resp_cmd({"CAS", "k_new", "0", "v_new", "EX", "10"}),
        resp_cmd({"TOUCHTTL", "k1", "5000"}),
        resp_cmd({"TOUCHTTL", "missing", "5000"}),
        resp_cmd({"MSET", "a", "1", "b", "2", "ttl:c", "3"}),
        resp_cmd({"MGET", "a", "b", "ttl:c", "missing"}),
        resp_cmd({"EXPIRE", "k1", "30"}),
        resp_cmd({"PEXPIRE", "k2", "30000"}),
        resp_cmd({"TTL", "k1"}),
        resp_cmd({"PTTL", "k2"}),
        resp_cmd({"DEL", "k1", "k2", "missing"}),
        resp_cmd({"UNLINK", "a", "b"}),
        resp_cmd({"EXISTS", "a", "ttl:c"}),
        resp_cmd({"INCR", "cnt"}),
        resp_cmd({"DECR", "cnt"}),
        resp_cmd({"PING"}),
        resp_cmd({"HELLO", "3"}),
        "SET inline_k inline_v\r\nGET inline_k\r\n",
        resp_cmd({"SET", "p1", "v1"}) + resp_cmd({"GETMETA", "p1"}) +
            resp_cmd({"TOUCHTTL", "p1", "1000"}) + resp_cmd({"DEL", "p1"}),
    };

    // Boundary & malformed RESP inputs
    std::vector<std::string> boundaries = {
        "",
        "\r\n",
        "*0\r\n",
        "*-1\r\n",
        "*129\r\n",
        "$0\r\n\r\n",
        "$-1\r\n",
        "$999999999999\r\n",
        "*1\r\n$3\r\nGET\r\n",
        "*2\r\n$3\r\nGET\r\n$5\r\nab\0cd\r\n",
        resp_cmd({"SET", std::string(256, 'k'), std::string(8192, 'v')}),
        resp_cmd({"SET", std::string(257, 'k'), "v"}),
        resp_cmd({"SET", "k", std::string(8193, 'v')}),
        resp_cmd({"EXPIRE", "k1", "-999999999999999999"}),
        resp_cmd({"EXPIRE", "k1", "9223372036854775807"}),
        resp_cmd({"CAS", "k1", "18446744073709551615", "v"}),
        resp_cmd({"INCRLIMIT", "rl:big", "9223372036854775807", "9223372036854775807"}),
    };

    for (const auto& s : seeds)
        run_resp(s, count);
    for (const auto& b : boundaries)
        run_resp(b, count);

    // Mutate valid seeds (~900 cases)
    for (size_t i = 0; i < 900; ++i) {
        const auto& base = seeds[i % seeds.size()];
        run_resp(mutate_copy(rng, base), count);
    }

    // Pure random payloads (~300 cases)
    for (size_t i = 0; i < 300; ++i) {
        run_resp(random_bytes(rng, rng() % 256), count);
    }
    return count;
}

size_t run_wire_suite(std::mt19937_64& rng) {
    size_t count = 0;

    // Build valid frames for all 5 wire formats
    tower::repl::ReplBatch b1;
    b1.partition_id = 3;
    b1.epoch = 7;
    b1.lsn = 42;
    b1.tier = tower::repl::ReplTier::durable;
    b1.mutations.push_back(tower::repl::ReplMutation::make_set("user:1", "val1", 999999));
    b1.mutations.push_back(tower::repl::ReplMutation::make_del("user:2"));
    std::string raw_batch1 = b1.encode();

    tower::repl::ReplBatch b2;
    b2.partition_id = 0;
    b2.epoch = 1;
    b2.lsn = 1;
    b2.tier = tower::repl::ReplTier::async;
    std::string raw_batch2 = b2.encode();

    tower::repl::Ack ack1{2, 7, 42, true, 3};
    std::string raw_ack1 = ack1.encode();

    tower::repl::Ack ack2{1, 1, 1, false, 0};
    std::string raw_ack2 = ack2.encode();

    tower::repl::LivePartitionChunk chunk1;
    chunk1.partition_id = 1;
    chunk1.epoch = 4;
    chunk1.base_lsn = 100;
    chunk1.chunk_index = 0;
    chunk1.final_chunk = true;
    chunk1.records.push_back(tower::Record{"k_live", "v_live", 123456, false});
    chunk1.records.push_back(tower::Record{"k_live2", "v_live2", 0, false});
    std::string raw_live1 = chunk1.encode();

    tower::cluster::Group0State g0_empty;
    std::string raw_g0_empty = g0_empty.snapshot();

    tower::cluster::Group0State g0_full;
    (void)g0_full.apply({"G0.REGISTER", "1", "127.0.0.1", "6381", "16381", "2"}, 1000);
    (void)g0_full.apply({"G0.REGISTER", "2", "127.0.0.1", "6382", "16382", "2"}, 1000);
    (void)g0_full.apply({"G0.REGISTER", "3", "127.0.0.1", "6383", "16383", "2"}, 1000);
    (void)g0_full.apply({"G0.CONFIGURE_NS", "ads:", "DURABLE", "0", "30000"}, 1000);
    (void)g0_full.apply({"G0.CONFIGURE_NS", "cache:", "ASYNC", "100", "5000"}, 1000);
    (void)g0_full.apply({"G0.INIT_PARTITIONS", "4", "3", "CRC16_16384"}, 1000);
    std::string raw_g0_full = g0_full.snapshot();

    tower::cluster::SlotTransfer xfer1;
    xfer1.scheme = tower::cluster::SlotScheme::hash65536;
    xfer1.slot = tower::cluster::slot_of("slotkey1", xfer1.scheme);
    xfer1.src_group = 0;
    xfer1.dst_group = 1;
    xfer1.new_epoch = 2;
    xfer1.records.push_back(tower::Record{"slotkey1", "slotval1", 0, false});
    std::string raw_xfer1 = xfer1.encode();

    tower::cluster::SlotTransfer xfer2;
    xfer2.scheme = tower::cluster::SlotScheme::crc16_16384;
    xfer2.slot = tower::cluster::slot_of("{tag}k1", xfer2.scheme);
    xfer2.src_group = 1;
    xfer2.dst_group = 2;
    xfer2.new_epoch = 5;
    xfer2.records.push_back(tower::Record{"{tag}k1", "val_a", 5000, false});
    xfer2.records.push_back(tower::Record{"{tag}k2", "val_b", 0, false});
    std::string raw_xfer2 = xfer2.encode();

    struct Seed {
        std::string frame;
        size_t magic_len;
        bool crc_hash_trailer;
    };
    std::vector<Seed> seeds = {
        {raw_batch1, 7, true},
        {raw_batch2, 7, true},
        {raw_ack1, 7, true},
        {raw_ack2, 7, true},
        {raw_live1, 8, true},
        {raw_g0_empty, 7, false},
        {raw_g0_full, 7, false},
        {raw_xfer1, 8, false},
        {raw_xfer2, 8, false},
    };

    // Exact valid frames + prefix truncations
    run_wire("", count);
    for (const auto& seed : seeds) {
        run_wire(seed.frame, count);
        for (size_t cut : {size_t{1}, seed.magic_len, seed.frame.size() / 2,
                           seed.frame.size() > 1 ? seed.frame.size() - 1 : size_t{0}}) {
            if (cut < seed.frame.size())
                run_wire(seed.frame.substr(0, cut), count);
        }
    }

    // Raw mutations (bit flips, truncations, extensions) (~600 cases)
    for (size_t i = 0; i < 600; ++i) {
        const auto& seed = seeds[i % seeds.size()];
        run_wire(mutate_copy(rng, seed.frame), count);
    }

    // Post-checksum inner-field mutations: mutate body after magic, then re-seal trailer (~500 cases)
    for (size_t i = 0; i < 500; ++i) {
        const auto& seed = seeds[i % seeds.size()];
        const size_t trailer_len = seed.crc_hash_trailer ? 12 : 8;
        if (seed.frame.size() <= seed.magic_len + trailer_len)
            continue;
        std::string m = seed.frame;
        const size_t body_end = m.size() - trailer_len;
        const size_t body_span = body_end - seed.magic_len;
        const size_t flips = 1 + (rng() % 3);
        for (size_t f = 0; f < flips; ++f) {
            const size_t pos = seed.magic_len + (rng() % body_span);
            if ((rng() & 1u) == 0)
                m[pos] = static_cast<char>(static_cast<uint8_t>(m[pos]) ^ (1u << (rng() % 8)));
            else
                m[pos] = static_cast<char>(rng() & 0xffu);
        }
        if (seed.crc_hash_trailer)
            reseal_crc_hash_trailer(m);
        else
            reseal_hash_trailer(m);
        run_wire(m, count);
    }

    // Magic-prefixed and pure random bytes (~200 cases)
    static constexpr std::string_view kMagics[] = {"TWRPB01", "TWRACK1",  "TWRLIVE1",
                                                   "TWRG0_1", "TWRXFER1", "TWRXFER2"};
    for (size_t i = 0; i < 200; ++i) {
        std::string s;
        if (i < 120)
            s = std::string(kMagics[i % 6]) + random_bytes(rng, rng() % 160);
        else
            s = random_bytes(rng, rng() % 200);
        run_wire(s, count);
    }

    return count;
}

size_t run_watermark_suite(std::mt19937_64& rng) {
    size_t count = 0;

    std::string slot_a = make_watermark_slot(0, 1, 10, 0, 1);
    std::string slot_b = make_watermark_slot(0, 1, 15, 0, 2);
    std::string slot_zero_seq = make_watermark_slot(0, 1, 20, 0, 0);
    std::string corrupt_slot(64, '\x5a');

    std::vector<std::string> valid_seeds = {
        slot_a + slot_b,
        slot_b + slot_a,
        slot_a + corrupt_slot,
        corrupt_slot + slot_b,
        slot_a,
        slot_zero_seq + slot_zero_seq,
        corrupt_slot + corrupt_slot,
        "",
    };

    for (const auto& s : valid_seeds)
        run_wm(s, count);

    // Exact boundary lengths 0..256
    for (size_t len : {size_t{0},  size_t{1},   size_t{7},   size_t{8},   size_t{39},
                       size_t{40}, size_t{44},  size_t{63},  size_t{64},  size_t{65},
                       size_t{127}, size_t{128}, size_t{129}, size_t{255}, size_t{256}}) {
        std::string s = slot_a + slot_b + random_bytes(rng, 128);
        s.resize(len);
        run_wm(s, count);
    }

    // Mutated watermark files (bit flips, truncations, extensions) (~400 cases)
    for (size_t i = 0; i < 400; ++i) {
        const auto& base = valid_seeds[i % 4];
        std::string m = mutate_copy(rng, base);
        // Flip CRC byte in most cases so we don't trigger excessive fsyncs
        if (m.size() >= 44 && (i % 16) != 0)
            m[40] = static_cast<char>(static_cast<uint8_t>(m[40]) ^ 0xffu);
        run_wm(m, count);
    }

    // Valid re-CRC'd slot mutations (~24 cases exercising save() + reopen())
    for (size_t i = 0; i < 24; ++i) {
        std::string s = make_watermark_slot(static_cast<uint32_t>(rng() % 64), rng() % 1000,
                                            rng() % 100000, static_cast<uint32_t>(rng() & 0xffu),
                                            1 + (rng() % 10000)) +
                        make_watermark_slot(static_cast<uint32_t>(rng() % 64), rng() % 1000,
                                            rng() % 100000, static_cast<uint32_t>(rng() & 0xffu),
                                            1 + (rng() % 10000));
        run_wm(s, count);
    }

    // Pure random 0..256-byte payloads (~350 cases)
    for (size_t i = 0; i < 350; ++i) {
        run_wm(random_bytes(rng, rng() % 257), count);
    }

    return count;
}

} // namespace

int main() {
    const auto t0 = std::chrono::steady_clock::now();
    std::mt19937_64 rng(0x546f776572467a31ULL);

    const size_t resp_n = run_resp_suite(rng);
    const size_t wire_n = run_wire_suite(rng);
    const size_t wm_n = run_watermark_suite(rng);
    const size_t total = resp_n + wire_n + wm_n;

    const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::steady_clock::now() - t0)
                                .count();

    std::cout << "fuzz_smoke PASS: total=" << total << " (resp=" << resp_n << ", wire=" << wire_n
              << ", watermark=" << wm_n << ") in " << elapsed_ms << "ms\n";
    return total >= 3000 ? 0 : 1;
}
