// SPDX-License-Identifier: BUSL-1.1
// Gate #4: v1.0 Binary Format & Wire Protocol Freeze Compatibility Test Suite.
//
// Locks byte-exact golden vectors and round-trip + negative corruption assertions for:
//   1. WatermarkFile      (TWRWM01  — 128-byte A/B double-buffered CRC32C file)
//   2. Group0State        (TWRG0_1  — base topology snapshot)
//   3. Group0State + EXT2 (TWRG0_1 + EXT2 — explicit slot ranges & migrating slots)
//   4. ReplBatch          (TWRPB01  — primary->backup mutation batch wire frame)
//   5. Ack                (TWRACK1  — backup->primary 44-byte ACK wire frame)
//   6. LivePartitionChunk (TWRLIVE1 — live-record partition streaming wire frame)
//
// Any accidental change to field ordering, widths, endianness, magic headers, or
// checksums in v1.0.x rolling upgrades will immediately fail this test.
// See docs/format-freeze.md for the frozen byte-level specifications.

#include "group0.hpp"
#include "primary_backup.hpp"
#include "repl_watermark.hpp"

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unistd.h>
#include <vector>

namespace {

using namespace tower;
using namespace tower::repl;
using namespace tower::cluster;

void require(bool cond, const std::string& msg) {
    if (!cond) {
        std::cerr << "[FAIL] " << msg << "\n";
        std::exit(1);
    }
}

std::string to_hex(std::string_view data) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out;
    out.reserve(data.size() * 2);
    for (unsigned char c : data) {
        out.push_back(kHex[c >> 4]);
        out.push_back(kHex[c & 0x0f]);
    }
    return out;
}

std::string from_hex(std::string_view hex) {
    require(hex.size() % 2 == 0, "hex string must have even length");
    auto nibble = [](char c) -> uint8_t {
        if (c >= '0' && c <= '9')
            return static_cast<uint8_t>(c - '0');
        if (c >= 'a' && c <= 'f')
            return static_cast<uint8_t>(10 + (c - 'a'));
        if (c >= 'A' && c <= 'F')
            return static_cast<uint8_t>(10 + (c - 'A'));
        throw std::runtime_error("invalid hex digit");
    };
    std::string out;
    out.reserve(hex.size() / 2);
    for (size_t i = 0; i < hex.size(); i += 2) {
        uint8_t b = static_cast<uint8_t>((nibble(hex[i]) << 4) | nibble(hex[i + 1]));
        out.push_back(static_cast<char>(b));
    }
    return out;
}

std::string read_file_bytes(const std::filesystem::path& p) {
    std::ifstream ifs(p, std::ios::binary);
    require(ifs.good(), "failed to open file for reading: " + p.string());
    return std::string((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
}

void write_file_bytes(const std::filesystem::path& p, std::string_view bytes) {
    std::ofstream ofs(p, std::ios::binary | std::ios::trunc);
    require(ofs.good(), "failed to open file for writing: " + p.string());
    ofs.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    ofs.flush();
    require(ofs.good(), "failed to write file: " + p.string());
}

// ---------------------------------------------------------------------------
// Canonical fixture builders (deterministic inputs for v1.0 golden vectors)
// ---------------------------------------------------------------------------

Group0State make_canonical_group0_base() {
    Group0State g;
    g.slot_scheme = SlotScheme::crc16_16384;
    g.topology_epoch = 4;
    g.partition_count = 2;
    g.replication_factor = 3;
    g.default_lease_ms = 5000;
    g.heartbeat_timeout_ms = 1500;

    g.nodes[1] = NodeInfo{1, "10.0.0.1", 6379, 7380, 4, true, 1700000001000ULL};
    g.nodes[2] = NodeInfo{2, "10.0.0.2", 6379, 7380, 4, true, 1700000002000ULL};
    g.nodes[3] = NodeInfo{3, "10.0.0.3", 6379, 7380, 4, false, 1700000000500ULL};

    g.namespaces["frequency_caps"] =
        NamespacePolicyMeta{"frequency_caps", DurabilityTier::durable, 10, 86400000ULL};
    g.namespaces["user_profiles"] =
        NamespacePolicyMeta{"user_profiles", DurabilityTier::periodic, 50, 3600000ULL};

    PartitionPlacement p0;
    p0.partition_id = 0;
    p0.epoch = 2;
    p0.primary_node = 1;
    p0.owner_core = 0;
    p0.replicas = {1, 2, 3};
    p0.isr = {1, 2};
    p0.lease_until_ms = 1700000006000ULL;

    PartitionPlacement p1;
    p1.partition_id = 1;
    p1.epoch = 3;
    p1.primary_node = 2;
    p1.owner_core = 1;
    p1.replicas = {2, 3, 1};
    p1.isr = {2, 1};
    p1.lease_until_ms = 1700000007000ULL;

    g.partitions = {p0, p1};
    return g;
}

Group0State make_canonical_group0_ext2() {
    Group0State g = make_canonical_group0_base();
    g.topology_epoch = 5;
    g.partitions[0].has_explicit_slots = true;
    g.partitions[0].slot_lo = 0;
    g.partitions[0].slot_hi = 8191;
    g.partitions[1].has_explicit_slots = true;
    g.partitions[1].slot_lo = 8192;
    g.partitions[1].slot_hi = 16383;
    g.migrating_slots[42] = 1;
    g.migrating_slots[8191] = 1;
    return g;
}

ReplBatch make_canonical_repl_batch() {
    ReplBatch b;
    b.partition_id = 1;
    b.epoch = 7;
    b.lsn = 12345;
    b.tier = ReplTier::durable;
    b.mutations.push_back(ReplMutation::make_set("fc:u1", "42", 1700086400000ULL));
    b.mutations.push_back(ReplMutation::make_del("fc:u2"));
    return b;
}

ReplAck make_canonical_ack() {
    ReplAck a;
    a.node_id = 2;
    a.epoch = 7;
    a.lsn = 12345;
    a.durable = true;
    a.partition_id = 1;
    return a;
}

LivePartitionChunk make_canonical_live_chunk() {
    LivePartitionChunk c;
    c.partition_id = 1;
    c.epoch = 7;
    c.base_lsn = 12345;
    c.chunk_index = 0;
    c.final_chunk = true;
    c.records.push_back(Record{"up:1001", "seg=a,b", 1700090000000ULL, false});
    c.records.push_back(Record{"up:1002", "seg=c", 0ULL, false});
    return c;
}

// ---------------------------------------------------------------------------
// Frozen v1.0 Golden Hex Vectors (locked by docs/format-freeze.md)
// ---------------------------------------------------------------------------
static constexpr std::string_view kGoldenWatermarkHex =
    "545752574d30310007000000000000002a000000000000000300000000000000"
    "0100000000000000b4162e320000000000000000000000000000000000000000"
    "545752574d303100070000000000000063000000000000000300000000000000"
    "02000000000000001816728e0000000000000000000000000000000000000000";

static constexpr std::string_view kGoldenGroup0BaseHex =
    "54575247305f3101040000000000000002000000030000008813000000000000"
    "dc0500000000000003000000010000000800000031302e302e302e31eb180000"
    "d41c00000400000001e86be5cf8b010000020000000800000031302e302e302e"
    "32eb180000d41c00000400000001d06fe5cf8b01000003000000080000003130"
    "2e302e302e33eb180000d41c00000400000000f469e5cf8b010000020000000e"
    "0000006672657175656e63795f63617073000a00000000000000005c26050000"
    "00000d000000757365725f70726f66696c657301320000000000000080ee3600"
    "00000000020000000000000002000000000000000100000000000000707fe5cf"
    "8b01000003000000010000000200000003000000020000000100000002000000"
    "01000000030000000000000002000000010000005883e5cf8b01000003000000"
    "020000000300000001000000020000000200000001000000fb9890f4f51a667d";

static constexpr std::string_view kGoldenGroup0Ext2Hex =
    "54575247305f3101050000000000000002000000030000008813000000000000"
    "dc0500000000000003000000010000000800000031302e302e302e31eb180000"
    "d41c00000400000001e86be5cf8b010000020000000800000031302e302e302e"
    "32eb180000d41c00000400000001d06fe5cf8b01000003000000080000003130"
    "2e302e302e33eb180000d41c00000400000000f469e5cf8b010000020000000e"
    "0000006672657175656e63795f63617073000a00000000000000005c26050000"
    "00000d000000757365725f70726f66696c657301320000000000000080ee3600"
    "00000000020000000000000002000000000000000100000000000000707fe5cf"
    "8b01000003000000010000000200000003000000020000000100000002000000"
    "01000000030000000000000002000000010000005883e5cf8b01000003000000"
    "0200000003000000010000000200000002000000010000004558543202000000"
    "0100000000ff1f00000100200000ff3f0000020000002a00000001000000ff1f"
    "000001000000de60e584fea9e76b";

static constexpr std::string_view kGoldenReplBatchHex =
    "5457525042303100010000000700000000000000393000000000000002000000"
    "000005000200000000c40bd58b01000066633a75313432010105000000000000"
    "0000000000000066633a7532a8bda855b3a606cfbfac1b7d";

static constexpr std::string_view kGoldenAckHex =
    "54575241434b3101020000000100000007000000000000003930000000000000"
    "e938cc7979fc1714a6fb9e70";

static constexpr std::string_view kGoldenLiveChunkHex =
    "5457524c49564531010000000700000000000000393000000000000000000000"
    "010200000080b242d58b01000007000700000075703a313030317365673d612c"
    "62000000000000000007000500000075703a313030327365673d630883b16959"
    "eca19317871cc3";

void dump_vectors(const std::filesystem::path& tmpdir) {
    auto wm_path = tmpdir / "dump.wm";
    {
        auto wf = WatermarkFile::open(wm_path.string());
        require(wf.save(3, 7, 42), "dump watermark save #1");
        require(wf.save(3, 7, 99), "dump watermark save #2");
    }
    std::cout << "WATERMARK=" << to_hex(read_file_bytes(wm_path)) << "\n";
    std::cout << "GROUP0_BASE=" << to_hex(make_canonical_group0_base().snapshot()) << "\n";
    std::cout << "GROUP0_EXT2=" << to_hex(make_canonical_group0_ext2().snapshot()) << "\n";
    std::cout << "REPL_BATCH=" << to_hex(make_canonical_repl_batch().encode()) << "\n";
    std::cout << "ACK=" << to_hex(make_canonical_ack().encode()) << "\n";
    std::cout << "LIVE_CHUNK=" << to_hex(make_canonical_live_chunk().encode()) << "\n";
}

void test_watermark_golden(const std::filesystem::path& tmpdir) {
    const std::string golden = from_hex(kGoldenWatermarkHex);
    require(golden.size() == WatermarkFile::kFileBytes, "WatermarkFile golden must be 128 bytes");
    require(std::memcmp(golden.data(), "TWRWM01\0", 8) == 0, "Slot A TWRWM01 magic");
    require(std::memcmp(golden.data() + 64, "TWRWM01\0", 8) == 0, "Slot B TWRWM01 magic");

    // 1. Decode frozen golden file -> Slot B wins (seq=2 > seq=1).
    auto golden_path = tmpdir / "golden.wm";
    write_file_bytes(golden_path, golden);
    {
        auto wf = WatermarkFile::open(golden_path.string());
        auto rec = wf.load();
        require(rec.has_value(), "WatermarkFile golden load failed");
        require(rec->partition_id == 3 && rec->epoch == 7 && rec->lsn == 99 && rec->flags == 0 &&
                    rec->seq == 2,
                "WatermarkFile golden decoded fields mismatch");
    }

    // 2. Encode fresh file with same saves -> byte-exact match with golden vector.
    auto fresh_path = tmpdir / "fresh.wm";
    {
        auto wf = WatermarkFile::open(fresh_path.string());
        require(wf.save(3, 7, 42), "WatermarkFile save #1 failed");
        require(wf.save(3, 7, 99), "WatermarkFile save #2 failed");
    }
    const std::string fresh = read_file_bytes(fresh_path);
    require(fresh == golden, "WatermarkFile re-encoded bytes drifted from v1.0 golden vector");

    // 3. Corrupt 1 byte in Slot B -> falls back cleanly to Slot A (seq=1, lsn=42).
    std::string corrupted = golden;
    corrupted[64 + 16] ^= static_cast<char>(0x01);
    auto corrupt_path = tmpdir / "corrupt_slot_b.wm";
    write_file_bytes(corrupt_path, corrupted);
    {
        auto wf = WatermarkFile::open(corrupt_path.string());
        auto rec = wf.load();
        require(rec.has_value(), "WatermarkFile fallback to Slot A failed");
        require(rec->partition_id == 3 && rec->epoch == 7 && rec->lsn == 42 && rec->seq == 1,
                "WatermarkFile Slot A fallback values mismatch");
    }

    // 4. Corrupt both slots -> load returns nullopt.
    corrupted[16] ^= static_cast<char>(0x01);
    auto both_corrupt = tmpdir / "corrupt_both.wm";
    write_file_bytes(both_corrupt, corrupted);
    {
        auto wf = WatermarkFile::open(both_corrupt.string());
        require(!wf.load().has_value(), "WatermarkFile must reject when both slots are corrupt");
    }
}

void test_group0_golden() {
    // Base TWRG0_1 (no EXT2)
    {
        const std::string golden = from_hex(kGoldenGroup0BaseHex);
        require(std::string_view(golden).starts_with("TWRG0_1"), "Group0 base TWRG0_1 magic");
        require(golden.find("EXT2") == std::string::npos, "Group0 base must not include EXT2");

        Group0State decoded;
        decoded.restore(golden);
        const Group0State expected = make_canonical_group0_base();
        require(decoded == expected, "Group0 base decoded state mismatch");
        require(decoded.snapshot() == golden,
                "Group0 base re-encoded bytes drifted from v1.0 golden vector");

        // Single-bit corruption rejected.
        std::string bad = golden;
        bad[10] ^= static_cast<char>(0x01);
        bool threw = false;
        try {
            Group0State g;
            g.restore(bad);
        } catch (const std::exception&) {
            threw = true;
        }
        require(threw, "Group0 base must reject 1-bit payload corruption");
    }

    // Extended TWRG0_1 + EXT2
    {
        const std::string golden = from_hex(kGoldenGroup0Ext2Hex);
        require(std::string_view(golden).starts_with("TWRG0_1"), "Group0 EXT2 TWRG0_1 magic");
        require(golden.find("EXT2") != std::string::npos, "Group0 EXT2 must include EXT2 magic");

        Group0State decoded;
        decoded.restore(golden);
        const Group0State expected = make_canonical_group0_ext2();
        require(decoded == expected, "Group0 EXT2 decoded state mismatch");
        require(decoded.partitions[0].has_explicit_slots && decoded.partitions[0].slot_lo == 0 &&
                    decoded.partitions[0].slot_hi == 8191,
                "Group0 EXT2 partition 0 slot range mismatch");
        require(decoded.migrating_slots.size() == 2 && decoded.migrating_slots.at(42) == 1 &&
                    decoded.migrating_slots.at(8191) == 1,
                "Group0 EXT2 migrating_slots mismatch");
        require(decoded.snapshot() == golden,
                "Group0 EXT2 re-encoded bytes drifted from v1.0 golden vector");

        // Trailing byte rejected.
        std::string bad = golden;
        bad.push_back('\0');
        bool threw = false;
        try {
            Group0State g;
            g.restore(bad);
        } catch (const std::exception&) {
            threw = true;
        }
        require(threw, "Group0 EXT2 must reject trailing bytes");
    }
}

void test_repl_batch_golden() {
    const std::string golden = from_hex(kGoldenReplBatchHex);
    require(std::string_view(golden).starts_with("TWRPB01"), "ReplBatch TWRPB01 magic");

    const ReplBatch decoded = ReplBatch::decode(golden);
    const ReplBatch expected = make_canonical_repl_batch();
    require(decoded == expected, "ReplBatch decoded fields mismatch");
    require(decoded.encode() == golden,
            "ReplBatch re-encoded bytes drifted from v1.0 golden vector");

    // Corruption rejection (payload, CRC, hash, truncation).
    for (size_t pos : {size_t{0}, size_t{7}, size_t{20}, golden.size() - 10, golden.size() - 1}) {
        std::string bad = golden;
        bad[pos] ^= static_cast<char>(0x01);
        require(!ReplBatch::try_decode(bad).has_value(),
                "ReplBatch must reject corruption at byte " + std::to_string(pos));
    }
    require(!ReplBatch::try_decode(std::string_view(golden).substr(0, golden.size() - 1)).has_value(),
            "ReplBatch must reject truncated frame");
}

void test_ack_golden() {
    const std::string golden = from_hex(kGoldenAckHex);
    require(golden.size() == ReplAck::encoded_bytes && golden.size() == 44,
            "Ack golden must be exactly 44 bytes");
    require(std::string_view(golden).starts_with("TWRACK1"), "Ack TWRACK1 magic");

    const ReplAck decoded = ReplAck::decode(golden);
    const ReplAck expected = make_canonical_ack();
    require(decoded == expected, "Ack decoded fields mismatch");
    require(decoded.encode() == golden, "Ack re-encoded bytes drifted from v1.0 golden vector");

    // Non-durable Ack round-trip.
    ReplAck mem_ack = expected;
    mem_ack.durable = false;
    const std::string mem_wire = mem_ack.encode();
    require(mem_wire.size() == 44 && static_cast<uint8_t>(mem_wire[7]) == 0,
            "Ack durable flag offset [7] mismatch");
    require(ReplAck::decode(mem_wire) == mem_ack, "non-durable Ack round-trip mismatch");

    // Corruption & length rejection.
    std::string bad = golden;
    bad[12] ^= static_cast<char>(0x80);
    require(!ReplAck::try_decode(bad).has_value(), "Ack must reject corrupted frame");
    require(!ReplAck::try_decode(golden + "x").has_value(), "Ack must reject extra trailing byte");
}

void test_live_chunk_golden() {
    const std::string golden = from_hex(kGoldenLiveChunkHex);
    require(std::string_view(golden).starts_with("TWRLIVE1"), "LivePartitionChunk TWRLIVE1 magic");

    const LivePartitionChunk decoded = LivePartitionChunk::decode(golden);
    const LivePartitionChunk expected = make_canonical_live_chunk();
    require(decoded.partition_id == expected.partition_id && decoded.epoch == expected.epoch &&
                decoded.base_lsn == expected.base_lsn &&
                decoded.chunk_index == expected.chunk_index &&
                decoded.final_chunk == expected.final_chunk &&
                decoded.records.size() == expected.records.size(),
            "LivePartitionChunk header mismatch");
    for (size_t i = 0; i < expected.records.size(); ++i) {
        require(decoded.records[i].key == expected.records[i].key &&
                    decoded.records[i].value == expected.records[i].value &&
                    decoded.records[i].expires == expected.records[i].expires &&
                    !decoded.records[i].deleted,
                "LivePartitionChunk record mismatch at index " + std::to_string(i));
    }
    require(decoded.encode() == golden,
            "LivePartitionChunk re-encoded bytes drifted from v1.0 golden vector");

    // Corruption rejection.
    for (size_t pos : {size_t{0}, size_t{32}, golden.size() - 12, golden.size() - 1}) {
        std::string bad = golden;
        bad[pos] ^= static_cast<char>(0x01);
        bool threw = false;
        try {
            (void)LivePartitionChunk::decode(bad);
        } catch (const std::exception&) {
            threw = true;
        }
        require(threw, "LivePartitionChunk must reject corruption at byte " + std::to_string(pos));
    }
}

} // namespace

int main(int argc, char** argv) {
    const auto tmpdir =
        std::filesystem::temp_directory_path() / ("tower_fmt_compat_" + std::to_string(::getpid()));
    std::filesystem::create_directories(tmpdir);

    struct Cleanup {
        std::filesystem::path dir;
        ~Cleanup() {
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    } cleanup{tmpdir};

    if (argc > 1 && std::string_view(argv[1]) == "--dump") {
        dump_vectors(tmpdir);
        return 0;
    }

    test_watermark_golden(tmpdir);
    test_group0_golden();
    test_repl_batch_golden();
    test_ack_golden();
    test_live_chunk_golden();

    std::cout << "[PASS] format_compat: all v1.0 golden binary format & wire vectors verified "
                 "(TWRWM01, TWRG0_1, TWRG0_1+EXT2, TWRPB01, TWRACK1, TWRLIVE1)\n";
    return 0;
}
