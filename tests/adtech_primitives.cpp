// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
#include "namespace_config.hpp"
#include "resp.hpp"
#include "server_config.hpp"
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <vector>

using namespace tower;

#define CHECK(x)                                                                                   \
    do {                                                                                           \
        if (!(x))                                                                                  \
            throw std::runtime_error(std::string("CHECK failed at line ") +                        \
                                     std::to_string(__LINE__) + ": " + #x);                        \
    } while (0)

namespace {

struct Disk : Device {
    std::string data;
    explicit Disk(size_t nblocks = 1024) {
        blocks = nblocks;
        data.resize(blocks * page);
    }
    void transfer(uint64_t b, char* p, size_t n, bool w) override {
        if (w)
            std::memcpy(data.data() + b * page, p, n * page);
        else
            std::memcpy(p, data.data() + b * page, n * page);
    }
    void sync() override {}
};

// Parse simple RESP2/RESP3 replies produced by execute() for clear assertions.
struct RespItem {
    char type = 0; // '+', '-', ':', '$', '*', '_'
    std::string str;
    int64_t num = 0;
    bool is_null = false;
    std::vector<RespItem> array;
};

RespItem parse_resp_at(View s, size_t& pos) {
    CHECK(pos < s.size());
    RespItem item;
    item.type = s[pos++];
    auto nl = s.find("\r\n", pos);
    CHECK(nl != View::npos);
    View head = s.substr(pos, nl - pos);
    pos = nl + 2;
    if (item.type == '+' || item.type == '-') {
        item.str = std::string(head);
        return item;
    }
    if (item.type == '_') {
        CHECK(head.empty());
        item.is_null = true;
        return item;
    }
    if (item.type == ':') {
        item.num = std::stoll(std::string(head));
        return item;
    }
    if (item.type == '$') {
        int64_t len = std::stoll(std::string(head));
        if (len == -1) {
            item.is_null = true;
            return item;
        }
        CHECK(len >= 0 && pos + static_cast<size_t>(len) + 2 <= s.size());
        item.str = std::string(s.substr(pos, static_cast<size_t>(len)));
        CHECK(s.substr(pos + static_cast<size_t>(len), 2) == "\r\n");
        pos += static_cast<size_t>(len) + 2;
        return item;
    }
    if (item.type == '*') {
        int64_t count = std::stoll(std::string(head));
        CHECK(count >= 0);
        item.array.reserve(static_cast<size_t>(count));
        for (int64_t i = 0; i < count; ++i)
            item.array.push_back(parse_resp_at(s, pos));
        return item;
    }
    CHECK(false);
    return item;
}

RespItem parse_resp(View s) {
    size_t pos = 0;
    auto item = parse_resp_at(s, pos);
    CHECK(pos == s.size());
    return item;
}

void expect_toml_error(View text, size_t expected_line) {
    bool threw = false;
    try {
        (void)NamespaceTable::parse(text);
    } catch (const std::invalid_argument& e) {
        threw = true;
        std::string msg = e.what();
        CHECK(msg.find("line " + std::to_string(expected_line)) != std::string::npos);
    }
    CHECK(threw);
}

void test_toml_parser() {
    const std::string roadmap_toml =
        "# Adtech namespace configuration\r\n"
        "\r\n"
        "[namespace.profiles] # user profiles\r\n"
        "durability = \"periodic\" # batched sync\r\n"
        "flush_interval_ms = 10\r\n"
        "default_ttl = \"30d\"\r\n"
        "\n"
        "[namespace.frequency_caps]\n"
        "durability = \"durable\"\n"
        "default_ttl = \"24h\"\n"
        "\n"
        "[namespace.audiences]\n"
        "durability = 'async'\n"
        "default_ttl = '7d'\n"
        "\n"
        "[namespace.fast-edge_1]\n"
        "durability = \"async\"\n"
        "default_ttl = \"250ms\"\n"
        "\n"
        "[namespace.short_sec]\n"
        "default_ttl = \"45s\"\n"
        "\n"
        "[namespace.short_min]\n"
        "default_ttl = \"15m\"\n";

    auto ns = NamespaceTable::parse(roadmap_toml);
    CHECK(ns.size() == 6);
    CHECK(!ns.empty());

    const auto* profiles = ns.match("profiles:user42");
    CHECK(profiles != nullptr);
    CHECK(profiles->name == "profiles");
    CHECK(profiles->durability == NamespaceDurability::periodic);
    CHECK(profiles->flush_interval_ms == 10);
    CHECK(profiles->default_ttl_ms == 30ULL * 86400ULL * 1000ULL);

    const auto* fcaps = ns.match("frequency_caps:imp:99");
    CHECK(fcaps != nullptr);
    CHECK(fcaps->durability == NamespaceDurability::durable);
    CHECK(fcaps->flush_interval_ms == 0);
    CHECK(fcaps->default_ttl_ms == 24ULL * 3600ULL * 1000ULL);

    const auto* aud = ns.match("audiences:seg7");
    CHECK(aud != nullptr);
    CHECK(aud->durability == NamespaceDurability::async);
    CHECK(aud->default_ttl_ms == 7ULL * 86400ULL * 1000ULL);

    CHECK(ns.match("fast-edge_1:k")->default_ttl_ms == 250ULL);
    CHECK(ns.match("short_sec:k")->default_ttl_ms == 45000ULL);
    CHECK(ns.match("short_min:k")->default_ttl_ms == 15ULL * 60000ULL);
    CHECK(ns.match("short_min:k")->durability == NamespaceDurability::durable);

    // Prefix boundary checks
    CHECK(ns.match("profiles:") == profiles);
    CHECK(ns.match("profiles") == nullptr);
    CHECK(ns.match("profiles_extra:u1") == nullptr);
    CHECK(ns.match(":profiles") == nullptr);
    CHECK(ns.match("") == nullptr);
    CHECK(ns.match("unknown:u1") == nullptr);

    // INFO summary check
    const std::string summary = ns.info_summary();
    CHECK(summary.find("namespaces:6\r\n") == 0);
    CHECK(summary.find("namespace_profiles:durability=periodic,flush_interval_ms=10,default_ttl_ms=2592000000\r\n") !=
          std::string::npos);
    CHECK(summary.find("namespace_frequency_caps:durability=durable,flush_interval_ms=0,default_ttl_ms=86400000\r\n") !=
          std::string::npos);
    CHECK(summary.find("namespace_audiences:durability=async,flush_interval_ms=0,default_ttl_ms=604800000\r\n") !=
          std::string::npos);

    // File loading + Server CLI --config wiring
    const std::string tmp_path = "/tmp/towerdb_adtech_ns_" + std::to_string(getpid()) + ".toml";
    {
        std::ofstream out(tmp_path, std::ios::binary);
        out << roadmap_toml;
    }
    auto from_file = NamespaceTable::load_file(tmp_path);
    CHECK(from_file.size() == 6);
    CHECK(from_file.match("profiles:abc")->default_ttl_ms == 30ULL * 86400ULL * 1000ULL);

    char arg0[] = "towerd";
    char arg1[] = "--file";
    char arg2[] = "/tmp/towerdb_dummy";
    char arg3[] = "--config";
    std::string path_copy = tmp_path;
    char* argv[] = {arg0, arg1, arg2, arg3, path_copy.data()};
    Config cfg = options(5, argv);
    CHECK(cfg.config_file == tmp_path);
    CHECK(cfg.namespaces.size() == 6);
    CHECK(cfg.namespaces.match("frequency_caps:u1")->durability == NamespaceDurability::durable);

    std::remove(tmp_path.c_str());

    bool missing_threw = false;
    try {
        (void)NamespaceTable::load_file("/tmp/towerdb_definitely_missing_12345.toml");
    } catch (const std::runtime_error&) {
        missing_threw = true;
    }
    CHECK(missing_threw);

    // Strict error cases with exact line numbers
    expect_toml_error("durability = \"durable\"\n", 1);
    expect_toml_error("[namespace.profiles\n", 1);
    expect_toml_error("\n[other.profiles]\n", 2);
    expect_toml_error("[namespace.]\n", 1);
    expect_toml_error("[namespace.a.b]\n", 1);
    expect_toml_error("[[namespace.profiles]]\n", 1);
    expect_toml_error("[namespace.profiles]\nunknown_key = 1\n", 2);
    expect_toml_error("[namespace.profiles]\ndurability = \"durable\"\n\n[namespace.profiles]\n", 4);
    expect_toml_error("[namespace.profiles]\ndurability = \"durable\"\ndurability = \"async\"\n", 3);
    expect_toml_error("[namespace.profiles]\ndurability = \"eventual\"\n", 2);
    expect_toml_error("[namespace.profiles]\ndurability = durable\n", 2);
    expect_toml_error("[namespace.profiles]\nflush_interval_ms = 0\n", 2);
    expect_toml_error("[namespace.profiles]\nflush_interval_ms = -5\n", 2);
    expect_toml_error("[namespace.profiles]\nflush_interval_ms = \"10\"\n", 2);
    expect_toml_error("[namespace.profiles]\nflush_interval_ms = 010\n", 2);
    expect_toml_error("[namespace.profiles]\ndefault_ttl = \"0s\"\n", 2);
    expect_toml_error("[namespace.profiles]\ndefault_ttl = \"-5s\"\n", 2);
    expect_toml_error("[namespace.profiles]\ndefault_ttl = \"10w\"\n", 2);
    expect_toml_error("[namespace.profiles]\ndefault_ttl = \"ms\"\n", 2);
    expect_toml_error("[namespace.profiles]\ndefault_ttl = \"999999999999999d\"\n", 2);
    expect_toml_error("[namespace.profiles]\ndefault_ttl = \"10s\n", 2);
    expect_toml_error("[namespace.profiles]\nnot_an_assignment\n", 2);
}

void test_incrlimit() {
    Disk disk;
    Engine db(disk, 64, true, Engine::Format::ring);
    uint64_t now = 10000;

    // Create with explicit EX TTL
    auto r1 = parse_resp(execute(db, {"INCRLIMIT", "fc:u1", "3", "10", "EX", "60"}, now, true));
    CHECK(r1.type == '*' && r1.array.size() == 3);
    CHECK(r1.array[0].num == 1 && r1.array[1].num == 3 && r1.array[2].num == 7);
    CHECK(parse_resp(execute(db, {"PTTL", "fc:u1"}, now, true)).num == 60000);

    // Subsequent increment without EX/PX preserves existing TTL
    now += 15000;
    auto r2 = parse_resp(execute(db, {"INCRLIMIT", "fc:u1", "4", "10"}, now, true));
    CHECK(r2.array[0].num == 1 && r2.array[1].num == 7 && r2.array[2].num == 3);
    CHECK(parse_resp(execute(db, {"PTTL", "fc:u1"}, now, true)).num == 45000);

    // Capped (7 + 4 > 10): leaves value and TTL untouched
    auto r3 = parse_resp(execute(db, {"INCRLIMIT", "fc:u1", "4", "10"}, now, true));
    CHECK(r3.array[0].num == 0 && r3.array[1].num == 7 && r3.array[2].num == 3);
    CHECK(parse_resp(execute(db, {"GET", "fc:u1"}, now, true)).str == "7");
    CHECK(parse_resp(execute(db, {"PTTL", "fc:u1"}, now, true)).num == 45000);

    // Exact boundary (7 + 3 == 10): allowed, remaining 0
    auto r4 = parse_resp(execute(db, {"INCRLIMIT", "fc:u1", "3", "10"}, now, true));
    CHECK(r4.array[0].num == 1 && r4.array[1].num == 10 && r4.array[2].num == 0);
    CHECK(parse_resp(execute(db, {"PTTL", "fc:u1"}, now, true)).num == 45000);

    // Already at limit: capped with remaining 0
    auto r5 = parse_resp(execute(db, {"INCRLIMIT", "fc:u1", "1", "10"}, now, true));
    CHECK(r5.array[0].num == 0 && r5.array[1].num == 10 && r5.array[2].num == 0);

    // After expiry, counter resets to 0 and creates fresh window
    now += 45000;
    auto r6 = parse_resp(execute(db, {"INCRLIMIT", "fc:u1", "2", "10", "PX", "5000"}, now, true));
    CHECK(r6.array[0].num == 1 && r6.array[1].num == 2 && r6.array[2].num == 8);
    CHECK(parse_resp(execute(db, {"PTTL", "fc:u1"}, now, true)).num == 5000);

    // Explicit PX on existing key overrides TTL
    now += 1000;
    auto r7 = parse_resp(execute(db, {"INCRLIMIT", "fc:u1", "1", "10", "PX", "9000"}, now, true));
    CHECK(r7.array[0].num == 1 && r7.array[1].num == 3 && r7.array[2].num == 7);
    CHECK(parse_resp(execute(db, {"PTTL", "fc:u1"}, now, true)).num == 9000);

    // Missing key with delta > limit: rejected without creating key
    auto r_miss_cap = parse_resp(execute(db, {"INCRLIMIT", "fc:absent", "11", "10", "EX", "30"}, now, true));
    CHECK(r_miss_cap.array[0].num == 0 && r_miss_cap.array[1].num == 0 && r_miss_cap.array[2].num == 10);
    CHECK(parse_resp(execute(db, {"GET", "fc:absent"}, now, true)).is_null);

    // Existing key already exceeding limit: remaining clamped at 0
    CHECK(execute(db, {"SET", "fc:over", "25"}, now, true) == "+OK\r\n");
    auto r_over = parse_resp(execute(db, {"INCRLIMIT", "fc:over", "1", "10"}, now, true));
    CHECK(r_over.array[0].num == 0 && r_over.array[1].num == 25 && r_over.array[2].num == 0);
    CHECK(parse_resp(execute(db, {"GET", "fc:over"}, now, true)).str == "25");

    // Non-integer value error
    CHECK(execute(db, {"SET", "fc:str", "notanint"}, now, true) == "+OK\r\n");
    auto r_badval = parse_resp(execute(db, {"INCRLIMIT", "fc:str", "1", "10"}, now, true));
    CHECK(r_badval.type == '-');

    // Signed 64-bit overflow check
    const std::string near_max = std::to_string(std::numeric_limits<int64_t>::max() - 2);
    const std::string max_str = std::to_string(std::numeric_limits<int64_t>::max());
    CHECK(execute(db, {"SET", "fc:big", near_max}, now, true) == "+OK\r\n");
    auto r_ovf = parse_resp(execute(db, {"INCRLIMIT", "fc:big", "5", max_str}, now, true));
    CHECK(r_ovf.type == '-');
    CHECK(parse_resp(execute(db, {"GET", "fc:big"}, now, true)).str == near_max);

    // Bad arguments
    CHECK(parse_resp(execute(db, {"INCRLIMIT", "k", "0", "10"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"INCRLIMIT", "k", "-1", "10"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"INCRLIMIT", "k", "1", "0"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"INCRLIMIT", "k", "1", "-5"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"INCRLIMIT", "k", "abc", "10"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"INCRLIMIT", "k", "1"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"INCRLIMIT", "k", "1", "10", "EX", "0"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"INCRLIMIT", "k", "1", "10", "PX", "-5"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"INCRLIMIT", "k", "1", "10", "NX", "5"}, now, true)).type == '-');
}

void test_getmeta_and_touchttl() {
    Disk disk;
    Engine db(disk, 64, true, Engine::Format::ring);
    uint64_t now = 50000;

    // Miss in RESP2 and RESP3
    CHECK(execute(db, {"GETMETA", "missing"}, now, false) == "$-1\r\n");
    CHECK(execute(db, {"GETMETA", "missing"}, now, true) == "_\r\n");

    // Binary value with NULs and CRLF, no expiry
    std::string bin_val("ab\0cd\r\nef", 9);
    CHECK(execute(db, {"SET", "p:bin", bin_val}, now, true) == "+OK\r\n");
    auto m1 = parse_resp(execute(db, {"GETMETA", "p:bin"}, now, true));
    CHECK(m1.type == '*' && m1.array.size() == 4);
    CHECK(m1.array[0].type == '$' && m1.array[0].str == bin_val);
    CHECK(m1.array[1].type == ':' && m1.array[1].num == -1);
    CHECK(m1.array[2].type == '$' && !m1.array[2].str.empty() && m1.array[2].str != "0");
    CHECK(m1.array[3].type == ':' && m1.array[3].num == 9);
    const std::string v1 = m1.array[2].str;
    CHECK(v1 == std::to_string(record_version(bin_val, 0)));

    // Version stability across repeated GETMETA calls
    auto m1_again = parse_resp(execute(db, {"GETMETA", "p:bin"}, now + 500, true));
    CHECK(m1_again.array[2].str == v1);

    // TOUCHTTL on missing key returns :0
    CHECK(execute(db, {"TOUCHTTL", "missing", "EX", "10"}, now, true) == ":0\r\n");

    // TOUCHTTL rejects non-positive TTLs and bad syntax (even on missing key)
    CHECK(parse_resp(execute(db, {"TOUCHTTL", "missing", "EX", "0"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"TOUCHTTL", "missing", "PX", "0"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"TOUCHTTL", "p:bin", "EX", "-5"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"TOUCHTTL", "p:bin", "PX", "-1"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"TOUCHTTL", "p:bin", "BAD", "10"}, now, true)).type == '-');
    CHECK(parse_resp(execute(db, {"TOUCHTTL", "p:bin", "EX"}, now, true)).type == '-');

    // TOUCHTTL on live key attaches expiry while preserving exact binary payload
    CHECK(execute(db, {"TOUCHTTL", "p:bin", "PX", "4000"}, now, true) == ":1\r\n");
    auto m2 = parse_resp(execute(db, {"GETMETA", "p:bin"}, now + 1000, true));
    CHECK(m2.array[0].str == bin_val);
    CHECK(m2.array[1].num == 3000);
    CHECK(m2.array[2].str != v1);
    CHECK(m2.array[2].str == std::to_string(record_version(bin_val, now + 4000)));
    CHECK(m2.array[3].num == 9);

    // Extend TTL with TOUCHTTL EX before expiry
    now += 3500;
    CHECK(execute(db, {"TOUCHTTL", "p:bin", "EX", "10"}, now, true) == ":1\r\n");
    auto m3 = parse_resp(execute(db, {"GETMETA", "p:bin"}, now + 2000, true));
    CHECK(m3.array[0].str == bin_val);
    CHECK(m3.array[1].num == 8000);

    // Once expired, both GETMETA and TOUCHTTL treat key as absent
    now += 10000;
    CHECK(execute(db, {"GETMETA", "p:bin"}, now, true) == "_\r\n");
    CHECK(execute(db, {"TOUCHTTL", "p:bin", "EX", "60"}, now, true) == ":0\r\n");
}

void test_cas_and_persistence_across_relocation_and_reopen() {
    Disk disk(128);
    uint64_t now = 100000;
    std::string stable_ver_plain;
    std::string stable_ver_ttl;
    const std::string val_plain("profile\0payload\r\nv1", 19);
    const std::string val_ttl("expiring-payload-v1");

    {
        Engine db(disk, 256, true, Engine::Format::ring);

        // CAS mismatch on absent key returns [:0, "0"]
        auto miss = parse_resp(execute(db, {"CAS", "k:plain", "12345", "nope"}, now, true));
        CHECK(miss.type == '*' && miss.array.size() == 2);
        CHECK(miss.array[0].num == 0 && miss.array[1].str == "0");

        // Create-if-absent with expected_version "0"
        auto c1 = parse_resp(execute(db, {"CAS", "k:plain", "0", val_plain}, now, true));
        CHECK(c1.array[0].num == 1);
        stable_ver_plain = c1.array[1].str;
        CHECK(stable_ver_plain != "0");
        CHECK(stable_ver_plain == std::to_string(record_version(val_plain, 0)));

        // Duplicate create-if-absent ("0") fails and returns current version
        auto c_dup = parse_resp(execute(db, {"CAS", "k:plain", "0", "clobber"}, now, true));
        CHECK(c_dup.array[0].num == 0 && c_dup.array[1].str == stable_ver_plain);
        CHECK(parse_resp(execute(db, {"GET", "k:plain"}, now, true)).str == val_plain);

        // Create expiring key via CAS
        auto c_ttl =
            parse_resp(execute(db, {"CAS", "k:ttl", "0", val_ttl, "PX", "500000"}, now, true));
        CHECK(c_ttl.array[0].num == 1);
        stable_ver_ttl = c_ttl.array[1].str;
        CHECK(stable_ver_ttl == std::to_string(record_version(val_ttl, now + 500000)));

        // Bad CAS args
        CHECK(parse_resp(execute(db, {"CAS", "k:plain", "-1", "x"}, now, true)).type == '-');
        CHECK(parse_resp(execute(db, {"CAS", "k:plain", "00", "x"}, now, true)).type == '-');
        CHECK(parse_resp(execute(db, {"CAS", "k:plain", "abc", "x"}, now, true)).type == '-');
        CHECK(parse_resp(execute(db, {"CAS", "k:plain", "0", "x", "EX", "0"}, now, true)).type == '-');
        CHECK(parse_resp(execute(db, {"CAS", "k:plain", "0"}, now, true)).type == '-');

        db.commit();

        // Force circular-log wrap and reclamation so k:plain and k:ttl are physically relocated!
        const std::string filler(7000, 'z');
        for (int i = 0; i < 120; ++i) {
            std::string ck = "churn:" + std::to_string(i % 16);
            db.put({ck, filler, 0});
            db.commit();
            if (db.needs_cleaning() || db.copying())
                db.maintain(now, 64);
        }
        while (db.copying())
            db.maintain(now, 64);
        CHECK(db.ring_stats.relocated > 0);

        // Versions MUST be identical after physical circular-log relocation!
        auto meta_plain = parse_resp(execute(db, {"GETMETA", "k:plain"}, now, true));
        CHECK(meta_plain.array[0].str == val_plain);
        CHECK(meta_plain.array[2].str == stable_ver_plain);

        auto meta_ttl = parse_resp(execute(db, {"GETMETA", "k:ttl"}, now + 1000, true));
        CHECK(meta_ttl.array[0].str == val_ttl);
        CHECK(meta_ttl.array[1].num == 499000);
        CHECK(meta_ttl.array[2].str == stable_ver_ttl);

        // Update k:ttl via CAS using pre-relocation version (no EX/PX -> preserves TTL)
        const std::string val_ttl_v2("expiring-payload-v2");
        auto upd_ttl = parse_resp(
            execute(db, {"CAS", "k:ttl", stable_ver_ttl, val_ttl_v2}, now + 1000, true));
        CHECK(upd_ttl.array[0].num == 1);
        stable_ver_ttl = upd_ttl.array[1].str;
        CHECK(stable_ver_ttl == std::to_string(record_version(val_ttl_v2, now + 500000)));
        db.commit();
    }

    // Cold reopen Engine from the same Disk image!
    {
        Engine reopened(disk, 256, false, Engine::Format::ring);

        auto meta_plain = parse_resp(execute(reopened, {"GETMETA", "k:plain"}, now + 2000, true));
        CHECK(meta_plain.array[0].str == val_plain);
        CHECK(meta_plain.array[1].num == -1);
        CHECK(meta_plain.array[2].str == stable_ver_plain);

        auto meta_ttl = parse_resp(execute(reopened, {"GETMETA", "k:ttl"}, now + 2000, true));
        CHECK(meta_ttl.array[0].str == "expiring-payload-v2");
        CHECK(meta_ttl.array[1].num == 498000);
        CHECK(meta_ttl.array[2].str == stable_ver_ttl);

        // CAS with pre-reopen version succeeds after cold restart!
        auto upd = parse_resp(
            execute(reopened, {"CAS", "k:plain", stable_ver_plain, "v2", "EX", "30"}, now + 2000, true));
        CHECK(upd.array[0].num == 1);
        CHECK(upd.array[1].str == std::to_string(record_version("v2", now + 2000 + 30000)));
        CHECK(parse_resp(execute(reopened, {"PTTL", "k:plain"}, now + 2000, true)).num == 30000);

        // After expiry, old version fails and "0" succeeds
        uint64_t after_exp = now + 2000 + 30000;
        auto stale = parse_resp(
            execute(reopened, {"CAS", "k:plain", upd.array[1].str, "v3"}, after_exp, true));
        CHECK(stale.array[0].num == 0 && stale.array[1].str == "0");

        auto recreate =
            parse_resp(execute(reopened, {"CAS", "k:plain", "0", "reborn"}, after_exp, true));
        CHECK(recreate.array[0].num == 1);
        CHECK(parse_resp(execute(reopened, {"GET", "k:plain"}, after_exp, true)).str == "reborn");
    }
}

void test_namespace_default_ttls() {
    auto ns = NamespaceTable::parse(
        "[namespace.profiles]\n"
        "durability = \"periodic\"\n"
        "flush_interval_ms = 10\n"
        "default_ttl = \"30d\"\n"
        "\n"
        "[namespace.frequency_caps]\n"
        "durability = \"durable\"\n"
        "default_ttl = \"24h\"\n"
        "\n"
        "[namespace.audiences]\n"
        "durability = \"async\"\n"
        "default_ttl = \"7d\"\n");

    Disk disk;
    Engine db(disk, 64, true, Engine::Format::ring);
    uint64_t now = 1'000'000;

    // SET applies namespace default_ttl automatically when no EX/PX/KEEPTTL given
    CHECK(execute(db, {"SET", "profiles:u1", "p1"}, now, true, &ns) == "+OK\r\n");
    CHECK(parse_resp(execute(db, {"PTTL", "profiles:u1"}, now, true, &ns)).num ==
          30LL * 86400LL * 1000LL);

    // Explicit EX overrides namespace default_ttl
    CHECK(execute(db, {"SET", "profiles:u1", "p2", "EX", "120"}, now, true, &ns) == "+OK\r\n");
    CHECK(parse_resp(execute(db, {"PTTL", "profiles:u1"}, now, true, &ns)).num == 120000);

    // KEEPTTL preserves existing TTL instead of applying namespace default_ttl
    CHECK(execute(db, {"SET", "profiles:u1", "p3", "KEEPTTL"}, now + 20000, true, &ns) == "+OK\r\n");
    CHECK(parse_resp(execute(db, {"PTTL", "profiles:u1"}, now + 20000, true, &ns)).num == 100000);

    // KEEPTTL on missing key does not apply namespace default_ttl
    CHECK(execute(db, {"SET", "profiles:keep_new", "p0", "KEEPTTL"}, now, true, &ns) == "+OK\r\n");
    CHECK(parse_resp(execute(db, {"PTTL", "profiles:keep_new"}, now, true, &ns)).num == -1);

    // KEEPTTL combined with EX is a syntax error
    CHECK(parse_resp(execute(db, {"SET", "profiles:u1", "p4", "KEEPTTL", "EX", "5"}, now, true, &ns)).type == '-');

    // Unmatched namespace gets no expiry
    CHECK(execute(db, {"SET", "other:u1", "v"}, now, true, &ns) == "+OK\r\n");
    CHECK(parse_resp(execute(db, {"PTTL", "other:u1"}, now, true, &ns)).num == -1);

    // INCRLIMIT applies namespace default_ttl on create and preserves it on subsequent increments
    auto fc1 = parse_resp(execute(db, {"INCRLIMIT", "frequency_caps:u42", "1", "5"}, now, true, &ns));
    CHECK(fc1.array[0].num == 1 && fc1.array[1].num == 1 && fc1.array[2].num == 4);
    CHECK(parse_resp(execute(db, {"PTTL", "frequency_caps:u42"}, now, true, &ns)).num ==
          24LL * 3600LL * 1000LL);

    auto fc2 = parse_resp(
        execute(db, {"INCRLIMIT", "frequency_caps:u42", "2", "5"}, now + 5000, true, &ns));
    CHECK(fc2.array[0].num == 1 && fc2.array[1].num == 3 && fc2.array[2].num == 2);
    CHECK(parse_resp(execute(db, {"PTTL", "frequency_caps:u42"}, now + 5000, true, &ns)).num ==
          24LL * 3600LL * 1000LL - 5000);

    // CAS applies namespace default_ttl on create ("0") and preserves TTL on update
    auto cas1 = parse_resp(execute(db, {"CAS", "audiences:u7", "0", "segA"}, now, true, &ns));
    CHECK(cas1.array[0].num == 1);
    CHECK(parse_resp(execute(db, {"PTTL", "audiences:u7"}, now, true, &ns)).num ==
          7LL * 86400LL * 1000LL);

    auto cas2 = parse_resp(
        execute(db, {"CAS", "audiences:u7", cas1.array[1].str, "segAB"}, now + 10000, true, &ns));
    CHECK(cas2.array[0].num == 1);
    CHECK(parse_resp(execute(db, {"PTTL", "audiences:u7"}, now + 10000, true, &ns)).num ==
          7LL * 86400LL * 1000LL - 10000);

    // Default namespace table fallback works when execute() is called with 4 arguments
    set_default_namespaces(&ns);
    CHECK(execute(db, {"SET", "audiences:default_fallback", "ok"}, now, true) == "+OK\r\n");
    CHECK(parse_resp(execute(db, {"PTTL", "audiences:default_fallback"}, now, true)).num ==
          7LL * 86400LL * 1000LL);
    set_default_namespaces(nullptr);
}

void test_reactor_dispatch() {
    struct TestClock {
        uint64_t wall = 2'000'000;
        std::chrono::steady_clock::time_point now() const { return std::chrono::steady_clock::now(); }
        ReclaimTrace::Point point() const { return {now(), 0}; }
        uint64_t wall_ms() const { return wall; }
    };

    auto ns = NamespaceTable::parse(
        "[namespace.profiles]\n"
        "durability = \"periodic\"\n"
        "flush_interval_ms = 10\n"
        "default_ttl = \"30d\"\n"
        "[namespace.frequency_caps]\n"
        "durability = \"durable\"\n"
        "default_ttl = \"24h\"\n");

    Disk disk;
    Engine db(disk, 64, true, Engine::Format::ring);
    ReactorOptions opt;
    opt.mode = "durable";
    BasicReactor<TestClock> reactor(disk, db, nullptr, opt, TestClock{});

    set_default_namespaces(&ns);
    auto run = [&](Args args) {
        ReplyTarget target;
        CHECK(reactor.dispatch(target, args, true, false));
        while (target.awaiting_reply)
            reactor.advance();
        return parse_resp(target.output);
    };

    CHECK(run({"SET", "profiles:r1", "v1"}).type == '+');
    CHECK(run({"PTTL", "profiles:r1"}).num == 30LL * 86400LL * 1000LL);

    auto meta = run({"GETMETA", "profiles:r1"});
    CHECK(meta.type == '*' && meta.array.size() == 4 && meta.array[0].str == "v1");

    auto cas = run({"CAS", "profiles:r1", meta.array[2].str, "v2"});
    CHECK(cas.array[0].num == 1 && cas.array[1].str != meta.array[2].str);

    CHECK(run({"TOUCHTTL", "profiles:r1", "EX", "30"}).num == 1);
    CHECK(run({"PTTL", "profiles:r1"}).num == 30000);

    auto fc = run({"INCRLIMIT", "frequency_caps:r1", "4", "5"});
    CHECK(fc.array[0].num == 1 && fc.array[1].num == 4 && fc.array[2].num == 1);
    CHECK(run({"PTTL", "frequency_caps:r1"}).num == 24LL * 3600LL * 1000LL);

    auto fc_cap = run({"INCRLIMIT", "frequency_caps:r1", "2", "5"});
    CHECK(fc_cap.array[0].num == 0 && fc_cap.array[1].num == 4 && fc_cap.array[2].num == 1);

    reactor.shutdown();
    set_default_namespaces(nullptr);
}

} // namespace

int main() {
    test_toml_parser();
    test_incrlimit();
    test_getmeta_and_touchttl();
    test_cas_and_persistence_across_relocation_and_reopen();
    test_namespace_default_ttls();
    test_reactor_dispatch();
    std::cout << "adtech_primitives: all tests passed" << std::endl;
    return 0;
}
