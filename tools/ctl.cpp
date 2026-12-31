// SPDX-License-Identifier: BUSL-1.1
#include "cluster_admin.hpp"
#include "engine.hpp"
#include "export.hpp"
#include "rebalance.hpp"
#include "replacement.hpp"
#ifdef TOWER_CLIENT_TLS
#include "live_inspection.hpp"
#endif
#include <iostream>
#include <filesystem>
#include <charconv>
#include <climits>
using namespace tower;

#if defined(TOWER_SPDK) || defined(TOWER_CLIENT_TLS)
static size_t positive(View text, size_t limit, const char* error) {
    size_t result = 0;
    auto end = text.data() + text.size();
    auto parsed = std::from_chars(text.data(), end, result);
    if (parsed.ec != std::errc{} || parsed.ptr != end || !result || result > limit)
        throw std::invalid_argument(error);
    return result;
}
#endif

int main(int argc, char** argv) try {
    auto index = Engine::RingIndex::standard;
    if (argc > 1 && (View(argv[1]) == "--compact-index" || View(argv[1]) == "--dense-index" ||
                     View(argv[1]) == "--word-index")) {
        const View command = argc > 2 ? argv[2] : "";
        if (command != "verify" && command != "copy" && command != "verify-tcp" &&
            command != "verify-pcie" && command != "verify-set" && command != "verify-live")
            throw std::invalid_argument(std::string(argv[1]) + " requires verify or copy of a circular log");
        index = View(argv[1]) == "--word-index" ? Engine::RingIndex::word :
                View(argv[1]) == "--compact-index" ? Engine::RingIndex::compact : Engine::RingIndex::dense;
        --argc;
        ++argv;
    }
    if (argc > 1 && View(argv[1]) == "cluster")
        return cluster_admin::run_cli(argc, argv);
    if (argc > 1 && View(argv[1]) == "backup")
        return cluster_admin::run_backup_cli(argc, argv);
    if (argc > 1 && View(argv[1]) == "restore")
        return cluster_admin::run_restore_cli(argc, argv);
    if (argc > 1 && View(argv[1]) == "rebalance") {
        rebalance::ClientTlsOptions tls;
        std::string password;
        if (auto* p = std::getenv("TOWER_PASSWORD"); p && *p)
            password = p;
        std::optional<uint16_t> slot;
        std::vector<std::string> pos;
        for (int i = 2; i < argc; ++i) {
            View a(argv[i]);
            if (a == "--tls" && i + 3 < argc) {
                tls.ca_file = argv[++i];
                tls.cert_file = argv[++i];
                tls.key_file = argv[++i];
            } else if (a == "--password" && i + 1 < argc) {
                password = argv[++i];
            } else if (a == "--key" && i + 1 < argc) {
                slot = cluster::slot_of(argv[++i]);
            } else if (a == "--slot" && i + 1 < argc) {
                auto s = std::stoul(argv[++i]);
                if (s >= cluster::total_slots)
                    throw std::invalid_argument("slot out of range 0..65535");
                slot = static_cast<uint16_t>(s);
            } else {
                pos.emplace_back(argv[i]);
            }
        }
        if (pos.size() != 3 || !slot)
            throw std::invalid_argument(
                "towerctl rebalance [--tls CA CERT KEY] [--password PASS] "
                "(--key KEY | --slot SLOT) HOST PORT DST_GROUP");
        rebalance::Endpoint seed{pos[0], std::stoi(pos[1])};
        auto dst_group = static_cast<uint8_t>(std::stoul(pos[2]));
        auto res = rebalance::run_rebalance(seed, *slot, dst_group, tls, password);
        std::cout << (res.moved ? "rebalanced" : "unchanged")
                  << " slot=" << res.slot
                  << " records=" << res.records
                  << " src=" << int(res.src_group)
                  << " dst=" << int(res.dst_group)
                  << " epoch=" << res.new_epoch
                  << " elapsed_ms=" << res.elapsed_ms << '\n';
        return 0;
    }
    if (argc > 1 && View(argv[1]) == "verify-live") {
#ifdef TOWER_CLIENT_TLS
        if (argc != 6)
            throw std::invalid_argument("use offline_live.py with a completed capacity journal");
        const View kind = argv[2];
        auto shards = positive(argv[4], 64, "invalid shard count");
        auto keys = positive(argv[5], bench::live::limit, "invalid capacity");
        bench::live::OfflinePlan plan(std::cin, shards, keys);
        if (kind == "file") {
            std::vector<std::unique_ptr<Device>> files;
            for (size_t i = 0; i < shards; ++i) {
                std::string path = argv[3];
                path += "." + std::to_string(shards) + "." + std::to_string(i);
                files.push_back(open_file(path, std::filesystem::file_size(path)/page, false, OpenMode::existing));
            }
            std::cout << bench::live::inspect_live(files, keys, index, plan, [] {}, true);
        } else {
#ifdef TOWER_SPDK
            if (kind != "set" && kind != "tcp" && kind != "pcie")
                throw std::invalid_argument("invalid offline storage type");
            auto devices = kind == "set" ? open_nvme_layout(argv[3], shards)
                                         : open_nvme_set(argv[3], 1, kind == "tcp", shards);
            std::cout << bench::live::inspect_live(devices.owners, keys, index, plan,
                                                   [&] { devices.admin->service(); }, false);
#else
            throw std::invalid_argument("NVMe verification requires a TOWER_SPDK build");
#endif
        }
        std::cout.flush();
        return std::cout ? 0 : 1;
#else
        throw std::invalid_argument("offline capacity verification requires an OpenSSL build");
#endif
    }
    if (argc == 4 && (View(argv[1]) == "health-set" || View(argv[1]) == "health-pcie" ||
                      View(argv[1]) == "health-tcp")) {
#ifdef TOWER_SPDK
        bool multi = View(argv[1]) == "health-set";
        auto width = multi ? positive(argv[3], 64, "invalid shard count") : 1;
        if (!multi && (View(argv[3]).empty() || View(argv[3]).size() > 20))
            throw std::invalid_argument("expected NVMe controller serial");
        std::string identity;
        auto reports = multi ? nvme_layout_health(argv[2], width, identity)
                             : open_nvme_set(argv[2], 1, View(argv[1]) == "health-tcp", 1, argv[3])
                                   .admin->health();
        auto hex = [](const auto& bytes) {
            constexpr char digits[] = "0123456789abcdef";
            std::string encoded;
            encoded.reserve(2*bytes.size());
            for (unsigned char b : bytes) {
                encoded += digits[b >> 4];
                encoded += digits[b & 15];
            }
            return encoded;
        };
        std::cout << "TOWER_HEALTH_V1 " << argv[1] << ' ' << width << ' ' << reports.size()
                  << ' ' << (multi ? hex(identity) : "-") << '\n';
        for (const auto& r : reports)
            std::cout << "MEMBER " << hex(r.identity) << ' ' << r.group_id << ' '
                      << hex(r.smart) << ' ' << (r.group_id ? hex(r.endurance) : "-") << '\n';
        std::cout.flush();
        return std::cout ? 0 : 1;
#else
        throw std::invalid_argument("NVMe health requires a TOWER_SPDK build");
#endif
    }
    // Internal snapshot.py protocol. The parent holds the verified backup
    // open and passes read-only descriptors, never paths from the manifest.
    if (argc > 1 && (View(argv[1]) == "install-tcp" || View(argv[1]) == "install-pcie" ||
                     View(argv[1]) == "install-set")) {
#ifdef TOWER_SPDK
        if (argc < 8)
            throw std::invalid_argument("missing restore arguments");
        auto shards = positive(argv[3], 64, "invalid shard count");
        auto keys = positive(argv[4], 100'000'000'000ULL, "invalid capacity");
        View serial = argv[5];
        bool multi = View(argv[1]) == "install-set";
        if (size_t(argc) != 6 + 2 * shards || serial.empty() || serial.size() > (multi ? 64 * 21 : 20))
            throw std::invalid_argument("invalid restore arguments");
        std::vector<std::unique_ptr<Device>> files;
        std::vector<std::string> commits;
        for (size_t i = 0; i < shards; ++i) {
            files.push_back(open_backup_fd(positive(argv[6 + 2*i], INT_MAX, "invalid backup fd")));
            commits.emplace_back(argv[7 + 2*i]);
        }
        Replacement restore(std::move(files), keys, commits);
        auto devices = multi ? open_nvme_layout(argv[2], shards, serial)
                             : open_nvme_set(argv[2], 1, View(argv[1]) == "install-tcp", shards, serial);
        restore.install(devices.owners, [&] { devices.admin->service(); });
        return 0;
#else
        throw std::invalid_argument("NVMe restore requires a TOWER_SPDK build");
#endif
    }
    if (argc == 5 && (View(argv[1]) == "verify-tcp" || View(argv[1]) == "verify-pcie" ||
                      View(argv[1]) == "verify-set")) {
#ifdef TOWER_SPDK
        auto shards = positive(argv[3], 64, "invalid shard count");
        auto keys = positive(argv[4], 100'000'000'000ULL, "invalid capacity");
        auto devices = View(argv[1]) == "verify-set"
                           ? open_nvme_layout(argv[2], shards)
                           : open_nvme_set(argv[2], 1, View(argv[1]) == "verify-tcp", shards);
        auto commits = verify_images(devices.owners, keys, [&] { devices.admin->service(); }, index);
        // Print nothing until every owner and the second descriptor scan pass.
        for (size_t i = 0; i < commits.size(); ++i)
            std::cout << "owner=" << i << ' ' << commits[i] << '\n';
        std::cout.flush();
        return std::cout ? 0 : 1;
#else
        throw std::invalid_argument("NVMe verification requires a TOWER_SPDK build");
#endif
    }
    if (argc == 5 && (View(argv[1]) == "export-tcp" || View(argv[1]) == "export-pcie" ||
                      View(argv[1]) == "export-set")) {
#ifdef TOWER_SPDK
        auto shards = positive(argv[3], 64, "invalid shard count");
        auto devices = View(argv[1]) == "export-set"
                           ? open_nvme_layout(argv[2], shards)
                           : open_nvme_set(argv[2], 1, View(argv[1]) == "export-tcp", shards);
        export_files(devices.owners, argv[4], [&] { devices.admin->service(); });
        return 0;
#else
        throw std::invalid_argument("NVMe export requires a TOWER_SPDK build");
#endif
    }
    if (argc < 4 ||
        !((View(argv[1]) == "verify" && argc == 4) || (View(argv[1]) == "copy" && argc == 5)))
        throw std::invalid_argument(
            "towerctl [--compact-index|--dense-index|--word-index] verify FILE MAX_KEYS | "
            "towerctl [--compact-index|--dense-index|--word-index] copy FILE MAX_KEYS NEW_FILE | "
            "towerctl [--compact-index|--dense-index|--word-index] verify-tcp|verify-pcie|verify-set TRANSPORT_OR_MAP SHARDS MAX_KEYS | "
            "towerctl export-tcp|export-pcie|export-set TRANSPORT_OR_MAP SHARDS NEW_PREFIX | "
            "towerctl health-set MAP SHARDS | towerctl health-tcp|health-pcie TRANSPORT SERIAL");
    View arg = argv[3];
    size_t keys = 0;
    auto r = std::from_chars(arg.data(), arg.data() + arg.size(), keys);
    if (r.ec != std::errc{} || r.ptr != arg.data() + arg.size() || !keys)
        throw std::invalid_argument("invalid capacity");
    auto pages = std::filesystem::file_size(argv[2]) / page;
    auto d = open_file(argv[2], pages, false, OpenMode::existing);
    const auto image = Engine::file_image(*d);
    Engine source(*d, keys, false, image.format, {}, index);
    std::cout << commit_summary(image, source) << std::endl;
    if (argc == 5) {
        auto target = open_file(argv[4], pages, false, OpenMode::create);
        {
            Engine dest(*target, keys, true, image.format, {}, index);
            source.visit([&](Record rec) { dest.put(std::move(rec)); });
            dest.commit();
        } // Release the destination index before the independent replay.
        Engine check(*target, keys, false, image.format, {}, index);
        if (check.size() != source.size())
            throw std::runtime_error("count mismatch");
        source.visit([&](Record rec) {
            auto v = check.get(rec.key, 0);
            if (!v || v->value != rec.value || v->expires != rec.expires)
                throw std::runtime_error("copy verification failed");
        });
        std::cout << "copy verified" << std::endl;
    }
} catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    return 1;
}
