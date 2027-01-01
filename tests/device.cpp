// SPDX-License-Identifier: BUSL-1.1
#include "sim_device.hpp"
#include "store.hpp"
#include "histogram.hpp"
#include "scratch.hpp"
#include "address_probe.hpp"
#include "nvme_attach.hpp"
#include <memory>
#include <stdexcept>

using namespace tower;
#define CHECK(expr)                                                                                \
    do {                                                                                           \
        if (!(expr))                                                                               \
            throw std::runtime_error(#expr);                                                       \
    } while (0)
template <class Error, class F> void rejects(F f) {
    try {
        f();
    } catch (const Error&) {
        return;
    }
    throw std::runtime_error("expected rejection");
}
#ifdef __linux__
static void attach_states() {
    namespace fs = std::filesystem;
    char pattern[] = "/tmp/tower-attach-XXXXXX";
    CHECK(::mkdtemp(pattern));
    fs::path dev(pattern);
    auto bind = [&](const char* driver) {
        fs::remove(dev / "driver");
        fs::create_symlink(driver, dev / "driver");
    };
    auto refused = [&] { rejects<std::runtime_error>([&] { check_pcie_attach(dev); }); };
    refused();
    bind("nvme");
    refused();
    bind("vfio-pci");
    check_pcie_attach(dev);
    bind("uio_pci_generic");
    std::ofstream(dev / "class") << "0x020000\n";
    refused();
    std::ofstream(dev / "class") << "0x010802\n";
    refused();
    std::ofstream(dev / "resource0") << "short";
    refused();
    auto status = [&](uint32_t cc, uint32_t csts) {
        uint32_t registers[8]{};
        registers[5] = htole32(cc);
        registers[7] = htole32(csts);
        std::ofstream(dev / "resource0", std::ios::binary)
            .write(reinterpret_cast<const char*>(registers), sizeof(registers));
    };
    for (auto driver : {"uio_pci_generic", "igb_uio"}) {
        bind(driver);
        // Exercise every RDY, CFS and SHST combination. A prior
        // subsystem reset indication alone does not change the result.
        for (uint32_t state = 0; state < 32; ++state) {
            status(0, state);
            if (state == 0 || state == 8 || state == 16 || state == 24)
                check_pcie_attach(dev);
            else
                refused();
            status(0x460001, state);
            refused();
        }
        status(0, 0xffffffffu);
        refused();
        status(0xffffffffu, 0);
        refused();
    }
    fs::remove_all(dev);
}
#endif

#ifdef TOWER_IO_URING
static void uring_file_io() {
    namespace fs = std::filesystem;
    const std::string path = "/tmp/tower-uring-test-" + std::to_string(::getpid()) + ".db";
    fs::remove(path);
    auto dev = open_file(path, 64, false, OpenMode::create, false);
    auto* reader = dev->async_reader(4);
    auto* writer = dev->async_commit(true);
    CHECK(reader != nullptr && writer != nullptr);
    std::string desc(page, 'D');
    std::vector<DataWrite> extents;
    extents.push_back(DataWrite{2, std::string(page, 'A')});
    extents.push_back(DataWrite{3, std::string(page, 'B')});
    writer->start(0, desc, extents, AsyncCommit::Packing::reclaim);
    while (!writer->poll_commit()) {}
    CHECK(dev->barriers >= 2);
    reader->submit(0, 2, 2);
    reader->submit(1, 0, 1);
    std::string got_data, got_desc;
    while (got_data.empty() || got_desc.empty()) {
        reader->poll_reads();
        if (got_data.empty())
            reader->consume(0, [&](std::string_view v) { got_data.assign(v); });
        if (got_desc.empty())
            reader->consume(1, [&](std::string_view v) { got_desc.assign(v); });
    }
    CHECK(got_data == std::string(page, 'A') + std::string(page, 'B'));
    CHECK(got_desc == desc);
    dev.reset();
    fs::remove(path);
}
#endif

int main() {
#ifdef __linux__
    attach_states();
#endif
#ifdef TOWER_IO_URING
    uring_file_io();
#endif
    constexpr auto capacity = 9 * scratch::pages;
    for (uint64_t i = 1; i <= 8; ++i) {
        auto slot = std::to_string(i);
        auto region = scratch::select("disk", "disk", slot, capacity);
        CHECK(region.base() == i * scratch::pages && region.total == capacity);
        rejects<std::invalid_argument>([&] {
            scratch::select("disk", "disk", slot, region.base() + scratch::pages - 1);
        });
    }
    constexpr auto controls = 48 * scratch::pages;
    for (uint64_t i = 1; i <= 8; ++i) {
        auto slot = std::to_string(i);
        auto near = scratch::select("disk", "disk", "near-" + slot, controls);
        auto wide = scratch::select("disk", "disk", "wide-" + slot, controls);
        CHECK(near.slot == wide.slot && wide.slot == i + 8);
        CHECK(near.length == scratch::pages && wide.length == 4 * near.length);
        CHECK(near.base() == wide.base() && wide.base() == (i + 3) * wide.length);
        for (auto& trial : {near, wide})
            rejects<std::invalid_argument>([&] {
                scratch::select("disk", "disk", (trial.length == near.length ? "near-" : "wide-") +
                                slot, trial.base() + trial.length - 1);
            });
    }
    constexpr auto split_capacity = 80 * scratch::pages;
    for (uint64_t i = 1; i <= 8; ++i) {
        for (auto size : {"near-", "wide-"}) {
            auto slot = std::string("split-") + size + std::to_string(i);
            auto trial = scratch::select("disk", "disk", slot, split_capacity);
            CHECK(trial.slot == i + 16 && trial.base() == controls + (i - 1) * 4 * scratch::pages);
            CHECK(trial.length == (slot.starts_with("split-near") ? 1 : 4) * scratch::pages);
            rejects<std::invalid_argument>([&] {
                scratch::select("disk", "disk", slot, trial.base() + trial.length - 1);
            });
        }
    }
    auto minute = scratch::select("disk", "disk", "minute-1", split_capacity + scratch::pages);
    CHECK(minute.slot == 25 && minute.base() == split_capacity && minute.length == scratch::pages);
    rejects<std::invalid_argument>([&] {
        scratch::select("disk", "disk", "minute-1", split_capacity + scratch::pages - 1);
    });
    for (uint64_t i = 1; i <= 8; ++i) {
        auto slot = "maint-" + std::to_string(i);
        auto limit = (81 + 4*i) * scratch::pages;
        auto trial = scratch::select("disk", "disk", slot, limit);
        CHECK(trial.slot == 25+i && trial.base() + trial.length == limit && trial.length == scratch::pages);
        rejects<std::invalid_argument>([&] { scratch::select("disk", "disk", slot, limit-1); });
    }
    for (uint64_t i = 1; i <= 4; ++i) {
        auto slot = "write-" + std::to_string(i);
        auto limit = (113 + 4*i) * scratch::pages;
        auto trial = scratch::select("disk", "disk", slot, limit);
        CHECK(trial.slot == 33+i && trial.base() + trial.length == limit && trial.length == scratch::pages);
        rejects<std::invalid_argument>([&] { scratch::select("disk", "disk", slot, limit-1); });
    }
    for (auto slot : {"write-0", "write-5", "write-01", "write-maint-1", "maint-0", "maint-9", "maint-01", "maint-wide-1", "maint-minute-1"})
        rejects<std::invalid_argument>([&] { scratch::select("disk", "disk", slot, 114*scratch::pages); });
    for (auto slot : {"minute-0", "minute-2", "minute-01", "split-1", "split-wide-0", "split-near-9", "split-wide-09", "split-split-wide-1"})
        rejects<std::invalid_argument>([&] { scratch::select("disk", "disk", slot, split_capacity); });
    for (auto slot : {"", "0", "9", "10", "01", " 1", "-1", "x", "wide-0", "near-9", "wide-01", "wide-"})
        rejects<std::invalid_argument>([&] { scratch::select("disk", "disk", slot, controls); });
    rejects<std::invalid_argument>([&] { scratch::select("a", "b", "1", capacity); });
    rejects<std::invalid_argument>([&] { scratch::select("", "", "1", capacity); });
    constexpr auto probe_capacity = 193 * scratch::pages;
    for (uint64_t t = 1; t <= 16; ++t) {
        auto slot = std::string(t < 10 ? "probe-0" : "probe-") + std::to_string(t);
        auto r = scratch::select_probe("sn", "sn", slot, probe_capacity);
        CHECK(r.base() == (128 + 4 * t) * scratch::pages && r.length == scratch::pages);
        rejects<std::invalid_argument>([&] { scratch::select("sn", "sn", slot, probe_capacity); });
        rejects<std::invalid_argument>([&] {
            scratch::select_probe("sn", "sn", slot, r.base() + r.length - 1);
        });
        auto p = probe::pattern(t);
        auto mirror = probe::pattern(17 - t);
        CHECK(p.reverse == (t > 8) && mirror.reverse != p.reverse);
        for (size_t stage = 0; stage < 2; ++stage) {
            std::vector<bool> used(probe::half * 2);
            const auto width = stage ? p.second : p.first;
            for (size_t seq = 0; seq < probe::pairs; ++seq) {
                auto block = p.block(stage, seq);
                CHECK(block / probe::half == (stage ^ p.reverse));
                CHECK((block ^ probe::half) == mirror.block(stage, seq));
                CHECK(used[block] == (seq >= width));
                used[block] = true;
            }
        }
    }
    for (auto slot : {"1", "probe-0", "probe-00", "probe-17", "probe-1a", "probe-001", "write-1"})
        rejects<std::invalid_argument>([&] { scratch::select_probe("sn", "sn", slot, probe_capacity); });
    rejects<std::invalid_argument>([&] { scratch::select_probe("", "", "probe-01", probe_capacity); });
    rejects<std::invalid_argument>([&] { scratch::select_probe("a", "b", "probe-01", probe_capacity); });
    rejects<std::invalid_argument>([] { probe::pattern(0); });
    rejects<std::invalid_argument>([] { probe::pattern(17); });
    constexpr auto phase_capacity = 337 * scratch::pages;
    for (uint64_t t = 1; t <= 16; ++t) {
        auto slot = std::string(t < 10 ? "phase-0" : "phase-") + std::to_string(t);
        auto r = scratch::select_phase("sn", "sn", slot, phase_capacity);
        CHECK(r.base() == (272 + 4 * t) * scratch::pages && r.length == scratch::pages);
        rejects<std::invalid_argument>([&] { scratch::select("sn", "sn", slot, phase_capacity); });
        rejects<std::invalid_argument>([&] { scratch::select_probe("sn", "sn", slot, phase_capacity); });
        rejects<std::invalid_argument>([&] {
            scratch::select_phase("sn", "sn", slot, r.base() + r.length - 1);
        });
        auto p = probe::phase_pattern(t);
        auto mirror = probe::phase_pattern(17 - t);
        CHECK(p.interval == ((t >= 5 && t <= 12) ? 1'250'000 : 1'000'000));
        CHECK(p.reverse == (t > 8) && mirror.reverse != p.reverse);
        for (size_t owner = 0; owner < probe::owners; ++owner) {
            for (size_t stage = 0; stage < 2; ++stage) {
                std::vector<bool> used(probe::half * 2);
                for (size_t seq = 0; seq < probe::pairs; ++seq) {
                    auto block = p.block(stage, seq, owner);
                    CHECK(block / probe::half == (stage ^ p.reverse));
                    CHECK((block ^ probe::half) == mirror.block(stage, seq, owner));
                    CHECK(used[block] == (seq >= (stage ? p.second : p.first)));
                    used[block] = true;
                }
            }
        }
    }
    for (auto slot : {"phase-1", "phase-00", "phase-17", "phase-1a", "probe-01", "partial-4"})
        rejects<std::invalid_argument>([&] { scratch::select_phase("sn", "sn", slot, phase_capacity); });
    rejects<std::invalid_argument>([&] { scratch::select_phase("", "", "phase-01", phase_capacity); });
    rejects<std::invalid_argument>([&] { scratch::select_phase("x", "y", "phase-01", phase_capacity); });
    rejects<std::invalid_argument>([] { probe::phase_pattern(0); });
    rejects<std::invalid_argument>([] { probe::phase_pattern(17); });
    using Outcome = SimDevice::Outcome;
    SimDevice dev(3, 4, 2);
    auto read = [&](size_t i) { return dev.complete(dev.read(i)).data; };
    rejects<std::invalid_argument>([&] { dev.write(0, "x"); });
    rejects<std::out_of_range>([&] { dev.read(3); });
    auto a = dev.write(0, "AAAA");
    auto b = dev.write(1, "BBBB", true);
    rejects<std::overflow_error>([&] { dev.flush(); });
    dev.complete(b);
    CHECK(read(0) == std::string(4, 0));
    dev.complete(a);
    CHECK(read(0) == "AAAA");
    dev.persist(0, 2);
    auto lost = dev.flush();
    dev.power_loss();
    CHECK(dev.pending() == 0);
    rejects<std::out_of_range>([&] { dev.complete(lost); });
    CHECK(read(0) == std::string("AA\0\0", 4) && read(1) == "BBBB");

    auto write = dev.write(1, "CCCC");
    dev.complete(dev.flush());
    dev.complete(write);
    CHECK(dev.complete(dev.flush(), Outcome::error).status == Outcome::error);
    dev.power_loss();
    CHECK(read(1) == "BBBB");
    dev.complete(dev.write(0, "1111"));
    dev.complete(dev.write(1, "2222"));
    dev.persist(1, 4);
    dev.power_loss();
    CHECK(read(0) != "1111" && read(1) == "2222");
    dev.complete(dev.write(0, "3333"));
    dev.complete(dev.flush());
    auto timeout = dev.write(0, "4444", true);
    CHECK(dev.complete(timeout, Outcome::timeout).status == Outcome::timeout);
    dev.power_loss();
    CHECK(read(0) == "3333");

    // One fixed-length record per block. Recover only the committed extent.
    Store db(2);
    db.put("a", "old");
    SimDevice disk(2, db.log_bytes(), 2);
    disk.complete(disk.write(0, db.image(), true));
    auto first = db.log_bytes();
    db.put("a", "new");
    disk.complete(disk.write(1, db.image().substr(first)));
    disk.persist(1, first - 2);
    disk.power_loss();
    auto prefix = disk.complete(disk.read(0)).data;
    CHECK(Store::recover(2, prefix).get("a") == "old");
    auto torn = prefix + disk.complete(disk.read(1)).data;
    rejects<std::runtime_error>([&] { Store::recover(2, torn); });
    rejects<std::runtime_error>([&] { Store::recover(2, prefix.substr(0, first - 1)); });
    disk.complete(disk.write(1, db.image().substr(first)));
    disk.complete(disk.flush());
    disk.power_loss();
    auto image = disk.complete(disk.read(0)).data + disk.complete(disk.read(1)).data;
    CHECK(Store::recover(2, image, Layout::bucket4).get("a") == "new");
    db.put("b", "two");
    rejects<std::length_error>([&] { Store::recover(1, db.image()); });

    auto h = std::make_unique<Histogram>();
    auto other = std::make_unique<Histogram>();
    for (unsigned i = 1; i <= 1000; ++i)
        (i % 2 ? h : other)->add(i);
    h->merge(*other);
    CHECK(h->percentile(5000) == 500 && h->percentile(9900) == 990);
    h->add(2048);
    h->add(UINT64_MAX);
    CHECK(h->percentile(9990) == 2051 && h->percentile(10000) == UINT64_MAX);
}
