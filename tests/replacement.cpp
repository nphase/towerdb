// SPDX-License-Identifier: BUSL-1.1
#include "../tools/replacement.hpp"
#include <csignal>
#include <cstring>
#include <iostream>
#include <source_location>
#include <sstream>
using namespace tower;

namespace {
using Format = Engine::Format;
using Set = std::vector<std::unique_ptr<Device>>;

void check(bool ok, std::source_location at = std::source_location::current()) {
    if (!ok)
        throw std::runtime_error("replacement invariant at " + std::to_string(at.line()));
}

struct Interrupted {};
struct Cut {
    size_t at, retained, step = 0;
};
struct Disk final : Device {
    std::string stable, visible;
    Cut* cut = nullptr;
    bool corrupt = false;
    explicit Disk(Cut* c = nullptr, size_t pages = 48) : cut(c) {
        blocks = pages;
        stable.resize(blocks * page);
        visible = stable;
    }
    void transfer(uint64_t b, char* p, size_t count, bool write) override {
        const auto start = b * page;
        const auto length = count * page;
        if (!write) {
            std::memcpy(p, visible.data() + start, length);
            return;
        }
        if (cut && ++cut->step == cut->at) {
            std::memcpy(stable.data() + start, p, std::min(length, cut->retained));
            throw Interrupted{};
        }
        std::memcpy(visible.data() + start, p, length);
        if (corrupt)
            visible[start] ^= 1;
    }
    void sync() override {
        if (cut && ++cut->step == cut->at) {
            if (cut->retained >= page)
                stable = visible;
            throw Interrupted{};
        }
        stable = visible;
        ++barriers;
    }
};

std::string key(size_t i, size_t n) {
    for (size_t j = 0;; ++j) {
        auto k = "owner-" + std::to_string(i) + "-" + std::to_string(j);
        if ((hash_key(k) >> 48) % n == i)
            return k;
    }
}

Set blank(size_t n, Cut* c = nullptr, bool multi = false) {
    Set owners;
    for (size_t i = 0; i < n; ++i) {
        auto d = std::make_unique<Disk>(c);
        if (n > 1)
            d->slice = NamespaceSlice{d->blocks * n, n, i};
        if (multi)
            d->set_identity = std::string("\x02" "0123456789abcdef0123456789abcdefAAA") +
                              std::string(57, 0) + "BBB" + std::string(57, 0);
        owners.push_back(std::move(d));
    }
    return owners;
}

struct Fixture {
    Set files;
    std::vector<std::string> claims;
    Fixture(size_t n, Format format, size_t pages = 48) {
        for (size_t i = 0; i < n; ++i) {
            auto d = std::make_unique<Disk>(nullptr, pages);
            Engine db(*d, 8, true, format);
            for (int j = 1; j <= 17; ++j) {
                db.put({key(i, n), std::string(8192, char(j)), uint64_t(500 + i)});
                db.commit();
                db.maintain(10, 64);
            }
            auto image = Engine::file_image(*d);
            if (format == Format::ring && pages == 48)
                check(image.low_pages && image.pages);
            claims.push_back(commit_summary(image, db));
            files.push_back(std::move(d));
        }
    }
    Replacement prepare() { return Replacement(std::move(files), 8, claims); }
};

template <class Fn> void reject(Fn fn, View reason) {
    try {
        fn();
    } catch (const std::exception& e) {
        check(View(e.what()).find(reason) != View::npos);
        return;
    }
    throw std::runtime_error("accepted invalid replacement");
}

void refusals() {
    Fixture swapped(2, Format::banks);
    std::swap(swapped.files[0], swapped.files[1]);
    reject([&] { swapped.prepare(); }, "wrong owner");
    // A deleted off-owner key is invisible to a walk of the recovered index.
    Fixture hidden(2, Format::banks);
    {
        auto& disk = *hidden.files[0];
        Engine db(disk, 8);
        db.put({key(1, 2), "misrouted"});
        db.commit();
        db.put({key(1, 2), "", 0, true});
        db.commit();
        check(db.size() == 1);
        hidden.claims[0] = commit_summary(Engine::file_image(disk), db);
    }
    reject([&] { hidden.prepare(); }, "wrong owner");
    Fixture mixed(2, Format::banks), ring(2, Format::ring);
    mixed.files[1] = std::move(ring.files[1]);
    reject([&] { mixed.prepare(); }, "inconsistent backup layout");
    Fixture wrong(2, Format::banks);
    wrong.claims.back() += " ";
    reject([&] { wrong.prepare(); }, "commit mismatch");

    Fixture source(2, Format::ring);
    auto& late = static_cast<Disk&>(*source.files[1]);
    auto plan = source.prepare();
    auto dest = blank(2);
    auto install = [&] { plan.install(dest, [] {}); };
    std::swap(dest[0], dest[1]);
    reject(install, "geometry");
    std::swap(dest[0], dest[1]);
    --dest[1]->blocks;
    reject(install, "geometry");
    ++dest[1]->blocks;
    auto& last = static_cast<Disk&>(*dest[1]);
    last.visible.back() = 1;
    reject(install, "not entirely zero");
    check(!dest[0]->writes && !dest[1]->writes);
    last.visible.back() = 0;
    last.corrupt = true;
    reject(install, "data mismatch");
    const std::string zero(2 * page, 0);
    check(dest[0]->read(0, 2).find("TDBRSTR!") != View::npos);
    check(dest[1]->read(0, 2) == zero);
    reject(install, "not entirely zero");
    dest = blank(2);
    reject([&] {
        plan.install(dest, [&] {
            if (dest[1]->barriers)
                late.visible[0] = '!';
        });
    }, "backup changed");
    check(dest[0]->read(0, 2).find("TDBRSTR!") != View::npos);
    check(dest[1]->read(0, 2) == zero);
}

void inspection() {
    auto noop = [] {};
    for (auto format : {Format::banks, Format::ring}) {
        for (size_t count : {1, 2, 4}) {
            auto owners = blank(count, nullptr, count == 4);
            Fixture source(count, format);
            auto plan = source.prepare();
            plan.install(owners, noop);
            std::vector<std::pair<size_t, size_t>> prior;
            for (auto& owner : owners)
                prior.emplace_back(owner->writes, owner->barriers);
            size_t calls = 0;
            check(verify_images(owners, 8, [&] { ++calls; }) == source.claims);
            check(calls > 2 * count);
            InspectionDevice view(*owners.front(), noop);
            reject([&] { view.sync(); }, "flush during offline");
            reject([&] { view.write(0, std::string(page, 0)); }, "write during offline");
            auto& tail = static_cast<Disk&>(*owners.back());
            auto image = Engine::file_image(tail);
            tail.visible[page * image.first + 16] ^= 1;
            reject([&] { verify_images(owners, 8, noop); }, "CRC32C");
            tail.visible = tail.stable;
            // Change the alternate slot after capturing all initial headers.
            calls = 0;
            reject([&] {
                verify_images(owners, 8, [&] {
                    if (++calls == count + 1)
                        tail.visible[page * (1 - image.slot) + 99] ^= 1;
                });
            }, "source changed during verification");
            tail.visible = tail.stable;
            for (size_t i = 0; i < count; ++i)
                check(prior[i].first == owners[i]->writes && prior[i].second == owners[i]->barriers);
        }
    }
    auto owners = blank(2);
    reject([&] { verify_images(owners, 8, noop); }, "no valid commit");
    Engine first(*owners[0], 8, true);
    Engine second(*owners[1], 8, true);
    first.put({key(1, 2), "misrouted"});
    first.commit();
    first.put({key(1, 2), "", 0, true});
    first.commit();
    check(!first.size());
    reject([&] { verify_images(owners, 8, noop); }, "wrong owner");
    std::swap(owners[0], owners[1]);
    reject([&] { verify_images(owners, 8, noop); }, "verification layout");
}

void layouts() {
    const std::string id = "0123456789abcdef0123456789abcdef";
    const std::string header = "tcp " + id + " 4 2\n";
    const std::string a = "AAA\tfirst\n", b = "BBB\tsecond\n";
    auto parse = [](std::string input, size_t owners = 4) {
        std::istringstream file(input);
        return NvmeLayout::parse(file, owners);
    };
    for (auto& text : {header + a, header + a + a, header + a + "CCC\tfirst\n",
                       header + a + "AAA\tother\n", header + a + "C,D\tother\n",
                       header + a + "BBB\tsecond", header + a + b + "\n",
                       header + a + "CCC\tsecond" + '\0' + "!\n",
                       header + a + std::string(21, 's') + "\tsecond\n",
                       "pcie " + std::string(32, '0') + " 4 2\n" + a + b})
        reject([&] { parse(text); }, "NVMe");
    reject([&] { parse(header + a + b, 2); }, "owner count");
    auto layout = parse(header + a + b);
    check(layout.tcp && layout.serials == "AAA,BBB");
    std::vector<NvmeLayout::Identifiers> ids(2);
    for (auto field : {&NvmeLayout::Identifiers::uuid, &NvmeLayout::Identifiers::nguid}) {
        (ids[1].*field).back() = (ids[0].*field).back() = 1;
        reject([&] { layout.identity(ids); }, "duplicate");
        ids = std::vector<NvmeLayout::Identifiers>(2);
    }
    ids[1].eui.back() = ids[0].eui.back() = 1;
    reject([&] { layout.identity(ids); }, "duplicate");
    ids = std::vector<NvmeLayout::Identifiers>(2);
    std::string wide = "pcie " + id + " 64 64\n";
    for (size_t n = 0; n < 64; ++n)
        wide += "SERIAL-00000000000" + std::to_string(10 + n) + "\taddress-" + std::to_string(n) + "\n";
    auto maximum = parse(wide, 64);
    auto [slice, member, base] = maximum.place(6'250'437'160, 64, 63);
    check(!maximum.tcp && member == 63 && base == 0 && slice.pages == 400'027'978'240);
    Disk disk;
    disk.slice = NamespaceSlice{disk.blocks * 64, 64, 63};
    disk.set_identity = maximum.identity(std::vector<NvmeLayout::Identifiers>(64));
    check(disk.set_identity.size() == 3873 && disk.member_count() == 64);
    Engine final(disk, 8, true, Format::ring);
    final.put({key(63, 64), "last"});
    final.commit();
    Engine reopened(disk, 8, false, Format::ring, Engine::ReplayOwner{63, 64});
    check(reopened.get(key(63, 64), 0)->value == "last");
    disk.set_identity.back() ^= 1;
    reject([&] { Engine::preflight_slice(disk, false, Format::ring); }, "identity");
    reject([&] { layout.place(63, 4, 0); }, "slices");
    reject([&] { layout.place(32, 4, 0); }, "geometry");
    reject([&] { layout.place(UINT64_MAX - 1, 4, 0); }, "slices");
    // Largest four-owner slice from the full 100B ID scan.
    const uint64_t pages = 100'000'332'136;
    for (size_t i = 0; i < 4; ++i) {
        auto [logical, member, base] = layout.place(2 * pages, 4, i);
        check(logical == NamespaceSlice{pages * 4, 4, i} && member == i / 2 && base == pages * (i % 2));
    }
    for (auto format : {Format::banks, Format::ring}) {
        auto owners = blank(4, nullptr, true);
        auto& io = *owners[0];
        check(io.set_identity == layout.identity(ids) && io.member_count() == 2);
        Engine db(io, 8, true, format);
        db.put({key(0, 4), "one"});
        db.commit();
        auto other = blank(4, nullptr, true);
        other[0]->set_identity = parse(header + b + a).identity(ids);
        Engine foreign(*other[0], 8, true, format);
        // Even a valid older alternate from another set must fence the pair.
        auto saved = io.read(1);
        io.write(1, other[0]->read(1));
        reject([&] { Engine::preflight_slice(io, false, format); }, "identity");
        io.write(1, saved);
        io.set_identity.clear();
        reject([&] { Engine::preflight_slice(io, false, format); }, "identity");
        ids[1].uuid.back() = 1;
        io.set_identity = layout.identity(ids);
        reject([&] { Engine::preflight_slice(io, false, format); }, "identity");
        ids[1].uuid.back() = 0;
        io.set_identity = layout.identity(ids);
        Engine::preflight_slice(io, false, format);
        auto mixed = blank(4, nullptr, true);
        mixed.back()->set_identity.clear();
        auto plan = Fixture(4, format).prepare();
        reject([&] { plan.install(mixed, [] {}); }, "geometry");
        for (auto& owner : mixed)
            check(!owner->writes);
    }
}

void cuts(size_t n, Format format, bool multi = false) {
    Fixture source(n, format);
    auto plan = source.prepare();
    Cut trace{};
    auto good = blank(n, &trace, multi);
    plan.install(good, [] {});
    for (size_t i = 0; i < n; ++i)
        check(good[i]->barriers == (i % (multi ? n / 2 : n) ? 2 : 3));
    size_t interrupted = 0, partial = 0, complete = 0;
    for (size_t step = 1; step <= trace.step + 1; ++step) {
        for (size_t retained : {size_t(0), size_t(512), 3 * size_t(page)}) {
            Cut cut{step, retained};
            auto owners = blank(n, &cut, multi);
            try {
                plan.install(owners, [] {});
                check(step == trace.step + 1);
            } catch (const Interrupted&) {
                ++interrupted;
            }
            size_t valid = 0;
            bool first = false;
            for (size_t i = 0; i < n; ++i) {
                auto& d = static_cast<Disk&>(*owners[i]);
                d.visible = d.stable;
                try {
                    (void)Engine::file_image(d);
                } catch (const std::runtime_error& e) {
                    check(View(e.what()) == "no valid commit page");
                    continue;
                }
                ++valid;
                first |= i == 0;
                Engine recovered(d, 8, false, format);
                check(commit_summary(Engine::file_image(d), recovered) == source.claims[i]);
                auto r = recovered.get(key(i, n), 10);
                check(r && r->value == std::string(8192, 17) && r->expires == 500 + i);
            }
            check(first == (valid == n));
            if (multi && step > 4) {
                for (auto i : {size_t(0), n / 2}) {
                    auto& member = *owners[i];
                    auto tag = std::move(member.set_identity);
                    member.set_identity.clear();
                    auto slice = member.slice;
                    member.slice.reset();
                    // Model an old single-device initializer on each drive.
                    reject([&] { Engine wrong(member, 8, true, format); }, "");
                    member.set_identity = std::move(tag);
                    member.slice = slice;
                }
            }
            if (step > 2 && !first) {
                // Both the intended width and a mistaken single-owner
                // initialization must refuse any guarded partial restore.
                auto& io = *owners[0];
                if (n > 1)
                    reject([&] { Engine::preflight_slice(io, true, format); }, "blank commit pages");
                io.slice.reset();
                io.set_identity.clear();
                reject([&] { Engine wrong(io, 8, true, format); }, "no valid commit page");
            }
            if (step > trace.step)
                check(first);
            else if (first)
                ++complete;
            else if (valid)
                ++partial;
        }
    }
    check(complete && interrupted == 3 * trace.step && bool(partial) == (n > 1));
    std::cout << (multi ? "SET_CUTS layout=" : "RESTORE_CUTS layout=") << (format == Format::ring ? "ring" : "banks")
              << " owners=" << n << " interrupted=" << interrupted << " partial=" << partial
              << " complete=" << complete << " successful=3\n";
}
} // namespace

int main(int argc, char** argv) {
#ifdef TOWER_SPDK
    if (argc == 3 && View(argv[1]) == "--interrupt-loopback") {
        // This path is confined to the separate test binary and a fixed
        // 4 MiB RAM namespace created by ci/stall.sh.
        const auto after = std::stoul(argv[2]);
        check(after < 4);
        auto plan = Fixture(4, Format::ring, 256).prepare();
        auto devices = open_nvme_set("trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 "
                                     "subnqn:nqn.2025-01.io.towerdb:stall", 1, true, 4, "TOWER0001");
        plan.install(devices.owners, [&] {
            devices.admin->service();
            if ((!after && devices.owners[0]->barriers == 1) ||
                (after && devices.owners[4-after]->barriers == 2))
                std::raise(SIGKILL);
        });
        return 2;
    }
#endif
    check(argc == 1);
    refusals();
    layouts();
    inspection();
    for (auto format : {Format::banks, Format::ring})
        for (size_t n : {2, 4})
            cuts(n, format, true);
    for (auto format : {Format::banks, Format::ring})
        for (size_t n : {1, 2, 4})
            cuts(n, format);
}
