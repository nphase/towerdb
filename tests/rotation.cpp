// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
#include "rotation.hpp"
#include "scratch.hpp"
#include <iostream>

using namespace tower;
using scratch::Rotation;
constexpr auto ring = Engine::Format::ring;
constexpr NamespaceSlice owner{4096, 4, 0};

void require(bool ok) {
    if (!ok)
        throw std::runtime_error("rotation invariant");
}
template <class F> void reject(F action) {
    try {
        action();
    } catch (const std::exception&) {
        return;
    }
    throw std::runtime_error("accepted damaged rotation");
}

struct Image {
    std::string metadata = std::string(Rotation::slots * page, 0);
    std::string data = std::string(owner.length() * page, 0);
};
struct Loss {};
struct Model final : Device {
    Image& stable;
    Rotation rotation;
    int boundary = -1;
    size_t tear = 0;
    struct Pending {
        char* dest;
        std::string bytes;
    };
    std::vector<Pending> pending;
    Model(Image& image, size_t width) : stable(image), rotation(54, width, owner) {
        slice = owner;
        blocks = slice->length();
        rotation.scan(stable.metadata);
    }
    bool cut() { return boundary >= 0 && boundary-- == 0; }
    void sync() override {
        if (cut())
            throw Loss{};
        for (auto& p : pending)
            std::memcpy(p.dest, p.bytes.data(), p.bytes.size());
        pending.clear();
        ++barriers;
    }
    void transfer(uint64_t block, char* data, size_t n, bool write) override {
        require(block < blocks && n && n <= blocks - block);
        auto* dest = stable.data.data() + block * page;
        if (write) {
            std::string bytes(data, n * page);
            if (block < 2) {
                require(n == 1 && pending.empty());
                dest = stable.metadata.data() + rotation.prepare(bytes.data(), block) * page;
            }
            if (cut()) {
                std::memcpy(dest, bytes.data(), std::min(bytes.size(), tear));
                throw Loss{};
            }
            pending.push_back({dest, std::move(bytes)});
            return;
        }
        if (block >= 2) {
            std::memcpy(data, dest, n * page);
            return;
        }
        require(block + n <= 2);
        for (size_t i = 0; i < n; ++i) {
            uint64_t g = rotation.expected(block+i);
            if (g) {
                std::memcpy(data, stable.metadata.data() + rotation.location(g)*page, page);
                rotation.decode(data, g);
            } else {
                std::memset(data, 0, page);
            }
            data += page;
        }
    }
};

size_t sweep(const Image& baseline, uint64_t width, uint64_t epoch, bool cleaning) {
    size_t cuts = 0;
    const std::string old = std::to_string(epoch), next(8192, 'n');
    for (size_t tear : {0, 1, 16, 40, 72, 81, 512, 4092, 4095, 4096, 8192, 12288}) {
        for (int boundary = 0; boundary <= 4; ++boundary) {
            Image image = baseline;
            bool ack = false;
            try {
                Model io(image, width);
                Engine db(io, 16, false, ring);
                require(db.epoch() == epoch);
                io.boundary = boundary;
                io.tear = tear;
                if (cleaning) {
                    db.checkpoint();
                    db.maintain(10, 4);
                } else {
                    db.put({"key", next});
                    db.commit();
                }
                require(db.epoch() == epoch + 1 && io.barriers == 2);
                ack = true;
            } catch (const Loss&) {
                ++cuts;
            }
            require(ack == (boundary == 4));
            Model io(image, width);
            Engine db(io, 16, false, ring);
            auto actual = db.epoch();
            require(actual == epoch + 1 || (!ack && actual == epoch));
            require(db.get("keep", 10).value().value == "safe");
            const auto& expected = (cleaning || actual == epoch) ? old : next;
            require(db.get("key", 10).value().value == expected);
            db.put({"post", "after recovery"});
            db.commit();
            Model again(image, width);
            Engine reopened(again, 16, false, ring);
            require(reopened.epoch() == actual + 1 &&
                    reopened.get("key", 10).value().value == expected &&
                    reopened.get("post", 10).value().value == "after recovery" &&
                    reopened.get("keep", 10).value().value == "safe");
        }
    }
    return cuts;
}

int main() {
    constexpr auto capacity = 225 * scratch::pages + 4 * Rotation::slots;
    for (unsigned i = 1; i <= 8; ++i) {
        auto slot = "rotate-" + std::to_string(i);
        auto r = scratch::select("sn", "sn", slot, capacity);
        require(r.slot == 53+i && r.base() == (192+4*i)*scratch::pages &&
                r.length == scratch::pages && r.rotation == (i==2 || i==3 || i==5 || i==8 ? 512 : 2));
        auto end = r.base() + r.length + 4*Rotation::slots;
        reject([&] { scratch::select("sn", "sn", slot, end-1); });
        reject([&] { scratch::select("sn", "other", slot, end); });
        reject([&] { scratch::select_probe("sn", "sn", slot, end); });
    }
    constexpr auto cache_capacity = 257 * scratch::pages + 4 * Rotation::slots;
    for (unsigned i = 1; i <= 8; ++i) {
        auto slot = "cache-" + std::to_string(i);
        auto r = scratch::select("sn", "sn", slot, cache_capacity);
        require(r.slot == 61+i && r.base() == (224+4*i)*scratch::pages &&
                r.length == scratch::pages && r.rotation == 512);
        auto end = r.base() + r.length + 4*Rotation::slots;
        reject([&] { scratch::select("sn", "sn", slot, end-1); });
        reject([&] { scratch::select("", "", slot, end); });
        reject([&] { scratch::select("sn", "other", slot, end); });
        reject([&] { scratch::select_probe("sn", "sn", slot, end); });
    }
    constexpr auto ahead_capacity = 401 * scratch::pages + 4 * Rotation::slots;
    for (unsigned i = 1; i <= 8; ++i) {
        auto slot = "ahead-" + std::to_string(i);
        auto r = scratch::select("sn", "sn", slot, ahead_capacity);
        require(r.slot == 97+i && r.base() == (368+4*i)*scratch::pages &&
                r.length == scratch::pages && r.rotation == 512);
        auto end = r.base() + r.length + 4*Rotation::slots;
        reject([&] { scratch::select("sn", "sn", slot, end-1); });
        reject([&] { scratch::select("sn", "other", slot, end); });
        reject([&] { scratch::select_phase("sn", "sn", slot, end); });
        reject([&] { scratch::select_probe("sn", "sn", slot, end); });
    }
    for (auto slot : {"ahead-0", "ahead-9", "ahead-01", "ahead-", "ahead-x"})
        reject([&] { scratch::select("sn", "sn", slot, ahead_capacity); });
    constexpr auto source_capacity = 433 * scratch::pages + 4 * Rotation::slots;
    for (unsigned i = 1; i <= 8; ++i) {
        auto slot = "source-" + std::to_string(i);
        auto r = scratch::select("sn", "sn", slot, source_capacity);
        require(r.slot == 105+i && r.base() == (400+4*i)*scratch::pages &&
                r.length == scratch::pages && r.rotation == 512);
        auto end = r.base() + r.length + 4*Rotation::slots;
        reject([&] { scratch::select("sn", "sn", slot, end-1); });
        reject([&] { scratch::select("sn", "other", slot, end); });
        reject([&] { scratch::select_phase("sn", "sn", slot, end); });
        reject([&] { scratch::select_probe("sn", "sn", slot, end); });
    }
    for (auto slot : {"source-0", "source-9", "source-01", "source-", "source-x"})
        reject([&] { scratch::select("sn", "sn", slot, source_capacity); });
    constexpr auto replies_capacity = 465 * scratch::pages + 4 * Rotation::slots;
    for (unsigned i = 1; i <= 8; ++i) {
        auto slot = "replies-" + std::to_string(i);
        auto r = scratch::select("sn", "sn", slot, replies_capacity);
        require(r.slot == 113+i && r.base() == (432+4*i)*scratch::pages &&
                r.length == scratch::pages && r.rotation == 512);
        auto end = r.base() + r.length + 4*Rotation::slots;
        reject([&] { scratch::select("sn", "sn", slot, end-1); });
        reject([&] { scratch::select("sn", "other", slot, end); });
        reject([&] { scratch::select_phase("sn", "sn", slot, end); });
        reject([&] { scratch::select_probe("sn", "sn", slot, end); });
    }
    for (auto slot : {"replies-0", "replies-9", "replies-01", "replies-", "replies-x"})
        reject([&] { scratch::select("sn", "sn", slot, replies_capacity); });
    constexpr auto pipe_capacity = 545 * scratch::pages + 4 * Rotation::slots;
    for (unsigned i = 1; i <= 20; ++i) {
        auto slot = std::string(i < 10 ? "pipe-0" : "pipe-") + std::to_string(i);
        auto r = scratch::select("sn", "sn", slot, pipe_capacity);
        require(r.slot == 121+i && r.base() == (464+4*i)*scratch::pages &&
                r.length == scratch::pages && r.rotation == 512);
        auto end = r.base() + r.length + 4*Rotation::slots;
        reject([&] { scratch::select("sn", "sn", slot, end-1); });
        reject([&] { scratch::select("sn", "other", slot, end); });
        reject([&] { scratch::select("", "", slot, end); });
        reject([&] { scratch::select_phase("sn", "sn", slot, end); });
        reject([&] { scratch::select_probe("sn", "sn", slot, end); });
    }
    for (auto slot : {"pipe-0", "pipe-00", "pipe-21", "pipe-01x", "pipe-0x", "pipe-x1"})
        reject([&] { scratch::select("sn", "sn", slot, pipe_capacity); });
    constexpr auto duty_capacity = 369 * scratch::pages + 4 * Rotation::slots;
    for (unsigned i = 1; i <= 8; ++i) {
        auto slot = "duty-" + std::to_string(i);
        auto r = scratch::select("sn", "sn", slot, duty_capacity);
        require(r.slot == 89+i && r.base() == (336+4*i)*scratch::pages &&
                r.length == scratch::pages && r.rotation == 512);
        auto end = r.base() + r.length + 4*Rotation::slots;
        reject([&] { scratch::select("sn", "sn", slot, end-1); });
        reject([&] { scratch::select("sn", "other", slot, end); });
        reject([&] { scratch::select_phase("sn", "sn", slot, end); });
    }
    for (auto slot : {"duty-0", "duty-9", "duty-01", "duty-", "duty-x"})
        reject([&] { scratch::select("sn", "sn", slot, duty_capacity); });
    constexpr auto partial_capacity = 273 * scratch::pages + 4 * Rotation::slots;
    for (unsigned i = 1; i <= 4; ++i) {
        auto slot = "partial-" + std::to_string(i);
        auto r = scratch::select("sn", "sn", slot, partial_capacity);
        require(r.slot == 69+i && r.base() == (256+4*i)*scratch::pages &&
                r.length == scratch::pages && r.rotation == 512);
        auto end = r.base() + r.length + 4*Rotation::slots;
        reject([&] { scratch::select("sn", "sn", slot, end-1); });
        reject([&] { scratch::select("sn", "other", slot, end); });
        reject([&] { scratch::select_probe("sn", "sn", slot, end); });
    }
    for (auto slot : {"partial-0", "partial-5", "partial-01", "partial-", "partial-x"})
        reject([&] { scratch::select("sn", "sn", slot, partial_capacity); });
    for (auto slot : {"cache-0", "cache-9", "cache-01", "cache-", "cache-x",
                      "rotate-0", "rotate-9", "rotate-01", "rotate-", "rotate-x"})
        reject([&] { scratch::select("sn", "sn", slot, capacity); });
    size_t cuts = 0;
    for (auto width : {2, 512}) {
        Image image;
        Model io(image, width);
        Engine::preflight_slice(io, true, ring);
        Engine db(io, 16, true, ring);
        db.put({"keep", "safe"});
        db.commit();
        for (int i = 3; i <= 514; ++i) {
            db.put({"key", std::to_string(i)});
            db.commit();
            if (i == 511 || i == 512 || i == 513) {
                cuts += sweep(image, width, i, false);
                cuts += sweep(image, width, i, true);
            }
        }
        require(io.barriers == 2 * db.epoch());
        reject([&] { Engine::preflight_slice(io, true, ring); });
        reject([&] { Rotation(55, width, owner).scan(image.metadata); });
        reject([&] { Rotation(54, width, {4096, 4, 1}).scan(image.metadata); });
        reject([&] { Rotation(54, width == 2 ? 512 : 2, owner).scan(image.metadata); });
        auto swapped = image.metadata;
        std::swap_ranges(swapped.begin(), swapped.begin()+page, swapped.begin()+page);
        reject([&] { Rotation(54, width, owner).scan(swapped); });
        auto broken = image.metadata;
        broken[0] ^= 1;
        broken[page] ^= 1;
        reject([&] { Rotation(54, width, owner).scan(broken); });
        if (width == 512) {
            auto missing = image.metadata;
            std::memset(missing.data() + 120*page, 0, page);
            reject([&] { Rotation(54, width, owner).scan(missing); });
        }
    }
    require(cuts == 576);
    std::cout << cuts << " interrupted publications and 144 acknowledged controls passed\n";
}
