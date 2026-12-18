// SPDX-License-Identifier: BUSL-1.1
#include "sim_device.hpp"
#include "store.hpp"
#include "histogram.hpp"
#include "scratch.hpp"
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
int main() {
    constexpr auto capacity = 9 * scratch::pages;
    for (uint64_t i = 1; i <= 8; ++i) {
        auto slot = std::to_string(i);
        auto region = scratch::select("disk", "disk", slot, capacity);
        CHECK(region.base() == i * scratch::pages && region.total == capacity);
        rejects<std::invalid_argument>([&] {
            scratch::select("disk", "disk", slot, region.base() + scratch::pages - 1);
        });
    }
    for (auto slot : {"", "0", "9", "10", "01", " 1", "-1", "x"})
        rejects<std::invalid_argument>([&] { scratch::select("disk", "disk", slot, capacity); });
    rejects<std::invalid_argument>([&] { scratch::select("a", "b", "1", capacity); });
    rejects<std::invalid_argument>([&] { scratch::select("", "", "1", capacity); });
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
