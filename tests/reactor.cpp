#include "reactor.hpp"
#include <cstring>
#include <source_location>
using namespace tower;

namespace {
void require(bool ok, std::source_location loc = std::source_location::current()) {
    if (!ok)
        throw std::runtime_error("reactor assertion on line " + std::to_string(loc.line()));
}

struct Fault {};
// Deterministic two-slot device. Poll releases only the newest issued slot.
// Synchronous writes or barriers while any slot is occupied are test failures.
struct Media final : Device, AsyncReader {
    std::string bytes;
    std::array<std::string, 2> data;
    std::vector<size_t> order;
    int ready = -1;
    bool fail_read = false, corrupt = false;
    int fail_barrier = -1;

    Media() {
        blocks = 256;
        bytes.resize(blocks * page);
    }
    void transfer(uint64_t block, char* buffer, size_t count, bool writing) override {
        auto base = bytes.data() + block * page;
        if (writing) {
            require(order.empty());
            std::memcpy(base, buffer, count * page);
        } else
            std::memcpy(buffer, base, count * page);
    }
    void sync() override {
        require(order.empty());
        if (fail_barrier == 0)
            throw Fault{};
        --fail_barrier;
        ++barriers;
    }
    AsyncReader* async_reader(size_t depth) override {
        require(depth == 2);
        return this;
    }
    void submit(size_t slot, uint64_t block, size_t count) override {
        require(slot < 2 && data[slot].empty());
        order.push_back(slot);
        data[slot] = bytes.substr(block * page, count * page);
        if (corrupt)
            data[slot][0] ^= 1;
    }
    void poll_reads() override {
        require(!order.empty());
        ready = int(order.back());
    }
    std::optional<std::string> take(size_t slot) override {
        require(!data[slot].empty());
        if (int(slot) != ready)
            return {};
        if (fail_read)
            throw Fault{};
        ready = -1;
        order.pop_back();
        std::string result;
        result.swap(data[slot]);
        return result;
    }
};
void send(Reactor& r, ReplyTarget& target, Args args, bool resp3 = false) {
    require(!target.reading);
    bool get = upper(args[0]) == "GET";
    r.dispatch(target, args, resp3, get);
}

void exercise() {
    Media io;
    Engine db(io, 64, true);
    std::string key(256, '\0'), value(8192, 'v');
    db.put({"packed", "hello"});
    db.put({key, value});
    db.put({"expired", "gone", 1});
    db.put({"next", "here"});
    db.commit();
    auto profile = std::make_unique<ReadProfile>();
    Reactor r(io, db, profile.get(), "durable", 10, 2);
    ReplyTarget a, b, writer;
    send(r, a, {"get", key});
    send(r, b, {"GET", "packed"});
    require(a.reading && b.reading && r.timeout_ms() == 0);
    // Saturation completes the second read before the first and reuses only
    // that slot. Expiry is evaluated at admission and observes RESP3.
    ReplyTarget third;
    send(r, third, {"GET", "expired"}, true);
    require(!b.reading && b.output == bulk("hello") && a.reading && third.reading);
    require(r.full == 1 && r.peak == 2 && r.submitted == 3);
    auto before = io.barriers;
    send(r, writer, {"SET", key, "new"});
    require(!a.reading && a.output == bulk(value) && third.output == "_\r\n");
    require(writer.output == "+OK\r\n" && io.barriers == before + 2 && io.order.empty());
    require(profile->total.samples.count == 3);
    // Detach and reuse the exact same target address before the first DMA completes.
    a.output.clear();
    send(r, a, {"GET", key});
    r.disconnect(a);
    send(r, a, {"GET", "next"});
    send(r, writer, {"TOWER.CHECKPOINT"});
    require(!a.reading && a.output == bulk("here") && profile->total.samples.count == 4);
    send(r, a, {"GET", key});
    for (int i = 0; i < 100 && db.copying(); ++i)
        r.advance();
    require(db.cleaned == 1 && io.order.empty() && a.output == bulk("here") + bulk("new"));
    // A mismatched candidate must fall back to probing the full key.
    auto plan = db.plan_get(key).value();
    auto data = io.read(plan.block, plan.pages);
    require(db.finish_get(plan, "next", 0, data)->value == "here");
    require(!db.finish_get(plan, "absent", 0, data));
    bool failed = false;
    try {
        db.finish_get(plan, key, 0, data.substr(1));
    } catch (const std::runtime_error&) {
        failed = true;
    }
    require(failed);
    send(r, b, {"GET", key});
    r.shutdown();
    require(!b.reading && io.order.empty() && b.output == bulk("hello") + bulk("new"));
    Engine recovered(io, 64);
    require(recovered.get(key, 0)->value == "new");
}

void failure(int fault) {
    Media io;
    Engine db(io, 64, true);
    db.put({"key", "old"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2);
    ReplyTarget a, b;
    io.fail_read = fault == 2;
    io.corrupt = fault == 3;
    if (fault < 2)
        io.fail_barrier = fault;
    send(r, a, {"GET", "key"});
    bool failed = false;
    try {
        send(r, b, {"SET", "key", "new"});
    } catch (const Fault&) {
        failed = fault != 3;
    } catch (const std::runtime_error& e) {
        failed = fault == 3 && View(e.what()) == "invalid record";
    }
    require(failed && b.output.empty());
    require(a.output == (fault < 2 ? bulk("old") : ""));
}

void buffered() {
    Media io;
    Engine db(io, 64, true);
    Reactor r(io, db, nullptr, "buffered", 10, 2);
    ReplyTarget a;
    auto before = db.epoch();
    send(r, a, {"SET", "k", "pending"});
    send(r, a, {"GET", "k"});
    require(!a.reading && a.output == "+OK\r\n" + bulk("pending") && r.submitted == 0);
    require(db.epoch() == before);
    r.shutdown();
    require(db.epoch() == before + 1);
}
} // namespace
int main() {
    exercise();
    for (int i = 0; i < 4; ++i)
        failure(i);
    buffered();
}
