#include "reactor.hpp"
#include <cstring>
#include <source_location>
#include <random>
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

void cached() {
    Media io;
    Engine db(io, 64, true);
    std::string key(256, '\0'), value(8192, 'v');
    db.put({key, value});
    db.put({"packed", "hello"});
    db.put({"expired", "gone", 1});
    db.put({"cold", std::string(8192, 'x')});
    db.commit();
    io.configure_cache(16);
    auto profile = std::make_unique<ReadProfile>();
    Reactor r(io, db, profile.get(), "durable", 10, 2);
    ReplyTarget a, b, hot, writer;
    auto plan = db.plan_get(key).value();
    require(plan.pages == 3);
    io.read(plan.block); // Only the first page is resident.
    send(r, a, {"GET", key});
    require(a.reading && io.data[0].size() == 3 * page && io.cache_misses == 4);
    r.advance();
    require(a.output == bulk(value) && io.cache_hits == 0);
    auto storage = profile->storage.samples.sum;
    send(r, a, {"GET", "packed"});
    send(r, b, {"GET", "cold"});
    send(r, hot, {"GET", key});
    send(r, hot, {"GET", "missing"}, true);
    require(hot.output == bulk(value) + "_\r\n" && !hot.reading && a.reading && b.reading);
    require(io.cache_hits == 3 && io.cache_misses == 8 && io.order.size() == 2);
    require(r.full == 0 && r.submitted == 3 && profile->storage.samples.sum == storage);
    r.disconnect(b);
    send(r, writer, {"SET", key, "new"});
    require(a.output == bulk(value) + bulk("hello") && b.output.empty());
    send(r, b, {"GET", "cold"});
    send(r, b, {"GET", "expired"});
    send(r, b, {"GET", key});
    require(b.output == bulk(std::string(8192, 'x')) + "$-1\r\n" + bulk("new"));
    require(r.submitted == 3 && profile->total.samples.count == 7);
    // Rotate through both banks and reuse the original block addresses.
    for (int pass = 0; pass < 2; ++pass) {
        value[0] = char(pass);
        send(r, writer, {"SET", key, value});
        send(r, writer, {"TOWER.CHECKPOINT"});
        while (db.copying())
            r.advance();
        ReplyTarget fresh;
        send(r, fresh, {"GET", key});
        r.shutdown();
        require(fresh.output == bulk(value));
    }
    require(db.cleaned == 2);
}

// A cache smaller than the live set forces eviction during overwrites and
// bank reuse. Check replies against an independent per-key version history.
void churn(View mode) {
    Media io;
    Engine db(io, 32, true);
    io.configure_cache(8);
    Reactor r(io, db, nullptr, mode, 10, 2);
    std::mt19937 rng(704);
    std::array<std::optional<std::string>, 16> values;
    std::array<ReplyTarget, 8> clients;
    std::array<std::string, 8> expected;
    constexpr size_t sizes[] = {0, 64, 4096, 8192};
    for (size_t op = 0; op < 10000; ++op) {
        size_t id = rng() % values.size(), index = op % clients.size();
        auto& client = clients[index];
        while (client.reading)
            r.advance();
        require(client.output == expected[index]);
        client.output.clear();
        auto& value = values[id];
        std::string key(256, char(id));
        auto choice = rng() % 100;
        if (choice < 85) {
            send(r, client, {"GET", key});
            expected[index] = value ? bulk(*value) : "$-1\r\n";
        } else if (choice < 98) {
            value.emplace(sizes[rng() % 4], char(id));
            if (!value->empty())
                std::memcpy(value->data(), &op, sizeof(op));
            send(r, client, {"SET", key, *value});
            expected[index] = "+OK\r\n";
        } else {
            send(r, client, {"DEL", key});
            expected[index] = value ? ":1\r\n" : ":0\r\n";
            value.reset();
        }
        if (op % 4 == 3)
            r.advance();
    }
    r.shutdown();
    for (size_t i = 0; i < clients.size(); ++i)
        require(!clients[i].reading && clients[i].output == expected[i]);
    require(db.cleaned > 2 && r.peak == 2 && r.full && io.cache_hits && io.cache_misses);
    io.configure_cache(0);
    Engine recovered(io, 32);
    for (size_t i = 0; i < values.size(); ++i) {
        auto record = recovered.get(std::string(256, char(i)), 0);
        require(record.has_value() == values[i].has_value());
        if (record)
            require(record->value == *values[i]);
    }
}

void failure(int fault) {
    Media io;
    Engine db(io, 64, true);
    db.put({"key", "old"});
    db.commit();
    Reactor r(io, db, nullptr, "durable", 10, 2);
    ReplyTarget a, b;
    io.configure_cache(8);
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
    if (fault >= 2)
        require(!io.cached_read(db.plan_get("key")->block, 1));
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
    cached();
    churn("durable");
    churn("buffered");
    for (int i = 0; i < 4; ++i)
        failure(i);
    buffered();
}
