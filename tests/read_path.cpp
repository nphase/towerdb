#include "engine.hpp"
#include <cstring>
#include <stdexcept>
using namespace tower;

namespace {
void require(bool ok) {
    if (!ok)
        throw std::runtime_error("unexpected read or response");
}
struct Counted : Device {
    std::string data;
    size_t calls = 0;
    Counted() {
        blocks = 256;
        data.resize(blocks * page);
    }
    void transfer(uint64_t block, char* buffer, size_t n, bool writing) override {
        if (writing)
            std::memcpy(data.data() + block * page, buffer, n * page);
        else {
            ++calls;
            std::memcpy(buffer, data.data() + block * page, n * page);
        }
    }
    void sync() override {}
};
const std::string value(8192, 'v');
void verify(Counted& disk, Engine& db) {
    auto before = disk.calls;
    require(db.get("wide", 0).value().value == value);
    require(disk.calls == before + 1);
    before = disk.reads;
    db.maintain(10, 125);
    require(disk.reads == before);
    require(db.get("a", 0).value().value == "1");
    db.put({"temp", "pending", 21});
    auto results = db.multi_get({"wide", "wide", "temp", "missing", "a"}, 20);
    require(results[0]->value == value && results[1]->value == value &&
            results[2]->value == "pending" && !results[3] && results[4]->value == "1");
    db.put({"temp", "", 0, true});
    db.commit();
}
} // namespace

int main() {
    Counted disk;
    Engine db(disk, 100, true);
    db.put({"a", "1"});
    db.put({"b", "2"});
    db.put({"wide", value});
    auto before = disk.reads;
    auto values = db.multi_get({"a", "wide", "b", "a", "wide"}, 10);
    require(disk.reads == before + 3);
    require(values[0]->value == "1" && values[1]->value == value && values[2]->value == "2" &&
            values[3]->value == "1" && values[4]->value == value);
    db.commit();
    verify(disk, db);
    Engine recovered(disk, 100);
    verify(disk, recovered);
    recovered.checkpoint();
    recovered.maintain(10, 125);
    require(!recovered.copying());
    verify(disk, recovered);
    recovered.put({"a", "expiring", 100});
    recovered.put({"wide", value, 100});
    recovered.commit();
    Engine last(disk, 100);
    auto reads = disk.calls;
    last.maintain(99, 125);
    require(disk.calls == reads + 2);
    last.maintain(100, 125);
    require(last.size() == 1 && last.expired == 2);
    require(!last.get("a", 0) && !last.get("wide", 0));
    last.commit();
    Engine final(disk, 100);
    require(final.size() == 1 && final.get("b", 0)->value == "2");
}
