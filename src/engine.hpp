#pragma once
#include "io.hpp"
#include "store.hpp"
#include <memory>

namespace tower {
struct Record {
    std::string key, value;
    uint64_t expires = 0;
    bool deleted = false;
};
struct Full : std::runtime_error { using std::runtime_error::runtime_error; };

// One reactor owns the engine. Device errors are fatal and must fence the owner.
class Engine {
    struct Bank {
        Bank(size_t capacity, unsigned id) : index(capacity), id(id) {}
        Index index;
        unsigned id;
        size_t used = 0, count = 0;
        std::string pending;
    };
    Device& io;
    size_t capacity, span;
    uint64_t generation = 0;
    Bank active;
    std::unique_ptr<Bank> shadow;
    size_t cursor = 0, sweep = 0;
    bool dirty = false;
    size_t offset(const Bank& b) const { return 2+b.id*span; }
    void drain(Bank& b);
    void publish(Bank& b);
    void replay();
    Record load(const Bank& b, size_t addr);
    Index::Probe probe(const Bank& b, View key, Record* out = nullptr);
    void append(Bank& b, const Record& r, Index::Probe p);
public:
    Engine(Device& device, size_t max_keys, bool initialize = false);
    std::optional<Record> get(View key, uint64_t now);
    void put(Record r);
    void batch(std::vector<Record> records);
    void commit();
    void checkpoint();
    void maintain(uint64_t now, size_t budget);
    bool copying() const { return bool(shadow); }
    size_t size() const { return active.count; }
    size_t pages() const { return active.used + (active.pending.size()+page-1)/page; }
    size_t bank_pages() const { return span; }
    uint64_t epoch() const { return generation; }
    uint64_t expired = 0, cleaned = 0, logical_bytes = 0;
};
}
