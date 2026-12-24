// SPDX-License-Identifier: BUSL-1.1
#include "engine.hpp"
#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <vector>

using namespace tower;
#define CHECK(cond) do { if (!(cond)) throw std::runtime_error(#cond); } while (0)

namespace {
struct Slot {
    uint64_t first = 0;
    size_t count = 0;
    std::string bytes;
};

struct ReadQueue final : ReplayQueue {
    std::string& image;
    std::array<Slot, limit> buffers;
    std::vector<size_t> pending, completed;
    std::vector<std::pair<uint64_t, size_t>> posted;
    uint64_t bad_submit = 0, bad_read = 0;
    ReadQueue(size_t depth, std::string& bytes) : ReplayQueue(depth), image(bytes) {}
    void post(size_t index, uint64_t start, size_t count) override {
        if (start == bad_submit)
            throw std::runtime_error("post");
        CHECK(!buffers.at(index).count && start >= 2 && count && count <= pages);
        CHECK((start + count) * page <= image.size());
        buffers[index] = {start, count, {}};
        posted.emplace_back(start, count);
        pending.push_back(index);
    }
    void receive(size_t index, char* output, size_t count) override {
        // Complete pending windows in reverse submission order. Later
        // requests can complete before the owner needs their contents.
        while (!pending.empty()) {
            auto i = pending.back();
            pending.pop_back();
            auto& slot = buffers[i];
            completed.push_back(slot.first);
            slot.bytes = image.substr(slot.first * page, slot.count * page);
        }
        auto& slot = buffers.at(index);
        if (slot.first == bad_read)
            throw std::runtime_error("receive");
        CHECK(slot.bytes.size() == page * count && slot.count == count);
        CHECK(reinterpret_cast<uintptr_t>(output) % page == 0);
        std::memcpy(output, slot.bytes.data(), slot.bytes.size());
        slot = {};
    }
};

struct Disk final : Device {
    std::string image;
    ReadQueue* queue = nullptr;
    size_t probes = 0;
    Disk() {
        blocks = 1024;
        image.resize(blocks * page);
    }
    bool supports_read_ahead() const override { return true; }
    ReplayQueue* replay_queue() override { return queue; }
    void sync() override {}
    void transfer(uint64_t block, char* data, size_t n, bool writing) override {
        CHECK(block + n <= blocks);
        auto* original = image.data() + block * page;
        if (writing) {
            CHECK(!queue);
            std::memcpy(original, data, n * page);
        } else {
            if (queue && block >= 2)
                ++probes;
            std::memcpy(data, original, n * page);
        }
    }
};

template <class F> void rejects(F call) {
    try {
        call();
    } catch (const std::logic_error&) {
        return;
    }
    CHECK(false);
}

void exercise(Engine::Format format) {
    Disk disk;
    const auto type = format == Engine::Format::ring ? Engine::RingIndex::word :
                                                      Engine::RingIndex::standard;
    const std::string value(8192,'x');
    {
        Engine engine(disk, 256, true, format, {}, type);
        for (int j = 0; j < 112; ++j) {
            auto key = std::to_string(j);
            engine.batch({{"a"+key, key}, {key, value, 500}});
        }
        engine.commit();
        engine.batch({{"a0", "", 0, true}, {"a1", "second"}, {"a2", "third"}});
        engine.commit();
        CHECK(engine.pages() == 337);
    }
    std::vector<std::pair<uint64_t,size_t>> expected;
    for (size_t b = 2; b < 339; b += 32)
        expected.emplace_back(b, std::min<size_t>(32,339-b));
    for (size_t depth = 2; depth <= ReplayQueue::limit; ++depth) {
        ReadQueue queue(depth, disk.image);
        disk.queue = &queue;
        disk.probes = 0;
        disk.replay_stats = {};
        const auto writes = disk.writes;
        Engine engine(disk, 256, false, format, {}, type);
        queue.finish();
        CHECK(queue.posted == expected && queue.completed.front() == 2+32*(depth-1));
        CHECK(disk.replay_stats.pages == 337 && disk.replay_stats.windows == expected.size());
        CHECK(disk.replay_stats.peak == depth && disk.probes >= 3);
        queue.posted.clear();
        size_t count = 0;
        engine.visit_committed([&](const Record& r) {
            if (r.key.starts_with("a")) {
                CHECK(!r.expires && r.key != "a0");
                CHECK(r.value == (r.key == "a1" ? "second" : r.key == "a2" ? "third" : r.key.substr(1)));
            } else {
                CHECK(r.value == value && r.expires == 500);
            }
            ++count;
        });
        queue.finish();
        CHECK(queue.posted == expected && count == 223 && disk.writes == writes);
        disk.queue = nullptr;
    }
    for (bool post : {true,false}) {
        for (auto [start,n] : expected) {
            ReadQueue queue(4,disk.image);
            disk.queue = &queue;
            (post ? queue.bad_submit : queue.bad_read) = start;
            try {
                Engine invalid(disk,256,false,format,{},type);
                CHECK(false);
            } catch (const std::runtime_error& e) {
                CHECK(View(e.what()) == (post ? "post" : "receive"));
            }
            rejects([&] { queue.finish(); });
            rejects([&] { queue.read(2,32,337,nullptr); });
            disk.queue = nullptr;
        }
    }
}
} // namespace

int main() {
    exercise(Engine::Format::banks);
    exercise(Engine::Format::ring);
    Disk disk;
    for (size_t depth : {0,1,9})
        rejects([&] { ReadQueue bad(depth,disk.image); });
    auto buffer = std::make_unique_for_overwrite<Device::ReplayBuffer>();
    ReadQueue queue(4,disk.image);
    disk.queue = &queue;
    rejects([&] { disk.read_replay(2,*buffer,0,32,1023); });
    rejects([&] { disk.read_replay(2,*buffer,0,30,32); });
    CHECK(queue.posted.empty());
    // Skip the last two physical pages, drain the tail before returning
    // to the first data page and leave the unpublished suffix untouched.
    disk.read_replay(989,*buffer,0,32,33);
    rejects([&] { queue.finish(); });
    disk.read_replay(1021,*buffer,2,1,1);
    queue.finish();
    disk.read_replay(2,*buffer,0,32,36);
    disk.read_replay(34,*buffer,0,4,4);
    queue.finish();
    CHECK((queue.posted == decltype(queue.posted){{989,32},{1021,1},{2,32},{34,4}}));
    disk.read_replay(2,*buffer,0,32,65);
    rejects([&] { disk.read_replay(34,*buffer,1,32,32); });
    rejects([&] { queue.finish(); });
}
