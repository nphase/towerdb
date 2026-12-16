// SPDX-License-Identifier: BUSL-1.1
#include "overlap.hpp"
#include <cstring>
#include <stdexcept>
using namespace tower;
using namespace std::chrono_literals;

namespace {
void require(bool ok) {
    if (!ok)
        throw std::runtime_error("durable publication ordering");
}
struct Failed {};
struct Disk : Device {
    std::string bytes;
    std::promise<void> paused[2], release[2];
    int fail;
    explicit Disk(int f) : fail(f) {
        blocks = 256;
        bytes.resize(blocks * page);
    }
    void transfer(uint64_t block, char* buffer, size_t count, bool writing) override {
        auto p = bytes.data() + page * block;
        if (writing)
            std::memcpy(p, buffer, page * count);
        else
            std::memcpy(buffer, p, page * count);
    }
    void sync() override {}
    struct Writer final : Device {
        Disk& disk;
        int n = 0;
        explicit Writer(Disk& d) : disk(d) { blocks = d.blocks; }
        void transfer(uint64_t block, char* buffer, size_t count, bool writing) override {
            require(block < 2 && count == 1 && writing && n == 1);
            if (disk.fail == 2)
                throw Failed{};
            disk.transfer(block, buffer, count, writing);
        }
        void sync() override {
            int step = n++;
            disk.paused[step].set_value();
            disk.release[step].get_future().wait();
            if (step == disk.fail)
                throw Failed{};
        }
    };
    std::unique_ptr<Device> publisher() override { return std::make_unique<Writer>(*this); }
};

void exercise(int fail, bool cached, const Args& blocked) {
    int wake[2];
    require(pipe(wake) == 0);
    Disk disk(fail);
    Engine db(disk, 100, true);
    if (cached)
        disk.configure_cache(32);
    db.put({"other", "safe"});
    db.put({"removed", "before"});
    db.put({"ttl", "expires", 10});
    db.commit();
    auto generation = db.epoch();
    JobQueue jobs;
    OverlapPublisher helper(db, jobs, disk, wake[1]);
    require(execute(db, {"MSET", "dirty", "new", "wide", std::string(8192, 'x')}, 5, false) ==
            "+OK\r\n");
    db.put({"removed", "", 0, true});
    db.maintain(10, 125);
    require(!db.unchanged("removed") && !db.unchanged("ttl") && !db.unchanged("dirty") &&
            !db.unchanged("wide") && db.unchanged("other"));
    auto ack = std::async(std::launch::async, [&] { db.commit(&helper); });
    disk.paused[0].get_future().wait();
    auto trace = std::make_shared<ReadTrace>();
    auto first = jobs.submit({"get", "other"}, false, trace);
    require(first.get() == "$4\r\nsafe\r\n");
    require(trace->submitted <= trace->started && trace->started <= trace->executed &&
            trace->executed <= trace->published && trace->published <= ReadTrace::Clock::now());
    require(ack.wait_for(0s) == std::future_status::timeout);
    disk.release[0].set_value();
    if (fail == 0 || fail == 2) {
        try {
            ack.get();
            throw std::runtime_error("ack after failed publication");
        } catch (const Failed&) {
        }
    } else {
        disk.paused[1].get_future().wait();
        auto second = jobs.submit({"GET", "absent"}, true);
        require(second.get() == "_\r\n");
        auto conflict = jobs.submit(blocked, false);
        auto behind = jobs.submit({"GET", "other"}, false);
        require(ack.wait_for(0s) == std::future_status::timeout);
        auto deadline = std::chrono::steady_clock::now() + 2s;
        while (!jobs.deferred && std::chrono::steady_clock::now() < deadline)
            std::this_thread::yield();
        disk.release[1].set_value();
        require(jobs.deferred == 1);
        try {
            ack.get();
            require(fail == -1);
        } catch (const Failed&) {
            require(fail == 1);
        }
        require(conflict.wait_for(0s) == std::future_status::timeout &&
                behind.wait_for(0s) == std::future_status::timeout);
        require(jobs.jobs.size() == 2 && jobs.overlapped == 2);
    }
    require(db.epoch() == generation + (fail == -1));
    require(db.unchanged("dirty") == (fail == -1));
    if (fail == -1) {
        disk.configure_cache(0);
        Engine reopened(disk, 100);
        require(reopened.get("dirty", 10)->value == "new");
        require(!reopened.get("removed", 0) && !reopened.get("ttl", 0));
    }
    close(wake[0]);
    close(wake[1]);
}
} // namespace

int main() {
    std::string alias;
    for (int i = 0; i < 100000; ++i) {
        auto key = std::to_string(i);
        if ((hash_key(key) & 4095) == (hash_key("dirty") & 4095)) {
            alias = key;
            break;
        }
    }
    require(!alias.empty());
    for (bool cached : {false, true}) {
        exercise(-1, cached, {"GET", alias});
        for (int failure : {-1, 0, 1, 2})
            exercise(failure, cached, {"GET", "dirty"});
        for (Args request : std::vector<Args>{{"GET", "removed"},
                                              {"GET", "wide"},
                                              {"GET", "ttl"},
                                              {"SET", "other", "next"},
                                              {"MGET", "other"}})
            exercise(-1, cached, request);
    }
}
