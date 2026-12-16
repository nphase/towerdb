// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "resp.hpp"
#include "read_profile.hpp"
#include <chrono>
#include <condition_variable>
#include <deque>
#include <thread>
#include <unistd.h>

namespace tower {
struct Job {
    Args args;
    bool resp3;
    std::promise<std::string> result;
    std::shared_ptr<ReadTrace> trace;

    std::string run(Engine& db, uint64_t now) {
        if (!trace)
            return execute(db, args, now, resp3);
        trace->started = ReadTrace::Clock::now();
        auto before = db.read_ns();
        auto reply = execute(db, args, now, resp3);
        trace->storage_ns = db.read_ns() - before;
        trace->executed = ReadTrace::Clock::now();
        return reply;
    }
    void complete(std::string reply) {
        if (trace)
            trace->published = ReadTrace::Clock::now();
        result.set_value(std::move(reply));
    }
};
struct JobQueue {
    std::mutex mutex;
    std::condition_variable cv;
    std::deque<Job> jobs;
    std::atomic<bool> waiting{false};
    std::atomic<uint64_t> overlapped{0}, deferred{0};

    std::future<std::string> submit(Args args, bool resp3, std::shared_ptr<ReadTrace> trace = {}) {
        std::lock_guard lock(mutex);
        if (jobs.size() >= 256)
            return {};
        jobs.push_back({std::move(args), resp3, {}, std::move(trace)});
        waiting.store(true, std::memory_order_relaxed);
        cv.notify_one();
        return jobs.back().result.get_future();
    }
};

// The helper owns only a duplicate file descriptor, its own aligned buffer
// and a sealed descriptor. All index, cache and job access stays on the owner.
class OverlapPublisher final : public CommitPublisher {
    Engine& db;
    JobQueue& queue;
    std::unique_ptr<Device> writer;
    int wake;
    std::condition_variable request;
    uint64_t slot = 0;
    std::string page_data;
    bool pending = false, stopping = false;
    std::exception_ptr failure;
    std::jthread thread;

    void run() {
        std::unique_lock lock(queue.mutex);
        for (;;) {
            request.wait(lock, [&] { return pending || stopping; });
            if (!pending)
                return;
            lock.unlock();
            std::exception_ptr error;
            try {
                writer->publish(slot, std::move(page_data));
            } catch (...) {
                error = std::current_exception();
            }
            lock.lock();
            failure = error;
            pending = false;
            queue.cv.notify_one();
        }
    }

  public:
    OverlapPublisher(Engine& engine, JobQueue& jobs, Device& device, int wake_fd)
        : db(engine), queue(jobs), writer(device.publisher()), wake(wake_fd) {
        if (!writer)
            throw std::invalid_argument("read overlap requires a separate publisher");
        db.track_mutations();
        thread = std::jthread([this] { run(); });
    }
    ~OverlapPublisher() override {
        std::lock_guard lock(queue.mutex);
        stopping = true;
        request.notify_one();
    }
    void publish(uint64_t target, std::string data) override {
        std::unique_lock lock(queue.mutex);
        slot = target;
        page_data = std::move(data);
        pending = true;
        request.notify_one();
        while (pending) {
            queue.cv.wait(lock, [&] { return !pending || !queue.jobs.empty(); });
            if (!pending)
                break;
            auto& args = queue.jobs.front().args;
            // Do not jump the queue or expose an uncommitted key, including
            // deletions, TTL changes and members of a multi-key batch.
            if (args.size() != 2 || args[1].size() > 256 || upper(args[0]) != "GET" ||
                !db.unchanged(args[1])) {
                ++queue.deferred;
                queue.cv.wait(lock, [&] { return !pending; });
                break;
            }
            auto job = std::move(queue.jobs.front());
            queue.jobs.pop_front();
            queue.waiting.store(!queue.jobs.empty(), std::memory_order_relaxed);
            lock.unlock();
            using namespace std::chrono;
            auto now = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
            auto reply = job.run(db, now);
            lock.lock();
            if (failure)
                std::rethrow_exception(failure);
            job.complete(std::move(reply));
            ++queue.overlapped;
            char byte = 0;
            (void)!write(wake, &byte, 1);
        }
        if (failure)
            std::rethrow_exception(failure);
    }
};
} // namespace tower
