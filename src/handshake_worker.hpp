// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "native_tls.hpp"
#include <sys/eventfd.h>
#include <pthread.h>
#include <sched.h>
#include <unistd.h>
#include <cerrno>
#include <deque>
#include <mutex>
#include <thread>
#include <vector>

namespace tower {
// The socket owner reserves both slots before submission. A Job owns its
// descriptor and SSL object until the originating reactor collects it. No
// borrowed Client, inbox, or storage pointer crosses this boundary.
class HandshakeWorker {
  public:
    struct Job {
        int fd;
        size_t owner;
        std::unique_ptr<NativeTls> tls;
        bool ready = false;
        Job(int socket, size_t origin, std::unique_ptr<NativeTls> session)
            : fd(socket), owner(origin), tls(std::move(session)) {}
        ~Job() {
            if (fd >= 0)
                close(fd);
        }
    };

  private:
    using Entry = std::unique_ptr<Job>;
    // One event per job. A burst can never exceed the global client limit.
    // Never hold the queue lock over poll or OpenSSL work.
    struct Queue {
        std::mutex mutex;
        std::deque<Entry> jobs;
        int event = eventfd(0, EFD_SEMAPHORE | EFD_NONBLOCK | EFD_CLOEXEC);
        Queue() {
            if (event < 0)
                throw std::runtime_error("handshake eventfd");
        }
        ~Queue() { close(event); }
        void post(Entry job) {
            {
                std::lock_guard lock(mutex);
                jobs.push_back(std::move(job));
            }
            while (eventfd_write(event, 1))
                if (errno != EINTR)
                    throw std::runtime_error("handshake wakeup");
        }
        Entry pop() {
            eventfd_t n;
            while (eventfd_read(event, &n))
                if (errno != EINTR)
                    throw std::runtime_error("missing handshake notification");
            std::lock_guard lock(mutex);
            auto job = std::move(jobs.front());
            jobs.pop_front();
            return job;
        }
    };
    Queue incoming;
    std::vector<Queue> finished;
    std::atomic<uint64_t> submitted = 0, delivered = 0;
    int cpu;
    // Destroy first so queued sockets and TLS reservations outlive the poller.
    std::jthread thread;

    void run(std::stop_token stop) {
        std::vector<Entry> jobs;
        std::vector<pollfd> fds;
        while (!stop.stop_requested()) {
            fds.clear();
            fds.push_back({incoming.event, POLLIN, 0});
            for (auto& job : jobs) {
                bool unused = false;
                fds.push_back({job->fd, job->tls->events(POLLIN, unused), 0});
            }
            // Also service handshake deadlines on silent sockets and check
            // for shutdown even when no further submissions arrive.
            if (poll(fds.data(), fds.size(), 50) < 0) {
                if (errno == EINTR)
                    continue;
                throw std::runtime_error("handshake poll");
            }
            for (size_t i = jobs.size(); i-- && !stop.stop_requested();) {
                auto& job = jobs[i];
                auto events = fds[i + 1].revents;
                auto step = events & (POLLERR | POLLNVAL) ? NativeTls::Step::close
                                                          : job->tls->advance(events, false);
                if (step == NativeTls::Step::yield)
                    continue;
                job->ready = step == NativeTls::Step::proceed;
                auto origin = job->owner;
                finished[origin].post(std::move(job));
                if (i + 1 != jobs.size())
                    job = std::move(jobs.back());
                jobs.pop_back();
            }
            if (fds[0].revents & POLLIN)
                jobs.push_back(incoming.pop());
        }
    }

  public:
    HandshakeWorker(size_t owners, int id) : finished(owners), cpu(id) {
        cpu_set_t allowed, dedicated;
        if (sched_getaffinity(0, sizeof(allowed), &allowed) || !CPU_ISSET(cpu, &allowed) ||
            size_t(CPU_COUNT(&allowed)) <= owners)
            throw std::runtime_error("handshake CPU must be allowed in addition to reactor CPUs");
        CPU_ZERO(&dedicated);
        CPU_SET(cpu, &dedicated);
        CPU_CLR(cpu, &allowed);
        // Before opening storage or creating reactors. No jobs can arrive
        // before both affinity changes succeed.
        thread = std::jthread([this](std::stop_token stop) { run(stop); });
        if (pthread_setaffinity_np(thread.native_handle(), sizeof(dedicated), &dedicated) ||
            sched_setaffinity(0, sizeof(allowed), &allowed))
            throw std::runtime_error("handshake affinity");
    }
    void submit(int fd, size_t owner, std::unique_ptr<NativeTls> tls) {
        incoming.post(std::make_unique<Job>(fd, owner, std::move(tls)));
        submitted.fetch_add(1, std::memory_order_relaxed);
    }
    int event(size_t owner) const { return finished[owner].event; }
    Entry collect(size_t owner) {
        auto job = finished[owner].pop();
        if (job->ready)
            delivered.fetch_add(1, std::memory_order_relaxed);
        return job;
    }
    template <class Field> void report(Field field) const {
        field("mtls_handshake_cpu", cpu);
        field("mtls_submitted", submitted.load());
        field("mtls_handoffs", delivered.load());
    }
};
} // namespace tower
