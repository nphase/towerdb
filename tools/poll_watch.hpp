// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include <chrono>
#include <cstdint>
#include <future>
#include <ostream>
#include <stdexcept>
#include <thread>
#include <vector>
#ifdef __linux__
#include <sched.h>
#endif

namespace bench {
// Per-thread progress on the client's steady clock. The observer never
// touches a socket, a sample queue or a polling worker's state.
class PollWatch {
    using Clock = std::chrono::steady_clock;
    using Time = Clock::time_point;
    static constexpr int64_t threshold = 5000000;
    static constexpr size_t limit = 16384;
    static int64_t ns(Clock::duration d) {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(d).count();
    }

  public:
    struct alignas(128) Progress {
        struct Gap {
            Time begin, end;
        };
        std::vector<Gap> gaps;
        Time first{}, previous{};
        uint64_t visits = 0;
        bool overflow = false;
        Progress() { gaps.reserve(limit); }
        void sample(Time now) {
            if (!visits)
                first = now;
            else if (ns(now - previous) >= threshold) {
                if (gaps.size() < limit)
                    gaps.push_back({previous, now});
                else
                    overflow = true;
            }
            previous = now;
            ++visits;
        }
    };
    std::vector<Progress> workers;

  private:
    struct Exchange {
        int64_t slot, ready, sent, finish;
        uint64_t followers = 0, late_gets = 0, wait_ns = 0;
    };
    std::vector<Exchange> slow;
    std::vector<size_t> head;
    Progress observer;
    Time origin;
    int64_t phase_ns = 0;
    std::jthread thread;

  public:
    static void validate(int count, int cpu, int reporter = -1) {
#ifdef __linux__
        cpu_set_t allowed;
        if (cpu < 0 || cpu >= CPU_SETSIZE || sched_getaffinity(0, sizeof(allowed), &allowed) ||
            !CPU_ISSET(cpu, &allowed) || CPU_COUNT(&allowed) < count + 1)
            throw std::invalid_argument("watch needs a spare allowed CPU");
        if (reporter != -1 && (reporter < 0 || reporter >= CPU_SETSIZE || reporter == cpu ||
                               !CPU_ISSET(reporter, &allowed) || CPU_COUNT(&allowed) < count + 2))
            throw std::invalid_argument("reporter needs a distinct spare allowed CPU");
#else
        (void)count;
        (void)cpu;
        (void)reporter;
        throw std::invalid_argument("watch requires Linux CPU affinity");
#endif
    }

    PollWatch(int count, int lanes, int cpu, Time start, int reporter)
        : workers(count), head(lanes), origin(start) {
        validate(count, cpu, reporter);
#ifdef __linux__
        cpu_set_t allowed;
        if (sched_getaffinity(0, sizeof(allowed), &allowed))
            throw std::runtime_error("cannot get observer CPU mask");
        slow.reserve(limit);
        std::promise<bool> pinned;
        auto ready = pinned.get_future();
        thread = std::jthread([this, cpu, pinned = std::move(pinned)](std::stop_token stop) mutable {
            cpu_set_t only;
            CPU_ZERO(&only);
            CPU_SET(cpu, &only);
            const bool ok = sched_setaffinity(0, sizeof(only), &only) == 0;
            pinned.set_value(ok);
            if (!ok)
                return;
            using namespace std::chrono;
            const auto steady = Clock::now();
            const auto wall = duration_cast<nanoseconds>(system_clock::now().time_since_epoch()).count();
            // Phase only, for comparing periodic pauses on this client.
            phase_ns = (wall + ns(origin - steady)) % 60000000000LL;
            while (!stop.stop_requested())
                observer.sample(Clock::now());
        });
        // The socket workers inherit this mask when the caller starts them.
        CPU_CLR(cpu, &allowed);
        if (reporter >= 0)
            CPU_CLR(reporter, &allowed);
        if (!ready.get() || sched_setaffinity(0, sizeof(allowed), &allowed))
            throw std::runtime_error("cannot isolate observer CPU");
#endif
    }

    static std::vector<int> worker_cpus(int workers) {
#ifdef __linux__
        cpu_set_t mask;
        if (sched_getaffinity(0, sizeof(mask), &mask) || CPU_COUNT(&mask) != workers + 1)
            throw std::invalid_argument("need one CPU per poller and one for reporting and preparation");
        std::vector<int> cpus;
        for (int i = 0; i < CPU_SETSIZE; ++i)
            if (CPU_ISSET(i, &mask))
                cpus.push_back(i);
        return cpus;
#else
        (void)workers;
        throw std::invalid_argument("pinning requires Linux CPU affinity");
#endif
    }

    static void verify_cpu(int cpu) {
#ifdef __linux__
        cpu_set_t mask;
        if (sched_getaffinity(0, sizeof(mask), &mask) || CPU_COUNT(&mask) != 1 ||
            !CPU_ISSET(cpu, &mask) || sched_getcpu() != cpu)
            throw std::runtime_error("unexpected benchmark CPU");
#else
        (void)cpu;
        throw std::invalid_argument("pinning requires Linux CPU affinity");
#endif
    }

    static void pin_thread(int cpu) {
#ifdef __linux__
        cpu_set_t only;
        CPU_ZERO(&only);
        CPU_SET(cpu, &only);
        if (sched_setaffinity(0, sizeof(only), &only))
            throw std::runtime_error("cannot pin benchmark thread");
        verify_cpu(cpu);
#else
        (void)cpu;
        throw std::invalid_argument("pinning requires Linux CPU affinity");
#endif
    }

    // One writer, the reporter. Exclude time spent behind a prior reply
    // so one long queue does not generate an event for every follower.
    void exchange(int64_t slot, bool get, int64_t due, int64_t ready, int64_t sent, int64_t finish) {
        auto& current = head[slot % head.size()];
        if (ready == due)
            current = 0;
        // A new slow exchange can itself wait on an earlier one. Assign
        // that wait to its predecessor before starting a new chain.
        if (current) {
            auto& e = slow[current - 1];
            ++e.followers;
            if (get && finish - due >= 250000) {
                ++e.late_gets;
                e.wait_ns += ready - due;
            }
        }
        if (finish - ready >= threshold) {
            if (slow.size() == limit)
                throw std::runtime_error("too many slow exchanges for watch");
            slow.push_back({slot, ready, sent, finish});
            current = slow.size();
        }
    }

    // Stop at worker join even when exchanges are replayed afterwards.
    void stop() {
        thread.request_stop();
        thread.join();
        for (const auto& p : workers)
            if (p.overflow || !p.visits)
                throw std::runtime_error("incomplete worker watch");
        if (observer.overflow || !observer.visits)
            throw std::runtime_error("incomplete observer watch");
    }

    void report(std::ostream& out) const {
        auto progress = [&](const Progress& p) {
            out << "{\"visits\":" << p.visits << ",\"first\":" << ns(p.first - origin)
                << ",\"last\":" << ns(p.previous - origin) << ",\"gaps\":[";
            for (const auto& g : p.gaps)
                out << (&g == p.gaps.data() ? "[" : ",[") << ns(g.begin - origin)
                    << ',' << ns(g.end - origin) << ']';
            out << "]}";
        };
        out << "WATCH {\"threshold_ns\":" << threshold << ",\"phase_ns\":" << phase_ns
            << ",\"observer\":";
        progress(observer);
        out << ",\"workers\":[";
        for (const auto& p : workers) {
            if (&p != workers.data())
                out << ',';
            progress(p);
        }
        out << "],\"exchanges\":[";
        for (const auto& s : slow)
            out << (&s == slow.data() ? "[" : ",[") << s.slot << ',' << s.ready
                << ',' << s.sent << ',' << s.finish << ',' << s.followers << ','
                << s.late_gets << ',' << s.wait_ns << ']';
        out << "]}\n";
    }
};
} // namespace bench
