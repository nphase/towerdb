// SPDX-License-Identifier: BUSL-1.1
#include "histogram.hpp"
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <random>
#include <thread>
#include <vector>

using namespace std::chrono;
using Clock = steady_clock;
struct Samples {
    tower::Histogram schedule, elapsed, roundtrip;
    void merge(const Samples& other) {
        schedule.merge(other.schedule);
        elapsed.merge(other.elapsed);
        roundtrip.merge(other.roundtrip);
    }
};
struct LateGets {
    uint64_t dispatch_only = 0, rtt_only = 0, both = 0, combined = 0;
    uint64_t dispatch_ns = 0, rtt_ns = 0;
    void add(uint64_t dispatch, uint64_t rtt) {
        constexpr uint64_t budget = 250000;
        if (dispatch + rtt < budget)
            return;
        dispatch_ns += dispatch;
        rtt_ns += rtt;
        if (dispatch >= budget && rtt >= budget)
            ++both;
        else if (dispatch >= budget)
            ++dispatch_only;
        else if (rtt >= budget)
            ++rtt_only;
        else
            ++combined;
    }
    void merge(const LateGets& other) {
        dispatch_only += other.dispatch_only;
        rtt_only += other.rtt_only;
        both += other.both;
        combined += other.combined;
        dispatch_ns += other.dispatch_ns;
        rtt_ns += other.rtt_ns;
    }
};
struct Pair {
    LateGets late;
    Samples gets, puts;
    uint64_t in_window = 0;
    Clock::time_point last{};
};
struct Connection {
    int fd;
    Connection(int port) {
        fd = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(port);
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        int one = 1;
        timeval limit{5, 0};
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit));
        if (connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)))
            throw std::runtime_error("connect");
    }
    ~Connection() { close(fd); }
    void request(const std::string& data, const std::string& expected) {
        char buf[8192 + 64];
        if (expected.size() > sizeof(buf))
            throw std::length_error("reply too large");
        size_t pos = 0;
        while (pos < data.size()) {
            auto n = send(fd, data.data() + pos, data.size() - pos, 0);
            if (n <= 0)
                throw std::runtime_error("send");
            pos += n;
        }
        pos = 0;
        while (pos < expected.size()) {
            auto n = recv(fd, buf + pos, expected.size() - pos, 0);
            if (n <= 0 ||
                std::string_view(buf + pos, n) != std::string_view(expected).substr(pos, n))
                throw std::runtime_error("mismatch, error or timeout");
            pos += n;
        }
    }
};
static std::string bulk(const std::string& s) {
    return "$" + std::to_string(s.size()) + "\r\n" + s + "\r\n";
}
static auto ns(Clock::duration d) {
    return duration_cast<nanoseconds>(d).count();
}
int main(int argc, char** argv) {
    if (argc < 5 || (argc > 7 && argc != 9)) {
        std::cerr
            << "latency PORT CLIENTS RATE SECONDS [KEYS [VALUE_BYTES [HOT_KEYS HOT_PERCENT]]]\n";
        return 2;
    }
    int port = std::stoi(argv[1]), clients = std::stoi(argv[2]), rate = std::stoi(argv[3]),
        seconds = std::stoi(argv[4]);
    const auto keys = argc > 5 ? std::stoll(argv[5]) : 1000;
    const auto bytes = argc > 6 ? std::stoi(argv[6]) : 128;
    const auto hot_keys = argc == 9 ? std::stoll(argv[7]) : 0;
    const auto hot_pct = argc == 9 ? std::stoi(argv[8]) : 0;
    if (argc == 9 && (hot_keys < 1 || hot_keys >= keys || hot_pct < 1 || hot_pct > 99))
        return 2;
    if (keys < 1 || keys > 100000000000LL || bytes < 0 || bytes > 8192 || port < 1 ||
        port > 65535 || clients < 1 || clients > 64 || rate < 1 || rate > 10000000 || seconds < 1 ||
        seconds > 604800)
        return 2;
    std::cout << "keys=" << keys << " value_bytes=" << bytes << " clients=" << clients
              << " rate=" << rate << " seconds=" << seconds;
    if (hot_keys)
        std::cout << " hot_keys=" << hot_keys << " hot_percent=" << hot_pct;
    std::cout << std::endl;
    const std::string get = "*2\r\n$3\r\nGET\r\n", set = "*3\r\n$3\r\nSET\r\n", ok = "+OK\r\n";
    const auto key = [](int64_t id) { return bulk("bench:" + std::to_string(id)); };
    const auto value = [bytes](uint64_t id) {
        std::string payload(bytes, 'x');
        for (size_t j = 0; j < std::min(payload.size(), sizeof(id)); ++j)
            payload[j] = static_cast<char>(id >> (8 * j));
        return bulk(payload);
    };
    Connection preload(port);
    for (int64_t i = 0; i < keys; ++i)
        preload.request(set + key(i) + value(i), ok);
    std::vector<Pair> stats(clients);
    std::vector<Samples> hot(hot_keys ? clients : 0), cold(hot_keys ? clients : 0);
    std::vector<std::jthread> pool;
    auto start = Clock::now() + milliseconds(300);
    const auto deadline = start + std::chrono::seconds(seconds);
    for (int i = 0; i < clients; ++i)
        pool.emplace_back([&, i] {
            Connection c(port);
            // Keep the 85/15 operation stream identical to the uniform workload.
            std::mt19937 rng(42 + i), cohort(1042 + i);
            for (int64_t j = i; j < int64_t(rate) * seconds; j += clients) {
                auto target = start + nanoseconds((j / rate) * 1000000000LL +
                                                  (j % rate) * 1000000000LL / rate);
                uint64_t k = rng();
                if (keys > UINT32_MAX)
                    k = (k << 32) | rng();
                bool popular = hot_keys && int(cohort() % 100) < hot_pct;
                if (popular)
                    k %= hot_keys;
                else
                    k = hot_keys + k % (keys - hot_keys);
                bool read = rng() % 100 < 85;
                auto data = value(k);
                auto command = read ? get + key(k) : set + key(k) + data;
                std::this_thread::sleep_until(target - microseconds(60));
                while (Clock::now() < target) {
                }
                auto sent = Clock::now();
                c.request(command, read ? data : ok);
                auto finish = Clock::now();
                stats[i].last = finish;
                stats[i].in_window += finish <= deadline;
                auto record = [&](Samples& m) {
                    m.schedule.add(ns(sent - target));
                    m.elapsed.add(ns(finish - target));
                    m.roundtrip.add(ns(finish - sent));
                };
                record(read ? stats[i].gets : stats[i].puts);
                if (hot_keys && read) {
                    record(popular ? hot[i] : cold[i]);
                    stats[i].late.add(ns(sent - target), ns(finish - sent));
                }
            }
        });
    pool.clear();
    auto all = std::make_unique<Pair>();
    for (auto& p : stats) {
        all->last = std::max(all->last, p.last);
        all->in_window += p.in_window;
        all->late.merge(p.late);
        all->gets.merge(p.gets);
        all->puts.merge(p.puts);
    }
    // Report backlog at the scheduled end, excluding thread teardown.
    auto completed = all->gets.elapsed.count + all->puts.elapsed.count;
    auto drain = ns(std::max(deadline, all->last) - deadline);
    std::cout << "LOAD completed=" << completed << " in_window=" << all->in_window
              << " drain_ns=" << drain << std::endl;
    auto report = [](const char* name, const Samples* s) {
        auto& e = s->elapsed;
        std::cout << name << " samples=" << e.count
                  << " dispatch_p99_ns=" << s->schedule.percentile(9900)
                  << " rtt_p99_ns=" << s->roundtrip.percentile(9900)
                  << " p50_ns=" << e.percentile(5000) << " p99_ns=" << e.percentile(9900)
                  << " p999_ns=" << e.percentile(9990) << " p9999_ns=" << e.percentile(9999)
                  << " max_ns=" << e.maximum << std::endl;
        std::cout << name << "_SUM" << " dispatch_ns=" << s->schedule.sum
                  << " rtt_ns=" << s->roundtrip.sum << " elapsed_ns=" << e.sum << std::endl;
    };
    report("GET", &all->gets);
    report("SET", &all->puts);
    if (hot_keys) {
        const auto& m = all->late;
        std::cout << "GET_LATE dispatch_only=" << m.dispatch_only << " rtt_only=" << m.rtt_only
                  << " both=" << m.both << " combined=" << m.combined
                  << " dispatch_ns=" << m.dispatch_ns << " rtt_ns=" << m.rtt_ns << std::endl;
        for (auto* group : {&hot, &cold}) {
            auto totals = std::make_unique<Samples>();
            for (auto& sample : *group)
                totals->merge(sample);
            report(group == &hot ? "GET_HOT" : "GET_COLD", totals.get());
        }
    }
}
