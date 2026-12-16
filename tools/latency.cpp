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
struct Pair {
    Samples gets, puts;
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
        char buf[256];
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
    if (argc != 5) {
        std::cerr << "latency PORT CLIENTS RATE SECONDS\n";
        return 2;
    }
    int port = std::stoi(argv[1]), clients = std::stoi(argv[2]), rate = std::stoi(argv[3]),
        seconds = std::stoi(argv[4]);
    if (port < 1 || port > 65535 || clients < 1 || clients > 64 || rate < 1 || rate > 10000000 ||
        seconds < 1 || seconds > 604800)
        return 2;
    std::vector<std::string> get, set;
    std::string data = bulk(std::string(128, 'x')), ok = "+OK\r\n";
    Connection preload(port);
    for (int i = 0; i < 1000; ++i) {
        auto key = bulk("bench:" + std::to_string(i));
        get.push_back("*2\r\n$3\r\nGET\r\n" + key);
        set.push_back("*3\r\n$3\r\nSET\r\n" + key + data);
        preload.request(set.back(), ok);
    }
    std::vector<Pair> stats(clients);
    std::vector<std::jthread> pool;
    auto start = Clock::now() + milliseconds(300);
    for (int i = 0; i < clients; ++i)
        pool.emplace_back([&, i] {
            Connection c(port);
            std::mt19937 rng(42 + i);
            for (int64_t j = i; j < int64_t(rate) * seconds; j += clients) {
                auto target = start + nanoseconds((j / rate) * 1000000000LL +
                                                  (j % rate) * 1000000000LL / rate);
                auto k = rng() % get.size();
                bool read = rng() % 100 < 85;
                std::this_thread::sleep_until(target - microseconds(60));
                while (Clock::now() < target) {
                }
                auto sent = Clock::now();
                c.request(read ? get[k] : set[k], read ? data : ok);
                auto finish = Clock::now();
                auto& m = read ? stats[i].gets : stats[i].puts;
                m.schedule.add(ns(sent - target));
                m.elapsed.add(ns(finish - target));
                m.roundtrip.add(ns(finish - sent));
            }
        });
    pool.clear();
    auto all = std::make_unique<Pair>();
    for (auto& p : stats) {
        all->gets.merge(p.gets);
        all->puts.merge(p.puts);
    }
    for (auto* s : {&all->gets, &all->puts}) {
        auto& e = s->elapsed;
        std::cout << (s == &all->gets ? "GET" : "SET") << " samples=" << e.count
                  << " dispatch_p99_ns=" << s->schedule.percentile(9900)
                  << " rtt_p99_ns=" << s->roundtrip.percentile(9900)
                  << " p50_ns=" << e.percentile(5000) << " p99_ns=" << e.percentile(9900)
                  << " p999_ns=" << e.percentile(9990) << " p9999_ns=" << e.percentile(9999)
                  << " max_ns=" << e.maximum << std::endl;
    }
}
