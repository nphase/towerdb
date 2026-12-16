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
    if (argc < 5 || argc > 7) {
        std::cerr << "latency PORT CLIENTS RATE SECONDS [KEYS [VALUE_BYTES]]\n";
        return 2;
    }
    int port = std::stoi(argv[1]), clients = std::stoi(argv[2]), rate = std::stoi(argv[3]),
        seconds = std::stoi(argv[4]);
    const auto keys = argc > 5 ? std::stoll(argv[5]) : 1000;
    const auto bytes = argc > 6 ? std::stoi(argv[6]) : 128;
    if (keys < 1 || keys > 100000000000LL || bytes < 0 || bytes > 8192 || port < 1 ||
        port > 65535 || clients < 1 || clients > 64 || rate < 1 || rate > 10000000 || seconds < 1 ||
        seconds > 604800)
        return 2;
    std::cout << "keys=" << keys << " value_bytes=" << bytes << " clients=" << clients
              << " rate=" << rate << " seconds=" << seconds << std::endl;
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
    std::vector<std::jthread> pool;
    auto start = Clock::now() + milliseconds(300);
    for (int i = 0; i < clients; ++i)
        pool.emplace_back([&, i] {
            Connection c(port);
            std::mt19937 rng(42 + i);
            for (int64_t j = i; j < int64_t(rate) * seconds; j += clients) {
                auto target = start + nanoseconds((j / rate) * 1000000000LL +
                                                  (j % rate) * 1000000000LL / rate);
                uint64_t k = rng();
                if (keys > UINT32_MAX)
                    k = (k << 32) | rng();
                k %= keys;
                bool read = rng() % 100 < 85;
                auto data = value(k);
                auto command = read ? get + key(k) : set + key(k) + data;
                std::this_thread::sleep_until(target - microseconds(60));
                while (Clock::now() < target) {
                }
                auto sent = Clock::now();
                c.request(command, read ? data : ok);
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
        std::cout << (s == &all->gets ? "GET_SUM" : "SET_SUM") << " dispatch_ns=" << s->schedule.sum
                  << " rtt_ns=" << s->roundtrip.sum << " elapsed_ns=" << e.sum << std::endl;
    }
}
