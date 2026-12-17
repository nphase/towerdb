// SPDX-License-Identifier: BUSL-1.1
#include "histogram.hpp"
#include "request_trace.hpp"
#include "latency_connection.hpp"
#include <csignal>
#include <cstdlib>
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
    uint64_t in_window = 0, refused_in_window = 0;
    Clock::time_point last{};
    uint64_t after_get = 0, after_set = 0, blocked_ns = 0, other_ns = 0;
};
static std::string bulk(const std::string& s) {
    return "$" + std::to_string(s.size()) + "\r\n" + s + "\r\n";
}
static auto ns(Clock::duration d) {
    return duration_cast<nanoseconds>(d).count();
}
int main(int argc, char** argv) try {
    std::signal(SIGPIPE, SIG_IGN);
    const bool owners = argc > 1 && std::string_view(argv[1]) == "--trace-owners";
    const bool client_only = argc > 1 && std::string_view(argv[1]) == "--trace-client";
    const bool trace_capacity = argc > 1 && std::string_view(argv[1]) == "--trace-capacity";
    const bool loopback = owners || client_only || trace_capacity ||
                          (argc > 1 && std::string_view(argv[1]) == "--trace-loopback");
    bool trace = loopback || (argc > 1 && std::string_view(argv[1]) == "--trace-requests");
    if (trace) {
        --argc;
        ++argv;
    }
    int pause_us = 0;
    if (argc > 2 && std::string_view(argv[1]) == "--pause-us") {
        size_t used = 0;
        pause_us = std::stoi(argv[2], &used);
        if (!loopback || argv[2][used] || pause_us < 1 || pause_us > 1000000)
            return 2;
        argc -= 2;
        argv += 2;
    }
    bool probe = argc > 2 && std::string_view(argv[1]) == "--probe";
    bool ping = probe && std::string_view(argv[2]) == "ping";
    if (probe) {
        if (trace || (!ping && std::string_view(argv[2]) != "get"))
            return 2;
        argc -= 2;
        argv += 2;
    }
    bool capacity = trace_capacity;
    if (argc > 1 && std::string_view(argv[1]) == "--capacity") {
        capacity = true;
        if (trace || probe)
            return 2;
        --argc;
        ++argv;
    }
    int spin_us = 60;
    if (argc > 2 && std::string_view(argv[1]) == "--spin-us") {
        size_t used = 0;
        spin_us = std::stoi(argv[2], &used);
        if (argv[2][used] || spin_us < 0 || spin_us > 10000)
            return 2;
        argc -= 2;
        argv += 2;
    }
    const auto flag = argc > 1 ? std::string_view(argv[1]) : std::string_view{};
    bool tls = flag == "--tls", auth = tls || flag == "--auth";
    auto options = argv;
    int skip = tls ? 5 : auth ? 1 : 0;
    if (argc <= skip)
        return 2;
    argc -= skip;
    argv += skip;
    if (argc < 5 || (argc > 7 && argc != 9)) {
        std::cerr
            << "latency [--trace-requests | --trace-loopback | --trace-owners | --trace-client | "
               "--probe get|ping | --capacity | --trace-capacity] [--pause-us N] [--spin-us N] "
               "[--auth | --tls HOST CA CERT KEY] "
               "PORT CLIENTS RATE SECONDS [KEYS [VALUE_BYTES [HOT_KEYS HOT_PERCENT]]]\n";
        return 2;
    }
    int port = std::stoi(argv[1]), clients = std::stoi(argv[2]), rate = std::stoi(argv[3]),
        seconds = std::stoi(argv[4]);
    const auto keys = argc > 5 ? std::stoll(argv[5]) : 1000;
    const auto bytes = argc > 6 ? std::stoi(argv[6]) : 128;
    const auto hot_keys = argc == 9 ? std::stoll(argv[7]) : 0;
    const auto hot_pct = argc == 9 ? std::stoi(argv[8]) : 0;
    if (capacity && bytes != 8192)
        return 2;
    if (probe && (argc == 9 || (ping && argc != 5)))
        return 2;
    if (argc == 9 && (hot_keys < 1 || hot_keys >= keys || hot_pct < 1 || hot_pct > 99))
        return 2;
    if (keys < 1 || keys > 100000000000LL || bytes < 0 || bytes > 8192 || port < 1 ||
        port > 65535 || clients < 1 || clients > 64 || rate < 1 || rate > 10000000 || seconds < 1 ||
        seconds > 604800)
        return 2;
    auto operations = int64_t(rate) * seconds;
    const auto limit = owners || client_only || trace_capacity
                           ? tower::RequestTrace::group_limit
                           : tower::RequestTrace::limit;
    // Pause just lane one at its first scheduled arrival at or after halfway.
    const auto pause_slot = ((operations + 2 * clients - 1) / (2 * clients)) * clients;
    if (pause_us && pause_slot + clients >= operations)
        return 2;
    int64_t pause_begin = 0, pause_end = 0;
    if (trace && operations > int64_t(limit))
        throw std::invalid_argument("trace limited to " + std::to_string(limit) + " timed operations");
    struct Sample {
        int64_t scheduled, sent, finish;
        bool get, accepted;
    };
    std::vector<Sample> samples(trace ? operations : 0);
    if (probe)
        std::cout << (ping ? "ping_only=1 " : "get_only=1 ");
    std::cout << "keys=" << (ping ? 0 : keys) << " value_bytes=" << (ping ? 0 : bytes) << " clients=" << clients
              << " rate=" << rate << " seconds=" << seconds;
    if (capacity)
        std::cout << " capacity=1 key_bytes=256";
    if (spin_us != 60)
        std::cout << " spin_us=" << spin_us;
    if (hot_keys)
        std::cout << " hot_keys=" << hot_keys << " hot_percent=" << hot_pct;
    std::cout << std::endl;
    const std::string get = "*2\r\n$3\r\nGET\r\n", set = "*3\r\n$3\r\nSET\r\n", ok = "+OK\r\n";
    const auto key = [capacity](uint64_t id) {
        if (!capacity)
            return bulk("bench:" + std::to_string(id));
        std::string bytes(256, '\0');
        for (size_t j = 0; j < 8; ++j)
            bytes[j] = static_cast<char>(id >> (8 * j));
        for (size_t j = 8; j < bytes.size(); ++j)
            bytes[j] = static_cast<char>(j - 8);
        return bulk(bytes);
    };
    const auto value = [bytes](uint64_t id) {
        std::string payload(bytes, 'x');
        for (size_t j = 0; j < std::min(payload.size(), sizeof(id)); ++j)
            payload[j] = static_cast<char>(id >> (8 * j));
        return bulk(payload);
    };
    bench::Endpoint endpoint(port);
    if (tls)
        endpoint.tls(options[2], options[3], options[4], options[5]);
    if (loopback && endpoint.address.sin_addr.s_addr != htonl(INADDR_LOOPBACK))
        throw std::invalid_argument("--trace-loopback requires the local 127.0.0.1 fixture");
    if (auth) {
        auto password = std::getenv("TOWER_PASSWORD");
        if (!password || !*password)
            throw std::invalid_argument("set TOWER_PASSWORD for authenticated benchmarks");
        endpoint.auth = "*2\r\n$4\r\nAUTH\r\n" + bulk(password);
    }
    bench::Connection preload(endpoint);
    for (int64_t i = 0; !ping && i < keys; ++i)
        preload.request(set + key(i) + value(i), ok);
    std::vector<Pair> stats(clients);
    std::vector<Samples> refused(capacity ? clients : 0);
    std::vector<Samples> hot(hot_keys ? clients : 0), cold(hot_keys ? clients : 0);
    // Finish handshakes and AUTH before starting the arrival schedule.
    std::vector<std::unique_ptr<bench::Connection>> connections;
    for (int i = 0; i < clients; ++i) {
        connections.push_back(std::make_unique<bench::Connection>(endpoint));
        if (trace && !client_only)
            connections.back()->request("*2\r\n" + bulk("TOWER.TRACE") + bulk(std::to_string(i + 1)), ok);
    }
    std::atomic<bool> failed{false};
    std::string first_error;
    std::vector<std::jthread> pool;
    auto start = Clock::now() + milliseconds(300);
    const auto deadline = start + std::chrono::seconds(seconds);
    for (int i = 0; i < clients; ++i)
        pool.emplace_back([&, i] {
            auto& c = *connections[i];
            bool previous_read = false;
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
                bool read = rng() % 100 < 85 || probe;
                auto data = ping ? std::string("+PONG\r\n") : value(k);
                auto command = ping ? std::string("*1\r\n$4\r\nPING\r\n")
                                    : read ? get + key(k) : set + key(k) + data;
                std::this_thread::sleep_until(target - microseconds(spin_us));
                while (Clock::now() < target) {
                }
                if (pause_us && j == pause_slot) {
                    pause_begin = ns(Clock::now() - start);
                    std::this_thread::sleep_for(microseconds(pause_us));
                    pause_end = ns(Clock::now() - start);
                }
                auto sent = Clock::now();
                bool accepted;
                try {
                    accepted = c.request(command, read ? data : ok, capacity && !read);
                } catch (const std::exception& e) {
                    // One writer, read by main only after every jthread joins.
                    // Connection errors use fixed messages without wire bytes.
                    if (!failed.exchange(true))
                        first_error = "lane=" + std::to_string(i + 1) +
                                      " seq=" + std::to_string(j / clients) +
                                      (ping ? " PING " : read ? " GET " : " SET ") + e.what();
                    return;
                }
                auto finish = Clock::now();
                if (failed)
                    return;
                if (trace)
                    samples[j] = {ns(target - start), ns(sent - start), ns(finish - start), read, accepted};
                // At most one outstanding request per connection. Only the
                // previous verified reply can occupy this part of dispatch.
                if (read) {
                    auto ready = std::max(target, stats[i].last);
                    if (ready > target)
                        ++(previous_read ? stats[i].after_get : stats[i].after_set);
                    stats[i].blocked_ns += ns(ready - target);
                    stats[i].other_ns += ns(sent - ready);
                }
                previous_read = read;
                stats[i].last = finish;
                if (finish <= deadline)
                    ++(accepted ? stats[i].in_window : stats[i].refused_in_window);
                auto record = [&](Samples& m) {
                    m.schedule.add(ns(sent - target));
                    m.elapsed.add(ns(finish - target));
                    m.roundtrip.add(ns(finish - sent));
                };
                record(!accepted ? refused[i] : read ? stats[i].gets : stats[i].puts);
                if (hot_keys && read) {
                    record(popular ? hot[i] : cold[i]);
                    stats[i].late.add(ns(sent - target), ns(finish - sent));
                }
            }
        });
    pool.clear();
    if (failed)
        throw std::runtime_error("benchmark request failed, no results reported, " + first_error);
    // Only the isolated same-host experiment can relate these times to
    // the server's steady clock. Ordinary traces stay relative to start.
    if (loopback)
        std::cout << "LOOPBACK_START " << ns(start.time_since_epoch()) << '\n';
    if (pause_us)
        std::cout << "PAUSE " << pause_slot << ' ' << pause_us << ' ' << pause_begin << ' '
                  << pause_end << '\n';
    for (size_t j = 0; j < samples.size(); ++j) {
        auto& s = samples[j];
        std::cout << "CLIENT " << j % clients + 1 << ' ' << j / clients
                  << (s.get ? " GET" : s.accepted ? " SET" : " REFUSED")
                  << ' ' << s.scheduled << ' ' << s.sent << ' ' << s.finish << '\n';
    }
    auto all = std::make_unique<Pair>();
    for (auto& p : stats) {
        all->last = std::max(all->last, p.last);
        all->in_window += p.in_window;
        all->refused_in_window += p.refused_in_window;
        all->after_get += p.after_get;
        all->after_set += p.after_set;
        all->blocked_ns += p.blocked_ns;
        all->other_ns += p.other_ns;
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
    std::cout << "DISPATCH after_get=" << all->after_get << " after_set=" << all->after_set
              << " blocked_ns=" << all->blocked_ns << " other_ns=" << all->other_ns << std::endl;
    report(ping ? "PING" : "GET", &all->gets);
    if (!probe)
        report("SET", &all->puts);
    uint64_t rejections = 0;
    if (capacity) {
        auto errors = std::make_unique<Samples>();
        for (const auto& item : refused)
            errors->merge(item);
        rejections = errors->elapsed.count;
        std::cout << "CAPACITY offered=" << operations << " refused=" << rejections
                  << " refused_in_window=" << all->refused_in_window << std::endl;
        report("REFUSED", errors.get());
    }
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
    return rejections ? 3 : 0;
} catch (const std::exception& e) {
    std::cerr << "latency: " << e.what() << '\n';
    return 1;
}
