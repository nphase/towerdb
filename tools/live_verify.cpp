// SPDX-License-Identifier: BUSL-1.1
// Read-only worker for native_scan.py. No per-key manifest or sample.
#include "latency_connection.hpp"
#include "live_schedule.hpp"
#include "value_batch.hpp"
#include "store.hpp"
#include <atomic>
#include <csignal>
#include <cstdlib>
#include <future>
#include <iostream>
#include <set>
#include <vector>

namespace {
using bench::live::Schedule;
using bench::live::Values;

uint64_t number(uint64_t low, uint64_t high) {
    std::string token;
    uint64_t value;
    if (!(std::cin >> token))
        throw std::invalid_argument("short scan plan");
    auto end = token.data() + token.size();
    auto [p, ec] = std::from_chars(token.data(), end, value);
    if (p != end || ec != std::errc{} || value < low || value > high)
        throw std::invalid_argument("invalid scan plan");
    return value;
}

struct Plan {
    uint64_t first = number(0, bench::live::limit - 1);
    uint64_t count = number(1, bench::live::limit - first);
    size_t owners = number(1, 64), workers = number(1, 64);
    uint64_t commands = number(0, 604800ULL * 10000000);
    bool expiry = number(0, commands != 0), cut = number(0, commands != 0);
    bool paired = number(0, 1);
    std::vector<uint64_t> prefix;
    std::set<uint64_t> pending;
    std::optional<Schedule> schedule;

    explicit Plan(bool owner_lanes) {
        const auto sockets = number(cut ? 20 : 0, commands ? std::min(count, uint64_t(500)) : 0);
        const auto unresolved = number(0, cut ? sockets : 0);
        if (commands % 20 || sockets % 20)
            throw std::invalid_argument("incomplete rounds or socket groups");
        if (owner_lanes && (!sockets || owners < 2 || sockets % (20 * owners)))
            throw std::invalid_argument("invalid owner lane count");
        if (commands)
            schedule.emplace(first, count, owner_lanes ? owners : 0);
        for (size_t i = 0; i < sockets; ++i)
            prefix.push_back(number(0, Schedule::prior(i % 20, commands / 20)));
        for (size_t i = 0; i < unresolved; ++i)
            if (!pending.insert(number(0, count - 1)).second)
                throw std::invalid_argument("duplicate unresolved key");
    }
};

using tower::bulk;

struct Counts {
    uint64_t keys = 0, sets = 0, changed = 0, expired = 0, within = 0, skipped = 0;
    void add(const Counts& c) {
        keys += c.keys;
        sets += c.sets;
        changed += c.changed;
        expired += c.expired;
        within += c.within;
        skipped += c.skipped;
    }
};

std::vector<Counts> scan(const Plan& plan, const Values& values, const bench::Endpoint& endpoint) {
    std::atomic<bool> stop{false};
    std::vector<std::future<std::vector<Counts>>> jobs;
    for (size_t w = 0; w < plan.workers; ++w) {
        jobs.push_back(std::async(std::launch::async, [&, w] {
            try {
                bench::Connection socket(endpoint);
                std::vector<Counts> counts(plan.owners);
                std::vector<bench::ValueBatch> batches(plan.owners, bench::ValueBatch(plan.paired));
                for (uint64_t n = w; n < plan.count && !stop.load(); n += plan.workers) {
                    const auto r = plan.schedule
                        ? plan.schedule->recovered(n, plan.commands, plan.prefix, plan.cut)
                        : Schedule::Recovered{n, 0, 0, 0};
                    auto id = plan.first + r.offset;
                    auto key = bench::live::little(id);
                    auto shard = tower::owner_for(key, plan.owners);
                    auto& c = counts[shard];
                    if (plan.pending.contains(r.offset)) {
                        ++c.skipped; // Python resolves both legal versions and their TTLs.
                        continue;
                    }
                    const bool expired = plan.expiry && r.version && bench::mixed::timed(r.version - 1);
                    auto& b = batches[shard];
                    auto encoded = expired ? "$-1\r\n" : bulk(values.payload(id, r.version));
                    if (b.add(id, key, encoded, expired))
                        b.flush(socket);
                    ++c.keys;
                    c.sets += r.visits;
                    c.changed += r.visits != 0;
                    c.expired += expired;
                    c.within += r.within;
                }
                for (auto& b : batches)
                    if (!stop.load())
                        b.flush(socket);
                return counts;
            } catch (...) {
                stop.store(true);
                throw;
            }
        }));
    }
    std::vector<Counts> total(plan.owners);
    for (auto& job : jobs) {
        auto part = job.get();
        for (size_t i = 0; i < part.size(); ++i)
            total[i].add(part[i]);
    }
    return total;
}
} // namespace

int main(int argc, char** argv) try {
    std::signal(SIGPIPE, SIG_IGN);
    const bool owner_lanes = argc == 6 && std::string_view(argv[1]) == "--owner-lanes";
    if (owner_lanes) {
        --argc;
        ++argv;
    }
    if (argc != 5)
        throw std::invalid_argument("use --native-verifier with live_capacity.py or live_churn.py");
    const auto port = number(1, 65535);
    Plan plan(owner_lanes);
    std::string seed, extra;
    if (!(std::cin >> seed) || std::cin >> extra)
        throw std::invalid_argument("invalid scan input");
    Values values(seed);
    auto password = std::getenv("TOWER_PASSWORD");
    if (!password || !*password)
        throw std::invalid_argument("set TOWER_PASSWORD");
    bench::Endpoint endpoint(static_cast<int>(port));
    endpoint.tls(argv[1], argv[2], argv[3], argv[4]);
    endpoint.auth = "*2\r\n$4\r\nAUTH\r\n" + bulk(password);
    {
        bench::Connection control(endpoint);
        auto config = [&](const std::string& key, const std::string& value) {
            control.request("*3\r\n$6\r\nCONFIG\r\n$3\r\nGET\r\n" + bulk(key),
                            "*2\r\n" + bulk(key) + bulk(value));
        };
        config("tower-shards", std::to_string(plan.owners));
        config("tower-durability", "durable");
    }
    auto total = scan(plan, values, endpoint);
    for (size_t i = 0; i < total.size(); ++i) {
        const auto& c = total[i];
        std::cout << i << ' ' << c.keys << ' ' << c.sets << ' ' << c.changed << ' ' << c.expired
                  << ' ' << c.within << ' ' << c.skipped << '\n';
    }
    return 0;
} catch (const std::exception& e) {
    std::cerr << "live_verify: " << e.what() << '\n';
    return 1;
}
