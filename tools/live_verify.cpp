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
#include <mutex>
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

// A slice addresses positions in the full scan, never a new population.
// In particular a churn receipt still uses the original permutation width.
struct Range {
    uint64_t begin, end;
    Range(bool ranged, uint64_t count)
        : begin(ranged ? number(0, count - 1) : 0), end(ranged ? number(begin + 1, count) : count) {}
};

struct Plan {
    uint64_t first = number(0, bench::live::limit - 1);
    uint64_t count = number(1, bench::live::limit - first);
    size_t owners = number(1, 64), workers = number(1, 64);
    uint64_t commands = number(0, 604800ULL * 10000000);
    bool expiry = number(0, commands != 0), cut = number(0, commands != 0);
    bool paired = number(0, 1);
    Range range;
    std::vector<uint64_t> prefix;
    std::set<uint64_t> pending;
    std::optional<Schedule> schedule;

    Plan(bool owner_lanes, bool ranged) : range(ranged, count) {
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

void config(bench::Connection& socket, const std::string& key, const std::string& value) {
    socket.request("*3\r\n$6\r\nCONFIG\r\n$3\r\nGET\r\n" + bulk(key),
                   "*2\r\n" + bulk(key) + bulk(value));
}

// A worker never reconnects. Check its own authenticated socket before
// consuming a block, even when a different connection checked the plan.
void check_start(bench::Connection& socket, const std::string& id) {
    if (!id.empty())
        config(socket, "tower-recovery-id", id);
}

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

std::vector<Counts> scan(const Plan& plan, const Values& values, const bench::Endpoint& endpoint,
                         const std::string& recovery_id) {
    std::atomic<bool> stop{false};
    std::vector<std::future<std::vector<Counts>>> jobs;
    for (size_t w = 0; w < plan.workers; ++w) {
        jobs.push_back(std::async(std::launch::async, [&, w] {
            try {
                bench::Connection socket(endpoint);
                check_start(socket, recovery_id);
                std::vector<Counts> counts(plan.owners);
                std::vector<bench::ValueBatch> batches(plan.owners, bench::ValueBatch(plan.paired));
                for (uint64_t n = plan.range.begin + w; n < plan.range.end && !stop.load(); n += plan.workers) {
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
// Stream only changed IDs, in increasing order. Workers claim disjoint
// blocks and carry at most one version per ID in the current block. Never
// build a dense version vector for the entire population.
struct SparsePlan {
    uint64_t keys = number(1, bench::live::limit);
    size_t owners = number(1, 64), workers = number(1, 64);
    Range range;
    uint64_t changed = number(0, range.end - range.begin);
    std::set<uint64_t> pending;

    explicit SparsePlan(bool ranged) : range(ranged, keys) {
        const auto n = number(0, std::min<uint64_t>(range.end - range.begin, 64 * 16));
        for (uint64_t i = 0; i < n; ++i)
            if (!pending.insert(number(range.begin, range.end - 1)).second)
                throw std::invalid_argument("duplicate pending ID");
    }
};

class SparseStream {
    const SparsePlan& plan;
    std::mutex lock;
    uint64_t next, remaining, lower;
    std::optional<uint64_t> id;
  public:
    explicit SparseStream(const SparsePlan& p)
        : plan(p), next(p.range.begin), remaining(p.changed), lower(p.range.begin) {}

    bool take(uint64_t& first, std::vector<uint64_t>& versions) {
        std::lock_guard guard(lock);
        if (next == plan.range.end)
            return false;
        first = next;
        next = std::min(next + 4096, plan.range.end);
        versions.assign(next - first, 0);
        while (remaining) {
            if (!id)
                id = number(lower, plan.range.end - 1);
            if (*id >= next)
                break;
            versions.at(*id - first) = number(1, 1ULL << 43);
            lower = *id + 1;
            id.reset();
            --remaining;
        }
        if (next == plan.range.end) {
            std::string extra;
            if (remaining || std::cin >> extra || !std::cin.eof())
                throw std::invalid_argument("unexpected sparse scan data");
        }
        return true;
    }
};

struct Coverage {
    uint64_t checked = 0, changed = 0, skipped = 0, batches = 0, ids = 0, versions = 0;

    void add(const Coverage& c) {
        checked += c.checked;
        changed += c.changed;
        skipped += c.skipped;
        batches += c.batches;
        ids += c.ids;
        versions += c.versions;
    }
};

void scan_sparse(const SparsePlan& plan, const bench::Endpoint& endpoint, const std::string& recovery_id) {
    SparseStream stream(plan);
    std::atomic<bool> stop{false};
    std::vector<std::future<std::vector<Coverage>>> jobs;
    for (size_t w = 0; w < plan.workers; ++w) {
        jobs.push_back(std::async(std::launch::async, [&] {
            try {
                bench::Connection socket(endpoint);
                check_start(socket, recovery_id);
                std::vector<Coverage> counts(plan.owners);
                std::vector<bench::ValueBatch> batches(plan.owners, bench::ValueBatch(true));
                std::vector<uint64_t> versions;
                std::string key(256, 0);
                for (size_t i = 8; i < key.size(); ++i)
                    key[i] = char(i - 8);
                uint64_t first;
                while (!stop.load() && stream.take(first, versions)) {
                    for (size_t i = 0; i < versions.size() && !stop.load(); ++i) {
                        const auto id = first + i;
                        const auto version = versions[i];
                        auto prefix = bench::live::little(id);
                        key.replace(0, 8, prefix);
                        const auto owner = tower::owner_for(key, plan.owners);
                        auto& c = counts[owner];
                        c.ids += id;
                        c.versions += version;
                        c.changed += version != 0;
                        if (plan.pending.contains(id)) {
                            ++c.skipped; // Python checks all candidates and socket ordering.
                            continue;
                        }
                        const auto bucket = (id % 128) ^ ((id / 128) % 128);
                        const size_t bytes = !bucket ? 8192 : bucket < 16 ? 512 : 128;
                        prefix += bench::live::little(version);
                        std::string value;
                        value.reserve(bytes);
                        for (size_t j = 0; j < bytes; j += 16)
                            value += prefix;
                        auto& batch = batches[owner];
                        if (batch.add(id, key, bulk(value)))
                            c.batches += batch.flush(socket);
                        ++c.checked;
                    }
                }
                for (size_t i = 0; i < batches.size() && !stop.load(); ++i)
                    counts[i].batches += batches[i].flush(socket);
                return counts;
            } catch (...) {
                stop.store(true);
                throw;
            }
        }));
    }
    std::vector<Coverage> total(plan.owners);
    for (auto& job : jobs) {
        auto part = job.get();
        for (size_t i = 0; i < part.size(); ++i)
            total[i].add(part[i]);
    }
    for (size_t i = 0; i < total.size(); ++i) {
        const auto& c = total[i];
        std::cout << i << ' ' << c.checked << ' ' << c.changed << ' ' << c.skipped << ' ' << c.batches
                  << ' ' << c.ids << ' ' << c.versions << '\n';
    }
}
} // namespace

int main(int argc, char** argv) try {
    std::signal(SIGPIPE, SIG_IGN);
    std::string recovery_id;
    if (argc >= 3 && std::string_view(argv[1]) == "--recovery-id") {
        recovery_id = argv[2];
        if (recovery_id.size() != 33 || recovery_id[0] != 'r' ||
            recovery_id.find_first_not_of("0123456789abcdef", 1) != std::string::npos)
            throw std::invalid_argument("invalid recovery id");
        argc -= 2;
        argv += 2;
    }
    const bool ranged = argc > 1 && std::string_view(argv[1]) == "--scan-range";
    if (ranged) {
        if (recovery_id.empty())
            throw std::invalid_argument("range verification requires a read-only server id");
        --argc;
        ++argv;
    }
    const bool owner_lanes = argc == 6 && std::string_view(argv[1]) == "--owner-lanes";
    const bool sparse = argc == 6 && std::string_view(argv[1]) == "--sparse";
    if (owner_lanes || sparse) {
        --argc;
        ++argv;
    }
    if (argc != 5)
        throw std::invalid_argument("use --native-verifier with live_capacity.py, live_churn.py or sparse_epochs.py");
    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);
    const auto port = number(1, 65535);
    std::optional<Plan> plan;
    std::optional<SparsePlan> sparse_plan;
    std::optional<Values> values;
    if (sparse) {
        sparse_plan.emplace(ranged);
    } else {
        plan.emplace(owner_lanes, ranged);
        std::string seed, extra;
        if (!(std::cin >> seed) || std::cin >> extra)
            throw std::invalid_argument("invalid scan input");
        values.emplace(seed);
    }
    auto password = std::getenv("TOWER_PASSWORD");
    if (!password || !*password)
        throw std::invalid_argument("set TOWER_PASSWORD");
    bench::Endpoint endpoint(static_cast<int>(port));
    endpoint.tls(argv[1], argv[2], argv[3], argv[4]);
    endpoint.auth = "*2\r\n$4\r\nAUTH\r\n" + bulk(password);
    {
        bench::Connection control(endpoint);
        check_start(control, recovery_id);
        config(control, "tower-shards", std::to_string(sparse ? sparse_plan->owners : plan->owners));
        config(control, "tower-durability", "durable");
    }
    if (sparse) {
        scan_sparse(*sparse_plan, endpoint, recovery_id);
        return 0;
    }
    auto total = scan(*plan, *values, endpoint, recovery_id);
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
