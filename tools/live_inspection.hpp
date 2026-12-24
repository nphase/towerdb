// SPDX-License-Identifier: BUSL-1.1
#pragma once
#include "inspection.hpp"
#include "offline_schedule.hpp"
#include <bit>
#include <chrono>
#include <istream>
#include <map>
#include <sstream>

namespace bench::live {
// A completed load, drained stream or sealed interruption from offline_live.py.
// Keep the witness seed on stdin. Never echo plan contents on error.
struct OfflinePlan {
    uint64_t first, count, commands, ttl_ms, as_of;
    std::optional<OfflineSchedule> schedule;
    std::optional<Values> values;
    std::vector<uint64_t> seen;
    struct Owner {
        uint64_t persistent = 0, retained = 0, absent = 0, replay_reads = 0, scan_reads = 0;
        uint64_t sets = 0, changed = 0;
    };
    std::vector<Owner> totals;
    std::vector<uint64_t> prefix;
    uint64_t acknowledged = 0;
    struct Attempt {
        uint64_t attempted, previous = 0;
        std::string_view physical{};
    };
    std::map<uint64_t, Attempt> pending;

    OfflinePlan(std::istream& in, size_t shards, size_t keys) : totals(shards) {
        auto next = [&](uint64_t high) {
            std::string field;
            uint64_t n;
            if (!(in >> field))
                throw std::invalid_argument("short offline plan");
            auto end = field.data()+field.size();
            auto [p, error] = std::from_chars(field.data(), end, n);
            if (error != std::errc{} || p != end || n > high)
                throw std::invalid_argument("invalid offline plan");
            return n;
        };
        first = next(limit - 1);
        count = next(limit - first);
        commands = next(604800ULL * 10000000);
        ttl_ms = next(commands ? 60000 : 0);
        std::string seed, extra;
        if (!count || count > shards*keys || commands % 20 || !(in >> seed))
            throw std::invalid_argument("invalid offline plan");
        values.emplace(seed);
        if (in >> extra) {
            if (extra != "CUT" || !commands)
                throw std::invalid_argument("invalid offline plan");
            auto routed = next(1), sockets = next(std::min(count, uint64_t(500)));
            acknowledged = next(commands);
            if (!acknowledged || !sockets || sockets % 20 || (routed && (shards < 2 || sockets % (20*shards))))
                throw std::invalid_argument("invalid interrupted schedule");
            schedule.emplace(first, count, routed ? shards : 0);
            for (size_t i = 0; i < sockets; ++i)
                prefix.push_back(next(Schedule::prior(i % 20, commands / 20)));
            for (auto n = next(sockets); n; --n) {
                auto off = next(count-1), version = next(commands);
                if (!schedule->next_write(off, version, prefix) || !pending.emplace(off, Attempt{version}).second)
                    throw std::invalid_argument("invalid pending SET");
            }
            if (in >> extra)
                throw std::invalid_argument("invalid offline plan");
        } else if (commands)
            schedule.emplace(first, count);
        seen.resize((count+63)/64);
        using namespace std::chrono;
        as_of = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    }

    bool timed(uint64_t v) const { return ttl_ms && v && mixed::timed(v-1); }

    void check_version(size_t owner, uint64_t off, const tower::Record* record) {
        const auto id = first + off;
        uint64_t v = 0;
        bool matched = false;
        if (!prefix.empty()) {
            auto confirmed = schedule->confirmed(off, prefix);
            v = confirmed.version;
            totals[owner].sets += confirmed.visits;
            totals[owner].changed += confirmed.visits != 0;
            if (auto it = pending.find(off); it != pending.end()) {
                auto& a = it->second;
                a.previous = v;
                if (!record) {
                    a.physical = "absent";
                    if (timed(a.attempted))
                        return;
                } else if (record->value == values->payload(id, a.attempted)) {
                    a.physical = "attempted";
                    v = a.attempted;
                    matched = true;
                } else
                    a.physical = "previous";
            }
        } else if (schedule)
            v = schedule->version(off, commands);
        if (!record) {
            if (!timed(v))
                throw std::runtime_error("missing offline value at ID " + std::to_string(id));
            return;
        }
        if (!matched && record->value != values->payload(id, v))
            throw std::runtime_error("wrong offline value at ID " + std::to_string(id));
        if (bool(record->expires) != timed(v) || record->expires > as_of)
            throw std::runtime_error("unexpected or unelapsed expiry at ID " + std::to_string(id));
    }

    void observe(size_t owner, const tower::Record& r) {
        if (r.key.size() != 8 || tower::owner_for(r.key, totals.size()) != owner)
            throw std::runtime_error("unexpected key or owner");
        uint64_t id = 0;
        for (unsigned i = 0; i < 8; ++i)
            id |= uint64_t(static_cast<unsigned char>(r.key[i])) << (8*i);
        if (id < first || id-first >= count)
            throw std::runtime_error("unexpected capacity ID");
        auto off = id-first, bit = uint64_t(1) << (off % 64);
        if (seen[off/64] & bit)
            throw std::runtime_error("duplicate capacity ID");
        seen[off/64] |= bit;
        check_version(owner, off, &r);
        if (r.expires)
            ++totals[owner].retained;
        else
            ++totals[owner].persistent;
    }

    template <class Service> void finish(Service& service) {
        // One bit per ID across all owners. Only a final timed SET may
        // be absent. Do not accept a matching aggregate key count alone.
        for (size_t i = 0; i < seen.size(); ++i) {
            if (!(i % 1024))
                service();
            for (auto holes = ~seen[i]; holes; holes &= holes-1) {
                auto off = 64*i + std::countr_zero(holes);
                if (off >= count)
                    break;
                auto owner = tower::owner_for(little(first+off), totals.size());
                check_version(owner, off, nullptr);
                ++totals[owner].absent;
            }
        }
        uint64_t sets = 0;
        for (const auto& row : totals)
            sets += row.sets;
        if (sets != acknowledged)
            throw std::runtime_error("wrong interrupted SET total");
    }
};

template <class Service>
std::string inspect_live(const std::vector<std::unique_ptr<tower::Device>>& owners, size_t keys,
                         tower::Engine::RingIndex index, OfflinePlan& plan, Service service, bool files) {
    std::vector<std::string> summaries;
    tower::inspect_images(owners, service, [&](const auto& images) {
        for (size_t i = 0; i < owners.size(); ++i) {
            tower::InspectionDevice view(*owners[i], service);
            tower::Engine db(view, keys, false, images[i].format,
                             tower::Engine::ReplayOwner{i, owners.size()}, index);
            auto& row = plan.totals.at(i);
            row.replay_reads = view.reads;
            db.visit_committed([&](const tower::Record& r) { plan.observe(i, r); });
            row.scan_reads = view.reads-row.replay_reads;
            if (row.scan_reads != images[i].pages + images[i].low_pages || view.writes || view.barriers)
                throw std::runtime_error("unexpected offline I/O");
            summaries.push_back(tower::commit_summary(images[i], db));
        }
        plan.finish(service);
    }, "offline live verification", files);
    std::ostringstream out;
    for (size_t i = 0; i < owners.size(); ++i) {
        const auto& c = plan.totals[i];
        out << "owner=" << i << ' ' << summaries[i] << " persistent=" << c.persistent
            << " retained=" << c.retained << " absent=" << c.absent
            << " replay_reads=" << c.replay_reads << " scan_reads=" << c.scan_reads;
        if (!plan.prefix.empty())
            out << " sets=" << c.sets << " changed=" << c.changed;
        out << '\n';
    }
    for (const auto& [off, a] : plan.pending)
        out << "pending=" << off << " previous=" << a.previous << " attempted=" << a.attempted
            << " physical=" << a.physical << '\n';
    return out.str();
}
} // namespace bench::live
