// SPDX-License-Identifier: BUSL-1.1
// Explicitly built lab fixture. No listener or database format.
#if !defined(TOWER_ADDRESS_PROBE) || !defined(TOWER_SCRATCH)
#error "the address probe requires the isolated scratch transport"
#endif
#include "address_probe.hpp"
#include "progress_trace.hpp"
#include <atomic>
#include <bit>
#include <cstdio>
#include <iostream>
#include <sched.h>
#include <thread>

using namespace tower;
using namespace tower::probe;

namespace {
struct Command {
    uint64_t block, start, end, gap, checks;
};
static_assert(sizeof(Command) == 40 && std::endian::native == std::endian::little);
using Trace = std::vector<Command>;
void record(Trace& log, Device& io, char op, uint64_t block) {
    const auto& w = io.progress_trace->drained_ticket();
    if (w.op != op)
        throw std::logic_error("wrong completion");
    log.push_back({block, w.start, w.last, w.gap, w.checks});
}
void pin(size_t id) {
    cpu_set_t cpu;
    CPU_ZERO(&cpu);
    CPU_SET(2 + 2 * id, &cpu);
    if (sched_setaffinity(0, sizeof(cpu), &cpu))
        throw std::runtime_error("probe needs CPUs 2,4,6,8");
}
void run(NvmeSet& set, uint64_t trial, uint64_t count, const char* path) {
    auto close_file = [](std::FILE* file) { std::fclose(file); };
    std::unique_ptr<std::FILE, decltype(close_file)> output(std::fopen(path, "wbx"), close_file);
    if (!output)
        throw std::runtime_error("need a fresh trace path");
    auto layout = schedule(trial);
    std::array<Trace, owners> logs;
    for (auto& log : logs) {
        log.resize(count * 4);
        log.clear();
    }
    std::atomic<uint64_t> start = 0, ready = 0;
    std::atomic<bool> stop = false;
    std::array<std::exception_ptr, owners> errors{};
    auto worker = [&](size_t id, std::stop_token cancel) {
        try {
            pin(id);
            auto& io = *set.owners[id];
            io.progress_trace = std::make_shared<ProgressTrace>(1);
            ++ready;
            if (id == 0) {
                while (ready != owners && !stop) {}
                start = ProgressTrace::now() + 50'000'000;
            }
            while (!start)
                if (stop || cancel.stop_requested())
                    return;
            uint64_t due = start + id * (layout.interval / owners);
            for (uint64_t seq = 0; seq < count && !stop; ++seq, due += layout.interval) {
                if (!id)
                    set.admin->service();
                Page data[] = {payload(trial, id, 0, seq), payload(trial, id, 1, seq)};
                while (ProgressTrace::now() < due) {}
                for (size_t stage = 0; stage < 2; ++stage) {
                    auto block = layout.block(stage, seq, id);
                    io.transfer(block, reinterpret_cast<char*>(&data[stage]), 1, true);
                    record(logs[id], io, 'W', block);
                    io.sync();
                    record(logs[id], io, 'F', UINT64_MAX);
                }
            }
        } catch (...) {
            errors[id] = std::current_exception();
            stop = true;
        }
    };
    std::vector<std::jthread> pool;
    for (size_t id = 1; id < owners; ++id)
        pool.emplace_back([&, id](std::stop_token cancel) { worker(id, cancel); });
    worker(0, {});
    for (auto& t : pool)
        t.join();
    for (auto& error : errors)
        if (error)
            std::rethrow_exception(error);
    for (size_t id = 0; id < owners; ++id) {
        auto& io = *set.owners[id];
        io.progress_trace.reset();
        if (logs[id].size() != count * 4 || io.barriers != count * 2)
            throw std::runtime_error("incomplete probe");
        verify(io, trial, id, count);
        set.admin->service();
    }
    auto file = output.release();
#ifdef TOWER_PHASE_PROBE
    const uint64_t header[] = {2, trial, count, start, layout.interval, owners, layout.first,
                               layout.second, layout.stride, layout.reverse, layout.offset, layout.stagger};
#else
    const uint64_t header[] = {1, trial, count, start, period, owners, layout.first, layout.second,
                               layout.stride, layout.reverse};
#endif
    bool ok = std::fwrite(header, sizeof(header), 1, file) == 1;
    for (const auto& log : logs)
        ok &= std::fwrite(log.data(), sizeof(Command), log.size(), file) == log.size();
    if (std::fclose(file) || !ok)
        throw std::runtime_error("trace write failed");
}
} // namespace

int main(int argc, char** argv) try {
#ifdef TOWER_PHASE_PROBE
    constexpr const char* name = "phase_probe";
#else
    constexpr const char* name = "address_probe";
#endif
    if (argc != 4 && argc != 5)
        throw std::invalid_argument(std::string(name) + " tcp|pcie TRANSPORT verify|write-new [TRACE]");
    const bool tcp = std::string_view(argv[1]) == "tcp";
    const bool write = std::string_view(argv[3]) == "write-new";
    if ((!tcp && std::string_view(argv[1]) != "pcie") ||
        (!write && std::string_view(argv[3]) != "verify") || argc != (write ? 5 : 4))
        throw std::invalid_argument("invalid probe arguments");
#ifdef TOWER_PHASE_PROBE
    const auto count = tcp ? 4096 : pairs;
    constexpr uint64_t base_slot = 73;
#else
    const auto count = tcp ? 1000 : pairs;
    constexpr uint64_t base_slot = 37;
#endif
    pin(0);
    auto set = open_nvme_set(argv[2], 1, tcp, owners);
    const auto trial = scratch::region.slot - base_slot;
    for (size_t id = 0; id < owners; ++id) {
        verify(*set.owners[id], trial, id, write ? 0 : count);
        set.admin->service();
    }
    if (write)
        run(set, trial, count, argv[4]);
    std::cout << "verified " << trial << ' ' << count << ' ' << scratch::pages << '\n';
    return 0;
} catch (const std::exception& e) {
    std::cerr << "storage probe: " << e.what() << '\n';
    return 1;
}
