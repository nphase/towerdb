// SPDX-License-Identifier: BUSL-1.1
#include "socket_trace.hpp"
#include "gap_cpu.hpp"
#include "worker_progress.hpp"
#include <thread>
#include <memory>
#include <iostream>
#include <string>
#include <unistd.h>

namespace {
using namespace tower::scratch;
constexpr auto variable = "TOWER_SCRATCH_SOCKET_FD";
void check(bool valid) {
    if (!valid)
        throw std::runtime_error("socket trace invariant");
}
template<class T>
void reject() {
    try {
        SocketTrace<T> invalid;
    } catch (const std::invalid_argument&) {
        return;
    }
    throw std::runtime_error("unsafe recording accepted");
}
} // namespace

int main() {
    // Exclude time spent inside the poll. Keep the exact budget edge,
    // periodic retirement samples and an explicit overflow count.
    using Gaps = tower::testing::PollGaps;
    auto gaps = std::make_unique<Gaps>();
    gaps->before_poll(1, 0, 0);
    gaps->returned = 10;
    gaps->before_poll(10 + Gaps::threshold - 1, 3, 1);
    check(!gaps->count && gaps->turns == 1);
    gaps->returned = Gaps::threshold * 2;
    gaps->before_poll(Gaps::threshold * 3, 5, 2);
    check(gaps->count == 1 && gaps->rows[0].start == gaps->returned &&
          gaps->rows[0].previous_retired == 3 && gaps->rows[0].retired == 5 &&
          gaps->rows[0].moved == 2 && gaps->rows[0].turns == 2);
    gaps->returned = gaps->last + Gaps::period - 1;
    gaps->before_poll(gaps->returned + 1, 5, 2);
    check(gaps->count == 2 && gaps->rows[1].end == gaps->rows[0].end + Gaps::period);
    gaps->count = std::size(gaps->rows);
    gaps->returned = gaps->last;
    gaps->before_poll(gaps->returned + Gaps::threshold, 6, 3);
    check(gaps->lost == 1 && gaps->count == std::size(gaps->rows));

    // A real gap pairs with the exact turn. Both resource readings must
    // lie on the outside of the interval even when the thread blocks.
    gaps = std::make_unique<Gaps>();
    auto cpu = std::make_unique<tower::testing::GapCpu>();
    gaps->returned = cpu->start(stamp());
    std::this_thread::sleep_for(std::chrono::milliseconds(3));
    gaps->before_poll(stamp(), 0, 0);
    cpu->finish(*gaps);
    check(cpu->count == 1 && gaps->count == 1);
    const auto& measured = cpu->rows[0];
    check(measured.start == gaps->rows[0].start && measured.end == gaps->rows[0].end &&
          measured.before.wall <= measured.start && measured.after.wall >= measured.end &&
          measured.after.cpu >= measured.before.cpu &&
          measured.after.voluntary >= measured.before.voluntary &&
          measured.after.involuntary >= measured.before.involuntary);
    cpu->finish(*gaps);
    check(cpu->count == 1);
    gaps->count += 2;
    try {
        cpu->finish(*gaps);
        throw std::runtime_error("accepted an unpaired CPU sample");
    } catch (const std::runtime_error& error) {
        check(std::string_view(error.what()) == "unpaired owner CPU recording");
    }

    unsetenv(variable);
    check(SocketTrace<ClientSocket>().samples().empty());
    for (auto value : {"", "-1", "2", "7x"}) {
        check(setenv(variable, value, 1) == 0);
        reject<ServerSocket>();
    }
    auto fd = memfd_create("socket-test", MFD_ALLOW_SEALING | MFD_CLOEXEC);
    check(fd >= 3 && setenv(variable, std::to_string(fd).c_str(), 1) == 0);
    // Use one byte per slot here to test the same lifetime and size checks.
    check(ftruncate(fd, trace_limit) == 0);
    reject<uint8_t>();
    check(fcntl(fd, F_ADD_SEALS, F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL) == 0);
    reject<ServerSocket>();
    reject<ClientSocket>();
    {
        SocketTrace<uint8_t> file;
        auto samples = file.samples();
        check(samples.size() == trace_limit && !samples.back());
        samples.back() = 42;
    }
    uint8_t sample = 0;
    check(pread(fd, &sample, 1, trace_limit-1) == 1 && sample == 42);
    close(fd);
    unsetenv(variable);

    auto worker = std::make_unique<WorkerLog::Worker>();
    WorkerProgress steps(worker.get());
    steps.mark(100, 4, 'I');
    steps.mark(200, 6, 'W');
    steps.mark(1'000'199, 8, 'R');
    steps.mark(2'000'199, 8, 'C');
    steps.mark(4'000'200, 0, 0);
    check(worker->first == 100 && worker->last == 4'000'200 && worker->marks == 5 && worker->count == 2);
    check(worker->events[0].kind == 'R' && worker->events[0].slot == 8 &&
          worker->events[0].begin == 1'000'199 && worker->events[0].end == 2'000'199);
    check(worker->events[1].kind == 'C' && worker->events[1].slot == 8);
    worker->count = WorkerLog::capacity;
    bool caught = false;
    try {
        steps.mark(5'000'200, 2, 'I');
    } catch (const std::runtime_error&) {
        caught = true;
    }
    check(caught);
    Transfer transfer;
    auto first = stamp();
    transfer.record(first, 0);
    check(!transfer.bytes && !transfer.positive);
    transfer.record(stamp(), 3);
    auto positive = transfer.positive;
    transfer.record(stamp(), 0);
    transfer.record(stamp(), 4);
    check(transfer.calls == 4 && transfer.retries == 2 && transfer.bytes == 7 &&
          transfer.first == first && first <= positive && transfer.positive == positive &&
          positive <= transfer.last && transfer.work <= transfer.last-first);
    std::cout << "Socket file validation and partial transfers passed\n";
}
