// SPDX-License-Identifier: BUSL-1.1
#include "socket_trace.hpp"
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
