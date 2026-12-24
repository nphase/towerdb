// SPDX-License-Identifier: BUSL-1.1
#include "socket_trace.hpp"
#include <arpa/inet.h>
#include <poll.h>
#include <string>
#include <unistd.h>

using tower::scratch::ReceiveClock;

static void check(bool ok) {
    if (!ok)
        throw std::runtime_error("receive timestamp invariant");
}

int main() {
    int listener = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    auto addr = reinterpret_cast<sockaddr*>(&address);
    socklen_t size = sizeof(address);
    check(listener >= 0 && bind(listener, addr, size) == 0 && listen(listener, 1) == 0);
    check(getsockname(listener, addr, &size) == 0);
    int sender = socket(AF_INET, SOCK_STREAM, 0);
    check(sender >= 0 && connect(sender, addr, size) == 0);
    int fd = accept(listener, nullptr, nullptr);
    close(listener);
    int one = 1;
    check(fd >= 0 && setsockopt(fd, SOL_SOCKET, SO_TIMESTAMPNS, &one, sizeof(one)) == 0);
    ReceiveClock empty;
    empty.peek(fd);
    check(!empty.kernel && !empty.queued && empty.begin <= empty.before && empty.before <= empty.after);

    for (size_t length : {64, 8500}) {
        // Timestamp activation can lag the first packet. Always check
        // ordinary reads, including exchanges without ancillary data.
        bool seen = false;
        for (int i = 0; i < 100 && !seen; ++i) {
            std::string msg(length, char(i));
            check(send(sender, msg.data(), length, 0) == ssize_t(length));
            pollfd p{fd, POLLIN, 0};
            check(poll(&p, 1, 1000) == 1 && (p.revents & POLLIN));
            ReceiveClock sample;
            sample.peek(fd);
            check(sample.queued && sample.queued <= length && sample.begin <= sample.before &&
                  sample.before <= sample.after && sample.kernel <= sample.realtime);
            std::string got(length, 'x');
            check(recv(fd, got.data(), length, MSG_WAITALL) == ssize_t(length) && got == msg);
            seen = sample.kernel != 0;
            if (!seen)
                usleep(10000);
        }
        check(seen);
    }
    close(fd);
    close(sender);
}
