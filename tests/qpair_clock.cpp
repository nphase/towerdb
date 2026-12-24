// SPDX-License-Identifier: BUSL-1.1
#include "qpair_clock.hpp"
#include <stdexcept>

using namespace tower::testing;

void require(bool condition) {
    if (!condition)
        throw std::logic_error("wrong completion poll window");
}

int main() {
    QueueClock a, b;
    ReadPoll x{}, y{}, z{};
    PendingPoll first, second, separate;
    a.begin(1);
    a.end(0, 2);
    {
        AttachPoll arm(&x);
        first.issue(a, 3);
    }
    require(!posting_poll);
    a.begin(5);
    a.end(0, 6);
    {
        AttachPoll arm(&y);
        second.issue(a, 7);
    }
    {
        AttachPoll arm(&z);
        separate.issue(b, 8);
    }
    b.begin(9);
    b.end(0, 10);
    // One successful poll completes the newer request but leaves the
    // old one pending. Neither read can inherit a pre-submission zero.
    a.begin(11);
    second.finish(12, 1, 4);
    a.end(1, 13);
    a.begin(14);
    first.finish(15, 3, 6);
    a.end(1, 16);
    require(x.issue == 3 && x.last_empty == 5 && x.returned == 6 && x.empty == 1 &&
            x.poll == 14 && x.callback == 15 && x.checks == 3 && x.max_gap == 6);
    require(y.issue == 7 && !y.empty && !y.last_empty && !y.returned && y.poll == 11 &&
            y.callback == 12 && y.checks == 1);
    b.begin(17);
    b.end(0, 18);
    b.begin(19);
    separate.finish(20, 3, 8);
    require(z.empty == 2 && z.last_empty == 17 && z.returned == 18 && z.poll == 19);
    bool rejected = false;
    try {
        AttachPoll arm(&x);
        first.issue(a, 21);
    } catch (const std::logic_error&) {
        rejected = true;
    }
    require(rejected && !posting_poll && x.callback == 15);
}
