# SPDX-License-Identifier: BUSL-1.1
"""Lower bounds on changes in realtime minus monotonic within one machine."""
from durable_report import check


def bounds(samples):
    check(len(samples) >= 2, "insufficient clock samples")
    previous = 0
    low, high, forward, backward = None, None, 0, 0
    widest = 0
    for before, wall, after in samples:
        check(previous <= before <= after and before > 0, "clock order")
        previous = after
        a, b = wall - after, wall - before
        if low is not None:
            forward = max(forward, a - low)
            backward = max(backward, high - b)
        low = b if low is None else min(low, b)
        high = a if high is None else max(high, a)
        widest = max(widest, after - before)
    return dict(samples=len(samples), forward_ns=forward, backward_ns=backward,
                widest_ns=widest, duration_ns=samples[-1][2]-samples[0][0])
