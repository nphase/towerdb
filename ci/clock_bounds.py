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


def expiry_windows(samples):
    """Find observed clock pairs that disagree on a PX 100 deadline.

    Use the *outer* monotonic bracket and the same integer millisecond
    conversion as the server. Keep wall fractions but omit absolute times.
    """
    bounds(samples)
    ms = 1_000_000
    base = samples[0][0]
    epoch = samples[0][1]//ms*ms

    def relative(i):
        a, t, b = samples[i]
        return [i, a-base, t-epoch, b-base]

    short, count = None, 0
    for j, (_, wall, after) in enumerate(samples):
        for i in range(j-1, -1, -1):
            before, prior, _ = samples[i]
            span = after-before
            if span >= 99*ms:
                break
            if wall//ms - prior//ms >= 100:
                count += 1
                if short is None or span < short[0]:
                    short = (span, i, j)
    return dict(pairs=count, shortest=[relative(i) for i in short[1:]] if short else [])
