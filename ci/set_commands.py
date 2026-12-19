# SPDX-License-Identifier: BUSL-1.1
"""Check sealed per-owner NVMe command records after the server exits."""
from hashlib import sha256
import os

from durable_report import check
from owner_watch import BUDGET, EVENT, HEADER, HISTORY, NS, PUBLICATION_HEADER, PUBLICATION_LIMIT
from owner_watch import PUBLICATION_STRIDE, SECOND, STRIDE, recording_size

STAGES = ("payload", "first_flush", "descriptor", "final_flush")


def summarize(events, *, interrupted):
    bins = {}
    elapsed = [[] for _ in STAGES]
    frequent = [0]*4
    peak = [(0, 0)]*4
    stage = previous = 0
    index = -1
    for op, start, end, polls, gap_end, gap in events:
        check(0 < start and previous <= start, "overlapping commands")
        ns = end-start
        check(polls > 0 and start <= gap_end-gap < gap_end <= end and ns <= gap*(polls+1),
              "invalid poll interval")
        previous = end
        if op == ord("B"):
            check(stage == 0, "data after barrier")
            index = 0
        else:
            check(op == b"FDF"[stage], "incorrect publication order")
            index = stage + 1
            stage = (stage+1)%3
        elapsed[index].append(ns)
        frequent[index] += ns >= BUDGET and gap < 50000
        peak[index] = max(peak[index], (ns, gap))
        counts = bins.setdefault(end//NS, [0]*8)
        offset = 4 if op == ord("F") else 0
        for i, inc in enumerate((1, ns >= BUDGET, gap >= BUDGET, ns >= 5000000)):
            counts[offset+i] += inc
    check(previous and (interrupted or (not stage and index == 3)), "unclosed publication")
    summary = {}
    for i, (name, timings) in enumerate(zip(STAGES, elapsed)):
        timings.sort()
        n = len(timings)
        summary[name] = dict(count=n, late=sum(x >= BUDGET for x in timings), frequent=frequent[i],
                             p99_ns=timings[n-1-n//100] if n else 0, max_ns=peak[i][0], gap_ns=peak[i][1])
    return dict(stages=summary, pending=stage), bins


def capture(fd, *, interrupted=False, folder=None):
    check(os.fstat(fd).st_size == recording_size(4, True, True), "missing publication extension")
    results = []
    for owner in range(4):
        offset = recording_size(4, True) + owner*PUBLICATION_STRIDE
        n, lost = PUBLICATION_HEADER.unpack(os.pread(fd, PUBLICATION_HEADER.size, offset))
        check(0 < n <= PUBLICATION_LIMIT and not lost, "missing or overflowed publication records")
        raw = os.pread(fd, EVENT.size*n, offset + PUBLICATION_HEADER.size)
        check(len(raw) == EVENT.size*n, "short publication recording")
        result, bins = summarize(EVENT.iter_unpack(raw), interrupted=interrupted)
        version, index, first, last, *_ = HEADER.unpack(os.pread(fd, HEADER.size, owner*STRIDE))
        check(version == (3 if folder else 2) and index == owner and 0 < first <= last and last-first < (HISTORY-1)*NS,
              "expired or invalid timeline")
        # A kill can fall between publishing the final callback and updating
        # its separate per-second counters. Require exact agreement at rest.
        if not interrupted:
            offset = 4*STRIDE + owner*HISTORY*SECOND.size
            series = os.pread(fd, HISTORY*SECOND.size, offset)
            counters = {tick: row[4:12] for tick, *row in SECOND.iter_unpack(series) if any(row[4:12])}
            check(counters == bins, "timeline disagrees with command records")
        if folder:
            with (folder/f"commands-{owner}.bin").open("xb") as stream:
                stream.write(raw)
        results.append(dict(result, sha256=sha256(raw).hexdigest()))
    return results
