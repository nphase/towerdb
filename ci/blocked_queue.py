# SPDX-License-Identifier: BUSL-1.1
"""Bound time that the slowest scheduled GETs spent waiting for earlier SET stages."""
from bisect import bisect_right
from collections import defaultdict
import hashlib
from heapq import nsmallest
from itertools import accumulate

from durable_report import check
from pcie_queue import uncovered, union
from pcie_trace import REQUEST, later_wait


def clipped(groups, ends, a, b):
    i = bisect_right(ends, a)
    while i < len(groups) and groups[i][0] < b:
        x, y, *kind = groups[i]
        yield max(a, x), min(b, y), kind
        i += 1


def split(x, intervals):
    """Cover admission through reply-ready with nonoverlapping intervals."""
    start, issued = x[16] or x[5], x[6]
    yield "handoff", x[5], start
    active, ends, maintenance, stops = intervals
    for a, b, _ in clipped(active, ends, start, issued):
        yield "foreground", a, b
    for a, b, (stage,) in clipped(maintenance, stops, start, issued):
        yield "cleaning" if stage < 4 else "expiry", a, b
    for i, label in enumerate(("prepare", "data", "flush", "descriptor", "final_flush"), 6):
        yield label, x[i], x[i+1]


def overlap(arrivals, sums, due, sent, finish, length, offset, duration):
    """Place an interval at either extreme allowed by the client's round trip."""
    check(0 <= offset <= offset+duration <= length <= finish-sent, "interval outside exchange")
    # Later same-lane GETs can accumulate but cannot finish before this
    # exchange. Shifting a stage later can only increase its contribution.
    first, last = sent+offset, finish-length+offset
    return (later_wait(arrivals, sums, due, first, first+duration),
            later_wait(arrivals, sums, due, last, last+duration))


def analyze(row, trace, raw, client, slices):
    check(hashlib.sha256(raw).hexdigest() == trace["trace_sha256"] and
          hashlib.sha256(client).hexdigest() == trace["client_sha256"], "mismatched exchanges")
    count = row["LOAD"]["completed"]
    check(count == 960000 and row["plan"]["clients"] == 20 and not row["CAPACITY"]["refused"],
          "expected complete one-minute trace")
    active = [[] for _ in range(4)]
    offsets = [-1]*count
    for i, x in enumerate(REQUEST.iter_unpack(raw)):
        slot = 20*x[1]+x[0]-1
        check(1 <= x[0] <= 20 and slot < count and offsets[slot] == -1, "duplicate exchange")
        offsets[slot] = i*REQUEST.size
        active[x[4]].append((x[6], x[11]))
    check(min(offsets) >= 0, "missing exchange")
    intervals = []
    for group, events in zip(active, slices, strict=True):
        merged = union(group)
        spans = uncovered(events, merged)
        intervals.append((merged, [b for _, b in merged], spans, [b for _, b, _ in spans]))
    del active

    def times():
        for line in client.splitlines():
            if line.startswith(b"CLIENT "):
                _, lane, seq, op, due, sent, end = line.split()
                yield int(lane)-1, int(seq), op, int(due), int(sent), int(end)

    # Break exact ties by earlier scheduled slot, never by histogram bin.
    n = row["GET"]["samples"]//100
    tail = nsmallest(n, ((at-end, seq*20+lane)
                         for lane, seq, op, at, _, end in times() if op == b"GET"))
    slots = {slot for _, slot in tail}
    arrivals = [[] for _ in range(20)]
    for slot in sorted(slots):
        arrivals[slot % 20].append(slot*62500)
    sums = [list(accumulate(lane, initial=0)) for lane in arrivals]
    totals = defaultdict(lambda: [0, 0])
    previous = [0]*20
    dispatch = blocked = reads = writes = uncertain = 0
    for j, (lane, seq, op, due, sent, end) in zip(range(count), times(), strict=True):
        check(seq*20+lane == j and due == j*62500 and max(due, previous[lane]) <= sent < end,
              "client ordering")
        if j in slots:
            dispatch += sent-due
            blocked += max(0, previous[lane]-due)
        previous[lane] = end
        args = arrivals[lane], sums[lane], due, sent, end
        wait = later_wait(*args)
        if op == b"GET":
            reads += wait
            continue
        if not wait:
            continue
        writes += wait
        x = REQUEST.unpack_from(raw, offsets[j])
        check(x[2] == 2, "wrong blocker type")
        length = x[11]-x[5]
        if length > end-sent:
            uncertain += wait
            continue
        whole = overlap(*args, length, 0, length)
        q = [0, 0]
        for label, a, b in split(x, intervals[x[4]]):
            for i, value in enumerate(overlap(*args, length, a-x[5], b-a)):
                totals[label][i] += value
                q[i] += value
        for i in range(2):
            check(q[i] <= whole[i], "overlapping contributions")
            totals["other_queue"][i] += whole[i]-q[i]
            totals["outside"][1-i] += wait-whole[i]
    return dict(count=n, cutoff=-tail[-1][0], elapsed=-sum(t for t, _ in tail),
                dispatch=dispatch, blocked=blocked, reads=reads, writes=writes,
                uncertain=uncertain, stages=dict(totals))


def verify(row, trace, result):
    r = result
    stages = r["stages"]
    check(r["count"] == row["GET"]["samples"]//100 == 8160 and
          r["cutoff"]*r["count"] <= r["elapsed"] <= row["GET_SUM"]["elapsed_ns"] and
          0 <= r["reads"] + r["writes"] <= r["blocked"] <= r["dispatch"] <= r["elapsed"] and
          r["reads"] <= trace["behind"]["GET"] and r["writes"] <= trace["behind"]["SET"] and
          r["blocked"] <= trace["blocked"] and r["blocked"]-r["reads"]-r["writes"] <= trace["gaps"],
          "invalid slow read totals")
    check(set(stages) <= {"foreground", "cleaning", "expiry", "other_queue", "handoff",
                          "prepare", "data", "descriptor", "flush", "final_flush", "outside"} and
          all(0 <= low <= high for low, high in stages.values()) and
          0 <= r["uncertain"] <= r["writes"], "invalid waiting bounds")
    for i in range(2):
        check(sum(v[1-i if k == "outside" else i] for k, v in stages.items()) + r["uncertain"] ==
              r["writes"], "missing waiting time")


def report(items):
    print()
    print("| Run | Slowest 1% total s | Prior GET s | Prior SET s | Other blocked s | "
          "Other dispatch s | GET round trip s |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for item in items:
        t = item["tail"]
        parts = [t["elapsed"], t["reads"], t["writes"], t["blocked"]-t["reads"]-t["writes"],
                 t["dispatch"]-t["blocked"], t["elapsed"]-t["dispatch"]]
        print(f'| {item["run"]} | ' + " | ".join(f"{n/1e9:.3f}" for n in parts) + " |")
    print()
    print("| Run | SET queue foreground s | Cleaning s | Expiry s | Other queue s | "
          "Preparation s | Data s | Descriptor s | Both flushes s | Handoff s | Outside s | Unplaced s |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for item in items:
        t = item["tail"]
        s = t["stages"]

        def spans(*keys):
            a, b = [sum(s.get(k, [0, 0])[i] for k in keys) for i in range(2)]
            return f"{a/1e9:.3f}–{b/1e9:.3f}"

        fields = [spans(k) for k in ("foreground", "cleaning", "expiry", "other_queue",
                                    "prepare", "data", "descriptor")]
        fields.extend([spans("flush", "final_flush"), spans("handoff"), spans("outside"),
                       f'{t["uncertain"]/1e9:.3f}'])
        print(f'| {item["run"]} | ' + " | ".join(fields) + " |")
