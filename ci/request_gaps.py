# SPDX-License-Identifier: BUSL-1.1
"""Match client-local poll gaps to the unmodified two-host trace."""
import argparse
from array import array
from bisect import bisect_right
from collections import Counter
from hashlib import sha256
from heapq import nlargest
from io import BytesIO
from itertools import accumulate
import json
import os
from pathlib import Path
import struct

from durable_report import check
from owner_watch import sealed_recording

RATE = 16000
LIMIT = RATE*60
ROW = struct.Struct("<qq")
MAGIC = b"TWGAPS01"
BUDGET = 250000
TIGHT = 50000


def record():
    return sealed_recording(LIMIT*ROW.size)


def fields(line):
    return {k: int(v) for k,v in (part.split("=") for part in line.decode().split())}


def tail(starts, ends, raw):
    """Charge each nanosecond behind an earlier exchange once per waiting GET."""
    from pcie_trace import later_wait

    def write(j):
        return (j%20+j//20)%20 in (0,7,14)

    def due(j):
        return j*62500

    reads = ((end-due(j), -j) for j,end in enumerate(ends) if not write(j))
    chosen = nlargest(len(ends)*85//10000, reads)
    arrivals = [[] for _ in range(20)]
    wait = dominated = 0
    for elapsed, index in chosen:
        j = -index
        arrivals[j%20].append(due(j))
        blocked = max(0, ends[j-20]-due(j)) if j >= 20 else 0
        wait += blocked
        dominated += 5*blocked >= 4*elapsed
    for lane in arrivals:
        lane.sort()
    prefixes = [list(accumulate(lane, initial=0)) for lane in arrivals]
    costs = {op:dict(wait=0, dispatch=0, recorded=0, upper=0) for op in ("GET","SET")}
    for j,end in enumerate(ends):
        lane = j%20
        at = due(j)
        times = arrivals[lane]
        first = bisect_right(times, at)
        if first == len(times) or times[first] >= end:
            continue
        sums = prefixes[lane]
        ready = max(at, ends[j-20]) if j >= 20 else at
        gap, stop = ROW.unpack_from(raw, j*ROW.size)
        c = costs["SET" if write(j) else "GET"]
        c["wait"] += later_wait(times, sums, at, ready, end)
        c["dispatch"] += later_wait(times, sums, at, ready, starts[j])
        c["recorded"] += later_wait(times, sums, at, stop-gap, stop)
        # Later placement can only add waiting reads. Moving a largest
        # gap to the end bounds ANY single gap of this exchange.
        c["upper"] += later_wait(times, sums, at, end-gap, end)
    check(sum(c["wait"] for c in costs.values()) == wait and
          all(0 <= c["recorded"] <= c["upper"] <= c["wait"]-c["dispatch"] for c in costs.values()),
          "unbalanced prior-reply accounting")
    return dict(count=len(chosen), elapsed=sum(t for t,_ in chosen), wait=wait, dominated=dominated,
                prior=costs)


def verify(client, raw, *, include_tail=False):
    stream = BytesIO(client)
    plan = fields(stream.readline())
    n = plan["seconds"]*RATE
    check((plan["rate"], plan["clients"], plan["poll_workers"], plan["poll_gaps"]) == (RATE,20,2,1)
          and 0 < n <= LIMIT and len(raw) == n*ROW.size, "different poll recording size or schedule")
    windows = []
    actual = [Counter() for _ in range(plan["seconds"])]
    heads, previous = [None]*20, [0]*20
    counts = Counter()
    starts, ends = array("q"), array("q")
    j = 0
    for line in stream:
        if line.startswith(b"WINDOW "):
            windows.append(fields(line[7:]))
        if not line.startswith(b"CLIENT "):
            continue
        _, lane, seq, kind, due, sent, end = line.split()
        i = j%20
        due, a, b = int(due), int(sent), int(end)
        write = (i+j//20)%20 in (0,7,14)
        check(j < n and (int(lane), int(seq), due) == (i+1, j//20, j*62500)
              and (kind in (b"SET", b"REFUSED") if write else kind == b"GET"), "wrong client event")
        gap, stop = ROW.unpack_from(raw, j*ROW.size)
        check(max(due,previous[i]) <= a <= stop-gap < stop <= b, "gap outside its exchange")
        w = actual[j//RATE]
        if include_tail:
            starts.append(a)
            ends.append(b)
        op = kind.decode()
        counts[op] += 1
        counts[op+"_gap"] += gap >= BUDGET
        if previous[i] <= due:
            heads[i] = (write, a-due, gap)
        elif not write and b-due >= BUDGET:
            put, dispatch, head_gap = heads[i]
            w["head_set" if put else "head_get"] += 1
            w["head_gap"] += head_gap >= BUDGET
            w["head_dispatch"] += dispatch >= BUDGET
            w["head_tight"] += dispatch < TIGHT and head_gap < TIGHT
            counts["queued_after_"+("SET" if put else "GET")] += 1
            counts["after_long_gap_"+("SET" if put else "GET")] += head_gap >= BUDGET
        previous[i] = b
        if not write:
            if b-a > w["max_rtt_ns"]:
                w["max_rtt_ns"], w["max_rtt_gap_ns"] = b-a, gap
            if b-a >= BUDGET:
                w["slow_rtt"] += 1
                w["slow_tight"] += gap < TIGHT
                w["slow_gap"] += gap >= BUDGET
        j += 1
    check(j == n and len(windows) == len(actual), "incomplete poll recording")
    for i, (w, c) in enumerate(zip(windows, actual, strict=True), 1):
        keys = ("slow_rtt", "slow_tight", "slow_gap", "max_rtt_ns", "max_rtt_gap_ns",
                "head_get", "head_set", "head_gap", "head_dispatch", "head_tight")
        check(w["second"] == i and all(w[k] == c[k] for k in keys), "poll window mismatch")
    result = dict(counts)
    if include_tail:
        result["tail"] = tail(starts, ends, raw)
    return result


def save(path, fd, client):
    size = RATE*fields(BytesIO(client).readline())["seconds"]*ROW.size
    check(0 < size <= LIMIT*ROW.size, "oversize gap recording")
    raw = os.pread(fd, size, 0)
    counts = verify(client, raw)
    with path.open("xb") as f:
        f.write(MAGIC+sha256(client).digest()+sha256(raw).digest())
        f.write(raw)
    return counts


def read_recording(path, client):
    with path.open("rb") as f:
        check(f.read(40) == MAGIC+sha256(client).digest(), "different client recording")
        digest = f.read(32)
        raw = f.read(LIMIT*ROW.size+1)
    check(sha256(raw).digest() == digest, "damaged gap recording")
    return raw


def inspect(path, client, *, include_tail=False):
    return verify(client, read_recording(path, client), include_tail=include_tail)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("gaps", type=Path)
    cli.add_argument("client", type=Path)
    args = cli.parse_args()
    print(json.dumps(inspect(args.gaps, args.client.read_bytes(), include_tail=True), sort_keys=True))
