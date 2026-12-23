# SPDX-License-Identifier: BUSL-1.1
"""Match same-kernel live-capacity arrivals to owner timing after process loss."""
from contextlib import contextmanager
import gzip
import json
import os
from pathlib import Path
import struct
import sys
import time

from durable_report import check
from cycle_ledger import key_id, shard
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))
from live_schedule import Versions
from stream_check import fields, verify
import owner_watch
from owner_watch import BUDGET, NS

ORIGIN = struct.Struct("<q")
ROW = struct.Struct("<4q")


@contextmanager
def recording(owners, commands, enabled, *, publications=False):
    if not enabled:
        yield None, None
        return
    check(0 < commands <= 262144, "client recording too large")
    with owner_watch.recorder(owners, timing=True, publications=publications) as watch, \
            owner_watch.sealed_recording(ORIGIN.size + commands * ROW.size) as timing:
        yield watch, timing


def capture(folder, watch, timing, result, before, *, publications=False):
    # Both processes have exited. Measure through the last client reply,
    # even if the server stayed up after the driver to finish cleaning.
    size = ORIGIN.size + result["commands"] * ROW.size
    raw = os.pread(timing, size, 0)
    check(len(raw) == size, "short client recording")
    if sys.byteorder == "big":
        from array import array
        words = array("q", raw)
        words.byteswap()
        raw = words.tobytes()
    origin, = ORIGIN.unpack_from(raw)
    duration = result["seconds"] * NS + result["deadlines"]["drain_ns"]
    check(before <= origin <= time.monotonic_ns() - duration, "wrong local clock")
    owners = result["live"]["owners"]
    records = owner_watch.snapshot(watch, owners, origin, duration, timing=True)
    series = owner_watch.read_timing(watch, owners, origin, duration, records, publications=publications)
    header = owner_watch.HEADER
    counts = [header.unpack(os.pread(watch, header.size, i*owner_watch.STRIDE))[4] for i in range(owners)]
    with gzip.open(folder/"owners.json.gz", "xt", encoding="ascii") as output:
        json.dump(dict(records=records, series=series, origin=origin, digest=result["digest"],
                       event_counts=counts, stride=owner_watch.STRIDE), output)
    with gzip.open(folder/"client.bin.gz", "xb", compresslevel=1) as output:
        output.write(raw)


def intervals(events):
    # Concurrent storage commands can finish in any order. Keep the
    # furthest end for each prefix, without joining adjacent commands.
    from bisect import bisect_right
    starts, ends = [], []
    for a, b in sorted(events):
        if b - a < owner_watch.LIMIT:
            continue
        starts.append(a)
        ends.append(max(ends[-1], b) if ends else b)

    def match(a, b):
        i = bisect_right(starts, b - owner_watch.LIMIT) - 1
        return b-a >= owner_watch.LIMIT and i >= 0 and ends[i] >= a + owner_watch.LIMIT
    return match


def indexes(owner):
    tests = dict(phase=intervals((e[1], e[2]) for e in owner["phases"]),
                io=intervals((e[1], e[2]) for e in owner["io"]),
                frequent=intervals((e[1], e[2]) for e in owner["io"] if e[-1] < BUDGET),
                owner_gap=intervals((e[-2]-e[-1], e[-2]) for e in owner["io"]
                                    if e[-1] >= owner_watch.LIMIT))
    for op in "RWF":
        tests[op] = intervals((e[1], e[2]) for e in owner["io"] if e[0] == op and e[-1] < BUDGET)
    return tests


def summarize(path, raw, watch):
    result = verify(path, deadlines=True, timing=True)
    plan, seconds, count = result["live"], result["seconds"], result["commands"]
    rate = count // seconds
    check(count <= 262144 and len(raw) == ORIGIN.size + count * ROW.size, "invalid timing length")
    origin, = ORIGIN.unpack_from(raw)
    check(origin == watch["origin"] > 0 and watch["digest"] == result["digest"], "mismatched observation")
    duration = seconds * NS + result["deadlines"]["drain_ns"]
    records = watch["records"]
    owner_watch.validate(records, plan["owners"], duration)
    owner_watch.validate_timing(watch["series"], records, origin, duration)
    lookup = [indexes(owner) for owner in records]
    schedule = Versions(plan["count"], count)
    stride = pow(schedule.inverse, -1, schedule.width)
    issued, last, chains = [0]*20, [0]*20, [None]*20
    heads = []
    windows = [dict(blocked_ns=0, other_ns=0, late=0, max_ns=0) for _ in range(seconds)]
    finished = [0]*seconds
    sums = {op: dict(dispatch_ns=0, rtt_ns=0, elapsed_ns=0) for op in ("GET", "SET")}
    slow = {op: dict(total=0, client_gap=0, frequent_tight_client=0,
                     **dict.fromkeys(lookup[0], 0)) for op in sums}
    for slot, (sent, end, gap_end, gap) in enumerate(ROW.iter_unpack(memoryview(raw)[ORIGIN.size:])):
        block, lane = divmod(slot, 20)
        due = slot * NS // rate
        wait = max(0, last[lane] - due)
        check(due + wait <= sent <= gap_end-gap < gap_end <= end <= duration,
              "invalid client timing or socket order")
        last[lane] = end
        write = (lane + block) % 20 in (0, 7, 14)
        op = "SET" if write else "GET"
        total = sums[op]
        total["dispatch_ns"] += sent - due
        total["rtt_ns"] += end - sent
        total["elapsed_ns"] += end - due
        if end <= seconds * NS:
            finished[(end-1)//NS] += 1
        if not write:
            w = windows[slot // rate]
            w["blocked_ns"] += wait
            w["other_ns"] += sent - due - wait
            w["late"] += end - due >= BUDGET
            w["max_ns"] = max(w["max_ns"], end - due)
        # Reconstruct the same key permutation offline, only for the
        # operations being joined. The client never records keys or data.
        head = not wait and slot + 20 < count and end > (slot + 20) * NS // rate
        if head or end - sent >= owner_watch.LIMIT:
            ordinal = issued[lane] if write else key_id(slot, plan["count"]) // 20
            position = (stride * ordinal + 31337 * lane) % schedule.width
            key = plan["first"] + position * 20 + lane
            owner = shard(key.to_bytes(8, "little"), plan["owners"])
            hits = {k: match(sent, end) for k, match in lookup[owner].items()}
            if end - sent >= owner_watch.LIMIT:
                stats = slow[op]
                stats["total"] += 1
                stats["client_gap"] += gap >= owner_watch.LIMIT
                stats["frequent_tight_client"] += hits["frequent"] and gap < BUDGET
                for name, hit in hits.items():
                    stats[name] += hit
            if head:
                chains[lane] = dict(slot=slot, op=op, owner=owner, sent=sent, end=end,
                                    gap=gap, gap_end=gap_end, reads=0, blocked_ns=0, head_ns=0, **hits)
                chains[lane]["later"] = dict(slow_get=0, slow_set=0, client_gap=0, phase=0,
                                             io=0, owner_gap=0, frequent_tight_client=0)
                heads.append(chains[lane])
            elif wait:
                later = chains[lane]["later"]
                later["slow_set" if write else "slow_get"] += 1
                later["client_gap"] += gap >= owner_watch.LIMIT
                for name in ("phase", "io", "owner_gap"):
                    later[name] += hits[name]
                later["frequent_tight_client"] += hits["frequent"] and gap < BUDGET
        issued[lane] += write
        if wait and not write:
            chains[lane]["reads"] += 1
            chains[lane]["blocked_ns"] += wait
            # Only the portion up to the head reply can be spent waiting
            # directly for it. A continuing queue can have many more stalls.
            chains[lane]["head_ns"] += max(0, chains[lane]["end"] - due)

    check(issued == schedule.counts and max(seconds * NS, max(last)) == duration, "incomplete schedule")
    backlog = 0
    with path.open(encoding="ascii") as lines:
        for line in lines:
            name, *args = line.split()
            if name == "WINDOW":
                reported = fields(args)
                i = reported["second"] - 1
                backlog += rate - finished[i]
                check(all(reported[k] == v for k, v in windows[i].items()) and reported["backlog"] == backlog,
                      "client timing differs from arrival window")
            elif name in ("GET_SUM", "SET_SUM"):
                check(fields(args) == sums[name[:-4]], "client timing differs from latencies")
    timing = result["timing"]
    check(sum(h["blocked_ns"] for h in heads) == timing["blocked_ns"] and
          sum(h["reads"] for h in heads) == timing["after_get"] + timing["after_set"],
          "unaccounted waiting GETs")

    def cohort(group):
        return dict(heads=len(group), reads=sum(h["reads"] for h in group),
                    blocked_ns=sum(h["blocked_ns"] for h in group),
                    head_ns=sum(h["head_ns"] for h in group))

    groups = {"all": cohort(heads), "sets": cohort([h for h in heads if h["op"] == "SET"]),
              "dispatch": cohort([h for h in heads if h["sent"] - h["slot"] * NS // rate >= BUDGET]),
              "client_gap": cohort([h for h in heads if h["gap"] >= owner_watch.LIMIT]),
              "frequent_tight_client": cohort([h for h in heads if h["frequent"] and h["gap"] < BUDGET])}
    for match in lookup[0]:
        groups[match] = cohort([h for h in heads if h[match]])
    return dict(digest=result["digest"], slow=slow, groups=groups, first=heads[:3],
                largest=sorted(heads, key=lambda h: -h["blocked_ns"])[:3])


def analyze(folder):
    with gzip.open(folder/"owners.json.gz", "rt", encoding="ascii") as source:
        watch = json.load(source)
    with gzip.open(folder/"client.bin.gz", "rb") as source:
        raw = source.read(ORIGIN.size + 262144 * ROW.size + 1)
    return summarize(folder/"stream.txt", raw, watch)


if __name__ == "__main__":
    for folder in map(Path, sys.argv[1:]):
        print(json.dumps(analyze(folder), sort_keys=True))
