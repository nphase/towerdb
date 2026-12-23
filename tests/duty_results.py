# SPDX-License-Identifier: BUSL-1.1
"""Compare the owner-clock calculation to a direct search over every interval."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
from random import Random
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
import peer_polls
from request_delivery import SERVER
from duty_report import REQUEST, exposure, read, report, stats, validate, verify


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("corrupt data accepted")


def direct(values):
    ordered = sorted(values)
    n = len(values)
    return dict(ns=sum(values), count=n, ms=sum(v >= 1000000 for v in values), high=max(values),
                p50=ordered[(50*n+99)//100-1], p99=ordered[(99*n+99)//100-1])


rng = Random(1709)
for count in (1, 2, 99, 100, 101, 199, 200, 201):
    values = [rng.choice((0, 999999, 1000000, 1000001)) for _ in range(count)]
    assert stats(values.copy()) == direct(values)

for _ in range(64):
    window = range(10, 260)
    events = []
    lengths, gaps = [], []
    occupied = []
    for i in range(4):
        intervals = []
        cells = set()
        for offset in range(0, 270, 30):
            kind = rng.choice("CEX") if offset % 60 else "C"
            a = offset+rng.randrange(10)
            b = a+rng.randrange(12, 21)
            intervals.append((kind, (a, a, a, b, b)))
            if kind == "C":
                cells.update(j for j in range(a, b) if j in window)
        # Count occupied cells directly. The fixture keeps turns disjoint.
        run = 0
        last = None
        for j in window:
            if j in cells:
                if not run and last is not None:
                    gaps.append(j-last-1)
                run += 1
                last = j
            elif run:
                lengths.append(run)
                run = 0
        if run:
            lengths.append(run)
        events.append(intervals)
        occupied.append(cells)
    raw = bytearray()
    expected = dict(span=len(window), cleaner=direct(lengths), gaps=direct(gaps))
    for op, name in enumerate(("GET", "SET"), 1):
        waits = []
        hits = remaining = 0
        for j in range(120):
            owner = rng.randrange(4)
            arrival = rng.choice(window)
            issued = rng.randint(arrival, window.stop)
            x = [0]*19
            x[2], x[4], x[5], x[6] = op, owner, arrival, issued
            if j % 2:
                x[16], x[5] = arrival, arrival-3
            raw.extend(REQUEST.pack(*x))
            waits.append(issued-arrival)
            hits += arrival in occupied[owner]
            for t in range(arrival, issued):
                if t not in occupied[owner]:
                    break
                remaining += 1
        expected[name] = dict(**direct(waits), during=hits, residual=remaining)
    assert exposure(raw, events, window.start, window.stop) == expected

idle = read(root / "docs/results/docker-duty-idle.jsonl")
assert [(r["runtime"], r["combined"]) for r in idle] == [
    (runtime, combined) for runtime in ("native", "seastar") for combined in (False, True)]
for r in idle:
    assert r["verified"] == 1023 and r["duty_pct"] == 25 and r["observed_ns"] > 0
    assert r["growth"] == r["pressure"] == 0 and r["timer"] == 255
    assert r["commits"] == 256 and r["pages"] == 6542 and r["writes"] == 257
    assert r["reads"] == (256 if r["combined"] else 1023)

delivery = read(root / "docs/results/gce-delivery-cache.jsonl")
traces = [i for i in delivery if "trace" in i]
details = read(root / "docs/results/gce-delivery-cleaner.jsonl")
assert len(details) == 4
for item, d in zip(traces, details, strict=True):
    validate(item, d)
    for field, key in (("GET", "ns"), ("SET", "count"), ("cleaner", "count"),
                       ("gaps", "high"), ("GET", "during"), ("SET", "residual")):
        wrong = deepcopy(d)
        wrong[field][key] = -1
        reject(validate, item, wrong)
    reject(validate, item, dict(d, trace_sha256="0"*64))
    reject(validate, item, dict(d, observer_sha256="0"*64))
    reject(validate, item, dict(d, span=0))

# The eight minutes must share a host pair and schedule. Preserve plain
# controls even though only the four recorded minutes have queue ranks.
items = read(root / "docs/results/gce-duty.jsonl")
details = read(root / "docs/results/gce-duty-queues.jsonl")
with redirect_stdout(StringIO()) as table:
    report(items, details)
assert table.getvalue().strip() in (root / "docs/cleaner-duty.md").read_text()
reject(report, list(reversed(items)), details)
reject(report, items, details[:-1])
for key, value in (("ring_min_free_pages", 2), ("ring_reclaim_growth", 1),
                   ("ring_reclaim_timer", 0), ("ring_reclaim_pressure", -1)):
    trial = deepcopy(items[1])
    trial["row"]["info"]["owners"][0][key] = value
    reject(verify, trial)
for key, value in (("reclaim_duty_pct", 0), ("reclaim_pause_us", 1), ("scratch_slot", 90)):
    trial = deepcopy(items[1])
    trial["row"]["info"][key] = value
    reject(verify, trial)
for pct, late, residual, blocked, long_gets, early in (
        (0, 1469218, 1415879, 12156597077, 7501, 0),
        (33, 1561846, 1506043, 9363257883, 5314, 13630)):
    subset = [item for item in items if item["row"]["info"]["reclaim_duty_pct"] == pct]
    rows = [item["row"] for item in subset]
    assert len(rows) == 4 and sum(r["GET"]["samples"] for r in rows) == 3264000
    assert sum(w["late"] for r in rows for w in r["windows"]) == late
    assert sum(r["GET_LATE"]["rtt_only"] for r in rows) == residual
    assert sum(r["DISPATCH"]["blocked_ns"] for r in rows) == blocked
    assert sum(t["trace"]["tail"] for t in subset if "trace" in t) == long_gets
    assert sum(o.get("ring_reclaim_pressure", 0) for r in rows for o in r["info"]["owners"]) == early
    assert all(o["ring_limit_hits"] == 0 for r in rows for o in r["info"]["owners"])


# Bound activity on the network thread using only events inside a
# conservative server-time suffix. A single poll can wake multiple FDs.
captures = read(root / "docs/results/gce-duty-polls.jsonl")
with redirect_stdout(StringIO()) as table:
    peer_polls.report(items, captures)
assert table.getvalue().strip() in (root / "docs/cleaner-duty.md").read_text()
assert sum(c["timing"]["GET"]["long_rtt"]["service"] for c in captures) == 7939
assert sum(sum(c["timing"]["GET"]["long_rtt"].values()) for c in captures) == 8106
assert sum(c["timing"]["GET"]["long_with_change"] for c in captures) == 0
for which in ("early", "wrong lane", "shared", "duplicated", "wrong thread"):
    sample = deepcopy(captures[0])
    peers = sample["peers"]
    t = sample["timing"]["GET"]["longest"]
    if which == "early":
        peers[0][0] = peer_polls.window(t)+1
    elif which == "wrong lane":
        peers[0][2] = t["slot"]
    elif which == "shared":
        # One call wakes two distinct sockets. It counts once.
        lane = (peers[0][2]-1) % 20
        peers.insert(1, [*peers[0][:2], 1+next(i for i, origin in enumerate(sample["origins"])
                      if origin == t["origin"] and i not in (lane, t["lane"]-1))])
        assert peer_polls.verify(items[0], sample)[1] == 26
        continue
    elif which == "duplicated":
        peers.insert(1, peers[0])
    else:
        sample["origins"][(peers[0][2]-1) % 20] = (t["origin"]+1) % 4
    reject(peer_polls.verify, items[0], sample)

# 106 client ns only warrant 100 server ns at the 5% rate allowance.
# Exclude a straddling poll, a different thread, a synthetic TLS read,
# the target's own return and a subsequent poll.
target = dict(slot=1, origin=0, poll_ns=5, readable=1, write_to_poll_min_ns=106)
intervals = [(195,200,1), (99,103,1), (100,110,1), (115,116,1), (118,120,0),
             (195,200,1), (201,202,1), (121,125,1), (121,125,1)]
rows = b"".join(SERVER.pack(i, *points, *([0]*14)) for i, points in enumerate(intervals,1))
assert peer_polls.witnesses(target, [0,0,0,1]+[0]*16, rows) == [
    [100,90,3], [79,75,9], [79,75,8]]
