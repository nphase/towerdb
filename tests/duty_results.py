# SPDX-License-Identifier: BUSL-1.1
"""Compare the owner-clock calculation to a direct search over every interval."""
from copy import deepcopy
from pathlib import Path
from random import Random
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from duty_report import REQUEST, exposure, read, stats, validate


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
