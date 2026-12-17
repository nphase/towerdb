# SPDX-License-Identifier: BUSL-1.1
"""Reject partial publications, impossible phase totals and broken client chains."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from reclaim_report import slice_rows, tables, verify, time_in


def reject(fn, data):
    try:
        fn(data)
    except ValueError:
        return
    raise AssertionError("invalid reclamation data accepted")


# Two unrelated foreground queues can overlap the same interval.
area = time_in([(5, 12), (7, 9), (0, 3), (12, 12)])
for a in range(16):
    for b in range(a, 16):
        assert area(a, b) == sum(max(0, min(b, y)-max(a, x)) for x, y in [(5, 12), (7, 9), (0, 3)])


def parse(text):
    return list(slice_rows(text))


def event(epoch, extra, start, writes):
    stamps = " ".join(f"{i} {i//2}" for i in range(start, start+8+writes))
    return f"RECLAIM 0 {epoch} {extra} 12 {3*writes} {writes} {stamps}\n"


live = event(2, 0, 100, 4)
dead = event(3, 1, 200, 0)
trailer = "RECLAIM_END 2\n"
assert len(parse(live+dead+trailer)) == 2
for text in (live+dead, live+trailer, live+dead+trailer+trailer, live+trailer+dead,
             live+event(3, 1, 105, 0)+trailer, live+event(2, 1, 200, 0)+trailer,
             live+event(4, 1, 200, 0)+trailer, live+event(3, 2, 200, 0)+trailer,
             live.replace("101 50", "90 50")+dead+trailer,
             live.replace("101 50", "101 49")+dead+trailer,
             live.replace("12 12 4", "12 9 4")+dead+trailer,
             live.replace("111 55", "")+dead+trailer):
    reject(parse, text)


for suite in ("span", "tick"):
    path = repo / f"docs/results/docker-{suite}.jsonl"
    trials = list(map(json.loads, path.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        tables(trials)
    assert table.getvalue().strip() in (repo/"docs/reclaim-traces.md").read_text()
    for key, wrong in (("paired", 0), ("late", -1), ("slices", 0), ("wall", 1),
                       ("retired", 0), ("written", 0), ("extra", -1), ("blocked_depth", -1),
                       ("foreground", 10**17), ("gap_ns", -1)):
        bad = deepcopy(trials[1])
        bad["trace"][key] = wrong
        reject(verify, bad)
    for key, wrong in (("wall", -1), ("peak", 10**17), ("peak_cpu", 10**17),
                       ("cpu", 10**17), ("slow", 10**17), ("calls", 0),
                       ("queued", 10**17), ("gap", 10**17)):
        bad = deepcopy(trials[1])
        bad["trace"]["phases"]["data"][key] = wrong
        reject(verify, bad)
    bad = deepcopy(trials[1])
    bad["trace"]["worst"]["ns"]["queue"] += 1
    reject(verify, bad)
    if suite == "tick":
        bad = deepcopy(trials[0])
        bad["trace"]["phases"]["source"]["cpu"] = 1
        reject(verify, bad)
