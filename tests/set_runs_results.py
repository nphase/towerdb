# SPDX-License-Identifier: BUSL-1.1
"""Reconcile group membership, callback sources and mixed SPDK restart checks."""
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from pcie_trace import REQUEST
from set_opportunity import classify, queued_at_start


def rows(name):
    return list(map(json.loads, (repo / "docs/results" / name).read_text().splitlines()))


# Submission follows the start of DMA. First and last data completions
# can belong to the same group. Matching a second publication must fail.
groups = {(20, 30, 40, 50): [10, 11], (70, 80, 90, 100): [60]}
writes = [("B", 8, 14), ("B", 15, 20), ("D", 29, 40), ("B", 59, 62),
          ("B", 120, 124), ("D", 128, 130), ("D", 163, 168)]
slices = [("C", (103, 105, 110, 121, 140)), ("E", (150, 151, 152, 153, 170))]
labels = [t[0] for t in classify(groups, writes, slices, 1, 200)]
assert labels == ["group_data", "group_data", "group_descriptor", "single_data",
                  "clean_data", "clean_descriptor", "expiry_descriptor"]
for bad in [[("B", 20, 22)], [("D", 55, 56)], [("B", 120, 122)]]:
    try:
        list(classify(groups, bad, [], 1, 200))
    except ValueError:
        continue
    raise AssertionError("accepted an unmatched write")
raw = b"".join(REQUEST.pack(1, 0, 1, 0, owner, admit, issue, *([0]*12))
               for owner, admit, issue in ((0, 5, 15), (0, 10, 20), (1, 5, 10)))
assert queued_at_start(raw, [[4, 5, 10, 15, 20], [5, 10]]) == [[0, 1, 2, 1, 0], [1, 0]]

remote = [x for x in rows("gce-reply-tcp.jsonl") if "tcp" in x]
cases = rows("gce-set-opportunity.jsonl")
assert [x["run"] for x in cases] == [1, 2, 5, 6]
for case, trial in zip(cases, remote, strict=True):
    io = trial["tcp"]["io"]
    assert case["trace_sha256"] == trial["tcp"]["trace_sha256"]
    assert case["observer_sha256"] == io["observer_sha256"]
    assert sum((n+1)*k for n, k in enumerate(case["widths"])) == trial["row"]["SET"]["samples"]
    assert sum(n*k for n, k in enumerate(case["widths"])) == sum(
        o["joined_sets"] for o in trial["row"]["info"]["owners"])
    intervals = [t for owner in io["intervals"] for t in owner]
    assert sum(case["queued_histogram"]) == len(intervals)
    assert [t[1:] for t in case["first"]] == [owner[0][1:3] for owner in io["intervals"] if owner]
    for kind, tag in (("B", "data"), ("D", "descriptor")):
        keys = [name + "_" + tag for name in ("single", "group", "expiry", "clean")]
        assert sum(case["late"].get(k, 0) for k in keys) == io[tag]
        times = [b-a for code, a, b, _ in intervals if code == kind]
        assert sum(case["slow"].get(k, 0) for k in keys) == len(times)
        assert sum(case["slow_ns"].get(k, 0) for k in keys) == sum(times)
    if case["run"] == 2:
        assert case["queued_first"] == [0]*4 and all(t[0] == "single_data" for t in case["first"])
        assert min(t[2] for t in case["first"]) - max(t[1] for t in case["first"]) == 9781829
        assert sum(10_000_000 <= b-a <= 13_000_000 for _, a, b, _ in intervals) == 1495
        assert case["slow"]["group_data"] == 287
        assert case["slow"]["clean_data"] + case["slow"]["clean_descriptor"] == 791

interruptions = rows("docker-set-interruptions.jsonl")
assert len(interruptions) == 10 and sum(t["checked"] for t in interruptions) == 90
for engine in ("native", "seastar"):
    trials = [t for t in interruptions if t["runtime"] == engine]
    assert all(t["reopened"] != engine and t["checked"] == 9 for t in trials)
    assert sorted((t["cut"], t["group_writes"], t["pages"]) for t in trials) == [
        (0, 3, 25), (0, 9, 25), (1, 1, 12), (2, 2, 24), (3, 3, 25)]
    assert all((t["drain_ns"] is None) == bool(t["cut"]) for t in trials)

local = rows("docker-set-runs.jsonl")
assert [r["combine"] for r in local] == [False, True, True, False]
assert len({r["digest"] for r in local}) == 1
for r in local:
    assert r["checked"] == [1130, 1122, 1224, 1124] and sum(r["checked"]) == r["plan"]["keys"]
    assert r["CAPACITY"]["offered"] == 96000 and r["CAPACITY"]["refused"] == 0
    assert r["GET"]["samples"] == 81600 and r["SET"]["samples"] == 14400
    assert sum(o["async_commits"] + o["joined_sets"] for o in r["owners"]) == 19000
    for o in r["owners"]:
        assert o["ring_async_commits"] > 0 and 0 < o["group_commands"] <= o["group_extents"]
        assert 0 <= o["group_extents"]-o["group_commands"] <= o["joined_sets"]
        assert (o["group_commands"] < o["group_extents"]) == r["combine"]
