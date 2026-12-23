# SPDX-License-Identifier: BUSL-1.1
"""Recompute raw nearest ranks and reconcile grouped SET storage timing."""
from copy import deepcopy
from fractions import Fraction
from itertools import permutations
import json
from pathlib import Path
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
import live_alignment
import live_tail
import owner_watch as watch
from stream_check import verify


def reject(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError("inconsistent latency accounting passed")


# A lost event invalidates the trace in either recorder format.
with tempfile.TemporaryFile() as f:
    for lost in (0, 3):
        for owner in range(2):
            f.seek(owner * watch.STRIDE)
            f.write(watch.HEADER.pack(3, owner, 1, 100, 0, lost*owner, 1, watch.LIMIT))
        f.flush()
        try:
            rows = watch.snapshot(f.fileno(), 2, 10, 30, timing=True)
        except ValueError as failure:
            assert lost == 3 and "watch 1" in str(failure) and "lost=3" in str(failure)
        else:
            assert not lost and [r["owner"] for r in rows] == [0, 1]

# Exactly one late sample among 100 is a pass. Two move the nearest
# rank to the boundary itself, which misses the strict deadline.
assert live_tail.stats([249999]*99 + [250000])["p99"] == 249999
assert live_tail.stats([249999]*98 + [250000]*2)["p99"] == 250000
assert live_tail.stats([47185919, 47185920])["long"] == 1
reject(lambda: live_tail.stats([]))
reject(lambda: live_tail.stats([-1, 0]))

# Independently enumerate all permutations, including duplicates, ties
# at 250 us, and singleton routes with no opportunity to change.
groups = [
    [(250000, 10000, 40000, 50000, 150000, 90000)],
    [(249999, 20000, 30000, 70000, 129999, 100000),
     (250000, 10000, 40000, 70000, 130000, 110000),
     (270000, 20000, 30000, 70000, 150000, 100000)],
    [(140000, 30000, 20000, 10000, 80000, 30000),
     (130000, 30000, 10000, 10000, 80000, 20000),
     (270000, 130000, 10000, 10000, 120000, 20000)],
]
sizes = live_alignment.pairs(groups)
means = live_alignment.expectation(sizes, 7, 4)
for i, actual in enumerate(means, 1):
    exact = Fraction()
    for group in groups:
        cases = list(permutations(group))
        total = sum(row[0] - row[i] + donor[i] >= 250000
                    for case in cases for row, donor in zip(group, case))
        exact += Fraction(total, len(cases))
    assert exact == actual
reject(lambda: live_alignment.expectation(sizes, 8, 4))
reject(lambda: live_alignment.expectation(sizes, 7, 3))
invalid = deepcopy(sizes)
invalid["1"][2] = 0
reject(lambda: live_alignment.expectation(invalid, 7, 4))

data = root / "docs/results/reclaim-reads"
for name in ("1-P", "2-A"):
    path = data / "stage-pilot" / name
    phases = json.loads((path / "stages.json").read_text())
    stream = verify(path / "stream.txt", deadlines=True, timing=True)
    measured = live_tail.analyze(path, phases, include_misses=True)
    with tempfile.TemporaryDirectory() as tmp:
        archive = Path(tmp)
        timing = dict(trial=name, stages=phases, tail=measured)
        (archive/"timing.json").write_text(json.dumps(timing))
        (archive/"stream.txt").write_bytes((path/"stream.txt").read_bytes())
        record = live_alignment.record(path, archive)
        for field in ("client_sha256", "requests_sha256", "trial"):
            reject(lambda: live_alignment.validate(dict(record, **{field: "wrong"}), timing))
        broken = deepcopy(record)
        broken["totals"][2] += 1
        reject(lambda: live_alignment.validate(broken, timing))
    assert sum(live_tail.verify_misses(path, stream, phases, measured).values()) == stream["late_gets"]
    for index, value in ((0, 0), (1, -1), (3, 10**12)):
        bad = deepcopy(measured)
        bad["misses"][0][index] = value
        reject(lambda: live_tail.verify_misses(path, stream, phases, bad))
    reject(lambda: live_tail.verify_misses(path, stream, phases, dict(measured, misses=measured["misses"][1:])))
    for metric, field in (("prior", "ns"), ("outside", "ns"), ("set_flush", "n"),
                          ("read", "ns"), ("scheduled", "late"), ("scheduled", "p99")):
        bad = deepcopy(measured)
        bad["observations"][metric][field] += 100000
        reject(lambda: live_tail.validate(stream, phases, bad))

controls = data / "gce-controls"
# The first B stream has no completed trace or recovery. It can
# verify the attempted workload but cannot substitute for a completed run.
incomplete = controls / "interrupted" / "2-B"
first = list(live_tail.results(controls / "interrupted", "C"))
assert first[0]["keys"] == 1000000 and first[0]["late"] == 152
partial = verify(incomplete / "stream.txt", deadlines=True, timing=True)
assert partial["commands"] == 180000 and partial["checked"] == 0
assert not (incomplete / "verified.json").exists() and not (incomplete / "timing.json").exists()


def verify_series(run, order, count, seconds, threshold):
    folder = controls / run
    trials = list(live_tail.results(folder, order))
    assert [t["trial"] for t in trials] == [f"{i}-{m}" for i, m in enumerate(order, 1)]
    for t, mode in zip(trials, order, strict=True):
        assert t["keys"] == count and t["seconds"] == seconds
        assert t["gets"] == 2550*seconds and t["sets"] == 450*seconds
        assert t["trial_pct"] == (threshold if mode == "C" else 75)
        assert (t["commits"] == 0) == (mode == "C")
        assert (t["reads_saved"] > 0) == (mode == "B")
        assert t["observations"]["scheduled"]["late"] == t["late"]
        assert t["late"] <= t["gets"] and t["scan_ns"] > 0 and t["reopen_ns"] > 0
        if count == 1000000:
            assert t["expired"] == 1689 and t["stride"] == 64 << 20
            assert len(t["event_counts"]) == 4 and sum(t["largest"].values()) == t["late"]
            assert [o["sets"] for o in t["bounds"]["owners"]] == [6728, 6676, 6791, 6805]
    if count == 1000000:
        document = (root / "docs/million-controls.md").read_text()
        assert "\n".join(live_alignment.table(folder / t["trial"] for t in trials)) in document
        if run == "pacing":
            for t in trials:
                stop = t["at_stop"]
                assert stop["pending"] > 0 and 0 < stop["relocated"] < stop["retired"]
                assert stop["excess_pages"] > 0 and t["reads_saved"] == 0
            for a, p in ((trials[0], trials[1]), (trials[3], trials[2])):
                assert p["write_bytes"] < a["write_bytes"] and p["pacing"]["pressure"] == 0
                assert p["observations"]["scheduled"]["p99"] > a["observations"]["scheduled"]["p99"]
                assert p["set_p99_ms"] < a["set_p99_ms"]
                assert p["at_stop"]["excess_pages"] > a["at_stop"]["excess_pages"]
        for table in "\n".join(live_tail.tables(trials)).split("\n\n"):
            assert table in document, "published table does not match benchmark results"
    return trials


verify_series("pilot", "CBA", 16000, 3, 81)
million = verify_series("million", "CBAABC", 1000000, 60, 78)
paced = verify_series("pacing", "APPA", 1000000, 60, 78)
all_runs = million + paced
assert sum(t["seconds"] - t["missed"] for t in all_runs) == 500
assert sum(t["observations"]["scheduled"]["p99"] < 250000 for t in all_runs) == 8
assert sum(t["gets"] for t in all_runs) == 1530000 and sum(t["sets"] for t in all_runs) == 270000
assert sum(t["observations"]["prior"]["ns"] for t in all_runs) == 0
