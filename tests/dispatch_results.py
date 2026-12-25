# SPDX-License-Identifier: BUSL-1.1
"""Recreate the tables and reject mismatched schedules, dispatch and window totals."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from dispatch_report import report, split, validate
from watch_report import match
from clock_control import report as control_report
import paired_clocks


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("incorrect dispatch evidence accepted")


reject(split, 50, 80, 60, 75, 86, 90, 10, False)
reject(split, 50, 30, 35, 40, 45, 70, 10, False)
reject(split, 50, 30, 35, 40, 60, 70, 10, True)

doc = (repo / "docs/client-pacing.md").read_text()
minutes = []
for series in ("drivers", "drivers-repeat", "dispatch", "steady", "ramp", "watch"):
    path = repo / f"docs/results/docker-{series}.jsonl"
    rows = list(map(json.loads, path.read_text().splitlines()))
    suite = series.split("-")[0]
    with redirect_stdout(StringIO()) as table:
        report(suite, rows)
    assert table.getvalue().strip() in doc
    reject(report, suite, rows[::-1])
    reject(report, suite, rows[:-1])
    if suite in ("steady", "watch"):
        minutes.extend(rows)
    for row in rows:
        for field in ("poll_workers", "seconds", "rate", "trace_dispatch", "windows"):
            bad = deepcopy(row)
            bad["plan"][field] = row["plan"].get(field, 0) + 1
            reject(validate, bad)
        if suite == "dispatch":
            for group, field in (("all", "timer"), ("all", "prepare"), ("all", "after_get"),
                                 ("late", "samples"), ("late", "rtt"), ("late", "blocked")):
                bad = deepcopy(row)
                bad["timing"][group][field] += 10**16
                reject(validate, bad)
            bad = deepcopy(row)
            del bad["timing"]
            reject(validate, bad)
        if suite == "watch":
            # Check the documented overlap on the retained trials only.
            s = row["sampler"]
            peak = max(row["windows"], key=lambda w: w["peak_end_ns"] - w["peak_sent_ns"])
            assert peak["peak_get"] == 0
            assert peak["peak_sent_ns"] < s["offset_ns"] + s["gap_ns"]
            assert s["offset_ns"] < peak["peak_end_ns"]
            assert 13_250_000_000 <= s["phase_ns"] <= 13_550_000_000
            for key in ("stalls", "offset_ns", "gap_ns", "phase_ns", "samples"):
                bad = deepcopy(row)
                bad["sampler"][key] = -1
                reject(validate, bad)
            for key in ("phase_ns", "begin_ns", "end_ns", "steps", "gap_ns", "target", "server", "client"):
                bad = deepcopy(row)
                bad["windows"][0]["clock"][key] = -1 if key != "begin_ns" else 10**14
                reject(validate, bad)
            for key in ("peak_due_ns", "peak_sent_ns", "peak_end_ns", "peak_get"):
                bad = deepcopy(row)
                bad["windows"][0][key] = -1
                reject(validate, bad)
        if suite in ("steady", "ramp", "watch"):
            for field in ("gets", "sets", "refused", "late", "backlog", "max_ns",
                          "p99_ns", "set_p99_ns", "second"):
                bad = deepcopy(row)
                bad["windows"][0][field] += 10**16
                reject(validate, bad)
            bad = deepcopy(row)
            bad["windows"][-1]["backlog"] += 1
            reject(validate, bad)
            bad["windows"].pop()
            reject(validate, bad)


assert len(minutes) == 8
assert sum(r["LOAD"]["completed"] for r in minutes) == 15_360_000
assert all(r["GET"]["rtt_p99_ns"] < 250000 <= r["GET"]["p99_ns"] for r in minutes)
assert sum(w["p99_ns"] < 250000 and not w["refused"]
           for r in minutes for w in r["windows"]) == 420

# The middle sample straddles the first send. Neither of its readings
# alone bounds the exchange. Require a fully preceding and following sample.
raw = ["1 1 0 0 0 2", "98 98 20 80 40 104", "116 116 40 160 80 119",
       "60000000100 60000000100 60 240 120 60000000101"]
test = {"start_ns": 100, "windows": [{"peak_sent_ns": 2, "peak_end_ns": 14}]}
for invalid in (raw[1:], raw[:-1], raw[:2] + raw[1:]):
    reject(match, invalid, deepcopy(test))
timed = deepcopy(test)
match(raw, timed, keep_gap_end=True)
assert timed["windows"][0]["clock"].pop("gap_end_ns") == -2
match(raw, test)
assert timed == test
assert test["windows"][0]["clock"] == dict(begin_ns=-99, end_ns=19, phase_ns=1,
                                          steps=2, gap_ns=97, target=40, server=160, client=80)

control = repo / "docs/results/docker-clock-control.jsonl"
rows = list(map(json.loads, control.read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    control_report(rows)
    assert all(13_320_000_000 <= r["phase_ns"] <= 13_410_000_000 for r in rows)
    assert table.getvalue().strip() in doc
    reject(control_report, rows[::-1])
    reject(control_report, rows[:-1])
    for key in ("phase_ns", "peak_ns", "offset_ns", "samples", "stalls"):
        bad = deepcopy(rows)
        bad[0][key] = -1
        reject(control_report, bad)

with redirect_stdout(StringIO()) as table:
    host,guest = paired_clocks.report()
assert table.getvalue().strip() in (repo/"docs/continuous.md").read_text()
assert all(abs(row["drift_ns"])<=709000 and row["bracket_ns"]<=108000
           for row in host["data"]+guest["data"])
for label,mode,minute,count,second,band,other in paired_clocks.compare(host,guest):
    if label=="host":
        assert not count and max(float(band),float(other))<10
    else:
        assert 10<=float(second)<11 and float(band)>float(other)
reject(paired_clocks.compare,guest,host)
reject(paired_clocks.compare,host,dict(guest,start=host["start"]+1))
reject(paired_clocks.compare,host,dict(guest,data=guest["data"][:-1]))
for i in range(5):
    bad = deepcopy(host)
    bad["data"][0]["samples"][33][i] = -1
    reject(paired_clocks.compare,bad,guest)
