# SPDX-License-Identifier: BUSL-1.1
"""Check loopback progress summaries and overlap calculations."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from progress_report import calibration_report, common_gap, parse, report, validate


def reject(fn, *args):
    try:
        with redirect_stdout(StringIO()):
            fn(*args)
    except ValueError:
        return
    raise AssertionError("corrupt trace accepted")


def replay(name, fn):
    results = (repo / "docs" / "results" / ("docker-progress" + name + ".jsonl"))
    rows = [json.loads(line) for line in results.read_text().splitlines()]
    with redirect_stdout(StringIO()) as table:
        fn(rows)
    doc = (repo / "docs/progress.md").read_text()
    for part in table.getvalue().strip().split("\n\n"):
        assert part in doc
    return rows


line = ("PROGRESS 0 1 1 2 2 2 1 0 1 0 0 0 0 10000090 80 R 2 40 10000100 20")
assert parse(["ready", line], 1)[0]["reads"] == 1
reject(parse, [line, line], 1)
reject(parse, [line], 2)
reject(parse, [line.replace(" R ", " W ")], 1)
reject(parse, [line.replace(" 40 ", " 20 ")], 1)
reject(parse, [line.replace("10000090", "20000000")], 1)
w = dict(peak_gap_end_ns=25, peak_gap_ns=12, loop=dict(end=22, ns=20),
         clock=dict(gap_end_ns=30, gap_ns=13))
assert common_gap(w) == 5
w["clock"]["gap_ns"] = 8
assert not common_gap(w)
assert not common_gap(dict(w, loop=None))

cal = replay("-cal", calibration_report)
cal[0]["observations"][1]["gap"] = 10
reject(calibration_report, cal)
rows = replay("", report)
passes = [r for r in rows if r["GET"]["p99_ns"] < 250000 and not r["CAPACITY"]["refused"]]
assert len(passes) == 5 and sum(r["owners"] == 4 for r in passes) == 4
assert sum(r["CAPACITY"]["refused"] for r in rows) == 19
assert sum(13_290_000_000 <= r["sampler"]["phase_ns"] <= 13_590_000_000 for r in rows) == 10
windows = [w for r in rows for w in r["windows"]]
assert sum(w["peak_end_ns"] - w["peak_sent_ns"] >= 10_000_000 for w in windows) == 47
assert sum(common_gap(w) >= 10_000_000 for w in windows) == 11
reject(report, rows[1:])
reject(report, list(reversed(rows)))
for path, value in (
        (("owners",), 2), (("recovered",), 16383), (("after", "keys"), 16385),
        (("after", "checkpoints"), 0), (("after", "storage_refusals"), 42),
        (("coverage", 0, "flushes"), 1), (("coverage", 0, "last"), 100),
        (("observed", 0, "reads"), -1), (("observed", 0, "io", "gap"), 0),
        (("observed", 0, "loop", "end"), 2_000_000_000),
        (("windows", 0, "blocked_ns"), -1), (("windows", 0, "peak_gap_ns"), 0),
        (("windows", 0, "clock", "gap_end_ns"), 100_000_000_000),
        (("windows", 0, "io", "end"), 0), (("windows", 0, "peak_get"), 2)):
    row = deepcopy(rows[0])
    cursor = row
    for field in path[:-1]:
        cursor = cursor[field]
    cursor[path[-1]] = value
    reject(validate, row)
