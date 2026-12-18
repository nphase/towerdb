# SPDX-License-Identifier: BUSL-1.1
"""Check exact ranks, histogram clipping, tied intervals and historical results."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from deadline_report import compare, report
from stream_check import DeadlineCounts, meets_deadline


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("contradictory timing accepted")


assert meets_deadline(100, 1, 250111, 300000)
assert meets_deadline(100, 1, 250007, 250007)
assert meets_deadline(101, 1, 249855, 300000)
assert not meets_deadline(99, 1, 250000, 250000)
assert not meets_deadline(100, 2, 250111, 300000)
assert not meets_deadline(101, 2, 250111, 300000)
for args in ((0, 0, 0, 0), (100, 0, 249855, 250000), (100, 1, 250112, 300000),
             (99, 1, 249855, 250100), (100, 2, 249855, 300000), (100, 101, 300000, 300000)):
    reject(meets_deadline, *args)

d = DeadlineCounts()
for i, late in enumerate([2, 3, 0, 3, 2, 0, 0, 0, 0, 0], 1):
    w = dict(second=i, gets=100, late=late, p99_ns=300000 if late else 200000,
             max_ns=300000 if late else 200000)
    d.add(w)
s = d.summary(dict(samples=1000, p99_ns=200000, max_ns=300000))
assert s["meets_get_p99"] and s["late"] == s["allowed_late"] == 10
assert s["missed_seconds"] == 4 and s["longest_miss_seconds"] == 2
assert s["first_longest_start"] == 1 and s["worst_second"] == 2
reject(d.summary, dict(samples=999, p99_ns=200000, max_ns=300000))
reject(d.add, w)
row = json.loads((repo/"docs/results/docker-cycle-ownerwatch.jsonl").read_text())
assert sum(w["p99_ns"] >= 250000 for w in row["windows"]) == 43
assert compare(row)["missed_seconds"] == 42
window = row["windows"][254]
assert window["late"] == 136 and window["p99_ns"] == 250111
window["p99_ns"] += 1
reject(compare, row)
with redirect_stdout(StringIO()) as table:
    report()
assert table.getvalue().strip() in (repo/"docs/deadlines.md").read_text()
