# SPDX-License-Identifier: BUSL-1.1
"""Reject unpaired gaps and duplicated or unaccounted time in an owner pass."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from work_report import FIELDS, breakdown, report, verify


def reject(fn, *args):
    with redirect_stdout(StringIO()):
        try:
            fn(*args)
        except ValueError:
            return
    raise AssertionError("invalid work profile accepted")


def counts(**parts):
    return " ".join(str(parts.get(k, 0)) for k in FIELDS)


calls = counts(sockets=1, progress=1, inbox=1)
small = counts(sockets=50000, progress=200000)
large = counts(sockets=11000000)
# The tuples (owner, start) must be unique even for simultaneous returns.
data = f"""WORK_FIELDS {' '.join(FIELDS)}
OWNER_1 GAP 9 11000009 1000
OWNER_0 GAP 9 250009 3000
WORK 0 9 {small}
WORK 1 9 {large}
WORK_TOTAL 1 1 11000000 {large} {calls}
WORK_TOTAL 0 1 250000 {small} {calls}
WORK_END 2
"""
polls = [dict(gaps=1, total_ns=n, max_ns=n, long_wall_ns=0 if n <= 10**7 else n)
         for n in (250000, 11000000)]
work = breakdown(data, 2)
verify(work, polls)
assert work[0]["dominant"]["progress"] == work[1]["dominant"]["sockets"] == 1
for old, new in (("WORK 0 9", "WORK 1 9"), ("WORK 1 9", "WORK 2 9"),
                 ("WORK 0 9", "GONE 0 9"), ("50000 0 200000", "-50000 0 300000"),
                 ("WORK_TOTAL 1", "WORK_TOTAL 0"), ("WORK_TOTAL 1", "GONE 1"),
                 ("WORK_END 2", "WORK_END 2 extra"), ("progress", "progress drain"),
                 ("WORK_END 2", "WORK_END 1"), ("11000009", "11000010")):
    reject(breakdown, data.replace(old, new), 2)

rows = list(map(json.loads, (repo / "docs/results/docker-work.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo / "docs/work.md").read_text()
reject(report, rows[:-1])
s = rows[1]["work"][0]
for item, key, wrong in ((s, "passes", s["passes"]+1), (s["ns"], "other", s["ns"]["other"]+1),
                         (s["calls"], "progress", 0), (s["calls"], "other", 1),
                         (s["gap_ns"], "command", -1), (s["largest"], "progress", 10**10),
                         (s["dominant"], "other", 10**5), (s["long_ns"], "progress", 1),
                         (rows[1], "work", [s]), (rows[0]["info"], "work_budgets", 0)):
    original, item[key] = item[key], wrong
    reject(report, rows)
    item[key] = original
