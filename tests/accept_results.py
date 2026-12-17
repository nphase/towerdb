# SPDX-License-Identifier: BUSL-1.1
"""Reject listener, phase, CPU and lane inconsistencies in retained runs."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from accept_report import report

rows = [json.loads(line) for line in (repo / "docs/results/docker-accept.jsonl").read_text().splitlines()]
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo / "docs/accept.md").read_text()
rotation = rows[5]["trace"]
active = next(l["later_start"] for l in rotation["lanes"] if l["later_start"])
for obj, key, wrong in [
    (rows[0]["info"], "rotate_accept", 1),
    (rows[0]["info"], "accepted", [15, 3]),
    (rows[1]["info"], "accepted", [10, 7]),
    (rows[1], "hz", 0),
    (rows[5]["info"]["owners"][0], "cpu", 3),
    (rotation["lanes"][0], "origin", rotation["lanes"][1]["origin"]),
    (rotation["polling"][0], "gaps", -1),
    (rotation["windows"][0], "elapsed", 0),
    (rotation["windows"][3], "late", 32001),
    (rotation["windows"][2], "p99", -1),
    (active, "seq", 1999)
]:
    old, obj[key] = obj[key], wrong
    try:
        with redirect_stdout(StringIO()):
            report(rows)
    except ValueError:
        obj[key] = old
        continue
    raise AssertionError(f"accepted invalid {key}")
