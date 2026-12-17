# SPDX-License-Identifier: BUSL-1.1
"""Reproduce the expiry tables and reject damaged or mixed-schedule data."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from expiry_report import report, validate


def reject(fn, data):
    try:
        fn(data)
    except ValueError:
        return
    raise AssertionError("invalid expiry result accepted")


path = repo / "docs/results/docker-expiry.jsonl"
rows = list(map(json.loads, path.read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo / "docs/expiry.md").read_text()
reject(report, rows[:-1])
reject(report, rows[::-1])
for row in rows:
    for key in ("owners", "budget", "limit", "recovered", "absent", "start_ns"):
        bad = deepcopy(row)
        bad[key] += 10**12
        reject(validate, bad)
    for section, key in (("GET", "samples"), ("SET", "samples"), ("plan", "rate"),
                         ("LOAD", "completed"), ("CAPACITY", "refused"),
                         ("final", "storage_refusals"), ("final", "logical_bytes")):
        bad = deepcopy(row)
        bad[section][key] += 1
        reject(validate, bad)
    for key in ("latest_ns", "first_ns", "target_ns", "interleaves", "checkpoints"):
        bad = deepcopy(row)
        bad["turns"][1][key] += 10**12
        reject(validate, bad)
    for key in ("counts", "released_ns", "miss_ns", "history"):
        bad = deepcopy(row)
        bad["turns"][2][key].pop()
        reject(validate, bad)
    bad = deepcopy(row)
    bad["turns"][0]["history"][-1][1][0] = 1
    reject(validate, bad)
    bad = deepcopy(row)
    bad["windows"][-1]["backlog"] += 1
    reject(validate, bad)
