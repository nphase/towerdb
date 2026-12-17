# SPDX-License-Identifier: BUSL-1.1
"""Reject incomplete or inconsistent saved transport comparisons."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from proxy_report import report

rows = [json.loads(line) for line in (root / "docs/results/docker-proxy.jsonl").read_text().splitlines()]
out = StringIO()
with redirect_stdout(out):
    report(rows)
assert out.getvalue().strip() in (root / "docs/stalls.md").read_text()
for wrong in range(6):
    changed = deepcopy(rows)
    if wrong == 0:
        changed.pop()
    elif wrong == 1:
        changed[1]["backend"]["econ"] += 1
    elif wrong == 2:
        changed[2]["rejected_commands"] += 1
    elif wrong == 3:
        changed[0]["GET"]["samples"] -= 1
    elif wrong == 4:
        changed[-1]["trace"]["load"]["completed"] -= 1
    else:
        changed[0], changed[1] = changed[1], changed[0]
    try:
        with redirect_stdout(StringIO()):
            report(changed)
    except ValueError:
        continue
    raise AssertionError("accepted invalid transport data")


rows = [json.loads(line) for line in (root / "docs/results/docker-loopback.jsonl").read_text().splitlines()]
out = StringIO()
with redirect_stdout(out):
    report(rows, loopback=True)
assert out.getvalue().strip() in (root / "docs/stalls.md").read_text()
for wrong in range(7):
    changed = deepcopy(rows)
    parts = changed[0]["trace"]["loopback"]
    if wrong == 0:
        parts["counts"]["combined"] += 1
    elif wrong == 1:
        parts["sum_ns"]["before"] -= 1
    elif wrong == 2:
        parts["overlaps"] = -1
    elif wrong == 3:
        parts["p99_ns"]["server"] = changed[0]["GET"]["max_ns"] + 1
    elif wrong == 4:
        changed.pop()
    elif wrong == 5:
        changed[8]["trace"]["loopback"]["onset_ns"]["after"] += 1
    else:
        changed.reverse()
    try:
        with redirect_stdout(StringIO()):
            report(changed, loopback=True)
    except ValueError:
        continue
    raise AssertionError("accepted invalid loopback comparison")
