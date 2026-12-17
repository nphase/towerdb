# SPDX-License-Identifier: BUSL-1.1
"""Keep the tables tied to complete trials and reject inconsistent route summaries."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from route_report import report

rows = [json.loads(line) for line in (repo / "docs/results/docker-routes.jsonl").read_text().splitlines()]
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo / "docs/routes.md").read_text()
trace = rows[0]["trace"]
lane = next(l for l in trace["lanes"] if l["peak_start"])
for obj, key, bad in [
    (rows[1], "case", rows[0]["case"]),
    (rows[2], "checked", 4095),
    (rows[0]["info"], "rejected_commands", 1),
    (rows[0]["plan"], "rate", 31000),
    (trace, "paired", 191999),
    (trace, "forwarded", [0, 0]),
    (trace["groups"]["local_get"]["sum_ns"], "inbox", 5),
    (trace["groups"]["remote_get"]["sum_ns"], "send", -1),
    (lane["peak_start"], "return_gap", 10**12),
    (lane["peak_start"], "elapsed", 1),
    (lane, "peak_seq", 11999),
    (lane, "first_block", None)
]:
    old, obj[key] = obj[key], bad
    try:
        with redirect_stdout(StringIO()):
            report(rows)
    except ValueError:
        obj[key] = old
        continue
    raise AssertionError(f"accepted invalid {key}")
