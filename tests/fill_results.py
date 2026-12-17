# SPDX-License-Identifier: BUSL-1.1
"""Keep refusal counts separate from successful writes and balance both banks."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from fill_report import STEPS, report, validate


def reject(fn, data):
    with redirect_stdout(StringIO()):
        try:
            fn(data)
        except ValueError:
            return
    raise AssertionError("incorrect capacity record accepted")


rows = list(map(json.loads, (repo / "docs/results/docker-fill.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo / "docs/fill.md").read_text()
reject(report, rows[1:])
r = next(row for row in rows if row["CAPACITY"]["refused"])
s = r["info"]
s["storage_refusals"] = r["CAPACITY"]["refused"]
validate(r)
for item, key, wrong in (
    (s, "storage_refusals", 0), (r, "status", 0), (r["LOAD"], "completed", 192000),
    (r["SET"], "samples", 28878), (r["CAPACITY"], "refused", 0), (r["plan"], "key_bytes", 255),
    (r["REFUSED"], "samples", 0), (s, "rejected_commands", 1), (s, "checkpoint_bank_pages", 8192),
    (s, "pages_written", s["pages_written"]-1), (s, "logical_bytes", s["logical_bytes"]-1),
    (s, "checkpoint_shadow_pages", s["checkpoint_shadow_pages"]-3),
    (s, "checkpoint_retired_pages", s["checkpoint_retired_pages"]+3),
    (s, "checkpoint_min_free_pages", 8191), (r, "checked", 0), (r, "reopened", r["last_epoch"]-1),
):
    original, item[key] = item[key], wrong
    reject(validate, r)
    item[key] = original

steps = repo / "docs/results/docker-step.jsonl"
if steps.exists():
    trials = list(map(json.loads, steps.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        report(trials, STEPS)
    assert table.getvalue().strip() in (repo / "docs/step.md").read_text()
    first = trials[0]
    for k in ("checkpoint_step_pct", "defer_mirrors", "storage_refusals"):
        before = first["info"][k]
        first["info"][k] = before + 1
        reject(validate, first)
        first["info"][k] = before
    del first["info"]["storage_refusals"]
    reject(validate, first)
