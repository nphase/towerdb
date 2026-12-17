# SPDX-License-Identifier: BUSL-1.1
"""Reject unaccounted commands, stale versions and owner attribution errors."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from cycle_report import report, validate


def reject(fn, data):
    try:
        fn(data)
    except ValueError:
        return
    raise AssertionError("incorrect record accepted")


rows = list(map(json.loads, (repo / "docs/results/docker-cycle.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo / "docs/cycle.md").read_text()
reject(report, rows[1:])
r = next(row for row in rows if row["CAPACITY"]["refused"])
m = r["info"]
owner = m["owners"][2]
for item, key in ((r, "checked"), (r["plan"], "churn_ms"), (r["windows"][0], "gets"),
                  (r["CHURN"], "ttl_reads"), (r["CHURN"], "updated_reads"),
                  (r["GET_MISS"], "samples"), (r["GET_HIT_SUM"], "elapsed_ns"),
                  (r["GET_4096"], "samples"), (r["model"][0], "writes"),
                  (m, "storage_refusals"), (m, "commit_generations"), (m, "checkpoints"),
                  (owner, "storage_refusals"), (owner, "joined_sets"), (owner, "saved"),
                  (owner, "expiry_commits"), (owner, "keys")):
    item[key] += 1
    reject(validate, r)
    item[key] -= 1
slot, marker = r["REFUSED_SLOTS"].popitem()
reject(validate, r)
r["REFUSED_SLOTS"]["s1"] = marker  # a GET cannot be refused for capacity
reject(validate, r)
del r["REFUSED_SLOTS"]["s1"]
r["REFUSED_SLOTS"][slot] = marker
r["digest"] = "0"*64
reject(validate, r)
