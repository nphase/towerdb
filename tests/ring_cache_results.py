# SPDX-License-Identifier: BUSL-1.1
"""Reject mixed cache policies, missing control runs and warm recovery."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from cycle_report import validate
from ring_cache_report import compare, inspect, report


def reject(fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except ValueError:
        return
    raise AssertionError("incorrect cache evidence accepted")


rows = [json.loads(line) for line in (repo/"docs/results/docker-ring-cache.jsonl").read_text().splitlines()]
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo/"docs/ring-cache.md").read_text()
for i, row in enumerate(rows):
    assert row["checked"] == 58000 and row["SET"]["samples"] == 144000
    m = row["info"]
    assert (m["trial_pages_read"] == 0) == (i in (0, 3))
    assert (sum(o["async_gets"] for o in m["owners"]) == 0) == (i in (0, 3))
reject(compare, rows[:-1])
reject(compare, [rows[1], rows[0], *rows[2:]])
reject(validate, rows[0], local_maintenance=True)
reject(validate, rows[0], ring_cache=True)
reject(inspect, rows[1], 10, True)
reject(inspect, dict(rows[0], reopened_cache_mib=496), 10, True)
bad = deepcopy(rows[0])
bad["info"]["owners"][0]["probe_reads"] = 1
reject(inspect, bad, 10, True)
bad = deepcopy(rows[0])
bad["info"]["trial_pages_read"] = 1
reject(inspect, bad, 10, True)
bad = deepcopy(rows[0])
bad["info"]["owners"][0]["async_gets"] += 1
bad["info"]["owners"][0]["cached_gets"] -= 1
reject(inspect, bad, 10, True)
