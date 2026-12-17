# SPDX-License-Identifier: BUSL-1.1
"""Reconcile both policies and verify that the published tables match the raw results."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from prefix_report import mixed, burst


def replay(name, report):
    source = repo / f"docs/results/docker-prefix{name}.jsonl"
    rows = list(map(json.loads, source.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        report(rows)
    assert table.getvalue().strip() in (repo / "docs/prefix.md").read_text()
    return rows


def reject(report, rows, path, value):
    data = deepcopy(rows)
    node = data
    for field in path[:-1]:
        node = node[field]
    node[path[-1]] = value
    with redirect_stdout(StringIO()):
        try:
            report(data)
        except ValueError:
            return
    raise AssertionError(f"corrupt result accepted at {path}")


timed = replay("", mixed)
bursts = replay("-burst", burst)
for r in bursts:
    scaled = r["info"]["scale_reclaim"]
    assert len(r["refused"]) == r["info"]["ring_limit_hits"] == (0 if scaled else 4)
    assert r["info"]["ring_scaled_slices"] == (84 if scaled else 0)
hot = timed[4]["info"]["owners"][1]
assert hot["storage_refusals"] == hot["ring_limit_hits"] == 2
assert sum(r["CAPACITY"]["refused"] for r in timed) == 2
assert all(r["GET"]["p99_ns"] >= 250000 for r in timed)
for path, v in [
    ((0, "info", "scale_reclaim"), 1),
    ((1, "info", "owners", 2, "ring_early_slices"), 1000000),
    ((2, "info", "owners", 2, "ring_async_extents"), 0),
    ((3, "info", "owners", 0, "ring_scaled_slices"), 1),
    ((4, "info", "owners", 1, "ring_limit_hits"), 3),
    ((5, "windows", 0, "sets"), 0),
    ((6, "info", "owners", 1, "key_limit_refusals"), 1),
    ((7, "checked"), 4607),
]:
    reject(mixed, timed, path, v)
for path, v in [
    ((0, "refused"), [[1, 2]] * 4),
    ((1, "info", "ring_limit_hits"), 1),
    ((2, "info", "pages_written"), 1),
    ((3, "info", "ring_scaled_slices"), 1),
    ((4, "seastar"), 0),
    ((5, "latest", 0), 19),
    ((6, "reopened"), 0),
    ((7, "info", "logical_bytes"), 1),
]:
    reject(burst, bursts, path, v)
