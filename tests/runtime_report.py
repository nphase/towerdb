# SPDX-License-Identifier: BUSL-1.1
"""Reject incomplete and mismatched comparisons even without a Seastar build."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from runtime_report import report

rows = [json.loads(line) for line in (root / "docs/results/docker-runtime.jsonl").read_text().splitlines()]
out = StringIO()
with redirect_stdout(out):
    report(rows)
assert out.getvalue().strip() in (root / "docs/runtime.md").read_text()
for i, section, metric, value in [
    (1, None, "engine", "native"), (3, "info", "cache_page_hits", 1),
    (4, "info", "cache_page_misses", 1), (6, "info", "pages_written", 513),
    (9, None, "reopened_by", "seastar"), (10, "info", "durability", "buffered"),
    (12, "plan", "hot_keys", 64), (14, "info", "rejected_commands", 1),
    (15, "info", "async_commits", 9456), (17, "info", "checkpoints", 0),
    (18, "GET_SUM", "rtt_ns", -1), (19, None, "checked", 4095),
    (21, "LOAD", "completed", 127999), (22, None, "ticks", 0),
    (23, "info", "async_read_peak", 9)
]:
    changed = deepcopy(rows)
    target = changed[i] if section is None else changed[i][section]
    target[metric] = value
    try:
        with redirect_stdout(StringIO()):
            report(changed)
    except ValueError:
        continue
    raise AssertionError(f"accepted invalid {metric}")
