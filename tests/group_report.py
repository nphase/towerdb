# SPDX-License-Identifier: BUSL-1.1
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from group_report import report

rows = [json.loads(s) for s in (root / "docs/results/docker-groups.jsonl").read_text().splitlines()]
out = StringIO()
with redirect_stdout(out):
    report(rows)
assert out.getvalue().strip() in (root / "docs/stalls.md").read_text()
for i, field, value in [(0, "async_commits", 0), (0, "shared_commits", 1), (1, "largest_shared_commit", 9),
                        (2, "joined_sets", 999999), (3, "rejected_commands", 1), (4, "group_sets", 8)]:
    changed = deepcopy(rows)
    changed[i][field] = value
    try:
        with redirect_stdout(StringIO()):
            report(changed)
    except ValueError:
        continue
    raise AssertionError(f"accepted invalid {field}")
