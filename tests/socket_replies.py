# SPDX-License-Identifier: BUSL-1.1
"""Validate the archived pilot and both complete comparisons."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from reply_report import report, validate


def reject(fn, value):
    try:
        fn(value)
    except ValueError:
        return
    raise AssertionError("invalid send comparison accepted")


article = (root/"docs/socket-replies.md").read_text()
for name in ("docker-socket-replies", "docker-socket-replies-pilot", "docker-socket-light"):
    rows = list(map(json.loads, (root/f"docs/results/{name}.jsonl").read_text().splitlines()))
    with redirect_stdout(StringIO()) as out:
        report(rows)
    assert out.getvalue().strip() in article
    reject(report, rows[:-1])
    reject(report, rows[::-1])
    reject(report, [dict(rows[0], digest="changed")]+rows[1:])
    reject(validate, dict(rows[1], reopened_early_replies=1))
    for r in rows:
        changed = deepcopy(r)
        changed["info"]["early_replies"] ^= 1
        reject(validate, changed)
    for field, value in (("early_forwarded", 10**9), ("early_local", -1), ("early_failed", 1)):
        changed = deepcopy(rows[1])
        changed["info"]["owners"][0][field] = value
        reject(validate, changed)
    changed = deepcopy(rows[0])
    changed["info"]["owners"][0]["early_partial"] = 1
    reject(validate, changed)
    for field in ("early_local", "early_forwarded"):
        changed = deepcopy(rows[2])
        for o in changed["info"]["owners"]:
            o[field] = 0
        reject(validate, changed)
