# SPDX-License-Identifier: BUSL-1.1
"""Reject incomplete recovery, incorrect placement and mismatched reply experiments."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from slot_report import report, validate_suite


def reject(rows):
    try:
        validate_suite(rows)
    except ValueError:
        return
    raise AssertionError("invalid reply slot comparison accepted")


rows = list(map(json.loads, (repo/"docs/results/docker-reply-slots.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as out:
    report(rows)
article = (repo/"docs/reply-slots.md").read_text()
for table in out.getvalue().strip().split("\n\n"):
    assert table in article
reject(rows[:-1])
reject(rows[::-1])
for index, field, value in (
        (0, "forwarded", 3072), (1, "slots", 2), (4, "digest", "different"), (4, "slots", 1),
        (5, "slots", 27), (6, "checked", 7819), (6, "reopened_slots", 1), (7, "refused", 1),
        (8, "expired", 0), (9, "checkpoints", 0), (9, "slots", 80), (10, "get_p99_ns", 0),
        (11, "rejected", 1)):
    changed = deepcopy(rows)
    changed[index][field] = value
    reject(changed)
for index, section, field in ((2, "missing", "gets"), (5, "timing", "blocked_ns"),
                              (8, "deadlines", "late"), (10, "routing", "sockets")):
    changed = deepcopy(rows)
    changed[index][section][field] += 1
    reject(changed)
changed = deepcopy(rows)
counts = changed[9]["routing"]["forwarded"]
counts["to1"] += 1
counts["to2"] -= 1
reject(changed)
