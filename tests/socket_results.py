# SPDX-License-Identifier: BUSL-1.1
"""Replay each client schedule and verify that both orders appear in the report."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from socket_scaling import counters, report, validate
from target_scaling import devices


def reject(call, *args):
    try:
        call(*args)
    except ValueError:
        return
    raise AssertionError("incorrect client comparison accepted")


source = repo/"docs/results/docker-socket-count.jsonl"
rows = [json.loads(line) for line in source.read_text().splitlines()]
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo/"docs/socket-count.md").read_text()
for row in rows:
    commits = row["end"]["commit_generations"] - row["before"]["commit_generations"]
    assert devices(row)[2] == 2*commits
    assert row["reopened"] == row["end"]["commit_generations"]
    assert row["verify_writes"] == [0]*4
reject(report, rows[1:])
reject(report, rows[:3] + rows[3:][::-1])
for key in ("gets", "sets"):
    # Preserve the totals but move one entry to the wrong connection.
    bad = deepcopy(rows[2])
    bad["STREAM"][key+"0"] += 1
    bad["STREAM"][key+"1"] -= 1
    reject(counters, bad)
for path, field, wrong in [
    (["plan"], "key_lanes", 40),
    (["plan"], "clients", 20),
    (["plan"], "rate", 6000),
    (["plan"], "poll_workers", 4),
    ([], "owner_recording", True),
    ([], "target_cores", 1),
    (["DISPATCH"], "blocked_ns", 0),
    (["windows", 0], "late", 3001),
]:
    bad = deepcopy(rows[1])
    target = bad
    for part in path:
        target = target[part]
    target[field] = wrong
    reject(validate, bad)
