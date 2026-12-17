# SPDX-License-Identifier: BUSL-1.1
"""Recompute the allocator tables and reject mixed or inconsistent trials."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from allocator_report import EMPTY, METER, POLL, TIMED, report

doc = (repo / "docs/allocator.md").read_text()
for batch in ("allocator", "allocator-repeat"):
    archived = repo / f"docs/results/docker-{batch}.jsonl"
    rows = [json.loads(line) for line in archived.read_text().splitlines()]
    with redirect_stdout(StringIO()) as table:
        report(rows)
    for section in table.getvalue().strip().split("\n\n"):
        assert section in doc
    for r in rows[len(EMPTY):]:
        assert all(("ring_inline_gets" in o) == (batch == "allocator-repeat") for o in r["info"]["owners"])


post = [json.loads(line) for line in (repo/"docs/results/docker-allocator-poll.jsonl").read_text().splitlines()]
assert [r["case"] for r in post] == POLL
with redirect_stdout(StringIO()) as table:
    report(post)
assert table.getvalue().strip() in doc
assert all("ring_inline_gets" in o for r in post for o in r["info"]["owners"])
assert sum(r["LOAD"]["completed"] for r in post) == 1_536_000
assert sum(r["LOAD"]["in_window"] for r in post) == 1_535_976
assert min(r["GET"]["rtt_p99_ns"] for r in post) > 600_000

poll = [json.loads(line) for line in (repo/"docs/results/docker-poll-alloc.jsonl").read_text().splitlines()]
assert [r["loop"] for r in poll] == ["Original", "Retained vector"]
for r in poll:
    assert len(r["get_ns"]) == 8 and min(r["get_ns"]) >= 45_000_000 and r["turns"] > 0
    assert (f"| {r['loop']} | {r['turns']:,} | {r['calls']:,} | {r['requested']:,} | "
            f"{r['free_calls']:,} |") in doc
assert poll[0]["calls"] > poll[0]["turns"] and 0 < poll[1]["calls"] < poll[1]["turns"]


def reject(data):
    with redirect_stdout(StringIO()):
        try:
            report(data)
        except ValueError:
            return
    raise AssertionError("incorrect allocator trial accepted")


reject(post[:-1])
reject(rows[:-1])
for label, path, value in [
    (EMPTY[0], ("keys",), 1),
    (EMPTY[2], ("memory", "VmRSS"), 0),
    (METER[0], ("meter", "wide_cross"), 9999999),
    (METER[1], ("meter", "cross_bytes"), 1),
    (METER[2], ("info", "owners", 2, "loans"), 0),
    (TIMED[0], ("meter",), {}),
    (TIMED[1], ("info", "reuse_replies"), 0),
    (TIMED[1], ("info", "owners", 0, "ring_inline_gets"), 192000),
    (TIMED[2], ("reopened",), 0),
    (TIMED[3], ("info", "storage_refusals"), 1),
    (TIMED[4], ("windows", 2, "gets"), 1),
    (TIMED[5], ("loaded", "VmHWM"), 0),
    (TIMED[-1], ("plan", "hot_keys"), 128),
]:
    data = deepcopy(rows)
    row = next(r for r in data if r["case"] == label)
    for k in path[:-1]:
        row = row[k]
    row[path[-1]] = value
    reject(data)
