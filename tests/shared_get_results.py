# SPDX-License-Identifier: BUSL-1.1
"""Match cross-runtime socket checks, physical transfers, workload and restarts."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from shared_get_report import load, table, validate


def reject(row):
    try:
        validate(row)
    except ValueError:
        return
    raise AssertionError("inconsistent read-sharing evidence accepted")


data = repo/"docs/results"
sockets = list(map(json.loads, (data/"docker-shared-sockets.jsonl").read_text().splitlines()))
assert len(sockets) == 8
for i, row in enumerate(sockets):
    runtime, other = ("native", "seastar") if i % 2 == 0 else ("seastar", "native")
    enabled = i//2 in (1, 2)
    assert row == dict(runtime=runtime, enabled=enabled, followers=7*enabled, pages=9 if enabled else 30,
                       verified=1, old_replies=6, new_replies=1, detached=2, reopened=other)

rows = load(data/"docker-shared-gets.jsonl")
assert len(rows) == 32 and sum(row["checked"] for row in rows) == 65536
assert sum(row["LOAD"]["completed"] for row in rows) == 2048000
assert sum(row["SET"]["samples"] for row in rows) == 306624
assert "\n".join(table(rows)) in (repo/"docs/shared-gets.md").read_text()
assert all(bool(validate(row)) == bool(row["info"]["share_gets"]) for row in rows)
assert [validate(r) for r in rows[:4]] == [0, 35905, 36722, 0]
assert [validate(r) for r in rows[12:16]] == [50, 0, 0, 56]
for section, field in (("device", "num_read_ops"), ("device", "num_write_ops"),
                       ("device", "bytes_read"), ("device", "bytes_written"),
                       ("pages", "pages_read"), ("pages", "commit_generations"),
                       ("info", "keys"), ("info", "storage_refusals"), ("info", "share_gets"),
                       ("info", "poll_us"), ("info", "seastar"), ("plan", "hot_keys"),
                       ("LOAD", "completed"), ("GET", "samples")):
    bad = deepcopy(rows[1])
    bad[section][field] += 1
    reject(bad)
for field in ("shared_gets", "shared_get_pages", "async_gets", "joined_sets", "probe_reads"):
    bad = deepcopy(rows[1])
    bad["info"]["owners"][1][field] += 1
    reject(bad)
for field in ("checked", "reopened", "seastar_reopen", "markers"):
    bad = deepcopy(rows[1])
    bad[field] += 1
    reject(bad)
bad = deepcopy(rows[0])
bad["info"]["owners"][0].update(shared_gets=0, shared_get_pages=0)
reject(bad)
