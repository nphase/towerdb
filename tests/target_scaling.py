# SPDX-License-Identifier: BUSL-1.1
"""Check controller placement, read counts, durable barriers and published tables."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from target_scaling import devices, report, validate


def read(name):
    return [json.loads(line) for line in (repo/"docs/results"/name).read_text().splitlines()]


def reject(call, *args, **kwargs):
    try:
        call(*args, **kwargs)
    except ValueError:
        return
    raise AssertionError("incorrect target trial accepted")


def series(rows, *, plain=False):
    with redirect_stdout(StringIO()) as table:
        report(rows, plain=plain)
    assert table.getvalue().strip() in (repo/"docs/target-cores.md").read_text()
    for r in rows:
        assert r["status"] == 0 and not any(r["verify_writes"])
        assert r["reopened"] == r["end"]["commit_generations"]
        assert devices(r)[2] == 2*(r["reopened"] - r["before"]["commit_generations"])
        assert all(w["p99_ns"] >= 250_000 for w in r["windows"])


data = read("docker-target-cores.jsonl")
series(data)
reject(report, data[::-1])
reject(validate, data[0], plain=True)
for path, field, wrong in [
    (["opening", "groups", 0], "current_io_qpairs", 0),
    (["opening", "groups", 1], "cpu", 2),
    (["closed", "groups", 1], "name", "replacement"),
    (["closed", "groups", 2], "completed_nvme_io", 0),
    (["closed", "groups", 3], "pending_bdev_io", 1),
    (["closed", "write_latency_ticks"], 0, 0),
    (["closed"], "tick_rate", 0),
    (["closed", "num_write_ops"], 1, 10**9),
    (["opening", "num_write_ops"], 1, 1),
    ([], "target_cores", 1),
]:
    broken = deepcopy(data[1])
    target = broken
    for part in path:
        target = target[part]
    target[field] = wrong
    reject(devices, broken)
