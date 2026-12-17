# SPDX-License-Identifier: BUSL-1.1
"""Reject CPU, reply, drain, shutdown and restart mismatches in the local fixture."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from contention_report import report, validate


def reject(fn, data):
    try:
        fn(data)
    except ValueError:
        return
    raise AssertionError("invalid trial accepted")


rows = list(map(json.loads, (repo / "docs/results/docker-contention.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo/"docs/contention.md").read_text()
reject(report, rows[::-1])
reject(report, rows[:-1])
for group, key, wrong in (
    ("info", "async_appends", 0), ("info", "async_probes", 0),
    ("info", "storage_refusals", 1), ("info", "rejected_commands", 1),
    ("GET", "samples", 0), ("SET", "samples", 0), ("LOAD", "drain_ns", 10**15),
    ("DISPATCH", "blocked_ns", -1), ("DISPATCH", "other_ns", 10**17),
    ("shutdown", "cpus", []), ("shutdown", "peer_ticks", []),
    ("shutdown", "peer_ticks", [0]), ("shutdown", "active_ns", 1),
    ("shutdown", "running", False), ("shutdown", "exit", -9),
    ("shutdown", "shutdown_ns", 12_000_000_001)
):
    bad = deepcopy(rows[1])
    bad[group][key] = wrong
    reject(validate, bad)
for key in ("probe_reads", "append_extents", "joined_sets"):
    bad = deepcopy(rows[1])
    bad["info"]["owners"][0][key] = 0 if key != "joined_sets" else 192000
    reject(validate, bad)
bad = deepcopy(rows[0])
bad["checked"] -= 1
reject(validate, bad)

# Distinguish an observed in-progress disconnect from an ordinary clean stop.
events = (repo / "docs/results/docker-contended-shutdown.txt").read_text().splitlines()
assert len(events) == 4
for i, (name, cpus) in enumerate((("alone", []), ("shared", [1, 2, 10, 11]))):
    tag, case, raw = events[2*i].split(" ", 2)
    assert tag == "SHUTDOWN" and case == "stop-" + name
    entry = json.loads(raw)
    assert entry["cpus"] == cpus and len(entry["peer_ticks"]) == len(cpus)
    assert all(t > 0 for t in entry["peer_ticks"]) and entry["running"]
    tag, case, *parts = events[2*i+1].split()
    assert tag == "DRAIN" and case == name
    row = {k: int(v) for k, v in (part.split("=") for part in parts)}
    assert 0 < row["disconnect_ns"] < 300_000_000 and row["pending"] == 4
    assert row["replies"] == 0 and 3 <= row["remote"] <= 4 and row["verified"] == 8
    assert row["exit"] == entry["exit"] == 0
    assert 0 < row["shutdown_ns"] == entry["shutdown_ns"] < 12_000_000_000
