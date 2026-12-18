# SPDX-License-Identifier: BUSL-1.1
"""Require real follower reads, both run orders, and the interrupted attempt."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from clock_bounds import bounds
from cycle_ledger import expires, key_id, requests
from cycle_report import group_probe_order, validate
from group_probe_report import inspect, report


def reject(fn, data):
    try:
        with redirect_stdout(StringIO()):
            fn(data)
    except ValueError:
        return
    raise AssertionError("altered group evidence accepted")


stable = bounds([(1, 200, 3), (10, 209, 15), (22, 221, 26)])
assert stable["forward_ns"] == stable["backward_ns"] == 0
jump = bounds([(1, 10, 3), (5, 23, 8), (9, 14, 11)])
assert jump["forward_ns"] == 6 and jump["backward_ns"] == 10
reject(bounds, [(1, 10, 3), (2, 20, 6)])
data = repo/"docs/results"
interrupted = json.loads((data/"docker-group-probes-interrupted.json").read_text())
control, failed = interrupted["completed"], interrupted["failed"]
validate(control)
assert [control["case"], failed["case"]] == group_probe_order()[:2]
assert control["plan"] == failed["plan"] and control["checked"] == 7820
assert failed["error"] == "latency: benchmark request failed, incomplete results, lane=12 seq=43373 GET premature expiry"
# The lane number in the diagnostic is one-based. The sequence starts at zero.
slot = 43373*20 + 11
assert key_id(slot, 7820) == 3351
writes = [j for j, (key, write) in enumerate(requests(7820, slot+1)) if key == 3351 and write]
assert writes[-1] == 43296*20+11 and expires(writes[-1]+1)
assert (slot-writes[-1])*10**9//16000 == 96_250_000

rows = [json.loads(line) for line in (data/"docker-group-probes.jsonl").read_text().splitlines()]
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo/"docs/group-probes.md").read_text()
reject(report, rows[::-1])
reject(report, rows[:-1])
for field, wrong in [("group_probe_cached", 1), ("group_probe_joins", 2000000),
                     ("group_probe_reads", 2000000), ("joined_sets", 2000000)]:
    bad = deepcopy(rows[1])
    bad["info"]["owners"][0][field] = wrong
    reject(inspect, bad)
for path, field, wrong in [(["info"], "group_probes", 0), (["clocks"], "forward_ns", -1),
                           (["sha256"], "towerd", "f"*64), (["sha256"], "client", rows[0]["sha256"]["client"]),
                           ([], "reopened", 1), ([], "digest", "0"*64), (["plan"], "rate", 10)]:
    bad = deepcopy(rows)
    target = bad[1]
    for k in path:
        target = target[k]
    target[field] = wrong
    reject(report, bad)
