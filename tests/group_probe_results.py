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
from cycle_ledger import expires, key_id, layout, requests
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
owners = layout(7820)
assert owners[3351] == 3 and owners.count(3) == 1938
writes, deadlines, final_reads = [], {}, []
reads = sets = ttl = misses = 0
for j, (key, write) in enumerate(requests(7820, slot+1)):
    if owners[key] != 3:
        continue
    if write:
        if key == 3351:
            writes.append(j)
        sets += 1
        ttl += expires(j+1)
        deadlines[key] = j//16 + 100 if expires(j+1) else None
    else:
        reads += 1
        deadline = deadlines.get(key)
        misses += deadline is not None and j//16 >= deadline
        if j//16 == slot//16 and deadline is not None:
            final_reads.append(deadline)
assert (reads, sets, ttl, misses) == (183354, 32268, 2014, 10083)
assert writes[-1] == 43296*20+11 and expires(writes[-1]+1)
assert (slot-writes[-1])*10**9//16000 == 96_250_000

# Recompute the final millisecond separately for each wall-clock correction.
# The same owner schedule must give the same visible replies in all four I/O modes.
seen = set()
for line in (data/"expiry-replay.txt").read_text().splitlines():
    r = dict(pair.split("=") for pair in line.split())
    fifo, parallel, jump = (int(r[k]) for k in ("oldest_first", "parallel", "jump_ms"))
    assert (fifo, parallel, jump) not in seen
    seen.add((fifo, parallel, jump))
    outcome = r.pop("watched_get")
    fields = {k: int(v) for k, v in r.items()}
    assert (fields["gets"], fields["writes"], fields["timed"]) == (reads, sets, ttl)
    assert fields["verified"] == owners.count(3)
    assert fields["wall_ms"] == 1000 + slot//16 + jump
    assert fields["expires_ms"] == 1000 + deadlines[3351]
    assert outcome == ("nil" if fields["wall_ms"] >= fields["expires_ms"] else "value")
    extra = sum(slot//16 < deadline <= slot//16 + jump for deadline in final_reads)
    assert fields["misses"] == misses + extra
    assert fields["joins"] > 0 and 0 <= fields["reused"] <= fields["joins"]
    assert bool(fields["reused"]) == bool(parallel)
    assert fields["expiry_commits"] > 0 and fields["clean_commits"] > 0
assert seen == {(f, p, j) for f in (0, 1) for p in (0, 1) for j in (0, 3, 4)}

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
