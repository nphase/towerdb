# SPDX-License-Identifier: BUSL-1.1
"""Prove the two SET intervals are disjoint and check earlier remote clocks and counts."""
from copy import deepcopy
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from lane_replay import Lane
from ssd_priority import BASE, CASES, Overlap, discounts, load, recordings, table, verify


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("incorrect replay accepted")


# SET spends 41 in the queue, 25 in preparation and an overwrite
# probe, then 50 publishing. GET can skip only its own queue.
spans = [0, 0, 41, 5, 20, 1, 2, 4, 43, 0, 0, 0, 0]
write = discounts((1, 0, 2), 120, spans)
assert write == (0, 20, 41, 50, 91, 0, 41)
read = discounts((1, 1, 1), 40, [0, 0, 9, 0, 0, 21]+[0]*7)
assert read == (0, 0, 0, 0, 0, 9, 9)
reject(discounts, (1, 0, 2), 115, spans)
reject(discounts, (1, 0, 1), 120, spans[:-1])
reject(discounts, (1, 0, 2), 120, [-1]+spans[1:])
lane = Lane(BASE)
lane.advance_by(0, 10, 130, write)
# The next exchange starts 5 after the first reply. Preserve that cost
# even when the owner could have responded before the GET was due.
times = lane.advance_by(55, 135, 175, read)
assert times == [(120, 75), (100, 55), (79, 34), (70, 25), (45, 0), (111, 75), (70, 34)]

# Owner-local queue runs from 9 to 50. Clip both sides, charge
# foreground first and leave one nanosecond unclassified.
overlap = Overlap.__new__(Overlap)
overlap.index = [([(6, 16), (40, 62)], [16, 62], [(16, 20, 1), (21, 40, 5)], [20, 40])]
overlap.active, overlap.stages = 0, [0]*8
request = [0]*19
request[2], request[5], request[6] = 2, 9, 50
assert overlap.savings(request, 120, spans) == write + (17, 4, 19)
assert overlap.active == 17 and overlap.stages == [0, 4, 0, 0, 0, 19, 0, 0]
request[5], request[16] = 1, 9
assert overlap.savings(request, 120, spans) == write + (17, 4, 19)

results = load(repo/"docs/results/gce-ssd-priority.jsonl")
assert "\n".join(table(results)) in (repo/"docs/lane-replay.md").read_text()
trial = recordings("maintenance")[0]
for key in CASES:
    bad = deepcopy(results[0])
    del bad["scenarios"][key]
    reject(verify, bad, trial)
for field in ("case", "trace_sha256", "client_sha256", "observer_sha256"):
    bad = deepcopy(results[0])
    bad[field] += "!"
    reject(verify, bad, trial)
bad = deepcopy(results[0])
bad["maintenance"][0] += 1
reject(verify, bad, trial)
for key in ("set_queue", "set_publication", "get_queue", "foreground", "cleaning", "expiry"):
    bad = deepcopy(results[0])
    bad["scenarios"][key]["elapsed_ns"] -= 1
    reject(verify, bad, trial)
bad = deepcopy(results[0])
bad["scenarios"]["half_set_queue"]["p99_ns"] = 0
reject(verify, bad, trial)

# Only the twelve uncached recordings enter the deadline fraction.
old, rotated, resident = [], [], []
all_trials = [item for suite in ("maintenance", "commands", "rotation", "cache") for item in recordings(suite)]
for result, item in zip(results, all_trials, strict=True):
    info = item["row"]["info"]
    scenarios = result["scenarios"]
    if info["cache_mib"]:
        resident.append(scenarios)
    elif info.get("scratch_descriptor_pages", 2) == 2:
        old.append(scenarios)
    else:
        assert info["scratch_descriptor_pages"] == 512
        rotated.append(scenarios)
assert (len(old), len(rotated), len(resident)) == (8, 4, 2)
assert sum(x["no_queue"]["late"] for x in old+rotated) == 8924871
assert all(x["observed"]["p99_ns"] < 250000 for x in resident)
assert all(x["no_queue"]["p99_ns"] > 250000 for x in old+rotated)
for r in old+rotated:
    assert r["set_queue"]["p99_ns"] < r["set_publication"]["p99_ns"]
    assert r["foreground"]["p99_ns"] < r["cleaning"]["p99_ns"] < r["expiry"]["p99_ns"]
    assert (r["get_queue"]["p99_ns"] < r["set_queue"]["p99_ns"]) == (r in rotated)


def reduction(rows, name):
    values = [100*(1-r[name]["p99_ns"]/r["observed"]["p99_ns"]) for r in rows]
    return round(min(values), 1), round(max(values), 1)


assert reduction(old, "set_queue") == (39.7, 43.1)
assert reduction(old, "set_publication") == (20.3, 26.3)
assert reduction(rotated, "get_queue") == (15.4, 17.8)
assert reduction(rotated, "set_queue") == (9.9, 12.4)
