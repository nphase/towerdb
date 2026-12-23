# SPDX-License-Identifier: BUSL-1.1
"""Cross-check attributed waiting, including a backlog spanning several replies."""
from collections import Counter
from copy import deepcopy
import json
from pathlib import Path
import random
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from owner_lanes_report import ARCHIVE, chain, pressure, replay, series, validate_profile
from inbox_report import fields, receipt
from stream_check import check_send_policy


def compare(seed):
    # A slower, direct overlap of every preceding span with each blocked GET.
    rng = random.Random(seed)
    blocked = cross = 0
    stages = [Counter(), Counter()]
    rows = []
    prev = 0
    for slot in range(150):
        due = slot*100
        owner, write = rng.randrange(4), rng.randrange(6) == 0
        start = max(due, prev)
        sent = start + rng.randrange(35)
        finish = sent + 1 + rng.randrange(170)
        if not write:
            blocked += start - due
            for _, other, put, _, _, _, parts in rows:
                for k, a, b in parts:
                    overlap = max(0, b - max(a, due))
                    stages[put][k] += overlap
                    if other != owner:
                        cross += overlap
        rows.append((slot, owner, write, due, prev, finish, [("window", start, sent), ("data", sent, finish)]))
        prev = finish
    actual = chain({0: rows}, 250)
    assert actual["blocked_ns"] == blocked and actual["cross_ns"] == cross
    assert stages == actual["stages"]


for seed in range(12):
    compare(seed)
assert pressure({0: [(0,0,1), (1,1,0), (3,0,-1), (5,-1,0)]}, 1, 1) == (2, 4, 0)
plan = dict(live_format=5, owner_window=16, owner_lanes=1, preload_owners=4, clients=480)
check_send_policy(plan)
for change in (dict(live_format=3), dict(owner_lanes=0), dict(clients=500), dict(preload_owners=1)):
    try:
        check_send_policy(dict(plan, **change))
    except ValueError:
        continue
    raise AssertionError("accepted inconsistent lane assignment")


def interrupted():
    # Check the native scanner against the independent Python cold scan,
    # then reconstruct each stopped connection from the forward schedule.
    from inbox_report import schedule
    folder = ARCHIVE/"cut/1-owner"
    plan, row, stops = receipt(folder)
    reference = json.loads((folder/"reference.json").read_bytes())
    assert reference == dict(row, recovery_scan_ns=reference["recovery_scan_ns"])
    assert len(stops) == 480 and plan["live_format"] == 5 and not row["complete"]
    assert row["checked"] == 16000 and row["expired"] + row["persistent"] == 16000
    assert row["pending_previous"] == row["pending_attempted"] == 7
    assert row["pending_indistinguishable"] == 0 and "deadlines" not in row
    assert row["interrupted"]["acknowledged_sets"] == sum(row["owner_counts"]["sets"]) == 605
    assert len(row["interrupted"]["pending"]) == 14
    assert all(sum(c.values()) == 16 for c in row["interrupted"]["by_owner"])
    sets = [0] * 480
    found = set()
    for slot, (i, seq, owner, write) in enumerate(schedule(plan)):
        stop = stops[i]
        if slot // 20 < stop["round"]:
            sets[i] += write
        elif slot // 20 == stop["round"]:
            assert owner == i // 20 % 4 and stop["replies"] == seq and stop["sets"] == sets[i]
            assert stop["attempted"] == (slot+1 if write and stop["pending"] else 0)
            found.add(i)
    assert len(found) == len(stops)


interrupted()
for folder, options in (("main", {}), ("pilot", dict(pilot=True)), ("maintenance", dict(maintenance=True))):
    summaries = series(ARCHIVE/folder, **options)
    for row in summaries:
        path = ARCHIVE/folder/row["name"]
        if (path/"requests.bin.gz").exists():
            assert row["profile"] == replay(path)
    print(folder, len(summaries), "scans and matching client schedules")

path = ARCHIVE/"main/02-BAT"
plan, row, _ = receipt(path)
profile = json.loads((path/"blocking.json").read_bytes())
for field in ("blocked_ns", "cross_ns", "full_ns", "slow", "first"):
    altered = deepcopy(profile)
    if field == "first":
        altered[field]["head"]["slot"] = altered[field]["slot"]+1
    elif field == "cross_ns":
        altered[field] = 1
    else:
        altered[field] = 10**18
    try:
        validate_profile(altered, row, plan, profile["blocked_ns"])
    except ValueError:
        continue
    raise AssertionError(f"accepted altered {field}")
