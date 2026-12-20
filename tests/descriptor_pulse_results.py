# SPDX-License-Identifier: BUSL-1.1
"""Check descriptor timing, triggered holds and client recovery evidence."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from descriptor_cadence import counts, observe
from descriptor_pulses import (LENGTH, PULSE, ROUNDS, delays, holds, table, union_time,
                               verify, verify_all)


def reject(call, *args):
    try:
        call(*args)
    except ValueError:
        return
    raise AssertionError("invalid pulse evidence accepted")


data = repo/"docs/results"


def rows(name):
    return list(map(json.loads, (data/(name+".jsonl")).read_text().splitlines()))


# Ordinary starts and leaders use the same half-open windows and publication counts.
c = counts()
observe(c, 50000, "E", 1000000, 10)
observe(c, 250000, "S", 999999, 0)
assert c == dict(total=2, previous_set=1, under_50us=0, under_250us=1, recent_slow=1,
                 completed=[1]+[0]*8+[1])
remote = rows("gce-descriptor-cadence")
progress = json.loads((data/"gce-descriptor-progress.json").read_text())
assert len(remote) == 10 and sum(r["cleaning"]["total"] for r in remote) == 1019480
for r, measured in zip(remote, progress, strict=True):
    assert (r["trace"], r["observers"]) == (measured["trace_sha256"], measured["observer_sha256"])
    assert r["leading"]["total"] == sum(g["details"][0][0] == "cleaning" for g in measured["groups"])
    for k in ("cleaning", "leading"):
        c = r[k]
        assert c["total"] == sum(c["completed"]) and min(c["completed"]) >= 0
        assert 0 <= c["under_50us"] <= c["under_250us"] <= c["total"]
        assert max(c["recent_slow"], c["previous_set"]) <= c["total"]
two = [remote[i-5] for i in (5, 6, 7, 10)]
for k, expected in (("cleaning", (404685, 308751, 276244, 403485, 23456)),
                    ("leading", (1650, 1212, 1129, 1650, 100))):
    assert tuple(sum(r[k][field] for r in two) for field in
                 ("total", "previous_set", "under_50us", "under_250us", "recent_slow")) == expected

# Overlaps on multiple owners can cover any part of one client wait only once.
area = union_time([(15, 21), (10, 20), (12, 14), (26, 30)])
assert [area(i) for i in (9, 10, 13, 20, 21, 25, 27, 35)] == [0, 0, 3, 10, 11, 11, 12, 15]
assert union_time([])(9999) == 0

doc = (repo/"docs/descriptor-pulses.md").read_text()
runs = []
for suite in ("pilot", "pulses", "pairs", "repeat"):
    trial = rows("docker-descriptor-"+suite)
    pilot = suite == "pilot"
    verify_all(trial, pilot, suite == "pairs")
    assert "\n".join(table(trial, pilot)) in doc
    runs.extend(trial)
assert len(runs) == 42 and sum(r["checked"] for r in runs) == 328440
assert sum(r["LOAD"]["completed"] for r in runs) == 8064000
assert sum(r["SET"]["samples"] for r in runs) == 1209600
assert len({r["digest"] for r in runs}) == 1
assert all(not r["CAPACITY"]["refused"] and r["GET"]["p99_ns"] >= 250000 for r in runs)
assert len({r["holds"]["trace"] for r in runs}) == len(runs)
assert len({r["client"]["trace"] for r in runs if "client" in r}) == 32

def triggered(mode):
    return [r["client"] for r in runs if "client" in r and r["case"].split("-")[1] == "dpulse"+mode]


floor = 47185920
paired = triggered("burstpair")
assert len(paired) == 2 and sum(c["during"]["extreme"] for c in paired) == 5520
assert sum(c["during"]["prior"] for c in paired) == 5398
assert all(60000000 <= c["during"]["p99_ns"] < 67000000 for c in paired)
assert sum(c["total"]["extreme"] for c in triggered("spacedpair")) == 0
assert sum(w["p99_ns"] >= floor for c in paired for w in c["windows"][:8:2]) == 7
assert all(w["p99_ns"] < 570000 for c in paired for w in c["windows"][1:8:2])
for r in runs:
    if r["case"].split("-")[1] in ("dpulseburstpair", "dpulsespacedpair"):
        d = r["holds"]
        bound = 280000000 if "burstpair" in r["case"] else 10**9
        for i, group in enumerate(d["schedule"][1::2]):
            assert max(owner[2] for owner in group) - d["origin"] - 2*i*10**9 < bound
assert all(1700000 < c["during"]["p99_ns"] < 1720000 for c in triggered("spacedpair"))
for mode, crossed in (("burst", 0), ("solo", 32), ("spaced", 2), ("plain", 1)):
    seconds = [w for c in triggered(mode) for w in c["windows"][:-1]]
    assert len(seconds) == 32 and sum(w["p99_ns"] >= floor for w in seconds) == crossed
assert [a["during"]["p99_ns"] < b["during"]["p99_ns"]
        for a, b in zip(triggered("paced"), triggered("burst"), strict=True)] == [True, True, True, False]

# Exercise the binary reader without requiring SPDK in this test.
row = next(r for r in runs if "pulseburstpair" in r["case"])
records = []
for owner in range(4):
    seq = 3000
    values = delays(row["case"])
    origin = row["start_ns"] + 100000
    for i in range(ROUNDS):
        if not i%2:
            now = origin + i*10**9
        for ns in values:
            records.append([origin, seq, now, ns, now+ns])
            now += ns + 200
            seq += 1


def pack():
    return b"".join(PULSE.pack(*a) for a in records)


receipt, spans = holds(row, pack())
assert receipt["requested_ns"] == 120667331 and len(spans) == 4*LENGTH*ROUNDS
reject(holds, row, pack()[:-1])
for offset, field, delta in ((LENGTH, 1, 1), (3, 3, 1), (4, 4, -1), (-1, 0, 10), (6, 2, -300)):
    records[offset][field] += delta
    reject(holds, row, pack())
    records[offset][field] -= delta
for path in [("client", "total", "p99_ns"), ("client", "windows", 0, "extreme"),
             ("holds", "requested_ns"), ("holds", "stride"), ("holds", "schedule", 1, 0, 0),
             ("info", "group_sets"), ("info", "pace_reclaim"), ("checked",)]:
    bad = deepcopy(row)
    part = bad
    for field in path[:-1]:
        part = part[field]
    part[path[-1]] += 1
    reject(verify, bad, False)
