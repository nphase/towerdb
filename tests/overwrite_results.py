# SPDX-License-Identifier: BUSL-1.1
"""Cross-check queue overlap, key identity and cold recovery measurements."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import random
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from lane_replay import Lane
from overwrite_waits import SCENARIOS, coverage, reductions, verify, recordings
from queue_trial_report import verify as paired, overwrite_table

data = repo/"docs/results"


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("altered overwrite evidence accepted")


def rows(name):
    return list(map(json.loads, (data/name).read_text().splitlines()))


# Enumerate ten-microsecond ticks independently, including nested reads
# and ties. Count busy time only once no matter how many reads overlap.
rng = random.Random(570)
unit = 10000
for i in range(160):
    reads = [(x, x+rng.randrange(15)) for x in rng.choices(range(60), k=i % 11)]
    waits = [(x, x+rng.randrange(32)) for x in rng.choices(range(50), k=i % 13)]
    checks = [(x, x+rng.randrange(7), x+6) for x in range(0, 60, 6) if rng.randrange(2)]
    rng.shuffle(checks)

    def scale(pairs):
        return [tuple(n*unit for n in p) for p in pairs]

    measured = coverage(scale(waits), scale(checks), scale(reads))
    probe = stage = busy = 0
    for start, stop in waits:
        if stop-start < 5:
            continue
        for n in range(start, stop):
            probe += any(a <= n < b for a, b, _ in checks)
            if any(b <= n < c for _, b, c in checks):
                stage += 1
                busy += any(a <= n < b for a, b in reads)
    assert measured["probe_ns"] == probe*unit
    assert measured["staging_ns"] == stage*unit
    assert measured["reading_ns"] == busy*unit
assert coverage([(0, 49999), (0, 50000)], [], [])["long_ns"] == 50000
reject(coverage, [], [(0, 1, 2), (1, 2, 3)], [])
reject(coverage, [(2, 1)], [], [])
reject(coverage, [], [], [(8, 3)])

# One prior check partially overlaps a queued SET with a probe of its own.
# A late client exchange can delay followers until the backlog drains.
lane = Lane(SCENARIOS)
record = [0]*19
record[5], record[16], record[6] = 5, 15, 70
saved = reductions([[(10, 30, 45)]], [[45]], record, 160, (0, 0, 55, 0, 20))
assert saved == (0, 20, 35, 50)
assert lane.advance_by(0, 5, 165, saved) == [(165, 0), (145, 0), (130, 0), (115, 0)]
assert lane.advance_by(120, 166, 176, (0,)*4) == [(56, 45), (36, 25), (21, 10), (11, 0)]
assert lane.advance_by(200, 201, 211, (0,)*4) == [(11, 0)]*4
reject(Lane(SCENARIOS).advance_by, 0, 0, 10, (0, 0, 0, 11))
reject(Lane(SCENARIOS).advance_by, 0, 0, 10, (1, 0, 0, 0))

cloud = rows("gce-overwrite-waits.jsonl")
assert len(cloud) == 4
original = rows("gce-rotation-lanes.jsonl")
for trial, reference in zip(cloud, original, strict=True):
    assert trial["case"] == reference["case"]
    assert trial["scenarios"]["observed"] == reference["scenarios"]["observed"]
assert sum(r["scenarios"]["observed"]["late"] - r["scenarios"]["queued_probe"]["late"]
           for r in cloud) == 2301
for r, recording in zip(cloud, recordings(rotation=True), strict=True):
    verify(r, recording)
    bad = deepcopy(r)
    bad["scenarios"]["own_probe"]["elapsed_ns"] -= 1
    reject(verify, bad, recording)
    bad = deepcopy(r)
    bad["scenarios"]["queued_probe"] = deepcopy(r["scenarios"]["own_probe"])
    reject(verify, bad, recording)
    for k in ("checks", "reading_ns", "probe_ns", "queue_ns"):
        bad = deepcopy(r)
        bad["owners"][0][k] += 10**12
        reject(verify, bad, recording)
totals = {k: sum(o[k] for r in cloud for o in r["owners"]) for k in cloud[0]["owners"][0]}
assert totals["long_gets"] == 163634 and totals["long_ns"] == 38919518459
assert totals["probe_ns"] + totals["staging_ns"] == 21297839380

lines = (data/"docker-overwrite-order.txt").read_text().splitlines()
sequence = [(i, e, n) for i in range(4) for e in ("native", "seastar") for n in range(4)]
for expected, raw in zip(sequence, lines, strict=True):
    label, arm, engine, iteration, *values = raw.split()
    assert label == "OVERWRITE" and (int(arm), engine, int(iteration)) == expected
    enabled, hits, probes, ack, get = map(int, values)
    assert enabled == int(expected[0] in (1, 2))
    assert hits == enabled * expected[2] and probes == expected[2]+1-hits
    assert get >= 19_900_000 and ack > 0
    if not hits:
        assert ack >= 19_900_000

trials = rows("docker-overwrite-cache.jsonl")
paired(trials, None, True)
assert len(trials) == 8
for bad_index in (0, 1):
    bad = deepcopy(trials)
    bad[bad_index]["info"]["owners"][0]["overwrite_hits"] = 10**7
    reject(paired, bad, None, True)
reject(paired, trials[::-1], None, True)
bad = deepcopy(trials)
bad[2]["origins"]["wait"] += 1
reject(paired, bad, None, True)
bad = deepcopy(trials)
bad[0]["clock_gaps"][0][0] = -1
reject(paired, bad, None, True)
table = StringIO()
with redirect_stdout(table):
    overwrite_table(trials)
assert table.getvalue().strip() in (repo/"docs/overwrite-cache.md").read_text()
pilot = json.loads((data/"docker-overwrite-incomplete.json").read_text())
assert pilot["checked"] == 0 and pilot["GET"]["samples"] == 816000
assert pilot["sha256"]["client"] not in {r["sha256"]["client"] for r in trials}
print("Verified exact-key cache results on four remote traces, eight local trials and both runtimes")
