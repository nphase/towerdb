# SPDX-License-Identifier: BUSL-1.1
"""Test each progress bound against known clocks and actual client replies."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import itertools
import json
from pathlib import Path
import random
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import pcie_progress as progress
import pcie_progress_replay as replay
import pcie_staging as p


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("contradictory timeline accepted")


def longest(points, start, end):
    times = [start]+sorted(t for t in points if start < t < end)+[end]
    return max(b-a for a, b in zip(times, times[1:]))


# Enumerate every realization of three small uncertain intervals. Include
# zero widths, coincident endpoints and replies outside the measurement.
rng = random.Random(349)
for _ in range(250):
    intervals = [sorted([rng.randint(-1, 8), rng.randint(-1, 8)]) for _ in range(3)]
    choices = (range(a, b+1) for a, b in intervals)
    exact = max(longest(points, 0, 7) for points in itertools.product(*choices))
    assert progress.gap_limit(0, 7, intervals) == exact
assert progress.gap_limit(5, 6, []) == 1
reject(progress.gap_limit, 3, 5, [(5, 4)])
reject(progress.gap_limit, 2, 1, [])

# Generate full exchanges first. Hide all client times except maxima
# and reconstruct from sparse markers, with and without record order.
end = 3200
slots = [i for i in range(end) if p.is_set(i)]
for trial in range(6):
    sent, finish, stage = {}, {}, {}
    for i in range(end):
        ready = max(i*p.NS, finish.get(i-20, 0))
        sent[i] = ready + rng.randint(1, 80_000)
        duration = rng.randint(50_000, 900_000)
        if 1250+trial <= i < 1270+trial:
            duration += rng.randint(15_000_000, 85_000_000)
        finish[i] = sent[i]+duration
        if p.is_set(i):
            stage[i] = rng.randrange(sent[i], finish[i])
    owners = [[] for _ in range(4)]
    marks = {}
    wall, previous = rng.randrange(10**14, 10**17), 0
    for i in sorted(slots, key=stage.get):
        owners[rng.randrange(4)].append(i)
        wall += (stage[i]-previous)*rng.choice((95, 100, 105))
        previous = stage[i]
        if p.expires(i+1):
            marks[i] = wall//100_000_000
    max_ns = {op: max(finish[i]-i*p.NS for i in finish if p.is_set(i) == op) for op in (False, True)}
    ceilings = {i: i*p.NS+max_ns[p.is_set(i)] for i in finish}
    for evidence, order, error in ((marks, [], None), (marks, [], 5), ({}, owners, None), (marks, owners, 5)):
        edges = p.precedence(slots, order)
        low, high = progress.stage_bounds(slots, evidence, edges, error, ceilings)
        assert all(low[i] <= stage[i] <= high[i] for i in slots)
        events = progress.exchanges(0, end, low, high, ceilings)
        assert all(s <= sent[i] and a <= finish[i] <= b for i, (s, a, b) in events.items())
        for s in sorted(marks, key=lambda i: stage[i]-i*p.NS, reverse=True)[:5]:
            replies, whole, lane, worker = progress.during(s, low, high, events, evidence, edges)
            assert all(s*p.NS < finish[i] < stage[s] for i in replies)
            assert all(s*p.NS < sent[i] <= finish[i] < stage[s] for i in whole)
            assert set(whole) <= set(replies) and worker <= lane
            for mod, limit in ((20, lane), (2, worker)):
                points = (t for i, t in finish.items() if i%mod == s%mod)
                assert longest(points, s*p.NS, stage[s]) <= limit
assert progress.last_before(7, {0: 7, 7: 7}, [])[0] == -1
assert progress.last_before(7, {0: 6, 7: 7}, [])[0] == 0
reject(progress.stage_bounds, [0], {0: 100}, [], 5, {0: -1})
reject(progress.stage_bounds, [0], {0: 100}, [], 100, {0: 1})
reject(progress.exchanges, 1, 21, {}, {}, {})

row = json.loads(p.SOURCE.read_text())
projection = json.loads(p.SOURCE.with_name("gce-pcie-staging.json").read_text())
def fields(record):
    return " ".join(f"{key}={value}" for key, value in record.items())


lines = [fields(row["plan"])] + ["WINDOW "+fields(w) for w in row["windows"]]
for label in ("LOAD", "DISPATCH", "GET", "GET_SUM", "SET", "SET_SUM", "CAPACITY"):
    lines.append(label+" "+fields(row[label]))
progress.check_client(row, lines)
reject(progress.check_client, row, lines[1:])
reject(progress.check_client, row, lines+[lines[-1]])
reject(progress.check_client, row, [s.replace("67760483", "67760484") for s in lines])

rows = list(progress.analyze(row, projection))
assert len(rows) == 16
targets = [923200, 923207, 923538, 927379]
assert [r["slot"] for r in rows] == targets*4
assert all(r["lane"] <= r["worker"] <= r["replies"] and r["whole"] <= r["replies"] and
           sum(r["owners"]) == r["writes"] and r["worker_gap"] <= r["lane_gap"] <= r["maximum"]
           for r in rows)
assert [r["worker_gap"] < 47_185_920 for r in rows[4:8]] == [False, False, True, True]
assert rows[7]["whole"] == 194 and rows[7]["owners"] == [4, 7, 4, 9]
assert rows[-1]["lane"] == 40 and rows[-1]["lane_gap"] < 36_000_000

# Independently count the five lanes from timestamp order alone. These
# requests are all due AFTER the target and verified BEFORE their marker.
target = targets[-1]
markers = {i: d for i, _, d, _ in projection["records"] if d}
overtook = sorted(i for i, d in markers.items() if i > target and d < markers[target])
assert overtook == [927683, 927690, 928000, 928007, 928014]
direct = [j for i in overtook for j in range(i-20, target, -20)]
assert len(set(direct)) == len(direct) == rows[3]["whole"] == 123
assert sum(j%2 == target%2 for j in direct) == rows[3]["worker"] == 46
assert sum(p.is_set(j) for j in direct) == rows[3]["writes"] == 16
for done in (0, 959999):
    reject(progress.windows, dict(row, LOAD=dict(row["LOAD"], completed=done)))
reject(progress.windows, dict(row, info=dict(row["info"], durability="periodic")))

measured = list(map(json.loads, (replay.RESULTS/"docker-pcie-progress.jsonl").read_text().splitlines()))
replay.verify(measured)
reject(replay.verify, measured[::-1])
for field, invalid in (("slot", 1), ("worker", [2, 1]), ("whole", [0, 32001]),
                       ("blocked", -1), ("stage", [0, 0]), ("server", "0"*64)):
    bad = deepcopy(measured)
    bad[0][field] = invalid
    reject(replay.verify, bad)
assert sum(r["blocked"]*10 >= 9*r["stage"][1] for r in measured) == 10
assert sum(r["whole"][0] for r in measured) == 8311
assert sum(r["whole"][1] for r in measured) == 20754
doc = (repo/"docs/ssd-progress.md").read_text()
for report, results in ((progress.report, rows), (replay.report, measured)):
    with redirect_stdout(StringIO()) as table:
        report(results)
    for part in table.getvalue().strip().split("\n\n"):
        assert part in doc
print("Verified late SET progress and reply bounds on the original image projection and 12 replay summaries")
