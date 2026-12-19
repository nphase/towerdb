# SPDX-License-Identifier: BUSL-1.1
"""Validate the polling thread clock, adjacent intervals and queue charges."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import worker_report as w


def reject(fn, *args):
    with redirect_stdout(StringIO()):
        try:
            fn(*args)
        except ValueError:
            return
    raise AssertionError("incorrect worker timing accepted")


# At 800 requests per second per connection, a blocked read accumulates
# time in an earlier SET only after its own due time. Earlier CPU time is
# deliberately included in the conservative low-CPU test.
cohort = w.endpoints.Cohort({20, 40, 60})
arrivals = [1_250_000, 2_500_000, 3_750_000]
costs = dict.fromkeys(("all", "gap", "steps", "other", "low_cpu", *w.KINDS), 0)
steps = [(500_000, 2_000_000, "W", 0, 300_000), (2_000_000, 3_500_000, "R", 2, 300_001),
         (3_750_000, 5_000_000, "C", 4, 0)]
ends = [b for a, b, *_ in steps]
assert list(w.pieces(steps, ends, 2_000_000, 3_750_000)) == [
    (2_000_000, 3_500_000, "R", 2, 300_001, 2_000_000, 3_500_000)]
w.observe_charges(costs, cohort, 0, 1_000_000, 4_000_000, steps, ends, (2_500_000, 3_800_000))
assert costs["all"] == sum(4_000_000-due for due in arrivals)
assert costs["gap"] == sum(3_800_000-max(2_500_000, due) for due in arrivals)
assert costs["W"] == 750_000 and costs["R"] == 2_500_000 and costs["C"] == 750_000
assert costs["other"] == 3_250_000 and costs["low_cpu"] == 1_500_000
assert costs["steps"] == 4_000_000

intervals = [(50, 100), (180, 190), (250, 300)]
assert w.stall_cost(intervals, 100, 180) == (0, 0, 0, 0)
assert w.stall_cost(intervals, 80, 200) == (1, 120, 30, 10)
assert w.stall_cost(intervals, 100, 275) == (1, 175, 35, 0)
assert w.stall_cost(intervals, 55, 55) == (0, 0, 0, 0)
raw = bytearray(2*w.STRIDE + 8*w.endpoints.LOAD)
for worker in (0, 1):
    w.HEADER.pack_into(raw, worker*w.STRIDE, 100, 4_000_000, 1_440_000, 1)
    w.STEP.pack_into(raw, worker*w.STRIDE+w.HEADER.size, ord("I"), worker, 101, 1_000_101, 1000)
assert w.workers(raw, 101)[0]["steps"] == [(0, 1_000_000, "I", 0, 1000)]
reject(w.workers, raw[:-1], 101)
for change in [(ord("I"), 1, 101, 1_000_101), (ord("W"), 0, 102, 1_000_101),
               (ord("X"), 0, 101, 1_000_101), (ord("R"), 0, 101, 4_000_001)]:
    w.STEP.pack_into(raw, w.HEADER.size, *change, 1000)
    reject(w.workers, raw, 101)
del raw


def recordings():
    data = repo/"docs/results/docker-worker-gaps.jsonl"
    items = list(map(json.loads, data.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        w.report(items)
    assert table.getvalue().strip() in (repo/"docs/worker-gaps.md").read_text()
    reject(w.report, items[::-1])
    reject(w.report, items[:-1])
    reject(w.report, [items[0], items[1], items[1], items[3]])
    assert sum(i["row"]["checked"] for i in items) == 232000
    assert sum(i["row"]["SET"]["samples"] for i in items) == 576000
    recorded = [i["progress"] for i in items if "progress" in i]
    assert sum(len(p["common"]) for p in recorded) == 35
    assert sum(not any(s.values()) for p in recorded for s in p["milestones"]) == 31
    assert recorded[1]["peak"]["spans"]["other"] == 89359001
    assert w.longest_joint(recorded[1])[2][0][2] == "I"
    assert items[1]["row"]["LOAD"]["in_window"] == 902700
    for item in (items[0], items[3]):
        broken = deepcopy(item)
        broken["progress"]["joint"]["tail"]["during"] = broken["progress"]["joint"]["tail"]["wait"]+1
        reject(w.verify_detail, broken)
        broken = deepcopy(item)
        broken["progress"]["milestones"].pop()
        reject(w.verify_detail, broken)
        for key in ("source", "sha256"):
            broken = deepcopy(item)
            broken["progress"][key] = "dead"
            reject(w.verify_detail, broken)
        broken = deepcopy(item)
        broken["progress"]["counts"]["steps"] = broken["progress"]["counts"]["ms"]+1
        reject(w.verify_detail, broken)
        broken = deepcopy(item)
        broken["progress"]["charges"]["tail"]["all"] += 1
        reject(w.verify_detail, broken)
        broken = deepcopy(item)
        broken["progress"]["blocked"]["tail"]["steps"] += item["endpoints"]["tail"]["blocked"]+1
        reject(w.verify_detail, broken)
        broken = deepcopy(item)
        broken["progress"]["workers"][0]["steps"][0][3] += 1
        reject(w.verify_detail, broken)
        broken = deepcopy(item)
        broken["progress"]["peak"]["spans"]["gap"] += 1
        reject(w.verify_detail, broken)
        broken = deepcopy(item)
        del broken["row"]["worker_gaps"]
        reject(w.verify_detail, broken)


recordings()
