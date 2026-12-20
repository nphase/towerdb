# SPDX-License-Identifier: BUSL-1.1
"""Test clipped callback intervals, shared publications and subsequent client queues."""
from copy import deepcopy
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from descriptor_impact import CASES, ZERO, Impact, load, sources, table, verify


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid descriptor evidence accepted")


events = [(10000, 360000, 50000, "cleaning", None),
          (420000, 770000, 49999, "previous", 790000),
          (800000, 1440000, 56000, "expiry", None),
          (1490000, 2000000, 12000, "previous", 2100000)]
ends = [e[1] for e in events]
flow = Impact([(events, ends), ([], [])])
x = [0]*19
x[2], x[5], x[16], x[6] = 2, 100000, 285000, 1420000
x[9:12] = [1500000, 2040000, 2100000]
spans = [0]*13
spans[2], spans[7] = x[6]-x[16], x[10]-x[9]
# Owner entry clips cleanup on the left. Issue clips expiry on the right.
# All of the last flush remains. A gap of exactly 50 us is excluded.
assert flow.savings(x, 2200000, spans) == (
    0, 260000, 100000, 75000, 370000, 545000, 805000, 75000, 360000, 805000)
flow.observe(0, True, 0)
flow.observe(20, False, 120000)
flow.observe(40, True, 10000)
flow.observe(60, False, 150000)
# A GET cannot be in the publication group even if its ready timestamp ties.
x[2] = 1
assert flow.savings(x, 2200000, spans) == (
    0, 0, 100000, 75000, 370000, 545000, 0, 75000, 100000, 545000)
flow.observe(1, False, 0)
flow.observe(21, False, 20000)
# On another owner even exact timestamp overlap cannot affect this GET.
x[4] = 1
assert flow.savings(x, 2200000, spans) == ZERO
flow.observe(80, False, 0)
flow.observe(100, False, 30000)
summary = flow.summary(0)
assert summary["witness"]["lanes"] == [
    [0, 60, 150000, 75000, "cleaning", 10000, 270000, 85000],
    [1, 21, 20000, 75000, "cleaning", 20000, 20000, 20000]]
assert summary["spread"][:3] == [3, 0, 1] and summary["wait_ns"]["other"] == 30000
assert summary["saved_ns"]["cleaning"] == 105000

# Local entry, and the edge at which a publication switches from waiting
# on the device to a completed callback. No claim on exactly 250 us.
x[4], x[16], x[5], x[6], x[11] = 0, 0, 10000, 260000, 360000
assert flow.savings(x, 350000, spans) == ZERO
x[6] += 1
assert dict(zip(CASES, flow.savings(x, 350000, spans)))["cleaning"] == 1
reject(Impact, [(events, ends[::-1])])
reject(Impact, [(events+events, ends+ends)])
reject(flow.savings, x, 350000, [0]*13)

# Multiple clients may share a publication. The device count is still one.
flow = Impact([(events[-1:], ends[-1:])])
x[2], x[5], x[6], x[9], x[11] = 2, 1400000, 1420000, 1800000, 2100000
for k in (3, 6):
    assert dict(zip(CASES, flow.savings(x, 900000, spans)))["own"] == 200000
    flow.observe(k, True, 0)
    flow.observe(k+20, False, 310000)
assert flow.summary(0)["spread"][2] == 1
x[9] = 2000001
reject(flow.savings, x, 900000, spans)

results = load(repo/"docs/results/gce-descriptor-impact.jsonl")
assert "\n".join(table(results)) in (repo/"docs/descriptor-impact.md").read_text()
assert sum(r["scenarios"]["all"]["late"] for i, r in enumerate(results, 5) if i not in (12, 13)) == 6130422
for i, (duration, gap, kind, wait, removed) in enumerate((
        (2812215, 15761, "previous", 14026708, 13492597),
        (2736282, 18992, "cleaning", 19172962, 16097774))):
    w = results[i]["witness"]
    assert w["owner"] == 3 and w["kind"] == kind and w["end"]-w["begin"] == duration
    assert w["gap"] == gap and len(w["lanes"]) == 12
    assert sum(a[6] for a in w["lanes"]) == wait and sum(a[7] for a in w["lanes"]) == removed
item = sources()[0]
for path in (("read_ns", "cleaning"), ("wait_ns", "expiry"), ("scenarios", "own", "blocked_ns"),
             ("scenarios", "observed", "late"), ("witness", "end"), ("witness", "lanes", 2, 1)):
    invalid = deepcopy(results[0])
    x = invalid
    for part in path[:-1]:
        x = x[part]
    x[path[-1]] += 1
    reject(verify, invalid, item)
bad = deepcopy(results[0])
bad["spread"][13] = 1
reject(verify, bad, item)
