# SPDX-License-Identifier: BUSL-1.1
"""Check owner waits, conservative overlaps, replay and recovered trial schedules."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(repo/"ci"))
import queue_clock as q


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"invalid data accepted by {fn.__name__}")


# Remote SET. Ten ns from dequeue to enqueue, then 20 ns of observed
# work shared with earlier requests. Direct SETs have no state history.
x = [0]*43
x[5],x[6],x[16],x[25],x[26],x[27] = 15,50,20,30,2,4
x[28],x[30],x[33] = 5,7,8
parts = q.partition(x)
assert sum(parts) == 30 and parts[-1] == 10
for i,val in ((5,21),(6,51),(16,31),(25,0),(26,21),(27,0),(28,6)):
    bad = x.copy()
    bad[i] = val
    reject(q.partition,bad)
x[25:] = [0]*18
x[16] = 0
assert q.partition(x) == (0,)*15+(35,)

# Six ns of joint gaps in a 30 ns queue can consume zero to six
# of the eight ns of cleanup. Another four ns of pauses lie outside.
assert q.bounds(8,6,30) == (2,8)
assert q.bounds(8,27,30) == (0,3)
assert q.costs(parts,10,6)[-4:] == (10,12,18,34)
reject(q.bounds,8,31,30)
reject(q.costs,parts,3,6)

# Serial lane 0 carries a SET and a subsequent GET. The second GET
# arrives after the queue clears, so it cannot inherit another discount.
z = (0,)*len(q.MODES)
delay = 20*q.TICK
entries = [(True,delay+20,delay+20,(0,)+(15,)*(len(z)-1))]
for j in range(1,41):
    entries.append((False,10,j*q.TICK+10+(20 if j == 20 else 0),z))
models = q.replay(entries)
assert models["observed"]["max_ns"] == 30 and models["queue"]["max_ns"] == 15
assert models["observed"]["total_ns"]-models["queue"]["total_ns"] == 15
reject(q.replay,[(True,1,1,(0,)+(2,)*(len(z)-1))])
reject(q.replay,[(False,1,2,z)])

# A request timestamp inside a gap disproves silence for that interval.
groups = [[(10,300010),(400000,700000)]]*7
mark = [0]*43
mark[11] = 200000
assert q.joint(groups,[mark],[],0,1,800000) == [(400000,700000)]


def load(suffix):
    path = repo/"docs"/"results"/f"docker-queue-clock{suffix}.jsonl"
    return list(map(json.loads,path.read_text().splitlines()))


pilot,rows = load("-pilot"),load("")
q.verify(pilot,True)
q.verify(rows)
reject(q.verify,rows[::-1])
reject(q.verify,rows[1:])
reject(q.verify,[dict(rows[0],checked=1)]+rows[1:])
reject(q.verify,[dict(rows[0],center=rows[0]["center"]+1)]+rows[1:])
for path in (("info","wide_reclaim"),("info","pace_reclaim"),("clock","ns"),("queue","peak"),
             ("queue","joint_ms"),("queue","ns","probe"),("queue","wait_ns"),("queue","blocked"),
             ("queue","replay","observed","total_ns"),("queue","replay","joint_queue","p99_ns")):
    row = deepcopy(rows[0])
    part = row
    for key in path[:-1]:
        part = part[key]
    part[path[-1]] += 10**12
    reject(q.verify,[row]+rows[1:])

doc = (repo/"docs"/"queue-clock.md").read_text()
for method in (q.results,q.waits,q.impacts,q.gaps):
    assert "\n".join(method(rows)) in doc
for method in (q.results,q.waits):
    assert "\n".join(method(pilot)) in doc
assert sum(r["checked"] for r in rows+pilot) == 140760
traces = [r["queue"] for r in rows if "queue" in r]
assert sum(qt["queued"] for qt in traces) == 16838
assert sum(qt["minute"] for qt in traces) == 18533
assert sum(qt["blocked"] for qt in traces) == 18457
for name,total in (("observed",18533),("queue",13394),("joint",4369),("joint_queue",1477)):
    assert sum(qt["replay"][name]["extreme"] for qt in traces) == total
assert sum(qt["replay"]["joint_queue"]["late"] for qt in traces) == 66271
assert all(qt["replay"]["joint"]["p99_ns"] < qt["replay"]["queue"]["p99_ns"] for qt in traces[::2])
assert all(r["GET"]["p99_ns"] >= q.ORIGINAL for r in rows[::2])
assert all(250000 <= r["GET"]["p99_ns"] < 1000000 for r in rows[1::2])
assert all(not r["clock"]["throttled"] for r in rows)
for wide,commits,pages in ((0,218651,2611452),(1,117310,2404704)):
    group = [r["info"] for r in rows if r["info"]["wide_reclaim"] == wide]
    assert sum(m["pages_written"] for m in group) == pages
    assert sum(m[f"reactor_{i}_ring_async_commits"] for m in group for i in range(4)) == commits
print("Verified queue clocks, shared gaps, ordinary controls and restart evidence")
