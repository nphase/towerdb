# SPDX-License-Identifier: BUSL-1.1
"""Check admission stage accounting and the isolated polling comparison."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(repo/"ci"))
import arrival_clocks as a
from step_report import Gaps


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"invalid data accepted by {fn.__name__}")


# SSL_write ends at 135, but the receiver already saw data at 120.
# Count the overlap once, including when both polls span the write.
c = [1,100,0,0,15,105,135,30,1,0,25,135,140,210,26,5,3,5,195]
s = [1,115,120,1,130,146,16,1,0,25,146,162,208,46,1,0,5,208,111,113,0,147,149]
q = [1,0,2,0,0,150,152,153,154,155,156,160,210]
cmd = (True,10,125,0,15)
assert a.borders(0,q,cmd,90,c,s) == (100,105,120,120,120,120,120,130,146,147,149,150)
c[6],c[7],c[11] = 110,5,110
assert a.borders(0,q,cmd,90,c,s) == (100,105,110,111,113,115,120,130,146,147,149,150)
for k,v in ((0,2),(9,20),(18,0),(19,116),(20,11),(21,145),(22,151)):
    bad = s.copy()
    bad[k] = v
    reject(a.borders,0,q,cmd,90,c,bad)
reject(a.borders,0,q,(False,10,125,0,15),90,c,s)

# Exactly 250 us counts. A midpoint in the other gap rules out both halves.
assert a.refine([(10,500010),(600000,990000)],[10,250010,250010,800000,990000]) == [
    (10,250010),(250010,500010)]
# Two GETs in a single zero-timeout call. Only one 250 us clock
# overlap. Time on CPU is bounded by the surrounding owner phase.
groups = [[(10,300010,50000,"P"),(400000,700000,50001,"P")]]
entries = {(0,100,250100):a.Poll(100,0,2),(0,400000,650000):a.Poll(400000,1,1)}
p = a.poll_activity(entries,groups,[(100,250100,0,0),(400001,650001,0,0)],0)
assert p["zero"]["reads"] == 2 and p["zero"]["calls"] == p["zero"]["low"] == p["zero"]["spare"] == 1
assert p["wait"]["covered"] == 1 and p["wait"]["low"] == p["wait"]["spare"] == 0
reject(a.poll_activity,entries,[[(10,700000,0,"I")]],[],0)
reject(a.poll_activity,entries,[[(10,260000,0,"P")]],[],0)

# First crossing is in the receiving poll, even though no single stage
# costs 250 us. Removing a 250 us interval leaves an on-time GET.
q[2],q[5] = 1,300000
parts = (50000,50001,60000,100000,120000,130000,250000,260000,290000,290001,290100,300000)
data = (0,[q],[(False,50000,400000,0,1)],[(parts,a.Poll(130000,1))])
z = a.analyze(*data,[],False)
assert z["blocking"]["poll"] == z["first"]["poll"] == sum(z["first"].values()) == 1
assert not any(z["alone"].values())
z = a.analyze(*data,[(50000,300000)],True)
assert z["get"]["late"] == 0 and z["get"]["max_ns"] == 150000


# First crossing behind an earlier SET vs after the lane is free.
work = [Gaps([(0,300000,1)]),Gaps([])]
trace = [(False,300000,320000,0,1)]
overlap = a.worker_times(0,trace,work,[(60000,310000,0,0)])
assert overlap == dict(prior=0,free=1,worker=1,shared=1,worker_ns=300000,shared_ns=240000,free_ns=300000)
assert a.worker_times(0,trace,work,[(60001,310000,0,0)])["shared"] == 0
trace = [(True,0,20*a.TICK+a.LIMIT,0,1)] + [(True,i*a.TICK,i*a.TICK+1,0,1) for i in range(1,20)]
trace.append((False,20*a.TICK+a.LIMIT,20*a.TICK+a.LIMIT+1,0,1))
assert a.worker_times(0,trace,work,[])["prior"] == 1


def load(suffix):
    path = repo/"docs"/"results"/f"docker-arrival-clocks{suffix}.jsonl"
    return list(map(json.loads,path.read_text().splitlines()))


pilot,rows = load("-pilot"),load("")
a.verify(pilot,True)
a.verify(rows)
reject(a.verify,rows[::-1])
reject(a.verify,rows[:-1])
reject(a.verify,[dict(rows[0],checked=1)]+rows[1:])
reject(a.verify,[{k:v for k,v in rows[0].items() if k != "arrival"}]+rows[1:])
for path in (("info","poll_us"),("info","rotate_accept"),("server_cpu","ticks"),
             ("arrival","multi"),("arrival","workers","shared_ns"),("GET_LATE","rtt_only"),
             ("spare_phase","old"),("arrival","observed","get","total_ns"),
             ("arrival","coarse","first","tls"),("arrival","refined","blocking","poll"),
             ("arrival","refined","at_poll","wait","other"),("arrival","polls","zero","reads"),
             ("arrival","polls","wait","low"),("arrival","refined","quiet_ns")):
    row = deepcopy(rows[0])
    part = row
    for key in path[:-1]:
        part = part[key]
    part[path[-1]] += 10**12
    reject(a.verify,[row]+rows[1:])

doc = (repo/"docs"/"arrival-clocks.md").read_text()
for method in (a.table,a.dispatch,a.workers,a.admissions,a.stages,a.polls,a.compare,a.deadlines):
    assert "\n".join(method(rows)) in doc
assert "\n".join(a.table(pilot)) in doc
assert sum(r["checked"] for r in rows+pilot) == 140760
assert sum(r["LOAD"]["completed"] for r in rows) == 3072000
assert all(r["GET"]["p99_ns"] >= a.LIMIT for r in rows)
assert not any(r["clock"]["throttled"] for r in rows)
assert [sum(r["spare_phase"][k] for r in rows) for k in ("old","n","shifted")] == [7,4622,4560]
assert sum(r["queue"]["blocked"] for r in rows if "arrival" in r) == 6075
for i in (1,5,9,13):
    short,long = sorted((rows[i],rows[i+2]),key=lambda r:r["info"]["poll_us"])
    assert short["GET"]["rtt_p99_ns"] > long["GET"]["rtt_p99_ns"]
    assert short["GET"]["p99_ns"] < long["GET"]["p99_ns"]
    for first in (i,i-1):
        a1,a2 = sorted((rows[first],rows[first+2]),key=lambda r:r["info"]["poll_us"])
        c,d = a1["server_cpu"],a2["server_cpu"]
        assert c["ticks"]/(c["hz"]*c["wall_ns"]) < d["ticks"]/(d["hz"]*d["wall_ns"])

for us,obs in a.groups(rows):
    assert len(obs) == 4 and all(d["readable"] == a.N and d["multi"] == 0 for d in obs)
    assert all(not d[m]["get"]["extreme"] for d in obs for m in ("coarse","refined"))
    assert sum(d["wait"] for d in obs) == (9322 if us == 250 else 10)
    calls = [d["refined"]["at_poll"] for d in obs]
    total = sum(v["minute"]+v["short"]+v["other"] for g in calls for v in g.values())
    assert total == (4709 if us == 250 else 1791)
    offsets = [r for r in rows[1::2] if r["info"]["poll_us"] == us]
    late = [r["GET_LATE"] for r in offsets]
    workers = [r["arrival"]["workers"] for r in offsets if "arrival" in r]
    assert sum(z["both"]+z["dispatch_only"] for z in late) == (3500 if us == 250 else 7890)
    assert sum(z["both"]+z["rtt_only"] for z in late) == (15829 if us == 250 else 11971)
    assert sum(w["worker"] for w in workers) == (1579 if us == 250 else 3447)

print("Verified dispatch, socket observations, polling controls and recovery")
