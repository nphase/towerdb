# SPDX-License-Identifier: BUSL-1.1
"""Check owner CPU bounds, reply overlap arithmetic and the matched cold restarts."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
from random import Random
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from gap_cpu_report import (ARCHIVE, FULL, PILOTS, BUDGET, SECOND, Gap, bounds, category,
                            common_pauses, completions, diagnose, io_rows, phase_rows, replay_overlaps,
                            load_cpu, report, validate_cpu)
from packed_footprint import compare_live, measure
from protect_report import FLOOR
from reply_floor import STEP
from spare_clock import read


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted invalid CPU evidence")


# Enumerate every placement of charged time inside and outside the interval.
for length in range(1,12):
    for left in range(5):
        for right in range(5):
            for cpu in range(length+left+right+1):
                possible = [n for n in range(length+1) if 0<=cpu-n<=left+right]
                assert bounds(10,10+length,10-left,10+length+right,cpu)==(
                    min(possible),max(possible),False)
assert bounds(5,15,3,16,14)==(0,10,True)
for a in ((0,10,0,11,1),(11,10,1,12,1),(1,2,2,3,1),(1,3,1,2,1),(1,2,1,2,-1)):
    reject(bounds,*a)
for lo,hi,want in ((0,10,"low"),(0,11,"other"),(89,100,"other"),(90,100,"high"),(0,100,"other")):
    assert category(Gap(0,100,lo,hi,0,0,False,False))==want

# Replay every command independently, including SETs, omitted slots and
# simultaneous owner intervals, without using the report's union algorithm.
rng = Random(422)
for cutoff in (BUDGET,FLOOR):
    prefix = [[0,1,2,3]]
    assert replay_overlaps(prefix,[(0,1,cutoff+1)],[])[2:]==[1 if cutoff==BUDGET else 3,int(cutoff==FLOOR)]
    assert replay_overlaps(prefix,[(0,1,cutoff+1)],[(1,2)])[-1 if cutoff==FLOOR else -2]==0
for _ in range(100):
    lanes,rounds = rng.randrange(1,6),rng.randrange(1,75)
    prefix = [[0] for _ in range(lanes)]
    spans = [(a,a+rng.randrange(25)*BUDGET) for a in (rng.randrange(400)*BUDGET for _ in range(18))]
    events = []
    finish = [0]*lanes
    total = removed = late = tail = 0
    for slot in range(lanes*rounds):
        lane = slot%lanes
        get = rng.randrange(100)<85
        prefix[lane].append(prefix[lane][-1]+get)
        remaining = 0
        due = slot*STEP
        if rng.randrange(9)==0:
            start = due+rng.randrange(10)*BUDGET
            end = start+rng.randrange(1,225)*BUDGET
            events.append((slot,start,end))
            total += end-start
            cuts = sorted({start,end,*(x for pair in spans for x in pair if start<x<end)})
            for a,b in zip(cuts,cuts[1:]):
                if any(u<=a<v for u,v in spans):
                    removed += b-a
                else:
                    remaining += b-a
        finish[lane] = max(due,finish[lane])+remaining
        late += get and finish[lane]-due>=BUDGET
        tail += get and finish[lane]-due>=FLOOR
    assert replay_overlaps(prefix,events,spans)==[total,removed,late,tail]

ms = 10**6
shared = common_pauses(dict(observer=dict(gaps=[(0,20*ms)]),
                            workers=[dict(gaps=[(ms,9*ms),(10*ms,20*ms)]),
                                     dict(gaps=[(5*ms,19*ms)])]),15*ms)
assert shared==[(10*ms,15*ms)]
full = Gap(8*ms,16*ms,8*ms,8*ms,0,0,True,False)
half = Gap(4*ms,16*ms,0,0,1,1,True,False)
owners = [[full],[half]]
data = dict(records=[dict(phases=[("A",10*ms,16*ms,0)],io=[
    ("R",0,16*ms,1,16*ms,8*ms),("R",0,16*ms,64,16*ms,BUDGET),
    ("W",0,16*ms,100,16*ms,BUDGET-1)]),
    dict(phases=[("S",10*ms,16*ms,0)],io=[("F",0,16*ms,1,16*ms,8*ms)])])
assert phase_rows("x",owners,data,shared)==[
    ["x","low",1,0,0,0,0,1,0],["x","other",0,0,0,0,0,0,0],["x","high",1,1,0,0,0,0,1]]
assert io_rows("x",owners,data,SECOND)==[
    ["x","R",2,0,1,0,1,0],["x","W",1,1,0,0,0,0],["x","F",1,0,1,1,0,0]]
assert completions("x",[[[6,4,1,3]+[0]*13]*2]*4)[0]==["x","R",2,48,32,24,8,24]

# Both owners saw overlapping slow commands. The same check gap on two
# owners counts once per reply, and a command spanning the stop is excluded.
data["bins"] = [[[0]*17] for _ in owners]
data["records"][1]["io"].append(("F",0,30*ms,1,30*ms,30*ms))
trace = dict(observer=dict(gaps=[]),workers=[dict(gaps=[]),dict(gaps=[])],
             exchanges=[(0,0,0,20*ms),(1,1,1,21*ms)])
output = diagnose("x",[[0,1],[0,1]],owners,data,trace,20*ms)[-1]
costs = {row[1]:row[3] for row in output}
assert costs["Longest check gap"]=="0.008"
assert costs["I/O with a check gap ≥250 µs"]==costs["Frequent checks"]=="0.016"
assert costs["Service + client + all slow I/O"]=="0.016"
assert costs["Advance ≥5 ms"]=="0.006"
assert costs["All service gaps"]=="0.012"
assert all(row[2]=="0.020" for row in output)

pilot = json.loads((ARCHIVE/"cpu-pilot.json").read_text())
owners = read(ARCHIVE/"cpu-pilot.gaps.gz",pilot)
path = ARCHIVE/"cpu-pilot.cpu.gz"
data,_ = load_cpu(path,owners,pilot)
bad = deepcopy(pilot)
bad["spare"]["cpu_digest"] = bad["spare"]["digest"]
reject(load_cpu,path,owners,bad)
reject(load_cpu,path,owners[::-1],pilot)
for k in ("cpu","bins","records"):
    bad = deepcopy(data)
    bad[k].pop()
    reject(validate_cpu,bad,owners,pilot)
for k in ("cpu","bins"):
    bad = deepcopy(data)
    bad[k][0].pop()
    reject(validate_cpu,bad,owners,pilot)
for k in range(10):
    bad = deepcopy(data)
    entry = bad["cpu"][0][1]
    if k in (0,1):
        entry[k] += 1
    elif k==2:
        entry[k] = entry[0]+1
    elif k==6:
        entry[k] = entry[1]-1
    elif k<6:
        entry[k] = entry[k+4]+1
    else:
        entry[k] = -1
    reject(validate_cpu,bad,owners,pilot)
bad = deepcopy(data)
bad["cpu"][0][1][3] = 0
reject(validate_cpu,bad,owners,pilot)
bad = deepcopy(data)
bad["bins"][0][0][3] += 1
reject(validate_cpu,bad,owners,pilot)
bad = deepcopy(data)
bad["records"][0]["marks"] = 1
reject(validate_cpu,bad,owners,pilot)

with redirect_stdout(StringIO()) as tables:
    runs = report(sys.argv[1])
parts = tables.getvalue().strip().split("\n\n")
doc = (root/"docs/gap-cpu.md").read_text()
assert list(runs)==[*PILOTS,*FULL] and len(parts)==8 and all(t in doc for t in parts)

shapes = {}
for name,(row,owners,m) in runs.items():
    keys = row["keys"]
    if keys not in shapes:
        shapes[keys] = measure(sys.argv[2],0,keys,4,2)
    compare_live(row,shapes[keys])
    v = row["verified"]
    assert v["checked"]==keys
    assert sum(o[-1][3] for o in owners)==m["retired"]
    assert sum(o[-1][4] for o in owners)==m["moved"]
    gets = v["deadlines"]["gets"]
    if name in FULL:
        assert (keys,gets,v["commands"]-gets)==(4194304,2039589,360411)
        assert m["initial"]==608499 and m["values"]==85731456
        assert v["history"]==dict(changed_keys=345377,updated_gets=85735)
    else:
        assert (keys,gets,v["commands"]-gets)==(65536,68040,11960)
