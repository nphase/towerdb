# SPDX-License-Identifier: BUSL-1.1
"""Check target joins, poll boundaries, lane replay and retained workload results."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(repo/"ci"))
import read_timing as t


def reject(f, *args):
    try:
        f(*args)
    except ValueError:
        return
    raise AssertionError(f"invalid data accepted by {f.__name__}")


def load(suffix):
    path = repo/"docs"/"results"/f"docker-read-timing{suffix}.jsonl"
    return list(map(json.loads,path.read_text().splitlines()))


# Two overlapping publications in a SET group contribute only once.
commits = t.Coverage([(1,5),(2,6),(4,6),(8,9)])
phases = t.Coverage([(0,2),(4,7),(9,10)])
assert t.split_wait(0,12,commits,phases) == (3,3,3,3)
assert t.split_wait(2,5,commits,phases) == (2,0,1,0)
assert t.split_wait(6,6,commits,phases) == (0,0,0,0)
reject(t.Coverage, [(3,2)])

# Two sequential reads can reuse both the address and the CID.
one = t.READ.pack(1,2,3,1,100,150)
two = t.READ.pack(1,2,3,1,250,300)
header = t.HEADER.pack(1,2,2,0)
target, count, done = t.index(header+one+two,False)
assert count == done == 2
cmds = target[1,2]
polls = [101,150,155,201,240,290,360]
seen = set()
a = (1,2,3,1,50,175,0,3)
b = (1,2,3,1,200,330,3,3)
assert t.match(cmds,polls,a,seen) == ((50,100,150,150,175),False,2)
assert t.match(cmds,polls,b,seen) == ((200,250,300,300,330),False,0)
assert seen == {1,2}
reject(t.match,cmds,polls,a,seen)
reject(t.match,cmds[1:],polls,a,set())
# A poll starting after target completion brackets the remaining delivery.
assert t.match(cmds,[110,145,171],a,set()) == ((50,100,150,171,175),False,1)
for field,value in ((2,4),(3,2),(4,101),(5,125),(6,1),(7,0),(7,2)):
    invalid = list(a)
    invalid[field] = value
    reject(t.match,cmds,polls,invalid,set())
for raw in (header+one, header+one+one, header+two+one, header+one+two+b"!",
            t.HEADER.pack(1,2,1,0)+one+two):
    reject(t.index,raw,False)
reject(t.index,header+one+two,True)
bad_calibration = t.HEADER.pack(1,256,256,256)+b"".join(
    t.READ.pack(1,1,1,1,i*1000,i*1000+100) for i in range(256))
reject(t.index,bad_calibration,True)

sample = (0,)*5+(110,120,130,140,150,160,170)+(0,)*4+(114,)
assert t.set_costs(sample,100,180) == (10,10,10,10,10,10,10,10,40,4,6)
reject(t.set_costs,sample,111,180)
# A SET holds the next GET back by 350 us. Only one of the recorded
# stages in the SET is slow. Re-rank with an empty lane after catchup.
trace = [(True,1600000,1600000,0,0,0,0,0,0,0,0,1600000,0,0,1600000,0,0,0,0,0)]
trace.extend([(False,50000,0,0,0,0)]*40)
r = t.replay(trace)
assert r["original"]["max_ns"] == r["target"]["max_ns"] == 400000
assert r["s_flush"] == r["original"] and r["s_descriptor"] == r["s_commit"] == r["sets"]
assert r["sets"]["max_ns"] == 50000 and not r["sets"]["late"]
reject(t.replay,[(False,1,0,3,0,3)])
reject(t.replay,[trace[0][:-1]])

pilot,series,paired = map(load,("-pilot","","-paired"))
t.verify(pilot,pilot=True)
repeat = load("-repeat")
t.verify(repeat,pilot=True)
assert repeat[0]["timing"]["injected"] == 633
t.verify(series)
t.verify(paired,paired=True)
reject(t.verify,paired[::-1],False,True)
reject(t.verify,[dict(series[0],checked=0)]+series[1:])
reject(t.verify,[dict(paired[0],center=paired[0]["center"]+1)]+paired[1:],False,True)
for path in (("after",1),("stages","delivery","total_ns"),("first","target"),("blocked",),
             ("replay","original","p99_ns"), ("queue",2),("outside","target","n"),("inline","n"),("injected",)):
    changed = deepcopy(series[1])
    v = changed["timing"]
    for key in path[:-1]:
        v = v[key]
    v[path[-1]] += 1
    reject(t.verify_timing,changed,False)
assert pilot[0]["timing"]["injected"] == 619
assert sum(r["checked"] for r in pilot+series+paired+repeat) == 140760

assert sum(r["timing"]["matched"]["n"] for r in series+paired if "timing" in r) == 1558824
measured = [a for _,a in t.traced(series+paired)]
assert sum(a["verified"] for a in measured) == 75820
assert sum(a["replay"]["original"]["extreme"] for a in measured) == 10207
assert sum(a["blocked"] for a in measured) == 10103
assert sum(a["windows"]["minute"]["extreme"] for a in measured) == 10207
assert [sum(a["outside"][k]["late"] for a in measured) for k in ("target","next_poll")] == [2,15]
for label,a in t.traced(paired):
    if label in ("1","3","7"):
        wait = a["queue"]
        assert .17 <= (wait[0]+wait[2])/a["queued_ns"] <= .23
        assert a["replay"]["s_queue"]["p99_ns"] < a["replay"]["s_commit"]["p99_ns"]
report = (repo/"docs"/"read-timing.md").read_text()
for method in (t.table,t.costs,t.deadlines,t.windows,t.alternatives,t.writes,t.queues):
    assert "\n".join(method(paired)) in report
for method in (t.table,t.costs):
    assert "\n".join(method(series)) in report
print("Verified exact target, poll, callback, queue and recovery evidence")
