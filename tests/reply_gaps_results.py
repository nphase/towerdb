# SPDX-License-Identifier: BUSL-1.1
"""Check queue counterfactuals, attachment of the sidecar, and both clock models."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import sys
import tempfile

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(repo/"ci"))
import inbox_replay
import reply_gaps as rg
import request_gaps as gaps


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"invalid evidence accepted by {fn.__name__}")


# A request is posted while an earlier data command has 50 us of excess
# remaining. Its own flush and descriptor follow an unrelated command.
events = [(ord(kind),start,end,9,end,40000) for kind,start,end in (
    ("B",1,400000), ("F",400000,420000), ("D",420000,430000), ("F",430000,440000),
    ("B",450000,700000), ("F",700000,990000), ("D",990000,1300000), ("F",1300000,1310000))]
slow = list(rg.slow_writes(events))
assert [e[2] for e in slow] == [0,1,2]
commands = [(slow,[e[1] for e in slow])]
reject(list,rg.slow_writes(events[:2]+events[:1]))
reject(list,rg.slow_writes(events[2:]))
x = [0]*19
x[2],x[5],x[6],x[7],x[11] = 2,100000,440000,450000,1350000
x[15],x[16] = 120000,350000
assert [(b-a,k,own) for a,b,k,_,_,own in rg.affected(x,commands)] == [
    (50000,0,False),(40000,1,True),(60000,2,True)]
samples = ([100000],[1350000],[100000],[1350000],[])
clock = rg.Clocks(samples,0)
parts = rg.budget(x,commands,clock,100000,1350000,450000,1350000)
assert parts == (450000,0,450000,0,0,100000,150000,100000,50000,40000,60000,0)
phases = [([["P",10000,160000,20000],["A",200000,400000,180000]],[160000,400000])]
assert rg.handoff(x,clock,phases,210000,340000) == (230000,210000,190000,40000,20000)
x[2] = 1
assert len(list(rg.affected(x,commands))) == 1
reject(rg.Clocks,([10],[50],[0],[100],[]),0)
reject(rg.Clocks,([10],[50],[0],[100],[]),5)

# The offset changes direction. All valid bounds must still contain the
# known time, and guaranteed overlap must fit the true intersection.
def actual(t):
    return t+25000+min(t,2000000-t)//25


a,b = [120000,780000,1000000,1500000],[400000,800000,1220000,1900000]
clock = rg.Clocks(([actual(t)-5 for t in a],[actual(t)+8 for t in b],a,b,[]),5)
for t in range(0,2000000,793):
    assert clock.earliest(t) <= actual(t) <= clock.latest(t)
    overlap = max(0,min(1400000,actual(t+75000))-max(410000,actual(t)))
    assert 0 <= clock.inside(410000,1400000,t,t+75000) <= overlap

with tempfile.TemporaryDirectory() as name:
    path = Path(name)/"gaps"
    trace,raw = b"client",gaps.ROW.pack(401,1111)
    path.write_bytes(gaps.MAGIC+sha256(trace).digest()+sha256(raw).digest()+raw)
    assert gaps.read_recording(path,trace) == raw
    reject(gaps.read_recording,path,b"other client")
    path.write_bytes(path.read_bytes()[:-1])
    reject(gaps.read_recording,path,trace)


def records(name):
    return list(map(json.loads,(repo/"docs/results"/(name+".jsonl")).read_text().splitlines()))


doc = (repo/"docs/reply-gaps.md").read_text()
archive = records("gce-inbox-replay")
assert "\n".join(inbox_replay.table(archive)) in doc
refs = list(inbox_replay.sources())
long = [e for d,r in zip(archive,refs,strict=True) for e in inbox_replay.replay(d,r)]
assert len(long) == 97 and sum(e[-1] >= 5000000 for e in long) == 96
assert sum(e[3]-e[-1] for e in long) == 1672858
assert max(e[4] for e in long) == 168710 and max(e[5] for e in long) == 451734
assert sum(d["counts"][1] for d in archive) == 7206770
bad = deepcopy(archive[0])
bad["events"][0][3] = 999999999
reject(inbox_replay.replay,bad,refs[0])
reject(inbox_replay.replay,archive[1],refs[0])
reject(inbox_replay.replay,dict(archive[0],events=archive[0]["events"][:-1]),refs[0])

rows = records("docker-reply-gaps")
assert "\n".join(rg.table(rows)) in doc
reject(rg.paired,rows[:3])
reject(rg.paired,rows[::-1])
assert sum(sum(o[k] for k in "BDF") for r in rows for o in r["publications"]["owners"]) == 5029316
assert sum(o["commits"] for r in rows for o in r["publications"]["owners"]) == 1256971
assert [sum(d["joined"]["large"][k] for d in rows) for k in rg.CASES] == [
    39279,28777,11126,38828,26963,16611,38420,33653,11235,37877]
for path,v in ((("trace_sha256",),"missing"), (("rate",),5), (("peak","head"),0),
               (("peak","phases",0,1),0), (("peak","request",2),1),
               (("totals","GET","concurrent"),10**16), (("totals","SET","post"),0),
               (("large","full_gap"),100000), (("scenarios","full_gap","elapsed_ns"),0)):
    corrupt = deepcopy(rows[0]["joined"])
    cursor = corrupt
    for part in path[:-1]:
        cursor = cursor[part]
    cursor[path[-1]] = v
    reject(rg.verify,corrupt,rows[0],0)
reject(rg.portable,rows[0]["joined"],rows[1]["relaxed"])

# On distinct hosts every traced minute also has an uninstrumented
# counterpart on the same layout. Check the original order and recovery
# ledger before comparing where the extra waiting appears.
remote = records("gce-reply-gaps")
trials = records("gce-paired-rotation")
remote_doc = (repo/"docs/paired-ssd.md").read_text()
assert "\n".join(rg.schedule(remote,trials)) in remote_doc
assert "\n".join(rg.stages(remote)) in remote_doc
assert sum(t["checked"] for t in trials) == 464000
assert sum(t["SET"]["samples"] for t in trials) == 1152000
assert sum(t["GET"]["samples"] for t in trials) == 6528000


def check_order(test):
    list(rg.schedule(remote,test))


reject(check_order,trials[::-1])
reject(check_order,trials[:-1])
for field,value in (("kernels",{"client":"a"*64,"server":"b"*64}),
                    ("checked",57999), ("digest","bad"), ("publication_trace",1)):
    changed = deepcopy(trials)
    changed[2][field] = value
    reject(check_order,changed)
reject(rg.paired,remote[:2]+rows[2:])
for item in remote:
    joined = item["joined"]
    assert "relaxed" not in item
    for stage in rg.STAGES:
        changed = deepcopy(joined)
        del changed["scenarios"][stage]
        reject(rg.verify,changed,item,5)
        changed = deepcopy(joined)
        changed["scenarios"][stage]["elapsed_ns"] -= 1
        reject(rg.verify,changed,item,5)
    changed = deepcopy(joined)
    changed["totals"]["GET"]["descriptor"] += 1
    reject(rg.verify,changed,item,5)

from pcie_commands import concurrent

assert "\n".join(rg.origins(remote)) in remote_doc
assert sum(w["late"] for t in trials for w in t["windows"]) == 6177658
for pages,miss,blocked,commands,data,aligned in (
        (2,3084258,124885937661,13390,71,2281), (512,3093400,4411056742,59,93,0)):
    group = [t for t in trials if t["info"]["scratch_descriptor_pages"] == pages]
    assert sum(w["late"] for t in group for w in t["windows"]) == miss
    assert sum(t["DISPATCH"]["blocked_ns"] for t in group) == blocked
    items = [r for r in remote if r["row"] in group]
    assert sum(o["descriptor"][0] for r in items for o in r["commands"]) == commands
    assert sum(o["data"][0] for r in items for o in r["commands"]) == data
    assert sum(concurrent(r["commands"])["aligned"] for r in items) == aligned
assert sum(sum(o[k] for k in "BDF") for r in remote for o in r["publications"]["owners"]) == 4898457
assert sum(o["commits"] for r in remote for o in r["publications"]["owners"]) == 1218947
assert not any(o["long"][k]["ms"] for r in remote for o in r["publications"]["owners"] for k in "BDF")
for item in remote:
    replay = item["joined"]["scenarios"]
    assert all(replay[k]["p99_ns"] == replay["observed"]["p99_ns"]
               for k in ("data","first_flush","final_flush"))
    assert replay["descriptor"]["p99_ns"] == replay["callbacks"]["p99_ns"]

peak = remote[-1]["joined"]["peak"]
witness = peak["neighbors"]
assert (peak["head"],peak["slot"],witness["witness"][0]) == (712232,712252,712469)
assert (witness["delay"],len(witness["client"]),len(witness["server"])) == (14589862,102,44)
for path in (("delay",),("witness",1),("client",0,0),("server",0,2)):
    damaged = deepcopy(peak)
    cursor = damaged["neighbors"]
    for key in path[:-1]:
        cursor = cursor[key]
    cursor[path[-1]] += 1 if path[0] != "server" else 100000000
    reject(rg.verify_neighbors,damaged,5)
