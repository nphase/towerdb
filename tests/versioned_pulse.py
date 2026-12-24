# SPDX-License-Identifier: BUSL-1.1
"""Check the clock prediction, chain attribution and actual restart artifacts."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import versioned_pulse as p
from version_watch import verify_chains
from pulse_report import classify, THRESHOLD
from stream_check import verify

second = p.SECOND
assert p.predictions(p.LOW,second) == [(0,second)]
assert p.predictions(p.LOW+1,second) == []
assert p.predictions(p.LOW,61*second-1) == [(0,second)]
assert p.predictions(p.LOW,61*second)[1] == (60*second,61*second)
assert p.measure([[0,THRESHOLD]],0,THRESHOLD) == THRESHOLD
assert p.measure([[0,THRESHOLD]],1,THRESHOLD) == 0

# Slot 20 on 16 sockets belongs to worker 1 of 3. Treating it as a
# 20-socket mixed record would incorrectly charge it to worker 0.
plan = dict(seconds=1,clients=16,poll_workers=3,rate=1600,watch_cpu=7)
clock = dict(visits=20000,first=-1,last=second,gaps=[])
trace = dict(phase_ns=p.LOW,threshold_ns=THRESHOLD,observer=deepcopy(clock),
             workers=[deepcopy(clock) for _ in range(3)],
             exchanges=[[20,12500000,12500001,18500000,0,0,0]])
trace["workers"][1]["gaps"] = [[13000000,18000000]]
stats = dict(LOAD=dict(drain_ns=0),DISPATCH=dict(after_get=0,after_set=0,blocked_ns=0),
             GET=dict(max_ns=6000000),SET=dict(max_ns=6000000))
assert verify_chains(plan,trace,stats,1)["exchanges"] == 1
assert classify(plan,trace)[3][1]["heads"] == 1
trace["observer"]["gaps"] = [[13000000,18000000]]
for rec in trace["workers"]:
    rec["gaps"] = [[13000000,18000000]]
assert classify(plan,trace)[3][0]["heads"] == 1


def rejects(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted damaged progress evidence")


for i,v in ((0,-1),(1,0),(2,19000000),(3,16000000),(4,1),(5,1),(6,100)):
    broken = deepcopy(trace)
    broken["exchanges"][0][i] = v
    rejects(verify_chains,plan,broken,stats,1)

with redirect_stdout(StringIO()) as out:
    p.report()
tables = out.getvalue().strip().split("\n\n")
doc = (ROOT/"docs/versioned-pulse.md").read_text()
assert len(tables)==6 and all(table in doc for table in tables)
lines = (p.ARCHIVE/"pilot"/"client").read_text().splitlines()
pos = next(i for i,line in enumerate(lines) if line.startswith("WATCH "))
with tempfile.TemporaryDirectory() as temp:
    path = Path(temp)/"client"
    path.write_text("\n".join(lines[:pos]+lines[pos+1:])+"\n")
    rejects(verify,path)
    for k,v in (("phase_ns",60*second),("threshold_ns",1),("workers",[])):
        bad = json.loads(lines[pos][6:])
        bad[k] = v
        path.write_text("\n".join(lines[:pos]+["WATCH "+json.dumps(bad)]+lines[pos+1:])+"\n")
        rejects(verify,path)
