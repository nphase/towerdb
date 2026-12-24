# SPDX-License-Identifier: BUSL-1.1
"""Cross-clock checks for the versioned client, including the drain."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import random
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"ci"))
import versioned_report as v


def rejects(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent endpoint evidence")


# A read forwarded from origin 1 to owner 0. No clocks are synchronized.
r = (1,0,1,1,0,100,120,125,170,0,0,175,200,0,0,101,106,176,180,122,123,1,0,2,1)
stamps = (0,25,600,500,50,45,550,4)
assert v.path(r,0,True,0) == "issued"
assert v.split(0,15,stamps,r) == (15,10,575,80,100,355)
for offset in (10**9,10**17):
    moved = tuple(x+offset if 5 <= i <= 20 and x else x for i,x in enumerate(r))
    assert v.path(moved,0,True,0) == "issued"
    assert v.split(0,15,stamps,moved) == v.split(0,15,stamps,r)
for i, bad in ((0,2),(2,2),(3,4),(4,2),(7,110),(8,118),(11,119),(18,150),(22,5),(23,4),(24,0)):
    rejects(v.path,r[:i]+(bad,)+r[i+1:],0,True,0)
for i, bad in enumerate((2,10,200,700,490,552,44,0)):
    rejects(v.split,0,15,stamps[:i]+(bad,)+stamps[i+1:],r)
# A final server write timestamp can fall outside the observed client
# interval. The conservative floor and clipped cost cannot go negative.
long_write = r[:12]+(900,)+r[13:]
assert v.split(0,15,stamps,long_write)[-1] == 0
assert v.costs(10,575,45,0,800,50,0,6,14,10) == (540,585,10,535,585,585,0,579,571,575)
spans = v.Coverage([(103,110),(105,110),(108,114),(118,124)])
assert v.wait_parts(r,spans) == (6,14,10)
assert v.wait_parts(r,v.Coverage([])) == (6,14,0)
offsets, _ = v.index(v.ROW.pack(*r),1)
assert list(offsets) == [0]
rejects(v.index,v.ROW.pack(*r)*2,2)
rejects(v.index,v.ROW.pack(*r),2)
rejects(v.index,v.ROW.pack(*r[:-1],0),1)
assert v.order(False,True) == ("macos","linux","linux","macos")
assert v.costs(10,v.THRESHOLD,0,50,100,30,200)[4:6] == (10+v.THRESHOLD,10+v.STRIDE)
assert v.costs(10,v.THRESHOLD-1,0,50,100,30,200)[4:6] == (10+v.STRIDE,9+v.THRESHOLD)

# Check replay ordering, including across changes in cache path and
# sequences where an earlier improvement drains the connection.
rng = random.Random(67)
clocks = [0]*len(v.EXPERIMENTS)
actual = 0
for n in range(2000):
    other = rng.randrange(10000)
    duration = rng.randrange(10**7 if n%7 == 0 else 200000)
    server = rng.randrange(1, duration+3)
    read = rng.randrange(server)
    gap = rng.randrange(duration+1)
    rest = max(0, duration-server-gap-rng.randrange(1000))
    costs = v.costs(other,duration,read,0,server,gap,rest)
    due = n*v.STRIDE
    actual = max(due,actual)+other+duration
    clocks = [max(due,c)+t for c,t in zip(clocks,costs,strict=True)]
    assert max(clocks) <= actual and due <= clocks[v.EXPERIMENTS.index("floor_only")] <= min(clocks[:4])

with redirect_stdout(StringIO()) as out:
    v.report()
tables = out.getvalue().strip().split("\n\n")
docs = (ROOT/"docs/versioned-pair.md").read_text()
assert len(tables) == 8 and all(t in docs for t in tables)
folder = v.ARCHIVE/"protect-pair-1"
row, data = v.read(folder), json.loads((folder/"timing").read_text())
rejects(v.summary,row,data,"macos")
for field in ("reply","rtt_gap","late","count","short_floor","met_end","short_read"):
    copy = deepcopy(data)
    p = copy["windows"][0]["paths"]["cached"]
    p[field] = p["count"]+p[field]+1
    rejects(v.summary,row,copy,"linux")
for field in ("short_commit_ns","short_queue_ns"):
    copy = deepcopy(data)
    p = copy["windows"][0]["paths"]["cached"]
    p[field] = p["queued"]+1
    rejects(v.summary,row,copy,"linux")
for field in ("probes","issued","inline","set","cached"):
    copy = deepcopy(data)
    copy["counts"][0][field] = copy["counts"][0].get(field,0)+1
    rejects(v.summary,row,copy,"linux")
for idx in (0,2,3):
    copy = deepcopy(data)
    x = copy["examples"][0]
    if idx == 0:
        x[0] += 1
    else:
        x[idx][-1] = 0
    rejects(v.summary,row,copy,"linux")
copy = deepcopy(data)
copy["windows"][0]["replay"]["no_gap"] = v.RATE
rejects(v.summary,row,copy,"linux")
