# SPDX-License-Identifier: BUSL-1.1
"""Check queue attribution, both replay thresholds and the archived experiment."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import random
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import versioned_queue_report as q


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent queue evidence")


# A slice that crosses both ends of the wait. Adjacent intervals
# share one boundary. Two members of a publication count just once.
spans = q.cover([("C",(10,13,18,20,34))],q.Coverage([(45,50),(45,50)]),[(38,43)])
assert q.portion(spans,12,47) == (1,5,2,14,2,5,6)
assert q.portion(spans,12,12) == (0,)*7
assert q.portion(spans,34,38) == (0,0,0,0,0,0,4)
reject(q.cover,[("C",(1,3,5,10,15))],q.Coverage([(12,32)]),[])
reject(q.cover,[],q.Coverage([(12,21)]),[(11,13)])
reject(q.portion,spans,20,19)
rng = random.Random(13)
for _ in range(500):
    start,end = sorted((rng.randrange(60),rng.randrange(60)))
    expected = [0]*7
    for t in range(start,end):
        expected[next((i for i,(a,b) in enumerate(((10,13),(13,18),(18,20),(20,34),(45,50),(38,43)))
                       if a <= t < b),6)] += 1
    assert q.portion(spans,start,end) == tuple(expected)

windows = [dict(gets=100,late=i,second=i+1,p99_ns=200+i) for i in range(60)]
assert q.concentration(windows) == (229,60,59,285,1770)
reject(q.concentration,windows[:-1])
reject(q.concentration,windows[1:]+[dict(windows[0],late=101)])
with redirect_stdout(StringIO()) as out:
    q.report()
tables = out.getvalue().strip().split("\n\n")
doc = (ROOT/"docs/versioned-queue.md").read_text()
assert len(tables)==8 and all(table in doc for table in tables)
folder = q.ARCHIVE/"protect-queue-3"
row = q.read(folder)
data = json.loads((folder/"timing").read_text())
reject(q.controls,row,False,True)
reject(q.controls,row,True,False)
for field in ("maintenance_gets","independent_gets","before_clean_gets"):
    changed = deepcopy(row)
    changed["advanced"][0][field] = 10**9
    reject(q.controls,changed,True,True)
for key in ("get","put","short"):
    for metric in ("queue","load","foreground","clean_late"):
        changed = deepcopy(data)
        changed["queue"]["seconds"][0][key][metric] = 10**15
        reject(q.verify,changed,row)
for field in ("all_queue","foreground","clean","other_long","put_clean","get_queue_long"):
    changed = deepcopy(data)
    changed["queue"]["seconds"][0]["replay"][field] = 10**9
    reject(q.verify,changed,row)
changed = deepcopy(data)
changed["queue"]["slices"][2] += 1
reject(q.verify,changed,row)
changed = deepcopy(data)
next(w for w in changed["queue"]["seconds"] if not w["short"])["short"]["n"] = 1
reject(q.verify,changed,row)
