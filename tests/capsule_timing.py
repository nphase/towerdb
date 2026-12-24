# SPDX-License-Identifier: BUSL-1.1
"""Reject inconsistent transport, coverage and timing records."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import capsule_report as c


def reject(size,meta,stages):
    try:
        c.transfer(size,meta,stages)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent capsule counts or distribution")


assert c.prior_bound(100,[])==(c.THRESHOLD-1,0,0)
for k in (1,2,5):
    # 2^23 ns is represented exactly by the histogram.
    length = 1<<23
    head = [(9,11,11,length+11,0,0,0)]
    assert c.prior_bound(length*(k+1),head)==(length,k*length,k)

# Nearest rank at exactly 1% late stays below the threshold.
test = dict(capsule=16384,owners=[dict(inline_data=100,three_pages=100,stats=[[100]])],
            transfer=dict(p50=100,p99=100,peak=250000,late=1))
stage = [[100,260000,250001,1,0,0,100,259900]]
assert c.transfer(16384,test,stage)==(100,100,100,100,1)
reject(4096,test,stage)
reject(4096,dict(test,capsule=4096),stage)
for field,value in (("p50",101),("p99",250000),("peak",250002),("late",0),("p50",50)):
    reject(16384,dict(test,transfer=dict(test["transfer"],**{field:value})),stage)
for name,size,timed,seconds in c.trials():
    if not timed:
        continue
    meta = json.loads((c.ARCHIVE/name/"summary").read_text())
    stats = [o["stats"][0] for o in meta["owners"]]
    merged = [sum(values) for values in zip(*stats,strict=True)]
    merged[2] = max(s[2] for s in stats)
    c.transfer(size,meta,[merged])
    damaged = deepcopy(meta)
    damaged["owners"][0]["inline_data"] = 0 if size==16384 else stats[0][0]
    reject(size,damaged,[merged])

with redirect_stdout(StringIO()) as out:
    c.report()
tables = out.getvalue().strip().split("\n\n")
doc = (ROOT/"docs/capsule-timing.md").read_text()
assert len(tables)==6 and all(t in doc for t in tables)
