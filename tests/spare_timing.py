# SPDX-License-Identifier: BUSL-1.1
"""Exercise poll trace limits, clipping and queue attribution without live hardware."""
from pathlib import Path
import random
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from spare_clock import BUDGET, HEADER, MAX, ROW, SAMPLE, STRIDE, geometry, header, validate
from spare_report import covered, intervals, phase, remaining, union


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid socket recording accepted")


assert STRIDE==64+(48<<17) and ROW.size==48
assert geometry("wide",False)==(179200,150) and geometry("narrow",False)==(171008,150)
reject(geometry,"other",False)
rows = [(SAMPLE-1,SAMPLE,1,0,0,0),
        (SAMPLE+1,SAMPLE+1+BUDGET,2,4,3,0),
        (3*SAMPLE-1,3*SAMPLE,100,6,4,6)]
raw = [3,0,100,3*SAMPLE,3*SAMPLE+1,6,0,0]
bounds = header(HEADER.pack(*raw))
final = dict(ring_retired_pages=6,ring_relocated_pages=4)
validate(rows,bounds,final,SAMPLE+1,2*SAMPLE)

for key,value in ((0,0),(0,MAX+1),(1,1),(2,2),(3,0),(4,0),(5,0),(7,1)):
    bad = raw.copy()
    bad[key] = value
    reject(header,HEADER.pack(*bad))

for key,value in ((0,SAMPLE-1),(1,SAMPLE+BUDGET),(2,1),(3,2),(4,5),(5,5)):
    bad = list(rows[1])
    bad[key] = value
    reject(validate,[rows[0],tuple(bad),rows[2]],bounds,final,SAMPLE+1,2*SAMPLE)
reject(validate,rows[:-1],bounds,final,SAMPLE+1,2*SAMPLE)
reject(validate,rows,bounds,final,SAMPLE,2*SAMPLE)
reject(validate,rows,bounds,final,SAMPLE+1,3*SAMPLE)
reject(validate,rows,bounds,dict(final,ring_relocated_pages=3),SAMPLE+1,2*SAMPLE)

# Clip both boundary intervals. Sub-budget fragments are never counted.
owners = [[(-20,BUDGET,1,0,0,0),(2*BUDGET,4*BUDGET,2,2,1,0)],
          [(-2,BUDGET-1,1,0,0,0)]]
assert intervals(owners,3*BUDGET)==[(0,BUDGET,False),(2*BUDGET,3*BUDGET,True)]
assert intervals(owners,3*BUDGET-1)==[(0,BUDGET,False)]
rng = random.Random(103)
for _ in range(200):
    ranges = []
    for _ in range(rng.randrange(20)):
        a = rng.randrange(100)
        ranges.append((a,a+rng.randrange(1,10)))
    merged = union(ranges)
    starts = [a for a,_ in merged]
    for i in range(120):
        j = i+rng.randrange(1,12)
        actual = sum(any(a<=t<b for a,b in ranges) for t in range(i,j))
        assert covered(merged,starts,i,j)==actual

# Four independent replies. One matches an owner, one a worker, one
# starts exactly at the end of the last gap and one straddles the stop.
prefix = [[0,1] for _ in range(4)]
ms = 10**6
trace = dict(workers=[dict(gaps=[[10*ms,15*ms]])],
             exchanges=[[slot,start*ms,start*ms,end*ms,0,0,0] for slot,(start,end)
                        in enumerate(((1,6),(9,14),(15,20),(16,21)))])
drop,cut = remaining(prefix,trace,[(6*ms-BUDGET,6*ms,False)],20*ms)
assert drop==[3,2,1,3,2,1,0]
assert cut==[15*ms,BUDGET,4*ms,3,3,0]

# The qualified 8 ms common gap crosses the prediction boundary.
# Count both fragments but discard both full overlapping arrival seconds.
samples = dict(gaps=[[9498*ms,9506*ms]])
trace = dict(workers=[samples,samples],observer=samples,phase_ns=0)
windows = [dict(gets=3,late=2,own_late=1)]*11
assert phase(trace,[(9498*ms,9506*ms,False)],windows)==[1,1,"6.000","2.000",9,27,18,9]
assert phase(trace,[(9498*ms,9502*ms,False)],windows)==[1,0,"0.000","0.000",9,27,18,9]
