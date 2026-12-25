# SPDX-License-Identifier: BUSL-1.1
"""Compare the sparse delay calculation with a direct per-command serial replay."""
from contextlib import redirect_stdout
from io import StringIO
from itertools import accumulate
from pathlib import Path
import random
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
from cache_schedule import generator
from reply_floor import FLOOR, LANES, RATE, SECONDS, STEP, TARGET_NS, THRESHOLD, replay, report, schedule, select


def direct(reads,lanes,events,step):
    # Simulate every arrival, even when it takes zero time. Count the
    # deadline inclusively. No prefix counts or inferred time ranges.
    cost = dict(events)
    ends = [0]*lanes
    late = tail = 0
    for slot,get in enumerate(reads):
        lane = slot%lanes
        due = slot*step
        elapsed = max(0,ends[lane]-due)+cost.get(slot,0)
        ends[lane] = due+elapsed
        if get:
            late += elapsed>=TARGET_NS
            tail += elapsed>=FLOOR
    return late,tail


# Carry exactly the remaining budget to the following read, then one ns less.
for threshold in (TARGET_NS,FLOOR):
    for delta in (-1,0):
        prefix = [[0,0,1]]
        expected = (int(delta==0),0) if threshold==TARGET_NS else (1,int(delta==0))
        assert replay(prefix,[(0,THRESHOLD+threshold+delta)],THRESHOLD)==expected

rng = random.Random(417)
for _ in range(150):
    lanes = rng.randrange(1,12)
    step = rng.randrange(1,3_000_001)
    reads = [rng.randrange(2) for _ in range(lanes*rng.randrange(1,64))]
    prefix = [list(accumulate(reads[lane::lanes],initial=0)) for lane in range(lanes)]
    events = [(i,rng.randrange(THRESHOLD,2*FLOOR)) for i in range(len(reads)) if rng.randrange(5)==0]
    assert replay(prefix,events,step)==direct(reads,lanes,events,step)
    # Removing the overlap with polling gaps can leave even a single ns.
    trimmed = [(i,1+duration%THRESHOLD) for i,duration in events]
    assert replay(prefix,trimmed,step,minimum=1)==direct(reads,lanes,trimmed,step)

for invalid in ([(0,THRESHOLD-1)],[(2,THRESHOLD)],[(0,FLOOR),(0,FLOOR)],[(1,FLOOR),(0,FLOOR)]):
    try:
        replay([[0,1,2]],invalid)
    except ValueError:
        pass
    else:
        raise AssertionError("accepted invalid reply sequence")

# A slow exchange can have a short reply. Exclude it even if it waited
# before the first send. Only the assigned worker's gap disqualifies a reply.
plan = dict(clients=2,seconds=1)
trace = dict(observer=dict(gaps=[]),workers=[dict(gaps=[]),dict(gaps=[[0,THRESHOLD]])],
             exchanges=[[0,0,1,THRESHOLD,0,0,0],[1,0,0,THRESHOLD,0,0,0],
                        [2,THRESHOLD,THRESHOLD,THRESHOLD+FLOOR,0,0,0]])
cases = select([[0,1,2],[0,0,1]],plan,trace)
assert cases["all"]==[(1,THRESHOLD),(2,FLOOR)]
assert cases["get"]==cases["longer"]==cases["unmatched"]==[(2,FLOOR)]
assert cases["set"]==cases["shorter"]==[(1,THRESHOLD)]

with redirect_stdout(StringIO()) as out:
    runs = report()
assert len(runs)==11
prefix = schedule()
reads = bytearray(RATE*SECONDS)
for lane in range(LANES):
    draw = generator(42+lane)
    for slot in range(lane,len(reads),LANES):
        draw(32)
        reads[slot] = draw(32)%100<85
assert sum(reads)==815808
for name,cases in runs.items():
    all_replies = cases["all"]
    assert sorted(cases["get"]+cases["set"])==sorted(cases["shorter"]+cases["longer"])==all_replies
    assert cases["get"]==[(i,d) for i,d in all_replies if reads[i]]
    assert cases["shorter"]==[(i,d) for i,d in all_replies if d<FLOOR]
    assert set(cases["unmatched"])<=set(all_replies)
    assert replay(prefix,all_replies)==direct(reads,LANES,all_replies,STEP),name
parts = out.getvalue().strip().split("\n\n")
doc = (ROOT/"docs/reply-floor.md").read_text()
assert len(parts)==3 and all(t in doc for t in parts)
