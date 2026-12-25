# SPDX-License-Identifier: BUSL-1.1
"""Guard disjoint poll attribution, socket waits and host clock evidence."""
from contextlib import redirect_stdout
from copy import deepcopy
from hashlib import sha256
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
import packed_work as w
from packed_work_report import report


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"accepted invalid {fn.__name__}")


polls = w.Polls((1,1500000,1000,500,2,8,15,250000),
                [(100000,500000,250000,0),(700000,1100000,150000,1)],2)
header = (2,2,6,0,5,5,10,20,3,1,1)
transitions = [(0,120000,1),(0,130000,5),(0,310000,1),(0,340000,0),
               (0,360000,3),(0,460000,0)]
raw = w.AIO_HEADER.pack(*header)+b"".join(w.CHANGE.pack(*r) for r in transitions)
digest = sha256(raw).hexdigest()
parts = w.timeline(header,transitions,polls,digest)
assert parts[:4]==[(100000,120000,0,0),(120000,130000,1,0),(130000,310000,5,0),
                  (310000,340000,1,0)]
assert parts[-1]==(700000,1100000,w.POLL,1)
cmds = w.TARGET_HEADER.pack(3,1,1,0)+w.COMMAND.pack(1,10,20,1,110000,360000)
w.check_calls(parts,cmds)
reject(w.check_calls,parts+parts,cmds)
reject(w.check_calls,[(130000,310000,6,0)],cmds)
reject(w.check_calls,[(130000,360001,5,0)],cmds)
reject(w.check_calls,[(109999,120000,5,0)],cmds)
assert list(w.clipped(parts,130000,320000))==[(130000,310000,5,0),(310000,320000,1,0)]
reject(w.timeline,header,transitions,polls,"")
reject(w.timeline,header,transitions[:-1],polls,digest)
reject(w.timeline,header[:-1]+(2,),transitions,polls,digest)
for index,change in ((0,(1,800000,1)),(1,(0,119999,5)),(2,(0,310000,0)),(5,(0,460000,1))):
    bad = list(transitions)
    bad[index] = change
    encoded = w.AIO_HEADER.pack(*header)+b"".join(w.CHANGE.pack(*r) for r in bad)
    reject(w.timeline,header,bad,polls,sha256(encoded).hexdigest())

# The second GET straddles the short gap between recorded steps. Two
# overlapping waits each contribute their own time to the per-GET totals.
waits = [(0,110000,330000),(1,260000,800000)]
windows = [dict(away=460000,checking=100000)]
counts = w.intersect(parts,waits,2,1200000,windows)
assert counts==dict(other=70000,submit=60000,io_read=230000,send=100000,poll=100000)
reject(w.intersect,parts,waits[::-1],2,1200000,windows)
reject(w.intersect,parts,waits[:1],2,1200000,windows)
reject(w.intersect,parts,[(1,500000,700000)],2,1200000,[dict(away=0,checking=0)])
reject(w.intersect,parts,[(8,300000,310000)],2,1200000,[dict(away=10000,checking=0)])

# A delayed GET blocks the next command on the same lane. Removing the
# read submission changes the later deadline without changing its service.
trace = dict(origin=2,last_ns=1400000,
             work=dict(header=header,changes=transitions),
             transport=dict(polls=(polls.header,polls.spans),waits=waits[:1],
                            windows=[dict(away=220000,checking=0)]))
clients = []
for i in range(17):
    due = 2+i*62500
    finish = 1300002 if i==0 else 1400002 if i==16 else due+100
    clients.append((due,due,finish,0,1 if i%16==0 else 2,0))
effect = w.replay(trace,clients,dict(target_work=digest))
assert effect["late"]["none"]==effect["late"]["io_write"]==2
assert effect["late"]["io_read"]==effect["late"]["submission"]==effect["late"]["both"]==1
reject(w.replay,trace,[(2,2,1300002,0,2,0)],dict(target_work=digest))

# Count only the host activity strictly within the simultaneous pause.
ms = 1000000
event = dict(samples=[(0,0,100),(200,25*ms,26*ms)],ticks=[ms,3*ms,9*ms,13*ms])
joint, = w.observer_intersections(2*ms,14*ms,[(0,10*ms),(11*ms,20*ms)],event)
assert joint["guest"]==0 and joint["host"]==2 and joint["host_span_ns"]==6*ms

with redirect_stdout(StringIO()) as output:
    runs = report(sys.argv[1])
doc = (root/"docs/packed-work.md").read_text()
tables = output.getvalue().strip().split("\n\n")
assert len(tables)==8 and all(table in doc for table in tables)
row,t,*_ = runs["io"]
for fields in (("work","header",4),("work","changes",0,1),("work","replay","late","both"),
               ("work","host","events",0,"stats","host"),("target_calls",0)):
    damaged = deepcopy(t)
    obj = damaged
    for key in fields[:-1]:
        obj = obj[key]
    obj[fields[-1]] += 1
    reject(w.details,row,damaged)
damaged = deepcopy(t)
damaged["transport"]["waits"].pop()
reject(w.details,row,damaged)
reject(w.details,dict(row,target_work=runs["first"][0]["target_work"]),t)
