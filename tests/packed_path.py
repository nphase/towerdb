# SPDX-License-Identifier: BUSL-1.1
"""Guard the NVMe/TCP last-byte boundary, poll timeline and published evidence."""
from contextlib import redirect_stdout
from copy import deepcopy
from hashlib import sha256
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
import packed_path as p
import packed_progress as progress
from packed_path_report import report


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"accepted invalid {fn.__name__}")


# First and last byte in separate sends. Readv starts after send returns.
cmd = (1,13,42,3,100,101)
code = p.tag(*cmd[:4])
tx = (code,500,20,30,40)
rx = (code,500,40,60,70)
assert p.split(10,cmd,tx,rx)==(10,10,10,20,0,10,30)
# An overlapping syscall contributes only once, even if the receiver
# has already finished by the time the scheduler resumes the sender.
assert p.split(10,cmd,tx,(code,500,25,35,55))==(10,10,5,0,5,15,45)
assert p.split(10,cmd,tx,(code,500,20,21,36))==(10,10,0,0,6,0,64)
reject(p.split,10,cmd,tx,(code,501,40,60,70))
reject(p.split,10,cmd,tx,(code,500,40,60,110))
reject(p.split,10,cmd,tx,(code,500,14,15,29))

# Equal CIDs across all four controller streams.
raw = p.HEADER.pack(3,4,4,0)
out = incoming = b""
for i in range(4):
    q = 16*i+1
    raw += p.COMMAND.pack(q,*cmd[1:])
    out += p.COUNT.pack(1)+p.CALL.pack(code+16*i,*tx[1:])
    incoming += p.COUNT.pack(1)+p.CALL.pack(code+16*i,*rx[1:])
clocks = p.Transport(out,incoming,raw,10,16,16000)
x = [0]*33
x[7] = 15
x[29] = 10
clocks.advance(0,(10,10,120),x,cmd,0,110,True)
reject(clocks.advance,0,(10,10,120),x,cmd,0,110,True)
reject(p.Transport,out,incoming[:-1],raw,10,16,16000)
reject(p.Transport,out,incoming[48:]+incoming[:48],raw,10,16,16000)

# Intersections must clip both boundaries, ignore adjacent intervals
# and leave a remainder when neither sample reaches the threshold.
head = (10,1000000,2000,100,2,8,15,250000)
events = [(100,300100,30000,0),(400100,700100,30001,1)]
timeline = p.Polls(head,events,20)
assert timeline.cover(200100,500100)==(100000,100000,200000,100000,100000)
assert timeline.cover(300100,400100)==(0,0,0,0,100000)
assert timeline.cover(401000,400999)==(0,0,0,0,0)
reject(timeline.cover,500,1100000)
reject(p.Polls,head,[events[0],(300000,700000,0,1)],20)
reject(p.Polls,head,[events[0],(400100,650099,0,1)],20)
reject(p.Polls,head,[events[0],(400100,700100,0,2)],20)
reject(p.Polls.unpack,b"",20)

# A long read on controller 3 spans three gaps. A write on controller 0
# ends as a flush on controller 1 starts. Count each GET at most once per
# summary column even if its wait spans the entire timeline.
g = p.GAP
activity_rows = [(49,4,2,1,g,4*g),(65,4,9,1,g,2*g),(145,4,0,0,2*g,3*g)]
raw = p.HEADER.pack(3,3,3,0)+b"".join(p.COMMAND.pack(*row) for row in activity_rows)
samples = []
for j,q in enumerate((1,17,33,49)):
    tag = p.tag(q,7,200,1)
    samples.append((j,(tag,500,g,g,g),(tag,500,4*g,4*g,4*g)))
trace = dict(origin=g,last_ns=3*g,trace=dict(nvme=sha256(raw).hexdigest()),
             target=dict(reads=1,writes=1,flushes=1),transport=dict(polls=[],samples=samples),
             slow=[],chain=[])
record = progress.gaps(raw,trace)
assert record["pending"]==[2,2,1]
groups,counts,peak = progress.activity(trace,record)
assert counts==(4,3,3) and peak==(g,1,1,0,2)
assert groups["Both"]["pairs"]==8 and groups["Both"]["free"]==4
assert groups["Both"]["tied"]==groups["Both"]["complete"]==1
assert groups["Reads"]["pairs"]==4 and groups["Reads"]["free"]==3
reject(progress.activity,trace,dict(record,pending=[2,1,1]))
reject(progress.activity,trace,dict(record,commands=activity_rows[:-1]))
reject(progress.activity,trace,dict(record,checksum=""))
reject(progress.activity,trace,dict(record,gaps=[[0,2*g],[2*g,3*g]],pending=[1,1]))
# An unrelated command shorter than 5 ms can still mark the gap boundary.
# A wait shorter than 5 ms must never enter the pair counts.
raw = p.HEADER.pack(3,2,2,0)+p.COMMAND.pack(1,0,1,1,g,g+1)+p.COMMAND.pack(17,0,1,1,2*g+1,2*g+2)
short = [(0,(1,500,g,g,g+2),(1,500,2*g+1,2*g+1,2*g+1))]
trace.update(trace=dict(nvme=sha256(raw).hexdigest()),target=dict(reads=2),
             transport=dict(polls=[],samples=short))
record = progress.gaps(raw,trace)
groups,counts,peak = progress.activity(trace,record)
assert groups["None"]["start"]==1 and counts==(0,0,0) and peak==(g,0,0,0,0)

with redirect_stdout(StringIO()) as output:
    runs = report(sys.argv[1])
doc = (root/"docs/packed-path.md").read_text()
tables = output.getvalue().strip().split("\n\n")
assert len(tables)==13 and all(table in doc for table in tables)
r,t,*_ = runs["watch"]
for fields in (
    ("counts",1),("windows",0,"reads"),("windows",0,"between"),
    ("windows",1,"checking"),("windows",2,"overlap_cross"),
    ("late","none"),("late","all"),("tail","none"),("samples",0,0),
    ("samples",0,1,0),("samples",0,2,1),("polls",0,6),("polls",1,0,2),
):
    bad = deepcopy(t["transport"])
    obj = bad
    for key in fields[:-1]:
        obj = obj[key]
    obj[fields[-1]] += 1
    reject(p.validate,r,dict(t,transport=bad))
bad = dict(t["transport"],samples=t["transport"]["samples"][1:])
reject(p.validate,r,dict(t,transport=bad))
reject(p.validate,dict(r,poll_group="bad"),t)
