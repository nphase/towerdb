# SPDX-License-Identifier: BUSL-1.1
"""Check controller reuse, serial queues and the published endpoint evidence."""
from contextlib import redirect_stdout
from copy import deepcopy
from hashlib import sha256
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
import packed_timing as p
import packed_progress as progress


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"accepted invalid input to {fn.__name__}")


def target(*records):
    raw = p.HEADER.pack(3,len(records),len(records),0)
    raw += b"".join(p.COMMAND.pack(*row) for row in records)
    return p.Target(raw,10,2048)


# A CID may be live on two controllers at the same time, then reused.
first = (1,4,2,1,22,25)
peer = (17,4,2,1,23,26)
next_read = (1,4,2,1,33,40)
device = target(first,peer,next_read)
x = [0]*33
x[6:9] = [18,21,29]
x[11] = 30
x[25:] = [1,4,2,1,20,28,27,3]
reject(device.read,x[:27]+[3]+x[28:])       # wrong sector
reject(device.read,x[:4]+[2]+x[5:])        # wrong controller
assert device.read(x)==first
reject(device.read,x)
x[4] = 1
assert device.read(x)==peer
x[4] = 0
x[6:9] = [30,32,43]
x[11] = 44
x[29:32] = [31,42,41]
assert device.read(x)==next_read
reject(target,first,(1,4,2,1,24,30))
reject(target,(0,4,2,1,22,25))

# A different controller can complete out of order and split a gap.
# A tied event at a gap boundary is allowed. An interior event is not.
g = p.GAP
raw = target((1,4,2,1,20,20+g),(81,4,5,1,30,40),
             (129,5,0,0,20+2*g,20+2*g),(1,4,2,1,20+3*g,21+3*g)).raw
snapshot = dict(origin=20,last_ns=4*g,target=dict(reads=2,writes=1,flushes=1),
                trace=dict(nvme=sha256(raw).hexdigest()))
record = progress.gaps(raw,snapshot)
assert record["gaps"]==[[g,2*g],[2*g,3*g]] and record["events"]==8
request = [0]*33
request[7] = 20+g
request[29] = 20
snapshot["slow"] = [(0,0,[],request,(1,4,2,1,20+3*g,21+3*g))]
stats = progress.analyze(snapshot,record,[[g,2*g]])
assert stats["distinct"]==2 and stats["joint"]==stats["gap"]==1 and not stats["empty"]
assert stats["before"]==stats["after"]==1 and stats["post"]==2*g
request[7] += g
stats = progress.analyze(snapshot,record,[[g,2*g]])
assert stats["empty"]==1 and stats["joint"]==0
reject(progress.gaps,raw[:-1],snapshot)
reject(progress.analyze,snapshot,dict(record,events=7),[])
reject(progress.analyze,snapshot,dict(record,gaps=[[g,3*g+1]]),[])
reject(progress.analyze,snapshot,dict(record,gaps=[[g,2*g],[g,3*g]]),[])

# Two records in a single publication followed by a rotated descriptor.
writes = [(65,0,2,2,20,25),(65,1,4,1,26,28),(129,2,0,0,30,35),
          (65,3,2047,1,40,45),(129,4,0,0,50,55)]
later = [(65,0,5,1,62,65),(129,1,0,0,67,70),(65,2,1536,1,71,75),(129,3,0,0,80,85)]
bounds = (29,39,49,58)
device = target(*writes,*later)
assert device.publication(0,18,bounds)==writes
assert device.publication(0,60,(66,70,77,87))==later
for i in (2,3,4):
    reject(target(*(writes[:i]+writes[i+1:])).publication,0,18,bounds)
reject(target(*writes).publication,0,18,(29,39,49,54))
model = [[0,12,509,0,2,1,3]]
p.check_extents(target(*writes).raw,10,2048,model)
reject(p.check_extents,target(*writes).raw,10,2048,[[0,12,510,0,2,1,3]])
reject(p.check_extents,target(*writes).raw,10,2048,[[0,12,509,1,2,1,3]])
reject(p.check_extents,target(*writes[:-2]).raw,10,2048,model)
wrong = later.copy()
wrong[2] = (65,2,1537,1,71,75)
device = target(*writes,*wrong)
device.publication(0,18,bounds)
reject(device.publication,0,60,(66,70,77,87))

# A SET lasting 30 ms and GET lasting 20 ms cross the 47 ms line
# together. A separate GET exactly on the boundary also counts.
assert p.percentile([1024]*99+[2000],100)==1025
assert p.percentile([1024]*100,100)==1024
stream = bytearray()
previous = [0]*p.LANES
for i in range(p.RATE):
    lane = i%p.LANES
    due = 10+i*p.TICK
    sent = max(previous[lane],due)
    previous[lane] = sent+{0:30000000,16:20000000,1:p.FLOOR}.get(i,1)
    stream.extend(p.CLIENT.pack(due,sent,previous[lane],i,2 if i==0 else 1,0))
assert p.tails(stream,10)==[dict(reads=3,prior=1,own=1,combined=1,both=0,queues=2,shorter=1)]


with redirect_stdout(StringIO()) as tables:
    runs = p.report(sys.argv[1])
doc = (root/"docs/packed-timing.md").read_text()
parts = tables.getvalue().strip().split("\n\n")
assert len(parts)==11 and all(t in doc for t in parts)
row,t,windows,watch,_,_ = runs["advance"]
reject(p.policy,row,False)
bad = deepcopy(row)
bad["advanced"][0]["queued_commit_gets"] = -1
reject(p.policy,bad,True)
bad = deepcopy(watch)
bad[0][1] += 1
reject(p.validate,row,t,windows,bad)
# Every stored chain command is checked, including both barriers.
get = next(i for i,x in enumerate(t["chain"]) if x[2][4]==1)
write = next(i for i,x in enumerate(t["chain"]) if x[2][4]==2)
tail = next(i for i,w in enumerate(t["tails"]) if w)
for path,change in (
    (("windows",0,"get_max"),1),
    (("by_owner",1,"end_page"),1),
    (("target","flushes"),-1),
    (("read_counts",2),1),
    (("trace","nvme"),"ab"),
    (("overlap","get",0),1),
    (("sums","get_dispatch"),1),
    (("first","get_prior"),1),
    (("replay","no_service"),1),
    (("tails",tail,"reads"),1),
    (("chain",1,1),1),
    (("chain",get,4,0,1),1),
    (("chain",get,3,29),1000000000),
    (("chain",write,4,-1,0),-64),
    (("chain",write,4,-2,2),-512),
    (("chain",write,4,-3,0),-64),
):
    bad = deepcopy(t)
    obj = bad
    for k in path[:-1]:
        obj = obj[k]
    obj[path[-1]] += change
    reject(p.validate,row,bad,windows,watch)
bad = dict(t,slow=t["slow"][1:])
reject(p.validate,row,bad,windows,watch)
