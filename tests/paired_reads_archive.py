# SPDX-License-Identifier: BUSL-1.1
"""Verify paired read evidence against the ledgers and reject altered runs."""
from contextlib import redirect_stdout
from copy import deepcopy
import gzip
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from paired_reads_report import (ARCHIVE, LANES, SLOT, SSD_FLOOR, concurrent_waits, progress,
                                 report, traffic, validate)
from cycle_ledger import stream
from paired_reads_trace import predecessors, replay, report as traced_report, TIMING
from paired_queues import (Arrays, Exchange, PERIOD, bursts, common_wait, nested_reply, outstanding,
                           queues, reduced)


def reject(fn,*args):
    try:
        with redirect_stdout(StringIO()):
            fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent paired read evidence")


with redirect_stdout(StringIO()) as out:
    rows,runs = report(sys.argv[1])
doc = (root/"docs/paired-reads.md").read_text()
for block in out.getvalue().strip().split("\n\n"):
    assert block in doc

delayed = (ARCHIVE/"delay.txt").read_text().splitlines()
labels = [("native","0"),("native","1"),("seastar","1"),("seastar","0")]
for line,label in zip(delayed,labels,strict=True):
    tag,engine,enabled,length,miss,total = line.split()
    assert tag=="PAIRED" and (engine,enabled)==label and length=="7"
    assert 0<int(miss)<int(total) and int(total)>=250_000_000
    assert (int(miss)<100_000_000)==bool(int(enabled))

assert all(r["GET"]["p99_ns"]>=250000 and r["CAPACITY"]["refused"]==0 for r in rows)
assert [sum(e[-2] for e in progress(r)) for r in rows]==[0,0,4927,6634]
reject(traffic,rows[::-1])
bad = deepcopy(rows)
bad[2]["windows"][3]["backlog"] = 16001
reject(traffic,bad)
for k in ("mget_paired","mget_reads","mgets"):
    bad = deepcopy(rows)
    bad[1]["info"]["owners"][0][k] -= 1
    reject(traffic,bad)
bad = deepcopy(rows)
bad[0]["arrays"]["times"][0][1] += 1
reject(traffic,bad)

# Verify the rounding bound against the actual operation pattern at
# every phase. Each lane repeats after twenty of its own commands.
schedule = stream(7820,16000)
for lane in range(LANES):
    reads = [not write for _,write in schedule[lane::LANES]]
    assert reads==reads[:20]*40
    for phase in range(20):
        for n in range(21):
            assert sum(reads[phase:phase+n])>=17*n//20

# Synthetic unfinished suffixes with known slots and active connections.
# No request in the suffix finishes until just after the boundary.
for active in (1,4,10,17,20):
    for depth in (40,73,100,255,799):
        for span in (SSD_FLOOR,800*SLOT-1,800*SLOT,800*SLOT+1):
            unfinished = [range(16000+i-depth*LANES,16000,LANES) for i in range(active)]
            stalled = [[j for j in slots[1:] if j*SLOT<10**9-span and not schedule[j][1]]
                       for slots in unfinished]
            truth = sum(map(len,stalled))
            w = dict(backlog=active*depth,late=truth,blocked_ns=span*truth,
                     max_ns=depth*LANES*SLOT+1)
            lower,sockets = concurrent_waits(w,0,span)
            assert lower<=truth and sockets<=sum(map(bool,stalled))
            assert concurrent_waits(w,w["backlog"],span)==(0,0)

for name,(row,*rest) in runs.items():
    def reject_change(*path):
        bad = deepcopy(row)
        where = bad
        for key in path[:-1]:
            where = where[key]
        where[path[-1]] += 1
        reject(validate,name,bad,*rest)

    reject_change("verification","checked")
    reject_change("verification","pending_previous")
    reject_change("target_start","num_read_ops",0)
    reject_change("passes",0,"read","bytes_written",1)
    reject_change("passes",1,"startup_io","bytes_read",0)
    reject_change("passes",2,"scans",0,"workers")
    reject_change("passes",3,"scans",0,"owners","id_sum",1)
    for k in ("mgets","mget_paired","mget_reads","mget_shared","gets_during_mget","mget_collisions"):
        reject_change("passes",1,"counters",k,1)


with redirect_stdout(StringIO()) as out:
    traces,results,overlap,chains = traced_report()
for block in out.getvalue().strip().split("\n\n"):
    assert block in doc
assert all(r["sha256"][k]==rows[0]["sha256"][k] for r in traces for k in ("towerd","latency"))
assert sum(r[6] for r in results)==26026 and sum(r[4] for r in results)==26227
assert overlap==[[4,6,"47.185920",824,842,7,20]]
assert results[-1][-1]==0 and chains[-1][3:5]==[77,14]
data = bytearray(gzip.decompress((ARCHIVE/"trace/4.bin.gz").read_bytes()))
reject(replay,traces[-1],data[:-1])
data[-TIMING.size] ^= 1
reject(replay,traces[-1],data)
reject(predecessors,[],b"",1,0)

# Exact endpoints, gaps and the wrap to owner zero. Cross-check against
# direct intersection so adjacent windows never double charge a boundary.
times = [(1,PERIOD),(0,7),(100,500),(0,2*PERIOD),(PERIOD,PERIOD+8)]
arrays = Arrays(times)
reject(Arrays,[(0,PERIOD+1),(0,1)])
for start in (0,1,5,PERIOD,PERIOD+7,3*PERIOD,5*PERIOD):
    for end in (start,start+1,start+PERIOD,7*PERIOD):
        for owner in range(4):
            spans = [max(0,min(end,b)-max(start,a)) for a,b,_ in arrays.calls]
            assert arrays.overlap(start,end,owner)==(sum(spans[owner::4]),sum(spans))

# A SET can cross first and leave a GET above the threshold. Reset the
# next busy period on equality, and exclude SET-only crossings.
period = LANES*SLOT
a = Exchange(0,True,0,0,1,SSD_FLOOR+period)
b = Exchange(LANES,False,1,a.finish,a.finish+1,a.finish+2)
assert not list(queues([a]))
assert list(queues([a,b]))==[(a,a,a,1)]
assert reduced([[a,b]],Arrays([(0,period*2)]))==[[SSD_FLOOR-2*period+2],[2],
                                                   [SSD_FLOOR-2*period+2],[2]]


def sample(slot,send,finish,owner=0):
    return Exchange(slot,False,owner,slot*SLOT,send,finish)


# A completion exactly at the next due time must leave no inherited wait.
free = sample(0,0,period)
late = sample(LANES,period,period+SSD_FLOOR)
assert list(queues([free,late]))==[(late,late,late,1)]
c = sample(1,2*SLOT,4*SLOT)
d = sample(0,SLOT,5*SLOT)
lanes = [[d],[c]]
assert nested_reply(d,lanes) and not nested_reply(c,lanes)
assert not nested_reply(d,[[d],[sample(1,2*SLOT,4*SLOT,1)]])
assert not nested_reply(d,[[d],[sample(1,SLOT,4*SLOT)]])
assert not nested_reply(d,[[d],[sample(1,2*SLOT,5*SLOT)]])
assert common_wait(lanes)==((2*SLOT,2*SLOT,4*SLOT),0)
assert outstanding(lanes,2*SLOT,4*SLOT)=="2/0 0/0 0/0 0/0"
reject(outstanding,lanes,2*SLOT,5*SLOT)
assert common_wait([[d],[sample(1,5*SLOT,6*SLOT)]])==((0,0,0),0)
# Transitive overlaps belong together. Merely touching the end starts
# another burst, including when the input arrives out of order.
parts = [sample(i,i*SLOT,(i+2)*SLOT) for i in (4,0,1,2)]
assert [len(g) for g in bursts([(r,r,r,1) for r in parts])]==[3,1]
