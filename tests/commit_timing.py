# SPDX-License-Identifier: BUSL-1.1
"""Check the commit timeline and the compact recordings used by the report."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import commit_report as c


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"accepted invalid {fn.__name__} input")


def io(kind,start):
    return [ord(kind),start,start+1,start+3,start+5,start+6,start+7,3]


# Two data writes in one publication, two SETs sharing both barriers.
group = [io(op,at) for op,at in zip("BBFDF",range(100,150,10))]
group[0][4] = 0  # callback inside a poll started before target completion
request = [1,0,2,0,0,84,99,102,122,132,142,149,150]+[0]*11+[1]
other = [2,*request[1:]]
pairs = c.REQUEST.pack(*request)+c.REQUEST.pack(*other)
ids = [(122,0),(122,1)]
assert c.index_sets(pairs,bytearray([1,1]))==[ids,[],[],[]]
reject(c.index_sets,pairs,bytearray([2,1]))
reject(c.index_sets,pairs,bytearray([1,0]))
reject(c.index_sets,pairs,bytearray([1,1,1]))
reject(c.index_sets,pairs+pairs,bytearray([1,1]))


def raw(commands,state=0):
    header = c.RECORD.pack(state,len(commands),1,0,0,0,0,0)
    return header+b"".join(c.RECORD.pack(*cmd) for cmd in commands)


counts,heads = c.account(raw(group),pairs,ids,False,{0,1})
assert [counts[k] for k in ("commands","groups","matched","sets")] == [5,1,1,2]
assert counts["stats"][0][5]==1 and [h[0] for h in heads]==[0,1]
queue,own = c.decompose([io("F",80)],group,request)
assert queue==[0,0,1,1,1,12] and own==[5,10,8,7,5,15]
reject(c.account,raw(group,3),pairs,ids,False,{})
reject(c.account,raw(group)*2,pairs,ids,False,{})
reject(c.account,raw(group[:-1]),pairs,ids,False,{})
reject(c.account,raw(group),pairs,ids[:1]+[(122,0)]*8,False,{})
reject(c.decompose,[io("B",77)],group,request)
reject(c.decompose,[io("B",93)],group,request)
for field,value in ((0,66),(2,124),(4,122),(5,128),(7,0),(7,(1<<20)+1)):
    bad = deepcopy(group)
    bad[2][field] = value
    reject(c.account,raw(bad),pairs,ids,False,{})
for field in (7,8,9,10,11):
    bad = request.copy()
    bad[field] -= 9
    reject(c.match,bad,group)

control = c.ARCHIVE/"control"
meta = json.loads((control/"summary").read_text())
row = json.loads((control/"result").read_text())
record = meta["owners"][0]
info = row["owners"][0],row["writes"][0]
reject(c.balanced,record,*info,False)
bad = deepcopy(record)
bad["stats"][0][9] += 1
reject(c.balanced,bad,*info,True)
bad = deepcopy(row["writes"][0])
bad["flush"][2] += 1
reject(c.balanced,record,info[0],bad,True)

with redirect_stdout(StringIO()) as out:
    c.report()
tables = out.getvalue().strip().split("\n\n")
doc = (ROOT/"docs/commit-timing.md").read_text()
assert len(tables)==8 and all(t in doc for t in tables)
