# SPDX-License-Identifier: BUSL-1.1
"""Cross-check the batch calculator, storage counters, recovery and published tables."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from append_packing import ARCHIVE, audit, report
from append_runtime import COUNT, commands, minimum
from packed_footprint import LIMIT, compare_live, measure, required, report as footprint, validate
from capacity_plan import trigger


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"accepted invalid {fn.__name__} input")


def change(row,path,delta):
    bad = deepcopy(row)
    obj = bad
    for k in path[:-1]:
        obj = obj[k]
    obj[path[-1]] += delta
    return bad


counter = sys.argv[2]
for start,count,n in ((0,1,1),(0,7,3),(2**32-404,2049,20),(100,8190,24),(54,8193,4),
                      (4540541164,528385,7),(LIMIT-1048576,1048576,64)):
    assert measure(counter,start,count,n,1)==measure(counter,start,count,n,5,reference=True)
for bad in ((LIMIT,1,4,1),(0,0,1,1),(0,1,65,1),(0,100,1,9)):
    assert subprocess.run([counter,*map(str,bad)],capture_output=True).returncode==2

with redirect_stdout(StringIO()) as tables:
    runs = report(sys.argv[1])
    full = footprint()
doc = (root/"docs/append-packing.md").read_text()
parts = tables.getvalue().strip().split("\n\n")
assert len(parts)==6 and all(part in doc for part in parts)
with redirect_stdout(StringIO()) as sparse_tables:
    sparse = report(sys.argv[1],sparse_only=True)
sparse_doc = (root/"docs/sparse-acks.md").read_text()
sparse_parts = sparse_tables.getvalue().strip().split("\n\n")
assert len(sparse_parts)==6 and all(part in sparse_doc for part in sparse_parts)
assert sparse["sparse"][0]["binaries"]["towerd"]==runs["control"][0]["binaries"]["towerd"]
runs.update(sparse)
for layout in ("ordinary","packed"):
    data = max(o[layout]["pages"] for o in full["owners"])
    for pct in (75,95):
        pages = required(data,pct)
        assert trigger(pages-1,pct)<=data<trigger(pages,pct)
for path in (("id_sum",),("samples",),("owners",0,"keys"),("owners",1,"large"),
             ("owners",2,"packed","pages")):
    reject(validate,change(full,path,1))

shapes = {}
for name,(row,expected,log,_) in runs.items():
    count = row["keys"]
    if count not in shapes:
        shapes[count] = measure(counter,0,count,4,2)
    compare_live(row,shapes[count])
    if name=="sparse":
        reject(audit,change(row,("verified","sparse_acks"),-1),expected,log,name)
    reject(compare_live,change(row,("append","preload",0,"commands"),1),shapes[count])
    for path in (("append","enabled"),("append","reopened"),("append","preload",1,"pages"),
                 ("append","preload",2,"commits"),("open_io","bytes_written",1),("verified","checked"),
                 ("load_io","bytes_written",0),("pages",),("loaded",0,"ring_relocated_pages")):
        reject(audit,change(row,path,1),expected,log,name)

compat = json.loads((ARCHIVE/"runtime.json").read_text())
before = json.loads((root/"docs/results/packed-wrap/wrap.json").read_text())
assert compat["binaries"]["previous"]==before["binaries"]["towerd"]
assert compat["binaries"]["towerd"]==runs["control"][0]["binaries"]["towerd"]
assert len(bytes.fromhex(compat["binaries"]["seastar"]))==32
groups = list(commands())
pages = sum(minimum(batch) for _,batch in groups)
assert [r["writer"] for r in compat["runs"]]==["native","seastar"]
assert compat["runs"][0]["image"]==compat["runs"][1]["image"]
for row in compat["runs"]:
    assert row["commits"]==len(groups) and row["pages"]==pages
    assert row["writes"]==[4096*(pages+len(groups)+1),0,0,0]
    assert len(bytes.fromhex(row["image"]))==32
    other = "native" if row["writer"]=="seastar" else "seastar"
    assert row["scans"]==[dict(reader=r,checked=COUNT,writes=[0]*4) for r in (other,"previous")]
