# SPDX-License-Identifier: BUSL-1.1
"""Regenerate the comparison and reject incompatible trials or impossible cold prefixes."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from itertools import combinations
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from window_pipeline_report import ARCHIVE, ORDER, concentration, prefix_cases, report, validate


def rejects(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent pipeline evidence")


# Exhaust all subsets with unequal populations and ties in the late counts.
for late in ((1,2,0,2,9,3),(0,0,0,0,0,0),(4,4,4,4,4,4),(1,1,1,1,1,1)):
    data = [dict(gets=g,late=n) for g,n in zip((101,100,99,151,50,99),late,strict=True)]
    margins = [min(sum(w["late"] for w in part)-sum(w["gets"] for w in part)//100
                   for part in combinations(data,len(data)-n)) for n in range(len(data))]
    assert concentration(data,"late")==(margins[3],next((i for i,x in enumerate(margins) if x<=0),None))

with redirect_stdout(StringIO()) as output:
    runs = report(sys.argv[1])
tables = output.getvalue().strip().split("\n\n")
doc = (root/"docs/window-pipeline.md").read_text()
assert tuple(runs)==ORDER and len(tables)==6 and all(t in doc for t in tables)
for name,(row,shape,prep,v) in runs.items():
    rejects(validate,name,dict(row,policy="shared"),shape,prep,v)
    wrong = dict(v,pipeline_depth=2)
    rejects(validate,name,dict(row,verification=dict(row["verification"],**wrong)),shape,prep,wrong)
    paths = [("verification","checked"),("recovered",0,"keys"),("read","bytes_written",2)]
    if name=="cut":
        paths.extend([("verification","pending_published"),("verification","pending_observed",0,1),
                      ("startup","join_reclaim_set"),("cut_second",)])
        rejects(validate,name,dict(row,settlement={}),shape,prep,v)
    else:
        assert v["replies"]==960000 and v["acknowledged_sets"]==144130
        paths.extend([("verification","peak_backlog"),("publication",0,"joined_sets"),
                      ("written","bytes_written",2)])
        if "pipeline" in v:
            paths.append(("verification","pipeline","overlapped"))
    for path in paths:
        bad = deepcopy(row)
        dst = bad
        for k in path[:-1]:
            dst = dst[k]
        dst[path[-1]] ^= 1<<50
        rejects(validate,name,bad,shape,prep,v)

rows = [json.loads(line) for line in (ARCHIVE/"prefixes.jsonl").read_text().splitlines()]
binary = runs["serial"][0]["binaries"]["towerd"]
for k in ("delivered","reader_seastar","writer_seastar"):
    bad = deepcopy(rows)
    bad[0][k] = -1
    rejects(prefix_cases,bad,binary)
bad = deepcopy(rows)
bad[1]["verification"]["pending_observed"][0][1] = 0
rejects(prefix_cases,bad,binary)
bad = deepcopy(rows)
bad[0]["images"].reverse()
rejects(prefix_cases,bad,binary)
