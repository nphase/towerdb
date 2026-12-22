# SPDX-License-Identifier: BUSL-1.1
"""Check that a relocated version must survive on the published side of the cut."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import cut_replay as cuts
import relocation as move


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted impossible cleanup evidence")


rows = [json.loads(line) for line in (cuts.RESULTS/"docker-relocation-cuts.jsonl").read_text().splitlines()]
assert cuts.report(rows,True) in (repo/"docs/relocation-cuts.md").read_text()
assert len(rows) == 10
assert sum(lane[2] for r in rows for lane in r["lanes"]) == 146660
assert sum(len(r["state"]["pending"]) for r in rows) == 35
assert [row["target"] for row in rows] == ["source"]*6 + ["destination"]*4
assert [len(row["media"]["copies"]) for row in rows] == [1]*2+[2]*8
assert move.SIZE == 4180

for row in rows:
    old, pending = cuts.ledger(row["lanes"])
    assert old[move.KEY] == move.SLOT+1 and move.KEY not in pending
    recovered = old.copy()
    recovered[move.KEY] = 0
    reject(move.verify,row,old,pending,recovered)
    reject(move.verify,row,old,{**pending,move.KEY:move.SLOT+1},old)
    # Descriptor submission is ambiguous until completion. Force both
    # possibilities independently of the observed scheduling.
    if row["point"] in (2,4):
        test = dict(row,point=3)
        assert move.verify(test,old,pending,old) == row["target"]
        test["point"] = 6-row["point"]
        reject(move.verify,test,old,pending,old)
    for path, value in ((("marker",0),2), (("marker",2),0), (("marker",6),0),
                        (("media","copies"),[]), (("media","prior",3),"0"*64),
                        (("media","snapshot"),"bad")):
        modified = deepcopy(row)
        item = modified
        for k in path[:-1]:
            item = item[k]
        item[path[-1]] = value
        reject(move.verify,modified,old,pending,old)
    if row["point"] >= 2:
        for i in (0,1):
            modified = deepcopy(row)
            modified["media"]["copies"].pop(i)
            reject(move.verify,modified,old,pending,old)
    if row["point"] >= 4:
        modified = deepcopy(row)
        modified["media"]["committed"][1] += 1
        reject(move.verify,modified,old,pending,old)

reject(cuts.report,rows[:-1],True)
reject(cuts.report,rows[1:]+rows[:1],True)
reject(cuts.report,rows,False)
