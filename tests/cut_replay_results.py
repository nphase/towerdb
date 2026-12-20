# SPDX-License-Identifier: BUSL-1.1
"""Reject an incomplete acknowledgement history or an impossible recovered value."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(repo/"ci"))
import cut_replay as cuts
from cycle_ledger import requests, value


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid interruption evidence accepted")


rows = [json.loads(line) for line in (cuts.RESULTS/"docker-publication-cuts.jsonl").read_text().splitlines()]
assert cuts.report(rows) in (repo/"docs/publication-cuts.md").read_text()
assert len(rows) == 16
assert sum(l[2] for r in rows for l in r["lanes"]) == 919646
assert sum(len(r["state"]["pending"]) for r in rows) == 56
assert [r["state"]["missing_checked"] for r in rows[10:]] == [15,15,13,15,15,8]
assert cuts.LATE - (max(cuts.missing().values())-1) == 311
queue = json.loads((cuts.RESULTS/"queue-origins.jsonl").read_text().splitlines()[5])
assert queue["peak"][2] == [cuts.EARLY, "S", 2321437500, 2321437500, 2321441677, 2330676637]
assert queue["peak"][4][:4] == [cuts.EARLY+20, "G", 2322687500, 2330676637]

# Compare the optimized per-lane replay with an independent walk of the
# full schedule. Interleave uneven lane prefixes at the last interruption.
lanes = rows[10]["lanes"]
versions = [0]*cuts.KEYS
pending = {}
for slot, (key, write) in enumerate(requests(cuts.KEYS,cuts.TOTAL)):
    _, n, _, active, _, _ = lanes[slot%20]
    if write and slot//20 < n:
        versions[key] = slot+1
    elif write and slot//20 == n and active:
        pending[key] = slot+1
assert cuts.ledger(lanes) == (versions,pending)
assert versions[4268] == 816529 and pending[4268] == cuts.LATE+1
lines = ["CUT_LANE "+" ".join(map(str,row)) for row in lanes]
lines.append("CUT_VERSIONS "+" ".join(map(str,versions)))
assert cuts.read_client("\n".join(lines).encode()) == (lanes,versions,pending)
reject(cuts.read_client, "\n".join(lines[:-1]).encode())
reject(cuts.read_client, "\n".join(lines+[lines[-1]]).encode())
reject(cuts.read_client, "\n".join(lines).replace(" 816529 "," 959989 ",1).encode())
reject(cuts.ledger, lanes[:-1])
for field, bad in ((0,1), (2,lanes[0][2]-1), (3,2), (5,0)):
    broken = deepcopy(lanes)
    broken[0][field] = bad
    reject(cuts.ledger, broken)

# Slots due on other lanes are not necessarily attempted or acknowledged.
for n, expected in ((12,(13,2,0)),(15,(8,1,6))):
    old,active = cuts.ledger(rows[n]["lanes"])
    evidence = [0,0,0]
    for i,v in cuts.missing().items():
        evidence[0 if old[i] == v else 1 if active.get(i) == v else 2] += 1
        if old[i] != v and active.get(i) != v:
            reject(cuts.compare,i,value(i,v),old,active)
    assert tuple(evidence) == expected

# Until the descriptor has been submitted the selected old value must
# survive. After a successful callback the powered target must expose new.
for point in range(1,6):
    for v in (816529,cuts.LATE+1):
        seen = versions.copy()
        seen[4268] = v
        args = (cuts.LATE,point,versions,pending,seen)
        if point < 3 and v != 816529 or point > 3 and v == 816529:
            reject(cuts.outcome,*args)
        else:
            assert cuts.outcome(*args) == ("previous" if v == 816529 else "new")
    reject(cuts.outcome,cuts.LATE,point,versions,{},versions)

for i,v in cuts.missing().items():
    assert i not in pending and versions[i] == cuts.compare(i,value(i,v),versions,pending) == v
    for bad in (None,value(i,0),value(i+1,v),value(i,v)[:-1],value(i,v)[:-1]+b"y"):
        reject(cuts.compare,i,bad,versions,pending)
expired = next(i for i,v in enumerate(versions) if cuts.expires(v) and i not in pending)
assert cuts.compare(expired,None,versions,pending) == -1
reject(cuts.compare,expired,value(expired,versions[expired]),versions,pending)
case = next(cuts.cases())
for path, v in ((("pages",),512), (("marker",1),3), (("marker",5),1), (("checked",0),0),
                (("state","recovered"),"0"*64), (("state","pending",0,2),-4),
                (("logs","client"),"missing"), (("target",),"new")):
    row = deepcopy(rows[0])
    cursor = row
    for k in path[:-1]:
        cursor = cursor[k]
    cursor[path[-1]] = v
    reject(cuts.verify,row,case)
reject(cuts.report,rows[:14]+rows[12:14])
reject(cuts.report,rows[1:])
reject(cuts.report,rows+[rows[0]])
