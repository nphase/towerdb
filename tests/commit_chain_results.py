# SPDX-License-Identifier: BUSL-1.1
"""Check descriptor timing and the original queue accounting for the same ten runs."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(repo/"ci"))
import commit_chain as c

rows = list(map(json.loads,(c.RESULTS/"gce-commit-chain.jsonl").read_text().splitlines()))
assert "\n".join(c.table(rows)) in (repo/"docs/commit-chain.md").read_text()
assert len(rows) == 10
two = [rows[i] for i in (0,1,2,5)]
assert sum(v[0] for row in two for v in row["counts"].values()) == 139846
assert sum(row["counts"]["multiple"][0] for row in two) == 7166
assert sum(row["counts"]["multiple"][6] for row in two) == 71
assert sum(len(row["longest"]) for row in two) == sum(len(row["longest"]) for row in rows) == 97
assert sum(rows[i]["counts"]["multiple"][0] for i in (3,4)) == 4
for long,expected in (([v for r in rows for v in r["longest"]],(97,23,8)),
                      ([v for r in rows for v in r["longest"] if v[2] == "multiple"],(71,12,0))):
    assert (len(long),*(sum(v[3]-v[k] >= 5000000 for v in long) for k in (4,5))) == expected
assert [sum(v[k] for v in long) for k in (3,4,5)] == [400668290,111408048,294019132]
example = rows[1]["witness"]
assert [e[-1] for e in example["parts"]] == [401075,2340577,2450107]
assert [e[-2] for e in example["parts"]] == ["cleaning","previous","own"]
assert c.durations(example["request"])[2] == 5876114
assert [37163,37143,"multiple",7989137,401075,5191759] in rows[1]["longest"]

# If excess ends before owner entry, or a GET is already in service,
# it cannot count as a second overlapping descriptor.
r = [0]*19
r[2],r[5],r[6],r[11],r[16] = 1,1,700000,1000000,400000
events = [[1000,350000,1,"previous",380000], [360000,710000,1,"cleaning",None],
          [720000,999000,1,"expiry",None]]
assert c.breakdown(r,events) == [[360000,710000,1,"cleaning",90000]]
assert [c.label(True,a,b) for a,b in [(0,0),(1,1),(1,2)]] == ["none","one","multiple"]
assert c.label(False,1,2) == "get"

ref = list(c.references())[1]
for path,v in ((("observer_sha256",),"missing"), (("counts","get",0),0),
               (("counts","multiple",6),0), (("longest",0,1),2),
               (("witness","events",0,0),0), (("witness","parts",1,4),9),
               (("witness","request",4),1), (("witness","rtt",),1000)):
    invalid = deepcopy(rows[1])
    target = invalid
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = v
    try:
        c.verify(invalid,ref)
    except ValueError:
        continue
    raise AssertionError(f"accepted invalid timing at {path}")
