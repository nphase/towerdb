# SPDX-License-Identifier: BUSL-1.1
"""Check saved controller data, published measurements and the sealed client histories."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from continuous_report import ARCHIVE, bursts, report, validate, windows
import continuous_prepare

with redirect_stdout(StringIO()) as tables:
    runs = report(sys.argv[1])
    projected = json.loads(continuous_prepare.ARCHIVE.read_text())
    continuous_prepare.report(projected)
parts = tables.getvalue().strip().split("\n\n")
doc = (root/"docs/continuous.md").read_text()
assert list(runs)==["pilot","full","cut"] and len(parts)==7 and all(p in doc for p in parts)
assert projected["bytes"]==92160080
for key in ("queries","lookup_ns","index_bytes"):
    bad = deepcopy(projected)
    bad["intervals"][-1][key] = 0
    try:
        continuous_prepare.report(bad)
    except ValueError:
        continue
    raise AssertionError(f"accepted invalid preparation {key}")
for name,(row,shape,prep,summary) in runs.items():
    paths = [("verification","pending_attempted"),("verification","acknowledged_sets"),
             ("verification","inherited_gets"),("verification","checked"),("recovered",0,"keys"),
             ("read","bytes_written",2),("plan","epochs"),("cut_second",),
             ("verification","io","blocks"),("verification","boundaries",0)]
    if name=="cut":
        paths.append(("observed",1,3))
    for path in paths:
        bad = deepcopy(row)
        dst = bad
        for key in path[:-1]:
            dst = dst[key]
        if path[0]=="observed":
            dst[path[-1]] = 0
        else:
            dst[path[-1]] ^= 1<<30
        try:
            validate(name,bad,shape,prep,summary)
        except ValueError:
            continue
        raise AssertionError(f"accepted inconsistent {path}")
full = runs["full"][-1]
assert full["replies"]==4320000 and full["acknowledged_sets"]==648903
assert full["inherited_gets"]==580548 and full["updated_gets"]==934520
assert full["io"]["blocks"]==8448 and full["changed"]<=full["acknowledged_sets"]
assert runs["cut"][-1]["replies"]>full["replies"]
groups = list(bursts(list(windows(ARCHIVE/"full"))))
assert sum(map(len,groups))==11 and sum(w["late"] for g in groups for w in g)==98085
observed = runs["cut"][0]["observed"]
groups = list(bursts(list(windows(ARCHIVE/"cut"))[:len(observed)-1]))
peaks = {g[0]["second"] for g in groups}
assert peaks=={8,68,128,188,248}
assert min(observed[i][3] for i in peaks)>50_000_000
elsewhere = max(row[3] for i,row in enumerate(observed) if i not in peaks)
assert f"maximum elsewhere was {elsewhere/1e6:.3f} ms" in doc
