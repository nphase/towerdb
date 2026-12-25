# SPDX-License-Identifier: BUSL-1.1
"""Replay all six headroom trials and check their cold-read evidence and clock bounds."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from packed_footprint import compare_live, measure
from spare_clock import read
from spare_report import ARCHIVE, FULL, PILOTS, audit, provision, report


def reject(fn,*args,**kwargs):
    try:
        fn(*args,**kwargs)
    except ValueError:
        return
    raise AssertionError("invalid headroom result accepted")


with redirect_stdout(StringIO()) as tables:
    runs = report(sys.argv[1])
parts = tables.getvalue().strip().split("\n\n")
doc = (root/"docs/spare-space.md").read_text()
assert list(runs)==[*PILOTS,*FULL] and len(parts)==9 and all(t in doc for t in parts)

shapes = {}
for name,(row,expected,log,metrics,owners) in runs.items():
    keys = row["keys"]
    if keys not in shapes:
        shapes[keys] = measure(sys.argv[2],0,keys,4,2)
    compare_live(row,shapes[keys])
    layout = name.split("-")[0]
    profile = "records-pilot" if name in PILOTS else "records"
    other = "wide" if layout=="narrow" else "narrow"
    reject(audit,row,expected,log,profile,spare=other)
    for key in ("seconds","pages"):
        bad = deepcopy(row)
        bad[key] += 1
        reject(audit,bad,expected,log,profile,spare=layout)
    for k in ("towerd","towerd_gaps","latency_gaps"):
        bad = deepcopy(row)
        del bad["binaries"][k]
        reject(audit,bad,expected,log,profile,spare=layout)
    for k,v in (("digest",""),("origin",0),("end",row["spare"]["origin"]),
                ("begin",row["spare"]["origin"]-1)):
        bad = deepcopy(row)
        bad["spare"][k] = v
        reject(read,ARCHIVE/(name+".gaps.gz"),bad)
    bad = deepcopy(row)
    bad["loaded"][0]["ring_retired_pages"] += 1
    reject(read,ARCHIVE/(name+".gaps.gz"),bad)
    assert sum(o[-1][3] for o in owners)==metrics["retired"]
    assert sum(o[-1][4] for o in owners)==metrics["moved"]
    assert metrics["written"]==metrics["foreground"]+metrics["clean"]+metrics["moved"]
    if name in FULL:
        peak,span = max(o[2] for o in expected),row["pages"]-514
        for pages in (peak,2*peak,227048714):
            output = provision(pages,peak,span)
            assert (output-1)*peak<pages*span<=output*peak
        assert metrics["initial"]==608499 and metrics["values"]==85731456
        assert row["verified"]["history"]==dict(changed_keys=345377,updated_gets=85735)
        assert row["verified"]["deadlines"]["gets"]==2039589
        assert all(o[-1][3]>=2*(row["pages"]-514) for o in owners)
