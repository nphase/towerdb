# SPDX-License-Identifier: BUSL-1.1
"""Cross-check per-owner packing work and recompute the archived traffic and restart evidence."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from record_packing import ARCHIVE, audit, progress, report, runtimes
from packed_footprint import compare_live, measure


def reject(fn,row,changes,*args):
    damaged = deepcopy(row)
    for path,delta in changes:
        obj = damaged
        for k in path[:-1]:
            obj = obj[k]
        obj[path[-1]] += delta
    try:
        fn(damaged,*args)
    except ValueError:
        return
    raise AssertionError(f"accepted invalid {changes}")


with redirect_stdout(StringIO()) as tables:
    runtime,runs = report(sys.argv[1])
parts = tables.getvalue().strip().split("\n\n")
doc = (root/"docs/record-packing.md").read_text()
assert len(parts)==8 and all(t in doc for t in parts)

for step in (("runs",1,"first","ring_repack_splits"),("runs",2,"first","ring_repack_shrunk_pages"),
             ("runs",1,"first","ring_relocated_pages"),("runs",0,"reopen",0),
             ("runs",2,"written",0),("runs",3,"checked"),("runs",3,"final","keys")):
    reject(runtimes,runtime,[(step,1)])

shapes = {}
for name,(row,expected,log,m) in runs.items():
    if row["keys"] not in shapes:
        shapes[row["keys"]] = measure(sys.argv[2],0,row["keys"],4,2)
    compare_live(row,shapes[row["keys"]])
    if row["seconds"]==60:
        reject(progress,row["verified"],[(("watch","late_followers"),1)],ARCHIVE/(name+".txt.gz"))
    assert m["written"]==m["moved"]+m["clean"]+m["foreground"]
    assert m["shrunk"]+m["merges"]==sum(c["ring_packed_pages_saved"] for c in row["cleaning"])
    for step,delta in ((("cleaner","enabled"),1),(("cleaner","reopened"),1),
                       (("cleaner","counts",0,"splits"),10**8),(("cleaner","counts",2,"shrunk_pages"),-10**8),
                       (("verified","checked"),-1),(("open_io","bytes_written",0),4096),
                       (("settlement","confirmed",0,"ring_async_commits"),1),
                       (("load_io","bytes_read",0),1),
                       (("load_io","bytes_written",0),4096),(("append","preload",0,"pages"),1)):
        reject(audit,row,[(step,delta)],expected,log,name)
    # A split can take at most one page off the remaining extent.
    if name.startswith("records"):
        count = row["cleaner"]["counts"][0]
        reject(audit,row,[(("cleaner","counts",0,"shrunk_pages"),
                           count["splits"]+1-count["shrunk_pages"])],expected,log,name)
